/**
 * A reducer that fills and spills many times must reuse its table: Wasm linear memory may
 * jump while the first runs spill, and once more when its first merge pass allocates its merge
 * blocks, but later runs must not keep growing it.
 */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { strict as assert } from "node:assert";
import { describe, it } from "node:test";
import { DuckDBInstance } from "@duckdb/node-api";
import { planJob, readParquetFooter, resultJson } from "../src/runtime/coordinator/plan-dispatch.ts";
import { runLocalGraph } from "./helpers/in-process.ts";
import { isHashReducer } from "../src/runtime/coordinator/execution-graph.ts";
import { instantiateCoordinatorWasm, instantiateNodeWasm } from "../src/runtime/host/wasm-node.ts";
import { fileRangeReader } from "./helpers/streams.ts";

const GROUPS = 200_000;
const TARGET_GROUP_BYTES = 64 * 1024;
const WARMUP_RUNS = 2;
/**
 * The merge blocks a reducer's first merge pass allocates beside its full table: `FAN_IN` (16)
 * blocks of `IO_BYTES` (256 KiB), in rust/wcol-exec/src/tasks/reduce/config.rs. The pass asks
 * for them when it starts, not at the first spill, so they come after the warm-up.
 */
const MERGE_BLOCKS_BYTES = 16 * 256 * 1024;
/** What Wasm memory grows by: the merge blocks may add one page past their own bytes. */
const WASM_PAGE_BYTES = 64 * 1024;
const parquet = path.join(os.tmpdir(), `wcol-spill-memory-${process.pid}.parquet`);

const readFileAt = fileRangeReader(parquet);

describe("reducer spill memory", { concurrency: 1 }, () => {
  it("stops growing wasm memory after the first spill runs", { timeout: 120_000 }, async (t) => {
    t.after(() => fs.rmSync(parquet, { force: true }));
    const duck = await (await DuckDBInstance.create(":memory:")).connect();
    await duck.run(
      `COPY (
        SELECT printf('user-%d', i) AS k FROM range(${GROUPS}) t(i)
      ) TO '${parquet.replaceAll("'", "''")}' (FORMAT PARQUET)`,
    );
    const node = await instantiateNodeWasm();
    const coordinator = await instantiateCoordinatorWasm();
    const size = fs.statSync(parquet).size;
    const footer = await readParquetFooter(readFileAt, size);
    const planned = planJob(coordinator, {
      body: JSON.stringify({
        sources: { t: { key: "http://example.invalid/t.parquet" } },
        sql: "SELECT k, COUNT(*) AS c FROM t GROUP BY k",
        output: { format: "json" },
        hashReducers: 2,
        groupSpill: true,
        targetGroupBytes: TARGET_GROUP_BYTES,
      }),
      footers: [{ fileSize: size, footer }],
      maxNodes: 1,
      batchRows: 128,
      minBytesPerNode: 1,
      hashReducers: 2,
    });
    if (planned.kind !== "json" || planned.graph.kind !== "graph") {
      throw new Error("spill query did not plan a graph");
    }
    // Each reducer's Wasm memory once each of its runs commits.
    const memory = new Map<number, number[]>();
    const reducers = new Set(planned.graph.tasks.filter((task) => isHashReducer(task.program)).map((task) => task.id));
    const { bytes: rows } = await runLocalGraph(planned.graph, readFileAt, {
      onProgress: ({ taskId, spillRuns, wasmMemoryBytes }) => {
        if (!reducers.has(taskId)) return;
        const runs = memory.get(taskId) ?? [];
        memory.set(taskId, runs);
        if (spillRuns > 0) runs[spillRuns - 1] = Math.max(runs[spillRuns - 1] ?? 0, wasmMemoryBytes);
      },
    });
    const parsed = JSON.parse(resultJson(coordinator, planned.graph, rows, planned.rowCap)) as { rows?: unknown[][] };
    assert.ok((parsed.rows?.length ?? 0) > 0, "query returned no rows");
    assert.ok(parsed.rows?.every((row) => String(row[1]) === "1"), "each key counted once");
    assert.equal(memory.size, 2, "both reducers reported");
    for (const [taskId, runs] of memory) {
      assert.ok(runs.length >= 4, `reducer ${taskId}: expected several spill runs, saw ${runs.length}`);
      // Wasm memory only grows. After the warm-up, the largest step is the merge blocks.
      const warm = runs.slice(WARMUP_RUNS - 1);
      const steps = warm.slice(1).map((bytes, i) => bytes - warm[i]!);
      const jump = steps.indexOf(Math.max(...steps));
      const seen = runs.join(",");
      assert.ok(
        steps[jump]! <= MERGE_BLOCKS_BYTES + WASM_PAGE_BYTES,
        `reducer ${taskId}: wasm jumped ${steps[jump]} bytes, more than the merge blocks: ${seen}`,
      );
      const other = steps.reduce((sum, step, i) => (i === jump ? sum : sum + step), 0);
      assert.ok(other < 4 * 1024 * 1024, `reducer ${taskId}: wasm grew ${other} bytes after warm-up besides the merge blocks: ${seen}`);
      assert.ok(
        steps.slice(jump + 1).every((step) => step === 0),
        `reducer ${taskId}: wasm grew after the merge blocks: ${seen}`,
      );
    }
  });
});
