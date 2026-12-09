/**
 * A reducer that fills and spills many times must reuse its table: Wasm linear memory may
 * jump while the first runs spill, but later runs must not keep growing it.
 */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { strict as assert } from "node:assert";
import { describe, it } from "node:test";
import { DuckDBInstance } from "@duckdb/node-api";
import { planJob, readParquetFooter, resultJson } from "../src/runtime/coordinator/plan-dispatch.ts";
import { runLocalHashGraph } from "./helpers/run-local-hash-graph.ts";
import { loadCoordinatorWasm, loadNodeWasm } from "../src/runtime/host/wasm.ts";
import { fileRangeReader } from "./helpers/streams.ts";

const GROUPS = 200_000;
const TARGET_GROUP_BYTES = 64 * 1024;
const WARMUP_RUNS = 2;
const parquet = path.join(os.tmpdir(), `wcol-spill-memory-${process.pid}.parquet`);

const readFileAt = fileRangeReader(parquet);

describe("reducer spill memory", { concurrency: 1 }, () => {
  it("stops growing wasm memory after the first spill runs", { timeout: 120_000 }, async () => {
    const duck = await (await DuckDBInstance.create(":memory:")).connect();
    await duck.run(
      `COPY (
        SELECT printf('user-%d', i) AS k FROM range(${GROUPS}) t(i)
      ) TO '${parquet.replaceAll("'", "''")}' (FORMAT PARQUET)`,
    );
    try {
      const node = await loadNodeWasm();
      const coordinator = await loadCoordinatorWasm();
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
      const { bytes: rows } = await runLocalHashGraph({ node, coordinator }, planned.graph, readFileAt, {
        onReducerProgress: ({ taskId, spillRuns, wasmMemoryBytes }) => {
          const runs = memory.get(taskId) ?? [];
          memory.set(taskId, runs);
          if (spillRuns !== undefined && spillRuns > 0) runs[spillRuns - 1] = Math.max(runs[spillRuns - 1] ?? 0, wasmMemoryBytes);
        },
      });
      const parsed = JSON.parse(resultJson(coordinator, planned.graph, { rows }, planned.rowCap)) as { rows?: unknown[][] };
      assert.ok((parsed.rows?.length ?? 0) > 0, "query returned no rows");
      assert.ok(parsed.rows?.every((row) => String(row[1]) === "1"), "each key counted once");
      assert.equal(memory.size, 2, "both reducers reported");
      for (const [taskId, runs] of memory) {
        assert.ok(runs.length >= 4, `reducer ${taskId}: expected several spill runs, saw ${runs.length}`);
        const warm = runs[WARMUP_RUNS - 1]!;
        const peak = Math.max(...runs.slice(WARMUP_RUNS));
        assert.ok(peak - warm < 4 * 1024 * 1024, `reducer ${taskId}: wasm grew ${peak - warm} bytes after warm-up: ${runs.join(",")}`);
      }
    } finally {
      await fs.promises.unlink(parquet).catch(() => undefined);
    }
  });
});
