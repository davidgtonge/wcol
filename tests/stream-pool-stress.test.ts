/**
 * Local soak: the most inputs and outputs a plan gives a pool, attached late and read slowly,
 * then a multi-spill hash job.
 */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { DuckDBInstance } from "@duckdb/node-api";
import { planJob, readParquetFooter, resultJson } from "../src/runtime/coordinator/plan-dispatch.ts";
import { runLocalGraph } from "./helpers/in-process.ts";
import { instantiateCoordinatorWasm, instantiateNodeWasm } from "../src/runtime/host/wasm-node.ts";
import { createMemoryR2SpillBucket } from "./helpers/memory-r2-spill-bucket.ts";
import { concatBytes } from "../src/runtime/host/bytes.ts";
import { openTask, planTasks, scanStreams } from "./helpers/planned-tasks.ts";
import { chunksOf, readableFrom } from "./helpers/streams.ts";

const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));

function heapMb(): number {
  return process.memoryUsage().heapUsed / (1024 * 1024);
}

describe("stream pool local stress", { concurrency: 1 }, () => {
  it("100 inputs attached at intervals, and an output read slowly", { timeout: 120_000 }, async (t) => {
    const scans = 100;
    const scanRows = 2048;
    const planned = await planTasks(t, { columns: "i::BIGINT AS k", scans, scanRows, sql: "SELECT k FROM t" });
    const streams = await scanStreams(planned);
    const heapBefore = heapMb();
    const pool = await openTask(planned.root, { inputs: scans, outputs: 1 }, planned.readAt, () => sleep(0));
    const output = chunksOf(pool.outputStreams[0]!, 1);
    for (const [port, chunks] of streams.entries()) {
      if (port % 11 === 0) await sleep(1);
      pool.attachInput(port, readableFrom(chunks));
    }
    const [, chunks] = await Promise.all([pool.finished, output]);
    await pool.close();
    const heapAfter = heapMb();
    assert.equal(planned.rowsOf(concatBytes(chunks)).length, scans * scanRows);
    assert.ok(heapAfter - heapBefore < 64, `heap grew ${(heapAfter - heapBefore).toFixed(1)} MiB over 100 inputs`);
  });

  it("64 outputs, each read late and slowly", { timeout: 120_000 }, async (t) => {
    const outputs = 64;
    // Groups enough that every port fills its slot more than once.
    const planned = await planTasks(t, {
      columns: "hash(i)::VARCHAR AS k",
      scans: 2,
      scanRows: 256 * 2048,
      sql: "SELECT k, COUNT(*) AS c FROM t GROUP BY k",
      hashReducers: outputs,
    });
    const heapBefore = heapMb();
    const pool = await openTask(planned.scans[0]!, { inputs: 0, outputs }, planned.readAt, () => sleep(0));
    const ports = pool.outputStreams.map(async (stream, port) => {
      await sleep(port % 7);
      return (await chunksOf(stream, port % 3)).length;
    });
    const [, ...chunks] = await Promise.all([pool.finished, ...ports]);
    await pool.close();
    const heapAfter = heapMb();
    assert.ok(chunks.every((n) => n > 1), `each port sends more than a slot: ${chunks.join(" ")}`);
    assert.ok(heapAfter - heapBefore < 64, `heap grew ${(heapAfter - heapBefore).toFixed(1)} MiB over 64 outputs`);
  });

  it("hash group-by with R2 spill uses streaming upload without huge JS buffers", { timeout: 300_000 }, async (t) => {
    const parquet = path.join(os.tmpdir(), `wcol-stream-stress-spill-${process.pid}.parquet`);
    t.after(() => fs.rmSync(parquet, { force: true }));
    const groups = 200_000;
    const duck = await (await DuckDBInstance.create(":memory:")).connect();
    await duck.run(
      `COPY (
        SELECT printf('key-%d', i) AS k FROM range(${groups}) t(i)
      ) TO '${parquet.replaceAll("'", "''")}' (FORMAT PARQUET)`,
    );

    const readAt = async (offset: number, length: number): Promise<Uint8Array> => {
      const fh = await fs.promises.open(parquet, "r");
      try {
        const out = new Uint8Array(length);
        await fh.read(out, 0, length, offset);
        return out;
      } finally {
        await fh.close();
      }
    };

    const node = await instantiateNodeWasm();
    const coordinator = await instantiateCoordinatorWasm();
    const size = fs.statSync(parquet).size;
    const footer = await readParquetFooter(readAt, size);
    const planned = planJob(coordinator, {
      body: JSON.stringify({
        sources: { t: { key: "http://example.invalid/t.parquet" } },
        sql: "SELECT k, COUNT(*) AS c FROM t GROUP BY k",
        output: { format: "json" },
        hashReducers: 2,
        groupSpill: true,
        targetGroupBytes: 48 * 1024,
      }),
      footers: [{ fileSize: size, footer }],
      maxNodes: 2,
      batchRows: 256,
      minBytesPerNode: 1,
      hashReducers: 2,
    });
    if (planned.kind !== "json" || planned.graph.kind !== "graph") {
      throw new Error("spill stress did not plan a graph");
    }

    const spillR2 = createMemoryR2SpillBucket();
    // The most runs any reducer committed.
    let runs = 0;
    const heapBefore = heapMb();
    const { bytes: rows } = await runLocalGraph(planned.graph, readAt, {
      spill: () => ({ bucket: spillR2 }),
      taskPipeBytes: 1024 * 1024,
      onProgress: (info) => {
        runs = Math.max(runs, info.spillRuns);
      },
    });
    const parsed = JSON.parse(resultJson(coordinator, planned.graph, rows, planned.rowCap)) as {
      rows?: unknown[];
    };
    assert.ok((parsed.rows?.length ?? 0) > 0, "spill stress returned no rows");
    assert.ok(runs >= 4, `expected multiple spill runs, saw ${runs}`);
    assert.ok(spillR2.puts >= 1, "expected at least one R2 spill put");
    assert.ok(spillR2.bytesUploaded > 0, "expected spill bytes uploaded");

    const heapAfter = heapMb();
    assert.ok(
      heapAfter - heapBefore < 128,
      `heap grew ${(heapAfter - heapBefore).toFixed(1)} MiB during spill stress (streaming upload should stay bounded)`,
    );
  });
});
