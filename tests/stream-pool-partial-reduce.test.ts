import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { strict as assert } from "node:assert";
import { test } from "node:test";
import { setTimeout as delay } from "node:timers/promises";
import { DuckDBInstance } from "@duckdb/node-api";
import { planJob, readParquetFooter } from "../src/runtime/coordinator/plan-dispatch.ts";
import { instantiateCoordinatorWasm, instantiateNodeWasm } from "../src/runtime/host/wasm-node.ts";
import { createStreamPool } from "../src/runtime/host/stream-pool.ts";
import { fileRangeReader } from "./helpers/streams.ts";

/** A hash reducer's program over two scans, from the planner. */
async function reducerOfTwoScans(): Promise<Uint8Array> {
  const parquet = path.join(os.tmpdir(), `wcol-partial-reduce-${process.pid}.parquet`);
  try {
    const duck = await (await DuckDBInstance.create(":memory:")).connect();
    await duck.run(
      `COPY (SELECT i::BIGINT AS k FROM range(400000) t(i)) TO '${parquet.replaceAll("'", "''")}' (FORMAT PARQUET, ROW_GROUP_SIZE 100000)`,
    );
    const size = fs.statSync(parquet).size;
    const footer = await readParquetFooter(fileRangeReader(parquet), size);
    const planned = planJob(await instantiateCoordinatorWasm(), {
      body: JSON.stringify({
        sources: { t: { key: "http://example.invalid/t.parquet" } },
        sql: "SELECT k, COUNT(*) AS c FROM t GROUP BY k",
        output: { format: "json" },
      }),
      footers: [{ fileSize: size, footer }],
      maxNodes: 2,
      minBytesPerNode: 1,
      batchRows: 128,
      hashReducers: 2,
    });
    if (planned.kind !== "json" || planned.graph.kind !== "graph") {
      throw new Error("the query did not plan a graph");
    }
    const { edges, tasks } = planned.graph;
    const reducer = edges.find((edge) => edge.partition !== undefined)?.to;
    assert.equal(edges.filter((edge) => edge.to === reducer).length, 2, "two scans");
    const program = tasks.find((task) => task.id === reducer)?.program;
    if (!program) throw new Error("no reducer task");
    return program;
  } finally {
    fs.rmSync(parquet, { force: true });
  }
}

test("partial reduce: a sealed absent input waits for the open one", async () => {
  const pool = createStreamPool({
    inputs: 2,
    outputs: 1,
    inputSize: 64 * 1024,
    outputSize: 64 * 1024,
    wasm: await instantiateNodeWasm(),
    graph: { program: await reducerOfTwoScans() },
  });
  const output = pool.outputStreams[0]!.pipeTo(new WritableStream());
  let settled = false;
  const finished = pool.finished.finally(() => {
    settled = true;
  });
  pool.sealInput(0);
  for (let step = 0; step < 2; step++) {
    pool.wake();
    await delay(50);
  }
  assert.equal(settled, false, "the pool must wait for its open input");
  // Only the last seal ends the reduce: with no input from either scan, it has no groups.
  pool.sealInput(1);
  pool.wake();
  await finished;
  await output;
  await pool.close();
});
