/** A task's sink as its export ends or fails: which of the two the sink is told, and when. */
import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { test } from "node:test";
import { DuckDBInstance } from "@duckdb/node-api";
import { deferred } from "../src/runtime/concurrency.ts";
import { planJob, readParquetFooter } from "../src/runtime/coordinator/plan-dispatch.ts";
import { classOf, messageOf, WcolError } from "../src/runtime/error-class.ts";
import { startTaskExport, type Sink } from "../src/runtime/host/task-export.ts";
import { instantiateCoordinatorWasm } from "../src/runtime/host/wasm-node.ts";
import { runLocalGraph } from "./helpers/in-process.ts";
import { fileRangeReader } from "./helpers/streams.ts";

/** A sink whose `finish` waits for `finishing`, and which counts what it is told. */
function gatedSink() {
  const finishing = deferred<string>();
  const told = { finishes: 0, aborts: [] as unknown[] };
  const sink: Sink<string> = {
    writePort: async () => undefined,
    finish: () => {
      told.finishes += 1;
      return finishing.promise;
    },
    abort: async (error) => void told.aborts.push(error),
  };
  return { sink, finishing, told };
}

test("a failure while a sink finishes waits for it, and a finished sink stays", async () => {
  const { sink, finishing, told } = gatedSink();
  const output = startTaskExport(sink);
  const ending = output.end();
  let failed = false;
  const failing = output.fail(new Error("the attempt was stopped")).then(() => (failed = true));
  await new Promise((resolve) => setImmediate(resolve));
  assert.deepEqual([failed, told.aborts], [false, []], "the failure waits for the finish");
  finishing.resolve("written");
  assert.equal(await ending, "written");
  await failing;
  assert.deepEqual(told, { finishes: 1, aborts: [] });
});

test("a sink whose finish fails is aborted once, with that failure", async () => {
  const { sink, finishing, told } = gatedSink();
  const output = startTaskExport(sink);
  const ending = output.end();
  const failing = output.fail(new Error("the attempt was stopped"));
  const lost = new Error("the bucket went away");
  finishing.reject(lost);
  await assert.rejects(ending, lost);
  await failing;
  await output.fail(lost);
  assert.deepEqual(told, { finishes: 1, aborts: [lost] });
});

test("an export that failed does not finish its sink", async () => {
  const { sink, told } = gatedSink();
  const output = startTaskExport(sink);
  const stopped = new Error("the attempt was stopped");
  await output.fail(stopped);
  await assert.rejects(output.end(), stopped);
  assert.deepEqual(told, { finishes: 0, aborts: [stopped] });
});

test("a task whose shard export's sink refuses its bytes fails as the sink did, wherever the task was", async (t) => {
  const file = path.join(os.tmpdir(), `wcol-task-export-${process.pid}.parquet`);
  t.after(() => fs.rmSync(file, { force: true }));
  const duck = await (await DuckDBInstance.create(":memory:")).connect();
  await duck.run(`COPY (SELECT i::BIGINT AS k, md5(i::VARCHAR) AS v FROM range(40000) t(i)) TO '${file}' (FORMAT PARQUET, ROW_GROUP_SIZE 8192)`);
  const read = fileRangeReader(file);
  const fileSize = fs.statSync(file).size;
  const planned = planJob(await instantiateCoordinatorWasm(), {
    body: JSON.stringify({
      sources: { t: { key: "http://example.invalid/t.parquet" } },
      sql: "SELECT k, v, COUNT(*) AS c FROM t GROUP BY k, v",
      output: { format: "parquet", bucket: "output", prefix: "out/", targetRowGroupRows: 256 },
      hashReducers: 2,
    }),
    footers: [{ fileSize, footer: await readParquetFooter(read, fileSize) }],
    maxNodes: 2,
    minBytesPerNode: 1,
  });
  if (planned.graph.kind !== "graph") throw new Error("the export did not plan a graph");
  const graph = planned.graph;
  // The sink takes `taken` writes, then has no room: the task is then writing its next chunk
  // into a pipe that holds one, its last, or a later one, by how much the export had read.
  for (const taken of [0, 1, 4]) {
    let writes = 0;
    const refusing: Sink<never> = {
      writePort: async () => {
        if ((writes += 1) > taken) throw new WcolError("refused", "the bucket has no room");
      },
      finish: async () => {
        throw new WcolError("bug", "a refused sink was finished");
      },
      abort: async () => undefined,
    };
    const failure = await runLocalGraph(graph, read, { openSink: () => refusing, taskPipeBytes: 32 }).then(() => undefined, (error: unknown) => error);
    assert.deepEqual([classOf(failure), messageOf(failure), taken], ["refused", "the bucket has no room", taken]);
  }
});
