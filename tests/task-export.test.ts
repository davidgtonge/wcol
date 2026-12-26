/** A task's sink as its export ends or fails: which of the two the sink is told, and when. */
import assert from "node:assert/strict";
import { test } from "node:test";
import { deferred } from "../src/runtime/concurrency.ts";
import { startTaskExport, type Sink } from "../src/runtime/host/task-export.ts";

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
