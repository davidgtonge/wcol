/** The in-process adapter's scans as their attempt stops them: waiting to open, and writing a sink. */
import assert from "node:assert/strict";
import { test } from "node:test";
import { deferred } from "../src/runtime/concurrency.ts";
import { createInProcessRemote, type TaskSink } from "../src/runtime/coordinator/in-process.ts";
import type { RunnableTask } from "../src/runtime/coordinator/run-graph.ts";
import { slotWasm } from "../src/runtime/host/wasm-node.ts";
import { planTasks } from "./helpers/planned-tasks.ts";

/** `work`'s failure, or "unsettled" if it has none within `ms`: a scan nothing stopped. */
const failureWithin = (work: Promise<unknown>, ms: number) =>
  Promise.race([work.then(() => "resolved", (error: unknown) => error), new Promise((resolve) => setTimeout(() => resolve("unsettled"), ms))]);

test("a scan waiting to open is stopped with its attempt, and takes no instance", async () => {
  let instances = 0;
  const remote = createInProcessRemote({
    instance: async (slot) => {
      instances += 1;
      return slotWasm(slot);
    },
    readAt: async () => new Uint8Array(),
    nextUnit: () => null,
  });
  const task: RunnableTask = { taskId: 3, slot: 1, kind: "scan", program: new Uint8Array() };
  // The runner's opening limit is full: the scan's turn comes only after its attempt has stopped.
  const turn = deferred();
  const scanning = remote.runScan(task, 0, { kind: "sink" }, async (work) => {
    await turn.promise;
    return work();
  });
  const stopped = new Error("the attempt was stopped");
  await remote.abortTask?.(task, stopped);
  assert.equal(await failureWithin(scanning, 500), stopped);
  turn.resolve();
  await new Promise((resolve) => setImmediate(resolve));
  assert.equal(instances, 0);
});

test("a scan writing its sink is stopped with its attempt, and the sink aborted, not finished", async (t) => {
  const planned = await planTasks(t, { columns: "i::BIGINT AS k", scans: 1, scanRows: 2048, sql: "SELECT k FROM t" });
  const scan = planned.scans[0];
  assert.ok(scan);
  const units = [...(scan.work?.ownUnits ?? [])];
  const writing = deferred();
  const told = { finishes: 0, aborts: [] as unknown[] };
  const sink: TaskSink = {
    // The sink's bucket is slow: the write is still out when the attempt stops.
    writePort: () => {
      writing.resolve();
      return new Promise<never>(() => undefined);
    },
    finish: async () => {
      told.finishes += 1;
      return { kind: "bytes", bytes: new Uint8Array() };
    },
    abort: async (error) => void told.aborts.push(error),
  };
  const remote = createInProcessRemote({ instance: slotWasm, readAt: planned.readAt, nextUnit: () => units.shift() ?? null, openSink: () => sink });
  const task: RunnableTask = { taskId: scan.id, slot: scan.slot, kind: scan.kind, program: scan.program };
  const scanning = remote.runScan(task, 0, { kind: "sink" }, (open) => open());
  await writing.promise;
  const stopped = new Error("the attempt was stopped");
  await remote.abortTask?.(task, stopped);
  assert.equal(await failureWithin(scanning, 2000), stopped);
  assert.deepEqual(told, { finishes: 0, aborts: [stopped] });
});
