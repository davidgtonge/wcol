import assert from "node:assert/strict";
import { test } from "node:test";
import type { GraphPlan } from "../src/runtime/coordinator/job-replay.ts";
import { runGraph, type GraphRemote } from "../src/runtime/coordinator/run-graph.ts";
import {
  FINALIZER_INPUT_BYTES_PER_REDUCER,
  finalizerInputBudget,
  finalizerInputGuard,
} from "../src/runtime/coordinator/task-errors.ts";
import { classOf } from "../src/runtime/error-class.ts";

const chunks = (sizes: number[]) =>
  new ReadableStream<Uint8Array>({
    pull(controller) {
      const size = sizes.shift();
      if (size === undefined) return controller.close();
      controller.enqueue(new Uint8Array(size));
    },
  });

const drain = async (stream: ReadableStream<Uint8Array>): Promise<number> => {
  const reader = stream.getReader();
  let total = 0;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) return total;
    total += value.byteLength;
  }
};

test("streams under the shared budget pass through unchanged", async () => {
  const guard = finalizerInputGuard(100);
  assert.equal(await drain(guard.wrap(chunks([30, 20]), "r0")), 50);
  assert.equal(await drain(guard.wrap(chunks([40, 10]), "r1")), 50);
  assert.equal(guard.bytes(), 100);
});

test("the budget is shared: the stream that passes it fails as bad input", async () => {
  const guard = finalizerInputGuard(100);
  assert.equal(await drain(guard.wrap(chunks([60]), "r0")), 60);
  let cancelled = false;
  const source = new ReadableStream<Uint8Array>({
    pull: (controller) => controller.enqueue(new Uint8Array(30)),
    cancel: () => void (cancelled = true),
  });
  await assert.rejects(drain(guard.wrap(source, "r1")), (error: unknown) => {
    assert.equal(classOf(error), "bad_input", "a too-large result must not be retried");
    assert.match(String(error), /too large for a JSON response/);
    return true;
  });
  assert.equal(cancelled, true, "the reducer's body is cancelled");
});

test("a body that fails names its source", async () => {
  const guard = finalizerInputGuard(100);
  const lost = new Error("ReadableStream received over RPC disconnected prematurely.");
  const source = new ReadableStream<Uint8Array>({ pull: (controller) => controller.error(lost) });
  await assert.rejects(drain(guard.wrap(source, "reducer 44 (partition 12)")), (error: unknown) => {
    assert.ok(error instanceof Error);
    assert.equal(error.message, "reducer 44 (partition 12): ReadableStream received over RPC disconnected prematurely.");
    assert.equal(classOf(error), "retryable", "a lost reducer is retried");
    return true;
  });
});

test("the budget grows with the reducers, from the 8 MiB it was for any number", () => {
  const mib = FINALIZER_INPUT_BYTES_PER_REDUCER;
  assert.equal(mib, 1024 * 1024);
  assert.equal(finalizerInputBudget(2), 8 * mib);
  assert.equal(finalizerInputBudget(8), 8 * mib);
  assert.equal(finalizerInputBudget(128), 128 * mib);
});

test("a gather root's inputs share the budget, checked before the root answers", async () => {
  const MiB = 1 << 20;
  const ran: number[] = [];
  let sealed = false;
  const task = (id: number) => ({ id, slot: id, kind: "scan" as const, program: new Uint8Array(), requestCount: 0, fetchedBytes: 0 });
  const plan: GraphPlan = {
    kind: "graph",
    tasks: [task(0), task(1), task(2)],
    edges: [
      { from: 0, to: 2, transport: "do_rpc_wcs" },
      { from: 1, to: 2, transport: "do_rpc_wcs" },
    ],
    rootTaskId: 2,
    rootOutput: "rows",
    finalizer: { kind: "none" },
    resultColumns: new Uint8Array(),
  };
  // Each scan sends its 5 MiB to the root directly, as node scans do; the runner learns what it
  // sent from the scan's receipt.
  const remote: GraphRemote = {
    prepareTask: async () => ({
      accept: async () => undefined,
      completeInput: async () => undefined,
      seal: async () => {
        sealed = true;
        return { kind: "bytes", bytes: new Uint8Array(1) };
      },
      abort: async () => undefined,
      failure: Promise.resolve(null),
      invokedSlots: [2],
    }),
    runScan: async (scan) => {
      ran.push(scan.taskId);
      return { kind: "edges", openedPartitions: [0], sentBytes: 5 * MiB, invokedSlots: [scan.slot] };
    },
  };
  await assert.rejects(runGraph({ plan, remote, maxActiveScans: 2 }), (error: unknown) => {
    assert.equal(classOf(error), "bad_input", "a too-large result must not be retried");
    assert.match(String(error), /too large for a JSON response/);
    return true;
  });
  assert.deepEqual(ran.sort((a, b) => a - b), [0, 1]);
  assert.equal(sealed, false, "the root never answers");
});
