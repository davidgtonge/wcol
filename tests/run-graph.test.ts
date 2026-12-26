/**
 * The graph runner against a remote that runs nothing: what it asks of an adapter, in what
 * bounds, and what one failure does to the rest of an attempt.
 */
import { strict as assert } from "node:assert";
import { describe, it } from "node:test";
import { deferred } from "../src/runtime/concurrency.ts";
import type { ExecutionEdge, TaskKind } from "../src/runtime/execution-graph.ts";
import type { GraphPlan } from "../src/runtime/coordinator/job-replay.ts";
import { rootBytes, runGraph, type GraphRemote, type PreparedTask, type ScanResult, type TaskOutput } from "../src/runtime/coordinator/run-graph.ts";
import { WcolError } from "../src/runtime/error-class.ts";

function graph(kinds: readonly TaskKind[], edges: readonly ExecutionEdge[], rootTaskId: number, rootOutput: "rows" | "parquet" = "rows"): GraphPlan {
  return {
    kind: "graph",
    tasks: kinds.map((kind, id) => ({ id, slot: id, kind, program: new Uint8Array(), requestCount: 0, fetchedBytes: 0 })),
    edges: [...edges],
    rootTaskId,
    rootOutput,
    finalizer: { kind: "none" },
    resultColumns: new Uint8Array(),
  };
}

const whole = (from: number, to: number): ExecutionEdge => ({ from, to, transport: "do_rpc_wcs" });
const part = (from: number, to: number, partition: number): ExecutionEdge => ({ from, to, transport: "do_rpc_wcs", partition });
const turn = () => new Promise<void>((resolve) => setTimeout(resolve, 0));

/** Three scans hashing into reducers 3 and 4, which stream into the finalizer, task 5. */
const hashJob = graph(
  ["scan", "scan", "scan", "reducer", "reducer", "finaliser"],
  [...[0, 1, 2].flatMap((scan) => [part(scan, 3, 0), part(scan, 4, 1)]), whole(3, 5), whole(4, 5)],
  5,
);

type Recorded = {
  events: string[];
  outputs: Map<number, TaskOutput>;
  aborted: Map<number, unknown>;
  running: number;
  peak: number;
};

/**
 * A remote whose scans do what `scan` says and whose prepared tasks record what they are asked.
 * A task that streams hands the finalizer one byte when it is sealed.
 */
function recordingRemote(scan: (taskId: number, scanIndex: number) => Promise<ScanResult>, ownFailure?: (taskId: number) => unknown): { remote: GraphRemote; seen: Recorded } {
  const seen: Recorded = { events: [], outputs: new Map(), aborted: new Map(), running: 0, peak: 0 };
  const remote: GraphRemote = {
    prepareTask: async (task, inputs, output) => {
      seen.events.push(`prepare ${task.taskId} inputs=${inputs} ${output.kind}`);
      seen.outputs.set(task.taskId, output);
      const handle: PreparedTask = {
        accept: async (input) => void seen.events.push(`accept ${task.taskId} input=${input}`),
        completeInput: async (input) => void seen.events.push(`complete ${task.taskId} input=${input}`),
        seal: async () => {
          seen.events.push(`seal ${task.taskId}`);
          if (output.kind === "stream") {
            output.attach(new ReadableStream({ start: (controller) => (controller.enqueue(new Uint8Array(1)), controller.close()) }));
            return null;
          }
          return output.kind === "sink" ? { kind: "bytes", bytes: new Uint8Array([task.taskId]) } : null;
        },
        abort: async (error) => {
          seen.aborted.set(task.taskId, error);
          return ownFailure?.(task.taskId);
        },
        failure: Promise.resolve(null),
        invokedSlots: [task.slot],
      };
      return handle;
    },
    runScan: async (task, scanIndex, _output, open) => {
      await open(async () => undefined);
      seen.running += 1;
      seen.peak = Math.max(seen.peak, seen.running);
      seen.events.push(`scan ${task.taskId}`);
      try {
        return await scan(task.taskId, scanIndex);
      } finally {
        seen.running -= 1;
      }
    },
    abortTask: async (task, error) => void seen.aborted.set(task.taskId, error),
  };
  return { remote, seen };
}

const sentBoth = async (taskId: number): Promise<ScanResult> => ({ kind: "edges", openedPartitions: [0, 1], sentBytes: 10, invokedSlots: [taskId] });

describe("runGraph", () => {
  it("prepares the finalizer first, completes the inputs a scan sent nothing to, and seals tier by tier", async () => {
    // Scan 1 opens partition 0 alone: reducer 4 must be told its input 1 carries nothing.
    const { remote, seen } = recordingRemote(async (taskId) =>
      taskId === 1 ? { kind: "edges", openedPartitions: [0], sentBytes: 4, invokedSlots: [1] } : sentBoth(taskId),
    );
    const result = await runGraph({ plan: hashJob, remote });
    assert.equal(seen.events[0], "prepare 5 inputs=2 sink");
    assert.deepEqual(seen.events.filter((event) => event.startsWith("prepare")).sort(), [
      "prepare 3 inputs=3 stream",
      "prepare 4 inputs=3 stream",
      "prepare 5 inputs=2 sink",
    ]);
    assert.deepEqual(seen.events.filter((event) => event.startsWith("complete")), ["complete 4 input=1"]);
    // Each reducer's stream goes to the finalizer's port of its edge, and the finalizer is sealed last.
    assert.deepEqual(seen.events.filter((event) => event.startsWith("accept")).sort(), ["accept 5 input=0", "accept 5 input=1"]);
    assert.deepEqual(seen.events.filter((event) => event.startsWith("seal")), ["seal 3", "seal 4", "seal 5"]);
    assert.deepEqual(result.sinks, [{ taskId: 5, output: { kind: "bytes", bytes: new Uint8Array([5]) } }]);
    assert.deepEqual(rootBytes(hashJob, result), new Uint8Array([5]));
    assert.deepEqual(result.invokedSlots.sort((left, right) => left - right), [0, 1, 2, 3, 4, 5]);
    assert.equal(result.timing.openedEdges, 5);
    assert.equal(result.timing.finalizerInputBytes, 2);
  });

  it("starts a scan only within the window of the oldest unfinished one, and runs no more than the bound", async () => {
    const scans = 6;
    const gates = Array.from({ length: scans }, () => deferred());
    const plan = graph([...Array.from({ length: scans }, () => "scan" as const), "reducer"], Array.from({ length: scans }, (_, id) => whole(id, scans)), scans);
    const { remote, seen } = recordingRemote(async (taskId) => {
      await gates[taskId]?.promise;
      return { kind: "edges", openedPartitions: [0], sentBytes: 1, invokedSlots: [taskId] };
    });
    const started = () => seen.events.filter((event) => event.startsWith("scan")).map((event) => Number(event.slice(5)));
    const running = runGraph({ plan, remote, maxActiveIngress: 3, maxActiveScans: 2 });
    await turn();
    assert.deepEqual(started(), [0, 1], "two at once, whatever the window");
    gates[1]?.resolve();
    await turn();
    assert.deepEqual(started(), [0, 1, 2], "scan 0 is the oldest: the window ends at scan 2");
    gates[2]?.resolve();
    await turn();
    assert.deepEqual(started(), [0, 1, 2], "scan 3 is past the window while scan 0 runs");
    gates[0]?.resolve();
    await turn();
    assert.deepEqual(started(), [0, 1, 2, 3, 4]);
    for (const gate of gates) gate.resolve();
    const result = await running;
    assert.deepEqual(started(), [0, 1, 2, 3, 4, 5]);
    assert.equal(seen.peak, 2);
    assert.equal(result.timing.peakSimultaneousScans, 2);
  });

  it("gives scans that send nothing on no window, and their sinks in task order", async () => {
    const plan = graph(["scan", "scan", "scan", "scan"], [], 0, "parquet");
    const { remote, seen } = recordingRemote(async (taskId) => {
      // The later a scan, the sooner it ends.
      for (let turns = 4 - taskId; turns > 0; turns--) await turn();
      return { kind: "sink", output: { kind: "bytes", bytes: new Uint8Array([taskId]) }, invokedSlots: [taskId] };
    });
    const result = await runGraph({ plan, remote, maxActiveIngress: 1 });
    assert.equal(seen.peak, 4);
    assert.deepEqual(result.sinks.map((sink) => sink.taskId), [0, 1, 2, 3]);
    assert.equal(result.timing.openedEdges, 0);
  });

  it("aborts every task when a scan fails, prepared ones through their handles, and throws the failure that caused the rest", async () => {
    const lost = new Error("Network connection lost.");
    const refused = new WcolError("refused", "wcs: unsupported encoding");
    const held = deferred();
    const { remote, seen } = recordingRemote(
      async (taskId) => {
        if (taskId === 1) throw lost;
        await held.promise;
        return sentBoth(taskId);
      },
      // Reducer 4 had failed first, for a reason no retry passes.
      (taskId) => (taskId === 4 ? refused : undefined),
    );
    // As an adapter's abort does, the first to reach a scan ends those still running.
    const abortTask = remote.abortTask;
    remote.abortTask = async (task, error) => {
      await abortTask?.(task, error);
      held.resolve();
    };
    await assert.rejects(runGraph({ plan: hashJob, remote }), (error: unknown) => error === refused);
    assert.deepEqual([...seen.aborted.keys()].sort((left, right) => left - right), [0, 1, 2, 3, 4, 5]);
    assert.ok([...seen.aborted.values()].every((error) => error === lost), "each is aborted with the failure known then");
    assert.ok(!seen.events.some((event) => event.startsWith("seal")));
  });

  it("stops on its signal with the signal's reason", async () => {
    const stop = new AbortController();
    const reason = new WcolError("retryable", "the client went away");
    const { remote, seen } = recordingRemote(async (taskId) => {
      if (taskId === 0) stop.abort(reason);
      await new Promise(() => undefined);
      return sentBoth(taskId);
    });
    // The scans never settle: the abort is bounded, and the job still fails.
    const running = runGraph({ plan: graph(["scan"], [], 0, "parquet"), remote, signal: stop.signal });
    await assert.rejects(running, (error: unknown) => error === reason);
    assert.equal(seen.aborted.get(0), reason);
  });

  it("fails on a stall while the graph runs, telling of it first, and ignores one that comes after", async () => {
    const stalled = deferred<WcolError>();
    const stall = new WcolError("bug", "no task progress in 60 s");
    const told: string[] = [];
    const held = deferred();
    const { remote } = recordingRemote(async (taskId) => {
      await held.promise;
      return sentBoth(taskId);
    });
    remote.abortTask = async () => held.resolve();
    const running = runGraph({ plan: hashJob, remote, stalled: stalled.promise, onStall: async (error) => void told.push(error.message) });
    await turn();
    stalled.resolve(stall);
    await assert.rejects(running, (error: unknown) => error === stall);
    assert.deepEqual(told, [stall.message]);

    const late = deferred<WcolError>();
    const after = recordingRemote(sentBoth);
    await runGraph({ plan: hashJob, remote: after.remote, stalled: late.promise, onStall: async (error) => void told.push(`late ${error.message}`) });
    late.resolve(stall);
    await turn();
    assert.deepEqual(told, [stall.message]);
  });
});
