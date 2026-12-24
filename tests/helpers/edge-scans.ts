import { portCount } from "../../src/runtime/execution-graph.ts";
import { type PreparedTask, type RunnableTask, type ScanOutput, type ScanResult } from "../../src/runtime/coordinator/run-graph.ts";
import { claimingReadAt } from "../../src/runtime/host/claim-read.ts";
import { runScanStreamPool } from "../../src/runtime/host/run-scan-stream-pool.ts";
import type { PoolWasm } from "../../src/runtime/host/wasm-stream.ts";

type EdgeConsumer = Pick<PreparedTask, "accept">;

/**
 * Hash scans run in this process, for reducers that are not the in-process host's own. A scan can
 * start while its reducers are still being prepared: each of its edges waits for `ready`.
 */
export function createEdgeScans(options: {
  wasm: PoolWasm;
  readAt: (offset: number, length: number) => Promise<Uint8Array>;
  nextUnit: (taskId: number) => number | null | Promise<number | null>;
}) {
  const reducers = new Map<number, { promise: Promise<EdgeConsumer>; resolve: (reducer: EdgeConsumer) => void }>();
  const reducerFor = (taskId: number) => {
    let reducer = reducers.get(taskId);
    if (!reducer) {
      let resolve!: (reducer: EdgeConsumer) => void;
      const promise = new Promise<EdgeConsumer>((done) => (resolve = done));
      reducer = { promise, resolve };
      reducers.set(taskId, reducer);
    }
    return reducer;
  };
  return {
    ready: (taskId: number, reducer: EdgeConsumer) => reducerFor(taskId).resolve(reducer),
    async runScan(task: RunnableTask, scanIndex: number, output: ScanOutput): Promise<Extract<ScanResult, { kind: "edges" }>> {
      if (output.kind !== "edges") throw new Error("a hash scan sends edges");
      const openedPartitions: number[] = [];
      const edges: Promise<void>[] = [];
      const ran = await runScanStreamPool({
        wasm: options.wasm,
        program: task.program,
        partitionCount: portCount(output.destinations),
        readAt: claimingReadAt((_source, offset, length) => options.readAt(Number(offset), length), () => options.nextUnit(task.taskId)),
        onPartitionStream: (partition, body) => {
          const destination = output.destinations.find((item) => item.partition === partition);
          if (!destination) throw new Error(`scan missing destination ${partition}`);
          openedPartitions.push(partition);
          edges.push(reducerFor(destination.taskId).promise.then((reducer) => reducer.accept(scanIndex, body)));
        },
      });
      await Promise.all(edges);
      return { kind: "edges", openedPartitions, sentBytes: ran.profile.outputBytes, invokedSlots: [task.slot] };
    },
  };
}
