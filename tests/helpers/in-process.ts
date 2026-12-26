/**
 * Node's wiring of the in-process host for tests: a Wasm instance per slot as Cloudflare places
 * them, the job's one source read by `readAt`, and spill runs kept in memory.
 */
import type { GraphPlan } from "../../src/runtime/coordinator/job-replay.ts";
import type { ReadAt } from "../../src/runtime/coordinator/plan-dispatch.ts";
import { rootBytes, runGraph, type GraphResult, type GraphRunOptions } from "../../src/runtime/coordinator/run-graph.ts";
import { createInProcessRemote, type InProcessOptions } from "../../src/runtime/coordinator/in-process.ts";
import { localWork } from "../../src/runtime/coordinator/unit-claims.ts";
import { slotWasm } from "../../src/runtime/host/wasm-node.ts";
import { createMemoryR2SpillBucket } from "./memory-r2-spill-bucket.ts";

export type InProcessRun = Omit<InProcessOptions, "nextUnit"> &
  Pick<GraphRunOptions, "openingConcurrency" | "maxActiveIngress" | "maxActiveScans" | "finalizerInputBytes" | "signal">;

/**
 * Run `graph` in this thread: the one runner on a fresh in-process adapter, its scans
 * balancing their units here.
 */
export async function runInProcess(graph: GraphPlan, options: InProcessRun): Promise<GraphResult & { peakPipeBytes: number }> {
  const remote = createInProcessRemote({ ...options, nextUnit: localWork(graph.tasks) });
  const result = await runGraph({
    plan: graph,
    remote,
    openingConcurrency: options.openingConcurrency,
    maxActiveIngress: options.maxActiveIngress,
    maxActiveScans: options.maxActiveScans,
    finalizerInputBytes: options.finalizerInputBytes,
    signal: options.signal,
  });
  return { ...result, peakPipeBytes: remote.peakPipeBytes() };
}

/** Run `graph` here; `bytes` is what its root wrote. */
export async function runLocalGraph(graph: GraphPlan, readAt: ReadAt, options: Partial<InProcessRun> = {}) {
  const bucket = createMemoryR2SpillBucket();
  const result = await runInProcess(graph, {
    instance: slotWasm,
    readAt: (_source, offset, length) => readAt(offset, length),
    spill: (task) => ({ bucket, keyPrefix: `t${task.taskId}/` }),
    ...options,
  });
  return { ...result, bytes: rootBytes(graph, result) };
}
