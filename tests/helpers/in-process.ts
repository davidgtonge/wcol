/**
 * Node's wiring of the in-process host for tests: a Wasm instance per slot as Cloudflare places
 * them, the job's one source read by `readAt`, and spill runs kept in memory.
 */
import type { GraphPlan } from "../../src/runtime/coordinator/job-replay.ts";
import type { ReadAt } from "../../src/runtime/coordinator/plan-dispatch.ts";
import { rootBytes } from "../../src/runtime/coordinator/run-graph.ts";
import { runInProcess, type InProcessRun } from "../../src/runtime/coordinator/in-process.ts";
import { slotWasm } from "../../src/runtime/host/wasm-node.ts";
import { createMemoryR2SpillBucket } from "./memory-r2-spill-bucket.ts";

/** Run `graph` here; `bytes` is what its root wrote. */
export async function runLocalGraph(graph: GraphPlan, readAt: ReadAt, options: Partial<InProcessRun> = {}) {
  const bucket = createMemoryR2SpillBucket();
  const result = await runInProcess(graph, {
    instance: slotWasm,
    readAt: (_source, offset, length) => readAt(offset, length),
    spill: () => ({ bucket }),
    ...options,
  });
  return { ...result, bytes: rootBytes(graph, result) };
}
