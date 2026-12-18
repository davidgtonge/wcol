/** The job record's node count, from the slots an attempt used. */
import { COORDINATOR_SLOT } from "../../../src/runtime/coordinator/execution-graph.ts";
import { type GraphJobContext, jobKey, requireJobRecord } from "./record.ts";

/** Records how many nodes an attempt used; one that ran wholly on the coordinator used one. */
export async function rememberSlots(ctx: GraphJobContext, jobId: string, slots: readonly number[]): Promise<void> {
  const record = requireJobRecord(await ctx.store.get(jobKey(jobId)));
  record.nodeCount = Math.max(1, new Set(slots.filter((slot) => slot !== COORDINATOR_SLOT)).size);
  record.updatedAt = Date.now();
  await ctx.store.put(jobKey(jobId), record);
}
