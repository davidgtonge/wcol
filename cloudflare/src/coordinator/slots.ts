/** The job record's node count, from the slots an attempt used. */
import { COORDINATOR_SLOT } from "../../../src/runtime/coordinator/execution-graph.ts";
import { updateAttempt } from "./ledger.ts";
import type { GraphJobContext } from "./record.ts";

/** Records how many nodes `attempt` used, while it holds the job; one that ran wholly on the coordinator used one. */
export async function rememberSlots(ctx: GraphJobContext, jobId: string, attempt: number, slots: readonly number[]): Promise<void> {
  await updateAttempt(ctx, jobId, attempt, (record) => {
    record.nodeCount = Math.max(1, new Set(slots.filter((slot) => slot !== COORDINATOR_SLOT)).size);
  });
}
