/** The job record's node count, from the slots an attempt used. */
import { COORDINATOR_SLOT } from "../../../src/runtime/execution-graph.ts";
import { updateAttempt } from "./ledger.ts";
import type { GraphJobContext } from "./context.ts";

/** Records how many nodes `attempt` used, while it holds the job; one that ran wholly on the coordinator used one. */
export async function rememberSlots(ctx: GraphJobContext, jobId: string, attempt: number, slots: readonly number[]): Promise<void> {
  const nodeCount = Math.max(1, new Set(slots.filter((slot) => slot !== COORDINATOR_SLOT)).size);
  await updateAttempt(ctx, jobId, attempt, (record) => ({ ...record, nodeCount }));
}
