/** The job record's node count, from the slots an attempt uses. */
import { COORDINATOR_SLOT, type TaskKind } from "../../../src/runtime/execution-graph.ts";
import type { JobPlan } from "../../../src/runtime/coordinator/plan-dispatch.ts";
import type { ReducerRuntime } from "../node/session.ts";
import { updateAttempt } from "./ledger.ts";
import type { GraphJobContext } from "./context.ts";
import { nodeTasks } from "./plan.ts";
import type { GraphJobRecord } from "./record.ts";

/** How many nodes `slots` reach: one past the highest, as the planner numbers nodes from 0. Pure. */
export function nodesReached(slots: readonly number[]): number {
  return slots.reduce((most, slot) => (slot === COORDINATOR_SLOT ? most : Math.max(most, slot + 1)), 0);
}

/**
 * The nodes the next attempt would stop, were `job`'s lost now: those of `plan`, its first graph,
 * and those its record tells of. An attempt opens none past them before its record does. Pure.
 */
export function knownNodes(job: Pick<GraphJobRecord, "nodeCount">, plan: JobPlan): number {
  return Math.max(job.nodeCount, nodesReached(nodeTasks(plan).map((task) => task.slot)));
}

/** The slots at which `tasks` ran on nodes: not on the coordinator, nor in a reducer's container. Pure. */
export function nodeSlots(tasks: readonly { readonly slot: number; readonly kind: TaskKind }[], reducers: ReducerRuntime): number[] {
  const onNodes = tasks.filter((task) => task.slot !== COORDINATOR_SLOT && (task.kind !== "reducer" || reducers === "node"));
  return [...new Set(onNodes.map((task) => task.slot))];
}

/** Records how many nodes `attempt` uses, one that runs wholly on the coordinator using one: whether it still held the job. */
export async function rememberSlots(ctx: GraphJobContext, jobId: string, attempt: number, slots: readonly number[]): Promise<boolean> {
  const nodeCount = Math.max(1, nodesReached(slots));
  return (await updateAttempt(ctx, jobId, attempt, (record) => ({ ...record, nodeCount }))) !== undefined;
}
