import { isSharedJob } from "../job-id.ts";
import { keepNodeWasm, objectWasm, takeNodeWasm, type ObjectWasm } from "../wasm.ts";
import { emptyHashIngress, type GraphDoLocationHint, type GraphTaskEnv, type GraphTaskNode, type HashIngressHolder, type ReducerNode } from "./types.ts";
import { WcolError } from "../../../src/runtime/error-class.ts";

const GRAPH_DO_LOCATION_HINTS = new Set<string>(["wnam", "enam", "sam", "weur", "eeur", "apac", "oc", "afr", "me"]);

/**
 * Where new Durable Objects are created: `WCOL_DO_LOCATION_HINT`, near the data bucket, so
 * scans, their coordinator and R2 share a region. A hint only places an object on first
 * access; an existing object stays where it is.
 */
export function doLocation(env: { WCOL_DO_LOCATION_HINT?: string }): { locationHint: GraphDoLocationHint } | undefined {
  const raw = env.WCOL_DO_LOCATION_HINT?.trim();
  if (!raw) return undefined;
  if (!GRAPH_DO_LOCATION_HINTS.has(raw)) throw new WcolError("bug", `invalid WCOL_DO_LOCATION_HINT: ${raw}`);
  return { locationHint: raw as GraphDoLocationHint };
}

/** One attempt of a job. */
export type JobAttempt = { jobId: string; executionAttempt: number };

/**
 * Whether work for `params` is already dead on this node: its attempt was `aborted` here, or
 * a newer attempt of the same job holds the node. An RPC can arrive after the abort that
 * should have stopped it; it must fail at once, not hold the node or wait for a session.
 */
export function attemptSuperseded(aborted: JobAttempt | null, execution: JobAttempt | null, params: JobAttempt): boolean {
  if (aborted?.jobId === params.jobId && aborted.executionAttempt >= params.executionAttempt) return true;
  return execution?.jobId === params.jobId && execution.executionAttempt > params.executionAttempt;
}

/** Error prefix for a node instance that resets itself because it is from an old deploy. */
export const STALE_NODE_MARK = "stale node instance:";
/** Error prefix for a call from a coordinator still on an older deploy (a rollout in progress). */
export const STALE_COORDINATOR_MARK = "stale coordinator:";

/**
 * How a node treats a call from a coordinator on deploy `coordinator`. An instance can outlive
 * its deploy and would run old code against new programs: it resets (`node-stale`). During a
 * rollout the coordinator can be the old side instead; the node refuses that call but keeps
 * its state (`coordinator-stale`), since resetting a current node helps no one. Deploy ids
 * start with their deploy time in base 36 (scripts/deploy-worker.ts); ids without one, and
 * unset ids (local runs, tests), keep the older rule: any mismatch resets the node.
 */
export type DeployCheck =
  | { readonly kind: "current" }
  | { readonly kind: "node-stale"; readonly message: string }
  | { readonly kind: "coordinator-stale"; readonly message: string };

export function checkDeploy(mine: string | undefined, coordinator: string | undefined): DeployCheck {
  if (!mine || !coordinator || mine === coordinator) return { kind: "current" };
  const mineAt = deployTime(mine);
  const coordinatorAt = deployTime(coordinator);
  if (mineAt !== null && coordinatorAt !== null && coordinatorAt < mineAt) {
    return { kind: "coordinator-stale", message: `${STALE_COORDINATOR_MARK} deploy ${coordinator}, node is on ${mine}` };
  }
  return { kind: "node-stale", message: `${STALE_NODE_MARK} deploy ${mine}, coordinator is on ${coordinator}` };
}

function deployTime(id: string): number | null {
  const prefix = id.split("-")[0] ?? "";
  if (!/^[0-9a-z]+$/.test(prefix)) return null;
  const at = Number.parseInt(prefix, 36);
  return Number.isFinite(at) ? at : null;
}

/** The Durable Object name of plan slot `slot` in one job attempt: fresh objects per attempt. */
export function graphSlotObjectName(jobId: string, attempt: number, slot: number): string {
  return `graph:${jobId}:a${attempt}:s${slot}`;
}

/**
 * The name of the object whose container reduces at plan slot `slot`: for a job on the shared
 * objects, that of every such job of deploy `deployId`, which keeps its container between them.
 * Its nodes are its own all the same.
 */
export function containerObjectName(jobId: string, attempt: number, slot: number, deployId: string | undefined): string {
  return isSharedJob(jobId) ? `shared:${deployId ?? ""}:a${attempt}:s${slot}` : graphSlotObjectName(jobId, attempt, slot);
}

export function graphNodeStub(env: GraphTaskEnv, jobId: string, attempt: number, slot: number): GraphTaskNode {
  const id = env.WCOL_NODE.idFromName(graphSlotObjectName(jobId, attempt, slot));
  return env.WCOL_NODE.get(id, doLocation(env)) as unknown as GraphTaskNode;
}

/** Where a job's hash reducers run: node Durable Objects, or containers (`reducer-container.ts`). */
export type ReducerRuntime = "node" | "container";

/** The reducer at plan slot `slot`, wherever this job's reducers run. */
export function reducerStub(
  env: GraphTaskEnv,
  jobId: string,
  attempt: number,
  slot: number,
  runtime: ReducerRuntime,
): ReducerNode {
  switch (runtime) {
    case "node":
      return graphNodeStub(env, jobId, attempt, slot);
    case "container": {
      const containers = env.WCOL_REDUCER_CONTAINER;
      if (!containers) throw new WcolError("bug", "container reducers need the WCOL_REDUCER_CONTAINER binding");
      const id = containers.idFromName(containerObjectName(jobId, attempt, slot, env.WCOL_DEPLOY_ID));
      return containers.get(id, doLocation(env)) as unknown as ReducerNode;
    }
  }
}

/** A task's Wasm, as the task sees it: the node gives it up. */
export type NodeWasm = Pick<ObjectWasm, "load" | "ended">;

/**
 * Abort a hash attempt only after this long with no progress.
 * Activity renews the deadline. The alarm checks it before aborting.
 */
export const NODE_HASH_LEASE_MS = 10 * 60 * 1000;

/**
 * One graph of a job's attempt: the step of index `step`, or the last graph, which is no step
 * (`runJob`). They run one after another on the same nodes, each node taking at most one task
 * of each.
 */
export type AttemptGraph = JobAttempt & { step: number | undefined };

/** One in-flight execution on a node. A second claim is rejected until this one releases. */
export type NodeExecution = AttemptGraph & {
  id: number;
  expiresAt: number;
};

/** What holds a node while one execution runs on it. */
export type HeldNode = {
  readonly kind: "held";
  readonly execution: NodeExecution;
  /** Aborted when the node releases the execution: work still running for it must stop. */
  readonly abort: AbortController;
  /** The execution's hash session, if it is a reducer's: the edges it takes, and its latch. */
  readonly ingress: HashIngressHolder;
  /**
   * The execution's own Wasm, taken if its task loads it and given up when the node releases it:
   * to the isolate's next task (`keepNodeWasm`) if its own ended well, else to nobody. A resident
   * session keeps the instance it was loaded into (`ResidentGraph`).
   */
  readonly wasm: ObjectWasm;
  /** The execution that held the node before this one, if any. */
  readonly before: SessionEnd | null;
};

/**
 * Who holds a node object. `unclaimed`: nothing has run on this instance yet. `held`: one
 * execution runs, and a second claim is refused until it releases. `released`: the last one ended.
 */
export type NodeHold = { readonly kind: "unclaimed" } | HeldNode | { readonly kind: "released"; readonly end: SessionEnd };

/** The last execution to end on the node, if one has. */
export function lastEndOf(hold: NodeHold): SessionEnd | null {
  switch (hold.kind) {
    case "unclaimed":
      return null;
    case "held":
      return hold.before;
    case "released":
      return hold.end;
  }
}

/** The hold of a new execution, `nextId`, for `params`. A held node refuses it. */
export function claimNode(
  hold: NodeHold,
  nextId: number,
  params: JobAttempt & { step?: number },
  now = Date.now(),
): HeldNode {
  if (hold.kind === "held") {
    throw new WcolError("retryable", `node is executing ${hold.execution.jobId} attempt ${hold.execution.executionAttempt}`);
  }
  return {
    kind: "held",
    execution: { id: nextId, jobId: params.jobId, executionAttempt: params.executionAttempt, step: params.step, expiresAt: now + NODE_HASH_LEASE_MS },
    abort: new AbortController(),
    ingress: emptyHashIngress(),
    wasm: objectWasm(takeNodeWasm, keepNodeWasm),
    before: lastEndOf(hold),
  };
}

/**
 * Release only the execution this cleanup still owns: the node after execution `executionId`
 * ended for `reason`, and the hold it gave up. A late `finally` from an older task gets the
 * hold unchanged, and `released: null`.
 */
export function releaseNode(
  hold: NodeHold,
  executionId: number,
  reason: EndReason,
  now = Date.now(),
): { hold: NodeHold; released: HeldNode | null } {
  if (hold.kind !== "held" || hold.execution.id !== executionId) return { hold, released: null };
  const { id, jobId, executionAttempt, step } = hold.execution;
  return { hold: { kind: "released", end: { id, jobId, executionAttempt, step, reason, at: now } }, released: hold };
}

export function touchNodeLease(execution: NodeExecution, now = Date.now()): void {
  execution.expiresAt = now + NODE_HASH_LEASE_MS;
}

/**
 * When the node's alarm is due, epoch ms: as the lease of the execution that holds it runs out,
 * else as its resident session does. Null where neither is there: nothing is left to end.
 */
export function alarmDue(hold: NodeHold, resident: { readonly expiresAt: number } | null): number | null {
  return (hold.kind === "held" ? hold.execution : resident)?.expiresAt ?? null;
}

/** Why an execution let go of its node. After `stream settled` alone, its task's reader has its result or failure. */
export type EndReason =
  | "stream settled"
  | "runTask failed"
  | "prepareTask failed"
  | "resident graph load finished"
  | "resident K-means normalized"
  | "resident K-means round finished"
  | "parquet shard finished"
  | "concat finished"
  | "abortAttempt"
  | "lease expired"
  | "a later job came"
  | "storage purged";

export type SessionEnd = AttemptGraph & {
  id: number;
  reason: EndReason;
  at: number;
};

export function sameNodeAttempt(execution: JobAttempt, params: JobAttempt): boolean {
  return execution.jobId === params.jobId && execution.executionAttempt === params.executionAttempt;
}

export function sameAttemptGraph(execution: AttemptGraph, params: AttemptGraph): boolean {
  return sameNodeAttempt(execution, params) && execution.step === params.step;
}
