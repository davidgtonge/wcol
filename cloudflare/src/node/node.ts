/**
 * One node Durable Object. Accept a program and port bindings, then call run().
 * Job records, publication, and recovery stay on the coordinator.
 */

import { DurableObject } from "cloudflare:workers";
import { coloOnce } from "../colo.ts";
import { errorReceipt, WcolError, type ErrorReceipt } from "../../../src/runtime/error-class.ts";
import {
  abortAttemptOnNode,
  acceptEdgeOnNode,
  refuseScanEdge,
  completeScanOnNode,
  prepareTaskOnNode,
  sealInputsOnNode,
} from "./reducer.ts";
import {
  endResidentSession,
  isResidentSession,
  loadResidentSession,
  normalizeResident,
  requireResidentSession,
  residentOfAttempt,
  runResidentRound,
  type ResidentKMeansSession,
} from "./resident-kmeans.ts";
import { runConcatTaskOnNode, runParquetShardTaskOnNode } from "./run.ts";
import { runTaskOnNode } from "./scan.ts";
import { coordinatorHeartbeat } from "./heartbeat.ts";
import {
  alarmDue,
  attemptSuperseded,
  checkDeploy,
  claimNode,
  lastEndOf,
  releaseNode,
  sameAttemptGraph,
  sameNodeAttempt,
  touchNodeLease,
  type AttemptGraph,
  type EndReason,
  type HeldNode,
  type JobAttempt,
  type NodeExecution,
  type NodeHold,
  type NodeWasm,
} from "./session.ts";
import {
  releaseHashIngress,
  type AcceptEdgeParams,
  type CompleteScanParams,
  type GraphTaskEnv,
  type GraphTaskNode,
  type HashIngressHolder,
  type PrepareTaskParams,
  type ReducerPlacementFacts,
  type RunConcatTaskParams,
  type RunParquetShardParams,
  type RunTaskParams,
  type ResidentKMeansLoadParams,
  type ResidentKMeansNormalizeParams,
  type ResidentKMeansRoundParams,
  type ResidentKMeansReleaseParams,
} from "./types.ts";

export { graphNodeStub, graphSlotObjectName } from "./session.ts";
export { r2Bucket, sourceBucket } from "./program.ts";
export type {
  GraphJobSource,
  GraphTaskEnv,
  GraphTaskNode,
  HashIngressHolder,
  RunTaskParams,
} from "./types.ts";

/**
 * A node runs one execution at a time; a claim on a busy node waits this long for it to
 * finish (two tasks of one attempt planned on the same slot) before failing. Also bounds
 * how long an edge that arrives before its reducer is prepared waits for that reducer's session.
 */
const NODE_CLAIM_WAIT_MS = 120 * 1000;

/** How long an aborted node has for its answer and its error records before it is destroyed. */
const ABORTED_NODE_MS = 2_000;

/** Graph task execution on a node Durable Object. */
export class WcolNode extends DurableObject<GraphTaskEnv> implements GraphTaskNode {
  /** Who holds the node. Every change of it goes through `claim` and `releaseOwned`. */
  private hold: NodeHold = { kind: "unclaimed" };
  /**
   * A K-means job's resident session. It outlives the executions that load and ask it, so it is
   * no part of `hold`: a claim by another job or attempt, its own release, or its time, ends it.
   */
  private residentKMeans: ResidentKMeansSession | null = null;
  /**
   * The attempt this node was last told to abort, whose late RPCs fail at once. One at most: the
   * object serves one attempt at a time (`graphSlotObjectName`).
   */
  private aborted: JobAttempt | null = null;
  /**
   * The first failure here of the last attempt to have one, for the abort that follows it. It
   * outlives the execution that failed: the abort arrives after that execution released the node.
   */
  private failure: { readonly of: JobAttempt; readonly receipt: ErrorReceipt } | undefined;
  private nextExecutionId = 1;

  private get execution(): NodeExecution | null {
    return this.hold.kind === "held" ? this.hold.execution : null;
  }

  /**
   * An instance from an earlier deploy can outlive it (it is not evicted while it has I/O
   * pending), and would run old code against new programs. Reset it: the caller's retry
   * reaches a fresh instance of this object on the current deploy.
   */
  private resetIfStale(deployId: string | undefined): void {
    const check = checkDeploy(this.env.WCOL_DEPLOY_ID, deployId);
    if (check.kind === "current") return;
    if (check.kind === "coordinator-stale") throw new WcolError("retryable", check.message);
    const reason = check.message;
    console.warn(JSON.stringify({ event: "stale_node_reset", doId: this.ctx.id.toString().slice(0, 8), reason }));
    // The object is aborted next, so the drop is not awaited: its failure is logged.
    void this.dropResidentKMeans().catch((error: unknown) => {
      console.warn(JSON.stringify({ event: "stale_node_resident_drop_failed", error: String(error) }));
    });
    if (this.hold.kind === "held") releaseHashIngress(this.hold.ingress, new WcolError("retryable", reason));
    this.ctx.abort(reason);
    throw new WcolError("retryable", reason);
  }

  /** Resolved on every claim, release, and reducer session start; waiters re-check. */
  private readonly stateWaiters: Array<() => void> = [];

  private stateChanged(): void {
    for (const wake of this.stateWaiters.splice(0)) wake();
  }

  /** Wait until `ready()` holds, at most `ms`. Re-checked on each state change. */
  private async whenReady(ready: () => boolean, ms: number): Promise<void> {
    const deadline = Date.now() + ms;
    while (!ready()) {
      const left = deadline - Date.now();
      if (left <= 0) return;
      await new Promise<void>((resolve) => {
        const timer = setTimeout(resolve, left);
        this.stateWaiters.push(() => {
          clearTimeout(timer);
          resolve();
        });
      });
    }
  }

  /** A node runs one execution at a time: wait for the current one, then claim. */
  private async claim(params: JobAttempt & { step?: number; deployId?: string }): Promise<HeldNode> {
    this.resetIfStale(params.deployId);
    this.refuseSuperseded(params);
    // The shared objects serve one job at a time: what is left here is of one that has ended.
    if (this.execution && this.execution.jobId !== params.jobId) this.endExecution(this.execution, "a later job came");
    await this.whenReady(() => this.execution === null || attemptSuperseded(this.aborted, this.execution, params), NODE_CLAIM_WAIT_MS);
    this.refuseSuperseded(params);
    if (this.residentKMeans && !residentOfAttempt(this.residentKMeans, params)) await this.dropResidentKMeans();
    // Throws "node is executing" if the bound passed with the node still busy.
    const held = claimNode(this.hold, this.nextExecutionId, params);
    this.nextExecutionId += 1;
    this.hold = held;
    this.stateChanged();
    return held;
  }

  /**
   * Scans start alongside reducer setup, so an edge can arrive before its graph's reducer is
   * prepared here, when this node may still hold or remember a step before it. Wait for the
   * session instead of refusing; a graph whose task already ended here will not come back.
   * `use` starts in the same turn as the last check, so the session cannot end between them.
   */
  private async withSession<T>(params: AttemptGraph, use: (ingress: HashIngressHolder) => T | Promise<T>): Promise<T> {
    await this.refuseLostSession(params);
    await this.whenReady(() => {
      const { hold } = this;
      const ended = lastEndOf(hold);
      return (
        (hold.kind === "held" && sameAttemptGraph(hold.execution, params) && hold.ingress.session !== null) ||
        (ended !== null && sameAttemptGraph(ended, params)) ||
        attemptSuperseded(this.aborted, this.execution, params)
      );
    }, NODE_CLAIM_WAIT_MS);
    this.refuseSuperseded(params);
    return use(this.requireActive(params).ingress);
  }

  /**
   * If this object's instance was replaced after it was prepared, the session went with it, and
   * nobody prepares an attempt's object twice: an edge would wait here for nothing. A claim arms
   * the lease alarm, and storage outlives the instance, so an alarm found before this instance's
   * first claim is an earlier one's.
   */
  private async refuseLostSession(params: JobAttempt): Promise<void> {
    const claimed = () => this.hold.kind !== "unclaimed";
    if (claimed()) return;
    const armed = await this.ctx.storage.getAlarm();
    if (armed === null || claimed()) return;
    throw new WcolError("retryable", `this node object restarted and lost its session of ${params.jobId} attempt ${params.executionAttempt}`);
  }

  private refuseSuperseded(params: JobAttempt): void {
    const resident = this.residentKMeans;
    const residentSuperseded = resident?.jobId === params.jobId && resident.attempt > params.executionAttempt;
    if (!residentSuperseded && !attemptSuperseded(this.aborted, this.execution, params)) return;
    throw new WcolError("retryable", `hash attempt ${params.executionAttempt} of ${params.jobId} was aborted or superseded on this node`);
  }

  /**
   * What `execution`'s task calls as it makes progress: it renews this node's lease and, through
   * a throttled heartbeat, its attempt's liveness on the coordinator (`coordinator/renewal.ts`).
   */
  private progress(execution: NodeExecution, heartbeatMs: number): () => void {
    const beat = coordinatorHeartbeat(this.env, execution, heartbeatMs);
    return () => {
      if (!this.owns(execution.id)) return;
      touchNodeLease(execution);
      beat();
    };
  }

  /** A task of `execution` failed: the cause, unless the attempt was already told to stop. */
  private noteFailure(execution: NodeExecution, error: unknown): void {
    if (attemptSuperseded(this.aborted, null, execution)) return;
    if (this.failure && sameNodeAttempt(this.failure.of, execution)) return;
    const { jobId, executionAttempt } = execution;
    this.failure = { of: { jobId, executionAttempt }, receipt: errorReceipt(error) };
  }

  private owns(executionId: number): boolean {
    return this.execution?.id === executionId;
  }

  /**
   * `execution` still holds the node. Asked after an await of its task's setup: an abort or the
   * lease alarm may have released the node meanwhile, and what is made then, a session or a
   * Wasm instance, is on a node that nothing releases.
   */
  private requireHeld(execution: NodeExecution): void {
    if (this.owns(execution.id)) return;
    throw new WcolError("retryable", `attempt ${execution.executionAttempt} of ${execution.jobId} was released on this node before its task was prepared`);
  }

  /**
   * `held`'s Wasm, for its task. A task released before it came to load it gets none: the instance
   * would be one nobody drops.
   */
  private wasmOf({ execution, wasm }: HeldNode): NodeWasm {
    return {
      load: async () => {
        this.requireHeld(execution);
        return wasm.load();
      },
    };
  }

  /**
   * Release the node if execution `executionId` still holds it. Releasing frees the node for the
   * next claim, so work still running for the old execution must stop: a scan that kept going
   * held its own Wasm instance beside the next scan's, past the isolate's memory limit.
   */
  private releaseOwned(executionId: number, reason: EndReason): void {
    const { hold, released } = releaseNode(this.hold, executionId, reason);
    if (!released) return;
    this.hold = hold;
    released.abort.abort(new WcolError("retryable", `node execution released: ${reason}`));
    releaseHashIngress(released.ingress);
    released.wasm.reset();
    void this.rearm().catch(() => undefined);
    this.stateChanged();
  }

  /** End `execution`, which holds the node, and what waits on its session. */
  private endExecution(execution: NodeExecution, reason: EndReason): void {
    if (this.hold.kind !== "held") return;
    const { jobId, executionAttempt } = execution;
    abortAttemptOnNode(this.hold.ingress, { jobId, executionAttempt, error: `hash attempt ended: ${reason}` });
    this.releaseOwned(execution.id, reason);
  }

  /** Cleanup runs only while this id still owns the node. A later session is left alone. */
  private persist(executionId: number, promise: Promise<unknown>): void {
    this.ctx.waitUntil(promise.finally(() => this.releaseOwned(executionId, "stream settled")));
  }

  /**
   * Run a diagnostic write on past the task that made it. Unlike `persist` it does not hold the
   * node; it holds this object in memory (`durable_object_io_tasks_prevent_eviction`), so the
   * write lands after the task's output, and the job, have ended.
   */
  private readonly background = (write: Promise<unknown>): void => this.ctx.waitUntil(write);

  /**
   * Set the alarm for what the node has now (`alarmDue`), after every change of that. It only
   * backstops a hung node or a K-means job that went away. `allowUnconfirmed` lets an RPC reply
   * without waiting for these storage writes to be confirmed (the output gate). Without it on the
   * delete, a finished reducer's answer to its seal waits on any write of the object that is
   * stuck, and is lost when the platform resets the object for that write.
   */
  private async rearm(): Promise<void> {
    const due = alarmDue(this.hold, this.residentKMeans);
    if (due === null) await this.disarm();
    else await this.ctx.storage.setAlarm(due, { allowUnconfirmed: true });
  }

  /** Set the lease alarm of `execution`, which has claimed the node. */
  private async arm(execution: NodeExecution): Promise<void> {
    await this.rearm();
    this.requireHeld(execution);
  }

  private async disarm(): Promise<void> {
    await this.ctx.storage.deleteAlarm({ allowUnconfirmed: true }).catch(() => undefined);
  }

  /** The hold of `params`'s graph, which must be the one that holds the node now. */
  private requireActive(params: AttemptGraph): HeldNode {
    const { hold } = this;
    if (hold.kind === "held" && sameAttemptGraph(hold.execution, params)) {
      touchNodeLease(hold.execution);
      return hold;
    }
    const named = (graph: AttemptGraph) => `job ${graph.jobId} attempt ${graph.executionAttempt} step ${graph.step ?? "none"}`;
    const current = hold.kind === "held" ? `current id ${hold.execution.id} ${named(hold.execution)}` : "no current execution";
    const ended = lastEndOf(hold);
    const last = ended ? `last end id ${ended.id} ${named(ended)} reason ${ended.reason}` : "no prior end";
    throw new WcolError("retryable", `hash attempt is not the active node session; rpc ${named(params)}; ${current}; ${last}`);
  }

  /** One hash scan. Returns a streaming RPC body when the scan finishes. */
  async runTask(params: RunTaskParams) {
    const enteredAt = Date.now();
    const held = await this.claim(params);
    const { execution, abort } = held;
    const claimedAt = Date.now();
    try {
      await this.arm(execution);
      return await runTaskOnNode({
        env: this.env,
        wasm: this.wasmOf(held),
        params,
        timing: { enteredAt, claimedAt, armedAt: Date.now() },
        durableObjectId: this.ctx.id.toString(),
        waitUntil: (promise) => this.persist(execution.id, promise),
        hooks: {
          onActivity: this.progress(execution, params.heartbeatMs),
          signal: abort.signal,
        },
      });
    } catch (error) {
      this.releaseOwned(execution.id, "runTask failed");
      throw error;
    }
  }

  async loadResidentKMeans(params: ResidentKMeansLoadParams) {
    const held = await this.claim(params);
    const { execution, abort } = held;
    try {
      await this.dropResidentKMeans();
      await this.arm(execution);
      const session = await loadResidentSession({
        env: this.env,
        wasm: this.wasmOf(held),
        params,
        rpcAt: Date.now(),
        background: this.background,
        onActivity: this.progress(execution, params.heartbeatMs),
        signal: abort.signal,
      });
      // A session kept for an attempt that was stopped meanwhile would have no alarm to end it.
      if (!this.owns(execution.id)) await session.graph.release();
      this.requireHeld(execution);
      this.residentKMeans = session;
      return { moments: session.graph.metadata };
    } finally {
      this.releaseOwned(execution.id, "resident graph load finished");
    }
  }

  async normalizeResidentKMeans(params: ResidentKMeansNormalizeParams) {
    const { execution } = await this.claim(params);
    try {
      await normalizeResident(requireResidentSession(this.residentKMeans, params), params);
      return { ready: true as const };
    } finally {
      this.releaseOwned(execution.id, "resident K-means normalized");
    }
  }

  async runResidentKMeansRound(params: ResidentKMeansRoundParams) {
    const { execution } = await this.claim(params);
    try {
      return await runResidentRound(requireResidentSession(this.residentKMeans, params), params);
    } finally {
      this.releaseOwned(execution.id, "resident K-means round finished");
    }
  }

  async releaseResidentKMeans(params: ResidentKMeansReleaseParams) {
    if (!isResidentSession(this.residentKMeans, params)) return;
    await this.endResidentKMeans();
  }

  /** Drop the resident session, if there is one, and set the alarm for what is left. */
  private async endResidentKMeans(): Promise<void> {
    await this.dropResidentKMeans();
    await this.rearm();
  }

  /** Drop the resident session, if there is one, for a caller that sets the alarm itself or needs none. */
  private async dropResidentKMeans(): Promise<void> {
    const session = this.residentKMeans;
    this.residentKMeans = null;
    if (session) await endResidentSession(session, this.env.OUTPUT);
  }

  async runParquetShardTask(params: RunParquetShardParams) {
    const held = await this.claim(params);
    const { execution, abort } = held;
    try {
      await this.arm(execution);
      return await runParquetShardTaskOnNode({
        env: this.env,
        wasm: this.wasmOf(held),
        params,
        background: this.background,
        onActivity: this.progress(execution, params.heartbeatMs),
        signal: abort.signal,
      });
    } finally {
      this.releaseOwned(execution.id, "parquet shard finished");
    }
  }

  async runConcatTask(params: RunConcatTaskParams) {
    const held = await this.claim(params);
    const { execution, abort } = held;
    try {
      await this.arm(execution);
      return await runConcatTaskOnNode({ env: this.env, wasm: this.wasmOf(held), params, signal: abort.signal });
    } finally {
      this.releaseOwned(execution.id, "concat finished");
    }
  }

  async prepareTask(params: PrepareTaskParams) {
    const held = await this.claim(params);
    const { execution, ingress } = held;
    try {
      await this.arm(execution);
      const handle = await prepareTaskOnNode({
        env: this.env,
        wasm: this.wasmOf(held),
        params,
        holder: ingress,
        durableObjectId: this.ctx.id.toString(),
        waitUntil: (promise) => this.persist(execution.id, promise),
        background: this.background,
        hooks: {
          onActivity: this.progress(execution, params.heartbeatMs),
          onFailure: (error) => this.noteFailure(execution, error),
        },
      });
      // Edges that arrived before this reducer was ready are waiting on its session.
      this.stateChanged();
      return handle;
    } catch (error) {
      this.releaseOwned(execution.id, "prepareTask failed");
      throw error;
    }
  }

  async acceptEdge(params: AcceptEdgeParams) {
    try {
      return await this.withSession(params, (ingress) => acceptEdgeOnNode(ingress, params));
    } catch (error) {
      refuseScanEdge(params.stream);
      throw error;
    }
  }

  async completeScan(params: CompleteScanParams) {
    return this.withSession(params, (ingress) => completeScanOnNode(ingress, params));
  }

  async sealInputs(params: AttemptGraph) {
    // Once every port has reached EOF the reducer finishes and releases before
    // the coordinator's seal arrives. Its result or failure is on the body
    // stream, so a late seal for that same graph has nothing left to do.
    const { hold } = this;
    if (hold.kind === "released" && hold.end.reason === "stream settled" && sameAttemptGraph(hold.end, params)) return;
    sealInputsOnNode(this.requireActive(params).ingress, params);
  }

  async reach(): Promise<void> {}

  async placement(): Promise<ReducerPlacementFacts> {
    return { colo: await coloOnce(), runtime: "node" };
  }

  async abortAttempt(params: JobAttempt & { error?: string }): Promise<ErrorReceipt | undefined> {
    if (!attemptSuperseded(this.aborted, null, params)) this.aborted = { jobId: params.jobId, executionAttempt: params.executionAttempt };
    // Edges and claims waiting for this attempt fail now instead of at their timeout.
    this.stateChanged();
    const { hold } = this;
    if (hold.kind === "held") {
      if (!sameNodeAttempt(hold.execution, params)) return undefined;
      abortAttemptOnNode(hold.ingress, params);
      this.releaseOwned(hold.execution.id, "abortAttempt");
    } else await this.rearm().catch(() => undefined);
    if (this.residentKMeans && residentOfAttempt(this.residentKMeans, params)) await this.endResidentKMeans();
    this.destroySoon(`attempt ${params.executionAttempt} of ${params.jobId} was aborted`);
    return this.failure && sameNodeAttempt(this.failure.of, params) ? this.failure.receipt : undefined;
  }

  /**
   * End this instance and every call still open on it, unless a later job has come to it by then.
   * An edge whose scan is gone can keep its accept open for minutes, and with it this object's
   * memory.
   */
  private destroySoon(reason: string): void {
    setTimeout(() => {
      if (!this.execution && !this.residentKMeans) this.ctx.abort(reason);
    }, ABORTED_NODE_MS);
  }

  /** What the alarm was due for has run out, unless it was renewed: the lease of a held node, or an idle one's session. */
  async alarm(): Promise<void> {
    const { hold } = this;
    const due = alarmDue(hold, this.residentKMeans);
    if (due === null || Date.now() < due) return this.rearm();
    if (hold.kind !== "held") return this.endResidentKMeans();
    const { execution } = hold;
    this.endExecution(execution, "lease expired");
    if (this.residentKMeans && residentOfAttempt(this.residentKMeans, execution)) await this.endResidentKMeans();
  }

  /** Drop this object's SQLite database and alarm. One write, not a per-row delete. */
  async purgeStorage(): Promise<{ ok: true; tablesBefore: number }> {
    let tablesBefore = -1;
    try {
      tablesBefore = [...this.ctx.storage.sql.exec("SELECT name FROM sqlite_master WHERE type = 'table'")].length;
    } catch {
      tablesBefore = -2;
    }
    await this.disarm();
    await this.ctx.storage.deleteAll();
    // The task that holds the node stops, and what waits for the node is let in: only now, as
    // the delete takes the object's alarm, and a claim let in before it would lose its own.
    if (this.hold.kind === "held") this.releaseOwned(this.hold.execution.id, "storage purged");
    // After the release: a K-means load that ended meanwhile kept its session, whose alarm
    // the delete took. The release of a node with a session sets that alarm, so it goes too.
    await this.endResidentKMeans();
    return { ok: true, tablesBefore };
  }
}
