/**
 * One node Durable Object. Accept a program and port bindings, then call run().
 * Job records, publication, and recovery stay on the coordinator.
 */

import { DurableObject } from "cloudflare:workers";
import { coloOnce } from "../colo.ts";
import { errorReceipt, WcolError, type ErrorReceipt } from "../../../src/runtime/error-class.ts";
import { RESIDENT_COMMAND, type ResidentGraph, type ResidentMemoryStats } from "../../../src/runtime/host/resident-graph.ts";
import {
  abortHashAttemptOnNode,
  acceptScanEdgeOnNode,
  refuseScanEdge,
  completeScanOnNode,
  prepareReducerOnNode,
  sealReducerOnNode,
} from "./reducer.ts";
import { runResidentTaskOnNode, runConcatTaskOnNode, runParquetShardTaskOnNode } from "./run.ts";
import { runTaskOnNode } from "./scan.ts";
import { coordinatorHeartbeat } from "./heartbeat.ts";
import {
  beginNodeExecution,
  emptyNodeSessionLease,
  nodeLeaseExpired,
  ownsExecution,
  nodeWasm,
  prepareNodeSession,
  releaseIfOwner,
  releaseNodeSession,
  sameAttemptGraph,
  sameNodeAttempt,
  touchNodeLease,
  type AttemptGraph,
  type NodeExecution,
  type NodeSessionLease,
  type SessionEnd,
  attemptSuperseded,
  noteAborted,
  checkDeploy,
  type AbortedAttempts,
} from "./session.ts";
import {
  releaseHashIngress,
  type AcceptScanEdgeParams,
  type GraphTaskEnv,
  type HashAttemptParams,
  type HashIngressHolder,
  type HashSessionParams,
  type PrepareReducerParams,
  type ReducerPlacementFacts,
  type RunTaskParams,
  type ResidentKMeansLoadParams,
  type ResidentKMeansNormalizeParams,
  type ResidentKMeansRoundParams,
  type ResidentKMeansReleaseParams,
} from "./types.ts";

export {
  emptyNodeSessionLease,
  graphNodeStub,
  graphSlotObjectName,
  prepareNodeSession,
  releaseNodeSession,
} from "./session.ts";
export { r2Bucket, sourceBucket } from "./program.ts";
export type {
  GraphJobSource,
  GraphTaskEnv,
  GraphTaskNode,
  HashIngressHolder,
  RunTaskParams,
} from "./types.ts";

function json(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json" },
  });
}

/**
 * A node runs one execution at a time; a claim on a busy node waits this long for it to
 * finish (two tasks of one attempt planned on the same slot) before failing. Also bounds
 * how long an edge that arrives before its reducer is prepared waits for that reducer's session.
 */
const NODE_CLAIM_WAIT_MS = 120 * 1000;
const RESIDENT_SESSION_TTL_MS = 10 * 60 * 1000;

type ResidentMemorySample = ResidentMemoryStats & { wallMs: number };

async function measureResident(
  graph: ResidentGraph,
  started: number,
): Promise<ResidentMemorySample> {
  const memory = await graph.memory();
  return { ...memory, wallMs: performance.now() - started };
}

type ResidentKMeansSession = {
  jobId: string;
  attempt: number;
  sessionId: string;
  graph: ResidentGraph;
  taskId: number;
  memory: {
    load: ResidentMemorySample;
    normalization?: ResidentMemorySample;
    rounds?: ResidentMemorySample & { count: number };
  };
  nextIteration: number;
  expiresAt: number;
};

/** Graph task execution on a node Durable Object. */
export class WcolNode extends DurableObject {
  protected readonly nodeState: DurableObjectState;
  protected readonly nodeEnv: GraphTaskEnv;
  private readonly sessionLease: NodeSessionLease = emptyNodeSessionLease();
  /** This object's own Wasm instance (never shared with other objects in the isolate). */
  private readonly wasm = nodeWasm(this.sessionLease);
  private residentKMeans: ResidentKMeansSession | null = null;
  private readonly hashIngress: HashIngressHolder = { session: null };
  /** Attempts this node was told to abort; their late RPCs fail at once. */
  private readonly aborted: AbortedAttempts = new Map();
  private execution: NodeExecution | null = null;
  /**
   * Aborted when the node releases `execution`. Releasing frees the node for the next
   * claim, so work still running for the old execution must stop: a scan that kept going
   * held its own Wasm instance beside the next scan's, past the isolate's memory limit.
   */
  private executionAbort: AbortController | null = null;
  private lastEnd: SessionEnd | null = null;
  /** The first failure of this object's attempt, for the abort that follows it. */
  private failure: ErrorReceipt | undefined;
  private nextExecutionId = 1;

  constructor(state: DurableObjectState, env: GraphTaskEnv) {
    super(state, env);
    this.nodeState = state;
    this.nodeEnv = env;
  }

  /**
   * An instance from an earlier deploy can outlive it (it is not evicted while it has I/O
   * pending), and would run old code against new programs. Reset it: the caller's retry
   * reaches a fresh instance of this object on the current deploy.
   */
  private resetIfStale(deployId: string | undefined): void {
    const check = checkDeploy(this.nodeEnv.WCOL_DEPLOY_ID, deployId);
    if (check.kind === "current") return;
    if (check.kind === "coordinator-stale") throw new WcolError("retryable", check.message);
    const reason = check.message;
    console.warn(JSON.stringify({ event: "stale_node_reset", doId: this.nodeState.id.toString().slice(0, 8), reason }));
    // The object is aborted next, so the drop is not awaited: its failure is logged.
    void this.dropResidentKMeans().catch((error: unknown) => {
      console.warn(JSON.stringify({ event: "stale_node_resident_drop_failed", error: String(error) }));
    });
    releaseHashIngress(this.hashIngress, new WcolError("retryable", reason));
    this.nodeState.abort(reason);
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
  private async claim(params: { jobId: string; executionAttempt: number; step?: number; deployId?: string }): Promise<NodeExecution> {
    this.resetIfStale(params.deployId);
    this.refuseSuperseded(params);
    await this.whenReady(() => this.execution === null || attemptSuperseded(this.aborted, this.execution, params), NODE_CLAIM_WAIT_MS);
    this.refuseSuperseded(params);
    if (this.residentKMeans && (this.residentKMeans.jobId !== params.jobId || this.residentKMeans.attempt !== params.executionAttempt)) {
      await this.dropResidentKMeans();
    }
    // Throws "node is executing" if the bound passed with the node still busy.
    const execution = beginNodeExecution(this.execution, this.nextExecutionId, params);
    this.nextExecutionId += 1;
    this.execution = execution;
    this.executionAbort = new AbortController();
    this.stateChanged();
    return execution;
  }

  /**
   * Scans start alongside reducer setup, so an edge can arrive before its graph's reducer is
   * prepared here, when this node may still hold or remember a step before it. Wait for the
   * session instead of refusing; a graph whose task already ended here will not come back.
   * `use` starts in the same turn as the last check, so the session cannot end between them.
   */
  private async withSession<T>(params: AttemptGraph, use: () => T | Promise<T>): Promise<T> {
    await this.refuseLostSession(params);
    await this.whenReady(
      () =>
        (this.execution !== null && sameAttemptGraph(this.execution, params) && this.hashIngress.session !== null) ||
        (this.lastEnd !== null && sameAttemptGraph(this.lastEnd, params)) ||
        attemptSuperseded(this.aborted, this.execution, params),
      NODE_CLAIM_WAIT_MS,
    );
    this.refuseSuperseded(params);
    this.requireActive(params);
    return use();
  }

  /**
   * If this object's instance was replaced after it was prepared, the session went with it, and
   * nobody prepares an attempt's object twice: an edge would wait here for nothing. A claim arms
   * the lease alarm, and storage outlives the instance, so an alarm found before this instance's
   * first claim is an earlier one's.
   */
  private async refuseLostSession(params: { jobId: string; executionAttempt: number }): Promise<void> {
    const claimed = () => this.execution !== null || this.lastEnd !== null;
    if (claimed()) return;
    const armed = await this.nodeState.storage.getAlarm();
    if (armed === null || claimed()) return;
    throw new WcolError("retryable", `this node object restarted and lost its session of ${params.jobId} attempt ${params.executionAttempt}`);
  }

  private refuseSuperseded(params: { jobId: string; executionAttempt: number }): void {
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
    const beat = coordinatorHeartbeat(this.nodeEnv, execution, heartbeatMs);
    return () => {
      if (this.execution?.id !== execution.id) return;
      touchNodeLease(this.execution);
      beat();
    };
  }

  /** A task of `execution` failed: the cause, unless the attempt was already told to stop. */
  private noteFailure(execution: NodeExecution, error: unknown): void {
    if (!attemptSuperseded(this.aborted, null, execution)) this.failure ??= errorReceipt(error);
  }

  private owns(executionId: number): boolean {
    return ownsExecution(this.execution, executionId);
  }

  private releaseOwned(executionId: number, reason: string): void {
    const released = releaseIfOwner(this.execution, executionId, reason);
    if (!released.ended) return;
    this.lastEnd = released.ended;
    this.execution = released.current;
    this.executionAbort?.abort(new WcolError("retryable", `node execution released: ${reason}`));
    this.executionAbort = null;
    releaseHashIngress(this.hashIngress);
    if (!this.residentKMeans) releaseNodeSession(this.sessionLease);
    if (this.residentKMeans) void this.nodeState.storage.setAlarm(this.residentKMeans.expiresAt).catch(() => undefined);
    else void this.disarm();
    this.stateChanged();
  }

  /** Cleanup runs only while this id still owns the node. A later session is left alone. */
  private persist(executionId: number, promise: Promise<unknown>): void {
    this.nodeState.waitUntil(promise.finally(() => this.releaseOwned(executionId, "stream settled")));
  }

  /**
   * Run a diagnostic write on past the task that made it. Unlike `persist` it does not hold the
   * node; it holds this object in memory (`durable_object_io_tasks_prevent_eviction`), so the
   * write lands after the task's output, and the job, have ended.
   */
  private readonly background = (write: Promise<unknown>): void => this.nodeState.waitUntil(write);

  /**
   * The lease alarm only backstops a hung node. `allowUnconfirmed` lets an RPC reply without
   * waiting for these storage writes to be confirmed (the output gate). Without it on the
   * delete, a finished reducer's answer to its seal waits on any write of the object that is
   * stuck, and is lost when the platform resets the object for that write.
   */
  private async arm(execution: NodeExecution): Promise<void> {
    await this.nodeState.storage.setAlarm(execution.expiresAt, { allowUnconfirmed: true });
  }

  private async disarm(): Promise<void> {
    await this.nodeState.storage.deleteAlarm({ allowUnconfirmed: true }).catch(() => undefined);
  }

  private requireActive(params: AttemptGraph): void {
    if (!this.execution || !sameAttemptGraph(this.execution, params)) {
      const named = (graph: AttemptGraph) => `job ${graph.jobId} attempt ${graph.executionAttempt} step ${graph.step ?? "none"}`;
      const current = this.execution ? `current id ${this.execution.id} ${named(this.execution)}` : "no current execution";
      const last = this.lastEnd
        ? `last end id ${this.lastEnd.id} ${named(this.lastEnd)} reason ${this.lastEnd.reason}`
        : "no prior end";
      throw new WcolError("retryable", `hash attempt is not the active node session; rpc ${named(params)}; ${current}; ${last}`);
    }
    touchNodeLease(this.execution);
  }

  /** One hash scan. Returns a streaming RPC body when the scan finishes. */
  async runTask(params: RunTaskParams) {
    const enteredAt = Date.now();
    const execution = await this.claim(params);
    const claimedAt = Date.now();
    try {
      prepareNodeSession(this.sessionLease, this.nodeEnv, params);
      await this.arm(execution);
      return await runTaskOnNode({
        env: this.nodeEnv,
        wasm: this.wasm,
        params,
        timing: { enteredAt, claimedAt, armedAt: Date.now() },
        durableObjectId: this.nodeState.id.toString(),
        waitUntil: (promise) => this.persist(execution.id, promise),
        hooks: {
          onActivity: this.progress(execution, params.heartbeatMs),
          ownsSession: () => this.owns(execution.id),
          signal: this.executionAbort?.signal,
        },
      });
    } catch (error) {
      this.releaseOwned(execution.id, "runTask failed");
      throw error;
    }
  }

  async loadResidentKMeans(params: ResidentKMeansLoadParams) {
    const execution = await this.claim(params);
    try {
      await this.dropResidentKMeans();
      prepareNodeSession(this.sessionLease, this.nodeEnv, params);
      await this.arm(execution);
      const started = performance.now();
      const graph = await runResidentTaskOnNode({
        env: this.nodeEnv,
        wasm: this.wasm,
        params,
        rpcAt: Date.now(),
        background: this.background,
        onActivity: this.progress(execution, params.heartbeatMs),
      });
      let loadMemory: ResidentMemorySample;
      try {
        loadMemory = await measureResident(graph, started);
      } catch (error) {
        await graph.release();
        throw error;
      }
      this.residentKMeans = {
        jobId: params.jobId,
        attempt: params.executionAttempt,
        sessionId: params.sessionId,
        graph,
        taskId: params.taskId,
        memory: { load: loadMemory },
        nextIteration: params.startIteration,
        expiresAt: Date.now() + RESIDENT_SESSION_TTL_MS,
      };
      return { moments: graph.metadata };
    } finally {
      this.releaseOwned(execution.id, "resident graph load finished");
    }
  }

  async normalizeResidentKMeans(params: ResidentKMeansNormalizeParams) {
    const execution = await this.claim(params);
    try {
      const session = this.requireResidentKMeans(params);
      const started = performance.now();
      await session.graph.request(RESIDENT_COMMAND.normalize, params.normalization);
      session.memory.normalization = await measureResident(session.graph, started);
      session.expiresAt = Date.now() + RESIDENT_SESSION_TTL_MS;
      return { ready: true as const };
    } finally {
      this.releaseOwned(execution.id, "resident K-means normalized");
    }
  }

  async runResidentKMeansRound(params: ResidentKMeansRoundParams) {
    const execution = await this.claim(params);
    try {
      const session = this.requireResidentKMeans(params);
      if (params.iteration !== session.nextIteration) throw new WcolError("retryable", "resident K-means iteration is stale or out of order");
      const started = performance.now();
      const partial = await session.graph.request(RESIDENT_COMMAND.round, params.globalState);
      const memory = await measureResident(session.graph, started);
      session.memory.rounds = {
        ...memory,
        wallMs: (session.memory.rounds?.wallMs ?? 0) + memory.wallMs,
        count: (session.memory.rounds?.count ?? 0) + 1,
      };
      session.nextIteration += 1;
      session.expiresAt = Date.now() + RESIDENT_SESSION_TTL_MS;
      return partial;
    } finally {
      this.releaseOwned(execution.id, "resident K-means round finished");
    }
  }

  async releaseResidentKMeans(params: ResidentKMeansReleaseParams) {
    const session = this.residentKMeans;
    if (!session || session.jobId !== params.jobId || session.attempt !== params.executionAttempt || session.sessionId !== params.sessionId) return;
    await this.dropResidentKMeans();
    if (!this.execution && !this.residentKMeans) await this.disarm();
  }

  private async dropResidentKMeans(): Promise<void> {
    const session = this.residentKMeans;
    this.residentKMeans = null;
    if (session) {
      // Detach this Wasm before awaiting cleanup, so a later claim cannot reuse it.
      releaseNodeSession(this.sessionLease);
      await session.graph.release();
      await this.nodeEnv.OUTPUT?.put(
        `_jobs/${session.jobId}/a${session.attempt}/t${session.taskId}-resident-memory.json`,
        JSON.stringify(session.memory),
      ).catch((error: unknown) => {
        console.warn(JSON.stringify({ event: "resident_memory_report_failed", error: String(error) }));
      });
    }
  }

  private requireResidentKMeans(params: { jobId: string; executionAttempt: number; sessionId: string }): ResidentKMeansSession {
    const session = this.residentKMeans;
    if (!session || session.jobId !== params.jobId || session.attempt !== params.executionAttempt || session.sessionId !== params.sessionId) {
      throw new WcolError("retryable", "resident K-means session is missing or fenced");
    }
    if (Date.now() >= session.expiresAt) throw new WcolError("retryable", "resident K-means session expired");
    return session;
  }

  async runParquetShardTask(params: import("./types.ts").RunParquetShardParams) {
    const execution = await this.claim(params);
    try {
      prepareNodeSession(this.sessionLease, this.nodeEnv, params);
      await this.arm(execution);
      return await runParquetShardTaskOnNode({
        env: this.nodeEnv,
        wasm: this.wasm,
        params,
        background: this.background,
        onActivity: this.progress(execution, params.heartbeatMs),
      });
    } finally {
      this.releaseOwned(execution.id, "parquet shard finished");
    }
  }

  async runConcatTask(params: import("./types.ts").RunConcatTaskParams) {
    const execution = await this.claim(params);
    try {
      prepareNodeSession(this.sessionLease, this.nodeEnv, params);
      await this.arm(execution);
      return await runConcatTaskOnNode({ env: this.nodeEnv, wasm: this.wasm, params });
    } finally {
      this.releaseOwned(execution.id, "concat finished");
    }
  }

  async prepareReducer(params: PrepareReducerParams) {
    const execution = await this.claim(params);
    try {
      prepareNodeSession(this.sessionLease, this.nodeEnv, params);
      if (this.hashIngress.session && !sameNodeAttempt(this.hashIngress.session, params)) {
        releaseHashIngress(this.hashIngress, new WcolError("retryable", "superseded hash attempt"));
      }
      await this.arm(execution);
      const handle = await prepareReducerOnNode({
        env: this.nodeEnv,
        wasm: this.wasm,
        params,
        holder: this.hashIngress,
        durableObjectId: this.nodeState.id.toString(),
        waitUntil: (promise) => this.persist(execution.id, promise),
        background: this.background,
        hooks: {
          onActivity: this.progress(execution, params.heartbeatMs),
          onFailure: (error) => this.noteFailure(execution, error),
          ownsSession: () => this.owns(execution.id),
        },
      });
      // Edges that arrived before this reducer was ready are waiting on its session.
      this.stateChanged();
      return handle;
    } catch (error) {
      this.releaseOwned(execution.id, "prepareReducer failed");
      throw error;
    }
  }

  async acceptScanEdge(params: AcceptScanEdgeParams) {
    try {
      return await this.withSession(params, () => acceptScanEdgeOnNode(this.hashIngress, params));
    } catch (error) {
      refuseScanEdge(params.stream);
      throw error;
    }
  }

  async completeScan(params: HashSessionParams) {
    return this.withSession(params, () => completeScanOnNode(this.hashIngress, params));
  }

  async sealReducer(params: HashSessionParams) {
    // Once every port has reached EOF the reducer finishes and releases before
    // the coordinator's seal arrives. Its result or failure is on the body
    // stream, so a late seal for that same graph has nothing left to do.
    if (!this.execution && this.lastEnd?.reason === "stream settled" && sameAttemptGraph(this.lastEnd, params)) return;
    this.requireActive(params);
    sealReducerOnNode(this.hashIngress, params);
  }

  async placement(): Promise<ReducerPlacementFacts> {
    return { colo: await coloOnce(), runtime: "node" };
  }

  async abortHashAttempt(params: HashAttemptParams & { error?: string }): Promise<ErrorReceipt | undefined> {
    noteAborted(this.aborted, params.jobId, params.executionAttempt);
    // Edges and claims waiting for this attempt fail now instead of at their timeout.
    this.stateChanged();
    if (this.execution && !sameNodeAttempt(this.execution, params)) return undefined;
    abortHashAttemptOnNode(this.hashIngress, params);
    if (this.execution && sameNodeAttempt(this.execution, params)) {
      this.releaseOwned(this.execution.id, "abortHashAttempt");
    }
    else if (this.residentKMeans) await this.nodeState.storage.setAlarm(this.residentKMeans.expiresAt).catch(() => undefined);
    else await this.disarm();
    if (this.residentKMeans?.jobId === params.jobId && this.residentKMeans.attempt === params.executionAttempt) {
      await this.dropResidentKMeans();
      if (!this.execution && !this.residentKMeans) await this.disarm();
    }
    return this.failure;
  }

  async alarm(): Promise<void> {
    const execution = this.execution;
    if (!execution) {
      if (this.residentKMeans && Date.now() < this.residentKMeans.expiresAt) {
        await this.nodeState.storage.setAlarm(this.residentKMeans.expiresAt);
        return;
      }
      await this.dropResidentKMeans();
      if (!this.execution && !this.residentKMeans) await this.disarm();
      return;
    }
    if (!nodeLeaseExpired(execution)) {
      await this.nodeState.storage.setAlarm(execution.expiresAt);
      return;
    }
    abortHashAttemptOnNode(this.hashIngress, {
      jobId: execution.jobId,
      executionAttempt: execution.executionAttempt,
      error: "hash attempt lease expired",
    });
    this.releaseOwned(execution.id, "lease expired");
    if (this.residentKMeans?.jobId === execution.jobId && this.residentKMeans.attempt === execution.executionAttempt) {
      await this.dropResidentKMeans();
      if (!this.execution && !this.residentKMeans) await this.disarm();
    }
  }

  /** Drop this object's SQLite database and alarm. One write, not a per-row delete. */
  async purgeStorage(): Promise<{ ok: true; tablesBefore: number }> {
    let tablesBefore = -1;
    try {
      tablesBefore = [...this.nodeState.storage.sql.exec("SELECT name FROM sqlite_master WHERE type = 'table'")].length;
    } catch {
      tablesBefore = -2;
    }
    await this.disarm();
    await this.dropResidentKMeans();
    await this.nodeState.storage.deleteAll();
    this.execution = null;
    return { ok: true, tablesBefore };
  }

  async fetch(_request: Request): Promise<Response> {
    return json({ error: "not found" }, 404);
  }
}
