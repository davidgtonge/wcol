import { DurableObject } from "cloudflare:workers";
import type { R2Env } from "../r2.ts";
import { badRequest, json } from "../http.ts";
import { createRouter } from "../router.ts";
import { liveSnapshot } from "./live-status.ts";
import { graphJobStatus, isGraphJob, recoverGraphJob, submitGraphJob } from "./submit.ts";
import { boundStorage, type JobStore, type LiveAttempt, type Liveness } from "./context.ts";
import type { GraphJobEnv } from "./env.ts";
import { jobLimits, parseJobRequest, type JobRequest } from "./job-request.ts";
import { isSharedJob } from "../job-id.ts";
import { apartKey, idempotencyKey, jobKey, readIdempotencyRow } from "./record.ts";
import { jobSettings } from "./settings.ts";
import { noteBeat } from "./renewal.ts";
import { WcolError } from "../../../src/runtime/error-class.ts";
import { createCoordinatorWasm, objectWasm } from "../wasm.ts";
import { attemptKey } from "../../../src/runtime/execution-graph.ts";
import { nextUnit, type WorkQueues } from "../../../src/runtime/coordinator/unit-claims.ts";

/** What the object is bound to, as deployed: its configuration may leave the bucket out. */
export type ShardCoordinatorEnv = Omit<GraphJobEnv, keyof R2Env> & Partial<R2Env>;

/** The one check that the job's bucket is bound: before anything of a job is read or run. */
function requireOutput(env: ShardCoordinatorEnv): asserts env is ShardCoordinatorEnv & GraphJobEnv {
  if (!env.OUTPUT) throw new WcolError("bug", "R2 output binding is missing");
}

/**
 * Runs one job at a time: its own, or as the shared coordinator one after another. It plans the
 * `POST /jobs` body (docs/job-api.md) and runs it as a graph on node Durable Objects. Its
 * storage is bounded status records.
 */
export class WcolCoordinator extends DurableObject<ShardCoordinatorEnv> {
  private readonly router = createRouter();
  /** Scan work queues for this job's attempts. In memory: an attempt ends if this object restarts. */
  private readonly work: WorkQueues = new Map();
  private readonly live = new Map<string, LiveAttempt>();
  private readonly admitting = new Set<JobRequest>();
  private readonly storing = new Map<string, Promise<unknown>>();
  /** Each running attempt's last heartbeat. In memory: an attempt ends if this object restarts. */
  private readonly liveness: Liveness = new Map();
  /** Never the isolate's: its memory holds this job's sessions, outputs and last error. */
  private readonly wasm = objectWasm(createCoordinatorWasm);

  constructor(
    private readonly state: DurableObjectState,
    env: ShardCoordinatorEnv,
  ) {
    super(state, env);

    const ctx = this.router;
    ctx.post("/jobs", async (request) => {
      const parsed = parseJobRequest(await request.text(), jobLimits(this.env));
      if (parsed.kind === "invalid") return badRequest(parsed.error);
      return submitGraphJob(this.context(), parsed.request);
    });
    ctx.get("/jobs", async (_request, url) => {
      const jobId = url.searchParams.get("jobId");
      if (!jobId) return badRequest("jobId required");
      const jobCtx = this.context();
      if (!(await isGraphJob(jobCtx, jobId))) return badRequest("unknown job", 404);
      return json(await graphJobStatus(jobCtx, jobId));
    });
    ctx.get("/jobs/live", async (_request, url) => {
      const jobId = url.searchParams.get("jobId");
      if (!jobId) return badRequest("jobId required");
      const status = await liveSnapshot(this.context(), jobId, Date.now());
      return status ? json(status) : badRequest("unknown job", 404);
    });
  }

  private context() {
    const { env } = this;
    requireOutput(env);
    const storage = this.state.storage;
    const store = boundStorage(storage);
    return {
      env,
      store,
      transaction: <T>(run: (txn: JobStore) => Promise<T>) =>
        storage.transaction(async (txn) => run(boundStorage(txn) as JobStore)),
      setAlarm: (time: number) => storage.setAlarm(time),
      getAlarm: () => storage.getAlarm(),
      deleteAlarm: () => storage.deleteAlarm(),
      waitUntil: (promise: Promise<unknown>) => this.state.waitUntil(promise),
      work: this.work,
      live: this.live,
      admitting: this.admitting,
      storing: this.storing,
      liveness: this.liveness,
      wasm: this.wasm,
      settings: jobSettings(env),
    };
  }

  /** A hash scan asks for its next unit of work; `null` when none is left (see unit-claims.ts). */
  nextUnit(params: { jobId: string; attempt: number; taskId: number }): number | null {
    return nextUnit(this.work, attemptKey(params.jobId, params.attempt), params.taskId);
  }

  /** A task of this job's `attempt` is making progress (`node/heartbeat.ts`); its stall watchdog reads this. */
  heartbeat(params: { jobId: string; attempt: number }): void {
    noteBeat(this.liveness, attemptKey(params.jobId, params.attempt));
  }

  /**
   * Drop `jobId`, so that a recovery alarm cannot restart it: with this object's SQLite database
   * and alarm if the object is that job's own, and else with every row that names it: without its
   * record the alarm finds no job, and its attempt commits nothing.
   */
  async purgeJob(jobId: string): Promise<{ ok: true }> {
    const { storage } = this.state;
    if (isSharedJob(jobId)) {
      await storage.delete(jobKey(jobId));
      await storage.delete(apartKey(jobId));
      for (const [key, row] of await storage.list({ prefix: idempotencyKey("") })) {
        if (readIdempotencyRow(row)?.jobId === jobId) await storage.delete(key);
      }
      return { ok: true };
    }
    await storage.deleteAlarm().catch(() => undefined);
    await storage.deleteAll();
    return { ok: true };
  }

  async alarm(): Promise<void> {
    // Recovery claims the attempt and continues it with waitUntil. A job longer than
    // the 15-minute alarm limit is retried from the durable alarm, not finished inside it.
    await recoverGraphJob(this.context());
  }

  fetch(request: Request): Promise<Response> {
    return this.router.fetch(request);
  }
}
