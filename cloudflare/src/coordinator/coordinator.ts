import { DurableObject } from "cloudflare:workers";
import type { R2Env } from "../r2.ts";
import { badRequest, json } from "../http.ts";
import { createRouter } from "../router.ts";
import { liveSnapshot } from "./live-status.ts";
import { graphJobStatus, isGraphJob, recoverGraphJob, submitGraphJob } from "./submit.ts";
import { boundStorage, type JobStore, type LiveAttempt, type Liveness } from "./context.ts";
import type { GraphJobEnv } from "./env.ts";
import { jobLimits, parseJobRequest } from "./job-request.ts";
import { jobSettings } from "./settings.ts";
import { noteBeat } from "./renewal.ts";
import { WcolError } from "../../../src/runtime/error-class.ts";
import { createCoordinatorWasm, objectWasm } from "../wasm.ts";
import { attemptKey, nextUnit, type WorkQueues } from "../../../src/runtime/coordinator/unit-claims.ts";

/** What the object is bound to, as deployed: its configuration may leave the bucket out. */
export type ShardCoordinatorEnv = R2Env &
  Omit<GraphJobEnv, "OUTPUT"> & {
    WCOL_NODE: DurableObjectNamespace;
  };

/** The one check that the job's bucket is bound: before anything of a job is read or run. */
function requireOutput(env: ShardCoordinatorEnv): asserts env is ShardCoordinatorEnv & GraphJobEnv {
  if (!env.OUTPUT) throw new WcolError("bug", "R2 output binding is missing");
}

/**
 * One coordinator per job: plans the `POST /jobs` body (docs/job-api.md) and runs
 * it as a graph on node Durable Objects. Its storage is bounded status records.
 */
export class WcolCoordinator extends DurableObject<ShardCoordinatorEnv> {
  private readonly router = createRouter();
  /** Scan work queues for this job's attempts. In memory: an attempt ends if this object restarts. */
  private readonly work: WorkQueues = new Map();
  private readonly live = new Map<string, LiveAttempt>();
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
      list: (prefix: string) => storage.list({ prefix }),
      work: this.work,
      live: this.live,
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

  /** Drop this object's SQLite database and alarm so a recovery alarm cannot restart a job. */
  async purgeStorage(): Promise<{ ok: true }> {
    await this.state.storage.deleteAlarm().catch(() => undefined);
    await this.state.storage.deleteAll();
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
