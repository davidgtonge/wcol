/**
 * `POST /jobs` on the coordinator, and alarm recovery. Both claim an attempt and run it
 * through `runClaimedAttempt`; the physical graph is executed by `runPrepared`, so this file
 * does not schedule tasks. Storage holds the job's record only; the immutable graph and its
 * programs live in R2.
 */
import { chooseReducers, type ReducerChoice } from "./reducer-choice.ts";
import { createLimiter } from "../../../src/runtime/concurrency.ts";
import { jobSources, type JobSources } from "../../../src/runtime/coordinator/plan-dispatch.ts";
import type { StageSpan, StageSummary } from "../../../src/runtime/coordinator/stage-timeline.ts";
import type { AttemptUsage } from "../../../src/runtime/coordinator/attempt-usage.ts";
import { shouldArmAlarm, sinkTaskIds, sinksToReplay } from "../../../src/runtime/coordinator/job-replay.ts";
import { classOf, messageOf, WcolError } from "../../../src/runtime/error-class.ts";
import { sha256Hex } from "../digest.ts";
import { badRequest, errorJson, failureOf, json } from "../http.ts";
import type { R2OutputBucket } from "../r2.ts";
import { jobLimits, refuseUrlSources, withContainerReducers, type JobRequest } from "./job-request.ts";
import {
  allowUnpinned,
  loadDescriptor,
  loadPrepared,
  outputBucket,
  pinSources,
  pinsMatch,
  planPinned,
  type PinnedTables,
  type Prepared,
  unpinned,
  writeImmutable,
} from "./plan.ts";
import { withIcebergFiles } from "./iceberg.ts";
import { planAppend, sinkTarget } from "./iceberg-append.ts";
import { beginPublication, completeIfPublished, finishPublication, publicationOf } from "./publish.ts";
import { type Committed, finishPrepared, readResult, resultFields, SUPERSEDED } from "./finish.ts";
import { recordFailure, updateAttempt } from "./ledger.ts";
import { startRenewal } from "./renewal.ts";
import { type GraphRun, runPrepared } from "./run.ts";
import type { GraphJobContext } from "./context.ts";
import {
  ALARM_MS,
  type CommittedObject,
  committedObjects,
  decideRetry,
  errorMessage,
  type GraphJobRecord,
  idempotencyKey,
  type OpenJob,
  jobHasEnded,
  jobKey,
  LEASE_MS,
  modelKey,
  outputsKey,
  readJobRecord,
  requireJobRecord,
  shownRecord,
} from "./record.ts";

export async function arm(ctx: GraphJobContext, when = Date.now() + ALARM_MS): Promise<void> {
  await ctx.setAlarm(when);
}

function jsonText(body: string, status = 200): Response {
  return new Response(body, { status, headers: { "content-type": "application/json" } });
}

// --- one attempt -------------------------------------------------------------------------------

/**
 * Claim `attempt`, fenced on the previous one still being current: an alarm and an in-process
 * retry cannot both claim the same attempt. A failed attempt was counted when its failure was
 * recorded (`recordFailure`); a lost one, whose coordinator went away mid-run, is not. A job
 * whose publication began is finished by publishing, not by another attempt.
 */
async function claimAttempt(ctx: GraphJobContext, jobId: string, attempt: number): Promise<boolean> {
  return ctx.transaction(async (txn) => {
    const current = requireJobRecord(await txn.get(jobKey(jobId)));
    if (jobHasEnded(current) || current.executionAttempt !== attempt - 1 || current.publishing !== undefined) return false;
    const now = Date.now();
    await txn.put(jobKey(jobId), { ...current, executionAttempt: attempt, state: "running", leaseUntil: now + LEASE_MS, updatedAt: now } satisfies OpenJob);
    await txn.setAlarm?.(now + ALARM_MS);
    return true;
  });
}

type AttemptOptions = {
  failTaskId?: number;
  /** Footer reads and planning, recorded on the first attempt's timeline. */
  planSpan?: StageSpan;
  /** Awaited after the run and before its commit. */
  beforeCommit?: () => Promise<void>;
  /** Whether a JSON result is answered on the request rather than stored in R2. */
  deliverInline: () => boolean;
};

/** Run a claimed attempt and commit it, unless a newer attempt takes the job meanwhile. */
async function runClaimedAttempt(
  ctx: GraphJobContext,
  jobId: string,
  prepared: Prepared,
  attempt: number,
  options: AttemptOptions,
): Promise<Committed> {
  const renewal = startRenewal(ctx, jobId, attempt);
  try {
    const latest = await updateAttempt(ctx, jobId, attempt, (record) => ({ ...record, state: "running" as const, leaseUntil: Date.now() + LEASE_MS }));
    if (!latest) return SUPERSEDED;
    const ran =
      (await survivingRun(ctx, latest, prepared)) ??
      (await runPrepared(ctx, latest, prepared, attempt, options.failTaskId, options.planSpan));
    await options.beforeCommit?.();
    return await finishPrepared(ctx, latest, prepared, ran, attempt, options.deliverInline());
  } finally {
    renewal.stop();
    // The attempt's coordinator sessions die with it, and a trap must not reach the next one.
    ctx.wasm.reset();
  }
}

// --- alarm recovery ----------------------------------------------------------------------------

/** The job this coordinator holds: one coordinator per job. */
async function storedJob(ctx: GraphJobContext): Promise<GraphJobRecord | undefined> {
  for (const value of (await ctx.list("graph-job:")).values()) {
    const record = readJobRecord(value);
    if (record) return record;
  }
  return undefined;
}

/** The objects the job's earlier attempt recorded as written (`durableOutputs`), by the task that wrote them. */
async function durableOutputs(ctx: GraphJobContext, job: OpenJob): Promise<Map<number, CommittedObject[]>> {
  const byTask = new Map<number, CommittedObject[]>();
  if (!job.durableOutputs) return byTask;
  const list = await outputBucket(ctx.env).get(outputsKey(job.jobId, job.durableOutputs.attempt));
  for (const object of list?.body ? committedObjects(await list.text()) : []) {
    const objects = byTask.get(object.taskId);
    if (objects) objects.push(object);
    else byTask.set(object.taskId, [object]);
  }
  return byTask;
}

/** Of `outputs`, the tasks whose committed objects are all still in R2 at their recorded size. */
async function verifiedOutputs(bucket: R2OutputBucket, outputs: ReadonlyMap<number, CommittedObject[]>): Promise<Map<number, CommittedObject[]>> {
  // A `partitionBy` export can commit thousands of objects: check a few at a time.
  const limit = createLimiter(16);
  const present = (object: CommittedObject) =>
    limit(async () => {
      const found = bucket.head ? await bucket.head(object.objectKey) : await bucket.get(object.objectKey, { range: { suffix: 1 } });
      return found != null && (found.size == null || found.size === object.bytes);
    });
  const verified = new Map<number, CommittedObject[]>();
  for (const [taskId, objects] of outputs) {
    if ((await Promise.all(objects.map(present))).every(Boolean)) verified.set(taskId, objects);
  }
  return verified;
}

/**
 * The run that earlier attempts' outputs make up, when they hold every sink of a Parquet graph
 * and are still in R2 at their recorded size: the attempt commits them, through the same
 * finish, rather than running the graph again. A job of steps always runs again.
 */
async function survivingRun(ctx: GraphJobContext, job: OpenJob, prepared: Prepared): Promise<GraphRun | undefined> {
  const { graph, plan } = prepared;
  if (!graph || plan.kind !== "parquet") return undefined;
  // `graph` is a job of steps' first, and its outputs are its last graph's, numbered as that
  // one's tasks: the first's sinks among them do not say that every file is there.
  if (plan.step) return undefined;
  const { store } = sinkTarget(ctx.env, prepared.descriptor, job.jobId, 0, undefined);
  const survivors = await verifiedOutputs(store, await durableOutputs(ctx, job));
  if (sinksToReplay(graph, new Set(survivors.keys())).length > 0) return undefined;
  return { outputs: sinkTaskIds(graph).flatMap((taskId) => (survivors.get(taskId) ?? []).map((object) => ({ ...object, parts: 1 }))) };
}

/**
 * Whether a job whose publication used its tries completed after all: the last try may have
 * published and been lost before it completed the job. If the look cannot be made, for whatever
 * reason, the job fails as it would had the look found nothing: for its lost tries, which is
 * retryable, and so saying that its result may be out (`failedAttempt`).
 */
async function completeLostPublication(ctx: GraphJobContext, record: OpenJob): Promise<boolean> {
  try {
    const descriptor = await loadDescriptor(ctx, record.jobId, record.graphDigest);
    return await completeIfPublished(ctx, record.jobId, record.executionAttempt, publicationOf(descriptor));
  } catch (error) {
    throw new WcolError("retryable", `attempt ${record.executionAttempt} was lost, and its publication could not be looked for: ${messageOf(error)}`);
  }
}

/**
 * Alarm entry: continue a job whose attempt was lost, as `decideRetry` decides for a lost
 * attempt: finish the publication it began, fail the job, or claim the next attempt, which
 * commits what survived or runs the graph again.
 */
export async function recoverGraphJob(ctx: GraphJobContext): Promise<void> {
  const record = await storedJob(ctx);
  if (!record || jobHasEnded(record)) {
    await ctx.deleteAlarm().catch(() => {});
    return;
  }
  if (record.leaseUntil > Date.now()) {
    await arm(ctx, record.leaseUntil);
    return;
  }
  const lost = record.executionAttempt;
  try {
    const next = decideRetry(record, "retryable");
    switch (next.kind) {
      case "publish":
        // Before the sources are checked: publishing reads none, and its result may be out.
        // The try is counted before the descriptor is read: one that cannot read it is a try.
        if (!(await beginPublication(ctx, record.jobId, lost))) return;
        await finishPublication(ctx, record.jobId, lost, publicationOf(await loadDescriptor(ctx, record.jobId, record.graphDigest)));
        return;
      case "fail":
      case "exhausted":
        if (next.kind === "exhausted" && next.of === "publication" && (await completeLostPublication(ctx, record))) return;
        await recordFailure(ctx, record.jobId, lost, new WcolError("retryable", `attempt ${lost} was lost`));
        return;
      case "attempt":
        break;
    }
    const descriptor = await loadDescriptor(ctx, record.jobId, record.graphDigest);
    if (!(await pinsMatch(ctx, descriptor))) {
      throw new WcolError("bad_input", "source object changed since the job was planned");
    }
    const prepared = await loadPrepared(ctx, record.jobId, descriptor, record.graphDigest);
    const attempt = lost + 1;
    if (!(await claimAttempt(ctx, record.jobId, attempt))) return;
    // The alarm invocation itself is limited to 15 minutes. The attempt keeps running
    // on waitUntil, and the durable alarm the claim set fires again if that invocation is cut.
    ctx.waitUntil(
      runClaimedAttempt(ctx, record.jobId, prepared, attempt, { deliverInline: () => false }).catch((error) =>
        recoveryFailed(ctx, record.jobId, attempt, error),
      ),
    );
  } catch (error) {
    await recoveryFailed(ctx, record.jobId, lost, error);
  }
}

/**
 * Record a failed recovery, and re-arm the alarm unless the job failed. A failure before an
 * attempt is claimed (a missing descriptor, an unreachable source) counts against the lost
 * attempt: it never advances `executionAttempt`, so the attempt limit alone would re-arm forever.
 * A publishing job's recovery is a try to publish, counted before it reads anything
 * (`beginPublication`): its tries run out whatever fails.
 */
async function recoveryFailed(ctx: GraphJobContext, jobId: string, attempt: number, error: unknown): Promise<void> {
  const next = await recordFailure(ctx, jobId, attempt, error);
  if (next.kind === "attempt" || next.kind === "publish") await arm(ctx);
}

// --- submission --------------------------------------------------------------------------------

/**
 * What a job's status reports of `timing.json`: schedule counters and a per-stage summary, of
 * the attempt that wrote the file last. Each attempt writes it after it ends, so `timingAttempt`
 * is an earlier attempt than the job's until that one's lands: a failed one's, after a retry.
 */
type AttemptTiming = {
  timingAttempt: number;
  schedule?: { openedEdges?: number };
  stages?: StageSummary[];
  usage?: AttemptUsage;
};

async function readAttemptTiming(ctx: GraphJobContext, jobId: string): Promise<AttemptTiming | undefined> {
  const object = await ctx.env.OUTPUT?.get(`_jobs/${jobId}/timing.json`);
  if (!object || object.body === null) return undefined;
  try {
    const { attempt, schedule, stages, usage } = JSON.parse(await object.text()) as Omit<AttemptTiming, "timingAttempt"> & { attempt?: unknown };
    if (typeof attempt !== "number") return undefined;
    return {
      timingAttempt: attempt,
      ...(schedule ? { schedule: { openedEdges: schedule.openedEdges } } : {}),
      ...(stages ? { stages } : {}),
      ...(usage ? { usage } : {}),
    };
  } catch {
    return undefined;
  }
}

/**
 * Plan the job and decide where its reducers run, reading each footer once. `auto` plans
 * with node budgets first; when the estimated group state needs containers it plans again
 * with the container's budget.
 */
async function planReducers(
  ctx: GraphJobContext,
  request: JobRequest,
  pinned: PinnedTables,
  fingerprint: string,
): Promise<{ prepared: Prepared; reducers: ReducerChoice }> {
  const wasm = await ctx.wasm.load();
  const planFor = (choice: ReducerChoice) =>
    planPinned(wasm, ctx.settings, choice.runtime === "container" ? withContainerReducers(request, choice.instance) : request, pinned, fingerprint);
  if (request.reducers.runtime !== "auto") {
    const reducers = chooseReducers(request.reducers, 0);
    return { prepared: await planFor(reducers), reducers };
  }
  const nodePlan = await planPinned(wasm, ctx.settings, request, pinned, fingerprint);
  const plan = nodePlan.plan;
  const groupBytes = plan.kind === "json" || plan.kind === "parquet" ? (plan.groupBytes?.bytes ?? 0) : 0;
  const reducers = chooseReducers(request.reducers, groupBytes);
  return { prepared: reducers.runtime === "container" ? await planFor(reducers) : nodePlan, reducers };
}

/** What an idempotency key holds: the job it started, and the request that started it. */
type IdempotencyRow = { jobId: string; fingerprint: string };

/** Storage boundary: a key's row, or undefined where the key is free. */
function readIdempotencyRow(value: unknown): IdempotencyRow | undefined {
  if (value == null) return undefined;
  const { jobId, fingerprint } = value as Partial<IdempotencyRow>;
  if (typeof jobId !== "string" || typeof fingerprint !== "string") throw new WcolError("bug", "idempotency row is invalid");
  return { jobId, fingerprint };
}

/** The job that holds a request's idempotency key or job id, and the request that job was started with, where it is recorded. */
type Holder = { by: "idempotency key" | "job id"; jobId: string; fingerprint: string | undefined };

/** A job this request started: what its attempts run, and what its answer reads. */
type AcceptedJob = {
  record: GraphJobRecord;
  prepared: Prepared;
  /** SHA-256 of the graph bytes: names the recovery artefacts. */
  digest: string;
  planSpan: StageSpan;
  failTaskId: number | undefined;
};

/**
 * What a `POST /jobs` comes to before anything runs. `repeat`: its key or id names a job this
 * same request started, which answers it. `conflict`: what it names is another request's.
 */
type Admission = { kind: "accepted"; job: AcceptedJob } | { kind: "repeat"; jobId: string } | { kind: "conflict"; error: string };

/** A request whose key or id `holder` already has: that job again, or a conflict where another request started it. Pure. */
function repeatOf(holder: Holder, fingerprint: string): Admission {
  return holder.fingerprint !== undefined && holder.fingerprint !== fingerprint
    ? { kind: "conflict", error: `${holder.by} was used with a different request` }
    : { kind: "repeat", jobId: holder.jobId };
}

/** The request's sources, as the planner reads them from its body; a URL source this deployment does not allow is refused. */
async function readSources(ctx: GraphJobContext, request: JobRequest): Promise<JobSources> {
  const sources = jobSources(await ctx.wasm.load(), request.body);
  const refused = refuseUrlSources(sources.sources, jobLimits(ctx.env));
  if (refused) throw new WcolError("refused", refused);
  return sources;
}

/** Pin the request's sources and plan it, timed as the first attempt's `plan` stage. */
async function planSubmission(
  ctx: GraphJobContext,
  request: JobRequest,
  sources: JobSources,
  fingerprint: string,
): Promise<{ prepared: Prepared; reducers: ReducerChoice; planSpan: StageSpan }> {
  const startMs = Date.now();
  const wasm = await ctx.wasm.load();
  const found = await withIcebergFiles(ctx.env, wasm, request.body, sources.sources);
  const append = sources.appendTo ? await planAppend(ctx.env, wasm, sources.appendTo) : undefined;
  const pinned = { objects: await pinSources(ctx.env, found.sources), icebergTables: found.tables, append };
  const planned = await planReducers(ctx, request, pinned, fingerprint);
  return { ...planned, planSpan: { stage: "plan", startMs, endMs: Date.now(), outcome: "ok" } };
}

/** A new job's record, holding its first attempt. Pure. */
function newJobRecord(request: JobRequest, prepared: Prepared, reducers: ReducerChoice, fingerprint: string, digest: string, now: number): OpenJob {
  const record = {
    jobId: request.jobId,
    kind: prepared.plan.kind,
    state: "accepted" as const,
    executionAttempt: 1,
    failedAttempts: 0,
    nodeCount: 0,
    createdAt: now,
    updatedAt: now,
    leaseUntil: now + LEASE_MS,
    syncOnly: unpinned(prepared.descriptor),
    requestFingerprint: fingerprint,
    graphDigest: digest,
    ...(request.maxActiveIngress != null ? { maxActiveIngress: request.maxActiveIngress } : {}),
    reducerReason: reducers.reason,
  };
  return reducers.runtime === "container" ? { ...record, reducerRuntime: "container", reducerInstance: reducers.instance } : record;
}

/**
 * Store the job and its key, and arm its alarm, in one transaction: unless a job already holds
 * its key or its id. Then nothing is written, and that holder is the answer.
 */
async function insertJob(ctx: GraphJobContext, record: GraphJobRecord, claim: { key: string | undefined; fingerprint: string }): Promise<Holder | undefined> {
  const { jobId } = record;
  const { key, fingerprint } = claim;
  return ctx.transaction(async (txn) => {
    const keyed = key ? readIdempotencyRow(await txn.get(idempotencyKey(key))) : undefined;
    if (keyed) return { by: "idempotency key", ...keyed };
    const named = await txn.get(jobKey(jobId));
    if (named != null) return { by: "job id", jobId, fingerprint: requireJobRecord(named).requestFingerprint };
    await txn.put(jobKey(jobId), record);
    if (key) await txn.put(idempotencyKey(key), { jobId, fingerprint } satisfies IdempotencyRow);
    await txn.setAlarm?.(record.createdAt + ALARM_MS);
    return undefined;
  });
}

/**
 * Read, plan and store the request as a job, or find the job that already answers it. Planning's
 * Wasm instance is dropped here unless a job was accepted: its attempts go on with that
 * instance, and each drops it as it ends (`runClaimedAttempt`).
 */
async function admitJob(ctx: GraphJobContext, request: JobRequest): Promise<Admission> {
  let accepted = false;
  try {
    const sources = await readSources(ctx, request);
    const fingerprint = await sha256Hex(new TextEncoder().encode(request.body));
    const key = sources.idempotencyKey;
    // Before planning: a request sent again is answered without reading its sources.
    const keyed = key ? readIdempotencyRow(await ctx.store.get(idempotencyKey(key))) : undefined;
    if (keyed) return repeatOf({ by: "idempotency key", ...keyed }, fingerprint);
    const { prepared, reducers, planSpan } = await planSubmission(ctx, request, sources, fingerprint);
    if (prepared.plan.kind === "model" && (await ctx.env.OUTPUT?.get(modelKey(prepared.plan.name)))) {
      return { kind: "conflict", error: `model ${prepared.plan.name} already exists` };
    }
    if (unpinned(prepared.descriptor) && !allowUnpinned(prepared.plan, ctx.settings)) {
      throw new WcolError("bad_input", "source has no etag; a recoverable job needs a pinned object");
    }
    const digest = await sha256Hex(prepared.graphWire);
    const record = newJobRecord(request, prepared, reducers, fingerprint, digest, Date.now());
    const holder = await insertJob(ctx, record, { key, fingerprint });
    if (holder) return repeatOf(holder, fingerprint);
    accepted = true;
    return { kind: "accepted", job: { record, prepared, digest, planSpan, failTaskId: request.failTaskId } };
  } finally {
    if (!accepted) ctx.wasm.reset();
  }
}

/**
 * The job's recovery artefacts: its descriptor and graph in R2, which exist only for recovery.
 * They are written beside the first attempt rather than before it, and again (they are
 * create-once) before a retry when that failed.
 */
function recoveryArtefacts(ctx: GraphJobContext, { record: { jobId }, prepared, digest }: AcceptedJob) {
  // Resolves to the failure, so a write no attempt waits for is not an unhandled rejection.
  const write = (): Promise<Error | undefined> =>
    writeImmutable(ctx.env, jobId, prepared, digest).then(
      () => undefined,
      (error: unknown) => {
        const failure = new WcolError(classOf(error), `recovery artefacts not written: ${errorMessage(error)}`);
        console.warn(JSON.stringify({ event: "artefacts_not_written", jobId, error: failure.message }));
        return failure;
      },
    );
  let written = write();
  return {
    /** Rejects unless the latest write landed. */
    written: async (): Promise<void> => {
      const failure = await written;
      if (failure) throw failure;
    },
    writeAgainIfFailed: (): void => {
      written = written.then((failure) => failure && write());
    },
  };
}

/**
 * Run the job's attempts on its request, from the first, until one commits, another holder
 * takes the job, or a failure ends it (`recordFailure` decides which): then it rejects with
 * that failure.
 */
async function runAttempts(ctx: GraphJobContext, job: AcceptedJob, delivery: ReturnType<typeof inlineDelivery>): Promise<Committed> {
  const { prepared, planSpan, failTaskId } = job;
  const { jobId } = job.record;
  const artefacts = recoveryArtefacts(ctx, job);
  for (let attempt = 1; ; attempt++) {
    try {
      // The alarm may have claimed a later attempt, or ended the job, meanwhile.
      if (attempt > 1 && !(await claimAttempt(ctx, jobId, attempt))) return SUPERSEDED;
      return await runClaimedAttempt(ctx, jobId, prepared, attempt, {
        failTaskId,
        planSpan: attempt === 1 ? planSpan : undefined,
        // Recovery finishes a publication that began, and reads what it publishes from the
        // descriptor. A JSON job commits in one write to its record, which ends recovery.
        beforeCommit: prepared.plan.kind === "json" ? undefined : artefacts.written,
        deliverInline: delivery.answerInline,
      });
    } catch (error) {
      delivery.attemptFailed();
      // Unrecorded, the job keeps its lease and alarm recovery takes it; the answer is the cause.
      const next = await recordFailure(ctx, jobId, attempt, error).catch((unrecorded: unknown) => {
        console.warn(JSON.stringify({ event: "failure_not_recorded", jobId, attempt, error: errorMessage(unrecorded) }));
        throw error;
      });
      switch (next.kind) {
        case "attempt":
          artefacts.writeAgainIfFailed();
          continue;
        case "publish":
          // Recovery finishes the publication the attempt began.
          await arm(ctx, Date.now());
          return SUPERSEDED;
        case "superseded":
          return SUPERSEDED;
        case "fail":
        case "exhausted":
          throw error;
      }
    }
  }
}

/**
 * Start an accepted job's attempts and answer its request: `202` at once for an export or a
 * model, and for a JSON job its rows, if its attempts end within the request's time.
 */
async function answerAccepted(ctx: GraphJobContext, job: AcceptedJob): Promise<Response> {
  const { jobId, kind, syncOnly } = job.record;
  const delivery = inlineDelivery(kind === "json" ? ctx.settings.jobSyncMs : 0);
  const finished = runAttempts(ctx, job, delivery);
  const inBackground = () => ctx.waitUntil(finished.catch((error) => settleBackground(jobId, error)));
  if (kind !== "json") {
    inBackground();
    return json({ jobId, kind, state: "accepted" }, 202);
  }
  try {
    const outcome = await Promise.race([delivery.timedOut, finished]);
    if (outcome !== "timeout") return jsonAnswer(requireJobRecord(await ctx.store.get(jobKey(jobId))), outcome);
  } catch (error) {
    return errorJson({ jobId, ...failureOf(error) });
  } finally {
    delivery.stop();
  }
  inBackground();
  if (syncOnly) return errorJson({ jobId, error: "unpinned source cannot be recovered", errorClass: "refused" });
  return json({ jobId, kind: "json", state: "running" }, 202);
}

/** `POST /jobs`: admit the request as a job, or find the one it repeats, and answer HTTP. */
export async function submitGraphJob(ctx: GraphJobContext, request: JobRequest): Promise<Response> {
  let admission: Admission;
  try {
    admission = await admitJob(ctx, request);
  } catch (error) {
    return errorJson(failureOf(error));
  }
  switch (admission.kind) {
    case "conflict":
      return badRequest(admission.error, 409);
    case "repeat":
      return json({ ...(await graphJobStatus(ctx, admission.jobId)), idempotent: true });
    case "accepted":
      return answerAccepted(ctx, admission.job);
  }
}

/**
 * Whether a JSON job's rows are answered on its request. An attempt's commit asks, and from
 * then the request waits for that attempt, past its deadline; once the deadline passes with no
 * attempt answering, every commit stores its rows in R2 first. So a job is never completed with
 * its rows only in memory and no request waiting for them.
 */
export function inlineDelivery(deadlineMs: number): {
  /** At a commit: whether this request answers the rows. */
  answerInline: () => boolean;
  /** The attempt that asked failed: the next one asks again. */
  attemptFailed: () => void;
  /** Resolves once the deadline passed with no attempt answering inline. */
  timedOut: Promise<"timeout">;
  stop: () => void;
} {
  let choice: "open" | "inline" | "stored" = "open";
  let deadlinePassed = false;
  let resolveTimedOut: (value: "timeout") => void = () => undefined;
  const timedOut = new Promise<"timeout">((resolve) => (resolveTimedOut = resolve));
  const store = (): void => {
    if (choice !== "open") return;
    choice = "stored";
    resolveTimedOut("timeout");
  };
  const passDeadline = (): void => {
    deadlinePassed = true;
    store();
  };
  const timer = deadlineMs > 0 ? setTimeout(passDeadline, deadlineMs) : undefined;
  if (deadlineMs <= 0) passDeadline();
  return {
    answerInline: () => {
      if (choice === "open") choice = "inline";
      return choice === "inline";
    },
    attemptFailed: () => {
      if (choice !== "inline") return;
      choice = "open";
      if (deadlinePassed) store();
    },
    timedOut,
    stop: () => clearTimeout(timer),
  };
}

/**
 * A JSON job's answer once the request's attempts end in time: its rows after the job's
 * facts, or, when another attempt holds the job, where it stands, as a request past its
 * deadline is answered. No R2 read: the timeline is written in the background, and
 * `GET /jobs/:id` has it.
 */
function jsonAnswer(record: GraphJobRecord, outcome: Committed): Response {
  switch (outcome.kind) {
    case "json": {
      const meta = JSON.stringify({ jobId: record.jobId, nodeCount: record.nodeCount, failedTaskAttempts: record.failedAttempts });
      return jsonText(`${meta.slice(0, -1)},${outcome.text.slice(1)}`);
    }
    case "superseded":
      return json({ jobId: record.jobId, kind: "json", state: record.state }, 202);
    case "published":
      throw new WcolError("bug", "a json job published an export");
  }
}

/**
 * A job's attempts ended without answering a request. Each failure was recorded on the job, or
 * recording it failed: then the job keeps its lease, and alarm recovery takes it when that ends.
 */
function settleBackground(jobId: string, error: unknown): void {
  console.warn(JSON.stringify({ event: "job_settled_in_background", jobId, error: errorMessage(error), errorClass: classOf(error) }));
}

/** `GET /jobs/:id`. A live lease with no alarm is not treated as stranded. */
export async function graphJobStatus(
  ctx: GraphJobContext,
  jobId: string,
): Promise<GraphJobRecord & Partial<AttemptTiming> & ReturnType<typeof resultFields> & { idempotent?: boolean }> {
  // The caller has seen that the job is there: a record that cannot be read is a mistake of ours, not no job.
  const record = requireJobRecord(await ctx.store.get(jobKey(jobId)));
  const alarmAt = await ctx.getAlarm();
  if (shouldArmAlarm(record, alarmAt, Date.now())) await arm(ctx);
  const timing = await readAttemptTiming(ctx, jobId);
  return { ...shownRecord(record), ...resultFields(await readResult(ctx, record)), ...timing };
}

export async function isGraphJob(ctx: GraphJobContext, jobId: string): Promise<boolean> {
  return (await ctx.store.get(jobKey(jobId))) != null;
}
