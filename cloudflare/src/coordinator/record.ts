/**
 * A job's record as storage holds it: its type, its one reading, its transitions, its storage
 * keys and the limits it counts against. Pure: no R2 or SQLite calls, and no bindings.
 */
import { CONTAINER_INSTANCES, type ContainerInstance } from "../node/containers.ts";
import type { IcebergName, JobSourceLocation, ModelOptions } from "../../../src/runtime/coordinator/plan-dispatch.ts";
import type { TaskSource } from "../node/types.ts";
import { parseJsonObject } from "../http.ts";
import { isErrorClass, messageOf, WcolError, type ErrorClass } from "../../../src/runtime/error-class.ts";

export type ModelTrainingSummary = { iterations: number; converged: boolean; inertia: number };

export type JobKind = "json" | "parquet" | "model";

/** Where the job's hash reducers run: node Durable Objects unless it names containers and their instance type. */
type ReducerPlacement = { reducerRuntime?: undefined; reducerInstance?: undefined } | { reducerRuntime: "container"; reducerInstance: ContainerInstance };

/** What a job's record holds whatever its kind and state. */
type JobFacts = ReducerPlacement & {
  jobId: string;
  executionAttempt: number;
  failedAttempts: number;
  /** The nodes an attempt used, numbered from 0: told as it ends, and before a later graph opens more than its first. */
  nodeCount: number;
  createdAt: number;
  updatedAt: number;
  /** Until when the job's attempt holds it; 0 once none does. */
  leaseUntil: number;
  /** Set when a source has no etag and this job must not become a 202. */
  syncOnly: boolean;
  /** Host fan-in cap for this job (`maxActiveIngress`). Omit to use `WCOL_MAX_ACTIVE_INGRESS`. */
  maxActiveIngress?: number;
  /** Why the reducers run where they do (`chooseReducers`), for the console and the job status. */
  reducerReason: string;
  /** SHA-256 of the claimed request body. A second body for this job id is rejected. */
  requestFingerprint: string;
  /** SHA-256 of the graph bytes. Locates the content-addressed R2 objects. */
  graphDigest: string;
};

/** What a job that has not completed may be in the middle of. */
type Unfinished = {
  kind: JobKind;
  /**
   * Set once the job's attempt (`executionAttempt`) began publishing the result it staged: the
   * published object may exist already, so the job completes by publishing that result
   * (`finishPublication`), never by another attempt. `tries` counts the tries to publish it, each
   * before it is made (`publicationTry`): one that takes its object with it is counted too.
   */
  publishing?: { tries: number };
  /**
   * The latest attempt whose output objects are all written, and listed in R2 at `outputsKey`:
   * a later attempt may commit those rather than run the graph again (`survivingRun`). The
   * list is in R2 because a task exporting by `partitionBy` can write thousands of objects,
   * more than a storage value holds.
   */
  durableOutputs?: { attempt: number };
};

/** A job whose attempts go on. `error` is its last attempt's failure, if one failed. */
type Open = Unfinished & {
  state: "accepted" | "running";
  error?: string;
  /** What `error` means for the job: only a `retryable` one is retried. */
  errorClass?: ErrorClass;
};

type Failed = Unfinished & { state: "failed"; error: string; errorClass: ErrorClass };

/** A completed job's result, by its kind. */
export type JobResult =
  /** Its answer's body in R2 (`OUTPUT`). */
  | { kind: "json"; resultKey: string }
  /** An export: its authoritative manifest, `_jobs/{jobId}/a{attempt}/manifest.json`. */
  | { kind: "parquet"; manifestKey: string; outputRows?: undefined; snapshotId?: undefined; outputObjects: number; outputBytes: number }
  /** An append to an Iceberg table: the rows it added, and the snapshot that added them, if it had rows to add. */
  | { kind: "parquet"; manifestKey?: undefined; outputRows: number; snapshotId?: string; outputObjects: number; outputBytes: number }
  | { kind: "model"; modelName: string; modelKey: string; modelSummary: ModelTrainingSummary };

/** A job its attempts still hold: the one state an attempt may write from (`updateAttempt`). */
export type OpenJob = JobFacts & Open;

/**
 * A job's record, and what `GET /jobs/:id` reports. Bounded: ids, states, keys and counts only.
 * One flat object in storage, as it always was; its `state` and `kind` say which fields it has.
 */
export type GraphJobRecord = OpenJob | (JobFacts & Failed) | (JobFacts & { state: "completed" } & JobResult);

/** The append a job makes, fixed when it is submitted: in its descriptor. */
export type IcebergAppend = {
  readonly name: IcebergName;
  /** The table as it was planned for, as the planner's own text. */
  readonly target: string;
  /** The id of the snapshot the job adds, a decimal string: more than a JSON number holds. */
  readonly snapshotId: string;
};

export type PinnedSource = { location: JobSourceLocation; etag: string; size: number };

/** What a job's descriptor holds whatever its kind. */
export type DescriptorFacts = {
  sources: PinnedSource[];
  /** The Iceberg tables whose data files are among the sources, in the planner's own text. */
  icebergTables?: readonly string[];
  /** The most bytes of a JSON answer. */
  byteCap: number;
};

/**
 * What recovery runs a job from, beside its graph: fixed when it is planned, and kept in R2 at
 * `descriptorKey`. `stepBody` is the request body of a job of steps: each next graph is planned
 * from the steps' rows.
 */
export type JobDescriptor = DescriptorFacts &
  (
    | { kind: "json"; rowCap: number; stepBody?: string }
    /** Its files are published under `prefix`, or appended to an Iceberg table; its steps' tables are in `bucket` either way. */
    | { kind: "parquet"; bucket: string; prefix: string; append?: IcebergAppend; stepBody?: string }
    | { kind: "model"; modelName: string; modelOptions: ModelOptions }
  );

export const LEASE_MS = 120_000;
export const RENEW_MS = 30_000;
export const ALARM_MS = 45_000;
export const MAX_ATTEMPTS = 3;
/** An attempt no task has beaten for this long is stalled (`renewal.ts`). */
export const STALL_MS = 90_000;
export const JSON_MAX_BYTES = 1_048_576;

const isText = (value: unknown): value is string => typeof value === "string" && value.length > 0;
const isString = (value: unknown): value is string => typeof value === "string";
export const isCount = (value: unknown): value is number => typeof value === "number" && Number.isInteger(value) && value >= 0;
const isNumber = (value: unknown): value is number => typeof value === "number" && Number.isFinite(value);
const unsetOr = (is: (value: unknown) => boolean, value: unknown): boolean => value === undefined || is(value);
const isKind = (value: unknown): boolean => value === "json" || value === "parquet" || value === "model";
export const isObject = (value: unknown): value is Readonly<Record<string, unknown>> => value !== null && typeof value === "object";
const isListOf = (is: (value: unknown) => boolean, value: unknown): boolean => Array.isArray(value) && value.every((item) => is(item));
const isPublishing = (value: unknown): boolean => isObject(value) && isCount(value.tries);
const isDurableOutputs = (value: unknown): boolean => isObject(value) && isCount(value.attempt);
/** What a job that has not completed may be in the middle of, whatever its state. */
const hasUnfinished = (row: Readonly<Record<string, unknown>>): boolean =>
  isKind(row.kind) && unsetOr(isPublishing, row.publishing) && unsetOr(isDurableOutputs, row.durableOutputs);

function hasJobFacts(row: Readonly<Record<string, unknown>>): boolean {
  const reducers =
    row.reducerRuntime === undefined
      ? row.reducerInstance === undefined
      : row.reducerRuntime === "container" && CONTAINER_INSTANCES.some((instance) => instance === row.reducerInstance);
  return (
    reducers &&
    isText(row.jobId) &&
    isCount(row.executionAttempt) &&
    isCount(row.failedAttempts) &&
    isCount(row.nodeCount) &&
    isNumber(row.createdAt) &&
    isNumber(row.updatedAt) &&
    isNumber(row.leaseUntil) &&
    typeof row.syncOnly === "boolean" &&
    unsetOr(isCount, row.maxActiveIngress) &&
    typeof row.reducerReason === "string" &&
    isText(row.requestFingerprint) &&
    isText(row.graphDigest)
  );
}

function hasJobResult(row: Readonly<Record<string, unknown>>): boolean {
  switch (row.kind) {
    case "json":
      return isText(row.resultKey);
    case "parquet": {
      const published = row.manifestKey === undefined ? isCount(row.outputRows) && unsetOr(isString, row.snapshotId) : isText(row.manifestKey);
      return published && isCount(row.outputObjects) && isCount(row.outputBytes);
    }
    case "model":
      return isText(row.modelName) && isText(row.modelKey) && isObject(row.modelSummary);
    default:
      return false;
  }
}

function hasJobState(row: Readonly<Record<string, unknown>>): boolean {
  switch (row.state) {
    case "accepted":
    case "running":
      // Any string: a failure's message may be empty, and the retry it waits for must still read it.
      return hasUnfinished(row) && unsetOr(isString, row.error) && unsetOr(isErrorClass, row.errorClass);
    case "failed":
      return hasUnfinished(row) && isString(row.error) && isErrorClass(row.errorClass);
    case "completed":
      return hasJobResult(row);
    default:
      return false;
  }
}

/**
 * A record as it is stored now. One stored before a publication's tries were one value named
 * the publishing attempt, which is the job's, and counted the tries that failed beside it.
 */
function asStoredNow({ publishFailures, ...row }: Readonly<Record<string, unknown>>): Readonly<Record<string, unknown>> {
  return typeof row.publishing === "number" ? { ...row, publishing: { tries: publishFailures ?? 0 } } : row;
}

/**
 * Storage boundary: the one place a stored record is checked. A value that is no record, or one
 * without the fields its `state` and `kind` promise, is not a job.
 */
export function readJobRecord(value: unknown): GraphJobRecord | undefined {
  if (!isObject(value)) return undefined;
  const row = asStoredNow(value);
  return hasJobFacts(row) && hasJobState(row) ? (row as GraphJobRecord) : undefined;
}

export function requireJobRecord(value: unknown): GraphJobRecord {
  const record = readJobRecord(value);
  if (!record) throw new WcolError("bug", "job ledger row is missing or invalid");
  return record;
}

/** Whether the job has ended: nothing changes its record after. */
export function jobHasEnded(record: GraphJobRecord): record is Exclude<GraphJobRecord, OpenJob> {
  return record.state === "completed" || record.state === "failed";
}

/**
 * Whether a job is stranded: it goes on, no attempt holds it, and it has no alarm to recover it.
 * `alarmAt` alone does not say so: it is null too while the alarm's handler runs. Pure.
 */
export function shouldArmAlarm(record: GraphJobRecord, alarmAt: number | null, now: number): boolean {
  return !jobHasEnded(record) && record.leaseUntil <= now && alarmAt === null;
}

/** What a job's status shows of `record`: all but what only recovery reads. Pure. */
export function shownRecord(record: GraphJobRecord): GraphJobRecord {
  // A failed job keeps what it was in the middle of; a completed one holds neither field.
  if (record.state === "completed") return record;
  const { publishing: _publishing, durableOutputs: _outputs, ...shown } = record;
  return shown;
}

/**
 * `job` as a try to publish its attempt's staged result begins: the first marks it publishing.
 * Written before the try is made, so that the tries a job is given (`decideRetry`) run out
 * whether a try fails or is never heard of again. Pure.
 */
export function publicationTry(job: OpenJob): OpenJob {
  return { ...job, publishing: { tries: (job.publishing?.tries ?? 0) + 1 } };
}

/** `job` completed with `result`, which no attempt holds any more. Pure. */
export function completedJob(job: OpenJob, result: JobResult): GraphJobRecord {
  if (job.kind !== result.kind) throw new WcolError("bug", `a ${job.kind} job completed with the result of a ${result.kind} job`);
  const { state: _state, kind: _kind, publishing: _publishing, durableOutputs: _outputs, error: _error, errorClass: _errorClass, ...facts } = job;
  return { ...facts, ...result, state: "completed", leaseUntil: 0 };
}

/**
 * What follows a failed attempt. `fail`: the failure is the request's, or a bug, and fails the
 * job. `exhausted`: it was retryable, but its retries ran out. `publish`: finish publishing the
 * manifest `publishing` names.
 */
export type NextStep = { kind: "fail" } | { kind: "exhausted"; of: "attempts" | "publication" } | { kind: "attempt" } | { kind: "publish" };

/**
 * What follows a failure of class `errorClass` of `record`'s attempt, already counted in
 * `failedAttempts` (a lost attempt, which no one counted, is a retryable failure). Only an
 * infrastructure failure is retried, at most `MAX_ATTEMPTS` times. An attempt that began
 * publishing is retried by finishing its publication, whatever the attempts used: that runs no
 * task and is idempotent. Its tries are capped too, as a failure no retry mends would otherwise
 * keep the job running for good: each was counted before it was made (`publicationTry`).
 * Pure: the request's own retries and alarm recovery both decide here.
 */
export function decideRetry(record: Pick<OpenJob, "executionAttempt" | "failedAttempts" | "publishing">, errorClass: ErrorClass): NextStep {
  switch (errorClass) {
    case "refused":
    case "bad_input":
    case "bug":
      return { kind: "fail" };
    case "retryable":
      if (record.publishing !== undefined) {
        return record.publishing.tries >= MAX_ATTEMPTS ? { kind: "exhausted", of: "publication" } : { kind: "publish" };
      }
      if (record.failedAttempts >= MAX_ATTEMPTS || record.executionAttempt >= MAX_ATTEMPTS) return { kind: "exhausted", of: "attempts" };
      return { kind: "attempt" };
  }
}

/**
 * `job` after its attempt failed with `message` of class `errorClass`, and what follows
 * (`decideRetry`): the failure is counted, and the job fails or waits for the step that mends it.
 * Pure.
 */
export function failedAttempt(job: OpenJob, errorClass: ErrorClass, message: string): { record: GraphJobRecord; step: NextStep } {
  const counted: OpenJob = { ...job, failedAttempts: job.failedAttempts + 1 };
  const step = decideRetry(counted, errorClass);
  const failure = { error: failureMessage(step, message), errorClass };
  switch (step.kind) {
    case "attempt":
      return { step, record: { ...counted, ...failure } };
    case "publish":
      // The attempt runs nothing more: recovery may take the job at once.
      return { step, record: { ...counted, ...failure, leaseUntil: 0 } };
    case "fail":
    case "exhausted":
      return { step, record: { ...counted, ...failure, state: "failed", leaseUntil: 0 } };
  }
}

/** The most of a failure a record says: it stays a small Durable Object value, as `MAX_DO_VALUE_BYTES` asks. */
const MAX_ERROR_CHARS = 500;

/**
 * What a record says of a failure whose cause is `message`. A long cause is cut, never what is
 * said around it.
 */
function failureMessage(step: NextStep, message: string): string {
  const [before, after] = aroundCause(step);
  return `${before}${message.slice(0, MAX_ERROR_CHARS - before.length - after.length)}${after}`;
}

/**
 * What is said before and after a failure's cause. A publication whose tries ran out may be
 * out all the same, whatever its last try failed with: a write lands though its answer is
 * lost, and a try may never be heard of. The one place that says so.
 */
function aroundCause(step: NextStep): readonly [before: string, after: string] {
  if (step.kind !== "exhausted") return ["", ""];
  switch (step.of) {
    case "attempts":
      return [`failed after ${MAX_ATTEMPTS} attempts: `, ""];
    case "publication":
      return [`publishing failed ${MAX_ATTEMPTS} times: `, "; its result may be published all the same"];
  }
}

export const jobKey = (jobId: string) => `graph-job:${jobId}`;
/** Names the job this coordinator last took on: it runs one at a time. */
export const LAST_JOB_KEY = "graph-job-last";
/** Marks a job the shared coordinator sent to objects of its own, where a repeat of it finds it. */
export const apartKey = (jobId: string) => `graph-job-apart:${jobId}`;
export const idempotencyKey = (key: string) => `graph-job-idempotency:${key}`;
/** What an idempotency key holds: the job it started, and the request that started it. */
export type IdempotencyRow = { jobId: string; fingerprint: string };

/** Storage boundary: a key's row, or undefined where the key is free. */
export function readIdempotencyRow(value: unknown): IdempotencyRow | undefined {
  if (value == null) return undefined;
  const { jobId, fingerprint } = value as Partial<IdempotencyRow>;
  if (typeof jobId !== "string" || typeof fingerprint !== "string") throw new WcolError("bug", "idempotency row is invalid");
  return { jobId, fingerprint };
}

/** Content-addressed by the graph's digest: a second submission never overwrites the first's graph. */
export const graphObjectKey = (jobId: string, digest: string) => `_jobs/${jobId}/graph-${digest}.bin`;
export const descriptorKey = (jobId: string, digest: string) => `_jobs/${jobId}/descriptor-${digest}.json`;

/** Where `attempt` stages its Parquet manifest before it publishes it: create-once per attempt. */
export function manifestKey(jobId: string, attempt: number): string {
  return `_jobs/${jobId}/a${attempt}/manifest.json`;
}

/** Where a model is published: create-once, so a name is one model. */
export const modelKey = (name: string) => `_models/${name}/model.json`;

/** A Parquet manifest's parts: the objects its pointer names, once published. */
export type ManifestPart = { objectKey: string; bytes: number };

/** `text` as a JSON object, or undefined where it is anything else. */
export function jsonObject(text: string): Record<string, unknown> | undefined {
  const parsed = parseJsonObject(text);
  return parsed.kind === "ok" ? parsed.value : undefined;
}

const isManifestPart = (part: unknown): part is ManifestPart => {
  const { objectKey, bytes } = (part ?? {}) as Partial<ManifestPart>;
  return typeof objectKey === "string" && typeof bytes === "number";
};

/** Storage boundary: the parts of a manifest WCOL staged. One that names them otherwise is not what it wrote. */
export function manifestParts(manifest: string): ManifestPart[] {
  const parts = jsonObject(manifest)?.parts;
  if (!Array.isArray(parts) || !parts.every(isManifestPart)) throw new WcolError("bug", "a staged manifest does not name its parts");
  return parts;
}

export function pointerKey(prefix: string): string {
  return prefix.endsWith("/") ? `${prefix}_manifest.json` : `${prefix}/_manifest.json`;
}

export function errorMessage(error: unknown): string {
  return messageOf(error).slice(0, MAX_ERROR_CHARS);
}

/** A job's sources as its tasks read them. An unpinned source (`etag` empty) is read as it is found. */
export function taskSources(descriptor: Pick<JobDescriptor, "sources">): TaskSource[] {
  return descriptor.sources.map(({ location, etag }) => {
    const pin = etag === "" ? null : etag;
    return "url" in location ? { url: location.url, etag: pin } : { bucket: location.bucket, key: location.key, etag: pin };
  });
}

/**
 * The bucket a job writes to: an export's, and for any other the deployment's own, where its
 * steps may keep tables.
 */
export function jobBucket(descriptor: JobDescriptor): string {
  return descriptor.kind === "parquet" ? descriptor.bucket : "output";
}

const isLocation = (value: unknown): boolean => isObject(value) && ("url" in value ? isText(value.url) : isText(value.bucket) && isText(value.key));
/** An unpinned source's etag is empty. */
const isPinnedSource = (value: unknown): boolean => isObject(value) && isLocation(value.location) && isString(value.etag) && isCount(value.size);
const isIcebergName = (value: unknown): boolean => isObject(value) && isText(value.catalog) && isListOf(isText, value.namespace) && isText(value.table);
const isAppend = (value: unknown): boolean => isObject(value) && isIcebergName(value.name) && isText(value.target) && isText(value.snapshotId);
const isModelOptions = (value: unknown): boolean =>
  isObject(value) && isCount(value.numClusters) && isCount(value.maxIterations) && isCount(value.seed) && isNumber(value.tolerance);

function isDescriptor(row: Readonly<Record<string, unknown>>): row is JobDescriptor {
  const facts = isListOf(isPinnedSource, row.sources) && unsetOr((tables) => isListOf(isText, tables), row.icebergTables) && isCount(row.byteCap);
  switch (row.kind) {
    case "json":
      return facts && isCount(row.rowCap) && unsetOr(isText, row.stepBody);
    case "parquet":
      // An append has no prefix: its is empty.
      return facts && isText(row.bucket) && isString(row.prefix) && unsetOr(isAppend, row.append) && unsetOr(isText, row.stepBody);
    case "model":
      return facts && isText(row.modelName) && isModelOptions(row.modelOptions);
    default:
      return false;
  }
}

/** Storage boundary: the one place a stored descriptor is checked. One without what its `kind` promises is not what WCOL wrote. */
export function readDescriptor(text: string): JobDescriptor {
  const row = jsonObject(text);
  if (!row || !isDescriptor(row)) throw new WcolError("bug", "job descriptor is invalid");
  return row;
}

/** One object an attempt committed, as `outputsKey` lists it. */
export type CommittedObject = { taskId: number; objectKey: string; bytes: number; rows?: number; partitionValues: string[] };

export const outputsKey = (jobId: string, attempt: number) => `_jobs/${jobId}/a${attempt}/outputs.json`;

/** Storage boundary: the list an attempt wrote at `outputsKey`. Optional fields stay as stored. */
export function committedObjects(list: string): CommittedObject[] {
  let objects: unknown;
  try {
    objects = JSON.parse(list);
  } catch {
    objects = undefined;
  }
  const isCommitted = (object: unknown): object is CommittedObject => {
    const { taskId, objectKey, bytes, partitionValues } = (object ?? {}) as Partial<CommittedObject>;
    return typeof taskId === "number" && typeof objectKey === "string" && typeof bytes === "number" && Array.isArray(partitionValues);
  };
  if (!Array.isArray(objects) || !objects.every(isCommitted)) throw new WcolError("bug", "an attempt's list of outputs does not name its objects");
  return objects;
}
