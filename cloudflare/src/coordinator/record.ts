/** Job records, their storage keys and limits. No R2 or SQLite calls. */
import type { ContainerInstance } from "../node/containers.ts";
import type { ReducerRuntime } from "../node/session.ts";
import type { IcebergName, JobSourceLocation } from "../../../src/runtime/coordinator/plan-dispatch.ts";
import type { GraphJobSource } from "../node/node.ts";
import { parseJsonObject } from "../http.ts";
import { messageOf, WcolError, type ErrorClass } from "../../../src/runtime/error-class.ts";

export type ModelTrainingSummary = { iterations: number; converged: boolean; inertia: number };

const JOB_KINDS = new Set(["json", "parquet", "model"]);
const JOB_STATES = new Set(["accepted", "running", "completed", "failed"]);

/** What `GET /jobs/:id` reports. Bounded: ids, states, keys and counts only. */
export type GraphJobRecord = {
  jobId: string;
  kind: "json" | "parquet" | "model";
  state: "accepted" | "running" | "completed" | "failed";
  executionAttempt: number;
  failedAttempts: number;
  nodeCount: number;
  createdAt: number;
  updatedAt: number;
  leaseUntil?: number;
  /** `json` that outlived the request: its body in R2 (`OUTPUT`). */
  resultKey?: string;
  /** Authoritative parquet manifest, `_jobs/{jobId}/a{attempt}/manifest.json`. */
  manifestKey?: string;
  /**
   * The attempt whose Parquet manifest is being published: its pointer may exist already. The
   * job completes by publishing that manifest (`finishPublication`), never by another attempt.
   */
  publishing?: number;
  /** Failed tries to finish the publication: capped as an attempt's failures are. */
  publishFailures?: number;
  outputObjects?: number;
  outputBytes?: number;
  outputKey?: string;
  outputEtag?: string;
  error?: string;
  /** What `error` means for the job: only a `retryable` one is retried. */
  errorClass?: ErrorClass;
  /** Set when a source has no etag and this job must not become a 202. */
  syncOnly?: boolean;
  /** Host fan-in cap for this job (`maxActiveIngress`). Omit to use `WCOL_MAX_ACTIVE_INGRESS`. */
  maxActiveIngress?: number;
  /** Where the job's hash reducers run. Omitted: node Durable Objects. */
  reducerRuntime?: ReducerRuntime;
  /** Why they run there (`chooseReducers`), for the console and the job status. */
  reducerReason?: string;
  /** Instance type for container reducers. Omitted: the container class's default. */
  reducerInstance?: ContainerInstance;
  /** SHA-256 of the claimed request body. A second body for this job id is rejected. */
  requestFingerprint?: string;
  /** SHA-256 of the graph bytes. Locates the content-addressed R2 objects. */
  graphDigest?: string;
  modelName?: string;
  modelKey?: string;
  modelSummary?: ModelTrainingSummary;
  /** The snapshot an append added to its Iceberg table; none when it had no rows to add. */
  snapshotId?: string;
  /** The rows an append added. */
  outputRows?: number;
};

/** The append a job makes, fixed when it is submitted: in its descriptor. */
export type IcebergAppend = {
  readonly name: IcebergName;
  /** The table as it was planned for, as the planner's own text. */
  readonly target: string;
  /** The id of the snapshot the job adds, a decimal string: more than a JSON number holds. */
  readonly snapshotId: string;
};

export type PinnedSource = { location: JobSourceLocation; etag: string; size: number };

export type JobDescriptor = {
  fingerprint: string;
  sources: PinnedSource[];
  /** The Iceberg tables whose data files are among the sources, in the planner's own text. */
  icebergTables?: readonly string[];
  rowCap: number;
  byteCap: number;
  bucket?: string;
  prefix?: string;
  /** Set for a `parquet` job whose files are appended to an Iceberg table, not published under `prefix`. */
  append?: IcebergAppend;
  kind: GraphJobRecord["kind"];
  modelName?: string;
  modelOptions?: { numClusters: number; maxIterations: number; seed: number; tolerance: number };
  /** The request body of a job of steps: each next graph is planned from the steps' rows. */
  stepBody?: string;
};

export const LEASE_MS = 120_000;
export const RENEW_MS = 30_000;
export const ALARM_MS = 45_000;
export const MAX_ATTEMPTS = 3;
/** An attempt no task has beaten for this long is stalled (`renewal.ts`). */
export const STALL_MS = 90_000;
export const JSON_MAX_BYTES = 1_048_576;

/** Storage boundary: required ledger fields. Optional fields stay as stored. */
export function readJobRecord(value: unknown): GraphJobRecord | undefined {
  if (value == null || typeof value !== "object") return undefined;
  const row = value as Record<string, unknown>;
  if (typeof row.jobId !== "string" || row.jobId.length === 0) return undefined;
  if (typeof row.kind !== "string" || !JOB_KINDS.has(row.kind)) return undefined;
  if (typeof row.state !== "string" || !JOB_STATES.has(row.state)) return undefined;
  if (typeof row.executionAttempt !== "number" || !Number.isInteger(row.executionAttempt)) return undefined;
  return value as GraphJobRecord;
}

export function requireJobRecord(value: unknown): GraphJobRecord {
  const record = readJobRecord(value);
  if (!record) throw new WcolError("bug", "job ledger row is missing or invalid");
  return record;
}

/** Whether the job has ended: nothing changes its record after. */
export function jobHasEnded(record: GraphJobRecord): boolean {
  return record.state === "completed" || record.state === "failed";
}

/**
 * What follows a failed attempt. `fail`: the failure is the request's, or a bug, and fails the
 * job. `exhausted`: it was retryable, but its retries ran out. `publish`: finish publishing the
 * manifest `publishing` names.
 */
export type NextStep = { kind: "fail" } | { kind: "exhausted"; of: "attempts" | "publication" } | { kind: "attempt" } | { kind: "publish" };

/**
 * What follows a failure of class `errorClass` of `record`'s attempt, already counted in
 * `failedAttempts` and, while publishing, `publishFailures` (a lost attempt, which no one
 * counted, is a retryable failure). Only an infrastructure failure is retried, at most
 * `MAX_ATTEMPTS` times. An attempt that began publishing is retried by finishing its
 * publication, whatever the attempts used: that runs no task and is idempotent. Its tries are
 * capped too, as a failure no retry mends would otherwise keep the job running for good.
 * Pure: the request's own retries and alarm recovery both decide here.
 */
export function decideRetry(
  record: Pick<GraphJobRecord, "executionAttempt" | "failedAttempts" | "publishing" | "publishFailures">,
  errorClass: ErrorClass,
): NextStep {
  switch (errorClass) {
    case "refused":
    case "bad_input":
    case "bug":
      return { kind: "fail" };
    case "retryable":
      if (record.publishing !== undefined) {
        return (record.publishFailures ?? 0) >= MAX_ATTEMPTS ? { kind: "exhausted", of: "publication" } : { kind: "publish" };
      }
      if (record.failedAttempts >= MAX_ATTEMPTS || record.executionAttempt >= MAX_ATTEMPTS) return { kind: "exhausted", of: "attempts" };
      return { kind: "attempt" };
  }
}

export const jobKey = (jobId: string) => `graph-job:${jobId}`;
export const idempotencyKey = (key: string) => `graph-job-idempotency:${key}`;
export const taskKey = (jobId: string, taskId: number) => `graph-job-task:${jobId}:${taskId}`;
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
  return messageOf(error).slice(0, 500);
}

export function toTaskSource(location: JobSourceLocation): GraphJobSource {
  return "url" in location ? { url: location.url } : { bucket: location.bucket, key: location.key };
}

/**
 * A task whose output objects are written: what recovery may reuse and republish. The
 * objects themselves are in R2 at `outputsKey` (one list for the attempt): a task exporting
 * by `partitionBy` can write thousands, more than a storage value holds.
 */
export type DurableTaskRow = {
  taskId: number;
  slot?: number;
  state: "durable";
  executionAttempt: number;
  requestCount: number;
  fetchedBytes: number;
  outputsKey: string;
};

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

export function readDurableRow(row: unknown): DurableTaskRow | null {
  const durable = row as Partial<DurableTaskRow> | undefined;
  return durable?.state === "durable" && typeof durable.outputsKey === "string" ? (durable as DurableTaskRow) : null;
}

export function taskRows(jobId: string, graph: { tasks: { id: number; slot: number; requestCount: number; fetchedBytes: number }[] } | null, attempt: number) {
  if (!graph) return [];
  return graph.tasks.map((task) => ({
    key: taskKey(jobId, task.id),
    value: {
      taskId: task.id,
      slot: task.slot,
      state: "pending",
      executionAttempt: attempt,
      requestCount: task.requestCount,
      fetchedBytes: task.fetchedBytes,
    },
  }));
}
