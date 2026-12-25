/** Job records, their storage keys and limits. No R2 or SQLite calls. */
import type { ContainerInstance } from "../node/containers.ts";
import type { ReducerRuntime } from "../node/session.ts";
import type { JobSourceLocation } from "../../../src/runtime/coordinator/plan-dispatch.ts";
import type { GraphJobSource, GraphTaskEnv } from "../node/node.ts";
import type { R2OutputBucket } from "../r2.ts";
import type { ObjectWasm } from "../wasm.ts";
import type { Liveness } from "./renewal.ts";
import type { ErrorClass } from "../../../src/runtime/error-class.ts";
import { messageOf, WcolError } from "../../../src/runtime/error-class.ts";

/** Durable Object values stay small. Payloads move on the WCS stream, not in storage. */
export const MAX_DO_VALUE_BYTES = 64 * 1024;

/** A stored value's size: its JSON, with byte arrays (stored as bytes) at their length. */
export function encodedValueBytes(value: unknown): number {
  let binary = 0;
  const text = JSON.stringify(value, (_key, field: unknown) => {
    if (!ArrayBuffer.isView(field)) return field;
    binary += field.byteLength;
    return null;
  });
  return new TextEncoder().encode(text ?? "").byteLength + binary;
}

export function assertDoValue(key: string, value: unknown): void {
  const bytes = encodedValueBytes(value);
  if (bytes > MAX_DO_VALUE_BYTES) {
    throw new WcolError("bug", `durable object value ${key} is ${bytes} bytes; limit is ${MAX_DO_VALUE_BYTES}`);
  }
}

type PutStorage = {
  put(key: string, value: unknown): Promise<unknown>;
};

/** Rejects `put` of a JSON value larger than 64 KiB. Other methods pass through. */
export function boundStorage<T extends PutStorage>(storage: T): T {
  return new Proxy(storage, {
    get(target, prop, receiver) {
      if (prop === "put") {
        return (key: string, value: unknown) => {
          assertDoValue(key, value);
          return target.put(key, value);
        };
      }
      const value = Reflect.get(target, prop, receiver);
      return typeof value === "function" ? value.bind(target) : value;
    },
  });
}

export type GraphJobEnv = GraphTaskEnv & {
  OUTPUT?: R2OutputBucket;
  /** Sync budget for `json` jobs, in ms (default 10 000). */
  WCOL_JOB_SYNC_MS?: string;
  /** Upper bound on scan nodes per job (default 32); a request's `maxNodes` is clamped to it. */
  WCOL_MAX_NODES?: string;
  /** Largest explicit `hashReducers` a job may ask for (default 128). */
  WCOL_MAX_REDUCERS?: string;
  /** Largest container instance a job may ask for (default `standard-3`). */
  WCOL_MAX_CONTAINER_INSTANCE?: string;
  /** Comma-separated hostnames URL sources may name; unset refuses URL sources. */
  WCOL_URL_SOURCE_HOSTS?: string;
  /** Iceberg catalogs by name, as JSON (`iceberg.ts`); each one's token is the secret `WCOL_ICEBERG_TOKEN_<NAME>`. */
  WCOL_ICEBERG_CATALOGS?: string;
  /** This worker's own coordinator namespace. */
  WCOL_COORDINATOR?: { idFromName(name: string): unknown; get(id: unknown, options?: { locationHint: string }): unknown };
  /** Node Worker deploy id; must match `wcol-node` for Wasm invalidation. */
  WCOL_NODE_WASM_BUILD?: string;
  /** This deploy; node calls carry it so stale node instances reset (scripts/deploy-worker.ts). */
  WCOL_DEPLOY_ID?: string;
  /**
   * Cap on concurrent RPC/stream establishment (default 6). Burst smoother, not a
   * documented Durable Object RPC hard cap.
   */
  WCOL_DISPATCH_CONCURRENCY?: string;
  /** Concurrent ingress streams at a reducer (default 8). */
  WCOL_MAX_ACTIVE_INGRESS?: string;
  /** Concurrent hash-exchange scans (default 16). Does not bypass the scan window. */
  WCOL_MAX_ACTIVE_SCANS?: string;
  WCOL_JSON_MAX_BYTES?: string;
  WCOL_DISPATCH_TRACE?: string;
  /** An attempt no task has beaten for this long is stalled (`renewal.ts`). Default 90s. */
  WCOL_STALL_MS?: string;
};

export type JobStore = {
  get(key: string): Promise<unknown>;
  put(key: string, value: unknown): Promise<void>;
  delete?(key: string): Promise<boolean | void>;
  setAlarm?(time: number): Promise<void>;
};

export type GraphJobContext = {
  env: GraphJobEnv;
  store: JobStore;
  transaction<T>(run: (txn: JobStore) => Promise<T>): Promise<T>;
  setAlarm(time: number): Promise<void>;
  getAlarm(): Promise<number | null>;
  deleteAlarm(): Promise<void>;
  waitUntil(promise: Promise<unknown>): void;
  list(prefix: string): Promise<Map<string, unknown>>;
  /** Scan work queues for this job's attempts (in memory on the coordinator). */
  work: import("../../../src/runtime/coordinator/unit-claims.ts").WorkQueues;
  /** Each job's latest attempt, for the console's live view (in memory on the coordinator). */
  live: Map<string, LiveAttempt>;
  /** JSON answers being stored after their request was answered, by key (in memory on the coordinator). */
  storing: Map<string, Promise<unknown>>;
  /** When each running attempt last heard from a task (in memory on the coordinator). */
  liveness: Liveness;
  /** This object's coordinator Wasm: planning and the attempt's coordinator tasks. Dropped after each attempt. */
  wasm: ObjectWasm;
  /** The numeric `WCOL_*` settings, parsed from `env` once. */
  settings: import("./settings.ts").JobSettings;
};

/** What the console's live view reads of a running or finished attempt. */
export type LiveAttempt = {
  attempt: number;
  startedAt: number;
  graph: import("./live.ts").LiveGraph;
  timeline: import("../../../src/runtime/coordinator/stage-timeline.ts").StageTimeline;
  /** What each task has reported: scans when they end, reducers once prepared. */
  facts: Map<number, import("./live.ts").TaskFacts>;
  coordinatorColo: string | null;
  /** Size of the job's source objects, for the console's funnel. */
  sourceBytes: number;
};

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
  append?: import("./iceberg-append.ts").IcebergAppend;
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
  let value: unknown;
  try {
    value = JSON.parse(text);
  } catch {
    return undefined;
  }
  return value !== null && typeof value === "object" && !Array.isArray(value) ? (value as Record<string, unknown>) : undefined;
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
