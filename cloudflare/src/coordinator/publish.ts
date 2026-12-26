/**
 * Publishing an attempt's result, the job's commit, as a recoverable state transition. The
 * attempt stages its result under its own key, marks the job `publishing` it, then writes the
 * published object create-once and completes the job. From the mark on, the job's result is
 * that staged body: a retry or recovery finishes publishing it (`finishPublication`) rather
 * than running another attempt, whose result could never match what may already be published.
 * An append to an Iceberg table publishes by a commit to its catalog instead
 * (`iceberg-append.ts`).
 */
import type { OutputLayout } from "../../../src/runtime/execution-graph.ts";
import type { ObjectPart } from "../../../src/runtime/coordinator/run-graph.ts";
import { WcolError } from "../../../src/runtime/error-class.ts";
import { r2Bucket } from "../node/node.ts";
import type { R2OutputBucket } from "../r2.ts";
import { commitAppend, stageAppend } from "./iceberg-append.ts";
import { updateAttempt } from "./ledger.ts";
import { outputBucket } from "./plan.ts";
import { jobEnded } from "./sweep.ts";
import type { GraphJobContext } from "./context.ts";
import {
  type GraphJobRecord,
  type IcebergAppend,
  type JobDescriptor,
  manifestKey,
  manifestParts,
  modelKey,
  type ModelTrainingSummary,
  pointerKey,
} from "./record.ts";

/** Where a job publishes its result: from its descriptor, so recovery publishes to the same place. */
export type Publication =
  | { kind: "parquet"; bucket: string; prefix: string }
  | { kind: "iceberg"; append: IcebergAppend }
  | { kind: "model"; name: string };

export function publicationOf(descriptor: JobDescriptor): Publication {
  if (descriptor.kind === "parquet" && descriptor.append) return { kind: "iceberg", append: descriptor.append };
  if (descriptor.kind === "parquet" && descriptor.bucket && descriptor.prefix !== undefined) {
    return { kind: "parquet", bucket: descriptor.bucket, prefix: descriptor.prefix };
  }
  if (descriptor.kind === "model" && descriptor.modelName) return { kind: "model", name: descriptor.modelName };
  throw new WcolError("bug", `a ${descriptor.kind} job has no publication`);
}

/**
 * Create-once pointer: the existing body is this attempt's manifest, or it belongs to someone
 * else. The manifest names its attempt itself: an export of no parts has no part to name it.
 */
export function publishedPointerMatches(body: string, jobId: string, attempt: number): boolean {
  try {
    const parsed = JSON.parse(body) as { jobId?: string; attempt?: number };
    return parsed.jobId === jobId && parsed.attempt === attempt;
  } catch {
    return false;
  }
}

const stagedModelKey = (jobId: string, attempt: number) => `_jobs/${jobId}/a${attempt}/model.json`;

/** Whether `attempt` completed the job by publishing `outputs` as a Parquet export. */
export async function publishParquet(
  ctx: GraphJobContext,
  job: GraphJobRecord,
  publication: Extract<Publication, { kind: "parquet" }>,
  outputs: ObjectPart[],
  attempt: number,
  layout?: OutputLayout,
  resultKey?: string,
): Promise<boolean> {
  const manifest = {
    jobId: job.jobId,
    attempt,
    publishedAt: new Date().toISOString(),
    format: "parquet" as const,
    layout: layout ?? (outputs.length > 1 ? "partitioned" : "single_file"),
    resultKey: resultKey ?? outputs[0]?.objectKey,
    parts: outputs.map((part) => ({
      objectKey: part.objectKey,
      bytes: part.bytes,
      ...(part.rows === undefined ? {} : { rows: part.rows }),
      ...(part.partitionValues.length ? { partitionValues: part.partitionValues } : {}),
      taskId: part.taskId,
      attempt,
    })),
  };
  const bucket = r2Bucket(ctx.env, publication.bucket);
  const staged = await putOnce(bucket, manifestKey(job.jobId, attempt), JSON.stringify(manifest));
  return publish(ctx, job.jobId, attempt, publication, staged);
}

/** Whether `attempt` completed the job by appending `outputs` to its Iceberg table. */
export async function publishAppend(
  ctx: GraphJobContext,
  job: GraphJobRecord,
  publication: Extract<Publication, { kind: "iceberg" }>,
  outputs: ObjectPart[],
  attempt: number,
): Promise<boolean> {
  const staged = await stageAppend(ctx, job.jobId, publication.append, outputs, attempt);
  return publish(ctx, job.jobId, attempt, publication, staged);
}

/** Whether `attempt` completed the job by publishing its model. */
export async function publishModel(
  ctx: GraphJobContext,
  job: GraphJobRecord,
  attempt: number,
  publication: Extract<Publication, { kind: "model" }>,
  artifact: { centroids: number[]; features: string[]; means: number[]; scales: number[]; options: Record<string, number> },
  summary: ModelTrainingSummary,
): Promise<boolean> {
  if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(publication.name)) throw new WcolError("bad_input", "invalid model name");
  if (!Number.isInteger(summary.iterations) || summary.iterations < 0 || !Number.isFinite(summary.inertia) || summary.inertia < 0) {
    throw new WcolError("bug", "invalid model training summary");
  }
  const body = JSON.stringify({ formatVersion: 1, ...artifact, training: summary, jobId: job.jobId });
  const staged = await putOnce(outputBucket(ctx.env), stagedModelKey(job.jobId, attempt), body);
  return publish(ctx, job.jobId, attempt, publication, staged);
}

/** Mark the job publishing `attempt`'s staged body, then publish it. Whether the job completed. */
async function publish(ctx: GraphJobContext, jobId: string, attempt: number, publication: Publication, staged: string): Promise<boolean> {
  const marked = await updateAttempt(ctx, jobId, attempt, (record) => {
    record.publishing = attempt;
  });
  return marked !== undefined && (await finishPublication(ctx, marked, publication, staged));
}

/**
 * Publish the body the job's `publishing` attempt staged, then complete the job. Idempotent:
 * the published object is create-once and must already be this attempt's, and the completion
 * is fenced on the attempt. Whether the job completed.
 */
export async function finishPublication(
  ctx: GraphJobContext,
  record: GraphJobRecord,
  publication: Publication,
  staged?: string,
): Promise<boolean> {
  const attempt = record.publishing;
  if (attempt === undefined) throw new WcolError("bug", `job ${record.jobId} is not publishing`);
  switch (publication.kind) {
    case "parquet":
      return finishParquet(ctx, record.jobId, attempt, publication, staged);
    case "model":
      return finishModel(ctx, record.jobId, attempt, publication, staged);
    case "iceberg":
      return finishAppend(ctx, record.jobId, attempt, publication, staged);
  }
}

async function finishAppend(
  ctx: GraphJobContext,
  jobId: string,
  attempt: number,
  { append }: Extract<Publication, { kind: "iceberg" }>,
  staged: string | undefined,
): Promise<boolean> {
  const appended = await commitAppend(ctx, jobId, attempt, append, staged);
  return complete(
    ctx,
    jobId,
    attempt,
    (record) => {
      record.snapshotId = appended.snapshotId;
      record.outputRows = appended.rows;
      record.outputObjects = appended.files;
      record.outputBytes = appended.bytes;
    },
    [],
  );
}

async function finishParquet(
  ctx: GraphJobContext,
  jobId: string,
  attempt: number,
  { bucket: name, prefix }: Extract<Publication, { kind: "parquet" }>,
  staged: string | undefined,
): Promise<boolean> {
  const bucket = r2Bucket(ctx.env, name);
  const key = manifestKey(jobId, attempt);
  const pointer = pointerKey(prefix);
  const ours = (text: string) => publishedPointerMatches(text, jobId, attempt);
  const body = staged ?? (await stagedBody(bucket, key, pointer, (_published, text) => ours(text)));
  const created = await bucket.put(pointer, body, { onlyIf: { etagDoesNotMatch: "*" } });
  if (created == null) {
    const existing = await bucket.get(pointer);
    if (!ours(existing && existing.body != null ? await existing.text() : "")) {
      throw new WcolError("bad_input", `published pointer ${pointer} already exists for a different result`);
    }
  }
  const parts = manifestParts(body);
  return complete(
    ctx,
    jobId,
    attempt,
    (record) => {
      record.manifestKey = key;
      record.outputObjects = parts.length;
      record.outputBytes = parts.reduce((n, part) => n + part.bytes, 0);
    },
    parts.map((part) => part.objectKey),
  );
}

async function finishModel(
  ctx: GraphJobContext,
  jobId: string,
  attempt: number,
  { name }: Extract<Publication, { kind: "model" }>,
  staged: string | undefined,
): Promise<boolean> {
  const bucket = outputBucket(ctx.env);
  const key = modelKey(name);
  const ours = (published: { customMetadata?: Record<string, string> }) => published.customMetadata?.wcolJobId === jobId;
  const body = staged ?? (await stagedBody(bucket, stagedModelKey(jobId, attempt), key, ours));
  const created = await bucket.put(key, body, {
    onlyIf: { etagDoesNotMatch: "*" },
    customMetadata: { wcolJobId: jobId, modelFormatVersion: "1" },
    httpMetadata: { contentType: "application/json" },
  });
  if (created == null) {
    const existing = await bucket.get(key);
    if (!existing || !ours(existing)) throw new WcolError("bad_input", `model ${name} already exists`);
  }
  const { training } = JSON.parse(body) as { training: ModelTrainingSummary };
  return complete(
    ctx,
    jobId,
    attempt,
    (record) => {
      record.modelName = name;
      record.modelKey = key;
      record.modelSummary = training;
    },
    [],
  );
}

/** Complete the job as `attempt`, which holds it, and end it keeping `outputs`. Whether it did. */
async function complete(
  ctx: GraphJobContext,
  jobId: string,
  attempt: number,
  result: (record: GraphJobRecord) => void,
  outputs: string[],
): Promise<boolean> {
  const completed = await updateAttempt(ctx, jobId, attempt, (record) => {
    result(record);
    record.state = "completed";
    record.leaseUntil = 0;
    delete record.publishing;
    delete record.error;
    delete record.errorClass;
  });
  if (completed) await jobEnded(ctx, jobId, async () => outputs);
  return completed !== undefined;
}

/** Put `body` at `key` unless something is there; the body there. */
async function putOnce(bucket: R2OutputBucket, key: string, body: string): Promise<string> {
  if ((await bucket.put(key, body, { onlyIf: { etagDoesNotMatch: "*" } })) != null) return body;
  const existing = await bucket.get(key);
  if (!existing || existing.body == null) throw new WcolError("retryable", `${key} is missing after a create-once put found it`);
  return existing.text();
}

/**
 * The body staged at `staged`. A publishing job's staged body is never deleted, so when it is
 * missing only the published object, if it is this attempt's, can stand in: it is staged
 * again from that. Anything else is a bug, which no retry mends. `ours` is given the published
 * object's body as read: an R2 body is read once.
 */
async function stagedBody(
  bucket: R2OutputBucket,
  staged: string,
  published: string,
  ours: (published: { customMetadata?: Record<string, string> }, body: string) => boolean,
): Promise<string> {
  const found = await bucket.get(staged);
  if (found && found.body != null) return found.text();
  const existing = await bucket.get(published);
  const body = existing && existing.body != null ? await existing.text() : undefined;
  if (!existing || body === undefined || !ours(existing, body)) {
    throw new WcolError("bug", `staged ${staged} is missing, and ${published} is not its publication`);
  }
  return putOnce(bucket, staged, body);
}
