/**
 * Publishing an attempt's result, the job's commit, as a recoverable state transition. The
 * attempt stages its result under its own key, marks the job `publishing` it, then writes the
 * published object create-once and completes the job. From the mark on, the job's result is
 * that staged body: recovery finishes publishing it (`finishPublication`) rather than running
 * another attempt, whose result could never match what may already be published. Each try is
 * counted before it is made (`beginPublication`), and when the tries run out recovery looks
 * for what the last may have published (`completeIfPublished`) before it fails the job.
 * An append to an Iceberg table publishes by a commit to its catalog instead
 * (`iceberg-append.ts`).
 */
import type { OutputLayout } from "../../../src/runtime/execution-graph.ts";
import type { ModelOptions } from "../../../src/runtime/coordinator/plan-dispatch.ts";
import type { ObjectPart } from "../../../src/runtime/coordinator/run-graph.ts";
import { WcolError } from "../../../src/runtime/error-class.ts";
import { r2Bucket } from "../node/node.ts";
import type { R2OutputBucket } from "../r2.ts";
import { type Appended, commitAppend, committedAppend, stageAppend } from "./iceberg-append.ts";
import { updateAttempt } from "./ledger.ts";
import { outputBucket } from "./plan.ts";
import { jobEnded } from "./sweep.ts";
import type { GraphJobContext } from "./context.ts";
import {
  completedJob,
  type GraphJobRecord,
  type IcebergAppend,
  type JobResult,
  type JobDescriptor,
  manifestKey,
  manifestParts,
  modelKey,
  type ModelTrainingSummary,
  pointerKey,
  publicationTry,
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

/** A trained model as it is published, but for what says how its training went. */
export type ModelArtifact = { centroids: number[]; features: string[]; means: number[]; scales: number[]; options: ModelOptions };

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
  artifact: ModelArtifact,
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

/**
 * A try to publish what `attempt` staged begins: it is counted on the record, which marks the
 * job publishing (`publicationTry`). The one place a try is counted, before anything of the try
 * is done: one that fails at its first read, or is never heard of again, is counted too.
 * Whether the attempt still holds the job.
 */
export async function beginPublication(ctx: GraphJobContext, jobId: string, attempt: number): Promise<boolean> {
  return (await updateAttempt(ctx, jobId, attempt, publicationTry)) !== undefined;
}

/** The attempt's own try, with the body it `staged` in hand. Whether the job completed. */
async function publish(ctx: GraphJobContext, jobId: string, attempt: number, publication: Publication, staged: string): Promise<boolean> {
  return (await beginPublication(ctx, jobId, attempt)) && (await finishPublication(ctx, jobId, attempt, publication, staged));
}

/**
 * Publish the body `attempt` staged, then complete the job: a try, begun before
 * (`beginPublication`). Idempotent: the published object is create-once and must already be this
 * attempt's, and the completion is fenced on the attempt. Whether the job completed.
 */
export async function finishPublication(ctx: GraphJobContext, jobId: string, attempt: number, publication: Publication, staged?: string): Promise<boolean> {
  switch (publication.kind) {
    case "parquet":
      return finishParquet(ctx, jobId, attempt, publication, staged);
    case "model":
      return finishModel(ctx, jobId, attempt, publication, staged);
    case "iceberg":
      return finishAppend(ctx, jobId, attempt, publication, staged);
  }
}

async function finishAppend(
  ctx: GraphJobContext,
  jobId: string,
  attempt: number,
  { append }: Extract<Publication, { kind: "iceberg" }>,
  staged: string | undefined,
): Promise<boolean> {
  return completed(ctx, jobId, attempt, appendResult(await commitAppend(ctx, jobId, attempt, append, staged)));
}

/** A job's result and the objects it keeps, as its publication says them. */
type Published = { result: JobResult; outputs: string[] };

function appendResult(appended: Appended): Published {
  const result: JobResult = {
    kind: "parquet",
    outputRows: appended.rows,
    ...(appended.snapshotId === undefined ? {} : { snapshotId: appended.snapshotId }),
    outputObjects: appended.files,
    outputBytes: appended.bytes,
  };
  return { result, outputs: [] };
}

/** What the manifest `body`, staged at `key`, says of an export. */
function exportResult(key: string, body: string): Published {
  const parts = manifestParts(body);
  return {
    result: { kind: "parquet", manifestKey: key, outputObjects: parts.length, outputBytes: parts.reduce((n, part) => n + part.bytes, 0) },
    outputs: parts.map((part) => part.objectKey),
  };
}

/** What the model `body`, published at `key` as `name`, says of its training. */
function modelResult(name: string, key: string, body: string): Published {
  const { training } = JSON.parse(body) as { training: ModelTrainingSummary };
  return { result: { kind: "model", modelName: name, modelKey: key, modelSummary: training }, outputs: [] };
}

const exportIsOf = (jobId: string, attempt: number) => (body: string) => publishedPointerMatches(body, jobId, attempt);
const modelIsOf = (jobId: string) => (published: { customMetadata?: Record<string, string> }) => published.customMetadata?.wcolJobId === jobId;

/**
 * What `attempt` published, if its publication is out: the pointer, the model or the table's
 * snapshot is this job's. Reads only.
 */
async function published(ctx: GraphJobContext, jobId: string, attempt: number, publication: Publication): Promise<Published | undefined> {
  switch (publication.kind) {
    case "parquet": {
      const pointer = await r2Bucket(ctx.env, publication.bucket).get(pointerKey(publication.prefix));
      const body = pointer && pointer.body != null ? await pointer.text() : "";
      return exportIsOf(jobId, attempt)(body) ? exportResult(manifestKey(jobId, attempt), body) : undefined;
    }
    case "model": {
      const key = modelKey(publication.name);
      const model = await outputBucket(ctx.env).get(key);
      return model && model.body != null && modelIsOf(jobId)(model) ? modelResult(publication.name, key, await model.text()) : undefined;
    }
    case "iceberg": {
      const appended = await committedAppend(ctx, jobId, attempt, publication.append);
      return appended && appendResult(appended);
    }
  }
}

/**
 * Complete the job if `attempt`'s publication is out, writing nothing but the job's record: for
 * a job whose tries ran out with the last never heard of, which may have published and been
 * lost before it completed the job. Whether the job completed.
 */
export async function completeIfPublished(ctx: GraphJobContext, jobId: string, attempt: number, publication: Publication): Promise<boolean> {
  const out = await published(ctx, jobId, attempt, publication);
  return out !== undefined && (await completed(ctx, jobId, attempt, out));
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
  const ours = exportIsOf(jobId, attempt);
  const body = staged ?? (await stagedBody(bucket, key, pointer, (_published, text) => ours(text)));
  const created = await bucket.put(pointer, body, { onlyIf: { etagDoesNotMatch: "*" } });
  if (created == null) {
    const existing = await bucket.get(pointer);
    if (!ours(existing && existing.body != null ? await existing.text() : "")) {
      throw new WcolError("bad_input", `published pointer ${pointer} already exists for a different result`);
    }
  }
  return completed(ctx, jobId, attempt, exportResult(key, body));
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
  const ours = modelIsOf(jobId);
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
  return completed(ctx, jobId, attempt, modelResult(name, key, body));
}

/** Complete the job with what `attempt`, which holds it, published, and end it keeping its outputs. Whether it did. */
async function completed(ctx: GraphJobContext, jobId: string, attempt: number, { result, outputs }: Published): Promise<boolean> {
  const done = await updateAttempt(ctx, jobId, attempt, (record) => completedJob(record, result));
  if (done) await jobEnded(ctx, jobId, async () => outputs);
  return done !== undefined;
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
