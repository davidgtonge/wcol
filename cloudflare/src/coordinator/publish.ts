import type { OutputLayout } from "../../../src/runtime/coordinator/execution-graph.ts";
import type { ObjectPart } from "../../../src/runtime/coordinator/run-graph.ts";
import { WcolError } from "../../../src/runtime/error-class.ts";
import { r2Bucket } from "../node/node.ts";
import { updateAttempt } from "./ledger.ts";
import { jobEnded } from "./sweep.ts";
import {
  type GraphJobContext,
  type GraphJobRecord,
  jobHasEnded,
  jobKey,
  manifestKey,
  type ModelTrainingSummary,
  pointerKey,
  requireJobRecord,
} from "./record.ts";

/** Create-once pointer: the existing body is this attempt's manifest, or it belongs to someone else. */
export function publishedPointerMatches(body: string, jobId: string, attempt: number): boolean {
  try {
    const parsed = JSON.parse(body) as { jobId?: string; parts?: { attempt?: number }[] };
    return (
      parsed.jobId === jobId &&
      Array.isArray(parsed.parts) &&
      parsed.parts.length > 0 &&
      parsed.parts.every((part) => part.attempt === attempt)
    );
  } catch {
    return false;
  }
}

type ManifestPart = { objectKey: string; bytes: number };

/**
 * Publish `attempt`'s Parquet outputs under `prefix`. The manifest is staged under the attempt,
 * and the record says the attempt is publishing it, before the pointer is created: from then
 * the job's result is that manifest, and a retry or recovery finishes publishing it
 * (`finishPublication`) rather than running another attempt, whose pointer could never match.
 */
export async function publishParquet(
  ctx: GraphJobContext,
  job: GraphJobRecord,
  prefix: string,
  bucketName: string,
  outputs: ObjectPart[],
  attempt: number,
  layout?: OutputLayout,
  resultKey?: string,
): Promise<void> {
  const manifest = {
    jobId: job.jobId,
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
  const body = JSON.stringify(manifest);
  await r2Bucket(ctx.env, bucketName).put(manifestKey(job.jobId, attempt), body);
  const publishing = await updateAttempt(ctx, job.jobId, attempt, (record) => {
    record.publishing = attempt;
  });
  if (publishing) await finishPublication(ctx, publishing, prefix, bucketName, body);
}

/**
 * Create the pointer to the manifest `record.publishing` staged, then complete the job.
 * Both steps are idempotent: the pointer is create-once and must already be this manifest, and
 * the completion is fenced on the publishing attempt.
 */
export async function finishPublication(
  ctx: GraphJobContext,
  record: GraphJobRecord,
  prefix: string,
  bucketName: string,
  staged?: string,
): Promise<void> {
  const { jobId, publishing: attempt } = record;
  if (attempt === undefined) throw new WcolError("bug", `job ${jobId} is not publishing`);
  const bucket = r2Bucket(ctx.env, bucketName);
  const key = manifestKey(jobId, attempt);
  const body = staged ?? (await (await bucket.get(key))?.text());
  if (body === undefined) throw new Error(`staged manifest ${key} is missing`);
  const pointer = pointerKey(prefix);
  const created = await bucket.put(pointer, body, { onlyIf: { etagDoesNotMatch: "*" } });
  if (created == null) {
    const existing = await bucket.get(pointer);
    const text = existing && existing.body != null ? await existing.text() : "";
    if (!publishedPointerMatches(text, jobId, attempt)) {
      throw new WcolError("bad_input", `published pointer ${pointer} already exists for a different result`);
    }
  }
  const parts = (JSON.parse(body) as { parts: ManifestPart[] }).parts;
  const committed = await updateAttempt(ctx, jobId, attempt, (current) => {
    current.manifestKey = key;
    current.outputObjects = parts.length;
    current.outputBytes = parts.reduce((n, part) => n + part.bytes, 0);
    current.state = "completed";
    current.leaseUntil = 0;
    delete current.publishing;
    delete current.error;
    delete current.errorClass;
  });
  if (committed) await jobEnded(ctx, jobId, parts.map((part) => part.objectKey));
}

export async function publishModel(
  ctx: GraphJobContext,
  job: GraphJobRecord,
  attempt: number,
  name: string,
  artifact: { centroids: number[]; features: string[]; means: number[]; scales: number[]; options: Record<string, number> },
  summary: ModelTrainingSummary,
): Promise<void> {
  if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(name)) throw new WcolError("bad_input", "invalid model name");
  if (!Number.isInteger(summary.iterations) || summary.iterations < 0 || !Number.isFinite(summary.inertia) || summary.inertia < 0) {
    throw new WcolError("bug", "invalid model training summary");
  }
  const current = requireJobRecord(await ctx.store.get(jobKey(job.jobId)));
  if (current.executionAttempt !== attempt || jobHasEnded(current)) return;
  const key = `_models/${name}/model.json`;
  const body = JSON.stringify({ formatVersion: 1, ...artifact, training: summary, jobId: job.jobId });
  const bucket = ctx.env.OUTPUT;
  if (!bucket) throw new Error("R2 output binding is missing");
  const created = await bucket.put(key, body, {
    onlyIf: { etagDoesNotMatch: "*" },
    customMetadata: { wcolJobId: job.jobId, modelFormatVersion: "1" },
    httpMetadata: { contentType: "application/json" },
  });
  if (created == null) {
    const existing = await bucket.get(key);
    if (existing?.customMetadata?.wcolJobId !== job.jobId) {
      throw new WcolError("bad_input", `model ${name} already exists`);
    }
  }
  const committed = await updateAttempt(ctx, job.jobId, attempt, (record) => {
    record.modelName = name;
    record.modelKey = key;
    record.modelSummary = summary;
    record.state = "completed";
    record.leaseUntil = 0;
    delete record.error;
    delete record.errorClass;
  });
  if (committed) await jobEnded(ctx, job.jobId, []);
}
