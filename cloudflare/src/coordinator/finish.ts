/** Commit one attempt: record outputs, then publish JSON, Parquet, an append or a model. */
import { type ObjectPart } from "../../../src/runtime/coordinator/run-graph.ts";
import { outputBucket, type Prepared } from "./plan.ts";
import { publicationOf, publishAppend, publishModel, publishParquet } from "./publish.ts";
import { runQueryConcatFinalizer } from "./finalizer-concat.ts";
import { updateAttempt } from "./ledger.ts";
import { jobEnded } from "./sweep.ts";
import type { GraphJobContext } from "./context.ts";
import {
  type CommittedObject,
  completedJob,
  type GraphJobRecord,
  jobKey,
  outputsKey,
  requireJobRecord,
} from "./record.ts";
import type { GraphRun } from "./run.ts";
import { WcolError } from "../../../src/runtime/error-class.ts";

/**
 * Record the attempt's outputs: their list in R2, then on the job's record that the attempt
 * wrote them all (`durableOutputs`), while it holds the job. Whether it still did.
 */
async function rememberOutputs(ctx: GraphJobContext, jobId: string, outputs: ObjectPart[], attempt: number): Promise<boolean> {
  if (outputs.length === 0) return true;
  const committed: CommittedObject[] = outputs.map(({ taskId, objectKey, bytes, rows, partitionValues }) => ({
    taskId: taskId ?? -1,
    objectKey,
    bytes,
    rows,
    partitionValues,
  }));
  await outputBucket(ctx.env).put(outputsKey(jobId, attempt), JSON.stringify(committed));
  return (await updateAttempt(ctx, jobId, attempt, (record) => ({ ...record, durableOutputs: { attempt } }))) !== undefined;
}

/**
 * How an attempt's commit ended. `superseded`: a newer attempt, or the job's end, came first,
 * and this attempt completed nothing. `json`: the attempt completed a JSON job with `text`.
 * `published`: it published a Parquet export or a model.
 */
export type Committed = { kind: "superseded" } | { kind: "json"; text: string } | { kind: "published" };

export const SUPERSEDED: Committed = { kind: "superseded" };

/** Let `stored`, the write of a JSON answer to `key`, finish on its own; `readResult` waits for it. */
function storeInBackground(ctx: GraphJobContext, key: string, stored: Promise<unknown>): void {
  const storing = stored
    .catch((error: unknown) => console.warn(JSON.stringify({ event: "result_not_stored", key, error: String(error) })))
    .finally(() => ctx.storing.delete(key));
  ctx.storing.set(key, storing);
  ctx.waitUntil(storing);
}

/**
 * What a job's status says of its rows. `none`: it is not a completed JSON job. `kept`: its
 * answer, from R2. `not_kept`: it completed and R2 does not hold its answer. The request that
 * ran it answered the rows itself and the write behind it failed (`storeInBackground`), or the
 * bucket has dropped the object since. The job stays completed: only a new job has the rows.
 */
export type StoredResult = { kind: "none" } | { kind: "kept"; result: unknown } | { kind: "not_kept" };

export async function readResult(ctx: GraphJobContext, record: GraphJobRecord): Promise<StoredResult> {
  if (record.state !== "completed" || record.kind !== "json") return { kind: "none" };
  await ctx.storing.get(record.resultKey);
  const body = await outputBucket(ctx.env).get(record.resultKey);
  return body && body.body !== null ? { kind: "kept", result: JSON.parse(await body.text()) } : { kind: "not_kept" };
}

/** A status's fields for `stored`: the rows under `result`, or that they were not kept. Pure. */
export function resultFields(stored: StoredResult): { result?: unknown; resultKept?: false } {
  switch (stored.kind) {
    case "none":
      return {};
    case "kept":
      return { result: stored.result };
    case "not_kept":
      return { resultKept: false };
  }
}

/** Complete a JSON job with `text`, its answer, which `sync`'s request gives its client itself. */
async function finishJson(ctx: GraphJobContext, jobId: string, attempt: number, text: string, sync: boolean): Promise<Committed> {
  // Named by attempt: it is written before the fenced commit, which a newer attempt may win.
  const key = `_jobs/${jobId}/a${attempt}/result.json`;
  const stored = outputBucket(ctx.env).put(key, text);
  // A request that answers the rows itself does not wait for them to be stored.
  if (sync) storeInBackground(ctx, key, stored);
  else await stored;
  const committed = await updateAttempt(ctx, jobId, attempt, (record) => completedJob(record, { kind: "json", resultKey: key }));
  if (!committed) return SUPERSEDED;
  await jobEnded(ctx, jobId, async () => []);
  return { kind: "json", text };
}

/** Publish the files `graph` wrote, as an export or an append: whether the attempt completed the job. */
async function publishObjects(
  ctx: GraphJobContext,
  job: GraphJobRecord,
  prepared: Prepared,
  { outputs, graph }: Extract<GraphRun, { kind: "objects" }>,
  attempt: number,
): Promise<boolean> {
  if (!(await rememberOutputs(ctx, job.jobId, outputs, attempt))) return false;
  // From the descriptor, as recovery publishes it.
  const publication = publicationOf(prepared.descriptor);
  switch (publication.kind) {
    case "model":
      throw new WcolError("bug", "a model job wrote an export's files");
    case "iceberg":
      return publishAppend(ctx, job, publication, outputs, attempt);
    case "parquet": {
      const layout = graph.output?.layout;
      const parts =
        graph.finalizer.kind === "concat_parquet" && layout === "single_file"
          ? [await runQueryConcatFinalizer(ctx, job.jobId, attempt, outputs, publication, graph.finalizer.partitionOrder)]
          : outputs;
      return publishParquet(ctx, job, publication, parts, attempt, layout);
    }
  }
}

export async function finishPrepared(
  ctx: GraphJobContext,
  job: GraphJobRecord,
  prepared: Prepared,
  ran: GraphRun,
  attempt: number,
  sync: boolean,
): Promise<Committed> {
  const latest = requireJobRecord(await ctx.store.get(jobKey(job.jobId)));
  if (latest.executionAttempt !== attempt) return SUPERSEDED;
  switch (ran.kind) {
    case "json":
      return finishJson(ctx, job.jobId, attempt, ran.text, sync);
    case "objects":
      return (await publishObjects(ctx, job, prepared, ran, attempt)) ? { kind: "published" } : SUPERSEDED;
    case "model": {
      const published = await publishModel(ctx, job, attempt, { kind: "model", name: ran.name }, ran.artifact, ran.summary);
      return published ? { kind: "published" } : SUPERSEDED;
    }
  }
}
