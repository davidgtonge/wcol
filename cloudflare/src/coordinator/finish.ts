/** Commit one attempt: record outputs, then publish JSON, Parquet, an append or a model. */
import type { GraphPlan } from "../../../src/runtime/coordinator/job-replay.ts";
import { type ObjectPart } from "../../../src/runtime/coordinator/run-graph.ts";
import { outputBucket, type Prepared } from "./plan.ts";
import { publicationOf, publishAppend, publishModel, publishParquet } from "./publish.ts";
import { runQueryConcatFinalizer } from "./finalizer-concat.ts";
import { updateAttempt } from "./ledger.ts";
import { jobEnded } from "./sweep.ts";
import type { GraphJobContext } from "./context.ts";
import {
  type CommittedObject,
  type DurableTaskRow,
  type GraphJobRecord,
  jobKey,
  outputsKey,
  requireJobRecord,
  taskKey,
} from "./record.ts";
import type { GraphRun } from "./run.ts";
import { WcolError } from "../../../src/runtime/error-class.ts";

/**
 * Record the attempt's outputs: their list in R2, then each writing task as durable, while the
 * attempt holds the job. Whether it still did.
 */
async function rememberOutputs(ctx: GraphJobContext, job: GraphJobRecord, graph: GraphPlan, outputs: ObjectPart[], attempt: number): Promise<boolean> {
  if (outputs.length === 0) return true;
  const key = outputsKey(job.jobId, attempt);
  const committed: CommittedObject[] = outputs.map(({ taskId, objectKey, bytes, rows, partitionValues }) => ({
    taskId: taskId ?? -1,
    objectKey,
    bytes,
    rows,
    partitionValues,
  }));
  await outputBucket(ctx.env).put(key, JSON.stringify(committed));
  const held = await updateAttempt(ctx, job.jobId, attempt, async (_record, txn) => {
    for (const taskId of new Set(committed.map((object) => object.taskId))) {
      const task = graph.tasks.find((item) => item.id === taskId);
      const row: DurableTaskRow = {
        taskId,
        slot: task?.slot,
        state: "durable",
        executionAttempt: attempt,
        requestCount: task?.requestCount ?? 0,
        fetchedBytes: task?.fetchedBytes ?? 0,
        outputsKey: key,
      };
      await txn.put(taskKey(job.jobId, taskId), row);
    }
  });
  return held !== undefined;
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

/** A completed job's JSON answer from R2; `undefined` when it has none there, or no longer. */
export async function readResult(ctx: GraphJobContext, { state, resultKey }: GraphJobRecord): Promise<unknown> {
  if (state !== "completed" || !resultKey || !ctx.env.OUTPUT) return undefined;
  await ctx.storing.get(resultKey);
  const body = await ctx.env.OUTPUT.get(resultKey);
  return body && body.body !== null ? JSON.parse(await body.text()) : undefined;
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
  // The graph that wrote the outputs: a job of steps writes them from its last.
  const graph = ran.graph ?? prepared.graph;
  if (graph && !(await rememberOutputs(ctx, job, graph, ran.outputs, attempt))) return SUPERSEDED;
  if (prepared.plan.kind === "json") {
    const text = ran.jsonText;
    if (text === undefined) throw new WcolError("bug", "json job execution returned no result");
    // Named by attempt: it is written before the fenced commit, which a newer attempt may win.
    const key = `_jobs/${job.jobId}/a${attempt}/result.json`;
    const stored = outputBucket(ctx.env).put(key, text);
    // A request that answers the rows itself does not wait for them to be stored.
    if (sync) storeInBackground(ctx, key, stored);
    else await stored;
    const committed = await updateAttempt(ctx, job.jobId, attempt, (record) => {
      record.state = "completed";
      delete record.error;
      delete record.errorClass;
      record.resultKey = key;
      record.leaseUntil = 0;
    });
    if (!committed) return SUPERSEDED;
    await jobEnded(ctx, job.jobId, async () => []);
    return { kind: "json", text };
  }
  // From the descriptor, as recovery publishes it.
  const publication = publicationOf(prepared.descriptor);
  switch (publication.kind) {
    case "model": {
      if (!ran.model) throw new WcolError("bug", "iterative model execution returned no model artifact");
      const published = await publishModel(ctx, job, attempt, publication, ran.model.artifact, ran.model.summary);
      return published ? { kind: "published" } : SUPERSEDED;
    }
    case "iceberg": {
      const published = await publishAppend(ctx, job, publication, ran.outputs, attempt);
      return published ? { kind: "published" } : SUPERSEDED;
    }
    case "parquet": {
      let outputs = ran.outputs;
      if (graph && graph.finalizer?.kind === "concat_parquet" && graph.output?.layout === "single_file") {
        const finalPart = await runQueryConcatFinalizer(ctx, job.jobId, attempt, outputs, publication, graph.finalizer.partitionOrder);
        outputs = [finalPart];
      }
      const published = await publishParquet(ctx, job, publication, outputs, attempt, graph?.output?.layout);
      return published ? { kind: "published" } : SUPERSEDED;
    }
  }
}
