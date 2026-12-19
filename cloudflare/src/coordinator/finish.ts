/** Commit one attempt: record outputs, then publish JSON, Parquet or a model. */
import type { GraphPlan } from "../../../src/runtime/coordinator/job-replay.ts";
import { type ObjectPart } from "../../../src/runtime/coordinator/run-graph.ts";
import { outputBucket, type Prepared } from "./plan.ts";
import { publishModel, publishParquet } from "./publish.ts";
import { runQueryConcatFinalizer } from "./finalizer-concat.ts";
import { updateAttempt } from "./ledger.ts";
import { jobEnded } from "./sweep.ts";
import {
  type CommittedObject,
  type DurableTaskRow,
  type GraphJobContext,
  type GraphJobRecord,
  jobKey,
  outputsKey,
  requireJobRecord,
  taskKey,
} from "./record.ts";
import type { GraphRun } from "./run.ts";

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
  if (prepared.graph && !(await rememberOutputs(ctx, job, prepared.graph, ran.outputs, attempt))) return SUPERSEDED;
  if (prepared.plan.kind === "model") {
    if (!ran.model) throw new Error("iterative model execution returned no model artifact");
    const published = await publishModel(ctx, job, attempt, { kind: "model", name: prepared.plan.name }, ran.model.artifact, ran.model.summary);
    return published ? { kind: "published" } : SUPERSEDED;
  }
  if (prepared.plan.kind === "json") {
    const text = ran.jsonText;
    if (text === undefined) throw new Error("json job execution returned no result");
    // Named by attempt: it is written before the fenced commit, which a newer attempt may win.
    const key = `_jobs/${job.jobId}/a${attempt}/result.json`;
    if (!sync) await outputBucket(ctx.env).put(key, text);
    const committed = await updateAttempt(ctx, job.jobId, attempt, (record) => {
      record.state = "completed";
      delete record.error;
      delete record.errorClass;
      if (!sync) record.resultKey = key;
      record.leaseUntil = 0;
    });
    if (!committed) return SUPERSEDED;
    await jobEnded(ctx, job.jobId, async () => []);
    return { kind: "json", text };
  }
  if (prepared.plan.kind === "parquet") {
    let outputs = ran.outputs;
    const graph = prepared.graph;
    if (
      graph &&
      graph.finalizer?.kind === "concat_parquet" &&
      graph.output?.layout === "single_file"
    ) {
      const finalPart = await runQueryConcatFinalizer(
        ctx,
        job.jobId,
        attempt,
        outputs,
        { bucket: prepared.plan.bucket, prefix: prepared.plan.prefix },
        graph.finalizer.partitionOrder,
      );
      outputs = [finalPart];
    }
    const publication = { kind: "parquet", bucket: prepared.plan.bucket, prefix: prepared.plan.prefix } as const;
    const published = await publishParquet(ctx, job, publication, outputs, attempt, graph?.output?.layout);
    return published ? { kind: "published" } : SUPERSEDED;
  }
  throw new Error("unsupported job kind at finish");
}
