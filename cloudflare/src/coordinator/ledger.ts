/**
 * An attempt's writes to its job's record. Each is one transaction, fenced on the attempt still
 * holding the job: once a newer attempt has claimed it, or it has ended, a write changes
 * nothing. Claiming an attempt is the one write fenced otherwise (`claimAttempt`).
 */
import { classOf } from "../../../src/runtime/error-class.ts";
import { jobEnded } from "./sweep.ts";
import type { GraphJobContext, JobStore } from "./context.ts";
import {
  errorMessage,
  failedAttempt,
  type GraphJobRecord,
  jobHasEnded,
  jobKey,
  manifestKey,
  manifestParts,
  type NextStep,
  type OpenJob,
  readJobRecord,
} from "./record.ts";

/**
 * Write `change` of the job's record if `attempt` still holds the job: it is the job's attempt
 * and the job has not ended. The record as written, or `undefined` when the attempt no longer
 * holds the job.
 */
export async function updateAttempt<Next extends GraphJobRecord>(
  ctx: GraphJobContext,
  jobId: string,
  attempt: number,
  change: (record: OpenJob, txn: JobStore) => Next | Promise<Next>,
): Promise<Next | undefined> {
  return ctx.transaction(async (txn) => {
    const record = readJobRecord(await txn.get(jobKey(jobId)));
    if (!record || record.executionAttempt !== attempt || jobHasEnded(record)) return undefined;
    const next = { ...(await change(record, txn)), updatedAt: Date.now() };
    await txn.put(jobKey(jobId), next);
    return next;
  });
}

/** What follows a recorded failure; `superseded` when a newer attempt holds the job, or it completed. */
export type AfterFailure = NextStep | { kind: "superseded" };

/**
 * Record that `attempt` failed with `error`, and what follows (`failedAttempt`): the job fails,
 * or waits for another attempt or for its publication to finish. A job that has already
 * failed stays as it is.
 */
export async function recordFailure(ctx: GraphJobContext, jobId: string, attempt: number, error: unknown): Promise<AfterFailure> {
  const decided: { step?: NextStep; publishing?: number } = {};
  await updateAttempt(ctx, jobId, attempt, (record) => {
    const failed = failedAttempt(record, classOf(error), errorMessage(error));
    decided.step = failed.step;
    decided.publishing = record.publishing;
    return failed.record;
  });
  const { step, publishing } = decided;
  if (!step) {
    const current = readJobRecord(await ctx.store.get(jobKey(jobId)));
    return current?.state === "failed" ? { kind: "fail" } : { kind: "superseded" };
  }
  // Sweep only on the transition: a completed job's outputs are its result. A publication's
  // pointer may have landed, naming what its staged manifest names: those stay.
  if (endsJob(step)) await jobEnded(ctx, jobId, async () => (publishing === undefined ? [] : stagedOutputs(ctx, jobId, publishing)));
  return step;
}

/** The objects `attempt`'s staged Parquet manifest names; none when it staged none. */
async function stagedOutputs(ctx: GraphJobContext, jobId: string, attempt: number): Promise<string[]> {
  const staged = await ctx.env.OUTPUT?.get(manifestKey(jobId, attempt));
  return staged && staged.body != null ? manifestParts(await staged.text()).map((part) => part.objectKey) : [];
}

/** Whether `step` fails the job. */
function endsJob(step: NextStep): boolean {
  return step.kind === "fail" || step.kind === "exhausted";
}
