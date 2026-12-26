/**
 * An attempt's writes to its job's record. Each is one transaction, fenced on the attempt still
 * holding the job: once a newer attempt has claimed it, or it has ended, a write changes
 * nothing. Claiming an attempt is the one write fenced otherwise (`claimAttempt`).
 */
import { classOf } from "../../../src/runtime/error-class.ts";
import { jobEnded } from "./sweep.ts";
import type { GraphJobContext, JobStore } from "./context.ts";
import {
  decideRetry,
  errorMessage,
  type GraphJobRecord,
  jobHasEnded,
  jobKey,
  manifestKey,
  manifestParts,
  MAX_ATTEMPTS,
  type NextStep,
  readJobRecord,
} from "./record.ts";

/**
 * Apply `change` to the job's record if `attempt` still holds the job: it is the job's attempt
 * and the job has not ended. The record as written, or `undefined` when the attempt no longer
 * holds the job.
 */
export async function updateAttempt(
  ctx: GraphJobContext,
  jobId: string,
  attempt: number,
  change: (record: GraphJobRecord, txn: JobStore) => void | Promise<void>,
): Promise<GraphJobRecord | undefined> {
  return ctx.transaction(async (txn) => {
    const record = readJobRecord(await txn.get(jobKey(jobId)));
    if (!record || record.executionAttempt !== attempt || jobHasEnded(record)) return undefined;
    await change(record, txn);
    record.updatedAt = Date.now();
    await txn.put(jobKey(jobId), record);
    return record;
  });
}

/** What follows a recorded failure; `superseded` when a newer attempt holds the job, or it completed. */
export type AfterFailure = NextStep | { kind: "superseded" };

/**
 * Record that `attempt` failed with `error`, and what follows (`decideRetry`): the job fails,
 * or waits for another attempt or for its publication to finish. A job that has already
 * failed stays as it is.
 */
export async function recordFailure(ctx: GraphJobContext, jobId: string, attempt: number, error: unknown): Promise<AfterFailure> {
  const errorClass = classOf(error);
  const message = errorMessage(error);
  const decided: { step?: NextStep; publishing?: number } = {};
  await updateAttempt(ctx, jobId, attempt, (record) => {
    record.failedAttempts += 1;
    if (record.publishing !== undefined) record.publishFailures = (record.publishFailures ?? 0) + 1;
    const step = decideRetry(record, errorClass);
    // The record stays a small Durable Object value, as `MAX_DO_VALUE_BYTES` asks.
    record.error = failureMessage(step, message).slice(0, 500);
    record.errorClass = errorClass;
    // The attempt runs nothing more: recovery may take the job at once.
    if (step.kind !== "attempt") record.leaseUntil = 0;
    if (endsJob(step)) record.state = "failed";
    decided.step = step;
    decided.publishing = record.publishing;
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

function failureMessage(step: NextStep, message: string): string {
  if (step.kind !== "exhausted") return message;
  switch (step.of) {
    case "attempts":
      return `failed after ${MAX_ATTEMPTS} attempts: ${message}`;
    case "publication":
      return `publishing failed ${MAX_ATTEMPTS} times: ${message}`;
  }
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
