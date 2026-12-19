/**
 * An attempt's writes to its job's record. Each is one transaction, fenced on the attempt still
 * holding the job: once a newer attempt has claimed it, or it has ended, a write changes
 * nothing. Claiming an attempt is the one write fenced otherwise (`claimAttempt`).
 */
import { classOf } from "../../../src/runtime/error-class.ts";
import { jobEnded } from "./sweep.ts";
import {
  decideRetry,
  errorMessage,
  type GraphJobContext,
  type GraphJobRecord,
  jobHasEnded,
  jobKey,
  type JobStore,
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
  const decided: { step?: NextStep } = {};
  await updateAttempt(ctx, jobId, attempt, (record) => {
    record.failedAttempts += 1;
    const step = decideRetry(record, errorClass);
    // A retryable failure fails the job only once the attempts are used up.
    const exhausted = step.kind === "fail" && errorClass === "retryable";
    // The record stays a small Durable Object value, as `MAX_DO_VALUE_BYTES` asks.
    record.error = (exhausted ? `failed after ${MAX_ATTEMPTS} attempts: ${message}` : message).slice(0, 500);
    record.errorClass = errorClass;
    // The attempt runs nothing more: recovery may take the job at once.
    if (step.kind !== "attempt") record.leaseUntil = 0;
    if (step.kind === "fail") record.state = "failed";
    decided.step = step;
  });
  const { step } = decided;
  if (!step) {
    const current = readJobRecord(await ctx.store.get(jobKey(jobId)));
    return current?.state === "failed" ? { kind: "fail" } : { kind: "superseded" };
  }
  // Sweep only on the transition: a completed job's outputs are its result.
  if (step.kind === "fail") await jobEnded(ctx, jobId, []);
  return step;
}
