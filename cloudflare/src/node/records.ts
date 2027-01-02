/** The R2 records a node task leaves for the coordinator: errors, progress, timing, traces. */
import { isolateId } from "../colo.ts";
import { isolateWasm } from "../wasm.ts";
import { type R2Env } from "../r2.ts";
import { type IsolateProgress, type TaskParams, type TaskTimingRecord } from "./types.ts";
import { messageOf } from "../../../src/runtime/error-class.ts";

export function traceObjectKey(jobId: string, taskId: number): string {
  return `_jobs/${jobId}/trace/${taskId}`;
}

export function slotsObjectKey(jobId: string, attempt: number, taskId: number): string {
  return `_jobs/${jobId}/a${attempt}/t${taskId}-slots.json`;
}

export function taskErrorObjectKey(jobId: string, attempt: number, taskId: number): string {
  return `_jobs/${jobId}/a${attempt}/t${taskId}-error.json`;
}

export function progressObjectKey(jobId: string, attempt: number, taskId: number): string {
  return `_jobs/${jobId}/a${attempt}/t${taskId}-progress.json`;
}

export async function recordTaskError(
  env: R2Env,
  jobId: string,
  attempt: number,
  taskId: number,
  slot: number,
  phase: string,
  error: unknown,
): Promise<void> {
  const message = messageOf(error);
  const stack = error instanceof Error ? error.stack : undefined;
  console.error(JSON.stringify({ event: "runTask_failed", jobId, attempt, taskId, slot, phase, message, isolate: isolateId(), isolateWasm: isolateWasm() }));
  await env.OUTPUT.put(
    taskErrorObjectKey(jobId, attempt, taskId),
    JSON.stringify({ taskId, slot, phase, message, stack, at: Date.now() }),
  );
}

export async function writeIsolateProgress(
  env: R2Env,
  jobId: string,
  attempt: number,
  taskId: number,
  snapshot: IsolateProgress,
): Promise<void> {
  await env.OUTPUT.put(progressObjectKey(jobId, attempt, taskId), JSON.stringify(snapshot));
}

export async function writeTaskTiming(env: R2Env, params: TaskParams, record: TaskTimingRecord): Promise<void> {
  await env.OUTPUT.put(slotsObjectKey(params.jobId, params.executionAttempt, params.taskId), JSON.stringify(record));
}
