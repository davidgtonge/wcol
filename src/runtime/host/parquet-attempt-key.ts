/** Where an attempt writes: a retry gets a new `attempt`, so two tries never share an R2 key. */

export function taskIdHex(taskId: number): string {
  const view = new DataView(new ArrayBuffer(8));
  view.setBigUint64(0, BigInt(taskId >>> 0), true);
  return [...new Uint8Array(view.buffer)].map((b) => b.toString(16).padStart(2, "0")).join("");
}

/**
 * Where task `taskId` writes in an attempt; under `s{step}/` for a job's step `step`, whose
 * graph writes a table its later graphs read, as task ids of different graphs may be the same.
 */
export function attemptObjectKeyJobs(jobId: string, taskId: number, attempt: number, step?: number): string {
  const graph = step === undefined ? "" : `s${step}/`;
  return `_jobs/${jobId}/${graph}${taskIdHex(taskId)}/${attempt}/part.parquet`;
}

export function finalizerObjectKeyJobs(jobId: string, attempt: number, fileName = "result.parquet"): string {
  return `_jobs/${jobId}/finalizer/${attempt}/${fileName}`;
}
