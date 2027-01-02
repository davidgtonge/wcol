/**
 * Job ids name R2 prefixes (`_jobs/<id>/`) and Durable Objects, so they stay plain. The
 * Worker issues three shapes: the client's own id, a random UUID, and `k-<hex>` from an
 * idempotency key. A job that runs on the shared objects has `shared_` before it, so that the id
 * alone names the objects of a job.
 */
import { hex, sha256 } from "./digest.ts";

const SHARED = "shared_";

export const JOB_ID = /^(?:shared_)?[A-Za-z0-9_-]{1,64}$/;
/** An id a client may give its job. */
export const CLIENT_JOB_ID = /^(?!shared_)[A-Za-z0-9_-]{1,64}$/;

/** The id that job `id` of a client has on the shared objects. */
export const sharedJobId = (id: string): string => `${SHARED}${id}`;

export const isSharedJob = (jobId: string): boolean => jobId.startsWith(SHARED);

/** The coordinator object that runs and records `jobId`. No job id has a `:`. */
export const coordinatorName = (jobId: string): string => (isSharedJob(jobId) ? "shared:coordinator" : jobId);

/** A client `idempotencyKey` names the job, so a repeat finds the same job. */
export async function jobIdFor(idempotencyKey: string | undefined): Promise<string> {
  if (!idempotencyKey) return crypto.randomUUID();
  const digest = await sha256(new TextEncoder().encode(idempotencyKey));
  return `k-${hex(digest.subarray(0, 16))}`;
}

/** The job ids that own objects among `keys` (any listing under `_jobs/`). Pure. */
export function jobIdsUnder(keys: Iterable<string>): string[] {
  const ids = new Set<string>();
  for (const key of keys) {
    const id = /^_jobs\/([^/]+)\//.exec(key)?.[1];
    if (id !== undefined && JOB_ID.test(id)) ids.add(id);
  }
  return [...ids].sort();
}
