import type { GraphJobRecord, OpenJob } from "../../cloudflare/src/coordinator/record.ts";

/** Every field that some variant of `T` holds, each optional. */
type AnyField<T> = { [K in T extends unknown ? keyof T : never]?: T extends unknown ? (K extends keyof T ? T[K] : never) : never };

/** A stored record as a test reads it: whatever its state, any field may be asked for. */
export type StoredJob = GraphJobRecord & AnyField<GraphJobRecord>;

/** A running Parquet job's record on its first attempt, with `change`. */
export function openJob(change: AnyField<OpenJob> = {}): OpenJob {
  return {
    jobId: "job",
    kind: "parquet",
    state: "running",
    executionAttempt: 1,
    failedAttempts: 0,
    nodeCount: 1,
    createdAt: 1,
    updatedAt: 1,
    leaseUntil: 0,
    syncOnly: false,
    reducerReason: "",
    requestFingerprint: "fingerprint",
    graphDigest: "digest",
    ...change,
  } as OpenJob;
}
