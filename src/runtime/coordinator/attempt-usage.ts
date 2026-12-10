/**
 * What one attempt used, summed from its tasks' timing records.
 * Pure: the coordinator reads the records, this only adds them up.
 */

export type TaskRole = "scan" | "reducer";

/** One task's timing record, as a node writes it (`TaskTimingRecord`), with its role. */
export type TaskUsageInput = {
  readonly role: TaskRole;
  readonly startedAt: number;
  readonly endedAt: number;
  readonly sourceReads?: number;
  readonly sourceReadBytes?: number;
  readonly spillIo?: {
    readonly puts: number;
    readonly putBytes: number;
    readonly reads: number;
    readonly readBytes: number;
  };
};

export type RoleUsage = {
  readonly tasks: number;
  /** Sum of each task's wall time from start to end. */
  readonly busyMs: number;
  readonly maxMs: number;
};

export type AttemptUsage = {
  readonly scan: RoleUsage;
  readonly reducer: RoleUsage;
  /** Source range reads (R2 GETs of the input). */
  readonly sourceReads: number;
  readonly sourceReadBytes: number;
  /** Spill run uploads (R2 PUTs) and reads (R2 GETs). */
  readonly spillPuts: number;
  readonly spillPutBytes: number;
  readonly spillReads: number;
  readonly spillReadBytes: number;
};

export function summarizeUsage(records: readonly TaskUsageInput[]): AttemptUsage {
  const role = (wanted: TaskRole): RoleUsage => {
    const spans = records.filter((r) => r.role === wanted).map((r) => Math.max(0, r.endedAt - r.startedAt));
    return {
      tasks: spans.length,
      busyMs: spans.reduce((sum, ms) => sum + ms, 0),
      maxMs: spans.reduce((max, ms) => Math.max(max, ms), 0),
    };
  };
  const sum = (pick: (r: TaskUsageInput) => number | undefined) =>
    records.reduce((total, r) => total + (pick(r) ?? 0), 0);
  return {
    scan: role("scan"),
    reducer: role("reducer"),
    sourceReads: sum((r) => r.sourceReads),
    sourceReadBytes: sum((r) => r.sourceReadBytes),
    spillPuts: sum((r) => r.spillIo?.puts),
    spillPutBytes: sum((r) => r.spillIo?.putBytes),
    spillReads: sum((r) => r.spillIo?.reads),
    spillReadBytes: sum((r) => r.spillIo?.readBytes),
  };
}
