/**
 * `GET /jobs/live`: the snapshot the console builds its view from (see `live.ts`). It reads
 * the job record and the coordinator's in-memory attempt; an evicted coordinator answers
 * with the record alone.
 */
import { readResult } from "./finish.ts";
import type { LiveSnapshot } from "./live.ts";
import type { GraphJobContext } from "./context.ts";
import { jobHasEnded, jobKey, requireJobRecord } from "./record.ts";

export async function liveSnapshot(ctx: GraphJobContext, jobId: string, now: number): Promise<LiveSnapshot | null> {
  const stored = await ctx.store.get(jobKey(jobId));
  if (stored == null) return null;
  // As `GET /jobs`: a record that is there and cannot be read is a mistake of ours, not no job.
  const record = requireJobRecord(stored);
  const live = ctx.live.get(jobId);
  const ended = jobHasEnded(record);
  const result = await readResult(ctx, record);
  return {
    jobId,
    state: record.state,
    attempt: live?.attempt ?? record.executionAttempt,
    startedAt: live?.startedAt ?? record.createdAt,
    // A finished job's clock stops at its last update.
    now: ended ? record.updatedAt : now,
    graph: live?.graph ?? { tasks: [], edges: [], rootTaskId: 0 },
    spans: live?.timeline.spans() ?? [],
    open: live?.timeline.open() ?? [],
    facts: live ? [...live.facts] : [],
    reducers: record.reducerRuntime === "container" ? { runtime: "container", instance: record.reducerInstance } : { runtime: "node" },
    reducerReason: record.reducerReason,
    coordinatorColo: live?.coordinatorColo ?? null,
    sourceBytes: live?.sourceBytes ?? 0,
    error: record.state === "completed" ? null : (record.error ?? null),
    result: result.kind === "kept" ? result.result : null,
  };
}
