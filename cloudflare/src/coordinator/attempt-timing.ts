/** The attempt report and its `timing.json`: stage spans, reducer records and usage. */
import type { GraphPlan } from "../../../src/runtime/coordinator/job-replay.ts";
import { type GraphTiming } from "../../../src/runtime/coordinator/run-graph.ts";
import {
  summarizeStages,
  type StageSpan,
  type StageSummary,
  type StageTimeline,
} from "../../../src/runtime/coordinator/stage-timeline.ts";
import { slotsObjectKey } from "../node/records.ts";
import type { TaskTimingRecord } from "../node/types.ts";
import { createLimiter } from "../../../src/runtime/concurrency.ts";
import { summarizeUsage, type AttemptUsage } from "../../../src/runtime/coordinator/attempt-usage.ts";
import type { GraphJobContext } from "./context.ts";
import type { GraphJobRecord } from "./record.ts";
import type { TaskFacts } from "./live.ts";
import { messageOf } from "../../../src/runtime/error-class.ts";

/** What one attempt reports besides its outputs; persisted even when the attempt fails. */
export type AttemptReport = {
  readonly timeline: StageTimeline;
  schedule?: GraphTiming;
  /**
   * What tasks reported: each scan's reads, location and partition bytes from its receipt
   * (scans write no timing record), each reducer's placement. The live view reads it too.
   */
  readonly facts: Map<number, TaskFacts>;
};

/** A reducer's timing record. Reducers split ingest from finish work; only the node can see that boundary. */
type TaskRecordEntry = { taskId: number; record: Partial<TaskTimingRecord> };

/**
 * How long to wait before each look for a reducer's record: the reducer writes it once its
 * output has ended (`node/program.ts`), so the attempt may end before the record lands.
 */
const RECORD_WAITS_MS = [250, 750, 2_000];

/**
 * The attempt's timing record from each reducer that ran on a node: a container leaves none.
 * A failed attempt's are looked for once: a reducer it never started leaves none either, and
 * its report must not wait on into the next attempt's.
 */
async function taskRecords(ctx: GraphJobContext, job: GraphJobRecord, attempt: number, graph: GraphPlan, failed: boolean): Promise<TaskRecordEntry[]> {
  const reducerIds = new Set(graph.edges.filter((edge) => edge.partition !== undefined).map((edge) => edge.to));
  const waits = failed ? RECORD_WAITS_MS.slice(0, 1) : RECORD_WAITS_MS;
  const limit = createLimiter(16);
  const read = async (taskId: number): Promise<TaskRecordEntry | null> => {
    const object = await ctx.env.OUTPUT.get(slotsObjectKey(job.jobId, attempt, taskId));
    if (!object || object.body === null) return null;
    return { taskId, record: JSON.parse(await object.text()) as Partial<TaskTimingRecord> };
  };
  const records = await Promise.all(
    graph.tasks
      .filter((task) => reducerIds.has(task.id) && !(job.reducerRuntime === "container" && task.kind === "reducer"))
      .map(async (task) => {
        for (const wait of waits) {
          await new Promise((resolve) => setTimeout(resolve, wait));
          const entry = await limit(() => read(task.id));
          if (entry) return entry;
        }
        return null;
      }),
  );
  return records.filter((entry): entry is TaskRecordEntry => entry !== null);
}

/** Reducers from their timing records; scans from the coordinator's scan spans and receipts. */
function attemptUsage(entries: readonly TaskRecordEntry[], report: AttemptReport): AttemptUsage {
  const scans = report.timeline
    .spans()
    .flatMap((span) => (span.stage === "scan" && span.taskId !== undefined ? [{ ...span, taskId: span.taskId }] : []))
    .map((span) => {
      const facts = report.facts.get(span.taskId);
      const reads = facts?.kind === "scan" ? facts : undefined;
      return {
        role: "scan" as const,
        startedAt: span.startMs,
        endedAt: span.endMs,
        sourceReads: reads?.sourceReads,
        sourceReadBytes: reads?.sourceReadBytes,
      };
    });
  return summarizeUsage([
    ...scans,
    ...entries.flatMap(({ record }) =>
      record.startedAt == null || record.endedAt == null
        ? []
        : [
            {
              role: "reducer" as const,
              startedAt: record.startedAt,
              endedAt: record.endedAt,
              sourceReads: record.sourceReads,
              sourceReadBytes: record.sourceReadBytes,
              spillIo: record.spillIo,
            },
          ],
    ),
  ]);
}

function reducerSpans(entries: readonly TaskRecordEntry[]): StageSpan[] {
  const spans: StageSpan[] = [];
  for (const { taskId, record } of entries) {
    if (record.startedAt == null || record.endedAt == null) continue;
    const outcome = record.outcome === "ok" ? "ok" : "failed";
    if (record.inputsEndedAt == null) {
      spans.push({ stage: "reducerIngest", taskId, startMs: record.startedAt, endMs: record.endedAt, outcome });
      continue;
    }
    spans.push({ stage: "reducerIngest", taskId, startMs: record.startedAt, endMs: record.inputsEndedAt, outcome: "ok" });
    spans.push({ stage: "reducerFinish", taskId, startMs: record.inputsEndedAt, endMs: record.endedAt, outcome });
  }
  return spans;
}

/** The job's one timing file, whichever attempt wrote it. */
const timingKey = (jobId: string) => `_jobs/${jobId}/timing.json`;

/**
 * What a job's status reports of `timing.json`: schedule counters and a per-stage summary, of
 * the attempt that wrote the file last. Each attempt writes it after it ends, so `timingAttempt`
 * is an earlier attempt than the job's until that one's lands: a failed one's, after a retry.
 */
export type AttemptTiming = {
  timingAttempt: number;
  schedule?: { openedEdges?: number };
  stages?: StageSummary[];
  usage?: AttemptUsage;
};

export async function readAttemptTiming(ctx: GraphJobContext, jobId: string): Promise<AttemptTiming | undefined> {
  const object = await ctx.env.OUTPUT.get(timingKey(jobId));
  if (!object || object.body === null) return undefined;
  try {
    const { attempt, schedule, stages, usage } = JSON.parse(await object.text()) as Omit<AttemptTiming, "timingAttempt"> & { attempt?: unknown };
    if (typeof attempt !== "number") return undefined;
    return {
      timingAttempt: attempt,
      ...(schedule ? { schedule: { openedEdges: schedule.openedEdges } } : {}),
      ...(stages ? { stages } : {}),
      ...(usage ? { usage } : {}),
    };
  } catch {
    return undefined;
  }
}

/** Write `attempt`'s timing, unless a later attempt's is there: one that lost the job may be the last to end. */
export async function writeAttemptTiming(
  ctx: GraphJobContext,
  job: GraphJobRecord,
  attempt: number,
  graph: GraphPlan | null,
  report: AttemptReport,
  failure: unknown,
): Promise<void> {
  const records = graph ? await taskRecords(ctx, job, attempt, graph, failure !== undefined).catch(() => []) : [];
  const spans = [...report.timeline.spans(), ...reducerSpans(records)];
  const written = await readAttemptTiming(ctx, job.jobId);
  if (written && written.timingAttempt > attempt) return;
  await ctx.env.OUTPUT.put(
    timingKey(job.jobId),
    JSON.stringify({
      attempt,
      outcome: failure === undefined ? "ok" : "failed",
      ...(failure === undefined ? {} : { error: messageOf(failure) }),
      ...(report.schedule ? { schedule: report.schedule } : {}),
      stages: summarizeStages(spans),
      ...(graph ? { usage: attemptUsage(records, report) } : {}),
      spans,
      tasks: graph?.tasks.map((task) => ({ taskId: task.id, slot: task.slot, requests: task.requestCount })) ?? [],
    }),
  );
}
