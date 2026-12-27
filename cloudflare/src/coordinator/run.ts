import type { GraphPlan } from "../../../src/runtime/coordinator/job-replay.ts";
import { runJob } from "../../../src/runtime/coordinator/job-flow.ts";
import { encodeFooters } from "../../../src/runtime/coordinator/plan-dispatch.ts";
import { createLimiter } from "../../../src/runtime/concurrency.ts";
import {
  bySlot,
  runGraph,
  type GraphRemote,
  type GraphResult,
  type ObjectPart,
  type RunnableTask,
  sinkObjects,
} from "../../../src/runtime/coordinator/run-graph.ts";
import { createStageTimeline, type StageSpan } from "../../../src/runtime/coordinator/stage-timeline.ts";
import { r2Bucket } from "../node/node.ts";
import { attemptKey, forgetWork, nextUnit, registerWork } from "../../../src/runtime/coordinator/unit-claims.ts";
import { coloOnce } from "../colo.ts";
import { FOOTER_READS, planNext, type Prepared, readSources, writtenFooter } from "./plan.ts";
import { exportSink } from "../../../src/runtime/host/hive-upload-sink.ts";
import { createInProcessRemote, type TaskSink } from "../../../src/runtime/coordinator/in-process.ts";
import type { WcolStreamWasm } from "../../../src/runtime/host/wasm-stream.ts";
import { sinkTarget } from "./iceberg-append.ts";
import { r2BindingSession } from "../r2.ts";
import type { GraphJobContext, LiveAttempt } from "./context.ts";
import { type GraphJobRecord } from "./record.ts";
import { liveGraph } from "./live.ts";
import { takesEdges } from "../../../src/runtime/execution-graph.ts";
import { type AttemptReport, writeAttemptTiming } from "./attempt-timing.ts";
import { residentTasks, runKMeansModel } from "./kmeans.ts";
import { abortAttempt, createNodeRemote } from "./node-remote.ts";
import { recordFailure } from "./ledger.ts";
import { beatingYield, watchStall } from "./renewal.ts";
import { rememberSlots } from "./slots.ts";
import { WcolError } from "../../../src/runtime/error-class.ts";

/** What one execution of a prepared graph produced, for `finishPrepared` to commit. */
export type GraphRun = {
  jsonText?: string;
  outputs: ObjectPart[];
  /** The graph that wrote `outputs`: the job's last. */
  graph?: GraphPlan;
  model?: {
    artifact: { centroids: number[]; features: string[]; means: number[]; scales: number[]; options: Record<string, number> };
    summary: { iterations: number; converged: boolean; inertia: number };
  };
};

/** Show this attempt in the console, replacing the job's previous one. */
function registerLive(ctx: GraphJobContext, jobId: string, attempt: number, prepared: Prepared, report: AttemptReport): void {
  const graph = prepared.graph?.kind === "graph" ? liveGraph(prepared.graph, takesEdges) : { tasks: [], edges: [], rootTaskId: 0 };
  const entry: LiveAttempt = {
    attempt,
    startedAt: Date.now(),
    graph,
    timeline: report.timeline,
    facts: report.facts,
    coordinatorColo: null,
    sourceBytes: prepared.descriptor.sources.reduce((sum, source) => sum + source.size, 0),
  };
  // One coordinator per job, so this holds that job's latest attempt only.
  ctx.live.set(jobId, entry);
  void coloOnce().then((colo) => {
    entry.coordinatorColo = colo;
  });
}

/**
 * Run one attempt and always persist its stage timeline (`_jobs/{job}/timing.json`).
 * The timeline is written in the background: timing is diagnostics, never on the
 * query's critical path, so `timing.json` may land shortly after the job completes.
 */
export async function runPrepared(
  ctx: GraphJobContext,
  job: GraphJobRecord,
  prepared: Prepared,
  attempt: number,
  failTaskId: number | undefined,
  planSpan?: StageSpan,
): Promise<GraphRun> {
  // Retry and recovery both arrive here: stop the attempt this one supersedes first.
  if (attempt > 1 && prepared.graph) await abortAttempt(ctx.env, job, prepared.graph, attempt - 1, `superseded by attempt ${attempt}`);
  const timeline = createStageTimeline();
  if (planSpan) timeline.record(planSpan);
  // Queue each balancing scan's planned units for this attempt before any scan asks.
  const work = attemptKey(job.jobId, attempt);
  registerWork(ctx.work, work, prepared.graph?.tasks ?? []);
  const report: AttemptReport = { timeline, facts: new Map() };
  registerLive(ctx, job.jobId, attempt, prepared, report);
  let failure: unknown;
  try {
    return await runAttempt(ctx, job, prepared, attempt, failTaskId, report);
  } catch (error) {
    failure = error;
    throw error;
  } finally {
    forgetWork(ctx.work, work);
    // PROFILE: the coordinator's spans with absolute times, to line up with node profiles.
    const fields = {
      event: "attempt_spans",
      jobId: job.jobId,
      attempt,
      spans: report.timeline.spans(),
    };
    // Off the critical path: the colo lookup is one fetch per isolate.
    void coloOnce().then((colo) => console.log(JSON.stringify({ ...fields, colo })));
    ctx.waitUntil(writeAttemptTiming(ctx, job, attempt, prepared.graph, report, failure).catch(() => undefined));
  }
}

/**
 * The tasks a graph puts on the coordinator's own slot, run here on this object's Wasm: a
 * colocated scan and its root, a finalizer, a late read's lone root. They read the job's
 * sources, spill as a node's tasks do (`node/program.ts`), write a Parquet graph's output to
 * R2, and beat for the attempt at each yield, as a node's tasks beat on this coordinator.
 */
function coordinatorRemote(
  ctx: GraphJobContext,
  job: GraphJobRecord,
  prepared: Prepared,
  graph: GraphPlan,
  attempt: number,
  step: number | undefined,
  wasm: WcolStreamWasm,
): GraphRemote {
  const target = sinkTarget(ctx.env, prepared.descriptor, job.jobId, attempt, step);
  const layout = graph.output?.layout ?? "single_file";
  const work = attemptKey(job.jobId, attempt);
  const spillBucket = ctx.env.OUTPUT;
  const parquetSink = (task: RunnableTask): TaskSink => {
    const sink = exportSink(layout, (key) => r2BindingSession(target.store, key), target.key(task.taskId));
    return {
      writePort: sink.writePort,
      finish: async () => ({ kind: "objects", objects: await sink.finish() }),
      abort: (error) => sink.abort(error),
    };
  };
  return createInProcessRemote({
    instance: async () => wasm,
    readAt: readSources(ctx.env, prepared.descriptor.sources),
    nextUnit: (taskId) => nextUnit(ctx.work, work, taskId),
    openSink: graph.rootOutput === "parquet" ? parquetSink : undefined,
    spill: spillBucket ? (task) => ({ bucket: spillBucket, keyPrefix: `_jobs/${job.jobId}/a${attempt}/t${task.taskId}/` }) : undefined,
    yieldToEventLoop: beatingYield(ctx.liveness, job.jobId, attempt),
  });
}

/**
 * The table a step's sinks wrote to R2, under the attempt's keys: `prepared` with its objects
 * as sources after the job's, pinned to their etags, for the job's later graphs; and their
 * footers, the step's result. The objects expire with the job's other `_jobs/` keys.
 */
async function keptTable(
  ctx: GraphJobContext,
  prepared: Prepared,
  table: GraphResult,
): Promise<{ prepared: Prepared; footers: Uint8Array }> {
  const bucketName = prepared.descriptor.bucket || "output";
  const bucket = r2Bucket(ctx.env, bucketName);
  const limit = createLimiter(FOOTER_READS);
  const objects = await Promise.all(
    sinkObjects(table).map(({ objectKey }) =>
      limit(async () => {
        const { size, etag, footer } = await writtenFooter(bucket, objectKey);
        return { source: { location: { bucket: bucketName, key: objectKey }, etag, size }, footer: { fileSize: size, footer } };
      }),
    ),
  );
  const sources = objects.map((object) => object.source);
  return {
    prepared: {
      ...prepared,
      descriptor: { ...prepared.descriptor, sources: [...prepared.descriptor.sources, ...sources] },
    },
    footers: encodeFooters(objects.map((object) => object.footer)),
  };
}

/**
 * Train a job's model under a stall watch, as each graph run has: a model whose nodes go quiet is
 * failed at once, and only then are its nodes told to stop, which ends the calls it waits on.
 */
async function runModel(
  ctx: GraphJobContext,
  job: GraphJobRecord,
  prepared: Prepared,
  graph: GraphPlan,
  attempt: number,
  report: AttemptReport,
  wasm: WcolStreamWasm,
): Promise<GraphRun> {
  const watch = watchStall(ctx, job.jobId, attempt);
  try {
    const training = report.timeline.span("iterativeModel", {}, () => runKMeansModel(ctx, job, prepared, attempt, report, wasm));
    const ended = await Promise.race([training, watch.stalled]);
    if (!(ended instanceof WcolError)) return ended;
    await recordFailure(ctx, job.jobId, attempt, ended).catch(() => undefined);
    await abortAttempt(ctx.env, job, { tasks: residentTasks(graph) }, attempt, ended.message);
    throw ended;
  } finally {
    watch.stop();
  }
}

async function runAttempt(
  ctx: GraphJobContext,
  job: GraphJobRecord,
  prepared: Prepared,
  attempt: number,
  failTaskId: number | undefined,
  report: AttemptReport,
): Promise<GraphRun> {
  const wasm = await ctx.wasm.load();
  const plan = prepared.plan;
  if (plan.kind === "model") {
    if (!prepared.graph || plan.graph.kind !== "graph") throw new WcolError("bug", "CREATE MODEL requires a row execution graph");
    return await runModel(ctx, job, prepared, plan.graph, attempt, report, wasm);
  }
  const limits = {
    openingConcurrency: ctx.settings.dispatchConcurrency,
    maxActiveIngress:
      job.maxActiveIngress != null && job.maxActiveIngress >= 1 ? Math.floor(job.maxActiveIngress) : ctx.settings.maxActiveIngress,
    maxActiveScans: ctx.settings.maxActiveScans,
  };
  const invoked: number[] = [];
  let graphsRun = 0;
  /** The job with the tables its steps wrote so far as sources after its own. */
  let current = prepared;
  const run = async (graph: GraphPlan, step?: number): Promise<GraphResult> => {
    // A job's later graphs run under the same attempt once its steps have finished: their
    // scans' units take over the attempt's queues, and a test failure is the first graph's.
    if (graphsRun > 0) registerWork(ctx.work, attemptKey(job.jobId, attempt), graph.tasks);
    const failing = graphsRun === 0 ? failTaskId : undefined;
    graphsRun += 1;
    const watch = watchStall(ctx, job.jobId, attempt);
    let result: GraphResult;
    try {
      const context = { ctx, job, prepared: current, graph, attempt, step };
      const nodes = createNodeRemote({ ...context, failTaskId: failing, stalled: watch.stalled, report });
      result = await runGraph({
        plan: graph,
        remote: bySlot(coordinatorRemote(ctx, job, current, graph, attempt, step, wasm), nodes),
        ...limits,
        stalled: watch.stalled,
        // Recorded as the attempt's failure at once: it fails the job before the abort ends.
        onStall: async (stall) => {
          await recordFailure(ctx, job.jobId, attempt, stall);
        },
        timeline: report.timeline,
      });
    } finally {
      watch.stop();
    }
    invoked.push(...result.invokedSlots);
    report.schedule = result.timing;
    // Logs only: how close each job comes to the finalizer's input budget.
    console.log(JSON.stringify({ event: "finalizer_input", jobId: job.jobId, bytes: result.timing.finalizerInputBytes }));
    return result;
  };
  const keep = async (table: GraphResult) => {
    const kept = await keptTable(ctx, current, table);
    current = kept.prepared;
    return kept.footers;
  };
  const answer = await runJob(
    wasm,
    plan,
    { run, keep, planNext: (steps) => planNext(ctx, prepared, steps) },
    prepared.descriptor.byteCap,
  );
  await rememberSlots(ctx, job.jobId, attempt, invoked);
  return answer.kind === "json" ? { jsonText: answer.text, outputs: [] } : { outputs: answer.outputs, graph: answer.graph };
}
