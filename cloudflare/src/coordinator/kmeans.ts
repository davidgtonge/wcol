/** CREATE MODEL: K-means over resident scan partitions, checkpointed per round. */
import type { WcolStreamWasm } from "../../../src/runtime/host/wasm-stream.ts";
import { COORDINATOR_SLOT, resultColumnNames, type ExecutionTask } from "../../../src/runtime/execution-graph.ts";
import type { GraphPlan } from "../../../src/runtime/coordinator/job-replay.ts";
import { attemptKey } from "../../../src/runtime/coordinator/unit-claims.ts";
import { createLimiter } from "../../../src/runtime/concurrency.ts";
import { graphNodeStub } from "../node/node.ts";
import type { Prepared } from "./plan.ts";
import {
  decodeResidentKMeansNormalization,
  residentKMeansCentroids,
  mergeResidentKMeansMoments,
  mergeResidentKMeansPartials,
  prepareResidentKMeans,
  updateResidentKMeans,
} from "../../../src/runtime/host/iterative-wasm.ts";
import { updateAttempt } from "./ledger.ts";
import type { GraphJobContext } from "./context.ts";
import { isCount, isObject, taskSources, type GraphJobRecord } from "./record.ts";
import type { GraphRun } from "./run.ts";
import type { AttemptReport } from "./attempt-timing.ts";
import { rememberSlots } from "./slots.ts";
import { heartbeatMs, noteBeat } from "./renewal.ts";
import { WcolError } from "../../../src/runtime/error-class.ts";

/** The last committed round. `state` is stored as bytes: a JSON number array is 4x larger. */
type KMeansCheckpoint = {
  version: 3;
  iteration: number;
  state: Uint8Array;
  inertia: number;
  converged: boolean;
};

const checkpointKey = (jobId: string) => `graph-job-iterative:${jobId}`;

const isCheckpoint = (value: unknown, maxIterations: number): value is KMeansCheckpoint =>
  isObject(value) &&
  value.version === 3 &&
  isCount(value.iteration) && value.iteration <= maxIterations &&
  value.state instanceof Uint8Array && value.state.byteLength > 0 &&
  typeof value.inertia === "number" && Number.isFinite(value.inertia) && value.inertia >= 0 &&
  typeof value.converged === "boolean";

/** The job's last committed round, by any of its attempts; none before the first. */
async function storedCheckpoint(ctx: GraphJobContext, jobId: string, maxIterations: number): Promise<KMeansCheckpoint | undefined> {
  const saved: unknown = await ctx.store.get(checkpointKey(jobId));
  if (saved === undefined) return undefined;
  if (!isCheckpoint(saved, maxIterations)) throw new WcolError("bug", "stored K-means barrier checkpoint is invalid");
  return saved;
}

/** Commit a round that every node's partial is in, if `attempt` still holds the job. */
async function commitRound(ctx: GraphJobContext, jobId: string, attempt: number, round: KMeansCheckpoint): Promise<void> {
  const held = await updateAttempt(ctx, jobId, attempt, async (record, txn) => {
    await txn.put(checkpointKey(jobId), round);
    return record;
  });
  if (!held) throw new WcolError("retryable", "model barrier attempt was superseded");
}

/** Every answer, or the first failure, once each call has ended: no node is released or asked again while another works. */
async function settled<T>(calls: readonly Promise<T>[]): Promise<T[]> {
  await Promise.allSettled(calls);
  return Promise.all(calls);
}

/** A model's scan tasks, each on the node that keeps its rows: also one planned for the coordinator, which has no scan's Wasm. */
export function residentTasks(graph: GraphPlan): ExecutionTask[] {
  return graph.tasks.map((task) => (task.slot === COORDINATOR_SLOT ? { ...task, slot: 0 } : task));
}

export async function runKMeansModel(
  ctx: GraphJobContext,
  job: GraphJobRecord,
  prepared: Prepared,
  attempt: number,
  report: AttemptReport,
  coordinatorWasm: WcolStreamWasm,
): Promise<GraphRun> {
  if (prepared.plan.kind !== "model" || prepared.plan.graph.kind !== "graph") throw new WcolError("bug", "invalid model plan");
  const plan = prepared.plan.graph;
  const modelOptions = prepared.plan.options;
  const tasks = residentTasks(plan);
  if (tasks.length === 0) throw new WcolError("bug", "model plan has no resident scan tasks");
  const slots = tasks.map((task) => task.slot);
  if (new Set(slots).size !== slots.length) throw new WcolError("bug", "model scan tasks share a node slot and cannot own separate resident partitions");
  const features = resultColumnNames(plan.resultColumns);
  if (features.length === 0) throw new WcolError("bad_input", "model query must select at least one feature");
  const { numClusters: clusters, maxIterations, tolerance, seed } = modelOptions;
  const kernel = { dimensions: features.length, clusters, maxIterations, tolerance };
  const checkpoint = await storedCheckpoint(ctx, job.jobId, maxIterations);
  const session = { jobId: job.jobId, executionAttempt: attempt, sessionId: `a${attempt}-${crypto.randomUUID()}` };
  const residents = tasks.map((task) => ({ task, stub: graphNodeStub(ctx.env, job.jobId, attempt, task.slot) }));
  const opening = createLimiter(ctx.settings.dispatchConcurrency);
  /**
   * Ask each resident at once. Its answer is a beat for the attempt: a load beats as it reads, but
   * a node answers a normalization or a round in one step of its Wasm, and can send nothing meanwhile.
   */
  const ask = <T>(call: (resident: (typeof residents)[number]) => Promise<T>): Promise<T[]> =>
    settled(
      residents.map((resident) =>
        opening(async () => {
          const answer = await call(resident);
          noteBeat(ctx.liveness, attemptKey(job.jobId, attempt));
          return answer;
        }),
      ),
    );
  const train = async () => {
    const loaded = await report.timeline.span("iterativeLoad", {}, () =>
      ask(({ task, stub }) =>
        stub.loadResidentKMeans({
          ...session,
          step: undefined,
          deployId: ctx.env.WCOL_DEPLOY_ID ?? "",
          heartbeatMs: heartbeatMs(ctx.settings.stallMs),
          taskId: task.id,
          slot: task.slot,
          program: task.program,
          sources: taskSources(prepared.descriptor),
          startIteration: (checkpoint?.iteration ?? 0) + 1,
          trace: ctx.env.WCOL_DISPATCH_TRACE === "1",
        }),
      ),
    );
    const moments = loaded.map((load) => load.moments).reduce((left, right) => mergeResidentKMeansMoments(coordinatorWasm, left, right, features.length));
    const { state, normalization } = prepareResidentKMeans(coordinatorWasm, moments, { ...kernel, seed });
    await report.timeline.span("iterativeNormalize", {}, () => ask(({ stub }) => stub.normalizeResidentKMeans({ ...session, normalization })));
    let round: KMeansCheckpoint = checkpoint ?? { version: 3, iteration: 0, state, inertia: 0, converged: false };
    while (round.iteration < maxIterations && !round.converged) {
      const iteration = round.iteration + 1;
      const globalState = round.state;
      const partials = await ask(({ stub }) =>
        report.timeline.span("iterativeRound", {}, () => stub.runResidentKMeansRound({ ...session, iteration, globalState })),
      );
      const partial = partials.reduce((left, right) => mergeResidentKMeansPartials(coordinatorWasm, left, right, kernel));
      round = { version: 3, iteration, ...updateResidentKMeans(coordinatorWasm, globalState, partial, kernel) };
      await commitRound(ctx, job.jobId, attempt, round);
    }
    return { round, normalization };
  };
  await rememberSlots(ctx, job.jobId, attempt, slots);
  const release = () => settled(residents.map(({ stub }) => opening(() => stub.releaseResidentKMeans(session))));
  const { round, normalization } = await train().catch(async (error: unknown) => {
    // The training's failure is the attempt's, whatever becomes of the release.
    await release().catch(() => undefined);
    throw error;
  });
  await release();
  return {
    kind: "model",
    name: prepared.plan.name,
    artifact: {
      centroids: residentKMeansCentroids(coordinatorWasm, round.state, kernel),
      features,
      ...decodeResidentKMeansNormalization(normalization, features.length),
      options: modelOptions,
    },
    summary: { iterations: round.iteration, converged: round.converged, inertia: round.inertia },
  };
}
