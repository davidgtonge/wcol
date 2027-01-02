/**
 * The graph runner's adapter for node objects: each task's RPCs to the Durable Object of its
 * slot. A scan runs with `runTask`, which pushes its edges straight to the objects that take
 * them, or, when it sends nothing on, with `runParquetShardTask`; a task that takes edges is
 * prepared with `prepareTask`, its output streamed back, or uploaded as Parquet.
 */
import { createLimiter } from "../../../src/runtime/concurrency.ts";
import type { TaskKind } from "../../../src/runtime/execution-graph.ts";
import type { GraphPlan } from "../../../src/runtime/coordinator/job-replay.ts";
import type { JobPlan } from "../../../src/runtime/coordinator/plan-dispatch.ts";
import {
  type GraphRemote,
  type PreparedTask,
  type RunnableTask,
  type EdgeDestination,
  saysOverloaded,
  type TaskOutput,
} from "../../../src/runtime/coordinator/run-graph.ts";
import { messageOf, receiptError, WcolError } from "../../../src/runtime/error-class.ts";
import { concatBytes } from "../../../src/runtime/host/bytes.ts";
import { sinkTarget } from "./iceberg-append.ts";
import { graphNodeStub, type GraphTaskEnv } from "../node/node.ts";
import { reducerStub, type ReducerRuntime } from "../node/session.ts";
import { readScanReceipt, readUploadReceipt, type ScanReceipt } from "../node/receipts.ts";
import type { PreparedOutput, ReducerNode } from "../node/types.ts";
import { raceTimeout } from "../timeout.ts";
import type { AttemptReport } from "./attempt-timing.ts";
import type { TaskFacts } from "./live.ts";
import type { Prepared } from "./plan.ts";
import type { GraphJobContext } from "./context.ts";
import { taskSources, type GraphJobRecord } from "./record.ts";
import { heartbeatMs } from "./renewal.ts";
import { knownNodes } from "./slots.ts";

type NodeRemoteContext = {
  ctx: GraphJobContext;
  job: GraphJobRecord;
  prepared: Prepared;
  /** The graph this adapter runs: where its outputs go is its plan's. */
  graph: GraphPlan;
  attempt: number;
  /** The graph's index among the job's steps, if one: where it writes its table. */
  step: number | undefined;
  failTaskId: number | undefined;
  stalled: Promise<WcolError> | undefined;
  report: AttemptReport;
};

/** A task's object in one attempt: reducers run where the job asked, every other task on nodes. */
function taskStub(env: GraphTaskEnv, job: GraphJobRecord, attempt: number, task: { slot: number; kind: TaskKind }) {
  return task.kind === "reducer"
    ? reducerStub(env, job.jobId, attempt, task.slot, job.reducerRuntime ?? "node")
    : graphNodeStub(env, job.jobId, attempt, task.slot);
}

/** Abort RPCs in flight at once, and how long each may take. */
const ABORT_CONCURRENCY = 16;
const ABORT_TIMEOUT_MS = 5_000;

/**
 * Abort every task object that `attempt` of `job` may have opened (`knownNodes`), so its scans,
 * reducers, residents and containers stop before the next attempt starts beside them. A slot's
 * reducer may be a container rather than the node: both are told. Attempt objects are named by
 * attempt, so this frees resources rather than fencing results (the attempt fence does that): an
 * abort that fails or times out is logged and the next attempt goes ahead.
 */
export async function abortAttempt(env: GraphTaskEnv, job: GraphJobRecord, plan: JobPlan, attempt: number, reason: string): Promise<void> {
  const runtimes: readonly ReducerRuntime[] = job.reducerRuntime === "container" ? ["node", "container"] : ["node"];
  const objects = Array.from({ length: knownNodes(job, plan) }, (_, slot) => runtimes.map((runtime) => reducerStub(env, job.jobId, attempt, slot, runtime))).flat();
  await abortObjects(objects, { jobId: job.jobId, executionAttempt: attempt, error: reason });
}

/**
 * End the nodes at `slots` once `attempt` is committed: nothing asks them again, and a node that
 * is left keeps its memory in an isolate that the next job's nodes may share.
 */
export async function endNodes(env: GraphTaskEnv, job: GraphJobRecord, attempt: number, slots: readonly number[]): Promise<void> {
  const nodes = slots.map((slot) => graphNodeStub(env, job.jobId, attempt, slot));
  await abortObjects(nodes, { jobId: job.jobId, executionAttempt: attempt, error: "the attempt is committed" });
}

async function abortObjects(objects: readonly Pick<ReducerNode, "abortAttempt">[], params: Parameters<ReducerNode["abortAttempt"]>[0]): Promise<void> {
  const limit = createLimiter(ABORT_CONCURRENCY);
  const outcomes = await Promise.all(objects.map((object) => limit(() => raceTimeout(object.abortAttempt(params), ABORT_TIMEOUT_MS))));
  const missed = outcomes.filter((outcome) => outcome.kind !== "ok").length;
  if (missed === 0) return;
  console.warn(JSON.stringify({ event: "abort_attempt_incomplete", jobId: params.jobId, attempt: params.executionAttempt, missed, objects: objects.length }));
}

type RpcTarget = { taskId: number; slot: number };
/** `scanIndex`: the scan the call is made for, or null when it is made for a task that takes edges. */
type CallRpc = <T>(method: string, scanIndex: number | null, target: RpcTarget, started: number, work: () => Promise<T>) => Promise<T>;
type FirstRpcFailure = {
  method: string;
  scanIndex: number | null;
  targetTaskId: number;
  targetSlot: number;
  started: number;
  message: string;
};

/** Read a node's response body to its end; a stall cancels the read and fails it with the stall. */
export async function readBytes(stream: ReadableStream<Uint8Array>, stalled?: Promise<WcolError>): Promise<Uint8Array> {
  const parts: Uint8Array[] = [];
  const reader = stream.getReader();
  let cancelledFor: WcolError | undefined;
  const cancelOnStall = stalled?.then((stall) => {
    cancelledFor = stall;
    void reader.cancel(stall).catch(() => undefined);
    return stall;
  });
  try {
    for (;;) {
      const pending = reader.read();
      const read = cancelOnStall
        ? await Promise.race([
            pending.then((result) => ({ kind: "read" as const, result })),
            cancelOnStall.then((stall) => ({ kind: "stall" as const, stall })),
          ])
        : { kind: "read" as const, result: await pending };
      if (read.kind === "stall") throw read.stall;
      // A cancelled read ends as a finished one does, and can do so before the stall is seen.
      if (cancelledFor) throw cancelledFor;
      if (read.result.done) break;
      if (read.result.value) parts.push(read.result.value);
    }
  } finally {
    try {
      reader.releaseLock();
    } catch {
      // cancel already released the reader
    }
  }
  return concatBytes(parts);
}

/** Records the attempt's first failed RPC, and separately its first overload, to R2. */
function firstRpcRecorder(ctx: GraphJobContext, jobId: string, attempt: number): (info: FirstRpcFailure) => Promise<void> {
  let firstRpcRecorded = false;
  let firstOverloadRecorded = false;
  return async (info) => {
    const overload = saysOverloaded(info.message);
    if (firstRpcRecorded && (firstOverloadRecorded || !overload)) return;
    const body = JSON.stringify({ ...info, failed: Date.now() });
    if (!firstRpcRecorded) {
      firstRpcRecorded = true;
      await ctx.env.OUTPUT.put(`_jobs/${jobId}/a${attempt}/first-rpc.json`, body).catch(() => undefined);
    }
    if (overload && !firstOverloadRecorded) {
      firstOverloadRecorded = true;
      await ctx.env.OUTPUT.put(`_jobs/${jobId}/a${attempt}/first-overload.json`, body).catch(() => undefined);
    }
  };
}

/** A scan's receipt as the attempt reports it. */
function scanFacts(receipt: ScanReceipt, reportedAt: number): TaskFacts {
  return {
    kind: "scan",
    reportedAt,
    colo: receipt.colo,
    sourceReads: receipt.sourceReads,
    sourceReadBytes: receipt.sourceReadBytes,
    partitionBytes: receipt.partitionBytes,
    edgeTimes: Object.fromEntries(receipt.admits.map((admit) => [admit.partition, [admit.sentAt, admit.sentAt + admit.waitMs] as const])),
    outputBytes: receipt.bytes,
  };
}

export function createNodeRemote(context: NodeRemoteContext): GraphRemote {
  const { ctx, job, prepared, graph, attempt, step, failTaskId, stalled, report } = context;
  const trace = ctx.env.WCOL_DISPATCH_TRACE === "1";
  const sources = taskSources(prepared.descriptor);
  const recordFirstRpc = firstRpcRecorder(ctx, job.jobId, attempt);
  const beatMs = heartbeatMs(ctx.settings.stallMs);
  const target = sinkTarget(ctx.env, prepared.descriptor, job.jobId, attempt, step);
  const outputBucket = target.bucket;
  const layout = graph.output?.layout ?? "single_file";
  const kinds = new Map(graph.tasks.map((task) => [task.id, task.kind]));
  /** Where a task's destinations take its edges: the job's reducers, or nodes. */
  const runtimeOf = (destinations: readonly EdgeDestination[]): ReducerRuntime =>
    destinations.some((destination) => kinds.get(destination.taskId) === "reducer")
      ? (job.reducerRuntime ?? "node")
      : "node";
  const parquetOutput = (taskId: number, exportProgram?: Uint8Array): PreparedOutput => ({
    kind: "parquet",
    objectKey: target.key(taskId),
    outputBucket,
    layout,
    ...(exportProgram ? { exportProgram } : {}),
  });
  /** A task's output as its node writes it: streamed back, or uploaded when the graph writes Parquet. */
  const preparedOutput = (task: RunnableTask, output: TaskOutput): PreparedOutput => {
    switch (output.kind) {
      case "stream":
        return { kind: "body" };
      case "edges":
        return {
          kind: "edges",
          input: output.input,
          destinations: [...output.destinations],
          reducerRuntime: runtimeOf(output.destinations),
        };
      case "sink":
        return graph.rootOutput === "parquet" ? parquetOutput(task.taskId) : { kind: "body" };
      case "export":
        return parquetOutput(output.taskId, output.program);
    }
  };
  const callRpc: CallRpc = async (method, scanIndex, target, started, work) => {
    try {
      return await work();
    } catch (error) {
      await recordFirstRpc({
        method,
        scanIndex,
        targetTaskId: target.taskId,
        targetSlot: target.slot,
        started,
        message: messageOf(error),
      });
      throw error;
    }
  };

  const prepareTask = async (task: RunnableTask, inputs: number, output: TaskOutput): Promise<PreparedTask> => {
    const stub = taskStub(ctx.env, job, attempt, task);
    const target = { taskId: task.taskId, slot: task.slot };
    const nodeOutput = preparedOutput(task, output);
    const handle = await callRpc("prepareTask", null, target, Date.now(), () =>
      stub.prepareTask({
        jobId: job.jobId,
        executionAttempt: attempt,
        step,
        deployId: ctx.env.WCOL_DEPLOY_ID ?? "",
        heartbeatMs: beatMs,
        taskId: task.taskId,
        slot: task.slot,
        program: task.program,
        sources,
        inputs,
        ...(job.reducerInstance ? { containerInstance: job.reducerInstance } : {}),
        failTaskId: attempt === 1 ? failTaskId : undefined,
        trace,
        output: nodeOutput,
      }),
    );
    // For the console only: where it runs. Off the critical path, and a miss is harmless.
    void stub.placement().then(
      (placement) => report.facts.set(task.taskId, { kind: "reducer", reportedAt: Date.now(), ...placement }),
      () => undefined,
    );
    const rpc = <T>(method: string, work: () => Promise<T>) =>
      callRpc(method, null, target, Date.now(), work);
    const graphParams = { jobId: job.jobId, executionAttempt: attempt, step };
    const calls = {
      invokedSlots: handle.invokedSlots,
      accept: async (input: number, stream: ReadableStream<Uint8Array>) => {
        await rpc("acceptEdge", () =>
          stub.acceptEdge({ ...graphParams, scanTaskId: task.taskId, scanIndex: input, partition: 0, stream }),
        );
      },
      completeInput: async (input: number) => {
        await rpc("completeScan", () => stub.completeScan({ ...graphParams, scanIndex: input }));
      },
      abort: async (error: unknown) => {
        const failed = await rpc("abortAttempt", () => stub.abortAttempt({ ...graphParams, error: messageOf(error) }));
        return failed && receiptError(failed);
      },
    };
    const seal = () => rpc("sealInputs", () => stub.sealInputs(graphParams));
    if (output.kind === "stream") {
      // A failed task fails its body, and with it the task that body streams into.
      output.attach(handle.body);
      return {
        ...calls,
        failure: Promise.resolve(null),
        seal: async () => {
          await seal();
          return null;
        },
      };
    }
    if (output.kind === "edges") {
      const ended = readBytes(handle.body, stalled);
      return {
        ...calls,
        failure: ended.then(() => null, (error: unknown) => ({ error })),
        seal: async () => {
          await seal();
          await ended;
          return null;
        },
      };
    }
    // The body is the task's rows, or the receipt for what it uploaded.
    const body = readBytes(handle.body, stalled);
    const written = body.then((bytes) =>
      nodeOutput.kind === "body"
        ? { kind: "bytes" as const, bytes }
        : { kind: "objects" as const, objects: readUploadReceipt(bytes) },
    );
    return {
      ...calls,
      failure: written.then(() => null, (error: unknown) => ({ error })),
      seal: async () => {
        await seal();
        return await written;
      },
    };
  };

  return {
    prepareTask,
    abortTask: async (task, error) => {
      await callRpc("abortAttempt", null, { taskId: task.taskId, slot: task.slot }, Date.now(), () =>
        taskStub(ctx.env, job, attempt, task).abortAttempt({
          jobId: job.jobId,
          executionAttempt: attempt,
          error: messageOf(error),
        }),
      );
    },
    // The scan RPCs return as soon as a node has its task, so they are not held to `open`'s limit.
    runScan: async (task, scanIndex, output) => {
      const started = Date.now();
      const called = { taskId: task.taskId, slot: task.slot };
      const node = graphNodeStub(ctx.env, job.jobId, attempt, task.slot);
      const params = {
        jobId: job.jobId,
        executionAttempt: attempt,
        step,
        deployId: ctx.env.WCOL_DEPLOY_ID ?? "",
        heartbeatMs: beatMs,
        taskId: task.taskId,
        slot: task.slot,
        program: task.program,
        sources,
        failTaskId: attempt === 1 ? failTaskId : undefined,
        trace,
      };
      if (output.kind === "sink") {
        if (graph.rootOutput !== "parquet") {
          throw new WcolError("bug", `scan ${task.taskId} on slot ${task.slot} sends its rows nowhere: a node streams rows to the task it feeds`);
        }
        const objectKey = target.key(task.taskId);
        const uploaded = await callRpc("runParquetShardTask", scanIndex, called, started, () =>
          node.runParquetShardTask({ ...params, objectKey, outputBucket, layout }),
        );
        return { kind: "sink", output: { kind: "objects", objects: uploaded.objects }, invokedSlots: [task.slot] };
      }
      const handle = await callRpc("runTask", scanIndex, called, started, () =>
        node.runTask({
          ...params,
          reducerRuntime: runtimeOf(output.destinations),
          destinations: [...output.destinations],
          scanIndex,
        }),
      );
      try {
        const receipt = readScanReceipt(await readBytes(handle.body, stalled));
        report.facts.set(task.taskId, scanFacts(receipt, Date.now()));
        return {
          kind: "edges",
          openedPartitions: receipt.openedPartitions,
          sentBytes: receipt.bytes,
          invokedSlots: [...handle.invokedSlots, ...receipt.invokedSlots],
        };
      } catch (error) {
        await recordFirstRpc({
          method: "runTask.body",
          scanIndex,
          targetTaskId: task.taskId,
          targetSlot: task.slot,
          started,
          message: messageOf(error),
        });
        throw error;
      }
    },
  };
}
