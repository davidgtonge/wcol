/**
 * The graph runner's adapter for node objects: each task's RPCs to the Durable Object of its
 * slot. A scan runs with `runTask`, which pushes its edges straight to the objects that take
 * them, or, when it sends nothing on, with `runParquetShardTask`; a task that takes edges is
 * prepared with `prepareReducer`, its output streamed back, or uploaded as Parquet.
 */
import { createLimiter } from "../../../src/runtime/concurrency.ts";
import { COORDINATOR_SLOT, isHashReducer } from "../../../src/runtime/coordinator/execution-graph.ts";
import type { GraphPlan } from "../../../src/runtime/coordinator/job-replay.ts";
import {
  type GraphRemote,
  type PreparedTask,
  type RunnableTask,
  type EdgeDestination,
  type TaskOutput,
} from "../../../src/runtime/coordinator/run-graph.ts";
import { receiptError, type WcolError } from "../../../src/runtime/error-class.ts";
import { concatBytes } from "../../../src/runtime/host/bytes.ts";
import type { ExportObject } from "../../../src/runtime/host/hive-upload-sink.ts";
import { attemptObjectKeyJobs } from "../../../src/runtime/host/parquet-attempt-key.ts";
import { graphNodeStub, type GraphTaskEnv } from "../node/node.ts";
import { reducerStub, type ReducerRuntime } from "../node/session.ts";
import type { PreparedOutput } from "../node/types.ts";
import { raceTimeout } from "../timeout.ts";
import type { AttemptReport } from "./attempt-timing.ts";
import type { TaskFacts } from "./live.ts";
import type { Prepared } from "./plan.ts";
import type { GraphJobContext, GraphJobRecord } from "./record.ts";
import { heartbeatMs } from "./renewal.ts";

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
function taskStub(env: GraphTaskEnv, job: GraphJobRecord, attempt: number, task: { slot: number; program: Uint8Array }) {
  return isHashReducer(task.program)
    ? reducerStub(env, job.jobId, attempt, task.slot, job.reducerRuntime ?? "node")
    : graphNodeStub(env, job.jobId, attempt, task.slot);
}

/** Abort RPCs in flight at once, and how long each may take. */
const ABORT_CONCURRENCY = 16;
const ABORT_TIMEOUT_MS = 5_000;

/**
 * Abort every task object of a superseded attempt, so its scans, reducers and containers stop
 * before the next attempt starts beside them. Attempt objects are named by attempt, so this
 * frees resources rather than fencing results (the attempt fence does that): an abort that
 * fails or times out is logged and the next attempt goes ahead.
 */
export async function abortAttempt(env: GraphTaskEnv, job: GraphJobRecord, graph: GraphPlan, attempt: number, reason: string): Promise<void> {
  const limit = createLimiter(ABORT_CONCURRENCY);
  const tasks = graph.tasks.filter((task) => task.slot !== COORDINATOR_SLOT);
  const outcomes = await Promise.all(
    tasks.map((task) =>
      limit(() =>
        raceTimeout(taskStub(env, job, attempt, task).abortHashAttempt({ jobId: job.jobId, executionAttempt: attempt, error: reason }), ABORT_TIMEOUT_MS),
      ),
    ),
  );
  const missed = outcomes.filter((outcome) => outcome.kind !== "ok").length;
  if (missed > 0) console.warn(JSON.stringify({ event: "abort_attempt_incomplete", jobId: job.jobId, attempt, missed, tasks: tasks.length }));
}

type RpcTarget = { taskId: number; slot: number };
type RpcCaller = { taskId: number | null; scanIndex: number | null };
type CallRpc = <T>(method: string, caller: RpcCaller, target: RpcTarget, started: number, work: () => Promise<T>) => Promise<T>;
type FirstRpcFailure = {
  method: string;
  callerTaskId: number | null;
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
  const cancelOnStall = stalled?.then((stall) => {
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

const message = (error: unknown): string => (error instanceof Error ? error.message : String(error));

/** Records the attempt's first failed RPC, and separately its first overload, to R2. */
function firstRpcRecorder(ctx: GraphJobContext, jobId: string, attempt: number): (info: FirstRpcFailure) => Promise<void> {
  let firstRpcRecorded = false;
  let firstOverloadRecorded = false;
  return async (info) => {
    if (!ctx.env.OUTPUT) return;
    const overload = info.message.includes("Durable Object is overloaded");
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

/** A node's upload receipt: the objects it wrote. */
function parseReceipt(bytes: Uint8Array): ExportObject[] {
  const receipt = JSON.parse(new TextDecoder().decode(bytes)) as { objects?: ExportObject[] };
  if (!receipt.objects) throw new Error("parquet upload produced no receipt");
  return receipt.objects;
}

/** What a scan's node says of its run, once every edge has taken what it sent. */
type ScanReceipt = {
  openedPartitions?: number[];
  bytes?: number;
  invokedSlots?: number[];
  error?: string;
  errorClass?: unknown;
  sourceReads?: number;
  sourceReadBytes?: number;
  partitionBytes?: Record<string, number>;
  colo?: string;
  /** Each edge's send, and how long its reducer took to accept all of it. */
  admits?: { partition: number; waitMs: number; sentAt: number }[];
};

/** A scan's receipt as the attempt reports it. */
function scanFacts(receipt: ScanReceipt, reportedAt: number): TaskFacts {
  return {
    kind: "scan",
    reportedAt,
    colo: receipt.colo ?? "unknown",
    sourceReads: receipt.sourceReads ?? 0,
    sourceReadBytes: receipt.sourceReadBytes ?? 0,
    partitionBytes: receipt.partitionBytes ?? {},
    edgeTimes: Object.fromEntries(
      (receipt.admits ?? []).map((admit) => [admit.partition, [admit.sentAt, admit.sentAt + admit.waitMs] as const]),
    ),
    outputBytes: receipt.bytes ?? 0,
  };
}

export function createNodeRemote(context: NodeRemoteContext): GraphRemote {
  const { ctx, job, prepared, graph, attempt, step, failTaskId, stalled, report } = context;
  const trace = ctx.env.WCOL_DISPATCH_TRACE === "1";
  const etags = () => prepared.descriptor.sources.map((source) => source.etag);
  const recordFirstRpc = firstRpcRecorder(ctx, job.jobId, attempt);
  const beatMs = heartbeatMs(ctx.settings.stallMs);
  const outputBucket = prepared.descriptor.bucket ?? "";
  const layout = graph.output?.layout ?? "single_file";
  const programs = new Map(graph.tasks.map((task) => [task.id, task.program]));
  /** Where a task's destinations take its edges: the job's reducers, or nodes. */
  const runtimeOf = (destinations: readonly EdgeDestination[]): ReducerRuntime =>
    destinations.some((destination) => isHashReducer(programs.get(destination.taskId) ?? new Uint8Array()))
      ? (job.reducerRuntime ?? "node")
      : "node";
  const parquetOutput = (taskId: number, exportProgram?: Uint8Array): PreparedOutput => ({
    kind: "parquet",
    objectKey: attemptObjectKeyJobs(job.jobId, taskId, attempt, step),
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
  const callRpc: CallRpc = async (method, caller, target, started, work) => {
    try {
      return await work();
    } catch (error) {
      await recordFirstRpc({
        method,
        callerTaskId: caller.taskId,
        scanIndex: caller.scanIndex,
        targetTaskId: target.taskId,
        targetSlot: target.slot,
        started,
        message: message(error),
      });
      throw error;
    }
  };

  const prepareTask = async (task: RunnableTask, inputs: number, output: TaskOutput): Promise<PreparedTask> => {
    const stub = taskStub(ctx.env, job, attempt, task);
    const target = { taskId: task.taskId, slot: task.slot };
    const nodeOutput = preparedOutput(task, output);
    const handle = await callRpc("prepareReducer", { taskId: null, scanIndex: null }, target, Date.now(), () =>
      stub.prepareReducer({
        jobId: job.jobId,
        executionAttempt: attempt,
        step,
        deployId: ctx.env.WCOL_DEPLOY_ID ?? "",
        heartbeatMs: beatMs,
        taskId: task.taskId,
        slot: task.slot,
        program: task.program,
        sources: prepared.sources,
        expectedScans: inputs,
        ...(job.reducerInstance ? { containerInstance: job.reducerInstance } : {}),
        failTaskId: attempt === 1 ? failTaskId : undefined,
        trace,
        etags: etags(),
        output: nodeOutput,
      }),
    );
    // For the console only: where it runs. Off the critical path, and a miss is harmless.
    void stub.placement().then(
      (placement) => report.facts.set(task.taskId, { kind: "reducer", reportedAt: Date.now(), ...placement }),
      () => undefined,
    );
    const rpc = <T>(method: string, work: () => Promise<T>) =>
      callRpc(method, { taskId: null, scanIndex: null }, target, Date.now(), work);
    const graphParams = { jobId: job.jobId, executionAttempt: attempt, step };
    const calls = {
      invokedSlots: handle.invokedSlots,
      accept: async (input: number, stream: ReadableStream<Uint8Array>) => {
        await rpc("acceptScanEdge", () =>
          stub.acceptScanEdge({ ...graphParams, scanTaskId: task.taskId, scanIndex: input, partition: 0, stream }),
        );
      },
      completeInput: async (input: number) => {
        await rpc("completeScan", () => stub.completeScan({ ...graphParams, scanIndex: input }));
      },
      abort: async (error: unknown) => {
        const failed = await rpc("abortHashAttempt", () => stub.abortHashAttempt({ ...graphParams, error: message(error) }));
        return failed && receiptError(failed);
      },
    };
    const seal = () => rpc("sealReducer", () => stub.sealReducer(graphParams));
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
        : { kind: "objects" as const, objects: parseReceipt(bytes) },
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
      await callRpc("abortHashAttempt", { taskId: null, scanIndex: null }, { taskId: task.taskId, slot: task.slot }, Date.now(), () =>
        taskStub(ctx.env, job, attempt, task).abortHashAttempt({
          jobId: job.jobId,
          executionAttempt: attempt,
          error: message(error),
        }),
      );
    },
    // The scan RPCs return as soon as a node has its task, so they are not held to `open`'s limit.
    runScan: async (task, scanIndex, output) => {
      const started = Date.now();
      const target = { taskId: task.taskId, slot: task.slot };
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
        sources: prepared.sources,
        failTaskId: attempt === 1 ? failTaskId : undefined,
        trace,
        etags: etags(),
      };
      if (output.kind === "sink") {
        if (graph.rootOutput !== "parquet") {
          throw new Error(`scan ${task.taskId} on slot ${task.slot} sends its rows nowhere: a node streams rows to the task it feeds`);
        }
        const objectKey = attemptObjectKeyJobs(job.jobId, task.taskId, attempt, step);
        const uploaded = await callRpc("runParquetShardTask", { taskId: null, scanIndex }, target, started, () =>
          node.runParquetShardTask({ ...params, objectKey, outputBucket, layout }),
        );
        return { kind: "sink", output: { kind: "objects", objects: uploaded.objects }, invokedSlots: [task.slot] };
      }
      const handle = await callRpc("runTask", { taskId: null, scanIndex }, target, started, () =>
        node.runTask({
          ...params,
          reducerRuntime: runtimeOf(output.destinations),
          hashDestinations: [...output.destinations],
          hashScanIndex: scanIndex,
        }),
      );
      try {
        const receipt = JSON.parse(new TextDecoder().decode(await readBytes(handle.body, stalled))) as ScanReceipt;
        const failed = receiptError(receipt);
        if (failed) throw failed;
        report.facts.set(task.taskId, scanFacts(receipt, Date.now()));
        return {
          kind: "edges",
          openedPartitions: receipt.openedPartitions ?? [],
          sentBytes: receipt.bytes ?? 0,
          invokedSlots: [...handle.invokedSlots, ...(receipt.invokedSlots ?? [])],
        };
      } catch (error) {
        await recordFirstRpc({
          method: "runTask.body",
          callerTaskId: null,
          scanIndex,
          targetTaskId: task.taskId,
          targetSlot: task.slot,
          started,
          message: message(error),
        });
        throw error;
      }
    },
  };
}
