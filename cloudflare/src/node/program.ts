/** Run one node program on the stream-pool engine, and stream its bytes back over RPC. */
import { errorReceipt, WcolError } from "../../../src/runtime/error-class.ts";
import { HttpRangeSource } from "../../../src/runtime/host/ports/http-range.ts";
import { R2RangeSource } from "../../../src/runtime/host/ports/r2-read.ts";
import { runStreamPool } from "../../../src/runtime/host/run-stream-pool.ts";
import { claimingReadAt } from "../../../src/runtime/host/claim-read.ts";
import { isolateId } from "../colo.ts";
import { createHostBytes, type HostBytes } from "../../../src/runtime/host/host-bytes.ts";
import { createIsolatePeak, isolateLoad, joinIsolate } from "./isolate-load.ts";
import { type StreamPool } from "../../../src/runtime/host/stream-pool.ts";
import { parseR2BindingName, validateObjectKey, type R2Env, type R2OutputBucket } from "../r2.ts";
import { type NodeWasm } from "./session.ts";
import {
  type GraphTaskEnv,
  type IsolateProgress,
  type RunProgramOptions,
  type TaskParams,
  type TaskSource,
  type TaskTimingRecord,
} from "./types.ts";
import { recordTaskError, writeIsolateProgress, writeTaskTiming } from "./records.ts";

const STREAM_BUFFER_BYTES = 256 * 1024;

/** A macrotask yield. `Promise.resolve()` does not let a queued RPC enter the isolate. */
export function eventLoopYield(): Promise<void> {
  const scheduler = (globalThis as { scheduler?: { wait?: (delay: number) => Promise<void> } }).scheduler;
  if (typeof scheduler?.wait === "function") return scheduler.wait(0);
  return new Promise((resolve) => {
    setTimeout(resolve, 0);
  });
}

export function r2Bucket(env: R2Env, name: string) {
  const binding = parseR2BindingName(name);
  if (!binding) throw new WcolError("bad_input", `unknown bucket ${name}`);
  if (!env.OUTPUT) throw new WcolError("bug", `R2 binding ${binding} is missing`);
  return env.OUTPUT;
}

/**
 * The R2 binding a source names as `bucket`: `output`, or a bucket jobs only read, `lake` being
 * the binding `R2_LAKE`. The prefix keeps a job from naming any other binding.
 */
export function sourceBucket(env: R2Env, name: string): R2OutputBucket {
  if (parseR2BindingName(name)) return r2Bucket(env, name);
  const binding = `R2_${name.toUpperCase()}`;
  const bucket = (env as Readonly<Record<string, unknown>>)[binding];
  if (!/^[a-z0-9_]+$/.test(name) || !bucket) throw new WcolError("bad_input", `unknown bucket ${name}`);
  return bucket as R2OutputBucket;
}

type SourceReader = {
  read(offset: number, length: number): Uint8Array | Promise<Uint8Array>;
};

/** Ask the job's coordinator for a scan's next unit of work. */
export function nextUnitFromCoordinator(env: GraphTaskEnv, jobId: string, attempt: number, taskId: number): Promise<number | null> {
  const coordinators = env.WCOL_COORDINATOR;
  if (!coordinators) throw new WcolError("bug", "scan work queues need the WCOL_COORDINATOR binding");
  const coordinator = coordinators.get(coordinators.idFromName(jobId)) as unknown as {
    nextUnit(params: { jobId: string; attempt: number; taskId: number }): Promise<number | null>;
  };
  return coordinator.nextUnit({ jobId, attempt, taskId });
}

export function sourceReader(env: GraphTaskEnv, source: TaskSource): SourceReader {
  if ("url" in source) return new HttpRangeSource(source.url, { etag: source.etag });
  if (!validateObjectKey(source.key)) throw new WcolError("bad_input", "object key rejected");
  return new R2RangeSource(sourceBucket(env, source.bucket), source.key, source.etag ?? undefined);
}

function byteStream(): TransformStream<Uint8Array, Uint8Array> {
  return new TransformStream<Uint8Array, Uint8Array>(
    {},
    new ByteLengthQueuingStrategy({ highWaterMark: STREAM_BUFFER_BYTES }),
    new ByteLengthQueuingStrategy({ highWaterMark: STREAM_BUFFER_BYTES }),
  );
}

/** The task whose output is streamed back, and what its body does when the task fails. */
export type StreamedTask = {
  env: R2Env;
  wasm: NodeWasm;
  jobId: string;
  attempt: number;
  taskId: number;
  slot: number;
  /** Holds the node until the task and its clean-up end. */
  waitUntil: (promise: Promise<unknown>) => void;
  /** False once a newer execution owns the node. Its Wasm stays with that owner. */
  ownsSession: () => boolean;
  /**
   * `abort`: the body fails, which tells its reader nothing (`abortHashAttempt` does).
   * `receipt`: the body ends with the failure as an `ErrorReceipt`, for a reader that waits on it.
   */
  onFailure: "abort" | "receipt";
};

/** Run `run` behind an RPC body: the bytes it writes, or its failure as `task.onFailure` says. */
export function streamed(
  task: StreamedTask,
  run: (write: (chunk: Uint8Array) => Promise<void>, chunks: () => number) => Promise<void>,
): ReadableStream<Uint8Array> {
  const rpc = byteStream();
  const writer = rpc.writable.getWriter();
  let written = 0;
  const work = run(
    async (chunk) => {
      await writer.write(chunk);
      written += 1;
    },
    () => written,
  )
    .then(() => writer.close())
    .catch(async (error) => {
      await recordTaskError(task.env, task.jobId, task.attempt, task.taskId, task.slot, "stream", error).catch(() => undefined);
      switch (task.onFailure) {
        case "abort":
          await writer.abort(error).catch(() => {});
          return;
        case "receipt":
          await writer.write(new TextEncoder().encode(JSON.stringify(errorReceipt(error)))).catch(() => undefined);
          await writer.close().catch(() => writer.abort(error));
          return;
      }
    })
    .finally(() => {
      // A newer execution may already own this object. Do not reset its Wasm.
      if (task.ownsSession()) task.wasm.reset();
    });
  task.waitUntil(work);
  return rpc.readable;
}

/** Progress is written to R2 at most this often: every write is billed. */
const PROGRESS_WRITE_MS = 2000;

/**
 * A task's progress: the latest snapshot, and its record in R2 for the console, written at most
 * every `PROGRESS_WRITE_MS` and never two at once. Every snapshot is activity (`onActivity`).
 */
function progressRecord(env: GraphTaskEnv, params: TaskParams, started: number, onActivity: (() => void) | undefined) {
  let last: IsolateProgress | undefined;
  let lastWriteAt = 0;
  let writing = false;
  return {
    last: () => last,
    publish(partial: Omit<IsolateProgress, "at" | "wallMs">): void {
      onActivity?.();
      const snapshot = { at: Date.now(), wallMs: performance.now() - started, ...partial };
      last = snapshot;
      const now = performance.now();
      if (writing || (lastWriteAt > 0 && now - lastWriteAt < PROGRESS_WRITE_MS)) return;
      lastWriteAt = now;
      writing = true;
      void writeIsolateProgress(env, params.jobId, params.executionAttempt, params.taskId, snapshot)
        .catch(() => undefined)
        .finally(() => {
          writing = false;
        });
    },
  };
}

/** What a run of a program measured, for its profile line and its timing record. */
type TaskRun = {
  outcome: "ok" | "failed";
  /** When the node RPC arrived, the run began, and its pool was opened. Epoch ms. */
  rpcAt: number;
  runAt: number;
  startedAt: number;
  wasmLoadMs: number;
  writeWaitMs: number;
  yieldCount: number;
  spillRuns: number;
  wasmMemoryBytes: number;
  pool: StreamPool | undefined;
  spillIo: TaskTimingRecord["spillIo"];
  hostBytes: HostBytes;
  budgetShare: number;
  isolatePeak: ReturnType<ReturnType<typeof createIsolatePeak>["peak"]>;
};

/**
 * Report a run that ended, well or not: one profile line in the logs (no billed write), and the
 * task's timing record, which the coordinator folds into the job's stage timeline. The task's
 * output does not wait for the record.
 */
function reportRun(options: Pick<RunProgramOptions, "env" | "params" | "poolLayout" | "background">, run: TaskRun): void {
  const { env, params, poolLayout, background } = options;
  const poolStats = run.pool?.stats();
  const inputsEndedAt = run.pool?.inputsEndedAt();
  const endedAt = Date.now();
  console.log(JSON.stringify({
    event: "task_profile",
    isolate: isolateId(),
    jobId: params.jobId,
    attempt: params.executionAttempt,
    taskId: params.taskId,
    inputs: poolLayout.inputs,
    outcome: run.outcome,
    rpcAt: run.rpcAt,
    runAt: run.runAt,
    wasmMs: Math.round(run.wasmLoadMs),
    inputsEndedAt,
    poolDoneAt: endedAt,
    profile: poolStats?.profile,
    steps: poolStats?.steps,
    spillIo: run.spillIo,
    wasmMemoryBytes: run.wasmMemoryBytes,
    hostBytes: run.hostBytes.snapshot(),
    budgetShare: run.budgetShare,
    isolatePeak: run.isolatePeak,
  }));
  background(
    writeTaskTiming(env, params, {
      slots: [params.slot],
      outcome: run.outcome,
      startedAt: run.startedAt,
      inputsEndedAt,
      endedAt,
      wasmLoadMs: run.wasmLoadMs,
      writeWaitMs: run.writeWaitMs,
      yieldCount: run.yieldCount,
      spillRuns: run.spillRuns,
      wasmMemoryBytes: run.wasmMemoryBytes,
      sourceReads: poolStats?.profile.reads,
      sourceReadBytes: poolStats?.profile.readBytes,
      spillIo: run.spillIo,
    }).catch(() => undefined),
  );
}

/** Run one program. Attach producer bytes via `onPoolReady` or `inputLatch`. */
export async function runProgram(options: RunProgramOptions): Promise<void> {
  const { env, params, poolLayout, write, chunks, closePort, inputLatch, onPoolReady, onResidentReady } = options;
  const runAt = Date.now();
  const wasmStarted = performance.now();
  const wasm = await options.wasm.load();
  const wasmLoadMs = performance.now() - wasmStarted;
  const readers = params.sources.map((source) => sourceReader(env, source));
  const startedAt = Date.now();
  const progress = progressRecord(env, params, performance.now(), options.onActivity);
  let pool: StreamPool | undefined;
  let outcome: TaskRun["outcome"] = "failed";
  let spillIo: TaskRun["spillIo"];
  let writeWaitMs = 0;
  let yieldCount = 0;
  const hostBytes = options.hostBytes ?? createHostBytes();
  const leaveIsolate = joinIsolate("reducer", params.taskId, () => ({
    wasmBytes: wasm.memory.buffer.byteLength,
    hostBytes: hostBytes.total(),
  }));
  const isolatePeak = createIsolatePeak();
  // Taken once, at open: a task that joins later sees this one and takes its own share.
  const budgetShare = isolateLoad().tasks;
  // A scan with claim units asks for its next unit through the same ReadAt.
  const readSource = claimingReadAt(
    async (source, offset, length) => {
      const reader = readers[source];
      if (!reader) throw new WcolError("bug", `ReadAt source ${source} out of range (${readers.length} sources)`);
      return reader.read(Number(offset), length);
    },
    () => nextUnitFromCoordinator(env, params.jobId, params.executionAttempt, params.taskId),
  );
  // Every yield is progress: a reducer merging spilled runs sends nothing else for minutes.
  // `onActivity` renews the node lease and beats on the coordinator (`node.ts` `progress`).
  const heartbeat = async (): Promise<void> => {
    yieldCount += 1;
    isolatePeak.observe();
    const last = progress.last();
    progress.publish({
      pollIterations: last?.pollIterations ?? 0,
      inputBytes: last?.inputBytes ?? 0,
      outputBytes: last?.outputBytes ?? 0,
      wasmMemoryBytes: wasm.memory.buffer.byteLength,
      yieldCount,
      spillRuns: last?.spillRuns,
    });
    await eventLoopYield();
  };
  try {
    const stats = await runStreamPool({
      wasm,
      plan: params.program,
      budgetShare,
      hostBytes,
      layout: poolLayout,
      inputLatch,
      onResidentReady,
      residentMemoryLimitBytes: onResidentReady && env.WCOL_RESIDENT_MEMORY_BYTES !== undefined
        ? Number(env.WCOL_RESIDENT_MEMORY_BYTES) : undefined,
      onPoolReady: (ready) => {
        pool = ready;
        onPoolReady?.(ready);
      },
      readAt: (source, offset, length) => readSource(source, Number(offset), length),
      yieldToEventLoop: heartbeat,
      onFailure: options.onFailure,
      onProgress: (info) => {
        progress.publish({
          pollIterations: info.pollIterations,
          inputBytes: info.inputBytes,
          outputBytes: info.outputBytes,
          wasmMemoryBytes: info.wasmMemoryBytes,
          yieldCount,
          spillRuns: info.spillRuns,
        });
      },
      host: {
        readAt: readSource,
        writePort: (port, chunk) => {
          const wait = performance.now();
          const wrote = write(port, chunk);
          const done = (): void => {
            writeWaitMs += performance.now() - wait;
            if (params.failTaskId === params.taskId && chunks() >= 1) {
              throw new WcolError("retryable", "injected mid-stream task failure");
            }
          };
          if (wrote && typeof wrote.then === "function") return wrote.then(done);
          done();
        },
        closePort,
        spillR2Bucket: env.OUTPUT ?? undefined,
        spillKeyPrefix: `_jobs/${params.jobId}/a${params.executionAttempt}/t${params.taskId}/`,
        yield: heartbeat,
      },
    });
    spillIo = stats.spillDiag?.io;
    outcome = "ok";
  } catch (error) {
    await recordTaskError(env, params.jobId, params.executionAttempt, params.taskId, params.slot, "runProgram", error);
    throw error;
  } finally {
    leaveIsolate();
    reportRun(options, {
      outcome,
      rpcAt: options.rpcAt ?? runAt,
      runAt,
      startedAt,
      wasmLoadMs,
      writeWaitMs,
      yieldCount,
      spillRuns: progress.last()?.spillRuns ?? 0,
      wasmMemoryBytes: wasm.memory.buffer.byteLength,
      pool,
      spillIo,
      hostBytes,
      budgetShare,
      isolatePeak: isolatePeak.peak(),
    });
  }
}

export function outputBucketFor(env: GraphTaskEnv, bindingName: string): R2OutputBucket {
  // The coordinator names it (`sinkTarget`): `output`, or the bucket of a table appended to.
  if (bindingName) return sourceBucket(env, bindingName);
  if (!env.OUTPUT) throw new WcolError("bug", "R2 output binding is missing");
  return env.OUTPUT;
}
