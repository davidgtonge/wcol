/**
 * The in-process adapter: every task of a graph in this JS thread. Each slot runs on its own
 * Wasm instance, as each is its own Durable Object on Cloudflare. A scan's edges are the
 * bounded pipes every scan sends through (`createScanEdges`), into its consumers' input ports;
 * a task streams into the finalizer, or into its shard export, through a bounded pipe too.
 * One adapter runs one graph.
 */

import {
  type EdgeDestination,
  type GraphRemote,
  type PreparedTask,
  type RunnableTask,
  type ScanOutput,
  type ScanResult,
  type SinkOutput,
  type TaskOutput,
} from "./run-graph.ts";
import { claimingReadAt } from "../host/claim-read.ts";
import { portCount } from "../execution-graph.ts";
import { concatBytes } from "../host/bytes.ts";
import { createPoolInputLatch } from "../host/pool-streams.ts";
import { createBoundedBytePipe } from "../host/ports/rpc.ts";
import type { SpillBucket } from "../host/ports/r2-bucket.ts";
import { runScanStreamPool } from "../host/run-scan-stream-pool.ts";
import { runStreamPool } from "../host/run-stream-pool.ts";
import { createScanEdges, type ScanEdges } from "../host/scan-edges.ts";
import { startTaskExport, type Sink } from "../host/task-export.ts";
import { createSharedBytePool } from "../host/shared-byte-pool.ts";
import type { SourceReadAt } from "../host/stream-pool.ts";
import type { PoolWasm } from "../host/wasm-stream.ts";
import { WcolError } from "../error-class.ts";
import { deferred, untilAborted, type Deferred } from "../concurrency.ts";

/** Bytes buffered in every task-to-task pipe of a graph together. */
const TASK_PIPES_BUDGET_BYTES = 32 * 1024 * 1024;
/** One task-to-task pipe; its reader runs concurrently. */
const TASK_PIPE_BYTES = 1024 * 1024;

/** Where a task whose output leaves the graph writes it. */
export type TaskSink = Sink<SinkOutput>;

/** A sink that keeps what its task wrote, in memory, `held` told each chunk's bytes. */
export function bytesSink(held: (bytes: number) => void = () => {}): TaskSink {
  const chunks: Uint8Array[] = [];
  return {
    writePort: async (_port, chunk) => {
      chunks.push(chunk);
      held(chunk.byteLength);
    },
    // The chunks go as they are joined: what a sink wrote is not held twice once it is taken.
    finish: async () => ({ kind: "bytes", bytes: concatBytes(chunks.splice(0)) }),
    abort: async () => {
      chunks.length = 0;
    },
  };
}

/** A task's memory and output, when it finishes (and as a spilling task commits runs). */
type TaskProgress = {
  taskId: number;
  /** Set for a scan. */
  scanIndex?: number;
  wasmMemoryBytes: number;
  outputBytes: number;
  spillRuns: number;
};

export type InProcessOptions = {
  /** The Wasm a slot's tasks run on; asked once per slot. */
  instance: (slot: number) => Promise<PoolWasm>;
  /** Reads of the job's sources. */
  readAt: SourceReadAt;
  /** A balancing scan's next unit: `localWork(plan.tasks)` for one run. */
  nextUnit: (taskId: number) => number | null | Promise<number | null>;
  /** Where a task whose output leaves the graph writes; in memory unless set. */
  openSink?: (task: RunnableTask) => TaskSink;
  /** Where a task that merges groups spills. Without it this host does not spill: a task that must, fails. */
  spill?: (task: RunnableTask) => { bucket: SpillBucket; keyPrefix?: string };
  /** The rows a task holds before it spills them (`runStreamPool`'s own bound unless set). */
  rowMemoryBytes?: number;
  /** One task-to-task pipe's bytes (`TASK_PIPE_BYTES` unless set). */
  taskPipeBytes?: number;
  yieldToEventLoop?: () => Promise<void>;
  /** Hands an edge to its consumer, where some run on another adapter; here unless set (`acceptEdge`). */
  sendEdge?: (to: EdgeDestination, input: number, stream: ReadableStream<Uint8Array>) => Promise<void>;
  onProgress?: (progress: TaskProgress) => void;
};

export type InProcessRemote = GraphRemote & {
  /** An edge into input `input` of `taskId`, a task of this adapter, once it is prepared. */
  acceptEdge(taskId: number, input: number, stream: ReadableStream<Uint8Array>): Promise<void>;
  /** The most bytes task-to-task pipes held at once. */
  peakPipeBytes(): number;
};

/** A prepared task's output: where its chunks go, and what it wrote once it ends. */
type Output = {
  /** The task's output ports. */
  ports: number;
  write(port: number, chunk: Uint8Array): Promise<void>;
  /** The task has written all of `port`. */
  closePort?(port: number): Promise<void>;
  /** The task finished: close what it writes to, and wait for what reads that. Resolves with what a sink wrote. */
  end(): Promise<SinkOutput | null>;
  fail(error: unknown): Promise<void>;
};

export function createInProcessRemote(options: InProcessOptions): InProcessRemote {
  const instances = new Map<number, Promise<PoolWasm>>();
  const instanceFor = (slot: number): Promise<PoolWasm> => {
    let instance = instances.get(slot);
    if (!instance) {
      instance = options.instance(slot);
      instances.set(slot, instance);
    }
    return instance;
  };
  /** Prepared tasks by id; a scan's edge waits here for its consumer, as an RPC waits for its object. */
  const prepared = new Map<number, Deferred<PreparedTask>>();
  const preparedTask = (taskId: number) => {
    let entry = prepared.get(taskId);
    if (!entry) {
      entry = deferred<PreparedTask>();
      prepared.set(taskId, entry);
    }
    return entry;
  };
  const acceptEdge = async (taskId: number, input: number, stream: ReadableStream<Uint8Array>) => {
    const consumer = await preparedTask(taskId).promise;
    await consumer.accept(input, stream);
  };
  const sendEdge = options.sendEdge ?? ((to, input, stream) => acceptEdge(to.taskId, input, stream));
  /** Scans asked for and not yet settled, by task id: `abortTask` stops them. */
  const scans = new Map<number, AbortController>();
  const taskPipes = createSharedBytePool(TASK_PIPES_BUDGET_BYTES);
  const pipeBytes = options.taskPipeBytes ?? TASK_PIPE_BYTES;
  const yieldNow = options.yieldToEventLoop ?? (() => new Promise<void>((resolve) => setTimeout(resolve, 0)));
  const openSink = options.openSink ?? (() => bytesSink());
  const spillHost = (task: RunnableTask) => {
    const spill = options.spill?.(task);
    return spill ? { spillR2Bucket: spill.bucket, spillKeyPrefix: spill.keyPrefix } : {};
  };

  const pipeTo = (owner: string) => {
    const pipe = createBoundedBytePipe({ maxBufferedBytes: pipeBytes, pool: taskPipes, owner });
    const writer = pipe.writable.getWriter();
    void writer.closed.catch(() => undefined);
    return { pipe, writer };
  };

  const streamOutput = (task: RunnableTask, attach: (body: ReadableStream<Uint8Array>) => void): Output => {
    const { pipe, writer } = pipeTo(`task-${task.taskId}`);
    attach(pipe.readable);
    return {
      ports: 1,
      write: (_port, chunk) => writer.write(chunk),
      end: async () => {
        await writer.close();
        return null;
      },
      fail: async (error) => pipe.abort(error),
    };
  };

  /** A task's output into a sink (`task-export.ts`), through its shard export when it has one. */
  const sinkOutput = (sink: TaskSink, through?: { program: Uint8Array; owner: string; wasm: PoolWasm }): Output => {
    const exported = startTaskExport(
      sink,
      through && {
        wasm: through.wasm,
        program: through.program,
        pipe: { maxBufferedBytes: pipeBytes, pool: taskPipes, owner: through.owner },
        yieldNow,
      },
    );
    return {
      ports: 1,
      write: exported.write,
      // An end that fails stops the export and aborts the sink, as a failed task does.
      end: () =>
        exported.end().catch(async (error: unknown) => {
          await exported.fail(error);
          throw error;
        }),
      fail: exported.fail,
    };
  };

  /** The pipes of a task's edges, each accepted by its consumer, as input `input`, once it is prepared. */
  const edgesTo = (task: RunnableTask, input: number, destinations: readonly EdgeDestination[], abort: AbortController): ScanEdges =>
    createScanEdges(`task-${task.taskId}`, abort, async (partition, stream) => {
      const destination = destinations.find((item) => item.partition === partition);
      if (!destination) throw new WcolError("bug", `task ${task.taskId} has no destination for partition ${partition}`);
      await untilAborted(sendEdge(destination, input, stream), abort.signal);
    });

  const edgesOutput = (task: RunnableTask, { input, destinations }: Extract<TaskOutput, { kind: "edges" }>): Output => {
    const abort = new AbortController();
    const edges = edgesTo(task, input, destinations, abort);
    return {
      ports: portCount(destinations),
      write: edges.write,
      closePort: edges.close,
      end: async () => {
        await edges.settled();
        return null;
      },
      fail: async (error) => abort.abort(error),
    };
  };

  const outputFor = (task: RunnableTask, output: TaskOutput, wasm: PoolWasm): Output => {
    switch (output.kind) {
      case "stream":
        return streamOutput(task, output.attach);
      case "edges":
        return edgesOutput(task, output);
      case "sink":
        return sinkOutput(openSink(task));
      case "export":
        return sinkOutput(openSink({ taskId: output.taskId, slot: task.slot, kind: "shard_export", program: output.program }), {
          program: output.program,
          owner: `task-${task.taskId}-export`,
          wasm,
        });
    }
  };

  const report = (task: RunnableTask, wasm: PoolWasm, stats: { outputBytes: number; spillRuns: number }, scanIndex?: number) => {
    options.onProgress?.({
      taskId: task.taskId,
      ...(scanIndex === undefined ? {} : { scanIndex }),
      wasmMemoryBytes: wasm.memory.buffer.byteLength,
      outputBytes: stats.outputBytes,
      spillRuns: stats.spillRuns,
    });
  };

  const prepareTask = async (task: RunnableTask, inputs: number, output: TaskOutput): Promise<PreparedTask> => {
    const ready = preparedTask(task.taskId);
    try {
      const wasm = await instanceFor(task.slot);
      const latch = createPoolInputLatch(inputs);
      const out = outputFor(task, output, wasm);
      const running = runStreamPool({
        wasm,
        plan: task.program,
        layout: { inputs, outputs: out.ports },
        inputLatch: latch,
        readAt: options.readAt,
        rowMemoryBytes: options.rowMemoryBytes,
        host: { writePort: out.write, closePort: out.closePort, yield: yieldNow, ...spillHost(task) },
        onProgress: (info) => report(task, wasm, info),
      }).then(
        (stats) => {
          report(task, wasm, stats);
          return out.end();
        },
        async (error: unknown) => {
          // A pool that never opened leaves the streams accepted for it to be cancelled here.
          latch.abort(error);
          await out.fail(error);
          throw error;
        },
      );
      running.catch(() => undefined);
      const handle: PreparedTask = {
        accept: async (input, stream) => latch.accept(input, stream),
        completeInput: async (input) => latch.complete(input),
        seal: async () => {
          latch.seal();
          return running;
        },
        abort: async (error) => {
          latch.abort(error);
          await out.fail(error);
          await running.catch(() => undefined);
        },
        failure: running.then(() => null, (error: unknown) => ({ error })),
        invokedSlots: [task.slot],
      };
      ready.resolve(handle);
      return handle;
    } catch (error) {
      ready.reject(error);
      throw error;
    }
  };

  const scanToSink = async (task: RunnableTask, scanIndex: number, wasm: PoolWasm, readAt: SourceReadAt, signal: AbortSignal): Promise<ScanResult> => {
    const sink = openSink(task);
    try {
      const stats = await runStreamPool({
        signal,
        wasm,
        plan: task.program,
        layout: { inputs: 0, outputs: 1 },
        readAt,
        host: { writePort: sink.writePort, yield: yieldNow, ...spillHost(task) },
      });
      report(task, wasm, stats, scanIndex);
      return { kind: "sink", output: await sink.finish(), invokedSlots: [task.slot] };
    } catch (error) {
      await sink.abort(error);
      throw error;
    }
  };

  const scanToEdges = async (
    task: RunnableTask,
    scanIndex: number,
    destinations: readonly EdgeDestination[],
    wasm: PoolWasm,
    readAt: SourceReadAt,
    abort: AbortController,
  ): Promise<ScanResult> => {
    const edges = edgesTo(task, scanIndex, destinations, abort);
    const stats = await runScanStreamPool({
      signal: abort.signal,
      wasm,
      program: task.program,
      partitionCount: portCount(destinations),
      readAt,
      yieldToEventLoop: yieldNow,
      onPartitionStream: edges.open,
    }).catch((error: unknown) => {
      abort.abort(error);
      throw error;
    });
    await edges.settled();
    report(task, wasm, { outputBytes: stats.profile.outputBytes, spillRuns: 0 }, scanIndex);
    return { kind: "edges", openedPartitions: edges.opened(), sentBytes: stats.profile.outputBytes, invokedSlots: [task.slot] };
  };

  const runScan = async (task: RunnableTask, scanIndex: number, output: ScanOutput, open: <T>(work: () => Promise<T>) => Promise<T>): Promise<ScanResult> => {
    // In `scans` from before it waits to open until it settles: `abortTask` stops it wherever it is.
    const abort = new AbortController();
    scans.set(task.taskId, abort);
    try {
      // Opening a scan here is taking its slot's instance; it then runs outside the opening limit.
      // A scan stopped while it waited for its turn takes no instance when the turn comes.
      const opening = open(async () => {
        abort.signal.throwIfAborted();
        return instanceFor(task.slot);
      });
      const wasm = await untilAborted(opening, abort.signal);
      const readAt = claimingReadAt(options.readAt, () => options.nextUnit(task.taskId));
      return output.kind === "sink"
        ? await scanToSink(task, scanIndex, wasm, readAt, abort.signal)
        : await scanToEdges(task, scanIndex, output.destinations, wasm, readAt, abort);
    } finally {
      scans.delete(task.taskId);
    }
  };

  return {
    prepareTask,
    runScan,
    abortTask: async (task, error) => {
      scans.get(task.taskId)?.abort(error);
    },
    acceptEdge,
    peakPipeBytes: () => taskPipes.peakUsed,
  };
}
