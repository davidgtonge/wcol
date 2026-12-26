/**
 * One thread of a query: a Web Worker that runs the tasks of the plan's slots given to it, on the
 * in-process adapter. It claims its scans' units through the query worker, and reads the query's
 * sources through it too, but a file itself: a browser gives several workers more of a file a
 * second than one. It sends edges to the other threads itself, and spills to a file of its own.
 */

import { bytesSink, createInProcessRemote, type InProcessRemote } from "../runtime/coordinator/in-process.ts";
import { QUERY_SOURCE } from "../runtime/coordinator/job-flow.ts";
import type { EdgeDestination, PreparedTask, RunnableTask, ScanOutput, ScanResult, SinkOutput, TaskOutput } from "../runtime/coordinator/run-graph.ts";
import { errorReceipt, messageOf, receiptError, WcolError, type ErrorReceipt } from "../runtime/error-class.ts";
import { instantiateWasm } from "../runtime/host/wasm.ts";
import { connect, givenBytes, moved, type Caller, type Moved, type Port } from "./calls.ts";
import type { TaskMemory } from "./profile.ts";
import { blobSource, counted } from "./source.ts";
import { querySpill, type SpillFile } from "./spill.ts";
import { threadOf, type QueryMethods, type ThreadIo } from "./threads.ts";

/** A prepared task's output, as it crosses to its thread: a stream comes back with the task. */
export type ThreadOutput = Exclude<TaskOutput, { kind: "stream" }> | { kind: "stream" };

type Edge = { taskId: number; input: number; stream: ReadableStream<Uint8Array> };
type PeerMethods = { accept(edge: Edge): Promise<{ value: undefined; transfer: Transferable[] }> };

const nothing = () => moved(undefined);

/**
 * An edge as another thread sent it. A failure crosses with a stream as a copy, without its
 * class or mark, and whatever cut the edge is its sender's failure, which the sender's thread
 * reports itself, class and all: to the task that reads the edge here it only follows that one.
 */
function fromPeer(stream: ReadableStream<Uint8Array>): ReadableStream<Uint8Array> {
  const reader = stream.getReader();
  return new ReadableStream<Uint8Array>(
    {
      async pull(controller) {
        const next = await reader.read().catch((error: unknown) => {
          throw new WcolError("retryable", messageOf(error), { cause: error, secondary: true });
        });
        if (next.done) controller.close();
        else controller.enqueue(next.value);
      },
      cancel: (reason) => reader.cancel(reason),
    },
    // Read only what the task asks for: the sender's pipe bounds what waits.
    { highWaterMark: 0 },
  );
}

/** What a sink here wrote, given to the query worker, which holds it from then on: no copy stays here. */
export function movedSink(output: SinkOutput): Moved<SinkOutput> {
  if (output.kind !== "bytes") return moved(output);
  const { value: bytes, transfer } = givenBytes(output.bytes);
  return moved({ kind: "bytes", bytes }, ...transfer);
}

function movedScan(ran: ScanResult): Moved<ScanResult> {
  if (ran.kind !== "sink") return moved(ran);
  const { value: output, transfer } = movedSink(ran.output);
  return moved({ ...ran, output }, ...transfer);
}

/** A graph as this thread runs its part of it. */
type Running = { remote: InProcessRemote; prepared: Map<number, PreparedTask> };

export type ThreadMethods = ReturnType<typeof threadMethods>;

/** Run a thread of the query worker at the other end of `port`. */
export function runThread(port: Port, openSpill: () => Promise<SpillFile>, yieldNow: () => Promise<void>): void {
  const query: Caller<QueryMethods> = connect<QueryMethods>(port, threadMethods((...call) => query(...call), openSpill, yieldNow));
}

function threadMethods(query: Caller<QueryMethods>, openSpill: () => Promise<SpillFile>, yieldNow: () => Promise<void>) {
  const spill = querySpill(openSpill);
  /** The other threads, by index; none at this one's own. */
  let peers: (Caller<PeerMethods> | undefined)[] = [];
  let file: ReturnType<typeof counted> | undefined;
  let graphs = 0;
  let current: Running | undefined;
  const running = (): Running => {
    if (!current) throw new WcolError("bug", "the thread has no graph");
    return current;
  };
  const taskOf = (taskId: number): PreparedTask => {
    const task = running().prepared.get(taskId);
    if (!task) throw new WcolError("bug", `the thread has no task ${taskId}`);
    return task;
  };
  const accept = async ({ taskId, input, stream }: Edge) => {
    await running().remote.acceptEdge(taskId, input, stream);
    return nothing();
  };
  const sendEdge = async ({ taskId, slot }: EdgeDestination, input: number, stream: ReadableStream<Uint8Array>) => {
    const peer = peers[threadOf(slot, peers.length)];
    await (peer ? peer("accept", { taskId, input, stream }, [stream]) : accept({ taskId, input, stream }));
  };
  return {
    /** Port `i` leads to thread `i`, null at this one's own index; `blob` is the query's source, if a file. */
    connect: async ({ ports, file: blob }: { ports: readonly (MessagePort | null)[]; file?: Blob }) => {
      file = blob && counted(blobSource(blob));
      peers = ports.map((port) => (port ? connect<PeerMethods>(port, { accept: (edge: Edge) => accept({ ...edge, stream: fromPeer(edge.stream) }) }) : undefined));
      for (const port of ports) port?.start();
      return nothing();
    },
    /** Take up the query's next graph, on fresh instances of `module`. */
    begin: async ({ module, memory }: { module: WebAssembly.Module; memory: TaskMemory }) => {
      const graphId = graphs++;
      const memories: WebAssembly.Memory[] = [];
      /** What the graph's sinks here wrote, held until the query worker takes it. */
      let sinkBytes = 0;
      let reported = 0;
      const remote = createInProcessRemote({
        instance: async () => {
          const instance = await instantiateWasm(module);
          memories.push(instance.memory);
          return instance;
        },
        readAt: (source, offset, length) => (file && source === QUERY_SOURCE ? file.read(offset, length) : query("read", { source, offset, length })),
        nextUnit: (taskId) => query("nextUnit", taskId),
        openSink: () => bytesSink((bytes) => (sinkBytes += bytes)),
        spill: (task) => ({ bucket: spill.bucket, keyPrefix: `g${graphId}/t${task.taskId}/` }),
        ...memory,
        yieldToEventLoop: async () => {
          const held = memories.reduce((sum, { buffer }) => sum + buffer.byteLength, sinkBytes);
          if (held !== reported) await query("memory", (reported = held));
          await yieldNow();
        },
        sendEdge,
      });
      current = { remote, prepared: new Map() };
      return nothing();
    },
    prepare: async ({ task, inputs, output }: { task: RunnableTask; inputs: number; output: ThreadOutput }) => {
      const { remote, prepared } = running();
      let body: ReadableStream<Uint8Array> | undefined;
      const handle = await remote.prepareTask(task, inputs, output.kind === "stream" ? { kind: "stream", attach: (stream) => (body = stream) } : output);
      prepared.set(task.taskId, handle);
      return moved({ invokedSlots: handle.invokedSlots, body }, ...(body ? [body] : []));
    },
    /** Answered once the task ends; fails as the task did. */
    ended: async (taskId: number) => {
      const failed = await taskOf(taskId).failure;
      if (failed) throw failed.error;
      return nothing();
    },
    completeInput: async ({ taskId, input }: { taskId: number; input: number }) => {
      await taskOf(taskId).completeInput(input);
      return nothing();
    },
    seal: async (taskId: number) => {
      const output = await taskOf(taskId).seal();
      return output ? movedSink(output) : moved(null);
    },
    /** Answers with the failure the task had first, if any. */
    abort: async ({ taskId, reason }: { taskId: number; reason: ErrorReceipt }) => {
      const own = await taskOf(taskId).abort(receiptError(reason));
      return moved(own ? errorReceipt(own) : null);
    },
    scan: async ({ task, scanIndex, output }: { task: RunnableTask; scanIndex: number; output: ScanOutput }) =>
      movedScan(await running().remote.runScan(task, scanIndex, output, (open) => open())),
    abortScan: async ({ task, reason }: { task: RunnableTask; reason: ErrorReceipt }) => {
      await running().remote.abortTask?.(task, receiptError(reason));
      return nothing();
    },
    /** Let go of the graph, which has run: its instances and tasks are held no longer. */
    release: async () => {
      current = undefined;
      return nothing();
    },
    /** Delete what the thread spilled; answers with what it read and wrote. */
    end: async () => {
      await spill.end();
      return moved<ThreadIo>({ reads: file?.reads() ?? 0, bytesRead: file?.bytes() ?? 0, spilledBytes: spill.bytesWritten() });
    },
  };
}
