/**
 * One thread of a query: a Web Worker that runs the tasks of the plan's slots given to it, on the
 * in-process adapter. It reads the query's sources and claims its scans' units through the query
 * worker, sends edges to the other threads itself, and spills to a file of its own.
 */

import { bytesSink, createInProcessRemote, type InProcessRemote } from "../runtime/coordinator/in-process.ts";
import type { EdgeDestination, PreparedTask, RunnableTask, ScanOutput, ScanResult, SinkOutput } from "../runtime/coordinator/run-graph.ts";
import { instantiateWasm } from "../runtime/host/wasm.ts";
import { connect, moved, type Caller } from "./calls.ts";
import { openSpillFile, querySpill } from "./spill.ts";
import type { QueryMethods } from "./threads.ts";
import { messageYield } from "./yield.ts";

/** A prepared task's output, as it crosses to a thread: a stream comes back with the task. */
export type ThreadOutput = { kind: "stream" } | { kind: "edges"; input: number; destinations: readonly EdgeDestination[] } | { kind: "sink" } | { kind: "export"; taskId: number; program: Uint8Array };

type PeerMethods = { accept(edge: { taskId: number; input: number; stream: ReadableStream<Uint8Array> }): ReturnType<typeof nothing> };

const nothing = async () => moved(undefined);
const yieldNow = messageYield();

let remote: InProcessRemote | undefined;
const running = (): InProcessRemote => {
  if (!remote) throw new Error("the thread has no graph");
  return remote;
};
const prepared = new Map<number, PreparedTask>();
const taskOf = (taskId: number): PreparedTask => {
  const task = prepared.get(taskId);
  if (!task) throw new Error(`the thread has no task ${taskId}`);
  return task;
};
const peers: (Caller<PeerMethods> | undefined)[] = [];
const spill = querySpill(openSpillFile);
let graphs = 0;

const peerMethods: PeerMethods = {
  accept: async ({ taskId, input, stream }) => {
    await running().acceptEdge(taskId, input, stream);
    return nothing();
  },
};

const methods = {
  /** Port `i` leads to thread `i`; this thread has none to itself. */
  connect: async (ports: (MessagePort | null)[]) => {
    for (const port of ports) {
      peers.push(port ? connect<PeerMethods>(port, peerMethods) : undefined);
      port?.start();
    }
    return nothing();
  },
  /** Take up a new graph, on fresh instances of `module`. */
  begin: async ({ module, rowMemoryBytes }: { module: WebAssembly.Module; rowMemoryBytes: number }) => {
    const graphId = graphs++;
    const instances: { memory: WebAssembly.Memory }[] = [];
    let reported = 0;
    prepared.clear();
    remote = createInProcessRemote({
      instance: async () => {
        const instance = await instantiateWasm(module);
        instances.push(instance);
        return instance;
      },
      readAt: (source, offset, length) => query("read", { source, offset, length }),
      nextUnit: (taskId) => query("nextUnit", taskId),
      openSink: () => bytesSink(),
      spill: (task) => ({ bucket: spill.bucket, keyPrefix: `g${graphId}/t${task.taskId}/` }),
      rowMemoryBytes,
      yieldToEventLoop: async () => {
        const used = instances.reduce((sum, { memory }) => sum + memory.buffer.byteLength, 0);
        if (used !== reported) await query("memory", (reported = used));
        await yieldNow();
      },
      sendEdge: async ({ taskId, slot }, input, stream) => {
        const peer = peers[slot % peers.length];
        if (peer) await peer("accept", { taskId, input, stream }, [stream]);
        else await running().acceptEdge(taskId, input, stream);
      },
    });
    return nothing();
  },
  prepare: async ({ task, inputs, output }: { task: RunnableTask; inputs: number; output: ThreadOutput }) => {
    let body: ReadableStream<Uint8Array> | undefined;
    const handle = await running().prepareTask(task, inputs, output.kind === "stream" ? { kind: "stream", attach: (stream) => (body = stream) } : output);
    prepared.set(task.taskId, handle);
    return moved({ invokedSlots: handle.invokedSlots, body }, ...(body ? [body] : []));
  },
  failure: async (taskId: number) => moved(await taskOf(taskId).failure),
  completeInput: async ({ taskId, input }: { taskId: number; input: number }) => {
    await taskOf(taskId).completeInput(input);
    return nothing();
  },
  seal: async (taskId: number) => moved<SinkOutput | null>(await taskOf(taskId).seal()),
  abort: async ({ taskId, error }: { taskId: number; error: unknown }) => moved(await taskOf(taskId).abort(error)),
  scan: async ({ task, scanIndex, output }: { task: RunnableTask; scanIndex: number; output: ScanOutput }) =>
    moved<ScanResult>(await running().runScan(task, scanIndex, output, (open) => open())),
  abortScan: async ({ task, error }: { task: RunnableTask; error: unknown }) => {
    await running().abortTask?.(task, error);
    return nothing();
  },
  /** Delete what the thread spilled; the bytes it wrote. */
  end: async () => {
    await spill.end();
    return moved(spill.bytesWritten());
  },
};
export type ThreadMethods = typeof methods;

const query = connect<QueryMethods>(self as unknown as MessagePort, methods);
