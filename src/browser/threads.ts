/**
 * A query's threads: Web Workers that run every task the plan puts on a node's slot, slot `s` on
 * thread `s % count`. The query worker keeps the coordinator's tasks, the units the scans claim,
 * the memory budget and the reads, but those of a file, which each thread reads itself.
 */

import { COORDINATOR_SLOT } from "../runtime/execution-graph.ts";
import type { GraphRemote } from "../runtime/coordinator/run-graph.ts";
import { errorReceipt, receiptError, WcolError } from "../runtime/error-class.ts";
import { connect, moved, movedBytes, type Caller, type Port } from "./calls.ts";
import type { ThreadMethods } from "./thread.ts";

/** What a graph's threads ask of the query worker. */
export type ThreadHost = {
  read(source: number, offset: number, length: number): Promise<Uint8Array>;
  nextUnit(taskId: number): number | null;
  /** Told what thread `thread` holds, its Wasm memory and its sinks' bytes, whenever it changes. */
  memory(thread: number, bytes: number): void;
};

export type QueryMethods = ReturnType<typeof queryMethods>;

function queryMethods(thread: number, host: () => ThreadHost) {
  return {
    read: async ({ source, offset, length }: { source: number; offset: number; length: number }) => movedBytes(await host().read(source, offset, length)),
    nextUnit: async (taskId: number) => moved(host().nextUnit(taskId)),
    memory: async (bytes: number) => {
      host().memory(thread, bytes);
      return moved(undefined);
    },
  };
}

/** A worker that runs `runThread`, `failed` told if its script fails. */
export type ThreadWorker = Port & { terminate(): void };
export type OpenThread = (failed: (error: Error) => void) => ThreadWorker;

/** What a thread read of the query's file itself, and spilled. */
export type ThreadIo = { reads: number; bytesRead: number; spilledBytes: number };

export type QueryThreads = {
  /** The adapter of the query's next graph, for its tasks off the coordinator. */
  graph(host: ThreadHost, rowMemoryBytes: number): Promise<GraphRemote>;
  /** Delete the threads' spill files, and stop them; resolves with what they did together. */
  end(): Promise<ThreadIo>;
};

/** Whether `tasks` need threads: some run off the coordinator's slot. */
export function needsThreads(tasks: readonly { slot: number }[]): boolean {
  return tasks.some((task) => task.slot !== COORDINATOR_SLOT);
}

/** Whether this browser can give a stream to another worker, as threads do with their edges. */
export function canRunThreads(): boolean {
  const stream = new ReadableStream();
  try {
    structuredClone(stream, { transfer: [stream] });
    return true;
  } catch {
    return false;
  }
}

/** Start `count` threads, connected to each other, which read the query's source themselves if it is `file`. */
export async function startThreads(count: number, module: WebAssembly.Module, open: OpenThread, file?: Blob): Promise<QueryThreads> {
  let current: ThreadHost | undefined;
  const host = (): ThreadHost => {
    if (!current) throw new WcolError("bug", "a thread asked for work before its graph began");
    return current;
  };
  let failed: (error: Error) => void = () => undefined;
  // A thread whose script fails answers no call: this fails them all.
  const broken = new Promise<never>((_resolve, reject) => (failed = reject));
  broken.catch(() => undefined);
  const threads = Array.from({ length: count }, (_, index) => {
    const worker = open(failed);
    const call = connect<ThreadMethods>(worker, queryMethods(index, host));
    const calling: Caller<ThreadMethods> = (method, args, transfer) => Promise.race([call(method, args, transfer), broken]);
    return { worker, call: calling, ports: Array.from({ length: count }, (): MessagePort | null => null) };
  });
  for (const [a, left] of threads.entries()) {
    for (const [b, right] of threads.entries()) {
      if (a >= b) continue;
      const { port1, port2 } = new MessageChannel();
      left.ports[b] = port1;
      right.ports[a] = port2;
    }
  }
  const of = ({ slot }: { slot: number }): Caller<ThreadMethods> => {
    const thread = threads[slot % count];
    if (!thread) throw new WcolError("bug", `slot ${slot} has no thread`);
    return thread.call;
  };
  const remote: GraphRemote = {
    prepareTask: async (task, inputs, output) => {
      const call = of(task);
      const { taskId } = task;
      const { invokedSlots, body } = await call("prepare", { task, inputs, output: output.kind === "stream" ? { kind: "stream" } : output });
      if (output.kind === "stream" && body) output.attach(body);
      return {
        accept: async () => {
          throw new WcolError("bug", `task ${taskId} takes its edges on its thread, from the threads that send them`);
        },
        completeInput: async (input) => call("completeInput", { taskId, input }),
        seal: () => call("seal", taskId),
        abort: async (error) => {
          const own = await call("abort", { taskId, reason: errorReceipt(error) });
          return own ? receiptError(own) : null;
        },
        failure: call("ended", taskId).then(() => null, (error: unknown) => ({ error })),
        invokedSlots,
      };
    },
    runScan: async (task, scanIndex, output, open) => {
      // Its instance opens on its thread: the runner's limit bounds only the start.
      await open(async () => undefined);
      return of(task)("scan", { task, scanIndex, output });
    },
    abortTask: (task, error) => of(task)("abortScan", { task, reason: errorReceipt(error) }),
  };
  const stop = () => {
    for (const { worker } of threads) worker.terminate();
  };
  try {
    await Promise.all(threads.map(({ call, ports }) => call("connect", { ports, file }, ports.filter((port) => port !== null))));
  } catch (error) {
    stop();
    throw error;
  }
  return {
    graph: async (next, rowMemoryBytes) => {
      current = next;
      await Promise.all(threads.map(({ call }) => call("begin", { module, rowMemoryBytes })));
      return remote;
    },
    end: async () => {
      try {
        const each = await Promise.all(threads.map(({ call }) => call("end", undefined)));
        const total = (of: (io: ThreadIo) => number) => each.reduce((sum, io) => sum + of(io), 0);
        return { reads: total((io) => io.reads), bytesRead: total((io) => io.bytesRead), spilledBytes: total((io) => io.spilledBytes) };
      } finally {
        stop();
      }
    },
  };
}
