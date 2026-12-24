/**
 * A query's threads: Web Workers that run every task the plan puts on a node's slot, slot `s` on
 * thread `s % count`. The query worker keeps the coordinator's tasks, the reads and the units the
 * scans claim.
 */

import type { GraphRemote, PreparedTask } from "../runtime/coordinator/run-graph.ts";
import { connect, moved, movedBytes, type Caller } from "./calls.ts";
import type { ThreadMethods, ThreadOutput } from "./thread.ts";

/** What a thread asks of the query worker. */
export type ThreadHost = {
  read(source: number, offset: number, length: number): Promise<Uint8Array>;
  nextUnit(taskId: number): number | null;
  /** The Wasm memory thread `thread` holds now. */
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

export type QueryThreads = {
  /** The adapter of one graph: its tasks run on fresh instances of the module. */
  graph(host: ThreadHost, rowMemoryBytes: number): Promise<GraphRemote>;
  /** Delete the threads' spill files and stop them; the bytes they spilled. */
  end(): Promise<number>;
};

export async function startThreads(count: number, module: WebAssembly.Module): Promise<QueryThreads> {
  let current: ThreadHost | undefined;
  const host = () => {
    if (!current) throw new Error("a thread asked for work before a graph began");
    return current;
  };
  const workers = Array.from({ length: count }, () => new Worker(new URL("./thread.js", import.meta.url), { type: "module" }));
  let failed!: (error: Error) => void;
  /** Rejects if a thread's script fails: its calls are never answered. */
  const broken = new Promise<never>((_resolve, reject) => (failed = reject));
  broken.catch(() => undefined);
  const threads = workers.map((worker, thread) => {
    worker.addEventListener("error", (event) => failed(new Error(`query thread failed: ${event.message || "it did not load"}`)));
    const call = connect<ThreadMethods>(worker, queryMethods(thread, host));
    return ((method, args, transfer) => Promise.race([call(method, args, transfer), broken])) as Caller<ThreadMethods>;
  });
  const ports: (MessagePort | null)[][] = workers.map(() => workers.map(() => null));
  for (let a = 0; a < count; a++) {
    for (let b = a + 1; b < count; b++) {
      const { port1, port2 } = new MessageChannel();
      ports[a]![b] = port1;
      ports[b]![a] = port2;
    }
  }
  await Promise.all(threads.map((thread, i) => thread("connect", ports[i]!, ports[i]!.filter((port) => port !== null))));
  const of = (task: { slot: number }): Caller<ThreadMethods> => threads[task.slot % count]!;

  const remote: GraphRemote = {
    prepareTask: async (task, inputs, output) => {
      const thread = of(task);
      const { taskId } = task;
      const crossing: ThreadOutput = output.kind === "stream" ? { kind: "stream" } : output;
      const { invokedSlots, body } = await thread("prepare", { task, inputs, output: crossing });
      if (output.kind === "stream" && body) output.attach(body);
      const handle: PreparedTask = {
        accept: async () => {
          throw new Error(`task ${taskId} takes its edges on its own thread`);
        },
        completeInput: async (input) => void (await thread("completeInput", { taskId, input })),
        seal: () => thread("seal", taskId),
        abort: (error) => thread("abort", { taskId, error }),
        failure: thread("failure", taskId).catch((error: unknown) => ({ error })),
        invokedSlots,
      };
      return handle;
    },
    runScan: async (task, scanIndex, output, open) => {
      // Its instance opens on its thread; the limit bounds only how many start at once.
      await open(async () => undefined);
      return of(task)("scan", { task, scanIndex, output });
    },
    abortTask: async (task, error) => void (await of(task)("abortScan", { task, error })),
  };
  return {
    graph: async (next, rowMemoryBytes) => {
      current = next;
      await Promise.all(threads.map((thread) => thread("begin", { module, rowMemoryBytes })));
      return remote;
    },
    end: async () => {
      try {
        const spilled = await Promise.all(threads.map((thread) => thread("end", undefined as never)));
        return spilled.reduce((sum, bytes) => sum + bytes, 0);
      } finally {
        for (const worker of workers) worker.terminate();
      }
    },
  };
}
