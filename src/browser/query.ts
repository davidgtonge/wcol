/**
 * One query as a browser runs it, wherever its Wasm comes from: planned with the browser
 * profile, admitted, then run by the shared job flow on the in-process adapter. No recovery:
 * a failure ends the query with its error.
 */

import { COORDINATOR_SLOT } from "../runtime/execution-graph.ts";
import { runQuery, type QueryHost, type QuerySource } from "../runtime/coordinator/job-flow.ts";
import type { GraphPlan } from "../runtime/coordinator/job-replay.ts";
import { bytesSink, createInProcessRemote, type InProcessOptions } from "../runtime/coordinator/in-process.ts";
import { bySlot, runGraph } from "../runtime/coordinator/run-graph.ts";
import { localWork } from "../runtime/coordinator/unit-claims.ts";
import type { WcolStreamWasm } from "../runtime/host/wasm-stream.ts";
import { admit, browserProfile, planRequestFor, resultBytesFor, taskMemoryFor, type BrowserProfile, type TableLocation } from "./profile.ts";
import { counted } from "./source.ts";
import { noPrivateStorage, querySpill, type SpillFile } from "./spill.ts";
import { needsThreads, type QueryThreads } from "./threads.ts";
import { WcolError } from "../runtime/error-class.ts";

/**
 * A fresh instance of the coordinator module, compiled once by the caller: it runs every task a
 * node's does, so the browser downloads no other. A query never reuses an instance: linear memory
 * never shrinks, and an instance keeps a job's state after it.
 */
export type QueryWasm = () => Promise<WcolStreamWasm>;

export type QueryRequest = { sql: string; table: string; location: TableLocation };

export type QueryStats = {
  planMs: number;
  /** Running the graphs and printing the answer, without the wait for `confirmDownload`. */
  runMs: number;
  /** Range reads of the source, footers included, and their bytes. */
  reads: number;
  bytesRead: number;
  /** The size of the source. */
  fileBytes: number;
  /** The most Wasm memory the query's instances held together. */
  peakMemoryBytes: number;
  /** Bytes the query wrote to its spill file. */
  spilledBytes: number;
};

export type BrowserQuery = {
  wasm: QueryWasm;
  /** Its memory budget and row cap, or the profile's own (`browserProfile`). */
  limits?: Partial<Pick<BrowserProfile, "memoryBytes" | "rowCap">>;
  request: QueryRequest;
  source: QuerySource;
  footer: (source: QuerySource) => Promise<Uint8Array>;
  yieldNow: () => Promise<void>;
  /** The file for what does not fit in the query's memory, deleted as the query ends; null where there is nowhere for one. */
  openSpill: (() => Promise<SpillFile>) | null;
  /**
   * Asked before each graph's first read of a URL, with the bytes its plan may read of it; the
   * query ends if it says no. Not asked if left out.
   */
  confirmDownload?: (bytes: number) => Promise<boolean>;
  /** Its threads and what starts them, at the first graph that needs any; one thread if left out. */
  threads?: { count: number; start: () => Promise<QueryThreads> };
};

/** Run `request` over `source`, its footer from `footer`; resolves with the answer's JSON text. */
export async function runBrowserQuery(query: BrowserQuery): Promise<{ text: string; stats: QueryStats }> {
  const { wasm, request, source, footer, yieldNow, openSpill, confirmDownload = async () => true } = query;
  const profile = browserProfile({ ...query.limits, threads: query.threads?.count });
  const reader = counted(source);
  const spill = querySpill(openSpill ?? noPrivateStorage);
  const coordinator = await wasm();
  let running: WcolStreamWasm[] = [coordinator];
  /** What the query's sinks wrote, which it holds until it ends: its steps' rows and tables, its answer's rows. */
  let heldBytes = 0;
  let peakMemoryBytes = 0;
  /** What each thread last said it holds. */
  const threadBytes: number[] = [];
  let threads: QueryThreads | undefined;
  const measure = () => {
    const used = running.reduce((sum, instance) => sum + instance.memory.buffer.byteLength, threadBytes.reduce((sum, bytes) => sum + bytes, heldBytes));
    peakMemoryBytes = Math.max(peakMemoryBytes, used);
    return used;
  };
  // Wasm memory only grows, and nothing caps it here: groups the planner could not count, a sort
  // or a top-k grow past its plan. Checked as the tasks yield, which they do every few steps.
  const checkMemory = () => {
    if (measure() > profile.memoryBytes) {
      throw new WcolError("refused",
        `the query was stopped: it needs more than its ${mib(profile.memoryBytes)} memory budget. ` +
          "Raise the budget, or group or sort fewer rows",
      );
    }
  };
  const guardedYield = async () => {
    checkMemory();
    await yieldNow();
  };
  let waitedMs = 0;
  const confirm = async (graph: GraphPlan) => {
    if (request.location.kind !== "url") return;
    const asked = performance.now();
    const goOn = await confirmDownload(graph.tasks.reduce((bytes, task) => bytes + task.fetchedBytes, 0));
    waitedMs += performance.now() - asked;
    if (!goOn) throw new WcolError("refused", "the query was not run: its download was turned down");
  };
  let graphs = 0;
  const host: QueryHost = {
    footer,
    admit,
    run: async (graph, sources) => {
      running = [coordinator];
      // A query's graphs number their tasks alike, and a task its runs.
      const graphId = graphs++;
      let confirmed: Promise<void> | undefined;
      const nextUnit = localWork(graph.tasks);
      const memory = taskMemoryFor(profile, graph.tasks, openSpill !== null);
      // The coordinator slot's tasks run on the instance that planned the query, and every other
      // slot's on one of its own, for each graph.
      const options: InProcessOptions = {
        nextUnit,
        instance: async (slot) => {
          if (slot === COORDINATOR_SLOT) return coordinator;
          const instance = await wasm();
          running.push(instance);
          return instance;
        },
        readAt: async (source, offset, length) => {
          const read = sources[source];
          if (!read) throw new WcolError("bug", `ReadAt source ${source} out of range`);
          // Not a table one of its steps wrote, which is held here.
          if (read === reader) await (confirmed ??= confirm(graph));
          return read.read(offset, length);
        },
        openSink: () => bytesSink((bytes) => (heldBytes += bytes)),
        spill: (task) => ({ bucket: spill.bucket, keyPrefix: `g${graphId}/t${task.taskId}/` }),
        ...memory,
        yieldToEventLoop: guardedYield,
      };
      const here = createInProcessRemote(options);
      const plan = {
        plan: graph,
        // The answering task takes its inputs in this thread, not over the network, and spills what
        // it cannot hold: `guardedYield` bounds its memory, whatever is sent to it.
        finalizerInputBytes: Infinity,
      };
      if (!query.threads || profile.threads === 1 || !needsThreads(graph.tasks)) return runGraph({ ...plan, remote: here });
      const stopped = new AbortController();
      threads ??= await query.threads.start();
      const nodes = await threads.graph(
        {
          read: async (source, offset, length) => ({ bytes: await options.readAt(source, offset, length), fresh: sources[source]?.fresh === true }),
          nextUnit,
          memory: (thread, bytes) => {
            threadBytes[thread] = bytes;
            try {
              checkMemory();
            } catch (error) {
              stopped.abort(error);
            }
          },
        },
        memory,
      );
      const ran = await runGraph({ ...plan, remote: bySlot(here, nodes.remote), signal: stopped.signal });
      // Before the next graph, which may run here alone: nothing the threads held is left uncounted.
      await nodes.release();
      // Held here from now on; the sinks of tasks here counted theirs as they wrote.
      const onThreads = new Set(graph.tasks.filter((task) => task.slot !== COORDINATOR_SLOT).map((task) => task.id));
      for (const { taskId, output } of ran.sinks) if (onThreads.has(taskId) && output.kind === "bytes") heldBytes += output.bytes.byteLength;
      threadBytes.length = 0;
      return ran;
    },
  };
  try {
    const ran = await runQuery(
      coordinator,
      planRequestFor(profile, request.sql, request.table, request.location, Date.now()),
      [reader],
      host,
      resultBytesFor(profile),
    );
    if (ran.answer.kind !== "json") throw new WcolError("bug", "the browser answers in JSON rows");
    measure();
    const byThreads = (await threads?.end()) ?? { reads: 0, bytesRead: 0, spilledBytes: 0 };
    return {
      text: ran.answer.text,
      stats: { planMs: ran.planMs, runMs: ran.runMs - waitedMs, reads: reader.reads() + byThreads.reads, bytesRead: reader.bytes() + byThreads.bytesRead, fileBytes: source.size, peakMemoryBytes, spilledBytes: spill.bytesWritten() + byThreads.spilledBytes },
    };
  } catch (error) {
    // Not `end`: a thread that is stuck answers nothing, and the query's failure must not wait on it.
    threads?.stop();
    throw error;
  } finally {
    await spill.end();
  }
}

function mib(bytes: number): string {
  return `${Math.round(bytes / (1024 * 1024))} MiB`;
}
