/**
 * One query as a browser runs it, wherever its Wasm comes from: planned with the browser
 * profile, admitted, then run by the shared job flow on the in-process adapter. No recovery:
 * a failure ends the query with its error.
 */

import { COORDINATOR_SLOT } from "../runtime/execution-graph.ts";
import { runQuery, type QueryHost, type QuerySource } from "../runtime/coordinator/job-flow.ts";
import type { GraphPlan } from "../runtime/coordinator/job-replay.ts";
import { bytesSink, runInProcess } from "../runtime/coordinator/in-process.ts";
import type { WcolStreamWasm } from "../runtime/host/wasm-stream.ts";
import { admit, planRequestFor, resultBytesFor, rowBytesFor, type BrowserProfile, type TableLocation } from "./profile.ts";
import { querySpill, type SpillFile } from "./spill.ts";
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

/** `source`, counting its reads. */
function counted(source: QuerySource): QuerySource & { reads(): number; bytes(): number } {
  let reads = 0;
  let bytes = 0;
  return {
    size: source.size,
    version: source.version,
    read: async (offset, length) => {
      const out = await source.read(offset, length);
      reads += 1;
      bytes += out.byteLength;
      return out;
    },
    reads: () => reads,
    bytes: () => bytes,
  };
}

/**
 * Run `request` over `source`, its footer from `footer`; resolves with the answer's JSON text.
 * What does not fit in its memory goes to the file `openSpill` gives, deleted as the query ends.
 * `confirmDownload` is asked before each graph's first read of a URL, with the bytes its plan may
 * read of it, and ends the query if it says no.
 */
export async function runBrowserQuery(
  wasm: QueryWasm,
  profile: BrowserProfile,
  request: QueryRequest,
  source: QuerySource,
  footer: (source: QuerySource) => Promise<Uint8Array>,
  yieldNow: () => Promise<void>,
  openSpill: () => Promise<SpillFile>,
  confirmDownload: (bytes: number) => Promise<boolean> = async () => true,
): Promise<{ text: string; stats: QueryStats }> {
  const reader = counted(source);
  const spill = querySpill(openSpill);
  const coordinator = await wasm();
  let running: WcolStreamWasm[] = [coordinator];
  /** What the query's sinks wrote, which it holds until it ends: its steps' rows and tables, its answer's rows. */
  let heldBytes = 0;
  let peakMemoryBytes = 0;
  const measure = () => {
    const used = running.reduce((sum, instance) => sum + instance.memory.buffer.byteLength, heldBytes);
    peakMemoryBytes = Math.max(peakMemoryBytes, used);
    return used;
  };
  // Wasm memory only grows, and nothing caps it here: groups the planner could not count, a sort
  // or a top-k grow past its plan. Checked as the tasks yield, which they do every few steps.
  const guardedYield = async () => {
    if (measure() > profile.memoryBytes) {
      throw new WcolError("refused", 
        `the query was stopped: it needs more than its ${mib(profile.memoryBytes)} memory budget. ` +
          "Raise the budget, or group or sort fewer rows",
      );
    }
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
    run: (graph, sources) => {
      running = [coordinator];
      // A query's graphs number their tasks alike, and a task its runs.
      const graphId = graphs++;
      let confirmed: Promise<void> | undefined;
      // The coordinator slot's tasks run on the instance that planned the query, and every other
      // slot's on one of its own, for each graph.
      return runInProcess(graph, {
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
        rowMemoryBytes: rowBytesFor(profile),
        yieldToEventLoop: guardedYield,
        // The answering task takes its inputs in this thread, not over the network, and spills what
        // it cannot hold: `guardedYield` bounds its memory, whatever is sent to it.
        finalizerInputBytes: Infinity,
      });
    },
  };
  try {
    const ran = await runQuery(
      coordinator,
      planRequestFor(profile, request.sql, request.table, request.location),
      [reader],
      host,
      resultBytesFor(profile),
    );
    if (ran.answer.kind !== "json") throw new WcolError("bug", "the browser answers in JSON rows");
    measure();
    return {
      text: ran.answer.text,
      stats: { planMs: ran.planMs, runMs: ran.runMs - waitedMs, reads: reader.reads(), bytesRead: reader.bytes(), fileBytes: source.size, peakMemoryBytes, spilledBytes: spill.bytesWritten() },
    };
  } finally {
    await spill.end();
  }
}

function mib(bytes: number): string {
  return `${Math.round(bytes / (1024 * 1024))} MiB`;
}
