/**
 * How a browser plans and admits a query: plan data and pure decisions, no I/O, so Node runs
 * the same rules (`scripts/clickbench-browser.ts`). A query on one thread runs in one Web
 * Worker, planned on one node: one scan beside its root, its groups held in memory (a late read's
 * read-back puts each scan of the rows it picked on a slot of its own). With more it is planned on
 * a node for each, and each runs in a worker of its own (`threads.ts`). Groups and rows past their share
 * of the budget spill to the browser's private storage (`spill.ts`); a query that outgrows its
 * budget all the same is stopped as it does (`runBrowserQuery`).
 */

import type { InProcessOptions } from "../runtime/coordinator/in-process.ts";
import type { QueryPlan } from "../runtime/coordinator/job-flow.ts";
import type { JobPlan, JobPlanRequest } from "../runtime/coordinator/plan-dispatch.ts";
import type { TaskKind } from "../runtime/execution-graph.ts";
import { WcolError } from "../runtime/error-class.ts";

const MIB = 1024 * 1024;
const GIB = 1024 * MIB;

/** A query's memory unless the page sets it. */
const DEFAULT_MEMORY_BYTES = 1 * GIB;
/** Below this the planner's tables and a scan's reads leave no room for groups. */
const MIN_MEMORY_BYTES = 64 * MIB;
/** A Wasm32 instance's address space. */
const MAX_MEMORY_BYTES = 4 * GIB;

/** The most threads a query may ask for. */
const MAX_THREADS = 8;
/** The most it gets unasked: on full hits eight ran some queries faster than four, and some slower. */
const DEFAULT_MAX_THREADS = 4;
/** What a thread holds at the group share below: about 70 MiB of a scan, and a reducer's groups. */
const THREAD_MEMORY_BYTES = 256 * MIB;

export type BrowserProfile = {
  /** The Wasm memory a query's execution may use. */
  memoryBytes: number;
  /** Rows a JSON answer prints. */
  rowCap: number;
  /** Web Workers the query's scans and reducers share; at one, the query worker runs it all. */
  threads: number;
};

export function browserProfile(options: Partial<BrowserProfile> = {}): BrowserProfile {
  const memoryBytes = options.memoryBytes ?? DEFAULT_MEMORY_BYTES;
  if (!Number.isFinite(memoryBytes) || memoryBytes < MIN_MEMORY_BYTES || memoryBytes > MAX_MEMORY_BYTES) {
    throw new WcolError("bad_input", `memory budget must be ${mib(MIN_MEMORY_BYTES)} to ${mib(MAX_MEMORY_BYTES)}, not ${mib(memoryBytes)}`);
  }
  const rowCap = options.rowCap ?? 10_000;
  if (!Number.isInteger(rowCap) || rowCap < 1) throw new WcolError("bad_input", `row cap must be a positive integer, not ${rowCap}`);
  const threads = options.threads ?? 1;
  if (!Number.isInteger(threads) || threads < 1 || threads > MAX_THREADS) throw new WcolError("bad_input", `threads must be 1 to ${MAX_THREADS}, not ${threads}`);
  return { memoryBytes: Math.floor(memoryBytes), rowCap, threads };
}

/** The threads a query gets unasked, on a machine of `cores`: a power of two, as its reducers are. */
export function defaultThreads(cores: number | undefined, memoryBytes = DEFAULT_MEMORY_BYTES): number {
  const most = Math.min(cores ?? 1, memoryBytes / THREAD_MEMORY_BYTES, DEFAULT_MAX_THREADS);
  return most < 2 ? 1 : 2 ** Math.floor(Math.log2(most));
}

/** One reducer a thread, or the next power of two, as the planner takes them. */
function reducersFor({ threads }: BrowserProfile): number {
  return 2 ** Math.ceil(Math.log2(threads));
}

/**
 * The group state a reducer may hold: half the budget between them all, as the scan beside each
 * keeps a table of its own, and its reads and the frames between them need the rest. With threads
 * a quarter: each has a scan's fixed memory, and a reducer that rebuilds the groups it spilled
 * doubles its table past its share (96 MiB grew to 215 on Q33, 64 to 95).
 */
function groupBytesFor(profile: BrowserProfile): number {
  const share = profile.threads === 1 ? 2 : 4;
  return Math.floor(profile.memoryBytes / share / reducersFor(profile));
}

/** What the tasks of a graph may each hold, on every thread alike. */
export type TaskMemory = Required<Pick<InProcessOptions, "rowMemoryBytes" | "budgetShare">>;

/**
 * The rows a task that joins, or computes a window, holds before it spills them, and how many
 * tasks share what `groupBytesFor` gives one: `COUNT(DISTINCT)`s of several columns have reducers
 * each, all in the query's one budget. A share makes a reducer spill sooner, so where nothing can
 * be spilled there is none: it would only refuse groups the budget has room for.
 */
export function taskMemoryFor(profile: BrowserProfile, tasks: readonly { kind: TaskKind }[], canSpill: boolean): TaskMemory {
  const reducers = tasks.filter(({ kind }) => kind === "reducer").length;
  return {
    rowMemoryBytes: Math.floor(profile.memoryBytes / 4 / reducersFor(profile)),
    budgetShare: canSpill ? Math.max(1, Math.ceil(reducers / reducersFor(profile))) : 1,
  };
}

/** Bytes a JSON answer may take: a quarter of the budget, as it is built in Wasm memory. */
export function resultBytesFor(profile: BrowserProfile): number {
  return Math.floor(profile.memoryBytes / 4);
}

/** Where the query's one table is: a file the page holds, or an http(s) URL. */
export type TableLocation = { kind: "file"; name: string } | { kind: "url"; url: string };

/**
 * The planner request for `sql` over `table`: a scan node and a hash reducer for each thread. On
 * one, that is the gather plan, its scan beside its root on the coordinator's slot. Its SQL reads
 * the clock as `nowMs`.
 */
export function planRequestFor(profile: BrowserProfile, sql: string, table: string, location: TableLocation, nowMs: number): Omit<JobPlanRequest, "footers"> {
  // The planner reads only the footer handed to it; a file's "bucket" names nothing it opens.
  const source = location.kind === "url" ? { key: location.url } : { bucket: "browser", key: location.name };
  return {
    body: JSON.stringify({
      sources: { [table]: source },
      sql,
      output: { format: "json", rowCap: profile.rowCap },
      targetGroupBytes: groupBytesFor(profile),
      now: nowMs * 1000,
    }),
    maxNodes: profile.threads,
    hashReducers: reducersFor(profile),
  };
}

/** The plan as the browser runs it, or why it does not. */
export function admit(plan: JobPlan): QueryPlan {
  switch (plan.kind) {
    case "model":
      throw new WcolError("refused", "CREATE MODEL does not run in the browser: it needs nodes that keep the training rows between rounds");
    case "parquet":
      throw new WcolError("refused", "Parquet output does not run in the browser: ask for JSON rows");
    case "json":
      break;
  }
  return plan;
}

function mib(bytes: number): string {
  return `${Math.round(bytes / MIB)} MiB`;
}
