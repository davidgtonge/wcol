/**
 * How a browser plans and admits a query: plan data and pure decisions, no I/O, so Node runs
 * the same rules (`scripts/clickbench-browser.ts`). A query runs in one Web Worker, planned on
 * one node: one scan beside its root, its groups held in memory (a late read's read-back puts
 * each scan of the rows it picked on a slot of its own). The browser does not spill: a query
 * whose groups are known to need more memory than they may have is refused before it runs, and
 * one that outgrows its budget is stopped as it does (`runBrowserQuery`).
 */

import type { QueryPlan } from "../runtime/coordinator/job-flow.ts";
import type { JobPlan, JobPlanRequest } from "../runtime/coordinator/plan-dispatch.ts";

const MIB = 1024 * 1024;
const GIB = 1024 * MIB;

/** A query's memory unless the page sets it. */
const DEFAULT_MEMORY_BYTES = 1 * GIB;
/** Below this the planner's tables and a scan's reads leave no room for groups. */
const MIN_MEMORY_BYTES = 64 * MIB;
/** A Wasm32 instance's address space. */
const MAX_MEMORY_BYTES = 4 * GIB;

export type BrowserProfile = {
  /** The Wasm memory a query's execution may use. */
  memoryBytes: number;
  /** Rows a JSON answer prints. */
  rowCap: number;
};

export function browserProfile(options: Partial<BrowserProfile> = {}): BrowserProfile {
  const memoryBytes = options.memoryBytes ?? DEFAULT_MEMORY_BYTES;
  if (!Number.isFinite(memoryBytes) || memoryBytes < MIN_MEMORY_BYTES || memoryBytes > MAX_MEMORY_BYTES) {
    throw new Error(`memory budget must be ${mib(MIN_MEMORY_BYTES)} to ${mib(MAX_MEMORY_BYTES)}, not ${mib(memoryBytes)}`);
  }
  const rowCap = options.rowCap ?? 10_000;
  if (!Number.isInteger(rowCap) || rowCap < 1) throw new Error(`row cap must be a positive integer, not ${rowCap}`);
  return { memoryBytes: Math.floor(memoryBytes), rowCap };
}

/**
 * The group state the root may hold: half the budget. The scan beside it keeps a table of its
 * own, and its reads and the frames between them need the rest.
 */
function groupBytesFor(profile: BrowserProfile): number {
  return Math.floor(profile.memoryBytes / 2);
}

/** Bytes a JSON answer may take: a quarter of the budget, as it is built in Wasm memory. */
export function resultBytesFor(profile: BrowserProfile): number {
  return Math.floor(profile.memoryBytes / 4);
}

/** Where the query's one table is: a file the page holds, or an http(s) URL. */
export type TableLocation = { kind: "file"; name: string } | { kind: "url"; url: string };

/**
 * The planner request for `sql` over `table`: one scan node and one hash reducer, which is the
 * gather plan, its scan beside its root on the coordinator's slot; spill off.
 */
export function planRequestFor(profile: BrowserProfile, sql: string, table: string, location: TableLocation): Omit<JobPlanRequest, "footers"> {
  // The planner reads only the footer handed to it; a file's "bucket" names nothing it opens.
  const source = location.kind === "url" ? { key: location.url } : { bucket: "browser", key: location.name };
  return {
    body: JSON.stringify({
      sources: { [table]: source },
      sql,
      output: { format: "json", rowCap: profile.rowCap },
      groupSpill: false,
      targetGroupBytes: groupBytesFor(profile),
    }),
    maxNodes: 1,
    hashReducers: 1,
  };
}

/** The plan as the browser runs it, or why it does not. */
export function admit(profile: BrowserProfile, plan: JobPlan): QueryPlan {
  switch (plan.kind) {
    case "model":
      throw new Error("CREATE MODEL does not run in the browser: it needs nodes that keep the training rows between rounds");
    case "parquet":
      throw new Error("Parquet output does not run in the browser: ask for JSON rows");
    case "json":
      break;
  }
  const groups = plan.groupBytes;
  const room = groupBytesFor(profile);
  // An upper bound, a group a row, says nothing of how many there are: such a query runs.
  if (groups?.kind === "estimate" && groups.bytes > room) {
    throw new Error(
      `the query's groups need about ${mib(groups.bytes)}, more than the ${mib(room)} half of its ${mib(profile.memoryBytes)} budget, ` +
        "and the browser does not spill: raise the memory budget, or group by fewer keys",
    );
  }
  return plan;
}

function mib(bytes: number): string {
  return `${Math.round(bytes / MIB)} MiB`;
}
