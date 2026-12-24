/**
 * What the walkthroughs show, from the engine itself: as the site is built, this plans and runs
 * queries over the sample file, on the Wasm that the browser and Cloudflare run.
 */

import { isHashReducer } from "../../src/runtime/execution-graph.ts";
import type { GraphPlan } from "../../src/runtime/coordinator/job-replay.ts";
import { type GroupBytes, type JobPlan, planJob, readParquetFooter, resultJson } from "../../src/runtime/coordinator/plan-dispatch.ts";
import { type GraphResult, rootBytes, runGraph } from "../../src/runtime/coordinator/run-graph.ts";
import { localWork } from "../../src/runtime/coordinator/unit-claims.ts";
import { CLAIM_SOURCE } from "../../src/runtime/host/claim-read.ts";
import { createInProcessRemote } from "../../src/runtime/coordinator/in-process.ts";
import { stepAsk } from "../../src/runtime/host/pool-step.ts";
import type { R2OutputBucket } from "../../src/runtime/host/ports/r2-bucket.ts";
import { SPILL_OP_RUN_PUT } from "../../src/runtime/host/spill-r2-pool-driver.ts";
import { instantiateCoordinatorWasm, slotWasm } from "../../src/runtime/host/wasm-node.ts";
import type { PoolWasm } from "../../src/runtime/host/wasm-stream.ts";
import { createMemoryR2SpillBucket } from "../../tests/helpers/memory-r2-spill-bucket.ts";
import { chunkStart, int32In, numberIn, readFooter, structIn, structsIn, textIn } from "./parquet-bytes.ts";

export type Rows = { readonly columns: readonly string[]; readonly rows: readonly (readonly (string | number)[])[] };

type Table = { readonly bytes: Uint8Array; readonly footer: Uint8Array };

async function tableOf(bytes: Uint8Array): Promise<Table> {
  return { bytes, footer: await readParquetFooter((offset, length) => bytes.subarray(offset, offset + length), bytes.length) };
}

/** How a query is planned: at most `scans` scans, and the planner's own number of reducers unless given. */
type Ask = {
  readonly sql: string;
  readonly scans: number;
  readonly reducers?: number;
  /** Bytes a reducer's groups may take before it spills. */
  readonly groupBytes?: number;
  /** Write the rows as Parquet, a file for each reducer or scan, instead of an answer in JSON. */
  readonly parquet?: boolean;
};

/** Scans share the work however little there is, as this sample is small. */
const LEAST_SCAN_BYTES = 1;

async function planOf(table: Table, { sql, scans, reducers, groupBytes, parquet }: Ask): Promise<JobPlan> {
  const place = { bucket: "sample", key: "hits.parquet" };
  const output = parquet ? { format: "parquet", bucket: "out", prefix: "rows/", layout: "partitioned" } : { format: "json", rowCap: 1000 };
  return planJob(await instantiateCoordinatorWasm(), {
    body: JSON.stringify({ sources: { hits: place }, sql, output, targetGroupBytes: groupBytes }),
    footers: [{ fileSize: table.bytes.length, footer: table.footer }],
    maxNodes: scans,
    minBytesPerNode: LEAST_SCAN_BYTES,
    hashReducers: reducers,
  });
}

function graphOf(plan: JobPlan): GraphPlan {
  if (plan.kind === "model" || plan.graph.kind !== "graph" || plan.step) throw new Error("a walkthrough shows queries of one graph");
  return plan.graph;
}

type RunOptions = {
  readonly nextUnit?: (task: number) => number | null;
  readonly watch?: (slot: number, wasm: PoolWasm) => PoolWasm;
  readonly spill?: R2OutputBucket;
};

/** Runs `graph` in this process. `nextUnit` hands out the row groups, by default as the plan does. */
function run(table: Table, graph: GraphPlan, { nextUnit = localWork(graph.tasks), watch = (_, wasm) => wasm, spill }: RunOptions = {}): Promise<GraphResult> {
  const remote = createInProcessRemote({
    instance: async (slot) => watch(slot, await slotWasm(slot)),
    readAt: (_, offset, length) => table.bytes.subarray(offset, offset + length),
    nextUnit,
    spill: spill && (() => ({ bucket: spill })),
  });
  return runGraph({ plan: graph, remote });
}

/** Hands out only `units`, to whichever scan asks. */
function only(units: readonly number[]): () => number | null {
  const left = [...units];
  return () => left.shift() ?? null;
}

async function rowsOf(graph: GraphPlan, result: GraphResult): Promise<Rows> {
  return JSON.parse(resultJson(await instantiateCoordinatorWasm(), graph, rootBytes(graph, result), 1000)) as Rows;
}

async function answer(table: Table, sql: string): Promise<Rows> {
  const graph = graphOf(await planOf(table, { sql, scans: 1 }));
  return rowsOf(graph, await run(table, graph));
}

const filesOf = (result: GraphResult): readonly Uint8Array[] =>
  result.sinks.map(({ output }) => {
    if (output.kind !== "bytes") throw new Error("this host keeps what a task writes in memory");
    return output.bytes;
  });

// --- The sample's row groups ---

type RowGroup = { readonly rows: number; readonly from: number; readonly to: number };

function rowGroupsOf(table: Table): readonly RowGroup[] {
  const starts = structsIn(readFooter(table.footer), "row_groups").map((group) => {
    const columns = structsIn(group, "columns").map((column) => structIn(column, "meta_data"));
    return { rows: numberIn(group, "num_rows"), from: Math.min(...columns.map(chunkStart)) };
  });
  return starts.map((group, at) => ({ ...group, to: starts[at + 1]?.from ?? table.bytes.length }));
}

/** The least and the greatest value of an INT32 column in each row group, from its statistics. */
function rangesOf(table: Table, name: string): readonly (readonly [least: number, greatest: number])[] {
  return structsIn(readFooter(table.footer), "row_groups").map((group) => {
    const column = structsIn(group, "columns").map((each) => structIn(each, "meta_data")).find((each) => textIn(each, "path_in_schema") === name);
    if (!column) throw new Error(`no column ${name}`);
    const statistics = structIn(column, "statistics");
    return [int32In(statistics, "min_value"), int32In(statistics, "max_value")];
  });
}

// --- From SQL to tasks ---

export type TaskPlan =
  | { readonly kind: "footer"; readonly sql: string; readonly rows: number }
  | {
      readonly kind: "tasks";
      readonly sql: string;
      /** Rows in each of the file's row groups, and whether the query reads it. */
      readonly rowGroups: readonly { readonly rows: number; readonly read: boolean }[];
      /** The row groups that each scan is dealt, from 0. */
      readonly scans: readonly (readonly number[])[];
      readonly reducers: number;
      readonly bytes: number;
      readonly groups: GroupBytes;
    };

const PLANNED_SCANS = 4;

async function taskPlan(table: Table, sql: string): Promise<TaskPlan> {
  const plan = await planOf(table, { sql, scans: PLANNED_SCANS });
  if (plan.kind !== "json") throw new Error("a walkthrough's query answers in JSON");
  const rowGroups = rowGroupsOf(table);
  if (plan.graph.kind === "footer") return { kind: "footer", sql, rows: rowGroups.reduce((sum, group) => sum + group.rows, 0) };
  const graph = graphOf(plan);
  const read = new Set(await rowGroupsRead(table, graph));
  const scans = graph.tasks.filter((task) => task.fetchedBytes > 0);
  return {
    kind: "tasks",
    sql,
    rowGroups: rowGroups.map(({ rows }, at) => ({ rows, read: read.has(at) })),
    scans: scans.map((scan) => scan.work?.ownUnits ?? [...read]),
    reducers: graph.tasks.filter((task) => isHashReducer(task.program)).length,
    bytes: scans.reduce((sum, scan) => sum + scan.fetchedBytes, 0),
    groups: plan.groupBytes!,
  };
}

/** Which row groups a run of `graph` reads from. */
async function rowGroupsRead(table: Table, graph: GraphPlan): Promise<readonly number[]> {
  const rowGroups = rowGroupsOf(table);
  const events: Event[] = [];
  await run(table, graph, { watch: recorder(graph, events) });
  const read = events.flatMap(({ act }) => (act.kind === "read" ? [rowGroups.findIndex(({ from, to }) => act.offset >= from && act.offset < to)] : []));
  return [...new Set(read)].sort((a, b) => a - b);
}

// --- What the tasks of a run ask of their host ---

export type Act =
  /** A scan takes its next row group. */
  | { readonly kind: "claim" }
  | { readonly kind: "read"; readonly offset: number; readonly bytes: number }
  | { readonly kind: "send"; readonly port: number; readonly bytes: number }
  | { readonly kind: "take"; readonly bytes: number }
  /** Every buffer it could send is still full: it has work, and no room for the result. */
  | { readonly kind: "wait" }
  | { readonly kind: "grow" }
  | { readonly kind: "spill"; readonly bytes: number }
  | { readonly kind: "read back"; readonly bytes: number };

export type Event = { readonly task: number; readonly act: Act };

/** Notes in `events`, in order, what each slot's task asks for through its Wasm exports. */
function recorder(graph: GraphPlan, events: Event[]): NonNullable<RunOptions["watch"]> {
  const outputs = (task: number) => graph.edges.filter((edge) => edge.from === task).length;
  return (slot, wasm) => {
    const task = graph.tasks.findIndex((each) => each.slot === slot);
    const note = (act: Act) => events.push({ task, act });
    return {
      ...wasm,
      wcs_sp_step(handle, budget) {
        const status = wasm.wcs_sp_step(handle, budget);
        const ask = stepAsk(status, wasm.wcs_sp_spill_op(handle), wasm.wcs_sp_read_at_len(handle));
        const full = Array.from({ length: outputs(task) }, (_, port) => wasm.wcs_sp_out_len(handle, port)).some((length) => length > 0);
        if (ask === "wait" && full) note({ kind: "wait" });
        if (ask === "grow") note({ kind: "grow" });
        return status;
      },
      wcs_sp_take_read_at(handle) {
        if (wasm.wcs_sp_read_at_source(handle) === CLAIM_SOURCE) note({ kind: "claim" });
        else note({ kind: "read", offset: Number(wasm.wcs_sp_read_at_offset(handle)), bytes: wasm.wcs_sp_read_at_len(handle) });
        wasm.wcs_sp_take_read_at(handle);
      },
      wcs_sp_out_release(handle, port) {
        note({ kind: "send", port, bytes: wasm.wcs_sp_out_len(handle, port) });
        return wasm.wcs_sp_out_release(handle, port);
      },
      wcs_sp_in_commit(handle, port, length) {
        note({ kind: "take", bytes: length });
        return wasm.wcs_sp_in_commit(handle, port, length);
      },
      wcs_sp_spill_read_slot(handle, length) {
        note({ kind: "read back", bytes: length });
        return wasm.wcs_sp_spill_read_slot(handle, length);
      },
      wcs_sp_spill_complete(handle, ok) {
        if (wasm.wcs_sp_spill_op(handle) === SPILL_OP_RUN_PUT) note({ kind: "spill", bytes: wasm.wcs_sp_spill_run_upload_len(handle) });
        return wasm.wcs_sp_spill_complete(handle, ok);
      },
    };
  };
}

export type Trace = { readonly sql: string; readonly groupBytes: number; readonly tasks: readonly string[]; readonly events: readonly Event[]; readonly answer: Rows };

/** "Scan 1", "Scan 2", "Reducer 1" and so on, in the graph's order. */
function taskNames(graph: GraphPlan): readonly string[] {
  const roles = graph.tasks.map((task) => (task.id === graph.rootTaskId ? "Finaliser" : isHashReducer(task.program) ? "Reducer" : "Scan"));
  return roles.map((role, at) => (role === "Finaliser" ? role : `${role} ${roles.slice(0, at + 1).filter((each) => each === role).length}`));
}

async function trace(table: Table, sql: string): Promise<Trace> {
  const groupBytes = 512 * 1024;
  const graph = graphOf(await planOf(table, { sql, scans: 2, reducers: 2, groupBytes }));
  const events: Event[] = [];
  const result = await run(table, graph, { watch: recorder(graph, events), spill: createMemoryR2SpillBucket() });
  return { sql, groupBytes, tasks: taskNames(graph), events, answer: await rowsOf(graph, result) };
}

// --- One GROUP BY, from each row group to the answer ---

/** A group and its count so far. */
export type Count = readonly [group: string, count: number];
/** What a scan sent a reducer. */
export type Sent = { readonly counts: readonly Count[]; readonly bytes: number };
export type ScanWork = { readonly units: readonly number[]; readonly rows: number; readonly bytes: number; readonly sent: readonly Sent[] };
export type GroupBy = {
  readonly sql: string;
  readonly rowGroups: number;
  readonly scans: readonly ScanWork[];
  /** Each reducer's totals, and those of them that it sends on. */
  readonly reducers: readonly { readonly totals: readonly Count[]; readonly sent: readonly Count[] }[];
  readonly answer: Rows;
};

const countsOf = ({ rows }: Rows): readonly Count[] => rows.map(([group, count]) => [String(group), Number(count)]);

/** `grouped` with `ORDER BY` and `LIMIT`, planned for two scans and two reducers. */
async function groupBy(table: Table, grouped: string, limit: number): Promise<GroupBy> {
  const ask = { sql: `${grouped}\nORDER BY n DESC\nLIMIT ${limit}`, scans: 2, reducers: 2 };
  const graph = graphOf(await planOf(table, ask));
  const deal = localWork(graph.tasks);
  const dealt = new Map<number, number[]>();
  const events: Event[] = [];
  const result = await run(table, graph, {
    watch: recorder(graph, events),
    nextUnit: (task) => {
      const unit = deal(task);
      if (unit !== null) dealt.set(task, [...(dealt.get(task) ?? []), unit]);
      return unit;
    },
  });

  // The totals of some row groups by reducer: the same query, written as a file for each reducer.
  const written = graphOf(await planOf(table, { ...ask, sql: grouped, parquet: true }));
  const files = async (units: readonly number[]) => Promise.all(filesOf(await run(table, written, { nextUnit: only(units) })).map(tableOf));
  const counts = async (file: Table, last = "") => countsOf(await answer(file, `SELECT * FROM hits ORDER BY n DESC, MobilePhoneModel ${last}`));

  const rowGroups = rowGroupsOf(table);
  const scans = [...dealt].sort(([a], [b]) => a - b).map(async ([task, units]): Promise<ScanWork> => {
    const acts = events.filter((event) => event.task === task).map(({ act }) => act);
    const sent = (await files(units)).map(async (file, port) => ({
      counts: await counts(file),
      bytes: acts.reduce((sum, act) => sum + (act.kind === "send" && act.port === port ? act.bytes : 0), 0),
    }));
    return {
      units: units.sort((a, b) => a - b),
      rows: units.reduce((sum, unit) => sum + rowGroups[unit]!.rows, 0),
      bytes: acts.reduce((sum, act) => sum + (act.kind === "read" ? act.bytes : 0), 0),
      sent: await Promise.all(sent),
    };
  });
  const reducers = (await files(rowGroups.map((_, unit) => unit))).map(async (file) => ({ totals: await counts(file), sent: await counts(file, `LIMIT ${limit}`) }));
  return { sql: ask.sql, rowGroups: rowGroups.length, scans: await Promise.all(scans), reducers: await Promise.all(reducers), answer: await rowsOf(graph, result) };
}

// --- A small Parquet file ---

export type SmallFile = { readonly bytes: Uint8Array; readonly rows: Rows };

/** The rows of `sql` in one row group of the sample, as a Parquet file that WCOL wrote and read back. */
async function smallFile(table: Table, sql: string, unit: number): Promise<SmallFile> {
  const graph = graphOf(await planOf(table, { sql, scans: 2, parquet: true }));
  const files = filesOf(await run(table, graph, { nextUnit: only([unit]) }));
  // The scan that found no work wrote a file without rows.
  const bytes = files.reduce((largest, file) => (file.length > largest.length ? file : largest));
  return { bytes, rows: await answer(await tableOf(bytes), "SELECT * FROM hits") };
}

export type Recorded = {
  readonly fileBytes: number;
  readonly footerBytes: number;
  readonly plans: { readonly [name in keyof typeof QUERIES]: TaskPlan };
  /** The least and the greatest value of the column that `skip` filters on, in each row group. */
  readonly skipsBy: readonly (readonly [least: number, greatest: number])[];
  readonly small: SmallFile;
  readonly groupBy: GroupBy;
  readonly trace: Trace;
};

/** The queries whose plans the first page shows. */
const QUERIES = {
  footer: "SELECT COUNT(*) FROM hits",
  few: "SELECT RegionID, COUNT(*) AS n\nFROM hits\nGROUP BY RegionID\nORDER BY n DESC\nLIMIT 5",
  many: "SELECT UserID, COUNT(*) AS n\nFROM hits\nGROUP BY UserID\nORDER BY n DESC\nLIMIT 5",
  skip: "SELECT RegionID, COUNT(*) AS n\nFROM hits\nWHERE CounterID = 17\nGROUP BY RegionID\nORDER BY n DESC\nLIMIT 5",
  sort: "SELECT SearchPhrase, EventTime\nFROM hits\nWHERE SearchPhrase <> ''\nORDER BY EventTime\nLIMIT 10",
} as const;
/** The column by which `skip` leaves row groups out. */
const SKIPS_BY = "CounterID";

export async function record(sample: Uint8Array): Promise<Recorded> {
  const table = await tableOf(sample);
  const models = "\nFROM hits\nWHERE MobilePhoneModel <> ''";
  const plans = await Promise.all(Object.entries(QUERIES).map(async ([name, sql]) => [name, await taskPlan(table, sql)] as const));
  return {
    fileBytes: sample.length,
    footerBytes: table.footer.length,
    plans: Object.fromEntries(plans) as Recorded["plans"],
    skipsBy: rangesOf(table, SKIPS_BY),
    small: await smallFile(table, `SELECT MobilePhoneModel, RegionID${models} AND EventTime % 97 = 0`, 1),
    groupBy: await groupBy(table, `SELECT MobilePhoneModel, COUNT(*) AS n${models}\nGROUP BY MobilePhoneModel`, 5),
    trace: await trace(table, QUERIES.many),
  };
}
