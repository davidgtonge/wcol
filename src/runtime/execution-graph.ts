/** Immutable execution graph from Rust `encode_execution_plan_wire`. */

import { WcolError } from "./error-class.ts";

/** A footer-only answer: its one row, as the row frames a root task sends. */
export const WIRE_TAG_FOOTER_ROWS = 0;
/** An execution graph: the one layout Rust writes. */
export const WIRE_TAG_EXECUTION_GRAPH = 7;
/** An edge's partition id when it carries the producer's whole stream. */
export const WHOLE_STREAM = 0xffff_ffff;

export const COORDINATOR_SLOT = 0xffff_ffff;

/**
 * What a task is, by its wire byte (Rust `TaskKind`, which reads it off the typed program).
 * `reducer`: reduces one hash partition, on the job's reducers and not its scan nodes.
 * `shard_export`: a finaliser that writes one reducer's final groups as they come.
 */
export const TASK_KINDS = ["scan", "reducer", "join", "finaliser", "shard_export"] as const;
export type TaskKind = (typeof TASK_KINDS)[number];

/** Whether a task of `kind` takes edges on a node and sends on what it makes of them. */
export function takesEdges(kind: TaskKind): boolean {
  return kind === "reducer" || kind === "join";
}

/** By wire byte (Rust `EdgeTransport`). The native host's `Thread` follows them: no Worker runs it. */
export const EDGE_TRANSPORTS = ["in_process", "do_rpc_wcs", "colocated"] as const;
export type EdgeTransport = (typeof EDGE_TRANSPORTS)[number];

/** Task wire: a task without run-time work carries this group. */
const NO_WORK_GROUP = 0xffff_ffff;

/** A scan's planned queue of units (`coordinator/unit-claims.ts`). */
export type TaskWork = { readonly group: number; readonly ownUnits: readonly number[] };

/** The output ports of a task whose edges go to `destinations`: a partition's id is its port. */
export function portCount(destinations: readonly { partition: number }[]): number {
  return Math.max(...destinations.map((destination) => destination.partition)) + 1;
}

export type ExecutionTask = {
  id: number;
  slot: number;
  kind: TaskKind;
  program: Uint8Array;
  requestCount: number;
  fetchedBytes: number;
  /** A scan that takes units of work at run time: its planned queue (see unit-claims.ts). */
  work?: TaskWork;
};

export type ExecutionEdge = {
  from: number;
  to: number;
  transport: EdgeTransport;
  /** Set when this edge carries one hash partition. Omitted for the whole producer stream. */
  partition?: number;
};

/** `json`: the root, on the coordinator, wrote the client JSON itself (Rust `write_json_at_root`). */
export type RootOutputKind = "rows" | "parquet" | "json";

/** `hive`: files split by `partitionBy` values, framed by the node sink (`HiveUploadSink`). */
export type OutputLayout = "single_file" | "partitioned" | "hive";
const OUTPUT_LAYOUTS: readonly OutputLayout[] = ["single_file", "partitioned", "hive"];

export type OutputDestination = {
  bucket: string;
  prefix: string;
};

/** Where and how a Parquet job writes its files. */
export type OutputPlan = {
  destination: OutputDestination;
  layout: OutputLayout;
};

export type OutputFinalizer =
  | { kind: "none" }
  | { kind: "concat_parquet"; partitionOrder: number[] };

/**
 * Result columns (Rust `encode_result_columns`): each output name, the root's row-frame
 * column that holds it, and how it prints. Empty when the planner wrote none. Only
 * `wcol_result_json` reads it, and K-means its names.
 */
export type ExecutionPlan =
  | { kind: "footer"; rows: Uint8Array; resultColumns: Uint8Array }
  | {
      kind: "graph";
      tasks: ExecutionTask[];
      edges: ExecutionEdge[];
      rootTaskId: number;
      rootOutput: RootOutputKind;
      output?: OutputPlan;
      finalizer: OutputFinalizer;
      resultColumns: Uint8Array;
    };

const ROOT_OUTPUTS: readonly RootOutputKind[] = ["rows", "parquet", "json"];

/** `table[byte]`, or an error naming the field: an unknown wire byte is a broken plan. */
function wireEnum<T>(table: readonly T[], byte: number | undefined, what: string): T {
  const value = byte === undefined ? undefined : table[byte];
  if (value === undefined) throw new WcolError("bug", `unknown ${what} ${byte} in execution graph wire`);
  return value;
}

/** A wire flag: 0 or 1, nothing else. */
function wireFlag(byte: number | undefined, what: string): boolean {
  return wireEnum([false, true], byte, what);
}

/** Optional trailer: `u32` length + result columns. */
function resultColumnsAt(out: Uint8Array, view: DataView, at: number): Uint8Array {
  if (at === out.byteLength) return new Uint8Array();
  const len = view.getUint32(at, true);
  if (at + 4 + len !== out.byteLength) throw new WcolError("bug", "trailing bytes after execution graph");
  return out.subarray(at + 4, at + 4 + len);
}

/** Decode an execution graph wire: a job plan's graph, or a late read-back. */
export function decodeExecutionPlanWire(out: Uint8Array): ExecutionPlan {
  const [tag] = out;
  if (tag === undefined) throw new WcolError("bug", "empty plan wire");
  const view = new DataView(out.buffer, out.byteOffset, out.byteLength);
  if (tag === WIRE_TAG_FOOTER_ROWS) {
    const len = view.getUint32(1, true);
    const at = 5;
    return {
      kind: "footer",
      rows: out.subarray(at, at + len),
      resultColumns: resultColumnsAt(out, view, at + len),
    };
  }
  if (tag !== WIRE_TAG_EXECUTION_GRAPH) throw new WcolError("bug", `unsupported plan wire tag ${tag}`);
  let at = 1;
  const u32 = () => {
    const value = view.getUint32(at, true);
    at += 4;
    return value;
  };
  const tasks: ExecutionTask[] = [];
  for (let count = u32(); count > 0; count--) {
    const id = u32();
    const slot = u32();
    const kind = wireEnum(TASK_KINDS, out[at], "task kind");
    at += 1;
    const requestCount = u32();
    const fetchedBytes = Number(view.getBigUint64(at, true));
    at += 8;
    const len = u32();
    // Its own bytes, not a view of the wire: a view is sent, and then held, with all of its buffer.
    const program = out.slice(at, at + len);
    at += len;
    const group = u32();
    let work: TaskWork | undefined;
    if (group !== NO_WORK_GROUP) {
      const ownUnits: number[] = [];
      for (let units = u32(); units > 0; units--) ownUnits.push(u32());
      work = { group, ownUnits };
    }
    tasks.push({ id, slot, kind, requestCount, fetchedBytes, program, ...(work ? { work } : {}) });
  }
  const edges: ExecutionEdge[] = [];
  for (let count = u32(); count > 0; count--) {
    const from = u32();
    const to = u32();
    const transport = wireEnum(EDGE_TRANSPORTS, out[at], "edge transport");
    at += 1;
    const id = u32();
    edges.push({ from, to, transport, partition: id === WHOLE_STREAM ? undefined : id });
  }
  const rootTaskId = u32();
  const rootOutput = wireEnum(ROOT_OUTPUTS, out[at], "root output");
  at += 1;
  const readStr = () => {
    const len = u32();
    const bytes = out.subarray(at, at + len);
    at += len;
    return new TextDecoder().decode(bytes);
  };
  let output: OutputPlan | undefined;
  const hasOutput = wireFlag(out[at], "output flag");
  at += 1;
  if (hasOutput) {
    const layout = wireEnum(OUTPUT_LAYOUTS, out[at], "output layout");
    at += 1;
    const bucket = readStr();
    const prefix = readStr();
    output = { destination: { bucket, prefix }, layout };
  }
  let finalizer: OutputFinalizer = { kind: "none" };
  const finTag = wireEnum(["none", "concat_parquet"] as const, out[at], "finalizer");
  at += 1;
  if (finTag !== "none") {
    const partitionOrder: number[] = [];
    for (let count = u32(); count > 0; count--) partitionOrder.push(u32());
    finalizer = { kind: finTag, partitionOrder };
  }
  const resultColumns = resultColumnsAt(out, view, at);
  return { kind: "graph", tasks, edges, rootTaskId, rootOutput, output, finalizer, resultColumns };
}

export function edgesInto(taskId: number, edges: ExecutionEdge[]): ExecutionEdge[] {
  return edges.filter((edge) => edge.to === taskId);
}
