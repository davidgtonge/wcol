/** Immutable execution graph from Rust `encode_execution_plan_wire`. */


/** A footer-only answer: its one row, as the row frames a root task sends. */
export const WIRE_TAG_FOOTER_ROWS = 0;
export const WIRE_TAG_EXECUTION_GRAPH_V1 = 4;
/** Tag 4 plus a partition id on every edge. `0xffffffff` is the whole stream. */
export const WIRE_TAG_EXECUTION_GRAPH_V2 = 5;
/** Tag 5 body plus output plan and finaliser trailer. */
export const WIRE_TAG_EXECUTION_GRAPH_V3 = 6;
export const WHOLE_STREAM = 0xffff_ffff;

export const COORDINATOR_SLOT = 0xffff_ffff;

/** Rust `OP_HASH_REDUCER`: a program that reduces one hash partition. */
const OP_HASH_REDUCER = 18;

/** Whether `program` reduces one hash partition: it runs on the job's reducers, not its scan nodes. */
export function isHashReducer(program: Uint8Array): boolean {
  return program[5] === OP_HASH_REDUCER;
}

/** Rust `OP_JOIN`: a program that joins one hash partition of two tables. */
const OP_JOIN = 21;

/** Whether `program` takes edges on a node and sends on what it makes of them: a reducer, or a join. */
export function takesEdges(program: Uint8Array): boolean {
  return isHashReducer(program) || program[5] === OP_JOIN;
}

/** Rust `OP_FINALISE`: the finaliser, a range's rows included. */
const OP_FINALISE = 20;
/** Byte of a finaliser program after its header and producer count: its input's kind. */
const FINALISE_INPUT_AT = 10;
/** Rust `FinaliseInput::Stream`: one reducer's final groups, streamed. Only a shard export reads it. */
const FINALISE_INPUT_STREAM = 1;

/** Whether `program` writes one reducer's final groups as they come: a shard export. */
export function isShardExport(program: Uint8Array): boolean {
  return program[5] === OP_FINALISE && program[FINALISE_INPUT_AT] === FINALISE_INPUT_STREAM;
}

export type EdgeTransport = "in_process" | "do_rpc_wcs" | "do_fetch_wcs" | "colocated";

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

function edgeTransportFromWire(byte: number | undefined): EdgeTransport {
  switch (byte) {
    case 0:
      return "in_process";
    case 1:
      return "do_rpc_wcs";
    case 2:
      return "do_fetch_wcs";
    case 3:
      return "colocated";
    default:
      throw new Error(`unknown edge transport ${byte}`);
  }
}

const ROOT_OUTPUTS: readonly RootOutputKind[] = ["rows", "parquet", "json"];
/** The output trailer's format and object key bytes, always these (Rust `encode_output_trailer`). */
const OUTPUT_FORMAT_PARQUET = 1;
const NO_OBJECT_KEY = 0;

/** `table[byte]`, or an error naming the field: an unknown wire byte is a broken plan. */
function wireEnum<T>(table: readonly T[], byte: number | undefined, what: string): T {
  const value = byte === undefined ? undefined : table[byte];
  if (value === undefined) throw new Error(`unknown ${what} ${byte} in execution graph wire`);
  return value;
}

/** Check a wire byte that has one value. */
function wireConstant(expected: number, byte: number | undefined, what: string): void {
  if (byte !== expected) throw new Error(`unknown ${what} ${byte} in execution graph wire`);
}

/** A wire flag: 0 or 1, nothing else. */
function wireFlag(byte: number | undefined, what: string): boolean {
  return wireEnum([false, true], byte, what);
}

/** Optional trailer: `u32` length + result columns. */
function resultColumnsAt(out: Uint8Array, view: DataView, at: number): Uint8Array {
  if (at === out.byteLength) return new Uint8Array();
  const len = view.getUint32(at, true);
  if (at + 4 + len !== out.byteLength) throw new Error("trailing bytes after execution graph");
  return out.subarray(at + 4, at + 4 + len);
}

/** Decode an execution graph wire: a job plan's graph, or a late read-back. */
export function decodeExecutionPlanWire(out: Uint8Array): ExecutionPlan {
  if (out.length === 0) throw new Error("empty plan wire");
  const tag = out[0]!;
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
  if (tag !== WIRE_TAG_EXECUTION_GRAPH_V1 && tag !== WIRE_TAG_EXECUTION_GRAPH_V2 && tag !== WIRE_TAG_EXECUTION_GRAPH_V3) {
    throw new Error(`unsupported plan wire tag ${tag}`);
  }
  const partitioned = tag === WIRE_TAG_EXECUTION_GRAPH_V2 || tag === WIRE_TAG_EXECUTION_GRAPH_V3;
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
    tasks.push({ id, slot, requestCount, fetchedBytes, program, ...(work ? { work } : {}) });
  }
  const edges: ExecutionEdge[] = [];
  for (let count = u32(); count > 0; count--) {
    const from = u32();
    const to = u32();
    const transport = edgeTransportFromWire(out[at]);
    at += 1;
    let partition: number | undefined;
    if (partitioned) {
      const id = u32();
      if (id !== WHOLE_STREAM) partition = id;
    }
    edges.push({ from, to, transport, partition });
  }
  const rootTaskId = u32();
  const rootOutput = wireEnum(ROOT_OUTPUTS, out[at], "root output");
  at += 1;
  let output: OutputPlan | undefined;
  let finalizer: OutputFinalizer = { kind: "none" };
  if (tag === WIRE_TAG_EXECUTION_GRAPH_V3) {
    const readStr = () => {
      const len = u32();
      const bytes = out.subarray(at, at + len);
      at += len;
      return new TextDecoder().decode(bytes);
    };
    const hasOutput = wireFlag(out[at], "output flag");
    at += 1;
    if (hasOutput) {
      wireConstant(OUTPUT_FORMAT_PARQUET, out[at], "output format");
      at += 1;
      const layout = wireEnum(OUTPUT_LAYOUTS, out[at], "output layout");
      at += 1;
      const bucket = readStr();
      const prefix = readStr();
      wireConstant(NO_OBJECT_KEY, out[at], "object key flag");
      at += 1;
      output = { destination: { bucket, prefix }, layout };
    }
    const finTag = wireEnum(["none", "concat_parquet"] as const, out[at], "finalizer");
    at += 1;
    if (finTag !== "none") {
      const partitionOrder: number[] = [];
      for (let count = u32(); count > 0; count--) partitionOrder.push(u32());
      finalizer = { kind: finTag, partitionOrder };
    }
  }
  const resultColumns = resultColumnsAt(out, view, at);
  return { kind: "graph", tasks, edges, rootTaskId, rootOutput, output, finalizer, resultColumns };
}

export function edgesInto(taskId: number, edges: ExecutionEdge[]): ExecutionEdge[] {
  return edges.filter((edge) => edge.to === taskId);
}
