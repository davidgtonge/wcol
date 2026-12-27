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
type EdgeTransport = (typeof EDGE_TRANSPORTS)[number];

/** Task wire: a task without run-time work carries this group. */
const NO_WORK_GROUP = 0xffff_ffff;

/** A scan's planned queue of units (`coordinator/unit-claims.ts`). */
export type TaskWork = { readonly group: number; readonly ownUnits: readonly number[] };

/** The output ports of a task whose edges go to `destinations`: a partition's id is its port. */
export function portCount(destinations: readonly { partition: number }[]): number {
  return Math.max(...destinations.map((destination) => destination.partition)) + 1;
}

export type ExecutionTask = {
  readonly id: number;
  readonly slot: number;
  readonly kind: TaskKind;
  readonly program: Uint8Array;
  readonly requestCount: number;
  readonly fetchedBytes: number;
  /** A scan that takes units of work at run time: its planned queue (see unit-claims.ts). */
  readonly work?: TaskWork;
};

export type ExecutionEdge = {
  readonly from: number;
  readonly to: number;
  readonly transport: EdgeTransport;
  /** Set when this edge carries one hash partition. Omitted for the whole producer stream. */
  readonly partition?: number;
};

/**
 * By wire byte (Rust `RootOutputKind`). `json`: the root, on the coordinator, wrote the client
 * JSON itself (Rust `write_json_at_root`).
 */
export const ROOT_OUTPUTS = ["rows", "parquet", "json"] as const;
type RootOutputKind = (typeof ROOT_OUTPUTS)[number];

/**
 * By wire byte (Rust `OutputLayout`). `hive`: files split by `partitionBy` values, framed by the
 * node sink (`HiveUploadSink`).
 */
export const OUTPUT_LAYOUTS = ["single_file", "partitioned", "hive"] as const;
export type OutputLayout = (typeof OUTPUT_LAYOUTS)[number];

type OutputDestination = {
  readonly bucket: string;
  readonly prefix: string;
};

/** Where and how a Parquet job writes its files. */
type OutputPlan = {
  readonly destination: OutputDestination;
  readonly layout: OutputLayout;
};

/** By wire byte (Rust `OutputFinalizer`). */
export const OUTPUT_FINALIZERS = ["none", "concat_parquet"] as const;

type OutputFinalizer =
  | { readonly kind: "none" }
  | { readonly kind: "concat_parquet"; readonly partitionOrder: readonly number[] };

/**
 * Result columns (Rust `encode_result_columns`): each output name, the root's row-frame
 * column that holds it, and how it prints. Empty when the planner wrote none. Only
 * `wcol_result_json` reads it, and K-means its names.
 */
export type ExecutionPlan =
  | { readonly kind: "footer"; readonly rows: Uint8Array; readonly resultColumns: Uint8Array }
  | {
      readonly kind: "graph";
      readonly tasks: readonly ExecutionTask[];
      readonly edges: readonly ExecutionEdge[];
      readonly rootTaskId: number;
      readonly rootOutput: RootOutputKind;
      readonly output?: OutputPlan;
      readonly finalizer: OutputFinalizer;
      readonly resultColumns: Uint8Array;
    };

/** `table[byte]`, or an error naming the field: an unknown wire byte is a broken plan. */
function wireEnum<T>(table: readonly T[], byte: number, what: string): T {
  const value = table[byte];
  if (value === undefined) throw new WcolError("bug", `unknown ${what} ${byte} in execution graph wire`);
  return value;
}

/**
 * The wire, read in order. A field past its end is a broken plan, which every attempt would
 * read again: a bug, where `DataView`'s own `RangeError` has no class and would be retried.
 */
export function wireReader(out: Uint8Array) {
  const view = new DataView(out.buffer, out.byteOffset, out.byteLength);
  let at = 0;
  const take = (bytes: number): number => {
    const start = at;
    if (start + bytes > out.byteLength) {
      throw new WcolError("bug", `plan wire of ${out.byteLength} bytes ends inside the field at byte ${start}`);
    }
    at += bytes;
    return start;
  };
  const u32 = () => view.getUint32(take(4), true);
  const bytes = (length: number) => out.subarray(take(length), at);
  return {
    u8: () => view.getUint8(take(1)),
    u32,
    u64: () => Number(view.getBigUint64(take(8), true)),
    f64: () => view.getFloat64(take(8), true),
    /** The next `u32` of `u32`s, each after its count. */
    u32s: (): number[] => Array.from({ length: u32() }, u32),
    /** A view of the next `length` bytes. */
    bytes,
    /** A view of the next bytes, after their count. */
    counted: () => bytes(u32()),
    /** The next text, after its length in bytes. */
    text: () => new TextDecoder().decode(bytes(u32())),
    ended: () => at === out.byteLength,
  };
}
type WireReader = ReturnType<typeof wireReader>;

/** Optional trailer: `u32` length + result columns. */
function resultColumns(wire: WireReader): Uint8Array {
  if (wire.ended()) return new Uint8Array();
  const columns = wire.counted();
  if (!wire.ended()) throw new WcolError("bug", "trailing bytes after execution graph");
  return columns;
}

function taskOf(wire: WireReader): ExecutionTask {
  const id = wire.u32();
  const slot = wire.u32();
  const kind = wireEnum(TASK_KINDS, wire.u8(), "task kind");
  const requestCount = wire.u32();
  const fetchedBytes = wire.u64();
  // Its own bytes, not a view of the wire: a view is sent, and then held, with all of its buffer.
  const program = wire.counted().slice();
  const group = wire.u32();
  const task = { id, slot, kind, requestCount, fetchedBytes, program };
  return group === NO_WORK_GROUP ? task : { ...task, work: { group, ownUnits: wire.u32s() } };
}

function edgeOf(wire: WireReader): ExecutionEdge {
  const from = wire.u32();
  const to = wire.u32();
  const transport = wireEnum(EDGE_TRANSPORTS, wire.u8(), "edge transport");
  const stream = wire.u32();
  return { from, to, transport, partition: stream === WHOLE_STREAM ? undefined : stream };
}

function outputPlanOf(wire: WireReader): OutputPlan {
  const layout = wireEnum(OUTPUT_LAYOUTS, wire.u8(), "output layout");
  const bucket = wire.text();
  const prefix = wire.text();
  return { destination: { bucket, prefix }, layout };
}

/** The names of a plan's result columns (Rust `encode_result_columns`), in order. */
export function resultColumnNames(columns: Uint8Array): string[] {
  const wire = wireReader(columns);
  const names = Array.from({ length: wire.u32() }, () => {
    const name = wire.text();
    // The root's column that holds it, then how it prints (two bytes).
    wire.bytes(4 + 2);
    return name;
  });
  if (!wire.ended()) throw new WcolError("bug", "trailing bytes after the result columns");
  return names;
}

/** Decode an execution graph wire: a job plan's graph, or a late read-back. */
export function decodeExecutionPlanWire(out: Uint8Array): ExecutionPlan {
  if (out.byteLength === 0) throw new WcolError("bug", "empty plan wire");
  const wire = wireReader(out);
  const tag = wire.u8();
  if (tag === WIRE_TAG_FOOTER_ROWS) {
    const rows = wire.counted();
    return { kind: "footer", rows, resultColumns: resultColumns(wire) };
  }
  if (tag !== WIRE_TAG_EXECUTION_GRAPH) throw new WcolError("bug", `unsupported plan wire tag ${tag}`);
  const tasks = Array.from({ length: wire.u32() }, () => taskOf(wire));
  const edges = Array.from({ length: wire.u32() }, () => edgeOf(wire));
  const rootTaskId = wire.u32();
  const rootOutput = wireEnum(ROOT_OUTPUTS, wire.u8(), "root output");
  // A wire flag: 0 or 1, nothing else.
  const output = wireEnum([false, true], wire.u8(), "output flag") ? outputPlanOf(wire) : undefined;
  const finalizerKind = wireEnum(OUTPUT_FINALIZERS, wire.u8(), "finalizer");
  const finalizer: OutputFinalizer = finalizerKind === "none" ? { kind: finalizerKind } : { kind: finalizerKind, partitionOrder: wire.u32s() };
  return { kind: "graph", tasks, edges, rootTaskId, rootOutput, output, finalizer, resultColumns: resultColumns(wire) };
}
