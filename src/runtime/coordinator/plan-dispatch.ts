/**
 * The coordinator Wasm's planning calls: job sources, job plans, concat programs and result
 * JSON. Rust plans from SQL and the Parquet footers; placement, reads and
 * operators all come from that one plan. This module only encodes requests and decodes plans.
 */

import { decodeExecutionPlanWire, type ExecutionPlan } from "../execution-graph.ts";
import { wasmLastError, wasmMemoryOffset, wasmMemoryU8 } from "../host/wasm.ts";
import { plannerWasm, type PlannerWasm, type WcolStreamWasm } from "../host/wasm-stream.ts";
import { WcolError } from "../error-class.ts";

/** Range reads of one object. */
export type ReadAt = (offset: number, length: number) => Promise<Uint8Array>;

/** Footer bytes of a Parquet object: the last 8 bytes are `u32 footer length` + `PAR1`. */
export async function readParquetFooter(read: (offset: number, length: number) => Uint8Array | Promise<Uint8Array>, fileSize: number): Promise<Uint8Array> {
  if (fileSize < 12) throw new WcolError("bad_input", "file is too small to be Parquet");
  const tail = await read(fileSize - 8, 8);
  const magic = String.fromCharCode(...tail.subarray(4, 8));
  if (magic !== "PAR1") throw new WcolError("bad_input", "missing Parquet footer magic");
  const len = new DataView(tail.buffer, tail.byteOffset, 8).getUint32(0, true);
  if (len === 0 || len > fileSize - 12) throw new WcolError("bad_input", "invalid Parquet footer length");
  if (len > 32 * 1024 * 1024) throw new WcolError("refused", `parquet footer of ${len} bytes is unreasonably large`);
  return read(fileSize - 8 - len, len);
}

const encoder = new TextEncoder();

/**
 * Client JSON for a finished query: the root task's text when it wrote the JSON itself, else
 * its row frames named by the plan's result columns. Serialization only; the graph already
 * sorted and limited.
 */
export function resultJson(
  module: WcolStreamWasm,
  plan: ExecutionPlan,
  bytes: Uint8Array,
  rowCap = 0,
): string {
  if (plan.kind === "graph" && plan.rootOutput === "json") return new TextDecoder().decode(bytes);
  const wasm = plannerWasm(module, "wcol_result_json");
  if (plan.resultColumns.byteLength === 0) throw new WcolError("bug", "plan has no result columns");
  const total = plan.resultColumns.byteLength + bytes.byteLength;
  const ptr = wasm.wcs_alloc(total);
  if (!ptr) throw new WcolError("retryable", `wcs_alloc failed for ${total} bytes`);
  try {
    const mem = wasmMemoryU8(wasm, ptr, total);
    mem.set(plan.resultColumns, 0);
    mem.set(bytes, plan.resultColumns.byteLength);
    const columnsLen = plan.resultColumns.byteLength;
    const n = wasm.wcol_result_json(ptr, columnsLen, wasmMemoryOffset(ptr) + columnsLen, bytes.byteLength, rowCap);
    if (!n) throw wasmLastError(wasm, "result json failed");
    return new TextDecoder().decode(wasmMemoryU8(wasm, wasm.wcol_result_output_ptr(), n));
  } finally {
    wasm.wcs_dealloc(ptr, total);
  }
}

/** One object a job reads: an R2 binding name and key, or an http(s) URL. */
export type JobSourceLocation = { bucket: string; key: string } | { url: string };

/** An Iceberg table, as a catalog of the deployment names it; `namespace` outermost level first. */
export type IcebergName = { catalog: string; namespace: string[]; table: string };

/** An object, or a table whose data files, which its metadata names (`readIcebergTable`), are the sources in its place. */
export type JobSource = JobSourceLocation | { iceberg: IcebergName };

/** What `POST /jobs` asks for, and the sources whose footers the planner needs (in order). */
export type JobSources = {
  kind: "json" | "parquet" | "model";
  sources: JobSource[];
  idempotencyKey?: string;
  /** The Iceberg table a `parquet` job appends its files to. */
  appendTo?: IcebergName;
  modelName?: string;
  modelOptions?: { numClusters: number; maxIterations: number; seed: number; tolerance: number };
};

/**
 * The bytes an aggregate's groups take (0 without one): the planner's estimate, from bounds on
 * its keys' distinct values, or only the most they can take, a group for every row read.
 */
export type GroupBytes = { kind: "estimate" | "upper_bound"; bytes: number };

export type JobPlan =
  /**
   * `step`: the graph is a step of the job, from whose result `planJob`, given it after those
   * of the steps before it, plans the job's next graph. Its root prints rows, a subquery's
   * values or the ids of the rows a late read picks; or, where it writes Parquet, it writes a
   * CTE's or derived table's rows, which the host keeps as sources after the job's for its
   * later graphs, and whose footers are its result (`encodeFooters`).
   */
  /**
   * `groupBytes` picks where reducers run. Fresh planning sets it; a plan read back from
   * storage has no use for it.
   */
  | { kind: "json"; rowCap: number; graph: ExecutionPlan; graphWire: Uint8Array; step: boolean; groupBytes?: GroupBytes }
  | { kind: "parquet"; bucket: string; prefix: string; graph: ExecutionPlan; graphWire: Uint8Array; step: boolean; groupBytes?: GroupBytes }
  | {
      kind: "model";
      name: string;
      options: { numClusters: number; maxIterations: number; seed: number; tolerance: number };
      graph: ExecutionPlan;
      graphWire: Uint8Array;
    };

/** Planner calls that take one request, `parts` one after another, and answer at `wcol_plan_output_ptr`. */
type PlannerCall = "wcol_job_sources" | "wcol_iceberg_table" | "wcol_iceberg_append" | "wcol_plan_job" | "wcol_concat_program";

function callPlanner(module: WcolStreamWasm, call: PlannerCall, parts: readonly Uint8Array[]): Uint8Array {
  const wasm: PlannerWasm = plannerWasm(module, call);
  const length = parts.reduce((n, part) => n + part.byteLength, 0);
  const ptr = wasm.wcs_alloc(length);
  if (!ptr) throw new WcolError("retryable", `wcs_alloc failed for a ${length}-byte ${call} request`);
  try {
    const input = wasmMemoryU8(wasm, ptr, length);
    let at = 0;
    for (const part of parts) {
      input.set(part, at);
      at += part.byteLength;
    }
    const n = wasm[call](ptr, length);
    if (!n) throw wasmLastError(wasm, `${call} failed`);
    return wasmMemoryU8(wasm, wasm.wcol_plan_output_ptr(), n).slice();
  } finally {
    wasm.wcs_dealloc(ptr, length);
  }
}

function u32(value: number): Uint8Array {
  const bytes = new Uint8Array(4);
  new DataView(bytes.buffer).setUint32(0, value, true);
  return bytes;
}

/** `value` after its length. */
const lengthPrefixed = (value: Uint8Array): Uint8Array[] => [u32(value.byteLength), value];

/** Validate a `POST /jobs` body; returns its kind and the sources to read footers from. */
export function jobSources(wasm: WcolStreamWasm, body: string): JobSources {
  const out = callPlanner(wasm, "wcol_job_sources", [encoder.encode(body)]);
  return JSON.parse(new TextDecoder().decode(out)) as JobSources;
}

/** A file of an Iceberg table's metadata, or `length` bytes of it from `offset`. */
export type IcebergRead = { path: string } | { path: string; offset: number; length: number };

/**
 * What the metadata of Iceberg table `table` of those of a job of `body`, in its order, says once
 * `files` of it are read (its metadata file, its manifest list, its manifests, its deleted
 * rows): what to read next, in order, or the table, which `JobPlanRequest.icebergTables` hands back, and its data files that may hold rows the job's
 * query keeps, the job's sources.
 */
export function readIcebergTable(
  wasm: WcolStreamWasm,
  body: string,
  table: number,
  files: readonly Uint8Array[],
): { read: IcebergRead[] } | { table: string; files: string[] } {
  // Each file goes straight to the planner's memory: together they are megabytes, held twice as it is.
  const out = callPlanner(wasm, "wcol_iceberg_table", [...lengthPrefixed(encoder.encode(body)), u32(table), u32(files.length), ...files.flatMap(lengthPrefixed)]);
  return JSON.parse(new TextDecoder().decode(out)) as ReturnType<typeof readIcebergTable>;
}

/**
 * One step of an append to an Iceberg table (`iceberg_append.rs`): `step` names it, `parts`
 * are what it reads. Its answer, and the file it made, empty when it made none.
 */
export function icebergAppendStep<Answer>(wasm: WcolStreamWasm, step: object, parts: readonly Uint8Array[] = []): { answer: Answer; file: Uint8Array } {
  const all = [encoder.encode(JSON.stringify(step)), ...parts];
  const out = callPlanner(wasm, "wcol_iceberg_append", [u32(all.length), ...all.flatMap(lengthPrefixed)]);
  const length = new DataView(out.buffer, out.byteOffset, 4).getUint32(0, true);
  return { answer: JSON.parse(new TextDecoder().decode(out.subarray(4, 4 + length))) as Answer, file: out.subarray(4 + length) };
}

/** Plan a job from its body and one footer per [`jobSources`] entry. */
export type JobPlanRequest = {
  body: string;
  footers: { fileSize: number; footer: Uint8Array }[];
  /** The job's Iceberg tables, in its order and the planner's own text (`readIcebergTable`). */
  icebergTables?: readonly string[];
  /** The table the job appends to, as `icebergAppendStep`'s `target` gave it. */
  appendTarget?: string;
  maxNodes: number;
  batchRows?: number;
  /** Planned-read floor per scan node. Omitted keeps the coordinator default (64 KiB). */
  minBytesPerNode?: number;
  /** Power-of-two hash-reducer override. `1` keeps the gather plan. Omitted uses the cardinality estimate. */
  hashReducers?: number;
};

/** Rows a scan decodes at a time unless the request says: `BATCH_ROWS` in `rust/wcol/src/query.rs`. */
export const BATCH_ROWS = 32_768;

/**
 * The `wcol_plan_job` request bytes (Rust `plan_job_wire`): the root rows of the job's steps run
 * so far, then the request (`parse_plan_request`).
 */
function encodeJobPlanRequest(options: JobPlanRequest, steps: readonly Uint8Array[]): Uint8Array {
  const body = encoder.encode(options.body);
  const tables = (options.icebergTables ?? []).map((table) => encoder.encode(table));
  const append = encoder.encode(options.appendTarget ?? "");
  const extra = options.hashReducers != null ? 8 : options.minBytesPerNode != null ? 4 : 0;
  const size =
    4 + steps.reduce((n, step) => n + 4 + step.byteLength, 0) +
    12 + body.byteLength + 4 + options.footers.reduce((n, f) => n + 12 + f.footer.byteLength, 0) +
    4 + tables.reduce((n, table) => n + 4 + table.byteLength, 0) +
    4 + append.byteLength + extra;
  const input = new Uint8Array(size);
  const view = new DataView(input.buffer);
  let at = 0;
  const u32 = (value: number) => {
    view.setUint32(at, value, true);
    at += 4;
  };
  const bytes = (value: Uint8Array) => {
    u32(value.byteLength);
    input.set(value, at);
    at += value.byteLength;
  };
  u32(steps.length);
  for (const step of steps) bytes(step);
  u32(options.maxNodes);
  u32(options.batchRows ?? BATCH_ROWS);
  bytes(body);
  u32(options.footers.length);
  for (const footer of options.footers) {
    view.setBigUint64(at, BigInt(footer.fileSize), true);
    at += 8;
    bytes(footer.footer);
  }
  u32(tables.length);
  for (const table of tables) bytes(table);
  bytes(append);
  if (options.minBytesPerNode != null || options.hashReducers != null) {
    u32(options.minBytesPerNode ?? 0);
  }
  if (options.hashReducers != null) u32(options.hashReducers);
  return input;
}

/** `encode_job_plan`'s kinds (`rust/wcol-plan/src/plan/job_plan/wire.rs`); a step's graph is not the job's last. */
const PLAN_JSON = 0;
const PLAN_PARQUET = 1;
const PLAN_MODEL = 3;
const PLAN_JSON_STEP = 4;
const PLAN_PARQUET_STEP = 5;

/** The job's next graph, after its steps run so far gave `steps`, their root rows in order. */
export function planJob(wasm: WcolStreamWasm, options: JobPlanRequest, steps: readonly Uint8Array[] = []): JobPlan {
  const out = callPlanner(wasm, "wcol_plan_job", [encodeJobPlanRequest(options, steps)]);
  const outView = new DataView(out.buffer, out.byteOffset, out.byteLength);
  let pos = 1;
  const read32 = () => {
    const value = outView.getUint32(pos, true);
    pos += 4;
    return value;
  };
  const readBytes = () => {
    const len = read32();
    const value = out.subarray(pos, pos + len);
    pos += len;
    return value;
  };
  const text = () => new TextDecoder().decode(readBytes());
  const groupBytes = (): GroupBytes => ({
    kind: out[pos] === 0 ? "estimate" : "upper_bound",
    bytes: Number(outView.getBigUint64(pos + 1, true)),
  });
  const kind = out[0];
  switch (kind) {
    case PLAN_JSON:
    case PLAN_JSON_STEP: {
      const rowCap = read32();
      const graphWire = readBytes().slice();
      return { kind: "json", rowCap, graph: decodeExecutionPlanWire(graphWire), graphWire, step: kind === PLAN_JSON_STEP, groupBytes: groupBytes() };
    }
    case PLAN_PARQUET:
    case PLAN_PARQUET_STEP: {
      const bucket = text();
      const prefix = text();
      const graphWire = readBytes().slice();
      return { kind: "parquet", bucket, prefix, graph: decodeExecutionPlanWire(graphWire), graphWire, step: kind === PLAN_PARQUET_STEP, groupBytes: groupBytes() };
    }
    case PLAN_MODEL: {
      const name = text();
      const numClusters = read32();
      const maxIterations = read32();
      const seed = Number(outView.getBigUint64(pos, true));
      pos += 8;
      const tolerance = outView.getFloat64(pos, true);
      pos += 8;
      const graphWire = readBytes().slice();
      return {
        kind: "model", name,
        options: { numClusters, maxIterations, seed, tolerance },
        graph: decodeExecutionPlanWire(graphWire), graphWire,
      };
    }
    case undefined:
    default:
      throw new WcolError("bug", `unknown job plan kind ${kind}`);
  }
}

/** Build the opcode-11 concat program from shard footers (row groups are kept as written). */
export function planConcatProgram(wasm: WcolStreamWasm, footers: { fileSize: number; footer: Uint8Array }[]): Uint8Array {
  return callPlanner(wasm, "wcol_concat_program", [encodeFooters(footers)]);
}

/**
 * Objects' footers as the planner reads them: a shard list, or a table step's objects, which
 * `planJob` takes as that step's result. A `u32` count, then each one's `u64` size, `u32`
 * footer length and footer.
 */
export function encodeFooters(footers: readonly { fileSize: number; footer: Uint8Array }[]): Uint8Array {
  const input = new Uint8Array(4 + footers.reduce((n, item) => n + 12 + item.footer.byteLength, 0));
  const view = new DataView(input.buffer);
  view.setUint32(0, footers.length, true);
  let at = 4;
  for (const item of footers) {
    view.setBigUint64(at, BigInt(item.fileSize), true);
    view.setUint32(at + 8, item.footer.byteLength, true);
    input.set(item.footer, at + 12);
    at += 12 + item.footer.byteLength;
  }
  return input;
}
