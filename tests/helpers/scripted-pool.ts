/**
 * A stream pool's Wasm with no engine behind it: what each step does, and the status bits it
 * answers, are the test's. For the host's own transitions, which a real task takes at moments
 * a test cannot choose. As Rust does, a freed pool (handle 0) has nothing and refuses all.
 */
import type { PoolWasm } from "../../src/runtime/host/wasm-stream.ts";

/** `StreamPoolSession::step`'s status bits (`rust/wcol-exec/src/transport/stream_pool.rs`). */
export const PROGRESS = 1;
export const RUNNABLE = 2;
export const FINISHED = 4;
export const FAILED = 8;
export const SPILL = 16;
export const PARKED = 32;

const HANDLE = 7;
const SLOT_BYTES = 8;
const NULL_POOL = "a null stream pool or null bytes";

type Read = { ticket: number; source: number; offset: number; length: number };

export type ScriptedPool = {
  readonly wasm: PoolWasm;
  /** The calls that change the session, in order: `step`, `grown`, `read 3`, `command 2`, `free`. */
  readonly calls: string[];
  /** Each input port's bytes, as committed. */
  readonly taken: number[][];
  /** Input ports the host ended, or said are absent. */
  readonly ended: string[];
  /** Bytes a port's slot has room for: 0 once the host fills it, until a step frees it. */
  readonly free: number[];
  spillOp: number;
  /** The bytes that say what the spill operation is. */
  spillPlan: Uint8Array;
  /** The host's next command, or read landing, is refused with this. */
  refusal: string | undefined;
  readonly response: number[];
  /** Fill an output port's slot. */
  publish(port: number, bytes: readonly number[]): void;
  /** End every output port. */
  finish(): number;
  fail(message: string, errorClass: number): number;
  offerRead(read: Read): void;
  steps(): number;
};

export function scriptedPool(
  shape: { inputs?: number; outputs?: number; resident?: boolean },
  step: (pool: ScriptedPool, n: number) => number,
): ScriptedPool {
  const { inputs = 0, outputs = 0 } = shape;
  const memory = new WebAssembly.Memory({ initial: 1 });
  const bytesAt = (ptr: number, length: number) => new Uint8Array(memory.buffer, ptr, length);
  let heap = 4096;
  const allocate = (length: number): number => {
    const ptr = heap;
    heap += length + 8;
    return ptr;
  };
  const place = (bytes: Uint8Array): readonly [number, number] => {
    const ptr = allocate(bytes.byteLength);
    bytesAt(ptr, bytes.byteLength).set(bytes);
    return [ptr, bytes.byteLength];
  };
  const text = (message: string) => place(new TextEncoder().encode(message));

  const inputSlots = Array.from({ length: inputs }, () => allocate(SLOT_BYTES));
  const outputSlots = Array.from({ length: outputs }, () => allocate(SLOT_BYTES));
  const outputLengths = Array.from({ length: outputs }, () => 0);
  const news: number[] = [];
  const reads: Read[] = [];
  let outputsEnded = false;
  let lastError: readonly [number, number] = [0, 0];
  let poolError: readonly [number, number] = [0, 0];
  let poolErrorClass = 0;
  let steps = 0;
  let live = true;

  const calls: string[] = [];
  /** Whether `handle` is a pool: 0 is none, and a freed one is the host's bug. */
  const opened = (handle: number): boolean => {
    if (handle === 0) return false;
    if (handle !== HANDLE || !live) throw new Error("a call on a freed stream pool");
    return true;
  };
  const refuse = (message: string): void => {
    lastError = text(message);
  };
  /** The host's call taken, unless the test refuses it. */
  const accepted = (call: string): boolean => {
    calls.push(call);
    if (pool.refusal === undefined) return true;
    refuse(pool.refusal);
    pool.refusal = undefined;
    return false;
  };

  const wasm = {
    memory,
    wcs_alloc: allocate,
    wcs_dealloc: () => undefined,
    wcs_last_error_ptr: () => lastError[0],
    wcs_last_error_len: () => lastError[1],
    wcs_last_error_class: () => 0,
    wcs_sp_open_graph: () => HANDLE,
    wcs_sp_close: (handle) => {
      if (opened(handle)) calls.push("free");
      live = false;
    },
    wcs_sp_step: (handle) => {
      if (!opened(handle)) return 0;
      calls.push("step");
      steps += 1;
      return step(pool, steps - 1);
    },
    wcs_sp_in_ptr: (handle, port) => (opened(handle) ? inputSlots[port]! : 0),
    wcs_sp_in_free: (handle, port) => (opened(handle) ? pool.free[port]! : 0),
    wcs_sp_in_commit: (handle, port, length) => {
      if (!opened(handle)) return -1;
      pool.taken[port]!.push(...bytesAt(inputSlots[port]!, length));
      pool.free[port] = 0;
      return 0;
    },
    wcs_sp_in_end: (handle, port) => {
      if (!opened(handle)) return -1;
      pool.ended.push(`end ${port}`);
      return 0;
    },
    wcs_sp_in_absent: (handle, port) => {
      if (!opened(handle)) {
        refuse(NULL_POOL);
        return -1;
      }
      pool.ended.push(`absent ${port}`);
      return 0;
    },
    wcs_sp_out_len: (handle, port) => (opened(handle) ? outputLengths[port]! : 0),
    wcs_sp_out_ptr: (handle, port) => (opened(handle) ? outputSlots[port]! : 0),
    wcs_sp_out_release: (handle, port) => {
      if (!opened(handle)) return -1;
      outputLengths[port] = 0;
      return 0;
    },
    wcs_sp_out_done: (handle, port) => Number(opened(handle) && outputsEnded && outputLengths[port] === 0),
    wcs_sp_out_changed: (handle) => (opened(handle) ? (news.shift() ?? -1) : -1),
    wcs_sp_read_at_ticket: () => reads[0]?.ticket ?? 0,
    wcs_sp_read_at_source: () => reads[0]?.source ?? 0,
    wcs_sp_read_at_offset: () => BigInt(reads[0]?.offset ?? 0),
    wcs_sp_read_at_len: (handle) => (opened(handle) ? (reads[0]?.length ?? 0) : 0),
    wcs_sp_take_read_at: () => {
      reads.shift();
    },
    // The pool holds no buffer of its own for a read, so each is given one.
    wcs_sp_read_room: (handle) => {
      opened(handle);
      lastError = [0, 0];
      return 0;
    },
    wcs_sp_read_landed: () => 0,
    wcs_sp_complete_read_at: (handle, ticket) => Number(opened(handle) && accepted(`read ${ticket}`)),
    wcs_sp_error_ptr: (handle) => (opened(handle) ? poolError[0] : 0),
    wcs_sp_error_len: (handle) => (opened(handle) ? poolError[1] : 0),
    wcs_sp_error_class: (handle) => (opened(handle) ? poolErrorClass : 0),
    wcs_sp_spill_op: (handle) => (opened(handle) ? pool.spillOp : 0),
    wcs_sp_spill_append_len: () => pool.spillPlan.byteLength,
    wcs_sp_spill_append_ptr: () => place(pool.spillPlan)[0],
    wcs_sp_spill_run_upload_len: () => 0,
    wcs_sp_spill_run_upload_ptr: () => 0,
    wcs_sp_spill_read_slot: () => 0,
    wcs_sp_spill_complete: (handle, ok) => {
      if (!opened(handle)) return -1;
      calls.push(ok ? "grown" : "refused");
      pool.spillOp = 0;
      return 0;
    },
    wcs_sp_is_resident: () => Number(shape.resident ?? false),
    wcs_sp_command: (handle, kind) => Number(opened(handle) && accepted(`command ${kind}`)),
    wcs_sp_response_ptr: (handle) => (opened(handle) ? place(new Uint8Array(pool.response))[0] : 0),
    wcs_sp_response_len: (handle) => (opened(handle) ? pool.response.length : 0),
  } satisfies PoolWasm;

  const pool: ScriptedPool = {
    wasm,
    calls,
    taken: Array.from({ length: inputs }, () => []),
    ended: [],
    free: Array.from({ length: inputs }, () => SLOT_BYTES),
    spillOp: 0,
    spillPlan: new Uint8Array(),
    refusal: undefined,
    response: [],
    publish(port, bytes) {
      bytesAt(outputSlots[port]!, bytes.length).set(bytes);
      outputLengths[port] = bytes.length;
      news.push(port);
    },
    finish() {
      outputsEnded = true;
      news.push(...outputSlots.keys());
      return FINISHED;
    },
    fail(message, errorClass) {
      poolError = text(message);
      poolErrorClass = errorClass;
      return FAILED;
    },
    offerRead: (read) => void reads.push(read),
    steps: () => steps,
  };
  return pool;
}
