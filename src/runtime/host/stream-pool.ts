/**
 * The host's side of one Wasm stream pool: it steps the session, does what each step asks
 * (`pool-step.ts`), and moves bytes between the session's ports and the pool's streams.
 *
 * All that changes while a pool runs is in its `Pool`, which only this file's functions see.
 */
import type { HostBytes } from "./host-bytes.ts";
import type { PoolWasm } from "./wasm-stream.ts";
import { errorClassOfCode, present, WcolError } from "../error-class.ts";
import { wasmLastError, wasmMemoryU8 } from "./wasm.ts";
import { stepAsk, type StepAsk } from "./pool-step.ts";
import { pumpReadableToWriter } from "./pool-streams.ts";
import { createPoolTiming, type PoolStats, type PoolTiming } from "./pool-timing.ts";

export type { PoolProfile, PoolStats } from "./pool-timing.ts";

const MAX_INPUT_PORTS = 128;
const MAX_OUTPUT_PORTS = 128;
const WORK_PER_STEP = 100;
const STEPS_PER_RUN = 64;
const STEPS_PER_YIELD = 16;
const SPILL_STEPS_PER_YIELD = 8;

/**
 * The one host read a graph asks for: `length` bytes of source `source` at `offset`. It may
 * answer at once or later. Offsets come from a Rust `u64`; objects stay below 2^53 bytes.
 */
export type SourceReadAt = (source: number, offset: number, length: number) => Uint8Array | Promise<Uint8Array>;

export type CreateStreamPoolOptions = {
  /**
   * The program the pool runs. `budgetShare`: tasks sharing this isolate's memory, this one
   * included (1 when alone). A hash reducer flushes its groups at that fraction of the planned
   * budget.
   */
  graph: { program: Uint8Array; budgetShare?: number };
  /** Ingress and egress mailboxes; Rust sizes them by their counts (`port_budget.rs`). */
  inputs: number;
  outputs: number;
  wasm: PoolWasm;
  /** Input bytes leave the host's `edges` count here, once copied into Wasm. */
  hostBytes?: HostBytes;
  residentMemoryLimitBytes?: number;
  readAt?: SourceReadAt;
  /** The bytes of rows a task may hold before it spills them; no bound unless set. */
  rowMemoryBytes?: number;
  /** Called when Rust returns `STEP_SPILL_EXEC` (R2 sorted-run spill). */
  onSpillExec?: (handle: number) => Promise<void>;
  /** Optional macrotask yield between steps. */
  yieldToEventLoop?: () => Promise<void>;
};

export interface StreamPool {
  readonly resident: boolean;
  /** Initial resident load completed. The graph remains open. */
  readonly ready: Promise<void>;
  response(): Uint8Array;
  request(kind: number, bytes: Uint8Array): Promise<Uint8Array>;
  inputStreams: WritableStream<Uint8Array>[];
  outputStreams: ReadableStream<Uint8Array>[];
  /** Start pumping `stream` into ingress port `port`. One stream per port. */
  attachInput(port: number, stream: ReadableStream<Uint8Array>): void;
  /** Mark a reducer scan input absent (not EOF). No-op if a stream is already attached. */
  sealInput(port: number): void;
  abort(reason?: unknown): void;
  finished: Promise<void>;
  /** Epoch ms when every input port had ended or been sealed; undefined until then. */
  inputsEndedAt(): number | undefined;
  /** Wait for the step loop and release the Wasm handle (await before starting another job on the same isolate). */
  close(): Promise<void>;
  /** Wake the Rust step loop (eg. after external input/output I/O). */
  wake(): void;
  stats(): PoolStats;
}

/**
 * Where a pool is in its life. Only a resident graph is ever `parked` or `answering`.
 *
 *     running ──> parked <──> answering
 *        └───────────┴────────────┴──> ended ──> closed
 */
type Phase =
  | { readonly kind: "running" }
  /** Loaded, with nothing asked of it. */
  | { readonly kind: "parked" }
  /** Running a request, which `answered` settles. */
  | { readonly kind: "answering"; readonly answered: Settleable }
  /** Finished, or failed: `Pool.failure` says which. It steps no more; its outputs can still be read. */
  | { readonly kind: "ended" }
  /** Let go by its host: `freed` once its last run is over and the session is given back. */
  | { readonly kind: "closed"; readonly freed: Promise<void> };

/** The step loop: nothing to do, taking steps, or owed a run (its next, if it is taking steps). */
type Loop = "resting" | "running" | "due";

type Pool = {
  readonly options: CreateStreamPoolOptions;
  readonly wasm: PoolWasm;
  readonly resident: boolean;
  /** The Wasm session. 0 once freed, which Wasm answers as a pool with nothing to give. */
  handle: number;
  phase: Phase;
  loop: Loop;
  /** Settles with the last run asked for. */
  runs: Promise<void>;
  /** Aborted by the first failure, or by a host that gives the pool up once it has finished. */
  readonly failure: AbortController;
  readonly ready: Settleable;
  readonly finished: Settleable;
  readonly inputs: Ports;
  readonly outputs: Ports;
  /** The input ports with a stream attached, or sealed. */
  readonly takenInputs: Set<number>;
  /** The attached streams still being read, to cancel. */
  readonly inputReaders: Set<ReadableStreamDefaultReader<Uint8Array>>;
  readonly timing: PoolTiming;
  /** Granted so far to rows the task can spill instead. */
  rowBytes: number;
};

/** One side's ports. A port holds its stream's call until it `isReady`; a stream makes one call at a time. */
type Ports = {
  readonly isReady: (pool: Pool, port: number) => boolean;
  readonly held: (Pick<Settleable, "resolve" | "reject"> | undefined)[];
};

type Settleable = ReturnType<typeof settleable>;

/** A promise settled from outside, observed so an unawaited rejection is never unhandled. */
function settleable() {
  let resolve!: () => void;
  let reject!: (error: unknown) => void;
  const promise = new Promise<void>((done, failed) => {
    resolve = done;
    reject = failed;
  });
  promise.catch(() => undefined);
  return { promise, resolve, reject };
}

export function createStreamPool(options: CreateStreamPoolOptions): StreamPool {
  const { inputs, outputs, wasm } = options;
  if (inputs > MAX_INPUT_PORTS || outputs > MAX_OUTPUT_PORTS || (inputs === 0 && outputs === 0)) {
    throw new WcolError("bug", 
      `stream pool expects 0–${MAX_INPUT_PORTS} inputs, 0–${MAX_OUTPUT_PORTS} outputs, at least one port total`,
    );
  }
  const { handle, resident } = openSession(options);
  const pool: Pool = {
    options,
    wasm,
    resident,
    handle,
    phase: { kind: "running" },
    loop: "resting",
    runs: Promise.resolve(),
    failure: new AbortController(),
    ready: settleable(),
    finished: settleable(),
    inputs: { isReady: inputFree, held: Array.from({ length: inputs }, () => undefined) },
    outputs: { isReady: outputReady, held: Array.from({ length: outputs }, () => undefined) },
    takenInputs: new Set(),
    inputReaders: new Set(),
    timing: createPoolTiming(inputs),
    rowBytes: 0,
  };
  wake(pool);
  const inputStreams = Array.from({ length: inputs }, (_, port) => inputStream(pool, port));
  return {
    resident,
    ready: pool.ready.promise,
    response: () => response(pool),
    request: (kind, bytes) => request(pool, kind, bytes),
    inputStreams,
    outputStreams: Array.from({ length: outputs }, (_, port) => outputStream(pool, port)),
    attachInput: (port, stream) => attachInput(pool, port, stream, inputStreams),
    sealInput: (port) => sealInput(pool, port),
    abort: (reason) => fail(pool, reason ?? new WcolError("retryable", "stream pool aborted")),
    finished: pool.finished.promise,
    inputsEndedAt: pool.timing.inputsEndedAt,
    close: () => close(pool),
    wake: () => wake(pool),
    stats: pool.timing.stats,
  };
}

function isOver({ phase }: Pool): boolean {
  return phase.kind === "ended" || phase.kind === "closed";
}

/** A resident graph has done what was asked of it: its load, or a request. */
function park(pool: Pool): void {
  // A parked graph has nothing to step for, whatever woke the loop until now.
  pool.loop = "running";
  if (pool.phase.kind === "answering") {
    // `request` parks it, once it has read the response.
    pool.phase.answered.resolve();
    return;
  }
  pool.phase = { kind: "parked" };
  pool.ready.resolve();
}

async function request(pool: Pool, kind: number, bytes: Uint8Array): Promise<Uint8Array> {
  if (pool.phase.kind !== "parked") throw new WcolError("retryable", "resident graph is unavailable or busy");
  sendCommand(pool.wasm, pool.handle, kind, bytes);
  const answered = settleable();
  pool.phase = { kind: "answering", answered };
  wake(pool);
  await answered.promise;
  const answer = response(pool);
  if (!isOver(pool)) pool.phase = { kind: "parked" };
  return answer;
}

function response({ phase, resident, wasm, handle }: Pool): Uint8Array {
  if (phase.kind === "closed" || !resident) throw new WcolError("retryable", "resident graph is unavailable");
  const length = wasm.wcs_sp_response_len(handle);
  return wasmMemoryU8(wasm, wasm.wcs_sp_response_ptr(handle), length).slice();
}

function finish(pool: Pool): void {
  pool.phase = { kind: "ended" };
  pool.ready.resolve();
  pool.finished.resolve();
}

/**
 * Tell everyone who waits on the pool that it failed. After the first failure that is only a
 * stream attached since, whose reader is still to cancel.
 */
function fail(pool: Pool, error: unknown): void {
  const { failure, inputs, outputs, inputReaders } = pool;
  if (!failure.signal.aborted) failure.abort(error);
  for (const { held } of [inputs, outputs]) {
    for (const [port, call] of held.entries()) {
      held[port] = undefined;
      call?.reject(failure.signal.reason);
    }
  }
  for (const reader of inputReaders) reader.cancel(error).catch(() => undefined);
  inputReaders.clear();
  pool.ready.reject(error);
  if (pool.phase.kind === "answering") pool.phase.answered.reject(error);
  if (!isOver(pool)) pool.phase = { kind: "ended" };
  // A stream given up with no reason ends the pool with no error.
  if (error === undefined) pool.finished.resolve();
  else pool.finished.reject(error);
}

/** Let the pool go. A parked graph has then finished; one with work left has failed. */
function close(pool: Pool): Promise<void> {
  if (pool.phase.kind === "parked") finish(pool);
  if (!isOver(pool)) fail(pool, new WcolError("retryable", "stream pool closed"));
  if (pool.phase.kind !== "closed") pool.phase = { kind: "closed", freed: free(pool) };
  return pool.phase.freed;
}

/** Give the session back once no run of the loop, nor a stream call just let go, can touch it. */
async function free(pool: Pool): Promise<void> {
  await pool.finished.promise.catch(() => undefined);
  await pool.runs.catch(() => undefined);
  for (const reader of pool.inputReaders) {
    await reader.cancel(new WcolError("retryable", "stream pool closed")).catch(() => undefined);
  }
  pool.inputReaders.clear();
  pool.wasm.wcs_sp_close(pool.handle);
  pool.handle = 0;
}

/** Ask for a run of the step loop: one, however often it is asked for before it starts. */
function wake(pool: Pool): void {
  if (isOver(pool)) return;
  const resting = pool.loop === "resting";
  pool.loop = "due";
  if (!resting) return;
  queueMicrotask(() => {
    pool.runs = pool.runs.then(() => run(pool));
  });
}

/** Step, and do what each step asks, until the session has nothing to do or the run is long enough. */
async function run(pool: Pool): Promise<void> {
  if (isOver(pool)) return;
  const { wasm, handle, failure, timing } = pool;
  let sinceYield = 0;
  pool.loop = "running";
  timing.runs();
  try {
    for (let taken = 0; taken < STEPS_PER_RUN; taken++) {
      failure.signal.throwIfAborted();
      switch (step(pool)) {
        case "failed":
          throw sessionError(pool);
        case "parked":
          return park(pool);
        case "finished":
          return finish(pool);
        case "grow":
          answerGrowth(pool);
          break;
        case "spill":
          await startSpill(pool);
          timing.resumes();
          sinceYield += 1;
          // Spill uploads can run dozens of host ops; yield so DO RPCs and
          // progress heartbeats keep moving between chunks.
          if (sinceYield >= SPILL_STEPS_PER_YIELD) {
            await yieldNow(pool);
            sinceYield = 0;
          }
          break;
        case "read":
          startRead(pool);
          sinceYield += 1;
          break;
        case "progress":
          sinceYield += 1;
          if (sinceYield >= STEPS_PER_YIELD) {
            await yieldNow(pool);
            sinceYield = 0;
          }
          break;
        case "wait":
          await yieldNow(pool);
          // Pending spill host ops must keep the loop alive even when the last
          // step reported no row progress (common between R2 put chunks).
          if (wasm.wcs_sp_spill_op(handle) !== 0) break;
          timing.rests(() => fullOutputs(pool));
          return;
      }
      // The step got somewhere, so another run is worth it.
      pool.loop = "due";
    }
  } catch (error) {
    fail(pool, error);
  } finally {
    const due = pool.loop === "due";
    pool.loop = "resting";
    if (due) wake(pool);
  }
}

/** Take one step, and let the streams it made room or bytes for go on. */
function step(pool: Pool): StepAsk {
  const { wasm, handle, timing } = pool;
  const started = performance.now();
  const status = wasm.wcs_sp_step(handle, WORK_PER_STEP);
  timing.stepped(started);
  releaseReady(pool);
  return stepAsk(status, wasm.wcs_sp_spill_op(handle), wasm.wcs_sp_read_at_len(handle));
}

async function yieldNow({ options, timing }: Pool): Promise<void> {
  timing.yields();
  if (options.yieldToEventLoop) await options.yieldToEventLoop();
  else await new Promise<void>((resolve) => setTimeout(resolve, 0));
  timing.resumes();
}

/**
 * Rows the task can spill instead are granted room up to `rowMemoryBytes`, and past it spill.
 * Any other growth is granted, whatever it asks: a Durable Object keeps no byte count to grant from. A
 * reducer's table grows past the size it was planned at only into its blocks' budget,
 * within the bytes it was planned with, but a top-k's kept rows, the text a scan's rows
 * copy, and its producers' dictionaries grow past theirs, so here only the isolate's memory
 * bounds them; the
 * native pool refuses a growth its budget lacks.
 * Answered here, so growing needs no spill bucket.
 */
function answerGrowth(pool: Pool): void {
  const { wasm, handle, options } = pool;
  const { extraBytes, orSpillRows } = decodeGrow(wasmMemoryU8(wasm, wasm.wcs_sp_spill_append_ptr(handle), wasm.wcs_sp_spill_append_len(handle)));
  const granted = !orSpillRows || pool.rowBytes + extraBytes <= (options.rowMemoryBytes ?? Infinity);
  if (orSpillRows && granted) pool.rowBytes += extraBytes;
  if (wasm.wcs_sp_spill_complete(handle, granted ? 1 : 0) !== 0) throw wasmLastError(wasm, "wcs_sp_spill_complete failed");
}

/** Rust `encode_grow`: the bytes to keep, those held only while growing, and whether a refusal spills rows. */
function decodeGrow(plan: Uint8Array): { extraBytes: number; orSpillRows: boolean } {
  if (plan.byteLength !== 17) throw new WcolError("bug", `a growth plan of ${plan.byteLength} bytes, not 17`);
  const view = new DataView(plan.buffer, plan.byteOffset, plan.byteLength);
  return { extraBytes: Number(view.getBigUint64(0, true)), orSpillRows: view.getUint8(16) === 1 };
}

function startSpill({ options, handle, timing }: Pool): Promise<void> {
  if (!options.onSpillExec) {
    throw new WcolError("refused", 
      "the query was stopped: its groups outgrew their part of its memory budget, and this host does not spill: " +
        "raise the memory budget, or group by fewer keys",
    );
  }
  timing.yields();
  return options.onSpillExec(handle);
}

/** Start the host read the session offers. It lands by its ticket, whenever it comes. */
function startRead(pool: Pool): void {
  const { wasm, handle, timing } = pool;
  const { readAt } = pool.options;
  const length = wasm.wcs_sp_read_at_len(handle);
  if (!readAt) {
    throw new WcolError("bug", `stream pool pending ReadAt (${length} bytes) but no readAt handler was configured`);
  }
  const ticket = wasm.wcs_sp_read_at_ticket(handle);
  const source = wasm.wcs_sp_read_at_source(handle);
  const offset = Number(wasm.wcs_sp_read_at_offset(handle));
  // Claim it and keep stepping: Rust exposes the next fetch while this one is
  // in flight, up to the plan's fetch depth. Scans are R2-latency bound.
  wasm.wcs_sp_take_read_at(handle);
  const started = timing.readStarts();
  // Every failure, the read's or the completion's, fails the pool: nothing is left unhandled.
  new Promise<Uint8Array>((resolve) => resolve(readAt(source, offset, length)))
    .finally(() => timing.readSettled(started))
    .then((bytes) => landRead(pool, ticket, bytes))
    .catch((error: unknown) => fail(pool, error));
}

/** Hand a finished read to Wasm, unless the pool ended without it. Throws on a trap or a refused completion. */
function landRead(pool: Pool, ticket: number, bytes: Uint8Array): void {
  const { wasm, handle, timing } = pool;
  const length = bytes.byteLength;
  timing.readLanded(length);
  if (isOver(pool)) return;
  const started = performance.now();
  // A scan's read is written straight into the scan's own read buffer (copy 1).
  const room = wasm.wcs_sp_read_room(handle, ticket, length);
  if (!room && wasm.wcs_last_error_len()) throw wasmLastError(wasm, `ReadAt ticket ${ticket} has no room`);
  if (room) wasmMemoryU8(wasm, room, length).set(bytes);
  // A claim's answer or a page copy's read has no room: the session keeps the buffer it comes in,
  // whether it accepts the read or not.
  const taken = room
    ? wasm.wcs_sp_read_landed(handle, ticket, length)
    : wasm.wcs_sp_complete_read_at(handle, ticket, copyIn(wasm, "read", bytes), length);
  timing.readTaken(started);
  if (!taken) throw wasmLastError(wasm, `ReadAt ticket ${ticket} rejected`);
  wake(pool);
}

function inputFree({ wasm, handle }: Pool, port: number): boolean {
  return wasm.wcs_sp_in_free(handle, port) > 0;
}

/** Output `port` holds bytes, or has ended. */
function outputReady({ wasm, handle }: Pool, port: number): boolean {
  return wasm.wcs_sp_out_len(handle, port) > 0 || wasm.wcs_sp_out_done(handle, port) === 1;
}

function fullOutputs({ wasm, handle, outputs }: Pool): number {
  return outputs.held.filter((_, port) => wasm.wcs_sp_out_len(handle, port) > 0).length;
}

/** Hold a stream's call until its port is ready, or the pool fails. */
function untilReady(pool: Pool, { isReady, held }: Ports, port: number): Promise<void> {
  if (isReady(pool, port)) return Promise.resolve();
  const { aborted, reason } = pool.failure.signal;
  if (aborted) return Promise.reject(reason);
  return new Promise((resolve, reject) => {
    held[port] = { resolve, reject };
  });
}

function release(pool: Pool, { isReady, held }: Ports, port: number): void {
  const call = held[port];
  if (!call || !isReady(pool, port)) return;
  held[port] = undefined;
  call.resolve();
}

function releaseReady(pool: Pool): void {
  const { wasm, handle, inputs, outputs } = pool;
  for (let port = 0; port < inputs.held.length; port++) release(pool, inputs, port);
  // Only output ports with news can go on: the others are left unread.
  for (let port = wasm.wcs_sp_out_changed(handle); port >= 0; port = wasm.wcs_sp_out_changed(handle)) {
    release(pool, outputs, port);
  }
}

function inputStream(pool: Pool, port: number): WritableStream<Uint8Array> {
  const slotFree = () => untilReady(pool, pool.inputs, port);
  return new WritableStream<Uint8Array>({
    async write(chunk) {
      for (let offset = 0; offset < chunk.byteLength; ) {
        await slotFree();
        offset += fillInput(pool, port, chunk.subarray(offset));
        // The write is done, and its stream asked for more, once Rust has the bytes.
        await slotFree();
      }
    },
    async close() {
      await slotFree();
      if (pool.wasm.wcs_sp_in_end(pool.handle, port) !== 0) throw sessionError(pool);
      wake(pool);
    },
    abort: (reason) => fail(pool, reason),
  });
}

/** Copy as much of `bytes` as the port's slot takes: how much that was. */
function fillInput(pool: Pool, port: number, bytes: Uint8Array): number {
  const { wasm, handle, options, timing } = pool;
  const length = Math.min(wasm.wcs_sp_in_free(handle, port), bytes.byteLength);
  const ptr = wasm.wcs_sp_in_ptr(handle, port);
  if (!ptr) throw new WcolError("bug", `missing input slot ${port}`);
  wasmMemoryU8(wasm, ptr, length).set(bytes.subarray(0, length));
  if (wasm.wcs_sp_in_commit(handle, port, length) !== 0) throw sessionError(pool);
  timing.inputTaken(length);
  options.hostBytes?.add("edges", -length);
  wake(pool);
  return length;
}

function outputStream(pool: Pool, port: number): ReadableStream<Uint8Array> {
  return new ReadableStream<Uint8Array>(
    {
      async pull(controller) {
        await untilReady(pool, pool.outputs, port);
        const { wasm, handle, timing } = pool;
        const length = wasm.wcs_sp_out_len(handle, port);
        if (length === 0) {
          controller.close();
          return;
        }
        const ptr = wasm.wcs_sp_out_ptr(handle, port);
        if (!ptr) throw new WcolError("bug", `missing output slot ${port}`);
        timing.outputSent(length);
        controller.enqueue(wasmMemoryU8(wasm, ptr, length).slice());
        if (wasm.wcs_sp_out_release(handle, port) !== 0) throw sessionError(pool);
        wake(pool);
      },
      cancel: (reason) => fail(pool, reason),
    },
    { highWaterMark: 0 },
  );
}

/** Whether input `port` has a stream attached, or is sealed. */
function isTaken({ options, takenInputs }: Pool, call: string, port: number): boolean {
  if (port < 0 || port >= options.inputs) {
    throw new WcolError("bug", `${call} port ${port} outside 0..${options.inputs - 1}`);
  }
  return takenInputs.has(port);
}

function attachInput(
  pool: Pool,
  port: number,
  stream: ReadableStream<Uint8Array>,
  inputStreams: readonly WritableStream<Uint8Array>[],
): void {
  if (isTaken(pool, "attachInput", port)) throw new WcolError("bug", `input port ${port} already has an attached stream`);
  pool.takenInputs.add(port);
  const writer = present(inputStreams[port], `input port ${port}`).getWriter();
  pumpReadableToWriter(stream, writer, pool.failure.signal, pool.inputReaders).then(
    () => pool.timing.inputEnds(),
    (error: unknown) => fail(pool, error),
  );
}

function sealInput(pool: Pool, port: number): void {
  if (isTaken(pool, "sealInput", port)) return;
  if (pool.wasm.wcs_sp_in_absent(pool.handle, port) !== 0) throw sessionError(pool);
  pool.takenInputs.add(port);
  pool.timing.inputEnds();
  wake(pool);
}

/** A copy of `bytes` in a Wasm buffer of its own; 0 for none. */
function copyIn(wasm: PoolWasm, what: string, bytes: Uint8Array): number {
  const length = bytes.byteLength;
  const ptr = length ? wasm.wcs_alloc(length) : 0;
  if (length && !ptr) throw new WcolError("retryable", `wcs_alloc failed for a ${length}-byte ${what}`);
  wasmMemoryU8(wasm, ptr, length).set(bytes);
  return ptr;
}

/** Lend Wasm a copy of `bytes` for one call. */
function lend(wasm: PoolWasm, what: string, bytes: Uint8Array, call: (ptr: number) => number): number {
  const ptr = copyIn(wasm, what, bytes);
  try {
    return call(ptr);
  } finally {
    if (ptr) wasm.wcs_dealloc(ptr, bytes.byteLength);
  }
}

/** Open the session, a resident graph's with its memory limit. The program is lent: Rust keeps its own. */
function openSession(options: CreateStreamPoolOptions): { handle: number; resident: boolean } {
  const { wasm, inputs, outputs, residentMemoryLimitBytes } = options;
  const { program, budgetShare = 1 } = options.graph;
  const handle = lend(wasm, "program", program, (ptr) =>
    wasm.wcs_sp_open_graph(ptr, program.byteLength, inputs, outputs, budgetShare),
  );
  if (!handle) {
    const error = wasmLastError(wasm, "no reason recorded");
    throw new WcolError(error.errorClass, `wcs_sp_open failed: ${error.message}`);
  }
  const resident = wasm.wcs_sp_is_resident(handle) === 1;
  if (resident && residentMemoryLimitBytes !== undefined) {
    try {
      sendCommand(wasm, handle, 0, memoryLimit(residentMemoryLimitBytes));
    } catch (error) {
      wasm.wcs_sp_close(handle);
      throw error;
    }
  }
  return { handle, resident };
}

function memoryLimit(limit: number): Uint8Array {
  if (!Number.isSafeInteger(limit) || limit <= 0 || limit > 0xffff_ffff) {
    throw new WcolError("bad_input", "resident memory limit must be a positive 32-bit byte count");
  }
  const bytes = new Uint8Array(8);
  new DataView(bytes.buffer).setBigUint64(0, BigInt(limit), true);
  return bytes;
}

/** Give a resident graph a command, for its next steps to run. */
function sendCommand(wasm: PoolWasm, handle: number, kind: number, bytes: Uint8Array): void {
  const taken = lend(wasm, "resident command", bytes, (ptr) =>
    wasm.wcs_sp_command(handle, kind, ptr, bytes.byteLength),
  );
  if (!taken) throw wasmLastError(wasm, "resident command rejected");
}

function sessionError({ wasm, handle }: Pool): WcolError {
  const ptr = wasm.wcs_sp_error_ptr(handle);
  const len = wasm.wcs_sp_error_len(handle);
  if (!ptr || !len) return wasmLastError(wasm, "stream pool failed");
  const message = new TextDecoder().decode(wasmMemoryU8(wasm, ptr, len));
  return new WcolError(errorClassOfCode(wasm.wcs_sp_error_class(handle)), message);
}
