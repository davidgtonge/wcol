/** What one step of a stream pool asks of its host. */

/** `StreamPoolSession::step`'s status bits (`rust/wcol-exec/src/stream_pool/mod.rs`). */
const STEP_PROGRESS = 1;
const STEP_FINISHED = 4;
const STEP_FAILED = 8;
const STEP_SPILL_EXEC = 16;
const STEP_RESIDENT_READY = 32;
/** A reducer asks to grow its table (`docs/native-host.md` section 6): a memory op, not a spill. */
export const SPILL_OP_GROW = 8;

export type StepAsk =
  /** The session broke: its error says why. */
  | "failed"
  /** A resident graph has loaded, or has answered its request. */
  | "parked"
  | "finished"
  /** Grant it memory. */
  | "grow"
  /** Do the spill operation it waits on. */
  | "spill"
  /** Start the read it offers. */
  | "read"
  /** It got somewhere: step again. */
  | "progress"
  /** It got nowhere, and will not until a stream or a read moves. */
  | "wait";

/**
 * Read off a step's status bits, the spill operation due (0 for none) and the length of the
 * read on offer (0 for none). An end comes before what the step also asked for, and a spill
 * operation before a read.
 */
export function stepAsk(status: number, spillOp: number, readLength: number): StepAsk {
  if (status & STEP_FAILED) return "failed";
  if (status & STEP_RESIDENT_READY) return "parked";
  if (status & STEP_FINISHED) return "finished";
  if (status & STEP_SPILL_EXEC) return spillOp === SPILL_OP_GROW ? "grow" : "spill";
  if (readLength > 0) return "read";
  return status & STEP_PROGRESS ? "progress" : "wait";
}
