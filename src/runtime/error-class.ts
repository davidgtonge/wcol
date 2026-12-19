/**
 * What a failure means for a job, as Rust's `ErrorClass` (`rust/wcol-data/src/error.rs`) says:
 * WCOL refuses the job, its input is invalid, infrastructure failed, or an invariant of the
 * engine broke. The class is set where the failure starts and travels beside the message;
 * decisions match on it, never on the message, which is for people.
 */
export type ErrorClass = "refused" | "bad_input" | "retryable" | "bug";

/** A failure WCOL classed where it started. */
export class WcolError extends Error {
  constructor(
    readonly errorClass: ErrorClass,
    message: string,
  ) {
    super(message);
  }
}

/**
 * The class a Wasm module reports by `ErrorClass::code`. A call that failed without recording
 * why (0), or a code this host does not know, broke the module's contract: a bug.
 */
export function errorClassOfCode(code: number): ErrorClass {
  switch (code) {
    case 1:
      return "refused";
    case 2:
      return "bad_input";
    case 3:
      return "retryable";
    default:
      return "bug";
  }
}

/**
 * A failure's class. One WCOL did not class came from the platform (an RPC, storage, an
 * isolate that went away), which another attempt may not meet.
 */
export function classOf(error: unknown): ErrorClass {
  return error instanceof WcolError ? error.errorClass : "retryable";
}

const CLASSES: ReadonlySet<unknown> = new Set<ErrorClass>(["refused", "bad_input", "retryable", "bug"]);

/** Whether `value`, read from storage or a receipt, names a class. */
export function isErrorClass(value: unknown): value is ErrorClass {
  return CLASSES.has(value);
}

/**
 * A failure as a receipt carries it across a Durable Object RPC, which keeps only an error's
 * message: its class rides beside it.
 */
export type ErrorReceipt = { error: string; errorClass: ErrorClass };

export function errorReceipt(error: unknown): ErrorReceipt {
  return { error: error instanceof Error ? error.message : String(error), errorClass: classOf(error) };
}

/** The failure a receipt reports, if it reports one. */
export function receiptError(receipt: { error?: string; errorClass?: unknown }): WcolError | undefined {
  if (!receipt.error) return undefined;
  return new WcolError(isErrorClass(receipt.errorClass) ? receipt.errorClass : "retryable", receipt.error);
}
