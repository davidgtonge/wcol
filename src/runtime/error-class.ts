/**
 * What a failure means for a job, as Rust's `ErrorClass` (`rust/wcol-data/src/error.rs`) says:
 * WCOL refuses the job, its input is invalid, infrastructure failed, or an invariant of the
 * engine broke. The class is set where the failure starts and travels beside the message;
 * decisions match on it, never on the message, which is for people.
 */
export type ErrorClass = "refused" | "bad_input" | "retryable" | "bug";

/**
 * A failure WCOL classed where it started. Every error WCOL itself throws is one
 * (`tests/architecture.test.ts` keeps a plain `Error` out of shipped code), so a failure with
 * no class is never WCOL's own: see `classOf`.
 */
export class WcolError extends Error {
  /** Set on a failure that only follows another: see `isSecondary`. */
  declare readonly secondary?: true;

  constructor(
    readonly errorClass: ErrorClass,
    message: string,
    options?: ErrorOptions & { readonly secondary?: boolean },
  ) {
    super(message, options);
    if (options?.secondary) this.secondary = true;
  }
}

/**
 * Whether `error` only follows another failure, such as a write to an edge that something else
 * closed: a job reports it only when it knows no cause. Set where the failure starts, and read
 * as a property for the reason `classOf` reads the class as one.
 */
export function isSecondary(error: unknown): boolean {
  return error instanceof Error && "secondary" in error && error.secondary === true;
}

/** `value`, which an invariant of the engine says is there: a bug where it is not. */
export function present<T>(value: T | undefined, what: string): T {
  if (value === undefined) throw new WcolError("bug", `${what} is missing`);
  return value;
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
 * A failure's class. WCOL classes every error it throws, so one with no class came from the
 * platform (an RPC, storage, an isolate that went away), which another attempt may not meet:
 * unlike Rust's bare message, which only WCOL's own code can make and so is a bug. Read as a
 * property: a Durable Object RPC that throws a `WcolError` hands its caller a plain `Error` with
 * the same properties (the Workers' `enhanced_error_serialization` flag; without it, the message
 * alone).
 *
 * JavaScript's own error types are not read as bugs, though WCOL's code can throw them: the
 * platform throws them too (a `fetch` that reached no server is a `TypeError`, an answer cut
 * short parses to a `SyntaxError`, an allocation the isolate has no room for is a `RangeError`),
 * and some of those have no boundary to be classed at.
 */
export function classOf(error: unknown): ErrorClass {
  const errorClass = error instanceof Error && "errorClass" in error ? error.errorClass : undefined;
  return isErrorClass(errorClass) ? errorClass : "retryable";
}

const CLASSES: ReadonlySet<unknown> = new Set<ErrorClass>(["refused", "bad_input", "retryable", "bug"]);

/** The HTTP status that answers a failure of `errorClass`, as the reducer server's `edge_failure_code` does. */
export function httpStatusOf(errorClass: ErrorClass): 400 | 422 | 503 | 500 {
  switch (errorClass) {
    case "bad_input":
      return 400;
    case "refused":
      return 422;
    case "retryable":
      return 503;
    case "bug":
      return 500;
  }
}

/**
 * The class of a server's answer of `status` that is no success: one that says to wait, or that
 * the server failed, another attempt may not meet; any other is the request's or the file's.
 */
export function classOfStatus(status: number): "retryable" | "bad_input" {
  return status === 408 || status === 425 || status === 429 || status >= 500 ? "retryable" : "bad_input";
}

/** Whether `value`, read from storage or a receipt, names a class. */
export function isErrorClass(value: unknown): value is ErrorClass {
  return CLASSES.has(value);
}

/** What a thrown value says: an error's message, or the value as text. */
export function messageOf(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

/**
 * A failure as data, for where an error cannot carry it: a stream over a Durable Object RPC,
 * whose reader learns only that it broke.
 */
export type ErrorReceipt = { error: string; errorClass: ErrorClass; secondary?: true };

export function errorReceipt(error: unknown): ErrorReceipt {
  return { error: messageOf(error), errorClass: classOf(error), ...(isSecondary(error) ? { secondary: true } : {}) };
}

/** The failure a receipt reports, if it reports one. */
export function receiptError(receipt: { error?: string; errorClass?: unknown; secondary?: unknown }): WcolError | undefined {
  if (!receipt.error) return undefined;
  const errorClass = isErrorClass(receipt.errorClass) ? receipt.errorClass : "retryable";
  return new WcolError(errorClass, receipt.error, { secondary: receipt.secondary === true });
}
