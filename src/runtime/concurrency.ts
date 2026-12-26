import { WcolError } from "./error-class.ts";

/** Run at most `max` tasks at once; the rest wait in arrival order. The one limiter for host work. */
export function createLimiter(max: number): <T>(run: () => Promise<T>) => Promise<T> {
  if (!Number.isInteger(max) || max < 1) throw new WcolError("bug", `concurrency limit must be a positive integer (got ${max})`);
  let active = 0;
  const waiters: Array<() => void> = [];
  return async function limit<T>(run: () => Promise<T>): Promise<T> {
    // A finishing task hands its permit straight to the oldest waiter, so a newcomer can
    // never take it first: `active` only drops when nobody waits.
    if (active < max) active += 1;
    else await new Promise<void>((resolve) => waiters.push(resolve));
    try {
      return await run();
    } finally {
      // Release in `finally` so a failed task never strands its permit.
      const next = waiters.shift();
      if (next) next();
      else active -= 1;
    }
  };
}

/** A promise and the calls that settle it. */
export type Deferred<T> = { readonly promise: Promise<T>; readonly resolve: (value: T) => void; readonly reject: (error: unknown) => void };

/** A promise settled from outside, observed so an unawaited rejection is never unhandled. */
export function deferred<T = void>(): Deferred<T> {
  let resolve!: (value: T) => void;
  let reject!: (error: unknown) => void;
  const promise = new Promise<T>((done, fail) => {
    resolve = done;
    reject = fail;
  });
  promise.catch(() => undefined);
  return { promise, resolve, reject };
}

/**
 * `work`, or the signal's reason once it aborts first: what `work` was waiting on may never
 * come. Work given up is still observed, so its own failure is never unhandled.
 */
export function untilAborted<T>(work: Promise<T>, signal: AbortSignal | undefined): Promise<T> {
  if (!signal) return work;
  return new Promise<T>((resolve, reject) => {
    const abort = () => reject(signal.reason);
    if (signal.aborted) abort();
    else signal.addEventListener("abort", abort, { once: true });
    work.then(resolve, reject).finally(() => signal.removeEventListener("abort", abort));
  });
}
