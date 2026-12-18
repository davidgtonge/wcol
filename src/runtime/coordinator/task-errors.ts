/** Prefix Rust puts on input errors that will fail again with the same bytes. */
export const FATAL_TASK_MARK = "wcol-fatal:";

/**
 * A task error the coordinator must not retry.
 * `dictionary_entry_too_large` and `single_row_too_large` are fatal even if a
 * host dropped the prefix, because another attempt reads the same values.
 */
export function isFatalTaskError(error: unknown): boolean {
  const message = error instanceof Error ? error.message : String(error);
  return (
    message.includes(FATAL_TASK_MARK) ||
    message.includes("dictionary_entry_too_large") ||
    message.includes("single_row_too_large")
  );
}

/**
 * Partial-state bytes the coordinator's finalizer accepts from each reducer, counted over all of
 * them together. `GROUP BY Title` with no LIMIT once sent the old engine's finalizer hundreds of
 * MB of groups, which it expanded in memory until the coordinator's isolate ran out, so the
 * budget was 8 MiB in all. The finalizer now merges in a table that spills to R2 past its
 * target, and the budget only stops a job that sends it most of its groups before the
 * coordinator merges them all. A reducer that cuts its groups to the LIMIT sends far less (Q39's
 * 1,010 kept groups are 250 KB), so the budget grows with the reducers rather than bounding how
 * many a plan has; reducers that cannot cut, such as COUNT(DISTINCT)'s pairs, send each group's
 * partial count (Q9's 128 sent 14 MB on full hits).
 */
export const FINALIZER_INPUT_BYTES_PER_REDUCER = 1024 * 1024;

/** The finalizer's input budget for `reducers` reducers: as for 8 at least, the budget before. */
export function finalizerInputBudget(reducers: number): number {
  return Math.max(8, reducers) * FINALIZER_INPUT_BYTES_PER_REDUCER;
}

/**
 * Counts bytes across every stream it wraps, and every input it is told of. Once the total
 * passes `maxBytes`, each stream errors, and `count` throws, with a fatal error (not retried:
 * another attempt sends the same groups). A failure of the wrapped body itself is prefixed
 * with `source`: the runtime's "ReadableStream received over RPC disconnected prematurely"
 * does not say which reducer went away.
 */
export function finalizerInputGuard(maxBytes: number): {
  wrap: (body: ReadableStream<Uint8Array>, source: string) => ReadableStream<Uint8Array>;
  /** Count an input the finalizer holds whole, such as a gathered task's output. */
  count: (bytes: number) => void;
  /** Bytes received so far, from every stream. */
  bytes: () => number;
} {
  let total = 0;
  const count = (bytes: number) => {
    total += bytes;
    if (total > maxBytes) {
      throw new Error(
        `${FATAL_TASK_MARK} the result is too large for a JSON response ` +
          `(its tasks sent more than ${maxBytes} bytes to the finalizer): add a LIMIT, or ask for Parquet output`,
      );
    }
  };
  const wrap = (body: ReadableStream<Uint8Array>, source: string) => {
    const reader = body.getReader();
    return new ReadableStream<Uint8Array>({
      async pull(controller) {
        let next: ReadableStreamReadResult<Uint8Array>;
        try {
          next = await reader.read();
        } catch (error) {
          const message = error instanceof Error ? error.message : String(error);
          throw new Error(`${source}: ${message}`);
        }
        if (next.done) {
          controller.close();
          return;
        }
        try {
          count(next.value.byteLength);
        } catch (tooLarge) {
          await reader.cancel(tooLarge).catch(() => undefined);
          throw tooLarge;
        }
        controller.enqueue(next.value);
      },
      cancel: (reason) => reader.cancel(reason),
    });
  };
  return { wrap, count, bytes: () => total };
}
