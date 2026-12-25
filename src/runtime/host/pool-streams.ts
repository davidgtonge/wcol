/** Streams into and out of a stream pool's ports. */
import type { StreamPool } from "./stream-pool.ts";
import { WcolError } from "../error-class.ts";

/**
 * The inputs of one attempt of a task, which can arrive before its pool opens. Each port takes
 * one stream, or is completed without one. The latch refuses what does not fit itself, since
 * the pool checks only once bound.
 */
export type PoolInputLatch = {
  /** How many input ports the task has. */
  readonly ports: number;
  accept(port: number, stream: ReadableStream<Uint8Array>): void;
  /** The port's producer has finished: a port that took no stream carries nothing. */
  complete(port: number): void;
  /** Take no more streams, and complete every port. */
  seal(): void;
  /**
   * Fail the attempt: its streams are cancelled, and a pool bound later starts failed instead of
   * waiting for inputs. The first error stays.
   */
  abort(error: unknown): void;
  bind(pool: InputPool): void;
};

type InputPool = Pick<StreamPool, "attachInput" | "sealInput" | "abort">;

type PoolInput =
  | { readonly kind: "waiting" }
  | { readonly kind: "accepted"; readonly stream: ReadableStream<Uint8Array> }
  | { readonly kind: "absent" };

export function createPoolInputLatch(ports: number): PoolInputLatch {
  if (ports < 1) throw new WcolError("bug", "a task that takes edges needs at least one input");
  const inputs = Array.from({ length: ports }, (): PoolInput => ({ kind: "waiting" }));
  let pool: InputPool | undefined;
  let sealed = false;
  let failure: { readonly error: unknown } | undefined;

  /** What `port` holds, unless the attempt failed or has no such port. */
  const inputAt = (port: number): PoolInput => {
    const input = inputs[port];
    if (!input) throw new WcolError("bug", `scan index ${port} is outside 0..${ports - 1}`);
    if (failure) throw failure.error;
    return input;
  };
  const complete = (port: number): void => {
    if (inputAt(port).kind !== "waiting") return;
    inputs[port] = { kind: "absent" };
    pool?.sealInput(port);
  };

  return {
    ports,
    accept(port, stream) {
      const { kind } = inputAt(port);
      if (sealed) throw new WcolError("bug", "acceptScanEdge after seal");
      if (kind === "accepted") throw new WcolError("bug", `duplicate acceptScanEdge for scan ${port}`);
      if (kind === "absent") throw new WcolError("bug", `acceptScanEdge for completed scan ${port}`);
      inputs[port] = { kind: "accepted", stream };
      pool?.attachInput(port, stream);
    },
    complete,
    seal() {
      if (failure) throw failure.error;
      sealed = true;
      for (const port of inputs.keys()) complete(port);
    },
    abort(error) {
      if (failure) return;
      failure = { error };
      for (const input of inputs) {
        // A stream the pool is reading is locked: the pool's own abort cancels it.
        if (input.kind === "accepted") void input.stream.cancel(error).catch(() => undefined);
      }
      pool?.abort(error);
    },
    bind(next) {
      if (pool) throw new WcolError("bug", "pool input latch is already bound");
      pool = next;
      if (failure) {
        next.abort(failure.error);
        return;
      }
      for (const [port, input] of inputs.entries()) {
        if (input.kind === "accepted") next.attachInput(port, input.stream);
        else if (input.kind === "absent") next.sealInput(port);
      }
    },
  };
}

/** A promise settled from outside, observed so an unawaited rejection is never unhandled. */
function settleable(): { promise: Promise<void>; resolve: () => void; reject: (error: unknown) => void } {
  let resolve!: () => void;
  let reject!: (error: unknown) => void;
  const promise = new Promise<void>((done, fail) => {
    resolve = done;
    reject = fail;
  });
  promise.catch(() => undefined);
  return { promise, resolve, reject };
}

/**
 * Forward a pool output to a hash partition RPC once its first byte arrives; a partition
 * with no rows opens nothing. Resolves when the consumer has drained the source; rejects
 * when the source fails, the consumer cancels, or `onFirstByte` fails (the source is then
 * cancelled, which fails the pool).
 */
export async function hashScanOutputStream(
  source: ReadableStream<Uint8Array>,
  onFirstByte: (body: ReadableStream<Uint8Array>) => void | Promise<void>,
): Promise<void> {
  const reader = source.getReader();
  try {
    let lead: Uint8Array | undefined;
    while (!lead) {
      const first = await reader.read();
      if (first.done) return;
      if (first.value.byteLength > 0) lead = first.value;
    }
    const drained = settleable();
    const body = new ReadableStream<Uint8Array>({
      async pull(controller) {
        if (lead) {
          controller.enqueue(lead);
          lead = undefined;
          return;
        }
        try {
          const next = await reader.read();
          if (next.done) {
            controller.close();
            drained.resolve();
          } else if (next.value.byteLength > 0) {
            controller.enqueue(next.value);
          }
        } catch (error) {
          controller.error(error);
          drained.reject(error);
        }
      },
      cancel(reason) {
        drained.reject(reason ?? new WcolError("retryable", "hash scan output cancelled"));
        return reader.cancel(reason).catch(() => undefined);
      },
    });
    try {
      await onFirstByte(body);
      await drained.promise;
    } catch (error) {
      await reader.cancel(error).catch(() => undefined);
      throw error;
    }
  } finally {
    reader.releaseLock();
  }
}

/** Pump a producer stream into one writer, chunk by chunk, awaiting each write. */
export async function pumpReadableToWriter(
  source: ReadableStream<Uint8Array>,
  writer: WritableStreamDefaultWriter<Uint8Array>,
  signal?: AbortSignal,
  trackReaders?: Set<ReadableStreamDefaultReader<Uint8Array>>,
): Promise<void> {
  const reader = source.getReader();
  trackReaders?.add(reader);
  try {
    for (;;) {
      if (signal?.aborted) throw signal.reason ?? new WcolError("retryable", "pumpReadableToWriter aborted");
      const result = await reader.read();
      if (result.done) break;
      if (result.value.byteLength > 0) await writer.write(result.value);
    }
    await writer.close();
  } catch (error) {
    await writer.abort(error).catch(() => undefined);
    throw error;
  } finally {
    trackReaders?.delete(reader);
    reader.releaseLock();
  }
}
