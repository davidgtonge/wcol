/**
 * Calls between two workers over a message port: each is answered with its value, or its error,
 * which keeps its class (a posted `Error` loses it).
 */

import { errorReceipt, messageOf, receiptError, WcolError, type ErrorReceipt } from "../runtime/error-class.ts";

/** A message port, or a worker as one. */
export type Port = {
  postMessage(message: unknown, transfer: Transferable[]): void;
  addEventListener(type: "message", listener: (event: MessageEvent) => void): void;
};
type Call = { call: number; method: string; args: unknown };
type Reply = { reply: number; value: unknown } | { reply: number; failed: ErrorReceipt };

/** What a call moves to the other side: a value, and the buffers, streams and ports in it that are given away. */
export type Moved<T> = { value: T; transfer: Transferable[] };
export const moved = <T>(value: T, ...transfer: Transferable[]): Moved<T> => ({ value, transfer });
/** Bytes nothing else holds, given away: copied first only where their buffer holds others too. */
export function givenBytes(bytes: Uint8Array): Moved<Uint8Array> {
  const own = bytes.byteLength === bytes.buffer.byteLength ? bytes : bytes.slice();
  return moved(own, own.buffer as ArrayBuffer);
}
/** Bytes their holder keeps, which giving away would empty: a copy is given instead. */
export function copiedBytes(bytes: Uint8Array): Moved<Uint8Array> {
  const copy = bytes.slice();
  return moved(copy, copy.buffer);
}

/**
 * A stream as a thread sent it: an edge to another thread, or a task's output to the query
 * worker's finalizer. A failure crosses with a stream as a copy, without its class or mark, and
 * whatever cut the stream is its sender's failure, which the sender's thread reports itself
 * through its call, class and all: to what reads the stream here it only follows that one.
 */
export function fromThread(stream: ReadableStream<Uint8Array>): ReadableStream<Uint8Array> {
  const reader = stream.getReader();
  return new ReadableStream<Uint8Array>(
    {
      async pull(controller) {
        const next = await reader.read().catch((error: unknown) => {
          throw new WcolError("retryable", messageOf(error), { cause: error, secondary: true });
        });
        if (next.done) controller.close();
        else controller.enqueue(next.value);
      },
      cancel: (reason) => reader.cancel(reason),
    },
    // Read only what the reader asks for: the sender's pipe bounds what waits.
    { highWaterMark: 0 },
  );
}

/** The methods one side answers. */
export type Methods = Record<string, (args: never) => Promise<Moved<unknown>>>;
type Arguments<M extends Methods, K extends keyof M> = Parameters<M[K]>[0];
type Answer<M extends Methods, K extends keyof M> = Awaited<ReturnType<M[K]>>["value"];
/** Calls the other side's methods `M`. */
export type Caller<M extends Methods> = <K extends keyof M & string>(method: K, args: Arguments<M, K>, transfer?: Transferable[]) => Promise<Answer<M, K>>;

/** Answer `port`'s calls with `methods`, and call the other side's. */
export function connect<Theirs extends Methods>(port: Port, methods: Methods): Caller<Theirs> {
  const waiting = new Map<number, { resolve(value: unknown): void; reject(error: unknown): void }>();
  let calls = 0;
  const answer = async ({ call, method, args }: Call): Promise<void> => {
    try {
      const run = methods[method];
      if (!run) throw new WcolError("bug", `no method ${method}`);
      const { value, transfer } = await run(args as never);
      port.postMessage({ reply: call, value }, transfer);
    } catch (error) {
      port.postMessage({ reply: call, failed: errorReceipt(error) }, []);
    }
  };
  port.addEventListener("message", ({ data }: MessageEvent<Call | Reply>) => {
    if ("call" in data) {
      void answer(data);
      return;
    }
    const waiter = waiting.get(data.reply);
    waiting.delete(data.reply);
    if ("failed" in data) waiter?.reject(receiptError(data.failed) ?? new WcolError("bug", "a call failed without a message"));
    else waiter?.resolve(data.value);
  });
  return (method, args, transfer = []) =>
    new Promise((resolve, reject) => {
      const call = calls++;
      waiting.set(call, { resolve: resolve as (value: unknown) => void, reject });
      port.postMessage({ call, method, args }, transfer);
    });
}
