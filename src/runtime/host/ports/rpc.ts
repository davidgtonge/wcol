/**
 * Bounded byte pipe for WCS1 transport.
 * Producer `write` blocks when local buffered bytes exceed the cap, or when a
 * shared {@link SharedBytePool} is full. Pool bytes are released when the
 * consumer dequeues, or on cancel/abort.
 */

import { WcolError } from "../../error-class.ts";

type SharedBytePool = {
  acquire(bytes: number): Promise<void>;
  release(bytes: number): void;
};

/**
 * How a pipe ended. A cut drops what was queued, so only the first is told; a pipe its writer
 * closed can still be cut while bytes wait for the reader.
 *
 *     open ──> closed
 *       └────────┴──> cut
 */
type End =
  | { readonly kind: "open" }
  /** The writer closed it: the reader takes what is queued, then meets the end. */
  | { readonly kind: "closed" }
  /** Aborted by its owner or its writer, or cancelled by its reader. */
  | { readonly kind: "cut"; readonly action: "abort" | "cancel"; readonly reason: unknown };

type BoundedBytePipeMetrics = {
  peakBufferedBytes: number;
  bytesWritten: number;
  bytesRead: number;
  bufferedBytes: number;
  capacity: number;
  blockedWriters: number;
};

export type BoundedBytePipe = {
  readable: ReadableStream<Uint8Array>;
  writable: WritableStream<Uint8Array>;
  /**
   * Fail the pipe now, also while a write is blocked on the cap. `writable.abort()` waits
   * for that write, which only a reader can release. Queued bytes are dropped and the
   * readable errors with `reason`: a reader must not take a cut edge for a complete one.
   */
  abort: (reason?: unknown) => void;
  metrics: () => BoundedBytePipeMetrics;
};

export type BoundedBytePipeOptions = {
  maxBufferedBytes: number;
  pool?: SharedBytePool;
  /** Names the pipe in its errors, eg. `scan-3-p1`. */
  owner?: string;
};

function reasonText(reason: unknown, fallback: string): string {
  return reason instanceof Error ? reason.message : String(reason ?? fallback);
}

export function createBoundedBytePipe(options: BoundedBytePipeOptions): BoundedBytePipe {
  const cap = options.maxBufferedBytes;
  const shared = options.pool;
  const owner = options.owner ?? "bounded byte pipe";
  if (cap < 1) throw new WcolError("bug", "maxBufferedBytes must be >= 1");
  /** The bytes queued: the pipe's own count, and what it holds of the shared pool. */
  let buffered = 0;
  let peakBuffered = 0;
  let bytesWritten = 0;
  let bytesRead = 0;
  const queue: Uint8Array[] = [];
  let end: End = { kind: "open" };
  let readWait: (() => void) | null = null;
  let writeWait: (() => void) | null = null;
  let readController: ReadableStreamDefaultController<Uint8Array> | undefined;

  /** `end` as it is now: a check TypeScript has narrowed is not made again after an await. */
  const isOpen = () => end.kind === "open";

  const closedError = (): Error => {
    const detail = end.kind === "cut" ? ` (${end.action}: ${reasonText(end.reason, end.action)})` : "";
    // Whatever closed the pipe is the failure; this write only met it.
    return new WcolError("retryable", `write to closed bounded pipe${detail} [${owner}]`, { secondary: true });
  };

  const notifyRead = () => {
    readWait?.();
    readWait = null;
  };
  const notifyWrite = () => {
    writeWait?.();
    writeWait = null;
  };

  const dequeue = (): Uint8Array | undefined => {
    const chunk = queue.shift();
    if (!chunk) return undefined;
    buffered -= chunk.byteLength;
    bytesRead += chunk.byteLength;
    if (chunk.byteLength > 0) shared?.release(chunk.byteLength);
    notifyWrite();
    return chunk;
  };

  /** The one way a pipe is cut; false if it already was, or had ended with every byte taken. */
  const cut = (action: "abort" | "cancel", reason: unknown): boolean => {
    if (end.kind === "cut" || (end.kind === "closed" && queue.length === 0)) return false;
    end = { kind: "cut", action, reason };
    if (buffered > 0) shared?.release(buffered);
    buffered = 0;
    queue.length = 0;
    // The reader is told by its stream, which errors or is cancelled; a writer waiting for room, here.
    readWait = null;
    notifyWrite();
    return true;
  };

  const abort = (reason?: unknown) => {
    if (!cut("abort", reason)) return;
    try {
      readController?.error(reason ?? new WcolError("retryable", `${owner} aborted`));
    } catch {
      // The readable had already ended; there is no reader left to tell.
    }
  };

  const readable = new ReadableStream<Uint8Array>(
    {
      start(controller) {
        readController = controller;
      },
      pull(controller) {
        const chunk = dequeue();
        if (chunk) {
          controller.enqueue(chunk);
          return;
        }
        if (!isOpen()) {
          controller.close();
          return;
        }
        readWait = () => {
          const next = dequeue();
          if (next) controller.enqueue(next);
          else if (!isOpen()) controller.close();
        };
      },
      cancel(reason) {
        cut("cancel", reason);
      },
    },
    { highWaterMark: 0 },
  );

  const writable = new WritableStream<Uint8Array>({
    async write(chunk) {
      if (!isOpen()) throw closedError();
      if (shared && chunk.byteLength > 0) {
        await shared.acquire(chunk.byteLength);
        if (!isOpen()) {
          shared.release(chunk.byteLength);
          throw closedError();
        }
      }
      bytesWritten += chunk.byteLength;
      queue.push(chunk);
      buffered += chunk.byteLength;
      peakBuffered = Math.max(peakBuffered, buffered);
      notifyRead();
      while (buffered > cap && isOpen()) {
        await new Promise<void>((resolve) => {
          writeWait = resolve;
        });
      }
      // Cut while it waited for room: its bytes were dropped with the rest.
      if (!isOpen()) throw closedError();
    },
    close() {
      // The reader did not get every byte: the writer must not take the edge for a whole one.
      if (!isOpen()) throw closedError();
      end = { kind: "closed" };
      notifyRead();
    },
    abort,
  });

  return {
    readable,
    writable,
    abort,
    metrics: () => ({
      peakBufferedBytes: peakBuffered,
      bytesWritten,
      bytesRead,
      bufferedBytes: buffered,
      capacity: cap,
      blockedWriters: writeWait ? 1 : 0,
    }),
  };
}

export async function drainReadable(
  readable: ReadableStream<Uint8Array>,
  options?: { delayMs?: number },
): Promise<number> {
  const reader = readable.getReader();
  let total = 0;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      total += value.byteLength;
      if (options?.delayMs) {
        await new Promise((r) => setTimeout(r, options.delayMs));
      }
    }
  } finally {
    reader.releaseLock();
  }
  return total;
}
