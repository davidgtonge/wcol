/**
 * Shared byte budget: charge actual buffered chunks, not a pipe's lifetime cap.
 * Waiters are FIFO. A chunk larger than the pool is an error, not a stall.
 */

import { WcolError } from "../error-class.ts";

export type SharedBytePool = {
  readonly maxBytes: number;
  readonly used: number;
  readonly peakUsed: number;
  tryAcquire(bytes: number): boolean;
  acquire(bytes: number): Promise<void>;
  release(bytes: number): void;
  abort(reason?: unknown): void;
};

export function createSharedBytePool(maxBytes: number): SharedBytePool {
  if (maxBytes < 1) throw new WcolError("bug", "byte pool must be positive");
  let used = 0;
  let peakUsed = 0;
  const waiters: Array<() => void> = [];
  let aborted: unknown = null;

  const wake = () => {
    const pending = waiters.splice(0);
    for (const resolve of pending) resolve();
  };

  const tryAcquire = (bytes: number): boolean => {
    if (bytes < 0) throw new WcolError("bug", "byte pool acquire must be non-negative");
    if (bytes === 0) return true;
    if (bytes > maxBytes) {
      throw new WcolError("bug", `chunk is ${bytes} bytes and the byte pool is ${maxBytes}`);
    }
    if (aborted) throw aborted;
    if (used + bytes > maxBytes) return false;
    used += bytes;
    if (used > peakUsed) peakUsed = used;
    return true;
  };

  return {
    maxBytes,
    get used() {
      return used;
    },
    get peakUsed() {
      return peakUsed;
    },
    tryAcquire,
    async acquire(bytes: number) {
      for (;;) {
        if (aborted) throw aborted;
        if (tryAcquire(bytes)) return;
        await new Promise<void>((resolve) => waiters.push(resolve));
      }
    },
    release(bytes: number) {
      if (bytes <= 0) return;
      // A pipe gives back what it queued, once: more than is held was given back twice.
      if (bytes > used) throw new WcolError("bug", `byte pool given back ${bytes} bytes of the ${used} it holds`);
      used -= bytes;
      wake();
    },
    abort(reason?: unknown) {
      aborted ??= reason ?? new WcolError("retryable", "byte pool aborted");
      wake();
    },
  };
}

