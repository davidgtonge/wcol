import { strict as assert } from "node:assert";
import { describe, it } from "node:test";
import { createBoundedBytePipe, drainReadable } from "../src/runtime/host/ports/rpc.ts";
import { createSharedBytePool } from "../src/runtime/host/shared-byte-pool.ts";
import { pumpSyntheticBytes } from "./helpers/streams.ts";

describe("bounded byte pipe", () => {
  it("transfers all bytes", async () => {
    const pipe = createBoundedBytePipe({ maxBufferedBytes: 64 * 1024 });
    const pump = pumpSyntheticBytes(pipe.writable, 500_000, 17_000);
    const drained = drainReadable(pipe.readable);
    await pump;
    const n = await drained;
    assert.equal(n, 500_000);
    assert.equal(pipe.metrics().bytesWritten, 500_000);
    assert.equal(pipe.metrics().bytesRead, 500_000);
  });

  it("limits buffered bytes when the consumer is slow", async () => {
    const cap = 128 * 1024;
    const pipe = createBoundedBytePipe({ maxBufferedBytes: cap });
    const total = 4 * 1024 * 1024;
    const pump = pumpSyntheticBytes(pipe.writable, total, 64 * 1024);
    const drained = drainReadable(pipe.readable, { delayMs: 5 });
    await Promise.all([pump, drained]);
    assert.equal(pipe.metrics().bytesRead, total);
    assert.ok(
      pipe.metrics().peakBufferedBytes <= cap + 64 * 1024,
      `peak ${pipe.metrics().peakBufferedBytes} exceeded cap ${cap}`,
    );
  });

  it("shares a byte pool across pipes and releases on drain", async () => {
    const pool = createSharedBytePool(8 * 1024);
    const pipes = [0, 1, 2, 3].map(() =>
      createBoundedBytePipe({ maxBufferedBytes: 64 * 1024, pool }),
    );
    const pumps = pipes.map((pipe) => pumpSyntheticBytes(pipe.writable, 16 * 1024, 1024));
    const drains = pipes.map((pipe) => drainReadable(pipe.readable, { delayMs: 1 }));
    await Promise.all([...pumps, ...drains]);
    assert.ok(pool.peakUsed <= 8 * 1024, `peak ${pool.peakUsed}`);
    assert.equal(pool.used, 0);
  });

  it("releases the pool on abort", async () => {
    const pool = createSharedBytePool(4096);
    const pipe = createBoundedBytePipe({ maxBufferedBytes: 64 * 1024, pool });
    const writer = pipe.writable.getWriter();
    await writer.write(new Uint8Array(1000));
    assert.equal(pool.used, 1000);
    await writer.abort();
    assert.equal(pool.used, 0);
  });

  it("an abort fails a writer blocked on the cap, whose bytes it dropped, and errors the readable", async () => {
    const pool = createSharedBytePool(64 * 1024);
    const pipe = createBoundedBytePipe({ maxBufferedBytes: 1000, pool });
    const writer = pipe.writable.getWriter();
    const blocked = writer.write(new Uint8Array(2000));
    await new Promise((resolve) => setTimeout(resolve, 0));
    assert.equal(pipe.metrics().blockedWriters, 1);
    pipe.abort(new Error("scan aborted"));
    await assert.rejects(blocked, /closed bounded pipe \(abort: scan aborted\)/);
    assert.deepEqual([pool.used, pipe.metrics().blockedWriters], [0, 0]);
    // A cut edge must not read as a complete one.
    await assert.rejects(drainReadable(pipe.readable), /scan aborted/);
    await assert.rejects(writer.write(new Uint8Array(1)), /closed bounded pipe \(abort: scan aborted\)/);
  });

  it("a close after a cut fails as a write does: the reader did not get every byte", async () => {
    const aborted = createBoundedBytePipe({ maxBufferedBytes: 1000 });
    const writer = aborted.writable.getWriter();
    await writer.write(new Uint8Array(10));
    aborted.abort(new Error("scan aborted"));
    await assert.rejects(writer.close(), /closed bounded pipe \(abort: scan aborted\)/);
    const cancelled = createBoundedBytePipe({ maxBufferedBytes: 1000 });
    await cancelled.readable.cancel(new Error("its reducer went away"));
    await assert.rejects(cancelled.writable.getWriter().close(), /closed bounded pipe \(cancel: its reducer went away\)/);
  });

  it("the first cut is the one told", async () => {
    const pipe = createBoundedBytePipe({ maxBufferedBytes: 1000 });
    await pipe.readable.cancel(new Error("its reducer went away"));
    pipe.abort(new Error("scan aborted"));
    await assert.rejects(pipe.writable.getWriter().write(new Uint8Array(1)), /\(cancel: its reducer went away\)/);
  });

  it("a reader that cancels while it waits for bytes is answered", async () => {
    const pool = createSharedBytePool(4096);
    const pipe = createBoundedBytePipe({ maxBufferedBytes: 1000, pool });
    const reader = pipe.readable.getReader();
    const reading = reader.read();
    await new Promise((resolve) => setTimeout(resolve, 0));
    await reader.cancel(new Error("its reducer went away"));
    assert.equal((await reading).done, true);
  });

  it("a pipe its writer closed is still cut while bytes wait, and not once they are taken", async () => {
    const pool = createSharedBytePool(4096);
    const waiting = createBoundedBytePipe({ maxBufferedBytes: 1000, pool });
    const writer = waiting.writable.getWriter();
    await writer.write(new Uint8Array(10));
    await writer.close();
    waiting.abort(new Error("scan aborted"));
    assert.equal(pool.used, 0);
    await assert.rejects(drainReadable(waiting.readable), /scan aborted/);
    const taken = createBoundedBytePipe({ maxBufferedBytes: 1000, pool });
    const other = taken.writable.getWriter();
    await other.write(new Uint8Array(10));
    await other.close();
    const reader = taken.readable.getReader();
    assert.equal((await reader.read()).value?.byteLength, 10);
    taken.abort(new Error("scan aborted"));
    assert.equal((await reader.read()).done, true);
  });
});
