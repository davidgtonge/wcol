import { strict as assert } from "node:assert";
import { describe, it } from "node:test";
import { createPoolInputLatch } from "../src/runtime/host/pool-streams.ts";
import { chunksOf, readableFrom } from "./helpers/streams.ts";

/** A pool that keeps what its latch gives each port. */
function inputPool() {
  const attached = new Map<number, ReadableStream<Uint8Array>>();
  const absent: number[] = [];
  const aborts: unknown[] = [];
  return {
    attached,
    absent,
    aborts,
    attachInput: (port: number, stream: ReadableStream<Uint8Array>) => void attached.set(port, stream),
    sealInput: (port: number) => void absent.push(port),
    abort: (reason?: unknown) => void aborts.push(reason),
  };
}

/** A stream that never ends, and why it was cancelled. */
function openStream() {
  const cancelled: unknown[] = [];
  const stream = new ReadableStream<Uint8Array>({ cancel: (reason) => void cancelled.push(reason) }, { highWaterMark: 0 });
  return { stream, cancelled };
}

const bytes = (value: number) => readableFrom([new Uint8Array([value])]);

describe("pool input latch", () => {
  it("does not treat an accepted stream as ended: the pool reads it, whenever it is bound", async () => {
    const latch = createPoolInputLatch(3);
    const pool = inputPool();
    latch.accept(0, bytes(7));
    latch.bind(pool);
    assert.deepEqual([...pool.attached.keys()], [0]);
    assert.deepEqual(pool.absent, []);
    latch.accept(2, bytes(9));
    assert.deepEqual([...pool.attached.keys()], [0, 2]);
    assert.deepEqual(await chunksOf(pool.attached.get(0)!), [new Uint8Array([7])]);
    assert.deepEqual(await chunksOf(pool.attached.get(2)!), [new Uint8Array([9])]);
    assert.deepEqual(pool.absent, []);
  });

  for (const bound of [false, true]) {
    const when = bound ? "once bound" : "before its pool opens";

    it(`refuses a port it does not have, a duplicate, and a completed port ${when}`, () => {
      const latch = createPoolInputLatch(2);
      const pool = inputPool();
      if (bound) latch.bind(pool);
      for (const port of [-1, 2, 0.5]) {
        assert.throws(() => latch.accept(port, bytes(1)), /outside 0\.\.1/);
        assert.throws(() => latch.complete(port), /outside 0\.\.1/);
      }
      const first = bytes(1);
      latch.accept(0, first);
      assert.throws(() => latch.accept(0, bytes(2)), /duplicate/);
      latch.complete(1);
      assert.throws(() => latch.accept(1, bytes(2)), /completed/);
      if (!bound) latch.bind(pool);
      assert.deepEqual([...pool.attached], [[0, first]]);
      assert.deepEqual(pool.absent, [1]);
    });

    it(`refuses a stream after its seal, which completes only the ports without one, ${when}`, () => {
      const latch = createPoolInputLatch(3);
      const pool = inputPool();
      if (bound) latch.bind(pool);
      latch.accept(1, bytes(1));
      latch.seal();
      assert.throws(() => latch.accept(2, bytes(2)), /after seal/);
      if (!bound) latch.bind(pool);
      assert.deepEqual([...pool.attached.keys()], [1]);
      assert.deepEqual(pool.absent, [0, 2]);
    });

    it(`cancels what it accepted and refuses the rest once aborted ${when}`, () => {
      const latch = createPoolInputLatch(2);
      const pool = inputPool();
      if (bound) latch.bind(pool);
      const { stream, cancelled } = openStream();
      latch.accept(0, stream);
      const failure = new Error("scan failed");
      latch.abort(failure);
      latch.abort(new Error("a later failure"));
      assert.deepEqual(cancelled, [failure]);
      assert.throws(() => latch.accept(1, bytes(1)), failure);
      assert.throws(() => latch.complete(1), failure);
      assert.throws(() => latch.seal(), failure);
      if (!bound) latch.bind(pool);
      assert.deepEqual(pool.aborts, [failure]);
      assert.deepEqual(pool.absent, [], "a failed attempt's unfinished ports are not empty ones");
      assert.equal(pool.attached.size, bound ? 1 : 0);
    });
  }

  it("completing a port leaves the stream it accepted", async () => {
    const latch = createPoolInputLatch(2);
    const pool = inputPool();
    latch.bind(pool);
    latch.accept(0, bytes(3));
    latch.complete(1);
    latch.complete(0);
    latch.complete(1);
    assert.deepEqual(pool.absent, [1]);
    assert.deepEqual(await chunksOf(pool.attached.get(0)!), [new Uint8Array([3])]);
  });
});
