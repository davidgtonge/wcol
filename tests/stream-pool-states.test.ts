/**
 * A stream pool's life, one transition a test: how it runs, parks, answers, ends and closes,
 * and what each does to whoever waits on it. The Wasm is scripted (`helpers/scripted-pool.ts`):
 * the tests that run real programs cannot choose the moment of an abort or a close.
 */
import assert from "node:assert/strict";
import { describe, test } from "node:test";
import { WcolError } from "../src/runtime/error-class.ts";
import { SPILL_OP_GROW } from "../src/runtime/host/pool-step.ts";
import { SPILL_OP_RUN_PUT } from "../src/runtime/host/spill-r2-pool-driver.ts";
import { createStreamPool, type CreateStreamPoolOptions, type StreamPool } from "../src/runtime/host/stream-pool.ts";
import { FINISHED, PARKED, PROGRESS, RUNNABLE, SPILL, scriptedPool, type ScriptedPool } from "./helpers/scripted-pool.ts";

/** Until every microtask, and every yield already asked for, has run. */
const turn = () => new Promise<void>((resolve) => setImmediate(resolve));
const turns = async (n: number) => {
  for (let i = 0; i < n; i++) await turn();
};

type Shape = { inputs?: number; outputs?: number; resident?: boolean };

function open(
  shape: Shape,
  step: (pool: ScriptedPool, n: number) => number,
  options: Partial<CreateStreamPoolOptions> = {},
): { pool: StreamPool; script: ScriptedPool } {
  const script = scriptedPool(shape, step);
  const pool = createStreamPool({
    graph: { program: new Uint8Array([1]) },
    inputs: shape.inputs ?? 0,
    outputs: shape.outputs ?? 0,
    wasm: script.wasm,
    yieldToEventLoop: turn,
    ...options,
  });
  return { pool, script };
}

/** A growth's plan as Rust writes it (`ffi/pool/op.rs`): `extra` bytes to keep, for rows the task spills if refused or for others. */
function growPlan(extra: number, orSpillRows: boolean): Uint8Array {
  const plan = new Uint8Array(17);
  new DataView(plan.buffer).setBigUint64(0, BigInt(extra), true);
  plan[16] = Number(orSpillRows);
  return plan;
}

/** What a promise has come to by the end of this turn. */
async function fate(promise: Promise<unknown>): Promise<unknown> {
  let seen: unknown = "pending";
  promise.then(
    () => (seen = "resolved"),
    (error: unknown) => (seen = error),
  );
  await turn();
  return seen;
}

/** A promise settled by the test. */
function held<T = void>(): { promise: Promise<T>; resolve: (value: T) => void; reject: (error: unknown) => void } {
  let resolve!: (value: T) => void;
  let reject!: (error: unknown) => void;
  const promise = new Promise<T>((done, failed) => {
    resolve = done;
    reject = failed;
  });
  return { promise, resolve, reject };
}

const freed = (script: ScriptedPool): number => script.calls.filter((call) => call === "free").length;

describe("a pool that runs to its end", () => {
  test("finishes once, and takes no step after", async () => {
    const { pool, script } = open({ outputs: 1 }, (wasm, n) => (n < 3 ? PROGRESS | RUNNABLE : wasm.finish()));
    await pool.finished;
    await pool.ready;
    assert.equal(script.steps(), 4);
    pool.wake();
    await turns(2);
    assert.equal(script.steps(), 4);
    await pool.close();
    assert.equal(freed(script), 1);
  });

  test("its outputs are read to their ends after it has finished", async () => {
    const { pool } = open({ outputs: 2 }, (wasm) => {
      wasm.publish(1, [1, 2, 3]);
      return wasm.finish();
    });
    await pool.finished;
    const [empty, full] = pool.outputStreams.map((stream) => stream.getReader());
    assert.deepEqual(await full!.read(), { done: false, value: new Uint8Array([1, 2, 3]) });
    assert.equal((await full!.read()).done, true);
    assert.equal((await empty!.read()).done, true);
    await pool.close();
  });

  test("an output waits for news of its own port", async () => {
    const { pool } = open({ outputs: 2 }, (wasm, n) => {
      if (n === 0) return RUNNABLE;
      if (n === 1) wasm.publish(0, [9]);
      return n < 3 ? RUNNABLE : wasm.finish();
    });
    const [first, second] = pool.outputStreams.map((stream) => stream.getReader().read());
    await turns(3);
    assert.equal(await fate(first!), "pending");
    pool.wake();
    assert.deepEqual(await first, { done: false, value: new Uint8Array([9]) });
    assert.equal(await fate(second!), "pending");
    pool.wake();
    await turns(2);
    pool.wake();
    assert.equal((await second!).done, true);
    await pool.finished;
    await pool.close();
  });

  test("a late abort leaves it finished, and ends the writes it holds", async () => {
    const { pool } = open({ inputs: 1 }, (_, n) => (n === 0 ? RUNNABLE : FINISHED));
    const writer = pool.inputStreams[0]!.getWriter();
    writer.closed.catch(() => undefined);
    // It fills the slot, which no step frees.
    const writing = writer.write(new Uint8Array(1));
    await pool.finished;
    assert.equal(await fate(writing), "pending");
    const stop = new Error("the attempt was abandoned");
    pool.abort(stop);
    assert.equal(await fate(writing), stop);
    assert.equal(await fate(pool.finished), "resolved");
    assert.equal(await fate(pool.ready), "resolved");
    await pool.close();
  });
});

describe("a pool that fails", () => {
  test("by its step: all who wait are told the class and the words Wasm gave", async () => {
    const { pool, script } = open({ inputs: 1, outputs: 1 }, (wasm, n) =>
      n === 0 ? RUNNABLE : wasm.fail("too many groups", 1),
    );
    const writer = pool.inputStreams[0]!.getWriter();
    writer.closed.catch(() => undefined);
    const reading = pool.outputStreams[0]!.getReader().read();
    const writing = writer.write(new Uint8Array(1));
    const told = await Promise.allSettled([pool.finished, pool.ready, reading, writing]);
    const [failure, ...others] = told.map((waiter) => waiter.status === "rejected" && (waiter.reason as unknown));
    assert.ok(failure instanceof WcolError);
    assert.equal(failure.errorClass, "refused");
    assert.equal(failure.message, "too many groups");
    assert.ok(others.every((reason) => reason === failure));
    const steps = script.steps();
    pool.wake();
    await turns(2);
    assert.equal(script.steps(), steps, "a failed pool takes no step");
    await pool.close();
    assert.equal(freed(script), 1);
  });

  test("by a read, whether it rejects, throws, or is refused when it lands", async () => {
    const lost = new Error("the object is gone");
    const readers: [string, CreateStreamPoolOptions["readAt"], RegExp][] = [
      ["rejects", () => Promise.reject(lost), /object is gone/],
      ["throws", () => { throw lost; }, /object is gone/],
      ["is refused", () => new Uint8Array(4), /not the bytes asked for/],
    ];
    for (const [how, readAt, expected] of readers) {
      const { pool, script } = open({ outputs: 1 }, (wasm, n) => {
        if (n === 0) wasm.offerRead({ ticket: 3, source: 0, offset: 0, length: 4 });
        if (how === "is refused") wasm.refusal = "not the bytes asked for";
        return RUNNABLE;
      }, { readAt });
      await assert.rejects(pool.finished, expected, how);
      await pool.close();
      assert.equal(freed(script), 1, how);
    }
  });

  test("when it needs a read or a spill its host has no way to do", async () => {
    const reading = open({ outputs: 1 }, (wasm) => {
      wasm.offerRead({ ticket: 1, source: 0, offset: 0, length: 16 });
      return RUNNABLE;
    });
    await assert.rejects(reading.pool.finished, /pending ReadAt \(16 bytes\) but no readAt handler/);
    const spilling = open({ outputs: 1 }, (wasm) => {
      wasm.spillOp = SPILL_OP_RUN_PUT;
      return SPILL;
    });
    await assert.rejects(spilling.pool.finished, /this host does not spill/);
    await Promise.all([reading.pool.close(), spilling.pool.close()]);
  });

  test("before its first step takes none", async () => {
    const { pool, script } = open({ outputs: 1 }, () => PROGRESS);
    pool.abort(new Error("already failed"));
    await assert.rejects(pool.finished, /already failed/);
    await turns(2);
    assert.equal(script.steps(), 0);
    await pool.close();
  });

  test("while its loop yields takes no more, and is not freed until the yield is over", async () => {
    const yielding = held();
    const { pool, script } = open({ outputs: 1 }, () => PROGRESS, { yieldToEventLoop: () => yielding.promise });
    await turn();
    assert.equal(script.steps(), 16, "a yield every 16 steps of progress");
    pool.abort(new Error("stop"));
    await assert.rejects(pool.finished, /stop/, "at once, not when the yield ends");
    const closing = pool.close();
    assert.equal(await fate(closing), "pending");
    assert.equal(freed(script), 0);
    yielding.resolve();
    await closing;
    assert.equal(script.steps(), 16);
    assert.equal(freed(script), 1);
  });

  test("once: a second failure changes nothing", async () => {
    const { pool } = open({ outputs: 1 }, () => RUNNABLE);
    const first = new Error("first");
    pool.abort(first);
    pool.abort(new Error("second"));
    assert.equal(await fate(pool.finished), first);
    assert.equal(await fate(pool.outputStreams[0]!.getReader().read()), first, "a stream that asks later is told the first");
    await pool.close();
    assert.equal(await fate(pool.finished), first);
  });

  test("cancels the inputs it reads, and one attached too late", async () => {
    const { pool } = open({ inputs: 2 }, () => RUNNABLE);
    const cancelled: unknown[] = [];
    const endless = () => new ReadableStream<Uint8Array>({ cancel: (reason) => void cancelled.push(reason) });
    pool.attachInput(0, endless());
    const stop = new Error("stop");
    pool.abort(stop);
    pool.attachInput(1, endless());
    await turns(2);
    assert.deepEqual(cancelled, [stop, stop]);
    await pool.close();
  });
});

describe("a pool that is closed", () => {
  test("at rest: it fails who waits on it, and is freed once however often it is closed", async () => {
    const { pool, script } = open({ outputs: 1 }, () => RUNNABLE);
    const reading = pool.outputStreams[0]!.getReader().read();
    await turns(3);
    const closing = pool.close();
    await assert.rejects(pool.finished, /stream pool closed/);
    await assert.rejects(reading, /stream pool closed/);
    await Promise.all([closing, pool.close()]);
    await pool.close();
    assert.equal(freed(script), 1);
    pool.wake();
    await turns(2);
    assert.equal(script.calls.at(-1), "free", "nothing touches the session once it is freed");
  });

  test("with a step due: it is freed without the step", async () => {
    const { pool, script } = open({ outputs: 1 }, () => RUNNABLE);
    await pool.close();
    await turns(2);
    assert.deepEqual(script.calls, ["free"]);
  });

  test("during a spill: the host's own work is over before it is freed", async () => {
    const spilling = held();
    const { pool, script } = open(
      { outputs: 1 },
      (wasm) => {
        wasm.spillOp = SPILL_OP_RUN_PUT;
        return SPILL;
      },
      { onSpillExec: () => spilling.promise },
    );
    await turns(2);
    const closing = pool.close();
    await assert.rejects(pool.finished, /stream pool closed/);
    await turns(2);
    assert.deepEqual(script.calls, ["step"]);
    spilling.resolve();
    await closing;
    assert.deepEqual(script.calls, ["step", "free"]);
  });

  test("with a read in flight: the bytes are dropped, whether they land before the free or after", async () => {
    for (const freedFirst of [false, true]) {
      const reading = held<Uint8Array>();
      const yielding = held();
      const { pool, script } = open(
        { outputs: 1 },
        (wasm, n) => {
          if (n === 0) wasm.offerRead({ ticket: 5, source: 2, offset: 64, length: 4 });
          return RUNNABLE;
        },
        // The loop's yield is what the free waits for.
        { readAt: () => reading.promise, yieldToEventLoop: () => yielding.promise },
      );
      await turns(2);
      const closing = pool.close();
      if (freedFirst) yielding.resolve();
      await turns(2);
      assert.equal(freed(script), freedFirst ? 1 : 0);
      reading.resolve(new Uint8Array(4));
      await turns(2);
      yielding.resolve();
      await closing;
      assert.deepEqual(script.calls, ["step", "step", "free"]);
      assert.equal(pool.stats().profile.readBytes, 4);
    }
  });

  test("a stream used later touches no freed session, and is told of a later abort", async () => {
    const { pool } = open({ outputs: 1 }, (wasm) => wasm.finish());
    await pool.finished;
    await pool.close();
    const reading = pool.outputStreams[0]!.getReader().read();
    await turn();
    const stop = new Error("stop");
    pool.abort(stop);
    assert.equal(await fate(reading), stop);
  });
});

describe("a resident graph", () => {
  /** Loads in two steps, then parks after every step. */
  const loads = (_: ScriptedPool, n: number) => (n < 1 ? PROGRESS | RUNNABLE : PARKED);
  const none = new Uint8Array();

  test("is ready once it parks, and answers one request at a time", async () => {
    const { pool, script } = open({ outputs: 1, resident: true }, loads);
    await assert.rejects(pool.request(2, none), /unavailable or busy/, "it is still loading");
    await pool.ready;
    assert.equal(await fate(pool.finished), "pending", "a parked graph is not finished");
    script.response.push(4, 2);
    const answering = pool.request(2, new Uint8Array([1]));
    await assert.rejects(pool.request(3, none), /unavailable or busy/);
    assert.deepEqual(await answering, new Uint8Array([4, 2]));
    script.response.push(9);
    assert.deepEqual(await pool.request(3, none), new Uint8Array([4, 2, 9]));
    assert.deepEqual(script.calls.filter((call) => call.startsWith("command")), ["command 2", "command 3"]);
    await pool.close();
  });

  test("takes the next request after one Wasm refused", async () => {
    const { pool, script } = open({ outputs: 1, resident: true }, loads);
    await pool.ready;
    script.refusal = "not in this phase";
    await assert.rejects(pool.request(2, none), /not in this phase/);
    script.response.push(1);
    assert.deepEqual(await pool.request(2, none), new Uint8Array([1]));
    await pool.close();
  });

  test("stays ready when it is woken with nothing asked", async () => {
    const { pool, script } = open({ outputs: 1, resident: true }, loads);
    await pool.ready;
    const steps = script.steps();
    pool.wake();
    await turns(3);
    assert.equal(script.steps(), steps + 1);
    script.response.push(1);
    assert.deepEqual(await pool.request(2, none), new Uint8Array([1]));
    await pool.close();
  });

  test("is not stepped again for what woke it while it loaded", async () => {
    const { pool, script } = open(
      { outputs: 1, resident: true },
      (_, n) => (n < 16 ? PROGRESS | RUNNABLE : PARKED),
      { yieldToEventLoop: async () => pool.wake() },
    );
    await pool.ready;
    await turns(3);
    assert.equal(script.steps(), 17);
    await pool.close();
  });

  test("closed while parked has finished; closed while loading or answering has failed", async () => {
    const parked = open({ outputs: 1, resident: true }, loads);
    await parked.pool.ready;
    await parked.pool.close();
    await parked.pool.finished;
    await assert.rejects(parked.pool.request(2, none), /unavailable/);
    assert.throws(() => parked.pool.response(), /unavailable/);
    assert.equal(freed(parked.script), 1);

    const loading = open({ outputs: 1, resident: true }, () => RUNNABLE);
    await loading.pool.close();
    await assert.rejects(loading.pool.finished, /stream pool closed/);
    await assert.rejects(loading.pool.ready, /stream pool closed/);

    const answering = open({ outputs: 1, resident: true }, loads);
    await answering.pool.ready;
    const request = answering.pool.request(2, none);
    const closing = answering.pool.close();
    await assert.rejects(request, /stream pool closed/);
    await assert.rejects(answering.pool.finished, /stream pool closed/);
    await closing;
  });

  test("that fails a request rejects it, and takes no more", async () => {
    const { pool } = open({ outputs: 1, resident: true }, (wasm, n) =>
      n < 2 ? loads(wasm, n) : wasm.fail("a round outgrew its memory", 1),
    );
    await pool.ready;
    await assert.rejects(pool.request(2, none), /a round outgrew its memory/);
    await assert.rejects(pool.finished, /a round outgrew its memory/);
    await assert.rejects(pool.request(2, none), /unavailable/);
    await pool.close();
  });

  test("whose memory limit is refused never opens", () => {
    const script = scriptedPool({ outputs: 1, resident: true }, loads);
    script.refusal = "limit below the graph's floor";
    const create = (residentMemoryLimitBytes: number) =>
      createStreamPool({
        graph: { program: new Uint8Array([1]) },
        inputs: 0,
        outputs: 1,
        wasm: script.wasm,
        residentMemoryLimitBytes,
      });
    assert.throws(() => create(1024), /limit below the graph's floor/);
    assert.deepEqual(script.calls, ["command 0", "free"]);
  });
});

describe("the step loop", () => {
  test("wakes asked for in one turn make one run", async () => {
    const { pool, script } = open({ outputs: 1 }, () => RUNNABLE);
    await turns(3);
    assert.equal(script.steps(), 1);
    for (let i = 0; i < 5; i++) pool.wake();
    await turns(3);
    assert.equal(script.steps(), 2);
    await pool.close();
  });

  test("a wake while it yields makes it run again", async () => {
    const { pool, script } = open({ outputs: 1 }, () => RUNNABLE, {
      yieldToEventLoop: async () => {
        if (script.steps() === 1) pool.wake();
        await turn();
      },
    });
    await turns(6);
    assert.equal(script.steps(), 2);
    await pool.close();
  });

  test("a run that got somewhere is followed by another", async () => {
    const { pool, script } = open({ outputs: 1 }, (_, n) => (n === 0 ? PROGRESS : RUNNABLE));
    await turns(6);
    assert.equal(script.steps(), 3, "progress, none, and none again");
    await pool.close();
  });

  test("grants a growth without a spill handler, and without yielding", async () => {
    let yields = 0;
    const { pool, script } = open(
      { outputs: 1 },
      (wasm, n) => {
        if (n === 20) return wasm.finish();
        wasm.spillOp = SPILL_OP_GROW;
        wasm.spillPlan = growPlan(1, false);
        return SPILL | PROGRESS;
      },
      { yieldToEventLoop: async () => void (yields += 1), rowMemoryBytes: 0 },
    );
    await pool.finished;
    assert.equal(script.calls.filter((call) => call === "grown").length, 20);
    assert.equal(yields, 0);
    await pool.close();
  });

  test("refuses rows that may spill the growth past their bound, and only those", async () => {
    const asks = [growPlan(60, true), growPlan(50, true), growPlan(500, false), growPlan(40, true), growPlan(1, true)];
    const { pool, script } = open(
      { outputs: 1 },
      (wasm, n) => {
        if (n === asks.length) return wasm.finish();
        wasm.spillOp = SPILL_OP_GROW;
        wasm.spillPlan = asks[n]!;
        return SPILL | PROGRESS;
      },
      { rowMemoryBytes: 100 },
    );
    await pool.finished;
    assert.deepEqual(script.calls.filter((call) => call === "grown" || call === "refused"), ["grown", "refused", "grown", "grown", "refused"]);
    await pool.close();
  });

  test("yields every eight spill operations", async () => {
    const order: string[] = [];
    const { pool } = open(
      { outputs: 1 },
      (wasm, n) => {
        if (n === 17) return wasm.finish();
        wasm.spillOp = SPILL_OP_RUN_PUT;
        return SPILL;
      },
      {
        onSpillExec: async () => void order.push("spill"),
        yieldToEventLoop: async () => void order.push("yield"),
      },
    );
    await pool.finished;
    const eight = Array.from({ length: 8 }, () => "spill");
    assert.deepEqual(order, [...eight, "yield", ...eight, "yield", "spill"]);
    await pool.close();
  });

  test("keeps stepping while a spill operation is due, though a step got nowhere", async () => {
    const { pool, script } = open({ outputs: 1 }, (wasm, n) => {
      wasm.spillOp = n < 3 ? SPILL_OP_RUN_PUT : 0;
      return n < 4 ? RUNNABLE : wasm.finish();
    });
    await pool.finished;
    assert.equal(script.steps(), 5);
    await pool.close();
  });

  test("a wake between a run being queued and its start queues no second", async () => {
    const { pool, script } = open({ outputs: 1 }, () => RUNNABLE);
    await turns(3);
    pool.wake();
    await Promise.resolve();
    pool.wake();
    await turns(3);
    assert.equal(script.steps(), 2);
    await pool.close();
  });

  test("offers the next read while one is in flight, and hands each over by its ticket", async () => {
    const first = held<Uint8Array>();
    const asked: number[][] = [];
    const { pool, script } = open(
      { outputs: 1 },
      (wasm, n) => {
        if (n < 2) wasm.offerRead({ ticket: 10 + n, source: n, offset: 100 * n, length: 4 });
        return wasm.calls.includes("read 10") ? wasm.finish() : RUNNABLE;
      },
      {
        readAt: (source, offset, length) => {
          asked.push([source, offset, length]);
          return source === 0 ? first.promise : new Uint8Array(length);
        },
      },
    );
    await turns(6);
    assert.deepEqual(asked, [[0, 0, 4], [1, 100, 4]]);
    assert.deepEqual(script.calls.filter((call) => call.startsWith("read")), ["read 11"]);
    first.resolve(new Uint8Array(4));
    await pool.finished;
    const { profile } = pool.stats();
    assert.deepEqual([profile.reads, profile.maxInFlight, profile.readBytes], [2, 2, 8]);
    await pool.close();
  });
});

describe("a pool's inputs", () => {
  test("a write is cut to the slot, and is done once Rust has taken its last piece", async () => {
    const { pool, script } = open({ inputs: 1 }, (wasm) => {
      if (wasm.taken[0]!.length === 20 || wasm.free[0]! > 0) return RUNNABLE;
      wasm.free[0] = 8;
      return PROGRESS;
    });
    const bytes = Uint8Array.from({ length: 20 }, (_, i) => i);
    const writer = pool.inputStreams[0]!.getWriter();
    writer.closed.catch(() => undefined);
    const writing = writer.write(bytes);
    await turns(8);
    assert.deepEqual(script.taken[0], [...bytes]);
    assert.equal(await fate(writing), "pending", "the slot still holds the last piece");
    script.free[0] = 8;
    pool.wake();
    await writing;
    await writer.close();
    assert.deepEqual(script.ended, ["end 0"]);
    assert.equal(pool.stats().profile.inputBytes, 20);
    await pool.close();
  });

  test("each port is attached or sealed once, and the last to end is noted", async () => {
    const { pool, script } = open({ inputs: 2 }, () => RUNNABLE);
    const empty = () => new ReadableStream<Uint8Array>({ start: (controller) => controller.close() });
    assert.throws(() => pool.attachInput(2, empty()), { errorClass: "bug", message: "attachInput port 2 outside 0..1" });
    assert.throws(() => pool.sealInput(-1), { errorClass: "bug", message: "sealInput port -1 outside 0..1" });
    pool.sealInput(0);
    pool.sealInput(0);
    assert.throws(() => pool.attachInput(0, empty()), /already has an attached stream/);
    assert.equal(pool.inputsEndedAt(), undefined);
    pool.attachInput(1, empty());
    pool.sealInput(1);
    assert.throws(() => pool.attachInput(1, empty()), /already has an attached stream/);
    await turns(2);
    assert.deepEqual(script.ended, ["absent 0", "end 1"]);
    assert.ok(pool.inputsEndedAt()! <= Date.now());
    await pool.close();
  });

  test("one that breaks fails the pool with its own error", async () => {
    const { pool } = open({ inputs: 1 }, () => RUNNABLE);
    const broken = new Error("the edge was cut");
    pool.attachInput(0, new ReadableStream<Uint8Array>({ start: (controller) => controller.error(broken) }));
    assert.equal(await fate(pool.finished), broken);
    await pool.close();
  });
});

test("idle time is counted against what the pool waited on", async (t) => {
  let clock = 1000;
  t.mock.method(performance, "now", () => clock);
  /** Let the pool come to rest, and time go by. */
  const rest = async (ms: number) => {
    await turns(4);
    clock += ms;
  };
  const reading = held<Uint8Array>();
  const { pool } = open(
    { inputs: 1, outputs: 1 },
    (wasm, n) => {
      if (n === 0) wasm.offerRead({ ticket: 1, source: 0, offset: 0, length: 4 });
      if (wasm.calls.at(-2) === "read 1") wasm.publish(0, [1]);
      return wasm.ended.length > 0 ? wasm.finish() : RUNNABLE;
    },
    { readAt: () => reading.promise },
  );
  await rest(30);
  reading.resolve(new Uint8Array(4));
  await rest(40);
  await pool.outputStreams[0]!.getReader().read();
  await rest(50);
  pool.sealInput(0);
  await pool.finished;
  const { profile } = pool.stats();
  assert.deepEqual([profile.idleReadMs, profile.idleOutputMs, profile.idleInputMs], [30, 40, 50]);
  assert.deepEqual([profile.idleOutputPorts, profile.idleOutputExits], [1, 1]);
  assert.deepEqual([profile.readMs, profile.readBusyMs], [30, 30]);
  await pool.close();
});
