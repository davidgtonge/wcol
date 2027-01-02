/**
 * What a container reducer object is doing (`Reducer` in `reducer-container.ts`), and what the
 * calls of an attempt find at each moment of it. The container here is a script: it answers as
 * `rust/wcol-reducer-server` does, as far as the object asks, and records what it was asked.
 */
import { strict as assert } from "node:assert";
import { describe, it } from "node:test";
import { placedOf, reducerOf, startStep, WcolReducer, type Reducer } from "../cloudflare/src/node/reducer-container.ts";
import { deferred } from "../src/runtime/concurrency.ts";
import { WcolError } from "../src/runtime/error-class.ts";

const attempt = { jobId: "job", executionAttempt: 1 };

/** One started container: the requests its reducer was sent, and the end of its output. */
type Run = { readonly calls: string[]; finish(): void };

/**
 * A container reducer object over a scripted container and an alarm. `hold` may keep a request
 * of the reducer, or the container's destruction, waiting; `reached` settles when one waits.
 */
function containerReducer(idleSeconds?: string) {
  const runs: Run[] = [];
  const io = {
    alarm: null as number | null,
    /** Whether the reducer's process replaces itself when asked. */
    restarts: true,
    hold: (_what: string): Promise<void> | undefined => undefined,
    onSetAlarm: async (): Promise<void> => undefined,
  };
  let output: ReadableStreamDefaultController<Uint8Array> | undefined;
  const container = {
    running: false,
    images: { reducer: {} },
    start() {
      container.running = true;
      const calls: string[] = [];
      runs.push({ calls, finish: () => output?.close() });
      current = { calls, body: undefined, started: false };
    },
    async destroy() {
      await io.hold("destroy");
      container.running = false;
    },
    monitor: () => new Promise<void>(() => undefined),
    async setInactivityTimeout() {},
    getTcpPort: () => ({
      async fetch(url: string, init?: { method?: string; body?: ReadableStream<Uint8Array> | Uint8Array }): Promise<Response> {
        if (!container.running || !current) throw new Error("the container is not running");
        const run = current;
        const path = new URL(url).pathname;
        run.calls.push(`${init?.method ?? "GET"} ${path}`);
        await io.hold(path);
        if (!container.running) throw new Error("the container stopped");
        if (path === "/restart") {
          // The process that takes it is gone: the new one answers the next request.
          if (io.restarts) run.started = false;
          throw new Error("connection closed");
        }
        if (path === "/start") {
          run.started = true;
          run.body = new ReadableStream<Uint8Array>({ start: (controller) => void (output = controller) });
        }
        if (path === "/status" && !run.started) return new Response("idle");
        if (path === "/output") return new Response(run.body);
        if (init?.body instanceof ReadableStream) await new Response(init.body).arrayBuffer();
        return new Response(path === "/progress" ? "0" : "ok");
      },
    }),
  };
  let current: { calls: string[]; body: ReadableStream<Uint8Array> | undefined; started: boolean } | undefined;
  const rows = new Map<string, unknown>();
  const storage = {
    get: async (key: string) => rows.get(key),
    put: async (key: string, value: unknown) => void rows.set(key, value),
    async setAlarm(at: number) {
      await io.onSetAlarm();
      io.alarm = at;
    },
    async deleteAlarm() {
      io.alarm = null;
    },
  };
  const state = { container, storage, waitUntil: () => undefined };
  /** An instance of the object: another one finds its storage and its container. */
  const instance = () => new WcolReducer(state as unknown as DurableObjectState, { WCOL_CONTAINER_IDLE_SECONDS: idleSeconds } as never);
  return { reducer: instance(), instance, container, runs, io };
}

const prepare = (step: number | undefined, of = attempt) => ({
  ...of,
  step,
  deployId: "",
  heartbeatMs: 60_000,
  taskId: 1,
  slot: 1,
  program: new Uint8Array(),
  sources: [],
  inputs: 2,
  output: { kind: "body" as const },
});

const edge = (step: number | undefined, scanIndex: number) => ({
  ...attempt,
  step,
  scanTaskId: 0,
  scanIndex,
  partition: 0,
  stream: new Response(new Uint8Array(8)).body as ReadableStream<Uint8Array>,
});

/** How `call` stands after `ms`. */
function after(call: Promise<unknown>, ms = 20): Promise<"done" | "failed" | "waiting"> {
  const settled = call.then(() => "done" as const, () => "failed" as const);
  return Promise.race([settled, new Promise<"waiting">((resolve) => setTimeout(resolve, ms, "waiting"))]);
}

const turn = () => new Promise((resolve) => setTimeout(resolve, 0));
const asked = (run: Run | undefined, what: string) => (run?.calls ?? []).filter((call) => call.includes(what));

/** Run step 0's reducer here to its end: its output read, its container stopped. */
async function endStepZero({ reducer, runs }: ReturnType<typeof containerReducer>): Promise<void> {
  const { body } = await reducer.prepareTask(prepare(0));
  runs[0]?.finish();
  await new Response(body).arrayBuffer();
  await turn();
}

describe("a container reducer's state", () => {
  const placed = { instance: "basic", readyMs: 5 } as const;
  const running: Reducer = { kind: "running", step: 0, slot: 1, placed, inputs: 1, taken: new Set(), stopBeating: () => undefined };
  const aborted = new WcolError("retryable", "attempt aborted: superseded");

  it("starts a graph's reducer only when no container runs here, and never once the attempt ended", () => {
    assert.deepEqual(startStep({ kind: "idle" }, { step: 0, slot: 1 }), { kind: "starting", step: 0, slot: 1 });
    assert.deepEqual(startStep({ kind: "done", step: 0, placed }, { step: undefined, slot: 1 }), { kind: "starting", step: undefined, slot: 1 });
    assert.throws(() => startStep({ kind: "starting", step: 0, slot: 1 }, { step: 1, slot: 1 }), /busy with step 0; asked to prepare step 1/);
    assert.throws(() => startStep(running, { step: undefined, slot: 1 }), /busy with step 0; asked to prepare the last graph/);
    assert.throws(() => startStep({ kind: "ended", cause: aborted }, { step: 1, slot: 1 }), (error: unknown) => error === aborted);
  });

  it("knows where its reducer is once the container is up, and not before one is", async (test) => {
    for (const placeless of [{ kind: "idle" }, { kind: "starting", step: 0, slot: 1 }, { kind: "ended", cause: aborted }] as const) {
      assert.throws(() => placedOf(placeless), /it has no container to place/, placeless.kind);
    }
    assert.equal(placedOf(running), placed);
    const held = containerReducer();
    await assert.rejects(held.reducer.placement(), /container reducer is idle/);
    await endStepZero(held);
    // The data centre is asked of Cloudflare.
    test.mock.method(globalThis, "fetch", async () => new Response("colo=TST\n"));
    // Asked off the job's path, so a short reducer may be done by then.
    const { readyMs, ...where } = { readyMs: -1, ...(await held.reducer.placement()) };
    assert.deepEqual(where, { colo: "TST", runtime: "container", instance: "basic" });
    assert.ok(readyMs >= 0);
  });

  it("gives a call its own graph's reducer, has it wait for one to come, and tells it once the attempt ended", () => {
    assert.equal(reducerOf(running, 0), running);
    for (const earlier of [{ kind: "idle" }, { kind: "starting", step: 1, slot: 1 }, running, { kind: "done", step: 0, placed }] as const) {
      assert.equal(reducerOf(earlier, 1), "wait", earlier.kind);
    }
    assert.equal(reducerOf({ kind: "done", step: 1, placed }, 1), "over");
    // A graph this object has gone past: the steps run in order, the last graph after them.
    for (const later of [{ kind: "starting", step: 1, slot: 1 }, { ...running, step: 1 }, { kind: "done", step: undefined, placed }] as const) {
      assert.equal(reducerOf(later, 0), "over", later.kind);
    }
    assert.equal(reducerOf({ kind: "done", step: 1, placed }, undefined), "wait");
    assert.throws(() => reducerOf({ kind: "ended", cause: aborted }, 1), (error: unknown) => error === aborted);
  });
});

describe("a container reducer in a job of steps", () => {
  it("has an edge that comes before its step's reducer wait for it, though the step before ran here", async () => {
    const held = containerReducer();
    const { reducer, container, runs } = held;
    await endStepZero(held);
    assert.equal(container.running, false);
    const early = reducer.acceptEdge(edge(1, 0));
    assert.equal(await after(early), "waiting");
    await reducer.prepareTask(prepare(1));
    assert.equal(await after(early), "done");
    assert.deepEqual([asked(runs[0], "/input"), asked(runs[1], "/input")], [[], ["PUT /input/0"]]);
    await reducer.abortAttempt(attempt);
  });

  it("does not forget an edge that came while its step's reducer started: its scan's end marks nothing absent", async () => {
    const held = containerReducer();
    const { reducer, runs, io } = held;
    await endStepZero(held);
    // Step 1's container is up, and its reducer not yet started.
    const [reached, start] = [deferred(), deferred()];
    io.hold = (what) => {
      if (what !== "/start") return undefined;
      reached.resolve();
      return start.promise;
    };
    const preparing = reducer.prepareTask(prepare(1));
    await reached.promise;
    const early = reducer.acceptEdge(edge(1, 0));
    await turn();
    start.resolve();
    await preparing;
    await early;
    await reducer.completeScan({ ...attempt, step: 1, scanIndex: 0 });
    await reducer.sealInputs({ ...attempt, step: 1 });
    assert.deepEqual([asked(runs[1], "/input"), asked(runs[1], "/absent")], [["PUT /input/0"], ["POST /absent/1"]]);
    await reducer.abortAttempt(attempt);
  });

  it("takes a late mark and seal of a step whose output was read, and refuses its late edge", async () => {
    const { reducer, runs } = containerReducer();
    const { body } = await reducer.prepareTask(prepare(0));
    await reducer.acceptEdge(edge(0, 0));
    await reducer.completeScan({ ...attempt, step: 0, scanIndex: 1 });
    // The reducer has every input: it ends, and its output is read, before its last scan's mark and the seal arrive.
    runs[0]?.finish();
    await new Response(body).arrayBuffer();
    await turn();
    await reducer.completeScan({ ...attempt, step: 0, scanIndex: 0 });
    await reducer.sealInputs({ ...attempt, step: 0 });
    assert.deepEqual(asked(runs[0], "/absent"), ["POST /absent/1"]);
    await assert.rejects(reducer.acceptEdge(edge(0, 0)), /container reducer of step 0 has ended/);
  });

  it("leaves the next step's inputs alone when the seal of the step before comes late", async () => {
    const held = containerReducer();
    const { reducer, runs } = held;
    await endStepZero(held);
    await reducer.prepareTask(prepare(1));
    await reducer.sealInputs({ ...attempt, step: 0 });
    await reducer.completeScan({ ...attempt, step: 0, scanIndex: 1 });
    assert.deepEqual(asked(runs[1], "/absent"), []);
    await reducer.abortAttempt(attempt);
  });

  it("goes on to the next step after an output its reader cancelled while a read of it waited", async () => {
    const { reducer, container } = containerReducer();
    const { body } = await reducer.prepareTask(prepare(0));
    const reader = body.getReader();
    const reading = reader.read();
    await turn();
    await reader.cancel("enough rows");
    await reading;
    await turn();
    assert.equal(container.running, false);
    await reducer.prepareTask(prepare(1));
    assert.equal(await reducer.abortAttempt(attempt), undefined, "the cancelled read was no failure of the attempt");
  });

  it("keeps the next step's deadline when the stop of the step before ends after it was set", async () => {
    const held = containerReducer();
    const { reducer, runs, io } = held;
    const destroyed = deferred();
    const { body } = await reducer.prepareTask(prepare(0));
    io.hold = (what) => (what === "destroy" ? destroyed.promise : undefined);
    runs[0]?.finish();
    await new Response(body).arrayBuffer();
    const preparing = reducer.prepareTask(prepare(1));
    await turn();
    destroyed.resolve();
    await preparing;
    assert.notEqual(io.alarm, null, "the running container has its deadline");
    await reducer.abortAttempt(attempt);
    assert.equal(io.alarm, null);
  });
});

describe("a container reducer whose attempt is aborted", () => {
  it("starts no container when the abort came before it would, and leaves no alarm", async () => {
    const { reducer, container, runs, io } = containerReducer();
    io.onSetAlarm = async () => {
      await reducer.abortAttempt({ ...attempt, error: "superseded" });
    };
    await assert.rejects(reducer.prepareTask(prepare(undefined)), /attempt aborted: superseded/);
    assert.deepEqual([runs.length, container.running, io.alarm], [0, false, null]);
  });

  it("stops the container an abort finds coming up, and fails the prepare with the abort", async () => {
    const { reducer, container, io } = containerReducer();
    const health = deferred();
    io.hold = (what) => (what === "/health" ? health.promise : undefined);
    const preparing = reducer.prepareTask(prepare(undefined));
    await turn();
    await reducer.abortAttempt({ ...attempt, error: "a scan failed" });
    health.resolve();
    await assert.rejects(preparing, /attempt aborted: a scan failed/);
    assert.deepEqual([container.running, io.alarm], [false, null]);
  });

  it("fails a prepare it finds starting the reducer with the abort, not with the stopped container's error", async () => {
    const { reducer, container, io } = containerReducer();
    const [reached, start] = [deferred(), deferred()];
    io.hold = (what) => {
      if (what !== "/start") return undefined;
      reached.resolve();
      return start.promise;
    };
    const preparing = reducer.prepareTask(prepare(undefined)).then(() => "prepared", String);
    await reached.promise;
    await reducer.abortAttempt({ ...attempt, error: "a scan failed" });
    start.resolve();
    assert.match(await preparing, /attempt aborted: a scan failed/);
    assert.deepEqual([container.running, io.alarm], [false, null]);
  });

  it("fails the edges that wait and every call after, and prepares nothing more", async () => {
    const { reducer, runs } = containerReducer();
    const waiting = reducer.acceptEdge(edge(0, 0));
    await reducer.abortAttempt({ ...attempt, error: "superseded" });
    await assert.rejects(waiting, /attempt aborted: superseded/);
    await assert.rejects(reducer.completeScan({ ...attempt, step: 0, scanIndex: 0 }), /attempt aborted: superseded/);
    await assert.rejects(reducer.prepareTask(prepare(0)), /attempt aborted: superseded/);
    assert.equal(runs.length, 0);
  });
});

describe("a container reducer's deadline alarm", () => {
  it("ends the attempt when it finds a reducer starting or running here", async () => {
    const { reducer, container } = containerReducer();
    await reducer.prepareTask(prepare(0));
    await reducer.alarm();
    assert.equal(container.running, false);
    await assert.rejects(reducer.acceptEdge(edge(0, 0)), /container reducer passed its \d+ ms deadline/);
    await assert.rejects(reducer.prepareTask(prepare(1)), /container reducer passed its \d+ ms deadline/);
  });

  it("ends nothing when it fires between an attempt's graphs: the next one's reducer is prepared", async () => {
    const held = containerReducer();
    const { reducer, runs } = held;
    await endStepZero(held);
    await reducer.alarm();
    await reducer.prepareTask(prepare(1));
    await reducer.acceptEdge(edge(1, 0));
    assert.deepEqual(asked(runs[1], "/input"), ["PUT /input/0"]);
    assert.equal(await reducer.abortAttempt(attempt), undefined, "the alarm was no failure of the attempt");
  });

  it("fails an edge that waits on an object that restarted: its reducer went with the instance that prepared it", async () => {
    const { reducer } = containerReducer();
    // An earlier instance set the alarm as it prepared the reducer; this one has prepared none.
    const waiting = reducer.acceptEdge(edge(0, 0)).then(() => "accepted", String);
    await reducer.alarm();
    const ended = await Promise.race([waiting, new Promise<string>((resolve) => setTimeout(resolve, 500, "still waiting"))]);
    assert.match(ended, /container reducer passed its \d+ ms deadline/);
    await assert.rejects(reducer.prepareTask(prepare(0)), /container reducer passed its \d+ ms deadline/);
  });

  it("stops a container it finds running for no reducer of this object's", async () => {
    const { reducer, container } = containerReducer();
    // An earlier instance of the object started it, and is gone.
    container.running = true;
    await reducer.alarm();
    assert.equal(container.running, false);
  });
});

/** Run `jobId`'s one reducer on `reducer` to its end, and let what follows it settle. */
async function runJob(reducer: WcolReducer, run: () => Run | undefined, jobId: string, executionAttempt = 1): Promise<void> {
  const { body } = await reducer.prepareTask(prepare(undefined, { jobId, executionAttempt }));
  run()?.finish();
  await new Response(body).arrayBuffer();
  await new Promise((resolve) => setTimeout(resolve, 30));
}

describe("a container of the shared objects", () => {
  const latest = (runs: Run[]) => () => runs.at(-1);

  it("is kept for the next job's reducer, in a process of its own, until it has been idle for its time", async () => {
    const { reducer, container, runs, io } = containerReducer();
    await runJob(reducer, latest(runs), "shared_a");
    const idleFor = (io.alarm ?? 0) - Date.now();
    assert.ok(container.running && idleFor > 299_000 && idleFor <= 300_000, `${idleFor} ms`);
    await runJob(reducer, latest(runs), "shared_b");
    assert.equal(runs.length, 1, "one container ran both");
    const turns = runs[0]?.calls.filter((call) => /start/.test(call));
    assert.deepEqual(turns, ["POST /start", "POST /restart", "POST /start", "POST /restart"]);
    await reducer.alarm();
    assert.equal(container.running, false);
  });

  it("is found by the next instance of its object, and stopped by its alarm", async () => {
    const { reducer, instance, container, runs } = containerReducer();
    await runJob(reducer, latest(runs), "shared_a");
    await runJob(instance(), latest(runs), "shared_b");
    assert.equal(runs.length, 1);
    await instance().alarm();
    assert.equal(container.running, false);
  });

  it("is not stopped by the alarm of its idle time once a reducer has it", async () => {
    const { reducer, container, runs, io } = containerReducer();
    await runJob(reducer, latest(runs), "shared_a");
    const [reached, start] = [deferred(), deferred()];
    io.hold = (what) => {
      if (what !== "/status") return undefined;
      reached.resolve();
      return start.promise;
    };
    const preparing = reducer.prepareTask(prepare(undefined, { jobId: "shared_b", executionAttempt: 1 }));
    await reached.promise;
    await reducer.alarm();
    start.resolve();
    await preparing;
    assert.deepEqual([container.running, runs.length], [true, 1]);
  });

  it("is stopped with its reducer where the deployment keeps none, for a job with objects of its own, and for a retry", async () => {
    for (const [idle, jobId, executionAttempt] of [["0", "shared_a", 1], ["300", "own", 1], ["300", "shared_a", 2]] as const) {
      const { reducer, container, runs, io } = containerReducer(idle);
      await runJob(reducer, latest(runs), jobId, executionAttempt);
      assert.deepEqual([container.running, io.alarm, asked(runs[0], "/restart")], [false, null, []], `${jobId}, attempt ${executionAttempt}`);
    }
  });

  it("is stopped when its process does not replace itself, and the next job has a fresh one", { timeout: 20_000 }, async () => {
    const { reducer, container, runs, io } = containerReducer();
    io.restarts = false;
    await runJob(reducer, latest(runs), "shared_a");
    await runJob(reducer, latest(runs), "shared_b");
    assert.equal(runs.length, 2);
    for (let waited = 0; container.running && waited < 10_000; waited += 20) await new Promise((resolve) => setTimeout(resolve, 20));
    assert.equal(container.running, false);
  });

  it("is a later job's alone: calls of the one before fail, and its abort stops nothing", async () => {
    const { reducer, container, runs } = containerReducer();
    const [a, b] = [{ jobId: "shared_a", executionAttempt: 1 }, { jobId: "shared_b", executionAttempt: 1 }];
    const { body } = await reducer.prepareTask(prepare(undefined, a));
    const cut = new Response(body).arrayBuffer().then(() => "read", String);
    await reducer.prepareTask(prepare(undefined, b));
    await assert.rejects(reducer.acceptEdge({ ...edge(undefined, 0), ...a }), /has ended on this container reducer/);
    assert.equal(await reducer.abortAttempt({ ...a, error: "late" }), undefined);
    await reducer.acceptEdge({ ...edge(undefined, 0), ...b });
    assert.deepEqual([container.running, runs.length], [true, 1]);
    void cut;
    await reducer.abortAttempt(b);
  });

  it("gives nothing to an attempt that was aborted before it came", async () => {
    const { reducer, runs } = containerReducer();
    await runJob(reducer, latest(runs), "shared_a");
    const b = { jobId: "shared_b", executionAttempt: 1 };
    await reducer.abortAttempt(b);
    await assert.rejects(reducer.prepareTask(prepare(undefined, b)), /has ended on this container reducer/);
  });
});
