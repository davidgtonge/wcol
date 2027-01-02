import { strict as assert } from "node:assert";
import fs from "node:fs";
import { describe, it, type TestContext } from "node:test";
import { recordFailure } from "../cloudflare/src/coordinator/ledger.ts";
import { finishPublication, publishModel, publishParquet } from "../cloudflare/src/coordinator/publish.ts";
import type { GraphJobContext } from "../cloudflare/src/coordinator/context.ts";
import {
  decideRetry,
  descriptorKey,
  graphObjectKey,
  type OpenJob,
  type JobDescriptor,
  jobKey,
  LAST_JOB_KEY,
  MAX_ATTEMPTS,
  outputsKey,
  RENEW_MS,
} from "../cloudflare/src/coordinator/record.ts";
import { noteBeat, startRenewal, type StallWatch, watchStall } from "../cloudflare/src/coordinator/renewal.ts";
import { attemptKey } from "../src/runtime/coordinator/unit-claims.ts";
import { writeAttemptTiming } from "../cloudflare/src/coordinator/attempt-timing.ts";
import { finishPrepared } from "../cloudflare/src/coordinator/finish.ts";
import { graphOf, loadPrepared, type Prepared } from "../cloudflare/src/coordinator/plan.ts";
import { jobSettings } from "../cloudflare/src/coordinator/settings.ts";
import { nodeSlots, nodesReached, rememberSlots } from "../cloudflare/src/coordinator/slots.ts";
import { graphJobStatus, inlineDelivery, recoverGraphJob } from "../cloudflare/src/coordinator/submit.ts";
import { timedRecord } from "../scripts/harness.ts";
import { planJob, readParquetFooter } from "../src/runtime/coordinator/plan-dispatch.ts";
import { COORDINATOR_SLOT } from "../src/runtime/execution-graph.ts";
import { createStageTimeline } from "../src/runtime/coordinator/stage-timeline.ts";
import { sinkTaskIds } from "../src/runtime/coordinator/job-replay.ts";
import { instantiateCoordinatorWasm } from "../src/runtime/host/wasm-node.ts";
import type { GraphPlan } from "../src/runtime/coordinator/job-replay.ts";
import { runGraph, type GraphRemote } from "../src/runtime/coordinator/run-graph.ts";
import { WcolError } from "../src/runtime/error-class.ts";
import { openJob, type StoredJob } from "./helpers/job-record.ts";

const record = openJob;

describe("decideRetry", () => {
  it("fails at once on a failure that another attempt would meet again", () => {
    for (const errorClass of ["refused", "bad_input", "bug"] as const) {
      assert.deepEqual(decideRetry(record(), errorClass), { kind: "fail" });
    }
  });

  it("retries an infrastructure failure until the attempts run out", () => {
    assert.deepEqual(decideRetry(record({ failedAttempts: 1 }), "retryable"), { kind: "attempt" });
    const exhausted = { kind: "exhausted", of: "attempts" };
    assert.deepEqual(decideRetry(record({ failedAttempts: MAX_ATTEMPTS }), "retryable"), exhausted);
    assert.deepEqual(decideRetry(record({ executionAttempt: MAX_ATTEMPTS }), "retryable"), exhausted);
  });

  it("tries to finish a publication as many times as an attempt, then fails", () => {
    const publishing = (tries: number) => record({ publishing: { tries } });
    assert.deepEqual(decideRetry(publishing(MAX_ATTEMPTS - 1), "retryable"), { kind: "publish" });
    assert.deepEqual(decideRetry(publishing(MAX_ATTEMPTS), "retryable"), { kind: "exhausted", of: "publication" });
  });

  it("finishes a publication that began, whatever the attempts used, rather than running another", () => {
    // The last attempt's failure, counted: publishing runs no task and is idempotent.
    const counted = record({ executionAttempt: MAX_ATTEMPTS, failedAttempts: MAX_ATTEMPTS, publishing: { tries: 1 } });
    assert.deepEqual(decideRetry(counted, "retryable"), { kind: "publish" });
  });
});

/**
 * A coordinator over storage in memory, with one R2 bucket, `output`, whose `put` and `get` may
 * be made to fail, or to take the object with it (`gone`). `pending` holds what it was asked to keep running.
 */
function coordinator(initial: OpenJob) {
  const rows = new Map<string, unknown>([[jobKey(initial.jobId), structuredClone(initial)], [LAST_JOB_KEY, initial.jobId]]);
  const objects = new Map<string, string | Uint8Array>();
  const pending: Promise<unknown>[] = [];
  const store = {
    async get(key: string) {
      return structuredClone(rows.get(key));
    },
    async put(key: string, value: unknown) {
      if (io.gone) throw new Error("this object is gone");
      rows.set(key, structuredClone(value));
    },
    async setAlarm() {},
  };
  const metadata = new Map<string, Record<string, string>>();
  const io = {
    failPut: (_key: string): boolean => false,
    refusePut: (_key: string): boolean => false,
    refuseGet: (_key: string): boolean => false,
    /** The object died: it records nothing more until it is started again. */
    gone: false,
    alarms: 0,
    alarmsDropped: 0,
  };
  const bucket = {
    async put(key: string, body: string | Uint8Array, options?: { onlyIf?: { etagDoesNotMatch?: string }; customMetadata?: Record<string, string> }) {
      if (options?.onlyIf && objects.has(key)) return null;
      if (io.refusePut(key)) throw new Error(`R2 refused ${key}`);
      objects.set(key, body);
      if (options?.customMetadata) metadata.set(key, options.customMetadata);
      // The write landed; only its answer is lost.
      if (io.failPut(key)) throw new Error(`network connection lost putting ${key}`);
      return { etag: key };
    },
    async get(key: string) {
      if (io.refuseGet(key)) throw new Error(`R2 refused to read ${key}`);
      const body = objects.get(key);
      if (body === undefined) return null;
      const bytes = typeof body === "string" ? new TextEncoder().encode(body) : body;
      // An R2 body is a stream: it can be read once.
      let used = false;
      const read = () => {
        if (used) throw new TypeError("Body is unusable");
        used = true;
        return bytes;
      };
      return {
        body: new Uint8Array(),
        size: bytes.byteLength,
        customMetadata: metadata.get(key),
        text: async () => new TextDecoder().decode(read()),
        arrayBuffer: async () => read().slice().buffer,
      };
    },
    async head(key: string) {
      const body = objects.get(key);
      return body === undefined ? null : { size: typeof body === "string" ? new TextEncoder().encode(body).byteLength : body.byteLength };
    },
    async list({ prefix }: { prefix: string }) {
      return { objects: [...objects.keys()].filter((key) => key.startsWith(prefix)).map((key) => ({ key })), truncated: false };
    },
    async delete(keys: string[]) {
      for (const key of keys) objects.delete(key);
    },
  };
  const ctx = {
    env: { OUTPUT: bucket },
    store,
    transaction: async <T>(run: (txn: typeof store) => Promise<T>) => run(store),
    async setAlarm() {
      io.alarms += 1;
    },
    async getAlarm() {
      return null;
    },
    async deleteAlarm() {
      io.alarmsDropped += 1;
    },
    waitUntil(promise: Promise<unknown>) {
      pending.push(promise);
    },
    wasm: { reset() {} },
    liveness: new Map(),
    live: new Map(),
    storing: new Map(),
    work: new Map(),
    settings: jobSettings({}),
  } as unknown as GraphJobContext;
  const job = () => rows.get(jobKey(initial.jobId)) as StoredJob;
  return { ctx, job, objects, io, rows, pending };
}

const part = { objectKey: "out/part.parquet", bytes: 3, taskId: 1, parts: 1, partitionValues: [] as [] };
const output = { kind: "parquet", bucket: "output", prefix: "out/" } as const;

describe("the nodes an attempt uses", () => {
  it("are counted through the highest, so that none is left out, and never the coordinator", () => {
    assert.equal(nodesReached([]), 0);
    assert.equal(nodesReached([COORDINATOR_SLOT]), 0);
    assert.equal(nodesReached([COORDINATOR_SLOT, 0, 3, 3, 1]), 4);
  });

  it("are each slot that ran a task on a node, once: no container's, and never the coordinator's", () => {
    const tasks = [
      { slot: 0, kind: "scan" },
      { slot: 0, kind: "reducer" },
      { slot: 1, kind: "reducer" },
      { slot: COORDINATOR_SLOT, kind: "finaliser" },
    ] as const;
    assert.deepEqual(nodeSlots(tasks, "node"), [0, 1]);
    assert.deepEqual(nodeSlots(tasks, "container"), [0]);
  });
});

describe("an attempt's writes to its job", () => {
  it("change nothing once a later attempt holds the job", async () => {
    const { ctx, job } = coordinator(record({ executionAttempt: 2, nodeCount: 4 }));
    assert.equal(await rememberSlots(ctx, "job", 1, [0, 1]), false);
    assert.equal(job().nodeCount, 4);
    assert.deepEqual(await recordFailure(ctx, "job", 1, new Error("late")), { kind: "superseded" });
    assert.equal(job().failedAttempts, 0);
    assert.equal(job().error, undefined);
  });

  it("renew the lease of the attempt that holds the job, and of no other", async (t) => {
    t.mock.timers.enable({ apis: ["setInterval", "setTimeout"] });
    const { ctx, job } = coordinator(record({ executionAttempt: 2, leaseUntil: 5 }));
    const superseded = startRenewal(ctx, "job", 1);
    t.mock.timers.tick(RENEW_MS);
    await new Promise<void>((resolve) => setImmediate(resolve));
    superseded.stop();
    assert.equal(job().leaseUntil, 5);
    const holding = startRenewal(ctx, "job", 2);
    t.mock.timers.tick(RENEW_MS);
    await new Promise<void>((resolve) => setImmediate(resolve));
    holding.stop();
    assert.ok((job().leaseUntil ?? 0) > Date.now());
  });

  it("count each failure once, and fail the job when the attempts run out", async () => {
    const { ctx, job } = coordinator(record({ executionAttempt: MAX_ATTEMPTS, failedAttempts: MAX_ATTEMPTS - 1 }));
    const next = await recordFailure(ctx, "job", MAX_ATTEMPTS, new Error("connection reset"));
    assert.deepEqual(next, { kind: "exhausted", of: "attempts" });
    assert.equal(job().state, "failed");
    assert.equal(job().failedAttempts, MAX_ATTEMPTS);
    assert.equal(job().error, `failed after ${MAX_ATTEMPTS} attempts: connection reset`);
    assert.equal(job().errorClass, "retryable");
  });

  it("drop the job's alarm when they end it, completed or failed, so its object can hibernate", async () => {
    const failing = coordinator(record());
    await recordFailure(failing.ctx, "job", 1, new WcolError("bad_input", "unknown column"));
    assert.equal(failing.io.alarmsDropped, 1);
    const publishing = coordinator(record());
    await publishParquet(publishing.ctx, publishing.job(), output, [part], 1);
    assert.equal(publishing.io.alarmsDropped, 1);
    // A retry left running keeps it.
    const retrying = coordinator(record());
    await recordFailure(retrying.ctx, "job", 1, new Error("connection reset"));
    assert.equal(retrying.io.alarmsDropped, 0);
  });

  it("keep a long failure's message small, as the record must stay", async () => {
    const { ctx, job } = coordinator(record());
    await recordFailure(ctx, "job", 1, new WcolError("bad_input", "x".repeat(100_000)));
    assert.equal(job().error?.length, 500);
    const last = coordinator(record({ executionAttempt: MAX_ATTEMPTS, failedAttempts: MAX_ATTEMPTS - 1 }));
    await recordFailure(last.ctx, "job", MAX_ATTEMPTS, new Error("x".repeat(100_000)));
    assert.equal(last.job().error?.length, 500);
    assert.match(last.job().error ?? "", /^failed after 3 attempts: x/);
  });

  it("fail the job at once on a stall, whoever records it", async () => {
    const stall = new WcolError("bug", "stalled: no task progress for 1000ms");
    const { ctx, job } = coordinator(record());
    assert.deepEqual(await recordFailure(ctx, "job", 1, stall), { kind: "fail" });
    // The attempt's abort then fails it again: the job stays failed with the stall.
    assert.deepEqual(await recordFailure(ctx, "job", 1, new Error("transport EOF")), { kind: "fail" });
    assert.equal(job().state, "failed");
    assert.equal(job().error, stall.message);
    assert.equal(job().errorClass, "bug");
  });
});

describe("Parquet publication", () => {
  it("completes after a failure past the pointer write, by publishing that attempt's manifest", async () => {
    // Every earlier attempt failed: the last one's publication must still finish.
    const { ctx, job, objects, io } = coordinator(record({ executionAttempt: MAX_ATTEMPTS, failedAttempts: MAX_ATTEMPTS - 1 }));
    io.failPut = (key) => key === "out/_manifest.json";
    const lost = await publishParquet(ctx, job(), output, [part], MAX_ATTEMPTS).catch((error: unknown) => error);
    assert.ok(lost instanceof Error);
    assert.equal(job().state, "running");
    assert.deepEqual(job().publishing, { tries: 1 });
    assert.ok(objects.has("out/_manifest.json"));

    assert.deepEqual(await recordFailure(ctx, "job", MAX_ATTEMPTS, lost), { kind: "publish" });
    io.failPut = () => false;
    await finishPublication(ctx, "job", MAX_ATTEMPTS, output);
    assert.equal(job().state, "completed");
    assert.equal(job().manifestKey, `_jobs/job/a${MAX_ATTEMPTS}/manifest.json`);
    assert.equal(job().outputObjects, 1);
    assert.equal(job().outputBytes, 3);
    assert.equal(job().publishing, undefined);
    assert.equal(job().error, undefined);
  });

  it("completes an export of no parts whose pointer landed", async () => {
    const { ctx, job, objects, io } = coordinator(record());
    io.failPut = (key) => key === "out/_manifest.json";
    const lost = await publishParquet(ctx, job(), output, [], 1, "partitioned").catch((error: unknown) => error);
    assert.ok(lost instanceof Error);
    assert.ok(objects.has("out/_manifest.json"));
    io.failPut = () => false;
    assert.equal(await finishPublication(ctx, "job", 1, output), true);
    assert.equal(job().state, "completed");
    assert.equal(job().outputObjects, 0);
  });

  it("reuses the body an attempt staged first", async () => {
    const { ctx, job, objects } = coordinator(record());
    objects.set("_jobs/job/a1/manifest.json", JSON.stringify({ jobId: "job", parts: [{ attempt: 1, objectKey: "first", bytes: 7 }] }));
    assert.equal(await publishParquet(ctx, job(), output, [part], 1), true);
    assert.equal(job().outputBytes, 7);
    assert.equal(objects.get("out/_manifest.json"), objects.get("_jobs/job/a1/manifest.json"));
  });

  it("completes from the published pointer when the staged manifest is gone, if the pointer is this attempt's", async () => {
    const { ctx, job, objects, io } = coordinator(record());
    io.failPut = (key) => key === "out/_manifest.json";
    await publishParquet(ctx, job(), output, [part], 1).catch(() => undefined);
    objects.delete("_jobs/job/a1/manifest.json");
    io.failPut = () => false;
    assert.equal(await finishPublication(ctx, "job", 1, output), true);
    assert.equal(job().state, "completed");
    assert.ok(objects.has("_jobs/job/a1/manifest.json"), "staged again from the pointer");
  });

  it("is a bug, not retried, when neither the staged manifest nor this attempt's pointer is there", async () => {
    const { ctx, job, objects, io } = coordinator(record());
    io.failPut = (key) => key === "out/_manifest.json";
    await publishParquet(ctx, job(), output, [part], 1).catch(() => undefined);
    objects.delete("_jobs/job/a1/manifest.json");
    objects.delete("out/_manifest.json");
    const error = await finishPublication(ctx, "job", 1, output).catch((failure: unknown) => failure);
    assert.ok(error instanceof WcolError);
    assert.equal(error.errorClass, "bug");
  });

  it("fails for good when the pointer names another job's result", async () => {
    const { ctx, job, objects } = coordinator(record());
    objects.set("out/_manifest.json", JSON.stringify({ jobId: "other", parts: [{ attempt: 1, objectKey: "old", bytes: 1 }] }));
    const error = await publishParquet(ctx, job(), output, [part], 1).catch((failure: unknown) => failure);
    assert.match(String(error), /published pointer out\/_manifest.json already exists/);
    assert.deepEqual(await recordFailure(ctx, "job", 1, error), { kind: "fail" });
    assert.equal(job().state, "failed");
  });
});

describe("model publication", () => {
  const model = { kind: "model", name: "segments" } as const;
  const artifact = { centroids: [0.5], features: ["x"], means: [1], scales: [1], options: { numClusters: 1, maxIterations: 10, seed: 42, tolerance: 1e-4 } };
  const summary = { iterations: 2, converged: true, inertia: 0.5 };

  it("completes after the model's write landed but its answer was lost", async () => {
    const { ctx, job, objects, io } = coordinator(record({ kind: "model" }));
    io.failPut = (key) => key === "_models/segments/model.json";
    const lost = await publishModel(ctx, job(), 1, model, artifact, summary).catch((error: unknown) => error);
    assert.ok(lost instanceof Error);
    assert.ok(objects.has("_models/segments/model.json"));
    assert.deepEqual(await recordFailure(ctx, "job", 1, lost), { kind: "publish" });
    io.failPut = () => false;
    assert.equal(await finishPublication(ctx, "job", 1, model), true);
    assert.equal(job().state, "completed");
    assert.equal(job().modelKey, "_models/segments/model.json");
    assert.deepEqual(job().modelSummary, summary);
  });

  it("fails for good when another job published a model of that name", async () => {
    const { ctx, job, objects } = coordinator(record({ kind: "model" }));
    objects.set("_models/segments/model.json", "{}");
    const error = await publishModel(ctx, job(), 1, model, artifact, summary).catch((failure: unknown) => failure);
    assert.match(String(error), /model segments already exists/);
    assert.deepEqual(await recordFailure(ctx, "job", 1, error), { kind: "fail" });
  });
});

describe("an attempt's commit", () => {
  it("stores the rows it does not answer under its own attempt, so a superseded one cannot replace them", async () => {
    const { ctx, job, objects } = coordinator(record({ kind: "json", executionAttempt: 2 }));
    const prepared = { plan: { kind: "json" } } as unknown as Prepared;
    assert.deepEqual(await finishPrepared(ctx, job(), prepared, { kind: "json", text: "[1]" }, 2, false), { kind: "json", text: "[1]" });
    assert.equal(job().resultKey, "_jobs/job/a2/result.json");
    assert.equal(objects.get("_jobs/job/a2/result.json"), "[1]");
  });

  it("answers superseded, not published, when a newer attempt holds the job", async () => {
    const { ctx, job, objects } = coordinator(record({ executionAttempt: 2 }));
    const prepared = { plan: { kind: "parquet", bucket: "output", prefix: "out/" } } as unknown as Prepared;
    assert.deepEqual(await finishPrepared(ctx, job(), prepared, { kind: "objects", outputs: [part], graph: {} as GraphPlan }, 1, false), { kind: "superseded" });
    assert.equal(job().state, "running");
    assert.ok(!objects.has("out/_manifest.json"));
  });
});

describe("inline JSON delivery", () => {
  const passed = (ms: number) => new Promise<"passed">((resolve) => setTimeout(() => resolve("passed"), ms));

  it("keeps waiting for an attempt that chose to answer inline when the deadline passes", async () => {
    const delivery = inlineDelivery(5);
    assert.equal(delivery.answerInline(), true);
    assert.equal(await Promise.race([delivery.timedOut, passed(30)]), "passed");
    assert.equal(delivery.answerInline(), true);
    delivery.stop();
  });

  it("stores the rows of every attempt after the deadline once the inline one failed", async () => {
    const delivery = inlineDelivery(5);
    assert.equal(delivery.answerInline(), true);
    await passed(20);
    delivery.attemptFailed();
    assert.equal(await delivery.timedOut, "timeout");
    assert.equal(delivery.answerInline(), false);
  });

  it("stores the rows when the request does not wait", async () => {
    const delivery = inlineDelivery(0);
    assert.equal(await delivery.timedOut, "timeout");
    assert.equal(delivery.answerInline(), false);
  });
});

describe("a stall", () => {
  const task = (id: number) => ({ id, slot: id, kind: "scan" as const, program: new Uint8Array(), requestCount: 0, fetchedBytes: 0 });
  const plan: GraphPlan = {
    kind: "graph",
    tasks: [task(0), task(1)],
    edges: [{ from: 0, to: 1, transport: "do_rpc_wcs" }],
    rootTaskId: 1,
    rootOutput: "rows",
    joinedShards: [],
    resultColumns: new Uint8Array(),
  };
  /** A graph of one scan to a root; the scan waits for `scanned`. */
  const remote = (scanned: Promise<void>): GraphRemote => ({
    prepareTask: async () => ({
      accept: async () => undefined,
      completeInput: async () => undefined,
      seal: async () => ({ kind: "bytes", bytes: new Uint8Array(1) }),
      abort: async () => undefined,
      failure: Promise.resolve(null),
      invokedSlots: [1],
    }),
    runScan: async (scan) => {
      await scanned;
      return { kind: "edges", openedPartitions: [0], sentBytes: 1, invokedSlots: [scan.slot] };
    },
  });
  const stall = new WcolError("bug", "stalled: no task progress for 1000ms");

  it("fails the running graph with itself, told first", async () => {
    const told: WcolError[] = [];
    const run = runGraph({
      plan,
      remote: remote(new Promise(() => undefined)),
      maxActiveScans: 1,
      stalled: Promise.resolve(stall),
      onStall: async (reason) => void told.push(reason),
    });
    await assert.rejects(run, (error: unknown) => error === stall);
    assert.deepEqual(told, [stall]);
  });

  it("is not the attempt's once its graph has run: its commit beats no task", async () => {
    let stallNow: (stall: WcolError) => void = () => undefined;
    const told: WcolError[] = [];
    await runGraph({
      plan,
      remote: remote(Promise.resolve()),
      maxActiveScans: 1,
      stalled: new Promise((resolve) => (stallNow = resolve)),
      onStall: async (reason) => void told.push(reason),
    });
    stallNow(stall);
    await new Promise((resolve) => setTimeout(resolve, 0));
    assert.deepEqual(told, []);
  });
});

describe("a stall watch", () => {
  const ctx = { settings: { stallMs: 30 }, liveness: new Map() } as unknown as GraphJobContext;
  const STALLED = "stalled: no task progress for 30ms";

  /** What `watch` says once `ms` more of the test's own time have passed. */
  async function after(t: TestContext, watch: StallWatch, ms: number): Promise<string> {
    t.mock.timers.tick(ms);
    const stall = await Promise.race([watch.stalled, Promise.resolve(undefined)]);
    return stall?.message ?? "waiting";
  }

  it("watches one graph run from its start, so the attempt's work before or between runs is no stall", async (t) => {
    t.mock.timers.enable({ apis: ["Date", "setTimeout"] });
    for (const run of ["first", "second"]) {
      // Before each run: what survived is verified, or a late read-back is planned.
      t.mock.timers.tick(60);
      const watch = watchStall(ctx, "job", 1);
      assert.equal(await after(t, watch, 29), "waiting", run);
      assert.equal(await after(t, watch, 1), STALLED, run);
      watch.stop();
      assert.equal(ctx.liveness.size, 0);
    }
  });

  it("gives a run a whole window from its last beat, and no more", async (t) => {
    t.mock.timers.enable({ apis: ["Date", "setTimeout"] });
    const watch = watchStall(ctx, "job", 1);
    assert.equal(await after(t, watch, 10), "waiting");
    noteBeat(ctx.liveness, attemptKey("job", 1));
    assert.equal(await after(t, watch, 29), "waiting");
    assert.equal(await after(t, watch, 1), STALLED);
    watch.stop();
  });
});

describe("a job's status", () => {
  it("says which attempt its timing is of, as a failed attempt's may be all that was written", async () => {
    const { ctx, objects } = coordinator(record({ executionAttempt: 2, failedAttempts: 1 }));
    assert.equal((await graphJobStatus(ctx, "job")).timingAttempt, undefined);
    const stages = [{ stage: "scan", count: 1, failed: 1, fromMs: 0, toMs: 5, totalMs: 5, maxMs: 5 }];
    objects.set("_jobs/job/timing.json", JSON.stringify({ attempt: 1, outcome: "failed", stages }));
    const status = await graphJobStatus(ctx, "job");
    assert.deepEqual([status.executionAttempt, status.timingAttempt, status.stages], [2, 1, stages]);
  });

  it("keeps the later attempt's timing when an earlier one ends after it", async () => {
    const { ctx, job } = coordinator(record({ executionAttempt: 2 }));
    const timingAfter = async (attempt: number) => {
      await writeAttemptTiming(ctx, job(), attempt, null, { timeline: createStageTimeline(), facts: new Map() }, undefined);
      return (await graphJobStatus(ctx, "job")).timingAttempt;
    };
    assert.deepEqual([await timingAfter(1), await timingAfter(2), await timingAfter(1)], [1, 2, 2]);
  });

  it("leaves out what only recovery reads: a publication's tries, and which attempt's outputs are written", async () => {
    const { ctx } = coordinator(record({ publishing: { tries: 2 }, durableOutputs: { attempt: 1 } }));
    const status = await graphJobStatus(ctx, "job");
    assert.deepEqual([status.state, "publishing" in status, "durableOutputs" in status], ["running", false, false]);
  });

  it("leaves them out of a failed job's too", async () => {
    const failed = { ...record({ publishing: { tries: 3 }, durableOutputs: { attempt: 1 } }), state: "failed", error: "R2 500", errorClass: "retryable" };
    const { ctx } = coordinator(failed as unknown as OpenJob);
    const status = await graphJobStatus(ctx, "job");
    assert.deepEqual([status.state, "publishing" in status, "durableOutputs" in status], ["failed", false, false]);
  });

  it("is read by the runners with the timing of the attempt it ended on", async () => {
    const answers = [
      { state: "completed", executionAttempt: 2 },
      { state: "completed", executionAttempt: 2, timingAttempt: 1, stages: [] },
      { state: "completed", executionAttempt: 2, timingAttempt: 2, stages: [] },
    ];
    const read = await timedRecord(async () => answers.shift() ?? {}, "job", 1);
    assert.equal(read.timingAttempt, 2);
  });
});

describe("alarm recovery", () => {
  const MAY_BE_OUT = "; its result may be published all the same";
  const flat = new Uint8Array(fs.readFileSync(new URL("./fixtures/flat.parquet", import.meta.url)));
  const descriptor: JobDescriptor = {
    sources: [{ location: { bucket: "output", key: "flat.parquet" }, etag: "v1", size: flat.byteLength }],
    byteCap: 1 << 20,
    bucket: "output",
    prefix: "out/",
    kind: "parquet",
  };

  it("finishes a publication whose pointer landed, though a source changed since", async () => {
    const { ctx, job, objects, io, pending } = coordinator(record({ failedAttempts: 1, graphDigest: "d", leaseUntil: 0 }));
    objects.set(descriptorKey("job", "d"), JSON.stringify(descriptor));
    io.failPut = (key) => key === "out/_manifest.json";
    await publishParquet(ctx, job(), output, [part], 1).catch(() => undefined);
    io.failPut = () => false;
    // The coordinator went away before it recorded the failure; `flat.parquet` is gone.
    await recoverGraphJob(ctx);
    await Promise.all(pending);
    assert.equal(job().state, "completed");
    assert.equal(job().manifestKey, "_jobs/job/a1/manifest.json");
  });

  it("fails a job whose descriptor is not what WCOL wrote, and tries no more", async () => {
    const { bucket: _bucket, ...unplaced } = descriptor;
    for (const stored of ["{", JSON.stringify(unplaced)]) {
      const { ctx, job, objects, pending } = coordinator(record({ graphDigest: "d", leaseUntil: 0 }));
      objects.set(descriptorKey("job", "d"), stored);
      await recoverGraphJob(ctx);
      await Promise.all(pending);
      assert.deepEqual([job().state, job().errorClass, job().error, job().executionAttempt], ["failed", "bug", "job descriptor is invalid", 1]);
    }
  });

  it("fails a publication that never lands once its tries run out, keeping what its manifest names", async () => {
    const { ctx, job, objects, io, pending } = coordinator(record({ graphDigest: "d", leaseUntil: 0 }));
    objects.set(descriptorKey("job", "d"), JSON.stringify(descriptor));
    const named = { ...part, objectKey: "_jobs/job/0000000000000001/1/part.parquet" };
    const stray = "_jobs/job/0000000000000002/1/part.parquet";
    objects.set(named.objectKey, "abc");
    objects.set(stray, "abc");
    io.refusePut = (key) => key === "out/_manifest.json";
    const failed = await publishParquet(ctx, job(), output, [named], 1).catch((error: unknown) => error);
    assert.deepEqual(await recordFailure(ctx, "job", 1, failed), { kind: "publish" });
    for (let alarm = 0; alarm < 2 * MAX_ATTEMPTS && job().state === "running"; alarm++) await recoverGraphJob(ctx);
    await Promise.all(pending);
    assert.equal(job().state, "failed");
    assert.equal(job().error, `publishing failed ${MAX_ATTEMPTS} times: R2 refused out/_manifest.json${MAY_BE_OUT}`);
    assert.ok(objects.has(named.objectKey), "its pointer may name it");
    assert.ok(!objects.has(stray));
  });

  it("fails a publication whose every try takes its object with it, once its tries run out", async () => {
    const { ctx, job, objects, io, pending } = coordinator(record({ graphDigest: "d", leaseUntil: 0 }));
    objects.set(descriptorKey("job", "d"), JSON.stringify(descriptor));
    // The pointer's write kills the object: the try's failure is never recorded.
    io.refusePut = (key) => key === "out/_manifest.json" && (io.gone = true);
    await publishParquet(ctx, job(), output, [part], 1).catch(() => undefined);
    for (let alarm = 0; alarm < 4 * MAX_ATTEMPTS && job().state === "running"; alarm++) {
      io.gone = false;
      await recoverGraphJob(ctx).catch(() => undefined);
    }
    await Promise.all(pending);
    assert.equal(job().state, "failed");
    assert.equal(job().error, `publishing failed ${MAX_ATTEMPTS} times: attempt 1 was lost${MAY_BE_OUT}`);
  });

  /**
   * A publication at `published` that used all its tries: the first two writes there took the
   * object with them, and the last landed before the object went, so the job was never completed.
   * Each try after `first`, the attempt's own, is an alarm's. Then the object is back.
   */
  async function lostOnItsLastTry({ ctx, job, objects, io }: ReturnType<typeof coordinator>, published: string, first: () => Promise<unknown>): Promise<void> {
    let writes = 0;
    io.refusePut = (key) => key === published && (writes += 1) < MAX_ATTEMPTS && (io.gone = true);
    io.failPut = (key) => key === published && (io.gone = true);
    await first().catch(() => undefined);
    for (let alarm = 1; alarm < MAX_ATTEMPTS; alarm++) {
      io.gone = false;
      await recoverGraphJob(ctx).catch(() => undefined);
    }
    assert.deepEqual([job().state, job().publishing, objects.has(published)], ["running", { tries: MAX_ATTEMPTS }, true]);
    io.gone = false;
    io.refusePut = io.failPut = () => false;
  }

  it("completes an export whose last try wrote the pointer and was lost before it completed the job", async () => {
    const held = coordinator(record({ graphDigest: "d", leaseUntil: 0 }));
    const { ctx, job, objects, pending } = held;
    objects.set(descriptorKey("job", "d"), JSON.stringify(descriptor));
    await lostOnItsLastTry(held, "out/_manifest.json", () => publishParquet(ctx, job(), output, [part], 1));
    await recoverGraphJob(ctx);
    await Promise.all(pending);
    assert.deepEqual([job().state, job().manifestKey, job().outputObjects, job().error], ["completed", "_jobs/job/a1/manifest.json", 1, undefined]);
  });

  it("completes a model whose last try wrote it and was lost before it completed the job", async () => {
    const options = { numClusters: 1, maxIterations: 10, seed: 42, tolerance: 1e-4 };
    const held = coordinator(record({ kind: "model", graphDigest: "d", leaseUntil: 0 }));
    const { ctx, job, objects, pending } = held;
    objects.set(descriptorKey("job", "d"), JSON.stringify({ sources: descriptor.sources, byteCap: descriptor.byteCap, kind: "model", modelName: "segments", modelOptions: options }));
    const summary = { iterations: 2, converged: true, inertia: 0.5 };
    const artifact = { centroids: [0.5], features: ["x"], means: [1], scales: [1], options };
    await lostOnItsLastTry(held, "_models/segments/model.json", () => publishModel(ctx, job(), 1, { kind: "model", name: "segments" }, artifact, summary));
    await recoverGraphJob(ctx);
    await Promise.all(pending);
    assert.deepEqual([job().state, job().modelKey, job().modelSummary], ["completed", "_models/segments/model.json", summary]);
  });

  it("says that the result may be published when it fails a publication it cannot look for", async () => {
    const held = coordinator(record({ graphDigest: "d", leaseUntil: 0 }));
    const { ctx, job, objects, io, pending } = held;
    objects.set(descriptorKey("job", "d"), JSON.stringify(descriptor));
    await lostOnItsLastTry(held, "out/_manifest.json", () => publishParquet(ctx, job(), output, [part], 1));
    io.refuseGet = (key) => key === "out/_manifest.json";
    await recoverGraphJob(ctx);
    await Promise.all(pending);
    assert.equal(job().state, "failed");
    assert.equal(job().error, `publishing failed ${MAX_ATTEMPTS} times: attempt 1 was lost, and its publication could not be looked for: R2 refused to read out/_manifest.json${MAY_BE_OUT}`);
    assert.ok(objects.has("_jobs/job/a1/manifest.json"));
  });

  it("says so too when what keeps it from looking is no fault of R2's: the tries ran out all the same", async () => {
    const held = coordinator(record({ graphDigest: "d", leaseUntil: 0 }));
    const { ctx, job, objects, pending } = held;
    objects.set(descriptorKey("job", "d"), JSON.stringify(descriptor));
    await lostOnItsLastTry(held, "out/_manifest.json", () => publishParquet(ctx, job(), output, [part], 1));
    objects.delete(descriptorKey("job", "d"));
    await recoverGraphJob(ctx);
    await Promise.all(pending);
    assert.deepEqual([job().state, job().errorClass], ["failed", "retryable"]);
    assert.match(String(job().error), /^publishing failed 3 times: attempt 1 was lost, and its publication could not be looked for: .*; its result may be published all the same$/);
  });

  it("says that the result may be published when the last try's write lands and its answer is lost", async () => {
    const { ctx, job, objects, io, pending } = coordinator(record({ graphDigest: "d", leaseUntil: 0 }));
    objects.set(descriptorKey("job", "d"), JSON.stringify(descriptor));
    io.refusePut = (key) => key === "out/_manifest.json" && (job().publishing?.tries ?? 0) < MAX_ATTEMPTS;
    io.failPut = (key) => key === "out/_manifest.json";
    const failed = await publishParquet(ctx, job(), output, [part], 1).catch((error: unknown) => error);
    assert.deepEqual(await recordFailure(ctx, "job", 1, failed), { kind: "publish" });
    for (let alarm = 0; alarm < 2 * MAX_ATTEMPTS && job().state === "running"; alarm++) await recoverGraphJob(ctx);
    await Promise.all(pending);
    assert.ok(objects.has("out/_manifest.json"), "the pointer is published");
    assert.deepEqual([job().state, job().error], ["failed", `publishing failed ${MAX_ATTEMPTS} times: network connection lost putting out/_manifest.json${MAY_BE_OUT}`]);
  });

  it("says that the result may be published when the first try's write lands and R2 fails every try after", async () => {
    const { ctx, job, objects, io, pending } = coordinator(record({ graphDigest: "d", leaseUntil: 0 }));
    objects.set(descriptorKey("job", "d"), JSON.stringify(descriptor));
    io.failPut = (key) => key === "out/_manifest.json";
    const failed = await publishParquet(ctx, job(), output, [part], 1).catch((error: unknown) => error);
    assert.deepEqual(await recordFailure(ctx, "job", 1, failed), { kind: "publish" });
    io.refuseGet = (key) => key === "out/_manifest.json";
    for (let alarm = 0; alarm < 2 * MAX_ATTEMPTS && job().state === "running"; alarm++) await recoverGraphJob(ctx);
    await Promise.all(pending);
    assert.ok(objects.has("out/_manifest.json"), "the pointer is published");
    assert.deepEqual([job().state, job().error], ["failed", `publishing failed ${MAX_ATTEMPTS} times: R2 refused to read out/_manifest.json${MAY_BE_OUT}`]);
  });

  it("fails a publication whose recovery cannot read the job's descriptor, once its tries run out", async () => {
    const { ctx, job, objects, io, pending } = coordinator(record({ graphDigest: "d", leaseUntil: 0 }));
    objects.set(descriptorKey("job", "d"), JSON.stringify(descriptor));
    io.refusePut = (key) => key === "out/_manifest.json";
    const failed = await publishParquet(ctx, job(), output, [part], 1).catch((error: unknown) => error);
    assert.deepEqual(await recordFailure(ctx, "job", 1, failed), { kind: "publish" });
    io.refuseGet = (key) => key === descriptorKey("job", "d");
    let alarms = 0;
    for (; alarms < 50 && job().state === "running"; alarms++) await recoverGraphJob(ctx);
    await Promise.all(pending);
    // The attempt's own try was the first.
    assert.deepEqual([job().state, job().publishing, alarms], ["failed", { tries: MAX_ATTEMPTS }, MAX_ATTEMPTS - 1]);
    assert.match(String(job().error), /^publishing failed 3 times: R2 refused to read _jobs\/job\//);
  });

  /** A coordinator holding an export of `flat.parquet` on its first attempt, as stored for recovery, and the export's sink tasks. */
  async function exportJob() {
    const coordinatorWasm = await instantiateCoordinatorWasm();
    const footer = await readParquetFooter(async (offset, length) => flat.subarray(offset, offset + length), flat.byteLength);
    const planned = planJob(coordinatorWasm, {
      body: JSON.stringify({
        sources: { t: { bucket: "output", key: "flat.parquet" } },
        sql: "SELECT * FROM t",
        output: { format: "parquet", bucket: "output", prefix: "out/" },
      }),
      footers: [{ fileSize: flat.byteLength, footer }],
      maxNodes: 1,
      minBytesPerNode: 1,
    });
    assert.equal(planned.kind, "parquet");
    assert.equal(planned.graph.kind, "graph");
    if (planned.graph.kind !== "graph") throw new Error("the export has no graph");
    const held = coordinator(record({ failedAttempts: 0, graphDigest: "d", leaseUntil: 0 }));
    held.objects.set("flat.parquet", flat);
    held.objects.set(descriptorKey("job", "d"), JSON.stringify(descriptor));
    held.objects.set(graphObjectKey("job", "d"), planned.graphWire);
    return { ...held, sinks: sinkTaskIds(planned.graph) };
  }

  /** The job completed as attempt 2, publishing the objects attempt 1 wrote for `sinks`. */
  function assertCommittedBySecond(job: () => StoredJob, objects: Map<string, string | Uint8Array>, sinks: readonly number[]): void {
    assert.equal(job().state, "completed");
    assert.equal(job().executionAttempt, 2);
    assert.equal(job().manifestKey, "_jobs/job/a2/manifest.json");
    assert.equal(job().durableOutputs, undefined);
    const manifest = JSON.parse(String(objects.get("out/_manifest.json"))) as { parts: { attempt: number; objectKey: string }[] };
    assert.deepEqual(manifest.parts.map((part) => [part.attempt, part.objectKey]), sinks.map((taskId) => [2, `out/${taskId}.parquet`]));
  }

  it("commits outputs that survived a lost attempt as the next attempt, which it claims", async () => {
    const { ctx, job, objects, rows, pending, sinks } = await exportJob();
    // Attempt 1 recorded every sink's output, then was lost before it published.
    rows.set(jobKey("job"), { ...job(), durableOutputs: { attempt: 1 } });
    objects.set(outputsKey("job", 1), JSON.stringify(sinks.map((taskId) => ({ taskId, objectKey: `out/${taskId}.parquet`, bytes: 3, partitionValues: [] }))));
    for (const taskId of sinks) objects.set(`out/${taskId}.parquet`, "abc");
    await recoverGraphJob(ctx);
    await Promise.all(pending);
    assertCommittedBySecond(job, objects, sinks);
  });

  it("commits what an attempt recorded as written before it was lost, without running the graph again", async () => {
    const { ctx, job, objects, io, pending, sinks } = await exportJob();
    for (const taskId of sinks) objects.set(`out/${taskId}.parquet`, "abc");
    const outputs = sinks.map((taskId) => ({ taskId, objectKey: `out/${taskId}.parquet`, bytes: 3, parts: 1, partitionValues: [] }));
    const prepared = await loadPrepared(ctx, "job", descriptor, "d");
    const graph = graphOf(prepared.plan);
    assert.ok(graph);
    // Attempt 1 ran, and went away as it staged its manifest: before its publication began.
    io.refusePut = (key) => key === "_jobs/job/a1/manifest.json";
    await assert.rejects(finishPrepared(ctx, job(), prepared, { kind: "objects", outputs, graph }, 1, false), /R2 refused/);
    assert.deepEqual([job().durableOutputs, job().publishing], [{ attempt: 1 }, undefined]);
    io.refusePut = () => false;
    await recoverGraphJob(ctx);
    await Promise.all(pending);
    assertCommittedBySecond(job, objects, sinks);
  });

  it("runs the graph again when an object the lost attempt recorded is gone", async () => {
    const { ctx, job, objects, rows, pending, sinks } = await exportJob();
    rows.set(jobKey("job"), { ...job(), durableOutputs: { attempt: 1 } });
    objects.set(outputsKey("job", 1), JSON.stringify(sinks.map((taskId) => ({ taskId, objectKey: `out/${taskId}.parquet`, bytes: 3, partitionValues: [] }))));
    await recoverGraphJob(ctx);
    await Promise.all(pending);
    // No node is bound here: the attempt that had to run a task fails, as one that reuses does not.
    assert.equal(job().executionAttempt, 2);
    assert.notEqual(job().state, "completed");
    assert.ok(!objects.has("out/_manifest.json"));
  });
});
