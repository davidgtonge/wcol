import { strict as assert } from "node:assert";
import { describe, it } from "node:test";
import {
  completedJob,
  decideRetry,
  failedAttempt,
  publicationTry,
  readDescriptor,
  type JobResult,
  MAX_ATTEMPTS,
  readJobRecord,
  requireJobRecord,
  shouldArmAlarm,
} from "../cloudflare/src/coordinator/record.ts";
import type { GraphJobContext } from "../cloudflare/src/coordinator/context.ts";
import { liveSnapshot } from "../cloudflare/src/coordinator/live-status.ts";
import { publicationOf } from "../cloudflare/src/coordinator/publish.ts";
import { graphJobStatus } from "../cloudflare/src/coordinator/submit.ts";
import { WcolError } from "../src/runtime/error-class.ts";
import { openJob } from "./helpers/job-record.ts";

const results: readonly JobResult[] = [
  { kind: "json", resultKey: "_jobs/job/a1/result.json" },
  { kind: "parquet", manifestKey: "_jobs/job/a1/manifest.json", outputObjects: 2, outputBytes: 30 },
  { kind: "parquet", outputRows: 7, snapshotId: "12", outputObjects: 1, outputBytes: 9 },
  { kind: "parquet", outputRows: 0, outputObjects: 0, outputBytes: 0 },
  { kind: "model", modelName: "m", modelKey: "_models/m/model.json", modelSummary: { iterations: 3, converged: true, inertia: 0.5 } },
];

/** `record` without `field`, as storage would hold a record that never had it. */
const without = (record: object, field: string): Record<string, unknown> => {
  const { [field]: _dropped, ...rest } = record as Record<string, unknown>;
  return rest;
};

describe("reading a stored job record", () => {
  it("reads a job of each state and kind as it was written", () => {
    const open = openJob({ state: "accepted", kind: "json" });
    const retrying = openJob({ error: "connection reset", errorClass: "retryable", publishing: { tries: 2 } });
    const failed = { ...openJob(), state: "failed", error: "unknown column", errorClass: "bad_input" };
    const container = openJob({ reducerRuntime: "container", reducerInstance: "basic" });
    const completed = results.map((result) => completedJob(openJob({ kind: result.kind }), result));
    for (const record of [open, retrying, failed, container, ...completed]) {
      assert.deepEqual(readJobRecord(structuredClone(record)), record);
    }
  });

  it("reads a publication stored as its attempt beside its failed tries, as records once held it", () => {
    const stored = { ...openJob({ executionAttempt: 2 }), publishing: 2, publishFailures: 1 };
    assert.deepEqual(readJobRecord(stored), openJob({ executionAttempt: 2, publishing: { tries: 1 } }));
    assert.deepEqual(readJobRecord({ ...openJob(), publishing: 1 }), openJob({ publishing: { tries: 0 } }));
    const completed = completedJob(openJob(), results[1]!);
    assert.deepEqual(readJobRecord({ ...completed, publishFailures: 2 }), completed);
    assert.equal(readJobRecord({ ...openJob(), publishing: { tries: "1" } }), undefined);
  });

  it("refuses a value that is no record", () => {
    for (const value of [undefined, null, "job", 7, [], {}]) assert.equal(readJobRecord(value), undefined);
    assert.throws(() => requireJobRecord({}), (error: unknown) => error instanceof WcolError && error.errorClass === "bug");
  });

  it("refuses a record without a field every job has", () => {
    const fields = ["jobId", "kind", "state", "executionAttempt", "failedAttempts", "nodeCount", "createdAt", "updatedAt", "leaseUntil", "syncOnly", "reducerReason", "requestFingerprint", "graphDigest"];
    for (const field of fields) assert.equal(readJobRecord(without(openJob(), field)), undefined, field);
    assert.equal(readJobRecord({ ...openJob(), state: "paused" }), undefined);
    assert.equal(readJobRecord({ ...openJob(), kind: "csv" }), undefined);
    assert.equal(readJobRecord({ ...openJob(), executionAttempt: "1" }), undefined);
    assert.equal(readJobRecord({ ...openJob(), errorClass: "fatal" }), undefined);
    assert.equal(readJobRecord({ ...openJob(), durableOutputs: 1 }), undefined);
  });

  it("refuses a failed job that does not say why, and a completed one without its kind's result", () => {
    const failed = { ...openJob(), state: "failed", error: "unknown column", errorClass: "bad_input" };
    assert.equal(readJobRecord(without(failed, "error")), undefined);
    assert.equal(readJobRecord(without(failed, "errorClass")), undefined);
    const required: readonly (readonly [JobResult, readonly string[]])[] = [
      [results[0]!, ["resultKey"]],
      [results[1]!, ["manifestKey", "outputObjects", "outputBytes"]],
      [results[2]!, ["outputRows", "outputObjects", "outputBytes"]],
      [results[4]!, ["modelName", "modelKey", "modelSummary"]],
    ];
    for (const [result, fields] of required) {
      const completed = completedJob(openJob({ kind: result.kind }), result);
      for (const field of fields) assert.equal(readJobRecord(without(completed, field)), undefined, `${result.kind} without ${field}`);
    }
    // A JSON job's record with an export's result is not a completed JSON job.
    assert.equal(readJobRecord({ ...completedJob(openJob(), results[1]!), kind: "json" }), undefined);
  });

  it("refuses container reducers that name no instance, and an instance without them", () => {
    assert.equal(readJobRecord({ ...openJob(), reducerRuntime: "container" }), undefined);
    assert.equal(readJobRecord({ ...openJob(), reducerRuntime: "container", reducerInstance: "huge" }), undefined);
    assert.equal(readJobRecord({ ...openJob(), reducerInstance: "basic" }), undefined);
  });
});

describe("every record the coordinator writes", () => {
  it("reads back as it was written, whatever its failure said", () => {
    const messages = ["connection reset", "", "x".repeat(10_000)];
    const classes = ["retryable", "bad_input", "refused", "bug"] as const;
    const starts = [
      openJob({ state: "accepted" }),
      openJob(),
      openJob({ failedAttempts: 1, error: "", errorClass: "retryable" }),
      openJob({ executionAttempt: MAX_ATTEMPTS, failedAttempts: MAX_ATTEMPTS - 1 }),
      openJob({ publishing: { tries: 1 } }),
      openJob({ publishing: { tries: MAX_ATTEMPTS } }),
      openJob({ executionAttempt: 2, failedAttempts: 1, durableOutputs: { attempt: 1 } }),
      openJob({ reducerRuntime: "container", reducerInstance: "standard-1", maxActiveIngress: 4 }),
    ];
    const written = [
      ...starts,
      ...starts.flatMap((job) => messages.flatMap((message) => classes.map((errorClass) => failedAttempt(job, errorClass, message).record))),
      ...starts.flatMap((job) => results.filter((result) => result.kind === job.kind).map((result) => completedJob(job, result))),
    ];
    const states = new Set(written.map((record) => record.state));
    assert.deepEqual([...states].sort(), ["accepted", "completed", "failed", "running"]);
    for (const record of written) assert.deepEqual(readJobRecord(structuredClone(record)), record, JSON.stringify(record).slice(0, 300));
  });

  it("keeps a job whose attempt failed without a message for the attempt that follows", () => {
    const { record, step } = failedAttempt(openJob(), "retryable", "");
    assert.deepEqual(step, { kind: "attempt" });
    assert.deepEqual([record.state, record.state === "running" ? record.error : undefined], ["running", ""]);
    assert.deepEqual(readJobRecord(structuredClone(record)), record);
  });
});

describe("a stored record that cannot be read", () => {
  it("is a mistake of ours where the job is asked for, and no job only when nothing is stored", async () => {
    const holding = (stored: unknown) => ({ store: { get: async () => stored }, live: new Map() }) as unknown as GraphJobContext;
    assert.equal(await liveSnapshot(holding(undefined), "job", 0), null);
    const unreadable = { ...openJob(), state: "paused" };
    const isBug = (error: unknown) => error instanceof WcolError && error.errorClass === "bug";
    await assert.rejects(liveSnapshot(holding(unreadable), "job", 0), isBug);
    await assert.rejects(graphJobStatus(holding(unreadable), "job"), isBug);
  });
});

describe("a job's transitions", () => {
  it("completes with its kind's result, and keeps nothing of the attempts that failed before", () => {
    const unfinished = { publishing: { tries: 2 }, durableOutputs: { attempt: 1 }, error: "connection reset", errorClass: "retryable" } as const;
    const job = openJob({ ...unfinished, leaseUntil: 99, failedAttempts: 1 });
    const completed = completedJob(job, results[1]!);
    assert.deepEqual(completed, {
      jobId: "job",
      kind: "parquet",
      state: "completed",
      executionAttempt: 1,
      failedAttempts: 1,
      nodeCount: 1,
      createdAt: 1,
      updatedAt: 1,
      leaseUntil: 0,
      syncOnly: false,
      reducerReason: "",
      requestFingerprint: "fingerprint",
      graphDigest: "digest",
      manifestKey: "_jobs/job/a1/manifest.json",
      outputObjects: 2,
      outputBytes: 30,
    });
  });

  it("is a bug to complete a job with another kind's result", () => {
    assert.throws(
      () => completedJob(openJob({ kind: "json" }), results[1]!),
      (error: unknown) => error instanceof WcolError && error.errorClass === "bug" && error.message === "a json job completed with the result of a parquet job",
    );
  });

  it("counts a failed attempt, and leaves the job to its next attempt while the failure may pass", () => {
    const { record, step } = failedAttempt(openJob({ leaseUntil: 99 }), "retryable", "connection reset");
    assert.deepEqual(step, { kind: "attempt" });
    assert.deepEqual(record, { ...openJob({ leaseUntil: 99 }), failedAttempts: 1, error: "connection reset", errorClass: "retryable" });
  });

  it("fails the job, and lets go of it, on a failure another attempt would meet again", () => {
    const { record, step } = failedAttempt(openJob({ leaseUntil: 99 }), "bad_input", "unknown column");
    assert.deepEqual(step, { kind: "fail" });
    assert.deepEqual(record, { ...openJob(), state: "failed", failedAttempts: 1, error: "unknown column", errorClass: "bad_input", leaseUntil: 0 });
  });

  it("says that the attempts ran out, and cuts the message to what a record holds", () => {
    const last = openJob({ executionAttempt: MAX_ATTEMPTS, failedAttempts: MAX_ATTEMPTS - 1 });
    const { record, step } = failedAttempt(last, "retryable", "x".repeat(10_000));
    assert.deepEqual(step, { kind: "exhausted", of: "attempts" });
    assert.equal(record.state, "failed");
    assert.equal(record.state === "failed" ? record.error.length : 0, 500);
    assert.match(record.state === "failed" ? record.error : "", /^failed after 3 attempts: x/);
  });

  it("says that a publication whose tries ran out may be published, however long its cause", () => {
    const warning = "; its result may be published all the same";
    const last = openJob({ publishing: { tries: MAX_ATTEMPTS } });
    const said = (message: string) => {
      const { record, step } = failedAttempt(last, "retryable", message);
      assert.deepEqual(step, { kind: "exhausted", of: "publication" });
      return record.state === "failed" ? record.error : "";
    };
    assert.equal(said("R2 500"), `publishing failed 3 times: R2 500${warning}`);
    const error = said("x".repeat(10_000));
    assert.deepEqual([error.length, error.startsWith("publishing failed 3 times: xxx"), error.endsWith(`xxx${warning}`)], [500, true, true]);
  });

  it("lets recovery take a job whose publication failed at once, its try counted when it began", () => {
    const publishing = { tries: 1 };
    const { record, step } = failedAttempt(openJob({ publishing, leaseUntil: 99 }), "retryable", "R2 unavailable");
    assert.deepEqual(step, { kind: "publish" });
    assert.deepEqual(record, { ...openJob({ publishing }), failedAttempts: 1, error: "R2 unavailable", errorClass: "retryable", leaseUntil: 0 });
  });

  it("counts each try to publish before it is made, and fails the job once they run out, however the last ended", () => {
    const tries = Array.from({ length: MAX_ATTEMPTS }).reduce<ReturnType<typeof publicationTry>>((job) => publicationTry(job), openJob());
    assert.deepEqual(tries.publishing, { tries: MAX_ATTEMPTS });
    assert.deepEqual(decideRetry(publicationTry(openJob()), "retryable"), { kind: "publish" });
    assert.deepEqual(decideRetry(tries, "retryable"), { kind: "exhausted", of: "publication" });
    assert.deepEqual(failedAttempt(tries, "retryable", "R2 unavailable").step, { kind: "exhausted", of: "publication" });
  });
});

/** What descriptors held whatever the job's kind, as they were stored before their kinds were types: with a `fingerprint` nothing read. */
const facts = {
  fingerprint: "10767100cebf859a59e59e4a10908c3a6b9dff0dbf02da4ed2ae390874ba6151",
  sources: [{ location: { bucket: "output", key: "t.parquet" }, etag: "v1", size: 6283 }],
  icebergTables: [],
  byteCap: 1048576,
};
const stepBody = '{"jobId":"steps","sql":"SELECT k FROM t WHERE k IN (SELECT k FROM t WHERE v > 990)"}';
/** One descriptor of each kind of job, as they were stored then: `rowCap` was 0 where a job had none. */
const descriptors = {
  json: { ...facts, rowCap: 1000, kind: "json" },
  unpinned: { ...facts, sources: [{ location: { url: "https://example.com/t.parquet" }, etag: "", size: 6283 }], rowCap: 1000, kind: "json" },
  jsonSteps: { ...facts, rowCap: 1000, kind: "json", stepBody },
  parquet: { ...facts, rowCap: 0, kind: "parquet", bucket: "output", prefix: "out/" },
  parquetSteps: { ...facts, rowCap: 0, kind: "parquet", bucket: "output", prefix: "out/", stepBody },
  append: {
    ...facts,
    append: {
      name: { catalog: "main", namespace: ["db"], table: "events" },
      target: '{"data-path":"s3://warehouse/db/events/data","format-version":2,"location":"s3://warehouse/db/events"}',
      snapshotId: "2614006462644298421",
    },
    rowCap: 0,
    kind: "parquet",
    bucket: "output",
    prefix: "",
  },
  icebergTable: { ...facts, icebergTables: ['{"files":3,"schema":{"fields":[],"schema-id":1,"type":"struct"}}'], rowCap: 1000, kind: "json" },
  model: { ...facts, rowCap: 0, kind: "model", modelName: "m", modelOptions: { numClusters: 2, maxIterations: 3, seed: 42, tolerance: 0.0001 } },
};

describe("reading a stored job descriptor", () => {
  it("reads one of each kind as it was written", () => {
    for (const stored of Object.values(descriptors)) assert.deepEqual(readDescriptor(JSON.stringify(stored)), stored);
  });

  it("says where each kind of job publishes", () => {
    const publication = (stored: object) => publicationOf(readDescriptor(JSON.stringify(stored)));
    assert.deepEqual(publication(descriptors.parquet), { kind: "parquet", bucket: "output", prefix: "out/" });
    assert.deepEqual(publication(descriptors.append), { kind: "iceberg", append: descriptors.append.append });
    assert.deepEqual(publication(descriptors.model), { kind: "model", name: "m" });
    assert.throws(() => publication(descriptors.json), { errorClass: "bug" });
  });

  it("is a bug where it lacks what its kind promises, or holds it wrong", () => {
    const wrong: [object, string[]][] = [
      [descriptors.json, ["sources", "byteCap", "kind", "rowCap"]],
      [descriptors.parquet, ["bucket", "prefix"]],
      [descriptors.model, ["modelName", "modelOptions"]],
    ];
    const texts = [
      "",
      "{",
      "[]",
      "null",
      ...wrong.flatMap(([stored, fields]) => fields.map((field) => JSON.stringify(without(stored, field)))),
      ...[
        { ...descriptors.parquet, bucket: "" },
        { ...descriptors.append, append: without(descriptors.append.append, "snapshotId") },
        { ...descriptors.append, append: { ...descriptors.append.append, name: { catalog: "lake", table: "t" } } },
        { ...descriptors.model, modelOptions: { numClusters: 2 } },
        { ...descriptors.jsonSteps, stepBody: 1 },
        { ...descriptors.json, sources: [{ location: { bucket: "output" }, etag: "v1", size: 1 }] },
        { ...descriptors.json, sources: [{ location: { bucket: "output", key: "t.parquet" }, size: 1 }] },
      ].map((stored) => JSON.stringify(stored)),
    ];
    for (const text of texts) assert.throws(() => readDescriptor(text), { errorClass: "bug", message: "job descriptor is invalid" }, text);
  });
});

describe("a job without an alarm", () => {
  it("is stranded only while it goes on and no attempt holds it", () => {
    const now = 1_000_000;
    assert.equal(shouldArmAlarm(openJob({ leaseUntil: now + 1 }), null, now), false);
    assert.equal(shouldArmAlarm(openJob({ state: "accepted", leaseUntil: now - 1 }), null, now), true);
    assert.equal(shouldArmAlarm(openJob({ leaseUntil: now - 1 }), now + 10, now), false);
    assert.equal(shouldArmAlarm(completedJob(openJob({ kind: "json" }), results[0]!), null, now), false);
    assert.equal(shouldArmAlarm(failedAttempt(openJob(), "bug", "broken").record, null, now), false);
  });
});
