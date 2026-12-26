import { strict as assert } from "node:assert";
import { describe, it } from "node:test";
import {
  completedJob,
  failedAttempt,
  type JobResult,
  MAX_ATTEMPTS,
  readJobRecord,
  requireJobRecord,
} from "../cloudflare/src/coordinator/record.ts";
import type { GraphJobContext } from "../cloudflare/src/coordinator/context.ts";
import { liveSnapshot } from "../cloudflare/src/coordinator/live-status.ts";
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
    const retrying = openJob({ error: "connection reset", errorClass: "retryable", publishing: 1, publishFailures: 1 });
    const failed = { ...openJob(), state: "failed", error: "unknown column", errorClass: "bad_input" };
    const container = openJob({ reducerRuntime: "container", reducerInstance: "basic" });
    const completed = results.map((result) => completedJob(openJob({ kind: result.kind }), result));
    for (const record of [open, retrying, failed, container, ...completed]) {
      assert.deepEqual(readJobRecord(structuredClone(record)), record);
    }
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
      openJob({ publishing: 1 }),
      openJob({ publishing: 1, publishFailures: MAX_ATTEMPTS - 1 }),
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
    const job = openJob({ publishing: 2, publishFailures: 1, error: "connection reset", errorClass: "retryable", leaseUntil: 99, failedAttempts: 1 });
    const completed = completedJob(job, results[1]!);
    assert.deepEqual(completed, {
      jobId: "job",
      kind: "parquet",
      state: "completed",
      executionAttempt: 1,
      failedAttempts: 1,
      publishFailures: 1,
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

  it("counts a failure while publishing against the publication, and lets recovery take the job at once", () => {
    const { record, step } = failedAttempt(openJob({ publishing: 1, leaseUntil: 99 }), "retryable", "R2 unavailable");
    assert.deepEqual(step, { kind: "publish" });
    assert.deepEqual(record, {
      ...openJob({ publishing: 1 }),
      failedAttempts: 1,
      publishFailures: 1,
      error: "R2 unavailable",
      errorClass: "retryable",
      leaseUntil: 0,
    });
  });
});
