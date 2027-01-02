/**
 * What a reducer writes about itself is no part of its answer: a grouped query is answered while
 * those R2 writes are still in flight, and the objects stay up until the writes land, when the
 * coordinator folds them into the job's timeline. The coordinator and node objects run in this
 * process, over a bucket that holds those writes back.
 */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { strict as assert } from "node:assert";
import { after, before, describe, it } from "node:test";
import { inProcessCluster, installWorkerWasm, jobBucket, parquetOf, SOURCE } from "./helpers/in-process-cluster.ts";

installWorkerWasm();

let dir: string;
let source: Uint8Array;

before(async () => {
  dir = fs.mkdtempSync(path.join(os.tmpdir(), "wcol-reducer-diagnostics-"));
  source = await parquetOf("SELECT (i % 50)::INTEGER AS k FROM range(20000) r(i)", dir);
});

after(() => {
  fs.rmSync(dir, { recursive: true, force: true });
});

/** A record a task leaves about itself: `_jobs/<job>/a<attempt>/t<task>-<record>.json`. */
const isRecord = (key: string) => /\/t\d+-(?!error)[a-z-]+\.json$/.test(key);

/** The job's bucket, whose tasks' records land only once `release` is called. */
function heldRecords() {
  const bucket = jobBucket(source);
  let release: () => void = () => undefined;
  const released = new Promise<void>((resolve) => (release = resolve));
  const put: typeof bucket.put = async (key, value, options) => {
    if (isRecord(key)) await released;
    return bucket.put(key, value, options);
  };
  return { bucket: { ...bucket, put }, release, records: () => [...bucket.objects.keys()].filter(isRecord) };
}

const grouped = (jobId: string) => ({
  jobId,
  sources: { t: { bucket: "output", key: SOURCE } },
  sql: "SELECT k, COUNT(*) AS c FROM t GROUP BY k ORDER BY k",
  output: { format: "json" },
  maxNodes: 2,
  minBytesPerNode: 1,
  hashReducers: 2,
  reducers: "node",
});

const expected = Array.from({ length: 50 }, (_, k) => [k, 400]);

/** The reducers in a job's timeline: how many reported, and how many of those failed. */
function reducersOf(record: Record<string, unknown>): { count: number; failed: number } {
  const stages = record.stages as { stage: string; count: number; failed: number }[] | undefined;
  assert.ok(stages, JSON.stringify(record).slice(0, 500));
  const { count, failed } = stages.find((stage) => stage.stage === "reducerFinish") ?? { count: 0, failed: 0 };
  return { count, failed };
}

describe("a reducer's records", () => {
  it("land after its query's answer, and still reach the job's timeline", { timeout: 20_000 }, async () => {
    const { bucket, release, records } = heldRecords();
    const jobs = inProcessCluster(bucket);
    const answer = await jobs.submit(grouped("held"));
    assert.equal(answer.status, 200, JSON.stringify(answer.body).slice(0, 500));
    assert.deepEqual((answer.body.rows as unknown[][]).map((row) => row.map(Number)), expected);
    assert.deepEqual(records(), []);
    release();
    await jobs.idle();
    assert.deepEqual(records().filter((key) => key.endsWith("-slots.json")).length, 2);
    assert.deepEqual(reducersOf(await jobs.status("held")), { count: 2, failed: 0 });
  });

  it("of an attempt that failed hold up neither the next attempt nor its timeline", { timeout: 20_000 }, async () => {
    const { bucket, release, records } = heldRecords();
    const jobs = inProcessCluster(bucket);
    // Attempt 1 fails as its first reducer writes; the other is aborted.
    const answer = await jobs.submit({ ...grouped("retried"), failFirstAttemptTaskId: "n2" });
    assert.equal(answer.status, 200, JSON.stringify(answer.body).slice(0, 500));
    assert.deepEqual((answer.body.rows as unknown[][]).map((row) => row.map(Number)), expected);
    release();
    await jobs.idle();
    const status = await jobs.status("retried");
    assert.equal(status.executionAttempt, 2);
    assert.deepEqual(reducersOf(status), { count: 2, failed: 0 });
    const attempts = new Set(records().map((key) => key.split("/")[2] ?? ""));
    assert.deepEqual([...attempts].sort(), ["a1", "a2"]);
  });
});
