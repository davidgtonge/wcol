/**
 * A job's recovery files, its graph and descriptor in R2, are written beside its first attempt.
 * Recovery finishes a publication from them, so an export publishes only once they are there. A
 * JSON answer needs neither, and neither waits for them nor fails with them. The coordinator and
 * node objects run in this process, over a bucket that holds back or refuses those writes.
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
  dir = fs.mkdtempSync(path.join(os.tmpdir(), "wcol-recovery-artefacts-"));
  source = await parquetOf("SELECT (i % 50)::INTEGER AS k FROM range(20000) r(i)", dir);
});

after(() => {
  fs.rmSync(dir, { recursive: true, force: true });
});

/** The job's bucket: each write of a recovery file waits for `artefact`, and fails if it does. */
function bucketWith(artefact: () => Promise<void>) {
  const bucket = jobBucket(source);
  const written = () => [...bucket.objects.keys()].map((key) => /\/(graph|descriptor)-/.exec(key)?.[1]).filter((name) => name !== undefined);
  const put: typeof bucket.put = async (key, value, options) => {
    if (/^_jobs\/[^/]+\/(graph|descriptor)-/.test(key)) await artefact();
    return bucket.put(key, value, options);
  };
  return { bucket: { ...bucket, put }, written: () => written().sort() };
}

const grouped = (jobId: string, output: Record<string, unknown>) => ({
  jobId,
  sources: { t: { bucket: "output", key: SOURCE } },
  sql: "SELECT k, COUNT(*) AS c FROM t GROUP BY k ORDER BY k",
  output,
  maxNodes: 2,
  minBytesPerNode: 1,
});
const json = { format: "json" };

const expected = Array.from({ length: 50 }, (_, k) => [k, 400]);
const rowsOf = (answer: { status: number; body: Record<string, unknown> }): unknown[] => {
  assert.equal(answer.status, 200, JSON.stringify(answer.body).slice(0, 500));
  return (answer.body.rows as unknown[][]).map((row) => row.map(Number));
};

/** Wait until `done`, looking every 10 ms for up to 10 s. */
async function until(done: () => boolean | Promise<boolean>): Promise<void> {
  const deadline = Date.now() + 10_000;
  while (!(await done())) {
    assert.ok(Date.now() < deadline, `not within 10 s: ${done}`);
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

describe("a job's recovery files", () => {
  it("are not waited for by a JSON answer", { timeout: 20_000 }, async () => {
    let release: () => void = () => undefined;
    const released = new Promise<void>((resolve) => (release = resolve));
    const { bucket, written } = bucketWith(() => released);
    const jobs = inProcessCluster(bucket);
    assert.deepEqual(rowsOf(await jobs.submit(grouped("json-held", json))), expected);
    assert.deepEqual(written(), []);
    assert.equal((await jobs.status("json-held")).state, "completed");
    release();
    await until(() => written().length === 2);
    assert.equal((await jobs.status("json-held")).state, "completed");
  });

  it("do not fail a JSON answer when they cannot be written", { timeout: 20_000 }, async () => {
    const { bucket } = bucketWith(async () => {
      throw new Error("R2 refused");
    });
    const jobs = inProcessCluster(bucket);
    assert.deepEqual(rowsOf(await jobs.submit(grouped("json-refused", json))), expected);
    assert.equal((await jobs.status("json-refused")).executionAttempt, 1);
  });

  it("are written again before a retry when the first attempt's writes failed", { timeout: 20_000 }, async () => {
    let refusals = 2;
    const { bucket, written } = bucketWith(async () => {
      if (refusals-- > 0) throw new Error("R2 refused");
    });
    const jobs = inProcessCluster(bucket);
    // The first attempt fails as its merge writes, whatever became of the files.
    const answer = await jobs.submit({ ...grouped("json-retried", json), failFirstAttemptTaskId: "n2" });
    assert.deepEqual(rowsOf(answer), expected);
    assert.equal((await jobs.status("json-retried")).executionAttempt, 2);
    await until(() => written().length === 2);
    assert.deepEqual(written(), ["descriptor", "graph"]);
  });

  it("hold an export's publication back until they are written", { timeout: 20_000 }, async () => {
    let release: () => void = () => undefined;
    const released = new Promise<void>((resolve) => (release = resolve));
    const { bucket } = bucketWith(() => released);
    const jobs = inProcessCluster(bucket);
    const accepted = await jobs.submit(grouped("export-held", { format: "parquet", bucket: "output", prefix: "out/" }));
    assert.equal(accepted.status, 202, JSON.stringify(accepted.body));
    // The attempt ran: its timeline is written as it ends, and only its commit is left.
    await until(() => bucket.objects.has("_jobs/export-held/timing.json"));
    await new Promise((resolve) => setTimeout(resolve, 100));
    assert.equal((await jobs.status("export-held")).state, "running");
    assert.ok(!bucket.objects.has("out/_manifest.json"), "published before its recovery files were written");
    release();
    await until(async () => (await jobs.status("export-held")).state === "completed");
    assert.ok(bucket.objects.has("out/_manifest.json"));
  });
});
