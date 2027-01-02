/**
 * Subqueries on the Cloudflare coordinator, its objects in this process: each runs first as a
 * step of the job, a graph of its own whose rows the planner turns into the next graph's
 * literals, or, for a CTE or derived table that groups its rows, whose table the next graph
 * reads, all under the job's one attempt. A JSON answer and a Parquet export match DuckDB's.
 */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { strict as assert } from "node:assert";
import { after, before, describe, it } from "node:test";
import { DuckDBInstance } from "@duckdb/node-api";
import { type JobRecord, jobRows } from "../scripts/harness.ts";
import { deferred } from "../src/runtime/concurrency.ts";
import { WcolError } from "../src/runtime/error-class.ts";
import { inProcessCluster, installWorkerWasm, jobBucket, mortalCoordinator, nativeContainers, parquetOf, SOURCE } from "./helpers/in-process-cluster.ts";

installWorkerWasm();

const ROWS = 20_000;
const job = (jobId: string, sql: string, output: Record<string, unknown>) => ({
  jobId,
  sources: { t: { bucket: "output", key: SOURCE } },
  sql,
  output,
  maxNodes: 2,
  minBytesPerNode: 1,
});

let dir: string;
let source: Uint8Array;

before(async () => {
  dir = fs.mkdtempSync(path.join(os.tmpdir(), "wcol-subquery-steps-"));
  source = await parquetOf(
    `SELECT i::INTEGER AS i, (i % 50)::INTEGER AS k, (i * 7919 % 1000)::INTEGER AS v, 'w' || (i % 13) AS s FROM range(${ROWS}) r(i)`,
    dir,
  );
});

after(() => {
  fs.rmSync(dir, { recursive: true, force: true });
});

/** DuckDB's rows for `sql` over `files`, read as table `t`, numbers as numbers. */
async function duckRows(sql: string, files: string[]): Promise<unknown[][]> {
  const duck = await (await DuckDBInstance.create(":memory:")).connect();
  await duck.run(`CREATE VIEW t AS SELECT * FROM read_parquet([${files.map((file) => `'${file}'`).join(", ")}])`);
  const rows = (await duck.runAndReadAll(sql)).getRows();
  return rows.map((row) => row.map((cell) => (typeof cell === "bigint" ? Number(cell) : cell)));
}

describe("subqueries on the coordinator", () => {
  it("answers in JSON from a graph a subquery planned", { timeout: 60_000 }, async () => {
    const sql =
      "SELECT k, COUNT(*) AS c FROM t WHERE k IN (SELECT k FROM t WHERE v > 990) AND v > (SELECT AVG(v) FROM t) GROUP BY k ORDER BY k";
    const answer = await inProcessCluster(jobBucket(source)).submit(job("subquery-json", sql, { format: "json" }));
    assert.equal(answer.status, 200, JSON.stringify(answer.body).slice(0, 500));
    const rows = (answer.body.rows as unknown[][]).map((row) => row.map(Number));
    assert.deepEqual(rows, await duckRows(sql, [path.join(dir, SOURCE)]));
    assert.ok(rows.length > 0);
  });

  it("reruns every step in the attempt after one that failed", { timeout: 60_000 }, async () => {
    const sql = "SELECT COUNT(*) AS c FROM t WHERE s IN (SELECT s FROM t WHERE v = 7)";
    const jobs = inProcessCluster(jobBucket(source));
    // The first attempt fails in its first graph, the subquery's step, as its reducer writes.
    const answer = await jobs.submit({ ...job("subquery-retry", sql, { format: "json" }), failFirstAttemptTaskId: "n2" });
    assert.equal(answer.status, 200, JSON.stringify(answer.body).slice(0, 500));
    assert.deepEqual((answer.body.rows as unknown[][]).map((row) => row.map(Number)), await duckRows(sql, [path.join(dir, SOURCE)]));
    assert.equal((await jobs.status("subquery-retry")).executionAttempt, 2);
  });

  /** Export through a step over `bucket` and check the files' rows; the attempt that did, and how many files. */
  const exported = async (bucket: ReturnType<typeof jobBucket>, jobId: string) => {
    const jobs = inProcessCluster(bucket);
    // The step reads one row group, so one scan; the export reads them all, on two.
    const sql = "SELECT i, k, v, s FROM t WHERE k NOT IN (SELECT k FROM t WHERE i < 10)";
    const output = { format: "parquet", bucket: "output", prefix: "out/", targetFileBytes: 65_536 };
    const accepted = await jobs.submit(job(jobId, sql, output));
    assert.equal(accepted.status, 202, JSON.stringify(accepted.body).slice(0, 500));
    let record = await jobs.status(jobId);
    for (let wait = 0; record.state !== "completed" && record.state !== "failed" && wait < 600; wait++) {
      await new Promise((resolve) => setTimeout(resolve, 50));
      record = await jobs.status(jobId);
    }
    assert.equal(record.state, "completed", JSON.stringify(record).slice(0, 500));
    const manifest = JSON.parse(new TextDecoder().decode(bucket.objects.get(String(record.manifestKey)) as Uint8Array)) as {
      parts: { objectKey: string }[];
    };
    const files = manifest.parts.map(({ objectKey }, at) => {
      const file = path.join(dir, `part-${at}.parquet`);
      fs.writeFileSync(file, bucket.objects.get(objectKey) as Uint8Array);
      return file;
    });
    const summary = "SELECT COUNT(*), SUM(k), SUM(v), COUNT(DISTINCT s), COUNT(DISTINCT i) FROM t";
    const expected = await duckRows(summary.replace("FROM t", `FROM (${sql})`), [path.join(dir, SOURCE)]);
    assert.deepEqual(await duckRows(summary, files), expected);
    assert.ok(Number(expected[0]?.[0]) > 0);
    return { attempt: record.executionAttempt, files: files.length };
  };

  it("exports Parquet from the last graph of a job of steps", { timeout: 60_000 }, async () => {
    await exported(jobBucket(source), "subquery-parquet");
  });

  it("exports every file again after an attempt that wrote them all and published none", { timeout: 60_000 }, async () => {
    const bucket = jobBucket(source);
    const put = bucket.put;
    bucket.put = async function (key, ...rest) {
      if (key === "_jobs/subquery-lost/a1/manifest.json") throw new Error("network connection lost");
      return put.call(this, key, ...rest);
    };
    const { attempt, files } = await exported(bucket, "subquery-lost");
    assert.equal(attempt, 2);
    // The step's one sink is task 1, as is the export's second file: found, it must not pass
    // for the whole export.
    assert.equal(files, 2);
  });
});

describe("CTEs and derived tables on the coordinator", () => {
  /** The keys of the objects a job's step `step` wrote in `attempt`. */
  const stepKeys = (bucket: ReturnType<typeof jobBucket>, jobId: string, step: number, attempt: number) =>
    [...bucket.objects.keys()].filter((key) => key.startsWith(`_jobs/${jobId}/s${step}/`) && key.endsWith(`/${attempt}/part.parquet`));

  it("answers from the table a grouping CTE's step wrote", { timeout: 60_000 }, async () => {
    const bucket = jobBucket(source);
    const sql =
      "WITH g AS (SELECT s, k, COUNT(*) AS c, SUM(v) AS sv FROM t GROUP BY s, k) SELECT COUNT(*), SUM(c), MAX(sv) FROM g WHERE c > (SELECT AVG(c) FROM g WHERE k < 25)";
    const answer = await inProcessCluster(bucket).submit(job("cte-json", sql, { format: "json" }));
    assert.equal(answer.status, 200, JSON.stringify(answer.body).slice(0, 500));
    assert.deepEqual((answer.body.rows as unknown[][]).map((row) => row.map(Number)), await duckRows(sql, [path.join(dir, SOURCE)]));
    // The CTE's table, once; then the scalar subquery's rows, read from it.
    assert.ok(stepKeys(bucket, "cte-json", 0, 1).length > 0);
    assert.equal(stepKeys(bucket, "cte-json", 1, 1).length, 0);
  });

  it("answers from the rows a VALUES writes, by a task that no other sends to", { timeout: 60_000 }, async () => {
    const bucket = jobBucket(source);
    const sql =
      "WITH names (k, name, share) AS (VALUES (1, 'one', 0.5), (2, NULL, 1.25), (99, 'none', NULL)) SELECT names.k, name, share, COUNT(*) AS c FROM t JOIN names ON t.k = names.k GROUP BY names.k, name, share ORDER BY names.k";
    const answer = await inProcessCluster(bucket).submit(job("values-json", sql, { format: "json" }));
    assert.equal(answer.status, 200, JSON.stringify(answer.body).slice(0, 500));
    assert.deepEqual(answer.body.rows, [[1, "one", 0.5, 400], [2, null, 1.25, 400]]);
    assert.equal(stepKeys(bucket, "values-json", 0, 1).length, 1);
  });

  it("writes a derived table in the attempt after one that failed", { timeout: 60_000 }, async () => {
    const bucket = jobBucket(source);
    const jobs = inProcessCluster(bucket);
    const sql =
      "SELECT COUNT(*), SUM(c), MIN(c) FROM (SELECT s, k, COUNT(*) AS c FROM t WHERE v > (SELECT AVG(v) FROM t WHERE k = 3) GROUP BY s, k ORDER BY c DESC, s, k LIMIT 40)";
    // The first attempt fails in its first graph, the scalar subquery's step, as its reducer
    // writes; the next runs it again, then the derived table's.
    const answer = await jobs.submit({ ...job("cte-retry", sql, { format: "json" }), failFirstAttemptTaskId: "n2" });
    assert.equal(answer.status, 200, JSON.stringify(answer.body).slice(0, 500));
    assert.deepEqual((answer.body.rows as unknown[][]).map((row) => row.map(Number)), await duckRows(sql, [path.join(dir, SOURCE)]));
    assert.equal((await jobs.status("cte-retry")).executionAttempt, 2);
    assert.ok(stepKeys(bucket, "cte-retry", 1, 2).length > 0);
  });
});

describe("the nodes of a job's later graphs", () => {
  // The step reads one row group, on the coordinator; the next graph reads them all, on nodes 0
  // and 1, and reduces on 2 and 3.
  const wider = "SELECT k, COUNT(*) AS c FROM t WHERE v > (SELECT AVG(v) FROM t WHERE i < 10) GROUP BY k ORDER BY k";

  const until = async (done: () => boolean | Promise<boolean>) => {
    for (let looks = 0; !(await done()); looks++) {
      assert.ok(looks < 2_000, `not within 20 s: ${done}`);
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
  };

  for (const reducers of ["node", "container"] as const) {
    it(`stop before the next attempt begins, when the coordinator is lost with ${reducers} reducers open`, { timeout: 60_000 }, async () => {
      const jobId = `later-${reducers}`;
      const { life, Mortal, record, expire } = mortalCoordinator(jobId);
      const containers = nativeContainers(dir);
      let loseCalls: (error: Error) => void = () => undefined;
      const lost = new Promise<never>((_, reject) => (loseCalls = reject));
      lost.catch(() => undefined);
      const held = () => jobs.holding().filter((name) => name.startsWith(`graph:${jobId}:a1:`));
      let atNext: string[] | undefined;
      const jobs = inProcessCluster(jobBucket(source), {
        Coordinator: Mortal,
        containers,
        env: { WCOL_JOB_SYNC_MS: "0" },
        // The first attempt's scans never start, so its reducers wait for them; nothing of it is heard again.
        before: ({ method, params }) => {
          // `reach` and `placement` take none.
          const executionAttempt = (params as { executionAttempt: number } | undefined)?.executionAttempt;
          if (executionAttempt === 1 && method === "runTask") return lost;
          if (executionAttempt === 2) atNext ??= held();
        },
      });
      try {
        const accepted = await jobs.submit({ ...job(jobId, wider, { format: "json" }), hashReducers: 2, reducers });
        assert.equal(accepted.status, 202, JSON.stringify(accepted.body));
        await until(() => held().length === 2);
        assert.deepEqual(held(), [`graph:${jobId}:a1:s2`, `graph:${jobId}:a1:s3`]);
        life.gone = true;
        await expire();
        life.gone = false;
        await jobs.alarm(jobId);
        await until(async () => (await record()).state !== "running");
        assert.deepEqual(atNext, []);
        const { state, executionAttempt, nodeCount } = await record();
        assert.deepEqual([state, executionAttempt, nodeCount], ["completed", 2, 4]);
      } finally {
        loseCalls(new WcolError("retryable", "the coordinator is lost"));
        await jobs.idle();
        containers.stop();
      }
    });
  }

  it("are not opened by an attempt that lost the job in its first graph, and the next attempt's answer and timing stand", { timeout: 60_000 }, async () => {
    const jobId = "later-lost";
    const { Mortal, record, expire } = mortalCoordinator(jobId);
    const bucket = jobBucket(source);
    const get = bucket.get.bind(bucket);
    const [reading, reread] = [deferred(), deferred()];
    let held = false;
    // The first read of the table's rows, in the first attempt's step; its footer is at its end.
    bucket.get = async (key, options) => {
      if (!held && key === SOURCE && (options?.range?.offset ?? Infinity) < 1024) {
        held = true;
        reading.resolve();
        await reread.promise;
      }
      return get(key, options);
    };
    const called = new Set<number>();
    const jobs = inProcessCluster(bucket, {
      Coordinator: Mortal,
      env: { WCOL_JOB_SYNC_MS: "0" },
      before: ({ method, params }) => {
        if (method === "runTask") called.add((params as { executionAttempt: number }).executionAttempt);
      },
    });
    const timing = () => {
      const file = bucket.objects.get(`_jobs/${jobId}/timing.json`);
      return file && (JSON.parse(new TextDecoder().decode(file)) as { attempt: number; outcome: string });
    };
    try {
      const accepted = await jobs.submit({ ...job(jobId, wider, { format: "json" }), hashReducers: 2 });
      assert.equal(accepted.status, 202, JSON.stringify(accepted.body));
      await reading.promise;
      // Recovery reads the job's graph and descriptor, written beside the first attempt.
      await until(() => ["graph", "descriptor"].every((kind) => [...bucket.objects.keys()].some((key) => key.startsWith(`_jobs/${jobId}/${kind}-`))));
      await expire();
      await jobs.alarm(jobId);
      await until(async () => (await record()).state !== "running" && timing() !== undefined);
      const won = await record();
      assert.deepEqual([won.state, won.executionAttempt, won.failedAttempts], ["completed", 2, 0]);
      reread.resolve();
      await jobs.idle();
      assert.deepEqual([...called], [2]);
      assert.deepEqual(await record(), won);
      assert.deepEqual([timing()?.attempt, timing()?.outcome], [2, "ok"]);
      const rows = jobRows((await jobs.status(jobId)) as JobRecord).map((row) => row.map(Number));
      assert.deepEqual(rows, await duckRows(wider, [path.join(dir, SOURCE)]));
    } finally {
      reread.resolve();
      await jobs.idle();
    }
  });

  it("cost one write of the job's record, and only where a graph uses more of them than the first", { timeout: 60_000 }, async () => {
    const writes = async (jobId: string, sql: string) => {
      const { life, Mortal } = mortalCoordinator(jobId);
      const answer = await inProcessCluster(jobBucket(source), { Coordinator: Mortal }).submit({ ...job(jobId, sql, { format: "json" }), hashReducers: 2, reducers: "node" });
      assert.equal(answer.status, 200, JSON.stringify(answer.body).slice(0, 500));
      return life.transactions;
    };
    // Accepted, running, its nodes, completed.
    assert.equal(await writes("one-graph", "SELECT k, COUNT(*) AS c FROM t GROUP BY k"), 4);
    assert.equal(await writes("as-wide", "SELECT COUNT(*) AS c FROM t WHERE v > (SELECT MAX(c) FROM (SELECT k, COUNT(*) AS c FROM t GROUP BY k))"), 4);
    assert.equal(await writes("wider", wider), 5);
  });
});
