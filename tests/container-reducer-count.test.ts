/**
 * How many reducers a job on containers is planned with where its request gives no count:
 * `CONTAINER_REDUCERS`, or fewer where a scan has too few output streams for as many of each
 * table it keeps, in the job's first graph and in one that a subquery planned. And that
 * `WCOL_MAX_REDUCERS` bounds them in all, wherever they run.
 */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { strict as assert } from "node:assert";
import { after, before, describe, it } from "node:test";
import { CONTAINER_REDUCERS } from "../cloudflare/src/coordinator/reducer-choice.ts";
import { jobLimits, parseJobRequest, withContainerReducers } from "../cloudflare/src/coordinator/job-request.ts";
import { graphOf, nodeTasks, planRequest } from "../cloudflare/src/coordinator/plan.ts";
import { nodesReached } from "../cloudflare/src/coordinator/slots.ts";
import { planJob, readParquetFooter } from "../src/runtime/coordinator/plan-dispatch.ts";
import { WcolError } from "../src/runtime/error-class.ts";
import { inProcessCluster, installWorkerWasm, jobBucket, type nativeContainers, parquetOf, SOURCE } from "./helpers/in-process-cluster.ts";
import { instantiateCoordinatorWasm } from "../src/runtime/host/wasm-node.ts";

installWorkerWasm();

const SCANS = 2;
/** Queries by the tables each scan keeps for their groups, 1 to 3, and the reducers of each table. */
const QUERIES = [
  { selects: "COUNT(DISTINCT v) AS a", reducers: CONTAINER_REDUCERS },
  { selects: "COUNT(DISTINCT v) AS a, COUNT(DISTINCT s) AS b", reducers: CONTAINER_REDUCERS },
  { selects: "COUNT(DISTINCT v) AS a, COUNT(DISTINCT s) AS b, COUNT(*) AS c", reducers: 32 },
] as const;

const job = (jobId: string, sql: string, options: object = {}) => ({
  jobId,
  sources: { t: { bucket: "output", key: SOURCE } },
  sql,
  output: { format: "json" },
  maxNodes: SCANS,
  minBytesPerNode: 1,
  reducers: "container",
  ...options,
});

let dir: string;
let source: Uint8Array;

before(async () => {
  dir = fs.mkdtempSync(path.join(os.tmpdir(), "wcol-container-count-"));
  source = await parquetOf("SELECT i::INTEGER AS i, (i % 1000)::INTEGER AS v, 'w' || (i % 13) AS s FROM range(20000) r(i)", dir);
});

after(() => {
  fs.rmSync(dir, { recursive: true, force: true });
});

const refuseToStart = (): void => {
  throw new WcolError("bad_input", "no container starts here");
};

/** Containers that do not start, as `start` throws: a job that needs one fails, once its graph is planned. */
const noContainers = (start = refuseToStart): ReturnType<typeof nativeContainers> => {
  const none = {
    images: { reducer: "reducer" },
    running: false,
    start,
    monitor: () => Promise.resolve(),
    destroy: () => Promise.resolve(),
    setInactivityTimeout: () => Promise.resolve(),
    getTcpPort: () => ({ fetch: () => Promise.reject(new Error("no container")) }),
  };
  return { container: () => none, started: () => 0, stop() {} };
};

/** The nodes of the first graph planned for `body`, as a deployment of settings `env` plans it. */
async function firstNodes(body: ReturnType<typeof job>, env: Parameters<typeof jobLimits>[0] = {}): Promise<number> {
  const parsed = parseJobRequest(JSON.stringify(body), jobLimits(env));
  assert.ok(parsed.kind === "ok");
  const footer = await readParquetFooter(async (offset, length) => source.slice(offset, offset + length), source.byteLength);
  const request = parsed.request.reducers.runtime === "container" ? withContainerReducers(parsed.request, "basic") : parsed.request;
  const plan = planJob(await instantiateCoordinatorWasm(), planRequest(request, [{ fileSize: source.byteLength, footer }], undefined, undefined));
  assert.ok(graphOf(plan));
  return nodesReached(nodeTasks(plan).map((task) => task.slot));
}

/** `sql` with a step before it, which runs on the coordinator. */
const later = (sql: string) => `${sql} WHERE i > (SELECT MIN(i) FROM t WHERE i < 10)`;

describe("the reducers of a job on containers that gives no count", () => {
  for (const [at, { selects, reducers }] of QUERIES.entries()) {
    const tables = at + 1;
    it(`are ${reducers} for each table of ${tables}, in a first graph and in a later one`, { timeout: 60_000 }, async () => {
      const sql = `SELECT ${selects} FROM t`;
      const first = await firstNodes(job("first", sql));
      assert.equal(first, SCANS + tables * reducers);

      // The record has the next graph's nodes before it opens one.
      const jobs = inProcessCluster(jobBucket(source), { containers: noContainers() });
      const run = await jobs.submit(job("later", later(sql)));
      assert.match(JSON.stringify(run.body), /no container starts here/);
      assert.equal((await jobs.status("later")).nodeCount, first);
      await jobs.idle();
    });
  }
});

describe("the reducers of a job where WCOL_MAX_REDUCERS is 32", () => {
  const env = { WCOL_MAX_REDUCERS: "32" };
  const sql = `SELECT ${QUERIES[2].selects} FROM t`;
  const past = /3 tables with 16 hash reducers each needs 48, where at most 32 may run/;

  for (const reducers of ["node", "container"]) {
    it(`are at most 32 for its 3 tables together, on a ${reducers}, in a first graph and in a later one`, { timeout: 60_000 }, async () => {
      const most = SCANS + 3 * 8;
      assert.equal(await firstNodes(job("first", sql, { reducers, hashReducers: 8 }), env), most);
      await assert.rejects(firstNodes(job("first", sql, { reducers, hashReducers: 16 }), env), past);

      const jobs = inProcessCluster(jobBucket(source), { env, containers: noContainers() });
      const fits = await jobs.submit(job("fits", later(sql), { reducers, hashReducers: 8 }));
      if (reducers === "node") assert.equal(fits.status, 200, JSON.stringify(fits.body));
      assert.equal((await jobs.status("fits")).nodeCount, most);
      const refused = await jobs.submit(job("past", later(sql), { reducers, hashReducers: 16 }));
      assert.match(JSON.stringify(refused.body), past);
      await jobs.idle();
    });
  }

  it("are cut to it where the request gives no count, on containers", { timeout: 60_000 }, async () => {
    const first = await firstNodes(job("first", sql), env);
    assert.equal(first, SCANS + 3 * 8);
    const jobs = inProcessCluster(jobBucket(source), { env, containers: noContainers() });
    await jobs.submit(job("later", later(sql)));
    assert.equal((await jobs.status("later")).nodeCount, first);
    await jobs.idle();
  });

  it("are as many in a later graph that a retry plans again", { timeout: 60_000 }, async () => {
    let starts = 0;
    const containers = noContainers(() => {
      starts += 1;
      throw new WcolError("retryable", "the container was lost");
    });
    const jobs = inProcessCluster(jobBucket(source), { env, containers });
    await jobs.submit(job("retried", later(sql)));
    await jobs.idle();
    const { state, executionAttempt, nodeCount } = await jobs.status("retried");
    assert.equal(state, "failed");
    assert.ok((executionAttempt as number) > 1, `${executionAttempt} attempts`);
    // The second attempt came to its later graph too, as the first starts at most 24.
    assert.ok(starts > 3 * 8, `${starts} starts`);
    // The record keeps the most nodes that a graph of any attempt has.
    assert.equal(nodeCount, SCANS + 3 * 8);
  });
});
