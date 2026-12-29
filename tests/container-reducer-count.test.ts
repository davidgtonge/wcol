/**
 * How many reducers a job on containers is planned with where its request gives no count:
 * `CONTAINER_REDUCERS`, or fewer where a scan has too few output streams for as many of each
 * table it keeps, in the job's first graph and in one that a subquery planned.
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

const job = (jobId: string, sql: string) => ({
  jobId,
  sources: { t: { bucket: "output", key: SOURCE } },
  sql,
  output: { format: "json" },
  maxNodes: SCANS,
  minBytesPerNode: 1,
  reducers: "container",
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

/** Containers that do not start: a job that needs one fails, once its graph is planned. */
const noContainers = (): ReturnType<typeof nativeContainers> => {
  const none = {
    images: { reducer: "reducer" },
    running: false,
    start(): void {
      throw new WcolError("bad_input", "no container starts here");
    },
    monitor: () => Promise.resolve(),
    destroy: () => Promise.resolve(),
    setInactivityTimeout: () => Promise.resolve(),
    getTcpPort: () => ({ fetch: () => Promise.reject(new Error("no container")) }),
  };
  return { container: () => none, stop() {} };
};

describe("the reducers of a job on containers that gives no count", () => {
  for (const [at, { selects, reducers }] of QUERIES.entries()) {
    const tables = at + 1;
    it(`are ${reducers} for each table of ${tables}, in a first graph and in a later one`, { timeout: 60_000 }, async () => {
      const sql = `SELECT ${selects} FROM t`;
      const parsed = parseJobRequest(JSON.stringify(job("first", sql)), jobLimits({}));
      assert.ok(parsed.kind === "ok");
      const footer = await readParquetFooter(async (offset, length) => source.slice(offset, offset + length), source.byteLength);
      const request = planRequest(withContainerReducers(parsed.request, "basic"), [{ fileSize: source.byteLength, footer }], undefined, undefined);
      const plan = planJob(await instantiateCoordinatorWasm(), request);
      assert.ok(graphOf(plan));
      const first = nodesReached(nodeTasks(plan).map((task) => task.slot));
      assert.equal(first, SCANS + tables * reducers);

      // The step runs on the coordinator; the record has the next graph's nodes before it opens one.
      const jobs = inProcessCluster(jobBucket(source), { containers: noContainers() });
      const later = await jobs.submit(job("later", `${sql} WHERE i > (SELECT MIN(i) FROM t WHERE i < 10)`));
      assert.match(JSON.stringify(later.body), /no container starts here/);
      assert.equal((await jobs.status("later")).nodeCount, first);
      await jobs.idle();
    });
  }
});
