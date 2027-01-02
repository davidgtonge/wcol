/**
 * Jobs on the shared objects, as the front Worker sends them there: one after another they have
 * the same coordinator and containers, and one that overlaps has objects of its own.
 * Needs the Wasm and `cargo build -p wcol-reducer-server`.
 */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { strict as assert } from "node:assert";
import { after, before, describe, it } from "node:test";
import { inProcessCluster, installWorkerWasm, jobBucket, nativeContainers, parquetOf, reducerBin, SOURCE } from "./helpers/in-process-cluster.ts";

installWorkerWasm();

const REDUCERS = 2;
const GROUPS = 7;
const job = (jobId: string, fields: object = {}) => ({
  jobId,
  sources: { t: { bucket: "output", key: SOURCE } },
  sql: "SELECT v, COUNT(*) AS n FROM t GROUP BY v ORDER BY v",
  output: { format: "json" },
  maxNodes: 2,
  minBytesPerNode: 1,
  hashReducers: REDUCERS,
  reducers: "container",
  ...fields,
});
const expected = Array.from({ length: GROUPS }, (_, v) => [v, 3000]);

describe("jobs on the shared objects", { skip: !fs.existsSync(reducerBin) && "build wcol-reducer-server first" }, () => {
  let dir: string;
  let source: Uint8Array;
  let containers: ReturnType<typeof nativeContainers>;

  before(async () => {
    dir = fs.mkdtempSync(path.join(os.tmpdir(), "wcol-shared-"));
    source = await parquetOf(`SELECT (i % ${GROUPS})::INTEGER AS v FROM range(${GROUPS * 3000}) r(i)`, dir);
  });
  after(() => {
    containers.stop();
    fs.rmSync(dir, { recursive: true, force: true });
  });
  const cluster = (readMs = 0, onCall?: (name: string, method: string) => void) => {
    containers?.stop();
    containers = nativeContainers(dir);
    return inProcessCluster(jobBucket(source, { readMs }), { containers, before: async ({ name, method }) => onCall?.(name, method) });
  };
  const assertAnswered = (answer: { status: number; body: Record<string, unknown> }, jobId: string) => {
    assert.equal(answer.status, 200, JSON.stringify(answer.body).slice(0, 500));
    assert.equal(answer.body.jobId, jobId);
    assert.deepEqual(answer.body.rows, expected);
  };

  it("run one after another in the same containers, each job found by its client's id and its own", { timeout: 60_000 }, async () => {
    const jobs = cluster();
    for (const id of ["a", "b", "c"]) assertAnswered(await jobs.post(job(id)), `shared_${id}`);
    assert.equal(containers.started(), REDUCERS, "the first job's containers ran the others");
    for (const id of ["a", "shared_a", "c"]) {
      const { body } = await jobs.ask(id);
      assert.deepEqual([body.state, body.executionAttempt], ["completed", 1], id);
    }
    assert.equal((await jobs.ask("none")).status, 404);
    assert.equal((await jobs.post(job("a"))).body.idempotent, true);
  });

  for (const reducers of ["node", "container"]) {
    it(`end each of their nodes once, after its work, with ${reducers} reducers`, { timeout: 60_000 }, async () => {
      const calls = new Map<string, string[]>();
      const jobs = cluster(0, (name, method) => calls.set(name, [...(calls.get(name) ?? []), method]));
      assertAnswered(await jobs.post(job("done", { reducers })), "shared_done");
      await jobs.idle();
      assert.ok(calls.size > 0);
      for (const [name, methods] of calls) {
        assert.equal(methods.indexOf("abortAttempt"), methods.length - 1, `${name}: ${methods.join()}`);
        assert.ok(methods.length > 1, `${name} was called only to be ended`);
      }
    });
  }

  it("have objects of their own when they overlap, and are found again there", { timeout: 60_000 }, async () => {
    const jobs = cluster(20);
    const [first, second] = await Promise.all([jobs.post(job("first")), jobs.post(job("second"))]);
    assertAnswered(first, "shared_first");
    assertAnswered(second, "second");
    assert.equal(containers.started(), 2 * REDUCERS);
    assert.equal((await jobs.ask("second")).body.state, "completed");
    assert.equal((await jobs.post(job("second"))).body.idempotent, true, "it is not run on the shared objects as well");
    await jobs.idle();
    assertAnswered(await jobs.post(job("third")), "shared_third");
    assert.equal(containers.started(), 2 * REDUCERS);
  });
});
