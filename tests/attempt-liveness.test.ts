/**
 * The stall watchdog against real task hosts: a coordinator, node and container-reducer
 * objects in this process, as one isolate would hold them, running hash jobs that work for
 * several stall windows: scans whose reads are slowed, then reducers merging slowed spill
 * runs after every scan has ended. A working attempt must finish; one whose scan stops must
 * be failed as stalled. Container cases need `cargo build -p wcol-reducer-server`.
 */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { strict as assert } from "node:assert";
import { after, before, describe, it, type TestContext } from "node:test";
import { RENEW_MS } from "../cloudflare/src/coordinator/record.ts";
import { throttled } from "../cloudflare/src/node/heartbeat.ts";
import { untilStall } from "../cloudflare/src/coordinator/renewal.ts";
import { graphSlotObjectName } from "../cloudflare/src/node/session.ts";
import {
  inProcessCluster,
  installWorkerWasm,
  jobBucket,
  nativeContainers,
  parquetOf,
  reducerBin,
  SOURCE,
} from "./helpers/in-process-cluster.ts";

installWorkerWasm();

const STALL_MS = 1_000;
const ROWS = 1_000_000;
const KEYS = 50;
/** Groups of `g`, ten rows each: too many for reducers that hold 64 KiB of them. */
const GROUPS = 100_000;

type ClusterOptions = NonNullable<Parameters<typeof inProcessCluster>[1]>;

const cluster = (output: ReturnType<typeof jobBucket>, { env, ...options }: Pick<ClusterOptions, "containers" | "env" | "replaced" | "before"> = {}) =>
  inProcessCluster(output, { env: { WCOL_STALL_MS: String(STALL_MS), ...env }, ...options });

/**
 * The lease renews every `RENEW_MS` (30 s), so a long job sees many renewals. Tick it every
 * 100 ms instead, so these few seconds see as many: renewal, and anything that rides on it,
 * must not end an attempt whose tasks keep working.
 */
async function withFastRenewals<T>(t: TestContext, work: () => Promise<T>): Promise<T> {
  // The test's own mock: restored when the test ends, even by timing out.
  t.mock.timers.enable({ apis: ["setInterval"] });
  let running = true;
  const tick = (): void => {
    if (!running) return;
    t.mock.timers.tick(RENEW_MS);
    setTimeout(tick, 100);
  };
  setTimeout(tick, 100);
  try {
    return await work();
  } finally {
    running = false;
  }
}

const sql = "SELECT k, COUNT(*) AS c, SUM(v) AS s FROM t GROUP BY k ORDER BY k";
const jobBody = (jobId: string, reducers: "node" | "container") => ({
  jobId,
  sources: { t: { bucket: "output", key: SOURCE } },
  sql,
  output: { format: "json" },
  maxNodes: 2,
  minBytesPerNode: 1,
  hashReducers: 2,
  reducers,
});

/** Many groups: reducers that hold few at a time spill many runs and merge them. */
const spillingBody = (jobId: string, reducers: "node" | "container") => ({
  ...jobBody(jobId, reducers),
  sql: "SELECT g, COUNT(*) AS c FROM t GROUP BY g ORDER BY c DESC, g LIMIT 3",
  targetGroupBytes: 64 * 1024,
});

const modelBody = (jobId: string, maxNodes: number) => ({
  jobId,
  sources: { t: { bucket: "output", key: SOURCE } },
  sql: "CREATE MODEL m OPTIONS (model_type='kmeans', num_clusters=2, max_iterations=3) AS SELECT k, g FROM t",
  maxNodes,
  minBytesPerNode: 1,
});

/** The status of a model job, submitted, once it has ended and everything it started has settled. */
async function endedModel(jobs: ReturnType<typeof cluster>, body: ReturnType<typeof modelBody>): Promise<Record<string, unknown>> {
  const accepted = await jobs.submit(body);
  assert.equal(accepted.status, 202, JSON.stringify(accepted.body).slice(0, 500));
  for (;;) {
    const record = await jobs.status(body.jobId);
    if (record.state === "completed" || record.state === "failed") {
      await jobs.idle();
      return jobs.status(body.jobId);
    }
    await sleep(50);
  }
}

/** Each key's count and sum of `v`, as the job must answer them. */
function expectedRows(): unknown[] {
  return Array.from({ length: KEYS }, (_, k) => {
    const count = ROWS / KEYS;
    // v runs over i with i % KEYS == k: k, k + KEYS, ..., an arithmetic series.
    const sum = count * k + (KEYS * count * (count - 1)) / 2;
    return [k, count, sum];
  });
}

function rowsOf(answer: Record<string, unknown>): unknown[] {
  const rows = answer.rows as unknown[][];
  assert.ok(Array.isArray(rows), JSON.stringify(answer).slice(0, 500));
  return rows.map((row) => row.map(Number));
}

let source: Uint8Array;
let spillRoot: string;

before(async () => {
  spillRoot = fs.mkdtempSync(path.join(os.tmpdir(), "wcol-liveness-"));
  source = await parquetOf(`SELECT (i % ${KEYS})::INTEGER AS k, i AS v, (i % ${GROUPS})::INTEGER AS g FROM range(${ROWS}) r(i)`, spillRoot);
});

after(() => {
  fs.rmSync(spillRoot, { recursive: true, force: true });
});

describe("a reducer's object that is still starting", () => {
  it("is sent no edge, which a dropped connection would lose", { timeout: 20_000 }, async () => {
    // As on Cloudflare: a call that drops on its way to such an object is sent again by the
    // runtime, unless it carries a stream.
    const started = new Set<string>();
    const before: ClusterOptions["before"] = async ({ name, method }) => {
      if (method === "reach") {
        await sleep(50);
        started.add(name);
      }
      if (method === "acceptEdge" && !started.has(name)) throw new Error("Network connection lost.");
    };
    const jobs = cluster(jobBucket(source), { before });
    const { body } = await jobs.submit(jobBody("starting", "node"));
    assert.deepEqual(rowsOf(body), expectedRows());
    assert.equal((await jobs.status("starting")).executionAttempt, 1);
  });
});

describe("heartbeat timing", () => {
  it("sends at most one beat per interval, the first an interval after the task starts", () => {
    let now = 0;
    let sent = 0;
    const beat = throttled(100, async () => void (sent += 1), () => now);
    for (now = 0; now <= 450; now += 10) beat();
    assert.equal(sent, 4);
  });

  it("stalls an attempt a whole window after its last beat, and not before", () => {
    assert.equal(untilStall(1_000, 1_000, 300), 300);
    assert.equal(untilStall(1_000, 1_299, 300), 1);
    assert.equal(untilStall(1_000, 1_300, 300), 0);
    assert.equal(untilStall(1_000, 5_000, 300), 0);
  });
});

describe("attempt liveness", () => {
  it("lets a hash job whose scans and node reducers work for several stall windows finish", { timeout: 60_000 }, async (t) => {
    const jobs = cluster(jobBucket(source, { readMs: 100 }));
    const started = Date.now();
    const answer = await withFastRenewals(t, () => jobs.submit(jobBody("node-reducers", "node")));
    const elapsed = Date.now() - started;
    assert.equal(answer.status, 200, JSON.stringify(answer.body).slice(0, 500));
    assert.deepEqual(rowsOf(answer.body), expectedRows());
    assert.ok(elapsed > 3 * STALL_MS, `the job ran ${elapsed} ms, not several stall windows`);
    assert.ok(jobs.beats.node > 0, "no node task beat");
  });

  it(
    "lets a hash job whose container reducers work for several stall windows finish",
    { timeout: 60_000, skip: !fs.existsSync(reducerBin) && "build wcol-reducer-server first" },
    async (t) => {
      const containers = nativeContainers(spillRoot);
      try {
        const jobs = cluster(jobBucket(source, { readMs: 100 }), { containers });
        const started = Date.now();
        const answer = await withFastRenewals(t, () => jobs.submit(jobBody("container-reducers", "container")));
        const elapsed = Date.now() - started;
        assert.equal(answer.status, 200, JSON.stringify(answer.body).slice(0, 500));
        assert.deepEqual(rowsOf(answer.body), expectedRows());
        assert.ok(elapsed > 3 * STALL_MS, `the job ran ${elapsed} ms, not several stall windows`);
        // The containers' engines moved, so their objects beat for them (`GET /progress`).
        assert.ok(jobs.beats.reducer > 0, "no container reducer beat");
      } finally {
        containers.stop();
      }
    },
  );

  it("lets node reducers merge spilled runs for several stall windows after the scans end", { timeout: 60_000 }, async (t) => {
    const output = jobBucket(source, { readMs: 0, spillReadMs: 5 });
    const answer = await withFastRenewals(t, () => cluster(output).submit(spillingBody("node-merge", "node")));
    const tail = Date.now() - output.lastSourceRead;
    assert.equal(answer.status, 200, JSON.stringify(answer.body).slice(0, 500));
    assert.deepEqual(rowsOf(answer.body), [[0, 10], [1, 10], [2, 10]]);
    assert.ok(tail > 3 * STALL_MS, `the reducers ran ${tail} ms after the last scan read, not several stall windows`);
  });



  it("runs a hash job again at once when a prepared reducer's object loses its session unseen", { timeout: 60_000 }, async () => {
    const jobId = "lost-reducer";
    // Slots 0 and 1 scan, 2 and 3 reduce: the scans' edges reach an instance nobody prepared.
    const jobs = cluster(jobBucket(source), { replaced: (name) => name === graphSlotObjectName(jobId, 1, 3, undefined) });
    const answer = await jobs.submit(jobBody(jobId, "node"));
    assert.equal(answer.status, 200, JSON.stringify(answer.body).slice(0, 500));
    assert.deepEqual(rowsOf(answer.body), expectedRows());
    assert.equal((await jobs.status(jobId)).executionAttempt, 2);
  });

  it("fails a hash job as stalled soon after its scan stops", { timeout: 60_000 }, async () => {
    const jobs = cluster(jobBucket(source, { readMs: 20, stopAfter: 12 }));
    const started = Date.now();
    const answer = await jobs.submit(jobBody("stopped-scan", "node"));
    const elapsed = Date.now() - started;
    assert.equal(answer.status, 500, JSON.stringify(answer.body).slice(0, 500));
    assert.match(String(answer.body.error), /stalled: no task progress for 1000ms/);
    assert.equal(answer.body.errorClass, "bug");
    // A stall window, then the attempt's bounded abort (5 s), then the answer.
    assert.ok(elapsed < 10 * STALL_MS, `the stall took ${elapsed} ms to end the job`);
  });

  for (const maxNodes of [1, 2]) {
    it(`fails a model as stalled soon after a load on ${maxNodes} node(s) stops answering`, { timeout: 30_000 }, async () => {
      const jobs = cluster(jobBucket(source, { readMs: 20, stopAfter: 12 }));
      const started = Date.now();
      const record = await endedModel(jobs, modelBody(`stopped-load-${maxNodes}`, maxNodes));
      const elapsed = Date.now() - started;
      assert.equal(record.error, "stalled: no task progress for 1000ms");
      assert.equal(record.errorClass, "bug");
      assert.ok(elapsed < 10 * STALL_MS, `the stall took ${elapsed} ms to end the job`);
    });
  }

  it("lets a model whose rounds each last longer than a stall window finish, as its nodes answer in turn", { timeout: 60_000 }, async () => {
    const before: ClusterOptions["before"] = async ({ method }) => {
      if (method === "runResidentKMeansRound") await sleep(0.7 * STALL_MS);
    };
    const jobs = cluster(jobBucket(source), { before, env: { WCOL_DISPATCH_CONCURRENCY: "1" } });
    const record = await endedModel(jobs, modelBody("slow-rounds", 2));
    assert.equal(record.state, "completed", JSON.stringify(record));
    const rounds = (record.stages as { stage: string; count: number }[] | undefined)?.find((stage) => stage.stage === "iterativeRound");
    assert.ok(rounds && rounds.count >= 2, JSON.stringify(record));
  });
});
