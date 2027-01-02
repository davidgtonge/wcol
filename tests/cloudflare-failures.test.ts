/**
 * What a job on Cloudflare reports when a task on a node object fails for good, over the real
 * Workers on Miniflare: the task's own failure, after one attempt. Needs the Wasm (`npm run build`).
 */
import { createServer } from "node:http";
import fs from "node:fs";
import path from "node:path";
import { strict as assert } from "node:assert";
import { after, before, describe, it } from "node:test";
import type { Miniflare } from "miniflare";
import { buildWorkers, ROOT } from "../scripts/build-workers.ts";
import { waitForJob, type JobRecord } from "../scripts/harness.ts";
import { localWorkers } from "../scripts/local-workers.ts";

const wasmBuilt = fs.existsSync(path.join(ROOT, "rust/target/wasm32-unknown-unknown/release/wcol_node.wasm"));

/** The fixtures over HTTP, by range. */
const server = createServer((request, response) => {
  const file = fs.readFileSync(path.join(ROOT, "tests/fixtures", request.url ?? ""));
  const [, from = "", to = ""] = /bytes=(\d*)-(\d*)/.exec(request.headers.range ?? "bytes=0-") ?? [];
  const start = from ? Number(from) : Math.max(0, file.length - Number(to));
  const end = from && to ? Math.min(Number(to), file.length - 1) : file.length - 1;
  response.writeHead(206, { "content-range": `bytes ${start}-${end}/${file.length}`, etag: '"fixture"' });
  response.end(file.subarray(start, end + 1));
});

describe("a permanent failure on a node", { skip: !wasmBuilt && "build the Wasm first" }, () => {
  let mf: Miniflare;
  let base = "";
  before(async () => {
    await buildWorkers();
    await new Promise<void>((listening) => server.listen(0, "127.0.0.1", listening));
    const address = server.address();
    base = `http://127.0.0.1:${typeof address === "object" ? address?.port : 0}`;
    mf = localWorkers({ WCOL_ALLOW_ANONYMOUS: "1", WCOL_MAX_NODES: "2", WCOL_URL_SOURCE_HOSTS: "127.0.0.1" });
  });
  after(async () => {
    server.close();
    await mf.dispose();
  });

  /** `sql`'s Parquet export of a fixture, once it has settled. */
  const exported = async (jobId: string, fixture: string, sql: string): Promise<JobRecord> => {
    const output = { format: "parquet", bucket: "output", prefix: `${jobId}/` };
    const body = { jobId, sources: { t: { key: `${base}/${fixture}` } }, sql, output, hashReducers: 2, reducers: "node", minBytesPerNode: 1 };
    const posted = await mf.dispatchFetch("http://wcol.test/jobs", { method: "POST", body: JSON.stringify(body) });
    assert.equal(posted.status, 202, await posted.clone().text());
    const job = async (id: string) => (await (await mf.dispatchFetch(`http://wcol.test/jobs/${id}`)).json()) as JobRecord;
    return waitForJob(job, jobId, 60_000, 100);
  };

  it("in a reducer is reported as the reducer's, not as its broken stream's", { timeout: 120_000 }, async () => {
    const sql = "SELECT g, SUM(b) * SUM(b) * SUM(b) AS a FROM t WHERE b > 0 GROUP BY g";
    const job = await exported("reducer", "limits/duckdb_limits.parquet", sql);
    assert.match(job.error ?? "", /does not fit in 128 bits/);
    assert.notEqual(job.errorClass, "retryable");
    assert.equal(job.executionAttempt, 1);
  });
});
