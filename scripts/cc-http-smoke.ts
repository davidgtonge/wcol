/**
 * Three Common Crawl URL-index Parquet files over HTTP, as one table, through
 * local Miniflare. The node Wasm must be the gzip build
 * (`npm run build:node-wasm:gzip`) before `npm run build:workers`. DuckDB is
 * the oracle, over the same URLs.
 *
 *   npx tsx scripts/cc-http-smoke.ts
 */
import { Miniflare } from "miniflare";
import path from "node:path";
import { coordinatorOut, distDir, LOCAL_COMPATIBILITY, nodeOut } from "./build-workers.ts";
import { asText, type JobRecord, jobRows, waitForJob } from "./harness.ts";

const URLS = [0, 1, 2].map(
  (part) =>
    `https://data.commoncrawl.org/cc-index/table/cc-main/warc/crawl=CC-MAIN-2025-33/subset=warc/part-${String(part).padStart(5, "0")}-802c11a9-bd5f-4d25-a78f-7a021d95d575.c000.gz.parquet`,
);

const QUERIES = [
  "SELECT fetch_status, COUNT(*) AS c FROM cc GROUP BY fetch_status ORDER BY c DESC",
  "SELECT url_host_tld, COUNT(*) AS c FROM cc GROUP BY url_host_tld ORDER BY c DESC",
];

function miniflare(): Miniflare {
  return new Miniflare({
    workers: [
      {
        name: "wcol-coordinator",
        modulesRoot: distDir,
        modules: [
          { type: "ESModule", path: coordinatorOut },
          { type: "CompiledWasm", path: path.join(distDir, "wcol_coordinator.wasm") },
        ],
        ...LOCAL_COMPATIBILITY,
        bindings: {
          WCOL_ALLOW_ANONYMOUS: "1",
          WCOL_MAX_NODES: "4",
          WCOL_MAX_ACTIVE_SCANS: "4",
          WCOL_JOB_SYNC_MS: "180000",
          WCOL_JSON_MAX_BYTES: String(8 * 1024 * 1024),
          WCOL_URL_SOURCE_HOSTS: "data.commoncrawl.org",
        },
        durableObjects: {
          WCOL_COORDINATOR: { className: "WcolCoordinator", useSQLite: true },
          WCOL_NODE: { className: "WcolNode", scriptName: "wcol-node", useSQLite: true },
        },
        r2Buckets: ["OUTPUT"],
      },
      {
        name: "wcol-node",
        modulesRoot: distDir,
        modules: [
          { type: "ESModule", path: nodeOut },
          { type: "CompiledWasm", path: path.join(distDir, "wcol_node.wasm") },
        ],
        ...LOCAL_COMPATIBILITY,
        durableObjects: {
          WCOL_NODE: { className: "WcolNode", useSQLite: true },
          WCOL_COORDINATOR: { className: "WcolCoordinator", scriptName: "wcol-coordinator" },
        },
        r2Buckets: ["OUTPUT"],
      },
    ],
  });
}

async function oracle(sql: string): Promise<string[][]> {
  const { DuckDBInstance } = await import("@duckdb/node-api");
  const duck = await (await DuckDBInstance.create(":memory:")).connect();
  const list = URLS.map((url) => `'${url}'`).join(",");
  const view = `CREATE VIEW cc AS SELECT * FROM read_parquet([${list}])`;
  await duck.run(view);
  return asText((await duck.runAndReadAll(sql)).getRows() as unknown[][]);
}

async function postJob(mf: Miniflare, body: unknown): Promise<{ status: number; body: JobRecord }> {
  const response = await mf.dispatchFetch("http://wcol.local/jobs", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(body),
  });
  const text = await response.text();
  let parsed: JobRecord = {};
  try {
    parsed = JSON.parse(text) as JobRecord;
  } catch {
    parsed = { error: text.slice(0, 800) };
  }
  return { status: response.status, body: parsed };
}

const mf = miniflare();
const getJob = async (jobId: string) =>
  (await (await mf.dispatchFetch(`http://wcol.local/jobs/${jobId}`)).json()) as JobRecord;

let failed = 0;
try {
  for (const [index, sql] of QUERIES.entries()) {
    const started = Date.now();
    const jobId = `cc-http-${index}-${Date.now().toString(36)}`;
    const posted = await postJob(mf, {
      jobId,
      sources: { cc: { keys: URLS } },
      sql,
      output: { format: "json", rowCap: 100 },
      hashReducers: 2,
      maxNodes: 4,
      minBytesPerNode: 1,
      reducers: "node",
    });
    let record = posted.body;
    if (posted.status !== 200 && posted.status !== 202) {
      failed += 1;
      console.log(JSON.stringify({ sql, status: posted.status, error: record.error }));
      continue;
    }
    if (posted.status === 202 || !record.rows) {
      record = await waitForJob(getJob, record.jobId ?? jobId, 180_000, 300);
    }
    const rows = asText(jobRows(record));
    const expected = await oracle(sql);
    const match = JSON.stringify(rows) === JSON.stringify(expected);
    if (!match || record.state === "failed") failed += 1;
    console.log(
      JSON.stringify({
        sql,
        wallMs: Date.now() - started,
        state: record.state ?? (posted.status === 200 ? "completed" : posted.status),
        rows,
        expected,
        match,
        error: record.error,
      }),
    );
  }
} finally {
  await mf.dispose();
}
if (failed) process.exit(1);
