/**
 * Joins of two tables on the Cloudflare coordinator, its objects in this process: a small one
 * whole on the coordinator, a larger one's scans and join tasks on nodes, their rows gathered or
 * sent on by hash to reducers. Every answer matches DuckDB's.
 */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { strict as assert } from "node:assert";
import { after, before, describe, it } from "node:test";
import { DuckDBInstance } from "@duckdb/node-api";
import { planJob, readParquetFooter, resultJson } from "../src/runtime/coordinator/plan-dispatch.ts";
import { instantiateCoordinatorWasm } from "../src/runtime/host/wasm-node.ts";
import { runLocalGraph } from "./helpers/in-process.ts";
import { inProcessCluster, installWorkerWasm, jobBucket, nativeContainers, parquetOf, reducerBin } from "./helpers/in-process-cluster.ts";

installWorkerWasm();

const TABLES = {
  orders:
    "SELECT i::INTEGER AS id, (i * 7919 % 5000)::INTEGER AS customer, (i % 97)::INTEGER AS amount, CASE WHEN i % 11 = 0 THEN NULL ELSE 'c' || (i % 40) END AS code FROM range(40000) r(i)",
  customers: "SELECT (i * 2)::INTEGER AS id, 'name' || (i % 700) AS name, 'c' || (i % 60) AS code FROM range(3000) r(i)",
};

let dir: string;
const files = new Map<string, Uint8Array>();
const pathOf = (table: string) => path.join(dir, `${table}.parquet`);

before(async () => {
  dir = fs.mkdtempSync(path.join(os.tmpdir(), "wcol-join-job-"));
  for (const [table, select] of Object.entries(TABLES)) {
    files.set(table, await parquetOf(select, dir));
    fs.writeFileSync(pathOf(table), files.get(table)!);
  }
});

after(() => fs.rmSync(dir, { recursive: true, force: true }));

function bucketOf() {
  const bucket = jobBucket(new Uint8Array());
  for (const [table, bytes] of files) bucket.objects.set(`${table}.parquet`, bytes);
  return bucket;
}

const plain = (cell: unknown) => (typeof cell === "bigint" ? Number(cell) : cell);
/** Rows as comparable text, in one order whatever a query leaves free. */
const sorted = (rows: unknown[][]) => rows.map((row) => JSON.stringify(row.map((cell) => (cell === null ? null : String(plain(cell)))))).sort();

async function duckRows(sql: string, views: Record<string, string[]>): Promise<string[]> {
  const duck = await (await DuckDBInstance.create(":memory:")).connect();
  for (const [name, paths] of Object.entries(views)) {
    await duck.run(`CREATE VIEW ${name} AS SELECT * FROM read_parquet([${paths.map((file) => `'${file}'`).join(", ")}])`);
  }
  return sorted((await duck.runAndReadAll(sql)).getRows() as unknown[][]);
}

const inputs = () => Object.fromEntries(Object.keys(TABLES).map((table) => [table, [pathOf(table)]]));

const job = (jobId: string, sql: string, extra: Record<string, unknown> = {}) => ({
  jobId,
  sources: Object.fromEntries(Object.keys(TABLES).map((table) => [table, { bucket: "output", key: `${table}.parquet` }])),
  sql,
  output: { format: "json", rowCap: 0 },
  maxNodes: 3,
  minBytesPerNode: 1,
  ...extra,
});

/** A small `targetGroupBytes` asks for several join tasks, and reducers after them. */
const SPREAD = { targetGroupBytes: 16_384 };

const QUERIES: Record<string, string> = {
  inner: "SELECT o.id, c.name FROM orders o JOIN customers c ON o.customer = c.id WHERE o.amount > 90",
  left: "SELECT o.id, c.name FROM orders o LEFT JOIN customers c ON o.customer = c.id WHERE o.id < 3000",
  full: "SELECT o.id, c.id AS cid FROM orders o FULL JOIN customers c ON o.id = c.id AND o.amount > 50 WHERE c.id < 900",
  semi: "SELECT o.id FROM orders o SEMI JOIN customers c ON o.customer = c.id WHERE o.amount = 3",
  anti: "SELECT o.id FROM orders o ANTI JOIN customers c ON o.customer = c.id WHERE o.amount = 3",
  text: "SELECT o.id, c.id AS cid FROM orders o JOIN customers c ON o.code = c.code AND o.customer < c.id WHERE o.id < 200",
  count: "SELECT COUNT(*) AS n, SUM(o.amount) AS total FROM orders o JOIN customers c ON o.customer = c.id",
  grouped: "SELECT c.name, COUNT(*) AS n, SUM(o.amount) AS total FROM orders o JOIN customers c ON o.customer = c.id GROUP BY c.name",
  distinct: "SELECT o.amount, COUNT(DISTINCT c.name) AS names FROM orders o JOIN customers c ON o.customer = c.id GROUP BY o.amount",
  top: "SELECT c.name, SUM(o.amount) AS total FROM orders o JOIN customers c ON o.customer = c.id GROUP BY c.name ORDER BY total DESC, c.name LIMIT 10",
  right: "SELECT o.id, c.name FROM orders o RIGHT JOIN customers c ON o.id = c.id AND o.amount > 95",
  comma: "SELECT c.code, MAX(o.id) AS last FROM orders o, customers c WHERE o.customer = c.id AND c.id < 500 GROUP BY c.code",
  self: "SELECT COUNT(*) AS n FROM orders a JOIN orders b ON a.id = b.customer WHERE a.amount < 5",
  three:
    "SELECT c.name, COUNT(*) AS n FROM orders o JOIN customers c ON o.customer = c.id JOIN customers d ON o.id = d.id LEFT JOIN orders p ON d.id = p.id AND p.amount > 90 GROUP BY c.name",
  windowed:
    "SELECT * FROM (SELECT o.id, c.name, ROW_NUMBER() OVER (PARTITION BY c.name ORDER BY o.id) AS rn FROM orders o JOIN customers c ON o.customer = c.id) t WHERE rn < 3",
  ordered: "SELECT o.id, c.name FROM orders o JOIN customers c ON o.customer = c.id ORDER BY c.name, o.id LIMIT 50",
  exists: "SELECT o.id FROM orders o WHERE o.amount > 80 AND EXISTS (SELECT 1 FROM customers c WHERE c.id = o.customer AND c.code <> o.code)",
  absent: "SELECT COUNT(*) AS n FROM orders o WHERE NOT EXISTS (SELECT 1 FROM customers c WHERE c.id = o.customer AND c.code = o.code)",
  correlated: "SELECT o.id FROM orders o WHERE o.id > (SELECT MAX(p.id) - 5000 FROM orders p WHERE p.customer = o.customer)",
  pairs: "SELECT c.id, b.amount FROM customers c LEFT JOIN (SELECT amount, COUNT(*) AS n FROM orders GROUP BY amount) b ON b.amount > c.id AND b.n > 412",
  crossed: "SELECT b.code, COUNT(*) AS n, MAX(c.name) AS last FROM customers c CROSS JOIN (SELECT code, COUNT(*) AS n FROM orders GROUP BY code) b GROUP BY b.code",
  empty: "SELECT c.name, COUNT(*) AS n FROM orders o JOIN customers c ON o.customer = c.id WHERE o.id < 0 GROUP BY c.name",
};

describe("joins of two tables on the coordinator", () => {
  for (const [name, sql] of Object.entries(QUERIES)) {
    it(`answers ${name} as DuckDB does, whole and spread over nodes`, { timeout: 60_000 }, async () => {
      const expected = await duckRows(sql, inputs());
      for (const [size, extra] of Object.entries({ whole: { maxNodes: 1 }, spread: SPREAD })) {
        const answer = await inProcessCluster(bucketOf()).submit(job(`join-${name}-${size}`, sql, extra));
        assert.equal(answer.status, 200, `${size}: ${JSON.stringify(answer.body).slice(0, 500)}`);
        assert.deepEqual(sorted(answer.body.rows as unknown[][]), expected, size);
      }
    });
  }

  it("joins inside a subquery, and to a table a CTE groups", { timeout: 60_000 }, async () => {
    const sql =
      "WITH spent AS (SELECT customer, SUM(amount) AS total FROM orders GROUP BY customer) " +
      "SELECT c.name, s.total FROM spent s JOIN customers c ON s.customer = c.id WHERE s.total > (SELECT AVG(o.amount) FROM orders o JOIN customers c ON o.customer = c.id) * 9";
    const answer = await inProcessCluster(bucketOf()).submit(job("join-cte", sql, SPREAD));
    assert.equal(answer.status, 200, JSON.stringify(answer.body).slice(0, 500));
    const expected = await duckRows(sql, inputs());
    assert.ok(expected.length > 0);
    assert.deepEqual(sorted(answer.body.rows as unknown[][]), expected);
  });

  it("answers from steps whose edges reach a node of the step before ahead of their own reducer", { timeout: 60_000 }, async () => {
    for (const name of ["three", "correlated"]) {
      const jobs = inProcessCluster(bucketOf(), { prepareMs: 20 });
      const answer = await jobs.submit(job(`join-early-${name}`, QUERIES[name]!, SPREAD));
      assert.equal(answer.status, 200, `${name}: ${JSON.stringify(answer.body).slice(0, 500)}`);
      assert.deepEqual(sorted(answer.body.rows as unknown[][]), await duckRows(QUERIES[name]!, inputs()), name);
      assert.equal((await jobs.status(`join-early-${name}`)).executionAttempt, 1, name);
    }
  });

  /** The files a completed export published, in a folder of their own, and what its manifest says of each. */
  async function exported(jobId: string, sql: string, output: Record<string, unknown>, extra: Record<string, unknown>) {
    const bucket = bucketOf();
    const jobs = inProcessCluster(bucket);
    const prefix = `${jobId}/`;
    const accepted = await jobs.submit(job(jobId, sql, { ...extra, output: { format: "parquet", bucket: "output", prefix, ...output } }));
    assert.equal(accepted.status, 202, JSON.stringify(accepted.body).slice(0, 500));
    for (;;) {
      const status = await jobs.status(jobId);
      if (status.state === "completed") break;
      assert.notEqual(status.state, "failed", JSON.stringify(status).slice(0, 500));
      await new Promise((resolve) => setTimeout(resolve, 5));
    }
    const manifest = JSON.parse(new TextDecoder().decode(bucket.objects.get(`${prefix}_manifest.json`))) as {
      layout: string;
      parts: { objectKey: string }[];
    };
    const paths = manifest.parts.map(({ objectKey }, at) => {
      const file = path.join(dir, jobId, String(at), objectKey.replace(/^_jobs\/[^/]+\/[^/]+\/[^/]+\//, ""));
      fs.mkdirSync(path.dirname(file), { recursive: true });
      fs.writeFileSync(file, bucket.objects.get(objectKey)!);
      return file;
    });
    return { ...manifest, paths };
  }

  for (const [name, sql] of Object.entries(QUERIES)) {
    it(`exports ${name} as Parquet of DuckDB's rows, whole, spread and as one file`, { timeout: 60_000 }, async () => {
      const expected = await duckRows(sql, inputs());
      const ways = { whole: [{}, { maxNodes: 1 }], spread: [{}, SPREAD], single: [{ layout: "single-file" }, SPREAD] } as const;
      for (const [way, [output, extra]] of Object.entries(ways)) {
        const { paths } = await exported(`export-${name}-${way}`, sql, output, extra);
        if (way === "single") assert.equal(paths.length, 1);
        assert.deepEqual(await duckRows("SELECT * FROM out", { out: paths }), expected, way);
      }
    });
  }

  it("exports the groups of several reducers as one file, of one table too", { timeout: 60_000 }, async () => {
    const sql = "SELECT customer, COUNT(*) AS n, MAX(code) AS code FROM orders GROUP BY customer";
    const one = await exported("export-groups", sql, { layout: "single-file", targetFileBytes: 65_536 }, { ...SPREAD, hashReducers: 4 });
    assert.deepEqual([one.layout, one.paths.length], ["single_file", 1]);
    assert.deepEqual(await duckRows("SELECT * FROM out", { out: one.paths }), await duckRows(sql, inputs()));
  });

  it("exports a file from each join task, and a folder for each value", { timeout: 60_000 }, async () => {
    const sql = "SELECT o.id, c.name, o.amount % 3 AS third FROM orders o LEFT JOIN customers c ON o.customer = c.id";
    const parts = await exported("export-parts", sql, {}, SPREAD);
    assert.equal(parts.layout, "partitioned");
    assert.ok(parts.paths.length > 1, "one join task wrote it all");
    assert.deepEqual(await duckRows("SELECT * FROM out", { out: parts.paths }), await duckRows(sql, inputs()));
    const hive = await exported("export-hive", sql, { partitionBy: ["third"] }, SPREAD);
    assert.equal(hive.layout, "hive");
    const read = "SELECT id, name, third::INTEGER FROM read_parquet([" + hive.paths.map((file) => `'${file}'`).join(", ") + "], hive_partitioning = true)";
    assert.deepEqual(await duckRows(read, {}), await duckRows(sql, inputs()));
  });

  it("fails an attempt whose join fails as it sends to reducers, and answers in the next", { timeout: 60_000 }, async () => {
    const jobs = inProcessCluster(bucketOf());
    // Three scans of each table at most, then the join tasks: `n6` is one, on a node.
    const answer = await jobs.submit(job("join-retry", QUERIES.grouped!, { ...SPREAD, failFirstAttemptTaskId: "n6" }));
    assert.equal(answer.status, 200, JSON.stringify(answer.body).slice(0, 500));
    assert.deepEqual(sorted(answer.body.rows as unknown[][]), await duckRows(QUERIES.grouped!, inputs()));
    assert.equal((await jobs.status("join-retry")).executionAttempt, 2);
  });

  it("sends a join's rows to container reducers", { timeout: 60_000, skip: !fs.existsSync(reducerBin) && "build wcol-reducer-server first" }, async (t) => {
    const containers = nativeContainers(dir);
    t.after(() => containers.stop());
    const answer = await inProcessCluster(bucketOf(), { containers }).submit(job("join-container", QUERIES.grouped!, { ...SPREAD, hashReducers: 2, reducers: "container" }));
    assert.equal(answer.status, 200, JSON.stringify(answer.body).slice(0, 500));
    assert.deepEqual(sorted(answer.body.rows as unknown[][]), await duckRows(QUERIES.grouped!, inputs()));
  });

  /** `sql` over the orders, planned to `output` for one node. */
  async function planned(sql: string, output: Record<string, unknown>) {
    const [coordinator, bytes] = [await instantiateCoordinatorWasm(), files.get("orders")!];
    const readAt = async (offset: number, length: number) => bytes.slice(offset, offset + length);
    const footer = await readParquetFooter(readAt, bytes.byteLength);
    const plan = planJob(coordinator, {
      body: JSON.stringify({ sources: { orders: { key: "http://example.invalid/orders.parquet" } }, sql, output }),
      footers: [{ fileSize: bytes.byteLength, footer }],
      maxNodes: 1,
      batchRows: 1024,
      minBytesPerNode: 1,
    });
    if (plan.kind === "model" || plan.graph.kind !== "graph") throw new Error("the join planned no graph");
    const { graph } = plan;
    /** What the graph's root wrote, and how many runs its tasks spilled. */
    const run = async (rowMemoryBytes?: number) => {
      const runs = new Map<number, number>();
      const result = await runLocalGraph(graph, readAt, { rowMemoryBytes, onProgress: ({ taskId, spillRuns }) => runs.set(taskId, spillRuns) });
      return { bytes: result.bytes, spillRuns: [...runs.values()].reduce((sum, count) => sum + count, 0) };
    };
    return { coordinator, graph, run };
  }

  it("spills a join's build rows past the memory it may hold, and answers the same", { timeout: 60_000 }, async () => {
    const sql = "SELECT a.amount, COUNT(*) AS n, SUM(b.id) AS total FROM orders a JOIN orders b ON a.id = b.customer GROUP BY a.amount";
    const { coordinator, graph, run } = await planned(sql, { format: "json" });
    const [held, spilled] = [await run(), await run(0)];
    const rows = ({ bytes }: { bytes: Uint8Array }) => sorted((JSON.parse(resultJson(coordinator, graph, bytes, 0)) as { rows: unknown[][] }).rows);
    const expected = await duckRows(sql, inputs());
    assert.deepEqual([rows(held), held.spillRuns], [expected, 0]);
    assert.deepEqual(rows(spilled), expected);
    assert.ok(spilled.spillRuns > 0, "the join wrote no runs");
  });

  it("exports the same rows when the join spills", { timeout: 60_000 }, async () => {
    const sql = "SELECT a.id, b.id AS other, b.code FROM orders a LEFT JOIN orders b ON a.id = b.customer";
    const { run } = await planned(sql, { format: "parquet", bucket: "output", prefix: "out/" });
    const { bytes, spillRuns } = await run(0);
    const file = path.join(dir, "spilled.parquet");
    fs.writeFileSync(file, bytes);
    assert.ok(spillRuns > 0, "the join wrote no runs");
    assert.deepEqual(await duckRows("SELECT * FROM out", { out: [file] }), await duckRows(sql, inputs()));
  });
});
