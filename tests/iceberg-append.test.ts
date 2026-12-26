/**
 * Jobs that append to an Iceberg table, their Durable Objects in this process. The catalog is a
 * server here that applies each commit if its requirements hold, and can lose its answer or
 * fail; the table's bucket is apart from the job's. The last test hands the same jobs to
 * PyIceberg's catalog and reads what they wrote with PyIceberg and DuckDB, where a Python with
 * both is at hand (`tests/fixtures/iceberg/append.py`, `WCOL_ICEBERG_PYTHON`).
 */
import { strict as assert } from "node:assert";
import { execFileSync, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import fs from "node:fs";
import http from "node:http";
import type { AddressInfo } from "node:net";
import os from "node:os";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import { fileURLToPath } from "node:url";
import { inProcessCluster, installWorkerWasm, jobBucket, nativeContainers, parquetOf, reducerBin } from "./helpers/in-process-cluster.ts";
import { WcolCoordinator } from "../cloudflare/src/coordinator/coordinator.ts";
import { jobKey } from "../cloudflare/src/coordinator/record.ts";
import { httpStatusOf } from "../src/runtime/error-class.ts";

installWorkerWasm();

const TOKEN = "a-secret-token";
const ROWS = 3000;
const SOURCE_SQL = `SELECT i::BIGINT AS id, (CASE WHEN i % 7 = 0 THEN NULL ELSE i % 100 END)::INTEGER AS n,
  CASE WHEN i % 11 = 0 THEN NULL ELSE 'user' || (i % 5) END AS name, i / 4 AS score, (i % 3)::FLOAT AS ratio,
  i % 2 = 0 AS ok, DATE '2026-01-01' + (i % 40)::INTEGER AS day, TIMESTAMP '2026-01-01' + to_seconds(i) AS at,
  TIMESTAMPTZ '2026-01-01 00:00:00+00' + to_seconds(i) AS atz, (i / 100)::DECIMAL(9,2) AS price
  FROM range(${ROWS}) r(i)`;
const COLUMNS = "id, n, name, score, ratio, ok, day, at, atz";

// oxlint-disable-next-line typescript/no-explicit-any -- catalog and manifest JSON, read by path
type Json = Record<string, any>;

/** JSON with integers past a double kept as their digits, as snapshot ids are. */
// oxlint-disable-next-line typescript/no-explicit-any -- as `Json`
const exact = (text: string): any =>
  JSON.parse(text, (_key, value, context?: { source: string }) =>
    typeof value === "number" && !Number.isSafeInteger(value) && /^-?\d+$/.test(context?.source ?? "")
      ? (JSON as unknown as { rawJSON(text: string): unknown }).rawJSON(context!.source)
      : value,
  );
const same = (a: unknown, b: unknown) => JSON.stringify(a ?? null) === JSON.stringify(b ?? null);

const field = (id: number, name: string, type: string, required = false) => ({ id, name, type, required });
const FIELDS = [
  field(1, "id", "long", true),
  field(2, "n", "int"),
  field(3, "name", "string"),
  field(4, "score", "double"),
  field(5, "ratio", "float"),
  field(6, "ok", "boolean"),
  field(7, "day", "date"),
  field(8, "at", "timestamp"),
  field(9, "atz", "timestamptz"),
  field(10, "unused", "string"),
];

/** What the next commit meets instead of being applied and answered. */
type Fault = "stale" | "lost" | "failed-after" | "failed-before" | "rejected" | (() => Promise<void>);

/** A REST catalog of tables in `lake`, each written there as its metadata file. */
function fakeCatalog(lake: ReturnType<typeof jobBucket>) {
  const tables = new Map<string, { metadata: Json; location: string; version: number }>();
  const faults: Fault[] = [];
  const commits: Json[] = [];
  let down = false;
  /** Called as each commit arrives, before it is answered. */
  let onCommit = (): void => undefined;

  function write(name: string) {
    const table = tables.get(name)!;
    const key = `db/${name}/metadata/${table.version++}.metadata.json`;
    lake.objects.set(key, new TextEncoder().encode(JSON.stringify(table.metadata)));
    table.location = `s3://warehouse/${key}`;
  }

  function create(name: string, change: (metadata: Json) => void = () => undefined) {
    const metadata: Json = {
      "format-version": 2,
      "table-uuid": randomUUID(),
      location: `s3://warehouse/db/${name}`,
      "last-sequence-number": 0,
      "last-column-id": FIELDS.length,
      "last-partition-id": 999,
      "last-updated-ms": Date.now(),
      "next-row-id": 0,
      "current-schema-id": 0,
      schemas: [{ type: "struct", "schema-id": 0, fields: structuredClone(FIELDS) }],
      "default-spec-id": 0,
      "partition-specs": [{ "spec-id": 0, fields: [] }],
      "default-sort-order-id": 0,
      "sort-orders": [{ "order-id": 0, fields: [] }],
      properties: {},
      "current-snapshot-id": -1,
      refs: {},
      snapshots: [],
    };
    change(metadata);
    tables.set(name, { metadata, location: "", version: 0 });
    write(name);
  }

  /** Apply `commit` to `name` if its requirements hold: whether they did. */
  function apply(name: string, commit: Json): boolean {
    const { metadata } = tables.get(name)!;
    const holds = commit.requirements.every((need: Json) => {
      switch (need.type) {
        case "assert-table-uuid":
          return need.uuid === metadata["table-uuid"];
        case "assert-ref-snapshot-id":
          return same(need["snapshot-id"], metadata.refs[need.ref]?.["snapshot-id"]);
        case "assert-current-schema-id":
          return need["current-schema-id"] === metadata["current-schema-id"];
        case "assert-default-spec-id":
          return need["default-spec-id"] === metadata["default-spec-id"];
        case "assert-default-sort-order-id":
          return need["default-sort-order-id"] === metadata["default-sort-order-id"];
        default:
          throw new Error(`requirement ${need.type}`);
      }
    });
    if (!holds) return false;
    for (const update of commit.updates) {
      if (update.action === "add-snapshot") {
        metadata.snapshots.push(update.snapshot);
        metadata["last-sequence-number"] = update.snapshot["sequence-number"];
        metadata["last-updated-ms"] = update.snapshot["timestamp-ms"];
        if (metadata["format-version"] === 3) metadata["next-row-id"] += update.snapshot["added-rows"];
      } else {
        assert.equal(update.action, "set-snapshot-ref");
        metadata.refs[update["ref-name"]] = { "snapshot-id": update["snapshot-id"], type: update.type };
        metadata["current-snapshot-id"] = update["snapshot-id"];
      }
    }
    write(name);
    return true;
  }

  const server = http.createServer(async (request, response) => {
    const url = new URL(request.url ?? "", "http://catalog");
    const answer = (status: number, body: unknown = {}) =>
      response.writeHead(status, { "content-type": "application/json" }).end(JSON.stringify(body));
    // A catalog that says the token back: WCOL must not pass that on.
    if (request.headers.authorization !== `Bearer ${TOKEN}`) return answer(401, { error: { message: TOKEN } });
    if (url.pathname === "/v1/config") return answer(200, { defaults: {}, overrides: {} });
    const name = url.pathname.replace("/v1/namespaces/db/tables/", "");
    const table = tables.get(name);
    if (!table) return answer(404);
    if (down) return answer(503);
    if (request.method === "GET") return answer(200, { "metadata-location": table.location, metadata: table.metadata, config: {} });
    const chunks: Buffer[] = [];
    for await (const chunk of request) chunks.push(chunk as Buffer);
    const commit = exact(Buffer.concat(chunks).toString());
    commits.push(commit);
    onCommit();
    const fault = faults.shift();
    if (fault === "failed-before") return answer(502);
    if (fault === "stale") {
      // Another branch's commit, which takes the sequence number this one has, as some catalogs answer it.
      table.metadata["last-sequence-number"] += 1;
      return answer(400, { error: { type: "ValidationException" } });
    }
    if (fault === "rejected") return answer(400, { error: { message: TOKEN } });
    if (typeof fault === "function") await fault();
    if (!apply(name, commit)) return answer(409, { error: { type: "CommitFailedException" } });
    if (fault === "lost") return response.destroy();
    if (fault === "failed-after") return answer(500);
    return answer(200);
  });

  return {
    server,
    faults,
    commits,
    create,
    apply,
    set down(value: boolean) {
      down = value;
    },
    set onCommit(value: () => void) {
      onCommit = value;
    },
    metadata: (name: string) => tables.get(name)!.metadata,
    location: (name: string) => tables.get(name)!.location,
    change(name: string, change: (metadata: Json) => void) {
      change(tables.get(name)!.metadata);
      write(name);
    },
  };
}

let source: Uint8Array;
let dir: string;

before(async () => {
  dir = fs.mkdtempSync(path.join(os.tmpdir(), "wcol-append-"));
  source = await parquetOf(SOURCE_SQL, dir);
});

after(() => fs.rmSync(dir, { recursive: true, force: true }));

/** A job's cluster, its table bucket `lake`, over the catalog at `uri`. */
function cluster(lake: ReturnType<typeof jobBucket>, uri: string, containers?: ReturnType<typeof nativeContainers>, Coordinator?: typeof WcolCoordinator) {
  const output = jobBucket(source);
  const catalogs = JSON.stringify({ main: { uri, warehouse: "w", buckets: { warehouse: "lake" } } });
  const env = { WCOL_ICEBERG_CATALOGS: catalogs, WCOL_ICEBERG_TOKEN_MAIN: TOKEN, R2_LAKE: lake };
  return { output, jobs: inProcessCluster(output, { containers, Coordinator, env: env as unknown as Record<string, string> }) };
}

/**
 * A coordinator whose object can die: while `gone`, it records nothing of its job. `record` and
 * `expire` read the job's stored record and end its lease, as time would.
 */
function mortalCoordinator(jobId: string) {
  const life = { gone: false };
  let stored: DurableObjectStorage | undefined;
  const storage = (): DurableObjectStorage => {
    if (!stored) throw new Error("the coordinator has not started");
    return stored;
  };
  class Mortal extends WcolCoordinator {
    constructor(state: DurableObjectState, env: never) {
      const transaction = state.storage.transaction.bind(state.storage);
      state.storage.transaction = ((run: Parameters<typeof transaction>[0]) =>
        life.gone ? Promise.reject(new Error("this object is gone")) : transaction(run)) as typeof transaction;
      stored = state.storage;
      super(state, env);
    }
  }
  const record = async (): Promise<Json> => ((await storage().get(jobKey(jobId))) as Json | undefined) ?? {};
  const expire = async () => storage().put(jobKey(jobId), { ...(await record()), leaseUntil: 0 });
  return { life, Mortal, record, expire };
}

const target = (table: string) => ({ catalog: "main", namespace: "db", table });

const append = (jobId: string, sql: string, table = "events", fields: Json = {}) => ({
  jobId,
  sources: { t: { bucket: "output", key: "t.parquet" } },
  sql,
  output: { format: "iceberg", iceberg: target(table), mode: "append" },
  minBytesPerNode: 1,
  ...fields,
});

/** Two scans, each with a file. */
const SPLIT = { maxNodes: 3, output: { format: "iceberg", iceberg: target("events"), mode: "append", targetFileBytes: 1000 } };

type Cluster = ReturnType<typeof cluster>["jobs"];

/** Submit an append, and wait for what it leaves running. */
async function run(jobs: Cluster, request: ReturnType<typeof append>): Promise<Json> {
  const answer = await jobs.submit(request);
  assert.equal(answer.status, 202, JSON.stringify(answer.body));
  await jobs.idle();
  return jobs.status(request.jobId);
}

/** The rows of a query over the table, read by WCOL through the catalog. */
async function select(jobs: Cluster, jobId: string, sql: string, table = "events"): Promise<unknown[][]> {
  const answer = await jobs.submit({ jobId, sources: { t: { iceberg: target(table) } }, sql, output: { format: "json" } });
  assert.equal(answer.status, 200, JSON.stringify(answer.body));
  return (answer.body.rows as unknown[][]).map((row) => row.map((cell) => (typeof cell === "string" && /^-?\d+$/.test(cell) ? Number(cell) : cell)));
}

const TOTALS = "SELECT COUNT(*), SUM(id), COUNT(n), COUNT(name), COUNT(unused), MIN(id), MAX(id) FROM t";
const ids = Array.from({ length: ROWS }, (_, i) => i);
const sum = (of: number[]) => of.reduce((a, b) => a + b, 0);
/** `TOTALS` of the source's rows `of`. */
const totals = (of: number[]) => [of.length, sum(of), of.filter((i) => i % 7).length, of.filter((i) => i % 11).length, 0, Math.min(...of), Math.max(...of)];

/** Why the coordinator these tests run cannot append, if it was built without Iceberg. */
const notBuilt = await inProcessCluster(jobBucket(new Uint8Array()))
  .submit(append("append-built", "SELECT 1 AS n FROM t"))
  .then(({ body }) => /built without the iceberg feature/.test(String(body.error)) && "build the coordinator with iceberg first");

describe("a job that appends to an Iceberg table", { skip: notBuilt }, () => {
  const lake = jobBucket(new Uint8Array());
  const catalog = fakeCatalog(lake);
  let uri: string;

  before(async () => {
    await new Promise<void>((resolve) => catalog.server.listen(0, "127.0.0.1", resolve));
    uri = `http://127.0.0.1:${(catalog.server.address() as AddressInfo).port}`;
  });

  after(() => catalog.server.close());

  /** The data files the table's bucket holds for job `jobId`. */
  const dataFiles = (jobId: string) => [...lake.objects.keys()].filter((key) => key.includes(`/data/wcol-${jobId}-`));
  const snapshots = (table = "events") => catalog.metadata(table).snapshots.length as number;

  it("appends, appends again, and WCOL reads both back", { timeout: 120_000 }, async () => {
    catalog.create("events");
    const { jobs, output } = cluster(lake, uri);
    const first = await run(jobs, append("first", `SELECT ${COLUMNS} FROM t`, "events", SPLIT));
    assert.equal(first.state, "completed", JSON.stringify(first));
    assert.equal(first.outputRows, ROWS);
    assert.ok(Number(first.outputObjects) > 1, "several scans write a file each");
    assert.equal(dataFiles("first").length, first.outputObjects);
    assert.ok(![...output.objects.keys()].some((key) => key.endsWith(".parquet") && key !== "t.parquet"), "no file of the job's own bucket");
    assert.deepEqual(await select(jobs, "read-first", TOTALS), [totals(ids)]);

    const second = await run(jobs, append("second", `SELECT ${COLUMNS} FROM t WHERE id >= 2000 ORDER BY id LIMIT 10`));
    assert.equal(second.state, "completed", JSON.stringify(second));
    assert.equal(second.outputRows, 10);
    assert.deepEqual(await select(jobs, "read-second", TOTALS), [totals([...ids, ...ids.slice(2000, 2010)])]);
    assert.equal(snapshots(), 2);
    const { summary } = catalog.metadata("events").snapshots[1];
    assert.equal(summary["total-records"], String(ROWS + 10));
    assert.equal(summary["wcol.job-id"], "second");
  });

  it("appends a grouped result, and a result of steps", { timeout: 120_000 }, async () => {
    catalog.create("grouped");
    const { jobs } = cluster(lake, uri);
    const grouped = "SELECT CAST(n AS BIGINT) AS id, COUNT(*) AS score FROM t WHERE n IS NOT NULL GROUP BY n";
    // Planned after its first step, so refused once it runs; the table stays as it was.
    const refused = await run(jobs, append("grouped-count", grouped, "grouped"));
    assert.equal(refused.state, "failed", JSON.stringify(refused));
    assert.match(String(refused.error), /score is double in the table, and the result's is INT64/);
    assert.equal(snapshots("grouped"), 0);

    const answer = await run(jobs, append("grouped", "SELECT id, AVG(score) AS score FROM t GROUP BY id", "grouped", { maxNodes: 3 }));
    assert.equal(answer.state, "completed", JSON.stringify(answer));
    assert.equal(answer.outputRows, ROWS);

    const steps = await run(jobs, append("steps", "SELECT id, name FROM t WHERE id > (SELECT AVG(id) FROM t)", "grouped", { maxNodes: 2 }));
    assert.equal(steps.state, "completed", JSON.stringify(steps));
    assert.equal(steps.outputRows, ROWS / 2);
    assert.deepEqual(await select(jobs, "read-grouped", "SELECT COUNT(*), SUM(id) FROM t", "grouped"), [
      [ROWS * 1.5, sum(ids) + sum(ids.slice(ROWS / 2))],
    ]);
  });

  it("appends joined rows, and a joined result that is grouped", { timeout: 120_000 }, async () => {
    catalog.create("joined");
    const { jobs } = cluster(lake, uri);
    const rows = "SELECT a.id, b.name FROM t a JOIN t b ON a.id = b.id WHERE b.id < 1000";
    const groups = "SELECT a.id, AVG(b.score) AS score FROM t a JOIN t b ON a.id = b.id WHERE b.id >= 1000 GROUP BY a.id";
    for (const [jobId, sql, added] of [["join-rows", rows, 1000], ["join-groups", groups, ROWS - 1000]] as const) {
      const answer = await run(jobs, append(jobId, sql, "joined", { maxNodes: 3 }));
      assert.equal(answer.state, "completed", JSON.stringify(answer));
      assert.equal(answer.outputRows, added);
    }
    const [[count, total, names, scores]] = (await select(jobs, "read-joined", "SELECT COUNT(*), SUM(id), COUNT(name), SUM(score) FROM t", "joined")) as [number[]];
    assert.deepEqual([count, total, names, scores], [ROWS, sum(ids), ids.slice(0, 1000).filter((i) => i % 11).length, sum(ids.slice(1000)) / 4]);
  });

  it("appends groups that container reducers write", { timeout: 60_000, skip: !fs.existsSync(reducerBin) && "build wcol-reducer-server first" }, async (t) => {
    catalog.create("contained");
    const containers = nativeContainers(dir);
    t.after(() => containers.stop());
    const { jobs } = cluster(lake, uri, containers);
    const sql = "SELECT id, AVG(score) AS score FROM t GROUP BY id";
    const answer = await run(jobs, append("contained", sql, "contained", { maxNodes: 3, hashReducers: 2, reducers: "container" }));
    assert.equal(answer.state, "completed", JSON.stringify(answer));
    assert.deepEqual([answer.outputRows, answer.outputObjects], [ROWS, 2]);
    assert.deepEqual(await select(jobs, "read-contained", "SELECT COUNT(*), SUM(id), SUM(score) FROM t", "contained"), [[ROWS, sum(ids), sum(ids) / 4]]);
  });

  it("refuses a table whose metadata is past what the coordinator reads", { timeout: 60_000 }, async () => {
    catalog.create("huge", (metadata) => (metadata.properties.note = "x".repeat(17 << 20)));
    const { jobs } = cluster(lake, uri);
    const answer = await jobs.submit(append("huge", "SELECT id FROM t", "huge"));
    assert.equal(answer.status, 422, JSON.stringify(answer.body));
    assert.match(String(answer.body.error), /more than 16 MiB/);
  });

  it("commits nothing for a result of no rows", { timeout: 60_000 }, async () => {
    catalog.create("empty");
    const { jobs } = cluster(lake, uri);
    const before = catalog.commits.length;
    const answer = await run(jobs, append("nothing", `SELECT ${COLUMNS} FROM t WHERE id < 0`, "empty"));
    assert.equal(answer.state, "completed", JSON.stringify(answer));
    assert.deepEqual([answer.outputRows, answer.outputObjects, answer.snapshotId], [0, 0, undefined]);
    assert.equal(catalog.commits.length, before);
    assert.deepEqual(dataFiles("nothing"), []);
  });

  it("builds again on the head another writer left, and writes its data once", { timeout: 120_000 }, async () => {
    catalog.create("raced");
    const { jobs } = cluster(lake, uri);
    let written: string[] = [];
    catalog.faults.push(async () => {
      written = dataFiles("loser");
      const winner = await run(jobs, append("winner", `SELECT ${COLUMNS} FROM t WHERE id < 100`, "raced"));
      assert.equal(winner.state, "completed", JSON.stringify(winner));
    });
    const before = catalog.commits.length;
    const loser = await run(jobs, append("loser", `SELECT ${COLUMNS} FROM t WHERE id >= 100`, "raced"));
    assert.equal(loser.state, "completed", JSON.stringify(loser));
    assert.equal(catalog.commits.length - before, 3, "refused, the other's, again");
    assert.deepEqual(dataFiles("loser"), written);
    assert.deepEqual(await select(jobs, "read-raced", TOTALS, "raced"), [totals(ids)]);
    const [first, second] = catalog.metadata("raced").snapshots;
    assert.ok(same(second["parent-snapshot-id"], first["snapshot-id"]));
  });

  it("appends once when the answer to its commit is lost, or the commit never arrived", { timeout: 120_000 }, async () => {
    for (const [fault, sent] of [["lost", 1], ["failed-after", 1], ["failed-before", 2]] as const) {
      catalog.create(fault);
      const { jobs } = cluster(lake, uri);
      catalog.faults.push(fault);
      const before = catalog.commits.length;
      const answer = await run(jobs, append(`once-${fault}`, `SELECT ${COLUMNS} FROM t`, fault));
      assert.equal(answer.state, "completed", JSON.stringify(answer));
      assert.equal(catalog.commits.length - before, sent, fault);
      assert.equal(snapshots(fault), 1, fault);
    }
  });

  it("appends once when a commit that went unanswered lands as the next is sent", { timeout: 60_000 }, async () => {
    catalog.create("late");
    const { jobs } = cluster(lake, uri);
    const before = catalog.commits.length;
    catalog.faults.push("failed-before", async () => {
      assert.ok(catalog.apply("late", catalog.commits[before]!));
    });
    const answer = await run(jobs, append("late", `SELECT ${COLUMNS} FROM t`, "late"));
    assert.equal(answer.state, "completed", JSON.stringify(answer));
    assert.equal(catalog.commits.length - before, 2);
    assert.equal(snapshots("late"), 1);
    assert.deepEqual(await select(jobs, "read-late", TOTALS, "late"), [totals(ids)]);
  });

  it("builds again when another branch took its sequence number", { timeout: 60_000 }, async () => {
    catalog.create("branched");
    const { jobs } = cluster(lake, uri);
    const before = catalog.commits.length;
    catalog.faults.push("stale");
    const answer = await run(jobs, append("branched", `SELECT ${COLUMNS} FROM t`, "branched"));
    assert.equal(answer.state, "completed", JSON.stringify(answer));
    assert.equal(catalog.commits.length - before, 2);
    assert.equal(catalog.metadata("branched").snapshots[0]["sequence-number"], 2);
    assert.equal(snapshots("branched"), 1);
  });

  it("appends to a table whose schema has numbers that JavaScript would write otherwise", { timeout: 60_000 }, async () => {
    const { rawJSON } = JSON as unknown as { rawJSON(text: string): unknown };
    catalog.create("defaults", (metadata) => {
      metadata.schemas[0].fields[3]["write-default"] = rawJSON("1.0");
      metadata.schemas[0].fields[0]["initial-default"] = rawJSON("9007199254740993");
    });
    const { jobs } = cluster(lake, uri);
    const answer = await run(jobs, append("defaults", `SELECT ${COLUMNS} FROM t`, "defaults"));
    assert.equal(answer.state, "completed", JSON.stringify(answer));
    assert.equal(snapshots("defaults"), 1);
  });

  it("appends to a table whose files are at its bucket's root", { timeout: 60_000 }, async () => {
    catalog.create("rooted", (metadata) => (metadata.properties["write.data.path"] = "s3://warehouse"));
    const { jobs } = cluster(lake, uri);
    const answer = await run(jobs, append("rooted", `SELECT ${COLUMNS} FROM t`, "rooted"));
    assert.equal(answer.state, "completed", JSON.stringify(answer));
    assert.deepEqual(await select(jobs, "read-rooted", TOTALS, "rooted"), [totals(ids)]);
  });

  it("leaves a commit it cannot settle to recovery, which appends once", { timeout: 120_000 }, async () => {
    // Applied, then the catalog is gone; and never applied by any of the tries.
    const cases = [
      { table: "gone", faults: [async () => void (catalog.down = true)], applied: 1 },
      { table: "stubborn", faults: Array<Fault>(4).fill("failed-before"), applied: 0 },
    ];
    for (const { table, faults, applied } of cases) {
      catalog.create(table);
      const { jobs } = cluster(lake, uri);
      // With the catalog down before it answers, the commit is applied and its answer refused.
      catalog.faults.push(...faults);
      if (table === "gone") catalog.faults[0] = async () => {
        queueMicrotask(() => (catalog.down = true));
      };
      const pending = await run(jobs, append(`pending-${table}`, `SELECT ${COLUMNS} FROM t`, table));
      if (table === "stubborn") {
        assert.equal(pending.state, "running", JSON.stringify(pending));
        assert.match(String(pending.error), /appending snapshot \d+: a commit went unanswered/);
      }
      assert.equal(snapshots(table), applied);
      catalog.down = false;
      await jobs.alarm(`pending-${table}`);
      await jobs.alarm(`pending-${table}`);
      await jobs.idle();
      const done = await jobs.status(`pending-${table}`);
      assert.equal(done.state, "completed", JSON.stringify(done));
      assert.equal(snapshots(table), 1, table);
      assert.equal(done.executionAttempt, 1, "no second run");
      assert.equal(done.outputRows, ROWS);
    }
  });

  it("completes an append whose last try committed and was lost before it completed the job", { timeout: 120_000 }, async () => {
    catalog.create("last-try");
    const id = "lost-on-last-try";
    const { life, Mortal, record, expire } = mortalCoordinator(id);
    const { jobs } = cluster(lake, uri, undefined, Mortal);
    // Each try's first commit takes the coordinator with it. Those of the first two tries never
    // arrive, four a try; the third try's is applied.
    catalog.onCommit = () => void (life.gone = true);
    catalog.faults.push(...Array<Fault>(8).fill("failed-before"));
    await run(jobs, append(id, `SELECT ${COLUMNS} FROM t`, "last-try"));
    for (let alarm = 0; alarm < 2; alarm++) {
      life.gone = false;
      await expire();
      await jobs.alarm(id).catch(() => undefined);
      await jobs.idle();
    }
    const lost = await record();
    assert.deepEqual([lost.state, lost.publishing, snapshots("last-try"), catalog.faults.length], ["running", { tries: 3 }, 1, 0]);
    life.gone = false;
    catalog.onCommit = () => undefined;
    await expire();
    await jobs.alarm(id);
    await jobs.idle();
    const done = await jobs.status(id);
    assert.deepEqual([done.state, done.executionAttempt, done.outputRows, snapshots("last-try")], ["completed", 1, ROWS, 1], JSON.stringify(done));
  });

  it("fails after its recoveries, naming the snapshot, with the table as it was", { timeout: 120_000 }, async () => {
    catalog.create("unreachable");
    const { jobs } = cluster(lake, uri);
    catalog.faults.push(...Array<Fault>(12).fill("failed-before"));
    await run(jobs, append("exhausted", `SELECT ${COLUMNS} FROM t`, "unreachable"));
    for (let alarm = 0; alarm < 2; alarm++) await jobs.alarm("exhausted");
    const failed = await jobs.status("exhausted");
    assert.equal(failed.state, "failed", JSON.stringify(failed));
    assert.match(String(failed.error), /publishing failed 3 times: appending snapshot \d+: a commit went unanswered \(the Iceberg catalog answered 502 .*\), the last of 4; if the table has that snapshot, it has the job's rows/);
    assert.equal(snapshots("unreachable"), 0);
    assert.equal(catalog.faults.length, 0);
  });

  it("appends a retried attempt's files alone", { timeout: 120_000 }, async () => {
    catalog.create("retried");
    const { jobs } = cluster(lake, uri);
    // The first attempt's data file is not taken.
    const open = lake.createMultipartUpload!.bind(lake);
    const put = lake.put.bind(lake);
    let failed = false;
    const once = (key: string) => {
      if (failed || !/-a1-t[0-9a-f]+\.parquet$/.test(key)) return;
      failed = true;
      throw new Error("R2 is unavailable");
    };
    lake.put = async (key, value, options) => (once(key), put(key, value, options));
    lake.createMultipartUpload = async (key, options) => (once(key), open(key, options));
    const answer = await run(jobs, append("retry", `SELECT ${COLUMNS} FROM t`, "retried"));
    Object.assign(lake, { put, createMultipartUpload: open });
    assert.ok(failed);
    assert.equal(answer.state, "completed", JSON.stringify(answer));
    assert.equal(answer.executionAttempt, 2);
    assert.equal(snapshots("retried"), 1);
    assert.deepEqual(await select(jobs, "read-retried", TOTALS, "retried"), [totals(ids)]);
  });

  it("fails with the table as it was", { timeout: 120_000 }, async () => {
    const failed = async (jobId: string, table: string, sql: string, why: RegExp) => {
      const { jobs } = cluster(lake, uri);
      const answer = await run(jobs, append(jobId, sql, table));
      assert.equal(answer.state, "failed", JSON.stringify(answer));
      assert.match(String(answer.error), why);
      assert.ok(!JSON.stringify(answer).includes(TOKEN));
      return answer;
    };
    catalog.create("strict", (metadata) => (metadata.schemas[0].fields[1].required = true));
    await failed("null-in-required", "strict", `SELECT ${COLUMNS} FROM t`, /null in required column n/);
    assert.equal(snapshots("strict"), 0);

    catalog.create("refusing");
    catalog.faults.push("rejected");
    await failed("rejected", "refusing", `SELECT ${COLUMNS} FROM t`, /answered 400 for a commit to table db\.refusing/);
    assert.equal(snapshots("refusing"), 0);

    catalog.create("changed");
    catalog.faults.push(async () =>
      catalog.change("changed", (metadata) => {
        metadata.schemas.push({ ...metadata.schemas[0], "schema-id": 1 });
        metadata["current-schema-id"] = 1;
      }),
    );
    await failed("changed-schema", "changed", `SELECT ${COLUMNS} FROM t`, /changed while the job ran/);
    assert.equal(snapshots("changed"), 0);
  });

  it("refuses what it cannot append, before it runs", { timeout: 120_000 }, async () => {
    const { jobs } = cluster(lake, uri);
    let at = 0;
    const refused = async (why: RegExp, request: Partial<ReturnType<typeof append>> = {}, change?: (metadata: Json) => void) => {
      const table = `refused-${at}`;
      catalog.create(table, change);
      const answer = await jobs.submit({ ...append(`refusal-${at++}`, `SELECT ${COLUMNS} FROM t`, table), ...request } as never);
      // The planner refuses some (422) and the request is wrong in others (400): the class says which.
      const { errorClass } = answer.body;
      assert.ok(errorClass === "refused" || errorClass === "bad_input", JSON.stringify(answer.body));
      assert.equal(answer.status, httpStatusOf(errorClass), JSON.stringify(answer.body));
      assert.match(String(answer.body.error), why);
      assert.equal(snapshots(table), 0);
      assert.ok(!JSON.stringify(answer.body).includes(TOKEN));
    };
    await refused(/partitioned table/, {}, (m) => (m["partition-specs"][0].fields = [{ name: "day", transform: "day", "source-id": 7, "field-id": 1000 }]));
    await refused(/sort order/, {}, (m) => (m["sort-orders"][0].fields = [{ "source-id": 1, transform: "identity" }]));
    await refused(/format version 2 or 3, not 1/, {}, (m) => (m["format-version"] = 1));
    await refused(/requires column unused/, {}, (m) => (m.schemas[0].fields[9].required = true));
    await refused(/no column price/, { sql: "SELECT id, n AS price FROM t" });
    await refused(/price is decimal\(9,2\)|cannot export price/, { sql: "SELECT id, price FROM t" }, (m) => m.schemas[0].fields.push(field(11, "price", "decimal(9,2)")));
    await refused(/unused is uuid, which WCOL cannot write/, { sql: "SELECT id, name AS unused FROM t" }, (m) => (m.schemas[0].fields[9].type = "uuid"));
    await refused(/n is long in the table, and the result's is INT32/, {}, (m) => (m.schemas[0].fields[1].type = "long"));
    // WCOL computes whole numbers in 64 bits, whatever the cast.
    await refused(/n is int in the table, and the result's is INT64/, { sql: "SELECT id, CAST(score AS INTEGER) AS n FROM t" });
    await refused(/two columns called id/, { sql: "SELECT id, id FROM t" });
    const output = { format: "iceberg", iceberg: target("refused-0"), mode: "append" };
    await refused(/output\.mode must be "append"/, { output: { ...output, mode: "overwrite" } });
    await refused(/output\.mode must be "append"/, { output: { format: "iceberg", iceberg: target("refused-0") } as never });
    await refused(/takes no partitionBy/, { output: { ...output, partitionBy: ["day"] } as never });
    await refused(/takes no prefix/, { output: { ...output, prefix: "x" } as never });
    await refused(/bucket elsewhere, which its catalog does not list/, {}, (m) => (m.location = "s3://elsewhere/t"));
    const missing = await jobs.submit(append("refusal-missing", "SELECT id FROM t", "nope"));
    assert.match(String(missing.body.error), /answered 404 for table db\.nope/);
  });
});

const fixtures = path.join(path.dirname(fileURLToPath(import.meta.url)), "fixtures/iceberg");
const venv = path.join(fixtures, "../../../.venv-iceberg/bin/python");
const python = process.env.WCOL_ICEBERG_PYTHON ?? (fs.existsSync(venv) ? venv : undefined);

/** The table's bucket as files of `work`, which PyIceberg's catalog writes its metadata in. */
function sharedBucket(work: string) {
  const bucket = jobBucket(new Uint8Array());
  const get = bucket.get.bind(bucket);
  bucket.get = async (key, options) => {
    const file = path.join(work, key);
    if (!bucket.objects.has(key) && fs.existsSync(file)) bucket.objects.set(key, new Uint8Array(fs.readFileSync(file)));
    return get(key, options);
  };
  return {
    bucket,
    flush() {
      for (const [key, bytes] of bucket.objects) {
        const file = path.join(work, key);
        fs.mkdirSync(path.dirname(file), { recursive: true });
        if (!fs.existsSync(file)) fs.writeFileSync(file, bytes);
      }
    },
  };
}

/** The catalog PyIceberg keeps over `work`, which parses, checks and applies each commit itself. */
async function pyicebergCatalog(work: string) {
  const server = spawn(python!, ["-B", path.join(fixtures, "append.py"), work, "serve"], { stdio: ["ignore", "pipe", "inherit"] });
  const port = await new Promise<string>((resolve, reject) => {
    server.stdout.once("data", (chunk: Buffer) => resolve(chunk.toString().trim()));
    server.once("exit", (code) => reject(new Error(`the catalog exited ${code}`)));
  });
  const lake = sharedBucket(work);
  return {
    lake: lake.bucket,
    uri: `http://127.0.0.1:${port}`,
    /** Write out what was appended; where PyIceberg reads it from: its own catalog. */
    metadata: () => (lake.flush(), undefined),
    close: () => void server.kill(),
  };
}

/** PyIceberg reads a version 3 table but cannot commit to one: the catalog above does. */
async function testCatalog(work: string) {
  const lake = sharedBucket(work);
  const catalog = fakeCatalog(lake.bucket);
  catalog.create("events", (metadata) => (metadata["format-version"] = 3));
  await new Promise<void>((resolve) => catalog.server.listen(0, "127.0.0.1", resolve));
  return {
    lake: lake.bucket,
    uri: `http://127.0.0.1:${(catalog.server.address() as AddressInfo).port}`,
    metadata: () => (lake.flush(), catalog.location("events")),
    close: () => void catalog.server.close(),
  };
}

describe("an independent reader of what WCOL appends", { skip: notBuilt || (!python && "needs a Python with PyIceberg and DuckDB") }, () => {
  for (const version of ["2", "3"]) {
    it(`reads a version ${version} table with PyIceberg and DuckDB`, { timeout: 180_000 }, async () => {
      const work = fs.mkdtempSync(path.join(dir, `v${version}-`));
      const script = path.join(fixtures, "append.py");
      const catalog = await (version === "2" ? pyicebergCatalog(work) : testCatalog(work));
      try {
        const { jobs } = cluster(catalog.lake, catalog.uri);
        const sql = [`SELECT ${COLUMNS} FROM t`, `SELECT ${COLUMNS} FROM t WHERE id >= 2000`];
        for (const [index, query] of sql.entries()) {
          const answer = await run(jobs, append(`independent-${version}-${index}`, query, "events", { maxNodes: 3 }));
          assert.equal(answer.state, "completed", JSON.stringify(answer));
        }
        const appended = [...ids, ...ids.slice(2000)].sort((a, b) => a - b);
        assert.deepEqual(await select(jobs, `independent-${version}-read`, TOTALS), [totals(appended)]);
        const metadata = catalog.metadata();
        const args = ["-B", script, work, "read", ...(metadata ? [metadata] : [])];
        const read = JSON.parse(execFileSync(python!, args, { maxBuffer: 64 << 20 }).toString()) as Json;
        check(read, appended);
      } finally {
        catalog.close();
      }
    });
  }

  /** Hold what the readers said of the table against the source's rows `appended`. */
  function check(read: Json, appended: number[]) {
    const stamp = (i: number, zone: string) => `2026-01-01 ${new Date(i * 1000).toISOString().slice(11, 19)}${zone}`;
    const day = (i: number) => new Date(Date.UTC(2026, 0, 1 + (i % 40))).toISOString().slice(0, 10);
    const nullable = (i: number, every: number, value: string) => (i % every === 0 ? null : value);
    /** Rows as each reader prints them: `real` a number and `truth` a boolean in its words. */
    const rows = (real: (value: number) => string, truth: (value: boolean) => string) =>
      appended.map((i) => [String(i), nullable(i, 7, String(i % 100)), nullable(i, 11, `user${i % 5}`), real(i / 4), real(i % 3), truth(i % 2 === 0), day(i), stamp(i, ""), stamp(i, "+00:00"), null]);
    const float = (value: number) => (Number.isInteger(value) ? `${value}.0` : String(value));
    const byId = (all: unknown[][]) => [...all].sort((a, b) => Number(a[0]) - Number(b[0]) || 0);
    assert.deepEqual(byId(read.pyiceberg.rows), rows(float, (value) => (value ? "True" : "False")));
    assert.deepEqual(
      byId(read.duckdb.rows),
      rows(float, String).map((row) => row.map((cell, column) => (column === 8 && cell !== null ? String(cell).replace("+00:00", "+00") : cell))),
    );
    assert.deepEqual(read.schema, [...FIELDS].map(({ name, type, required }) => [name, type, required]));
    assert.deepEqual(read.pyiceberg.types.map(([, type]: string[]) => type?.replace("large_string", "string")), ["int64", "int32", "string", "double", "float", "bool", "date32[day]", "timestamp[us]", "timestamp[us, tz=UTC]", "string"]);
    assert.deepEqual(read.duckdb.types.map(([, type]: string[]) => type), ["BIGINT", "INTEGER", "VARCHAR", "DOUBLE", "FLOAT", "BOOLEAN", "DATE", "TIMESTAMP", "TIMESTAMP WITH TIME ZONE", "VARCHAR"]);
    const nulls = (every: number) => appended.filter((i) => i % every === 0).length;
    assert.deepEqual(read.pyiceberg.nulls, { id: 0, n: nulls(7), name: nulls(11), score: 0, ratio: 0, ok: 0, day: 0, at: 0, atz: 0, unused: appended.length });
    assert.equal(read.duckdb.count, appended.length);
    assert.equal(read.duckdb.above, appended.filter((i) => i > 1500).length);
    const total = (of: (file: Json) => number) => sum(read.files.map(of));
    assert.equal(total((file) => file.records), appended.length);
    assert.equal(total((file) => file.nulls.n), nulls(7));
    assert.equal(total((file) => file.nulls.name), nulls(11));
    for (const file of read.files) assert.deepEqual(file.bounded, ["at", "atz", "day", "id", "n", "ok"]);
    assert.equal(read.snapshots, 2);
    assert.deepEqual(read.summary, { "total-records": String(appended.length), "total-data-files": String(read.files.length) });
    assert.deepEqual(read.manifests.map(([, records, sequence]: number[]) => [records, sequence]), [[ROWS - 2000, 2], [ROWS, 1]]);
  }
});
