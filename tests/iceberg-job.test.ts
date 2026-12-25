/**
 * A job over an Iceberg table, its Durable Objects in this process: the catalog, a server here,
 * says where the table's metadata is, and the metadata, in a bucket jobs only read, names the
 * data files. The table is PyIceberg's (`tests/fixtures/iceberg/make.py`): ids 100 to 399 but 150.
 */
import { strict as assert } from "node:assert";
import fs from "node:fs";
import http from "node:http";
import type { AddressInfo } from "node:net";
import path from "node:path";
import { after, before, describe, it } from "node:test";
import { fileURLToPath } from "node:url";
import { fileLocation, icebergCatalog } from "../cloudflare/src/coordinator/iceberg.ts";
import { inProcessCluster, installWorkerWasm, jobBucket } from "./helpers/in-process-cluster.ts";
import { httpStatusOf, type ErrorClass } from "../src/runtime/error-class.ts";

installWorkerWasm();

const fixtures = path.join(path.dirname(fileURLToPath(import.meta.url)), "fixtures/iceberg");
const { names, deleted_ids: deletedIds } = JSON.parse(fs.readFileSync(path.join(fixtures, "expected.json"), "utf8")) as {
  names: Record<string, string>;
  deleted_ids: number[];
};
const located = (file: string) => Object.keys(names).find((name) => names[name] === file)!;
/** The metadata of each table the catalog has: `trimmed` is `events` with 18 more rows deleted, and `visits` is partitioned by day and country. */
const tables: Record<string, string> = { events: located("metadata.json"), trimmed: located("deletes/metadata.json"), visits: located("partitioned/metadata.json") };
const TOKEN = "a-secret-token";

/** The table's files, under the keys its metadata gives them. */
function lake() {
  const bucket = jobBucket(new Uint8Array());
  for (const [location, name] of Object.entries(names)) {
    bucket.objects.set(location.replace("s3://warehouse/", ""), new Uint8Array(fs.readFileSync(path.join(fixtures, name))));
  }
  return bucket;
}

let server: http.Server;
let uri: string;
const asked: string[] = [];

before(async () => {
  server = http.createServer((request, response) => {
    asked.push(request.url ?? "");
    const url = new URL(request.url ?? "", "http://catalog");
    const answer = (status: number, body: unknown) => response.writeHead(status, { "content-type": "application/json" }).end(JSON.stringify(body));
    if (request.headers.authorization !== `Bearer ${TOKEN}`) return answer(401, { error: { message: TOKEN } });
    if (url.pathname === "/lake/v1/config") return answer(200, { overrides: { prefix: "p1" }, defaults: {} });
    if (url.pathname === "/lake/v1/p1/namespaces/db/tables/busy") return answer(503, {});
    const metadata = tables[url.pathname.replace("/lake/v1/p1/namespaces/db/tables/", "")];
    return metadata ? answer(200, { "metadata-location": metadata }) : answer(404, {});
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  uri = `http://127.0.0.1:${(server.address() as AddressInfo).port}/lake/`;
});

after(() => server.close());

function cluster(settings: Record<string, unknown> = {}) {
  const catalogs = JSON.stringify({ main: { uri, warehouse: "w", buckets: { warehouse: "lake" } } });
  const env = { WCOL_ICEBERG_CATALOGS: catalogs, WCOL_ICEBERG_TOKEN_MAIN: TOKEN, R2_LAKE: lake(), ...settings };
  return inProcessCluster(jobBucket(new Uint8Array()), { env: env as unknown as Record<string, string> });
}

const job = (jobId: string, sql: string, table = "events", fields: Record<string, unknown> = {}) => ({
  jobId,
  sources: { t: { iceberg: { catalog: "main", namespace: "db", table } } },
  sql,
  output: { format: "json" },
  minBytesPerNode: 1,
  ...fields,
});

/** Why the coordinator these tests run refuses an Iceberg table, if it was built without them. */
const notBuilt = await cluster()
  .submit(job("iceberg-built", "SELECT 1 AS n FROM t"))
  .then(({ body }) => /built without the iceberg feature/.test(String(body.error)) && "build the coordinator with iceberg first");

describe("a job over an Iceberg table", { skip: notBuilt }, () => {
  it("answers on the coordinator and on nodes, in one graph and in steps", { timeout: 60_000 }, async () => {
    const jobs = cluster();
    const ids = Array.from({ length: 300 }, (_, i) => i + 100).filter((id) => id !== 150);
    const answers: [string, unknown[][]][] = [
      ["SELECT COUNT(*), SUM(id), COUNT(country) FROM t", [[299, ids.reduce((a, b) => a + b), 100]]],
      ["SELECT id, user_name, country FROM t WHERE id IN (150, 299, 300) ORDER BY id", [[299, "user4", null], [300, "user0", "GB"]]],
      // A step: the subquery's graph, then one planned again from the pinned table.
      ["SELECT COUNT(*) FROM t WHERE id > (SELECT AVG(id) FROM t)", [[ids.filter((id) => id > ids.reduce((a, b) => a + b) / 299).length]]],
    ];
    for (const maxNodes of [1, 3]) {
      for (const [index, [sql, rows]] of answers.entries()) {
        const answer = await jobs.submit(job(`iceberg-${maxNodes}-${index}`, sql, "events", { maxNodes }));
        assert.equal(answer.status, 200, JSON.stringify(answer.body).slice(0, 500));
        const cells = (answer.body.rows as unknown[][]).map((row) => row.map((cell) => (typeof cell === "string" && /^\d+$/.test(cell) ? Number(cell) : cell)));
        assert.deepEqual(cells, rows, sql);
      }
    }
    assert.ok(asked.includes("/lake/v1/config?warehouse=w"));
  });

  it("reads only the data files its filter may pass", { timeout: 60_000 }, async () => {
    const bucket = lake();
    const read = new Set<string>();
    const get = bucket.get.bind(bucket);
    bucket.get = (key, options) => {
      if (/\/data\/.*\.parquet$|-m0\.avro$/.test(key)) read.add(key);
      return get(key, options);
    };
    const jobs = cluster({ R2_LAKE: bucket });
    const march = (day: number) => `at >= TIMESTAMP '2026-03-0${day} 00:00:00'`;
    const cases = [
      ["events", "id >= 300", 100, 1],
      ["events", "id > 1000", 0, 0],
      ["events", "id >= 199", 201, 3],
      ["events", "user_name > 'user4'", 0, 0],
      ["events", "id >= 300 AND id IN (SELECT MAX(id) FROM t WHERE id >= 350)", 1, 1],
      ["visits", "country = 'GB'", 150, 3],
      ["visits", march(3), 100, 2],
      ["visits", `${march(2)} AND country = 'DE'`, 100, 2],
    ] as const;
    for (const [index, [table, where, rows, files]] of cases.entries()) {
      read.clear();
      const answer = await jobs.submit(job(`skipping-${index}`, `SELECT COUNT(*) FROM t WHERE ${where}`, table));
      assert.equal(answer.status, 200, JSON.stringify(answer.body).slice(0, 500));
      assert.equal(Number((answer.body.rows as unknown[][])[0]![0]), rows, where);
      assert.equal([...read].filter((key) => key.endsWith(".parquet")).length, files, where);
      // A manifest of a day that the filter rules out is not read either.
      if (where === march(3)) assert.equal(read.size, files + 1);
    }
  });

  it("leaves out deleted rows, in each graph of a job of steps", { timeout: 60_000 }, async () => {
    const jobs = cluster();
    const ids = Array.from({ length: 300 }, (_, i) => i + 100).filter((id) => id !== 150 && !deletedIds.includes(id));
    const above = ids.filter((id) => id > ids.reduce((a, b) => a + b) / ids.length);
    const answers: [string, number[]][] = [
      ["SELECT COUNT(*), MIN(id), SUM(id) FROM t", [ids.length, ids[0]!, ids.reduce((a, b) => a + b)]],
      ["SELECT COUNT(*), SUM(id) FROM t WHERE id > (SELECT AVG(id) FROM t)", [above.length, above.reduce((a, b) => a + b)]],
    ];
    for (const maxNodes of [1, 3]) {
      for (const [index, [sql, row]] of answers.entries()) {
        const answer = await jobs.submit(job(`trimmed-${maxNodes}-${index}`, sql, "trimmed", { maxNodes }));
        assert.equal(answer.status, 200, JSON.stringify(answer.body).slice(0, 500));
        assert.deepEqual((answer.body.rows as unknown[][])[0]!.map(Number), row, sql);
      }
    }
  });

  it("says why it cannot find a table, and never the token", { timeout: 60_000 }, async () => {
    const refused = async (jobId: string, message: RegExp, errorClass: ErrorClass, table?: string, settings?: Record<string, unknown>) => {
      const answer = await cluster(settings).submit(job(jobId, "SELECT COUNT(*) FROM t", table));
      assert.equal(answer.status, httpStatusOf(errorClass));
      assert.match(String(answer.body.error), message);
      assert.equal(answer.body.errorClass, errorClass);
      assert.ok(!JSON.stringify(answer.body).includes(TOKEN));
    };
    await refused("no-table", /answered 404 for table db\.nope/, "bad_input", "nope");
    await refused("busy", /answered 503/, "retryable", "busy");
    await refused("wrong-token", /answered 401/, "bad_input", "events", { WCOL_ICEBERG_TOKEN_MAIN: `${TOKEN}-old` });
    await refused("no-catalog", /no Iceberg catalog main/, "bad_input", "events", { WCOL_ICEBERG_CATALOGS: "" });
    const elsewhere = JSON.stringify({ main: { uri, warehouse: "w", buckets: { other: "lake" } } });
    await refused("other-bucket", /bucket warehouse, which its catalog does not list/, "refused", "events", { WCOL_ICEBERG_CATALOGS: elsewhere });
  });

  it("refuses more metadata than the coordinator has memory for, and says what to do", { timeout: 60_000 }, async () => {
    const bucket = lake();
    bucket.objects.set(tables.events!.replace("s3://warehouse/", ""), new Uint8Array(16 * 1024 * 1024 + 1));
    const answer = await cluster({ R2_LAKE: bucket }).submit(job("large", "SELECT COUNT(*) FROM t"));
    assert.equal(answer.status, 422);
    assert.match(String(answer.body.error), /more than 16 MiB; expiring old snapshots/);
    assert.equal(answer.body.errorClass, "refused");
  });

  it("reads only the buckets its catalog lists, by keys the Workers read", () => {
    const catalog = icebergCatalog({ WCOL_ICEBERG_CATALOGS: JSON.stringify({ c: { uri: "https://c/", warehouse: "w", buckets: { b: "lake" } } }) }, "c");
    assert.equal(catalog.uri, "https://c");
    assert.deepEqual(fileLocation(catalog, "s3://b/x/day=1/f.parquet"), { bucket: "lake", key: "x/day=1/f.parquet" });
    for (const path of ["s3://other/x", "s3://constructor/x", "https://b/x", "s3://b/../x", "s3://b/", "file:///x"]) {
      assert.throws(() => fileLocation(catalog, path), { errorClass: "refused" }, path);
    }
    assert.throws(() => icebergCatalog({ WCOL_ICEBERG_CATALOGS: "[" }, "c"), /WCOL_ICEBERG_CATALOGS must be/);
    assert.throws(() => icebergCatalog({ WCOL_ICEBERG_CATALOGS: "{}" }, "toString"), { errorClass: "bad_input" });
  });
});
