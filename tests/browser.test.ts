/**
 * The browser's query path in Node: its profile and admission, its file and URL sources, and
 * one query through `runBrowserQuery` (the job flow on the in-process adapter).
 */
import assert from "node:assert/strict";
import fs, { openAsBlob } from "node:fs";
import http from "node:http";
import type { AddressInfo } from "node:net";
import os from "node:os";
import path from "node:path";
import { test } from "node:test";
import { admit, browserProfile, planRequestFor } from "../src/browser/profile.ts";
import { runBrowserQuery } from "../src/browser/query.ts";
import { blobSource, footerCache, urlSource } from "../src/browser/source.ts";
import type { QuerySource } from "../src/runtime/coordinator/job-flow.ts";
import { planJob, readParquetFooter } from "../src/runtime/coordinator/plan-dispatch.ts";
import { instantiateCoordinatorWasm, instantiateNodeWasm } from "../src/runtime/host/wasm-node.ts";
import { ROOT } from "../scripts/harness.ts";
import { rangeServer } from "../scripts/serve-browser.ts";

const SAMPLE = path.join(ROOT, "data/hits_subset_500k.parquet");
const MIB = 1024 * 1024;
const wasm = { coordinator: instantiateCoordinatorWasm, node: instantiateNodeWasm };
const yieldNow = () => new Promise<void>((resolve) => setImmediate(resolve));

async function listening(server: http.Server): Promise<{ url: string; close: () => Promise<void> }> {
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address() as AddressInfo;
  return { url: `http://127.0.0.1:${port}`, close: () => new Promise((resolve) => server.close(() => resolve())) };
}

function query(sql: string, source: QuerySource, memoryBytes = 1024 * MIB, footers = footerCache(0)) {
  return runBrowserQuery(wasm, browserProfile({ memoryBytes }), { sql, table: "hits", location: { kind: "file", name: "hits.parquet" } }, source, footers, yieldNow);
}

/** `sql` over `source` at a URL, `confirm` asked before each graph reads it. */
function queryUrl(sql: string, source: QuerySource, confirm: (bytes: number) => Promise<boolean>) {
  const request = { sql, table: "hits", location: { kind: "url", url: "http://example.invalid/hits.parquet" } } as const;
  return runBrowserQuery(wasm, browserProfile(), request, source, footerCache(0), yieldNow, confirm);
}

test("a browser budget is 64 MiB to 4 GiB", () => {
  assert.equal(browserProfile().memoryBytes, 1024 * MIB);
  assert.throws(() => browserProfile({ memoryBytes: 32 * MIB }), /64 MiB to 4096 MiB/);
  assert.throws(() => browserProfile({ memoryBytes: 5 * 1024 * MIB }), /64 MiB to 4096 MiB/);
});

test("the browser refuses Parquet output before it runs", async () => {
  const source = blobSource(await openAsBlob(SAMPLE));
  const request = planRequestFor(browserProfile(), "SELECT RegionID FROM hits", "hits", { kind: "file", name: "hits.parquet" });
  const body = { ...JSON.parse(request.body), output: { format: "parquet", bucket: "out", prefix: "x/" } };
  const footer = await readParquetFooter(source.read, source.size);
  const plan = planJob(await instantiateCoordinatorWasm(), { ...request, body: JSON.stringify(body), footers: [{ fileSize: source.size, footer }] });
  assert.throws(() => admit(browserProfile(), plan), /Parquet output does not run in the browser/);
});

test("a query whose groups are known to need more than their memory is refused before it runs", async () => {
  const source = blobSource(await openAsBlob(SAMPLE));
  const reads = source.read;
  let bytes = 0;
  source.read = async (offset, length) => {
    bytes += length;
    return reads(offset, length);
  };
  await assert.rejects(
    query("SELECT OS, UserAgent, AdvEngineID, COUNT(*) FROM hits GROUP BY OS, UserAgent, AdvEngineID", source, 64 * MIB),
    /groups need about \d+ MiB, more than the 32 MiB half of its 64 MiB budget, and the browser does not spill/,
  );
  assert.ok(bytes < 1 * MIB, `read ${bytes} bytes, its footer`);
});

// All the planner knows of a UserID's or a WatchID's distinct values is the file's row count.
test("a query whose groups the planner cannot count runs, and is stopped if it outgrows its budget", async () => {
  const source = blobSource(await openAsBlob(SAMPLE));
  const { text, stats } = await query("SELECT UserID, COUNT(*) AS c FROM hits GROUP BY UserID ORDER BY c DESC LIMIT 1", source, 64 * MIB);
  assert.equal(JSON.parse(text).rows.length, 1);
  assert.ok(stats.peakMemoryBytes <= 64 * MIB, `held ${stats.peakMemoryBytes} bytes`);
  const by = (keys: string) => query(`SELECT ${keys}, COUNT(*) AS c FROM hits GROUP BY ${keys} ORDER BY c DESC LIMIT 1`, source, 64 * MIB);
  // One's groups fill the half of the budget they may have, the other's rows take all of it first.
  await assert.rejects(by("WatchID, URL"), /was stopped: its groups outgrew their part of its memory budget/);
  await assert.rejects(by("WatchID, URL, Title"), /was stopped: it needs more than its 64 MiB memory budget/);
});

test("a file and its URL give the same answer, read in ranges", async () => {
  const served = await listening(rangeServer([{ prefix: "/", dir: path.dirname(SAMPLE) }]));
  try {
    const sql = "SELECT RegionID, COUNT(*) AS c FROM hits GROUP BY RegionID ORDER BY c DESC LIMIT 3";
    const fromFile = await query(sql, blobSource(await openAsBlob(SAMPLE)));
    const fromUrl = await query(sql, await urlSource(`${served.url}/${path.basename(SAMPLE)}`));
    assert.deepEqual(JSON.parse(fromFile.text).rows, [[229, 235008], [2, 89540], [1, 21015]]);
    assert.equal(fromUrl.text, fromFile.text);
    // The footer and one column's chunks, not the 57 MiB file.
    assert.ok(fromFile.stats.bytesRead < 1 * MIB, `read ${fromFile.stats.bytesRead} bytes`);
    assert.ok(fromFile.stats.peakMemoryBytes > 0);
  } finally {
    await served.close();
  }
});

test("a query runs its subqueries first, and reads its rows late after them", async () => {
  const source = blobSource(await openAsBlob(SAMPLE));
  const listed = "SELECT COUNT(*) FROM hits WHERE UserID IN (SELECT UserID FROM hits WHERE MobilePhoneModel = 'iPhone')";
  assert.deepEqual(JSON.parse((await query(listed, source)).text).rows, [[761]]);
  // A subquery's step, then a late read's pick and its read-back: three graphs in turn.
  const late =
    "SELECT * FROM hits WHERE RegionID IN (SELECT RegionID FROM hits WHERE AdvEngineID = 2) ORDER BY EventTime, WatchID LIMIT 2";
  const rows = JSON.parse((await query(late, source)).text).rows as unknown[][];
  assert.deepEqual(rows.map((row) => row[0]), ["4815089953065450014", "6134708393495211004"]);
});

test("a CTE that groups its rows is a table the query holds in memory", async () => {
  const source = blobSource(await openAsBlob(SAMPLE));
  const sql = "WITH u AS (SELECT UserID, COUNT(*) AS c FROM hits GROUP BY UserID) SELECT COUNT(*), MAX(c) FROM u WHERE c > 1";
  assert.deepEqual(JSON.parse((await query(sql, source)).text).rows, [[34070, 532]]);
});

test("a file joins itself", async () => {
  const source = blobSource(await openAsBlob(SAMPLE));
  const sql =
    "SELECT a.RegionID, COUNT(*) AS n FROM hits a JOIN hits b ON a.UserID = b.UserID WHERE a.AdvEngineID = 2 AND b.IsRefresh = 1 GROUP BY a.RegionID ORDER BY n DESC, a.RegionID LIMIT 3";
  assert.deepEqual(JSON.parse((await query(sql, source)).text).rows, [[229, 36147], [2, 27722], [1, 3902]]);
});

test("each graph that reads a URL asks first, with the bytes it plans to read", async () => {
  const file = blobSource(await openAsBlob(SAMPLE));
  let read = 0;
  const source: QuerySource = {
    size: file.size,
    read: (offset, length) => {
      read += length;
      return file.read(offset, length);
    },
  };
  const footer = (await readParquetFooter(file.read, file.size)).byteLength + 8;
  const asked: { bytes: number; readBefore: number }[] = [];
  const goOn = async (bytes: number) => {
    asked.push({ bytes, readBefore: read });
    return true;
  };
  const planned = () => asked.reduce((sum, { bytes }) => sum + bytes, 0);

  // Two graphs read the file, a subquery's and the query's.
  await queryUrl("SELECT COUNT(*) FROM hits WHERE UserID IN (SELECT UserID FROM hits WHERE MobilePhoneModel = 'iPhone')", source, goOn);
  assert.equal(asked.length, 2);
  assert.equal(asked[0]?.readBefore, footer, "asked before it reads any column");
  assert.equal(read, footer + planned());

  // A CTE's rows are held here: the graph that reads them downloads nothing.
  asked.length = read = 0;
  await queryUrl("WITH u AS (SELECT UserID, COUNT(*) AS c FROM hits GROUP BY UserID) SELECT COUNT(*), MAX(c) FROM u WHERE c > 1", source, goOn);
  assert.equal(asked.length, 1);
  assert.equal(read, footer + planned());

  read = 0;
  await assert.rejects(queryUrl("SELECT MAX(URL) FROM hits", source, async () => false), /was not run: its download was turned down/);
  assert.equal(read, footer);
});

test("a warm query of a URL reads no footer, until its file changes", async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "wcol-footers-"));
  const file = path.join(dir, "t.parquet");
  fs.copyFileSync(path.join(ROOT, "tests/fixtures/duckdb_nulls.parquet"), file);
  const served = await listening(rangeServer([{ prefix: "/", dir }]));
  const footers = footerCache(MIB);
  const reads = async () => (await query("SELECT COUNT(*) FROM hits", await urlSource(`${served.url}/t.parquet`), 1024 * MIB, footers)).stats.reads;
  try {
    const cold = await reads();
    // The footer's two reads, its length and magic and then the footer, are the warm query's saving.
    assert.equal(cold - (await reads()), 2);
    const later = new Date(fs.statSync(file).mtimeMs + 1000);
    fs.utimesSync(file, later, later);
    assert.equal(await reads(), cold, "a file with another ETag is read again");
  } finally {
    await served.close();
    fs.rmSync(dir, { recursive: true });
  }
});

// Node's fetch has no HTTP cache to wait on, so this checks what a browser is asked for.
test("a URL's range reads skip the browser's HTTP cache, which would send them one at a time", async () => {
  const served = await listening(rangeServer([{ prefix: "/", dir: path.dirname(SAMPLE) }]));
  const { fetch } = globalThis;
  const caches: (RequestCache | undefined)[] = [];
  globalThis.fetch = (input, init) => {
    caches.push(init?.cache);
    return fetch(input, init);
  };
  try {
    await (await urlSource(`${served.url}/${path.basename(SAMPLE)}`)).read(0, 4);
  } finally {
    globalThis.fetch = fetch;
    await served.close();
  }
  assert.deepEqual(caches, ["no-store", "no-store"]);
});

test("a URL source says what its server lacks", async () => {
  const bytes = Buffer.from("PAR1 a stand-in for a Parquet file PAR1");
  // Answers every request whole, as a server without range support does.
  const whole = await listening(http.createServer((_request, response) => response.end(bytes)));
  // Answers ranges, but leaves out Content-Range, as a server that does not expose it to
  // another origin looks: the size comes from a HEAD. Asked for no range, it gives the gzipped
  // size, as GitHub Pages does.
  const bare = await listening(
    http.createServer((request, response) => {
      const match = /bytes=(\d+)-(\d+)/.exec(request.headers.range ?? "");
      if (request.method === "HEAD" || !match) {
        response.writeHead(200, { "Content-Length": String(request.headers.range ? bytes.byteLength : bytes.byteLength - 1) }).end();
        return;
      }
      response.writeHead(206).end(bytes.subarray(Number(match[1]), Number(match[2]) + 1));
    }),
  );
  try {
    await assert.rejects(urlSource(`${whole.url}/x.parquet`), /whole file \(200\): its server must answer Range requests with 206/);
    const source = await urlSource(`${bare.url}/x.parquet`);
    assert.equal(source.size, bytes.byteLength);
    assert.deepEqual(Buffer.from(await source.read(5, 4)), bytes.subarray(5, 9));
    await whole.close();
    await assert.rejects(urlSource(`${whole.url}/x.parquet`), /could not fetch .* CORS/);
  } finally {
    await bare.close();
  }
});
