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
import { connect, copiedBytes, fromThread, givenBytes, type Port } from "../src/browser/calls.ts";
import { admit, browserProfile, defaultThreads, planRequestFor } from "../src/browser/profile.ts";
import { runBrowserQuery } from "../src/browser/query.ts";
import { movedSink, runThread, type ThreadMethods } from "../src/browser/thread.ts";
import { canRunThreads, type OpenThread } from "../src/browser/threads.ts";
import { classOf, isSecondary, WcolError } from "../src/runtime/error-class.ts";
import { createBoundedBytePipe } from "../src/runtime/host/ports/rpc.ts";
import { hasPrivateStorage, openSpillFile, querySpill } from "../src/browser/spill.ts";
import { blobSource, footerCache, urlSource } from "../src/browser/source.ts";
import type { QuerySource } from "../src/runtime/coordinator/job-flow.ts";
import { planJob, readParquetFooter } from "../src/runtime/coordinator/plan-dispatch.ts";
import { instantiateCoordinatorWasm } from "../src/runtime/host/wasm-node.ts";
import { ROOT } from "../scripts/harness.ts";
import { rangeServer } from "../scripts/serve-browser.ts";
import { openNodeSpillFile } from "./helpers/spill-file.ts";
import { planTasks } from "./helpers/planned-tasks.ts";
import { coordinatorModule, openNodeThread, startNodeThreads } from "./helpers/threads.ts";

const SAMPLE = path.join(ROOT, "data/hits_subset_500k.parquet");
const MIB = 1024 * 1024;
const yieldNow = () => new Promise<void>((resolve) => setImmediate(resolve));

async function listening(server: http.Server): Promise<{ url: string; close: () => Promise<void> }> {
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const { port } = server.address() as AddressInfo;
  return { url: `http://127.0.0.1:${port}`, close: () => new Promise((resolve) => server.close(() => resolve())) };
}

const HOST = { wasm: instantiateCoordinatorWasm, footer: footerCache(0), yieldNow, openSpill: openNodeSpillFile };

function query(sql: string, source: QuerySource, memoryBytes = 1024 * MIB, footers = footerCache(0)) {
  return runBrowserQuery({ ...HOST, limits: { memoryBytes }, request: { sql, table: "hits", location: { kind: "file", name: "hits.parquet" } }, source, footer: footers });
}

function queryOnThreads(threads: number, sql: string, source: QuerySource, memoryBytes = 1024 * MIB, start = () => startNodeThreads(threads)) {
  const request = { sql, table: "hits", location: { kind: "file", name: "hits.parquet" } } as const;
  return runBrowserQuery({ ...HOST, limits: { memoryBytes }, request, source, threads: { count: threads, start } });
}

/** `sql` over `source` at a URL, `confirm` asked before each graph reads it. */
function queryUrl(sql: string, source: QuerySource, confirm: (bytes: number) => Promise<boolean>) {
  const request = { sql, table: "hits", location: { kind: "url", url: "http://example.invalid/hits.parquet" } } as const;
  return runBrowserQuery({ ...HOST, request, source, confirmDownload: confirm });
}

test("a browser budget is 64 MiB to 4 GiB", () => {
  assert.equal(browserProfile().memoryBytes, 1024 * MIB);
  assert.throws(() => browserProfile({ memoryBytes: 32 * MIB }), /64 MiB to 4096 MiB/);
  assert.throws(() => browserProfile({ memoryBytes: 5 * 1024 * MIB }), /64 MiB to 4096 MiB/);
});

test("a query gets a thread for each core and 256 MiB, up to four, in powers of two", () => {
  const cases: [cores: number, mib: number | undefined, threads: number][] = [
    [1, undefined, 1], [2, undefined, 2], [3, undefined, 2], [16, undefined, 4], [16, 4096, 4], [16, 512, 2], [16, 511, 1], [16, 64, 1],
  ];
  for (const [cores, mib, threads] of cases) assert.equal(defaultThreads(cores, mib && mib * MIB), threads, `${cores} cores, ${mib} MiB`);
  assert.throws(() => browserProfile({ threads: 9 }), /threads must be 1 to 8, not 9/);
  assert.equal(defaultThreads(undefined), 1, "a browser that does not say its cores");
});

test("a host with no workers of its own runs no threads", () => {
  // Node gives a stream away, but has no global `Worker`.
  assert.equal(canRunThreads(), false);
});

test("a thread gives away what its sink wrote, and its reads only bytes nothing else holds", () => {
  const table = Uint8Array.of(1, 2, 3, 4);
  const sent = movedSink({ kind: "bytes", bytes: table });
  assert.deepEqual(sent.transfer, [table.buffer]);
  structuredClone(sent.value, { transfer: sent.transfer });
  assert.equal(table.byteLength, 0, "no copy stays with the thread");

  const kept = Uint8Array.of(1, 2, 3, 4);
  const copy = copiedBytes(kept.subarray(0, 4));
  structuredClone(copy.value, { transfer: copy.transfer });
  assert.deepEqual([...kept], [1, 2, 3, 4]);
  assert.deepEqual(givenBytes(kept).transfer, [kept.buffer]);
});

test("a thread's read through the query worker leaves a source the bytes it keeps", async () => {
  const file = blobSource(await openAsBlob(SAMPLE));
  const sql = "SELECT RegionID, COUNT(*) FROM hits GROUP BY RegionID ORDER BY COUNT(*) DESC, RegionID LIMIT 10";
  const reads: Uint8Array[] = [];
  const keeping: QuerySource = {
    size: file.size,
    read: async (offset, length) => {
      const bytes = await file.read(offset, length);
      reads.push(bytes);
      return bytes;
    },
  };
  const one = await queryOnThreads(2, sql, keeping);
  assert.ok(reads.length > 2, `${reads.length} reads`);
  assert.ok(reads.every((bytes) => bytes.byteLength > 0), "a read's bytes were given away");
  reads.length = 0;
  assert.equal((await queryOnThreads(2, sql, { ...keeping, fresh: true })).text, one.text);
  assert.ok(reads.some((bytes) => bytes.byteLength === 0), "fresh bytes are given, not copied");
});

test("a thread lets go of a graph that has run, and its failures keep their class", async () => {
  const { port1, port2 } = new MessageChannel();
  runThread(port1 as unknown as Port, openNodeSpillFile, yieldNow);
  const thread = connect<ThreadMethods>(port2 as unknown as Port, {});
  port1.start();
  port2.start();
  try {
    await thread("begin", { module: await coordinatorModule(), memory: { rowMemoryBytes: MIB, budgetShare: 1 } });
    const noTask = (error: unknown) => error instanceof Error && error.message === "the thread has no task 7" && classOf(error) === "bug";
    await assert.rejects(thread("seal", 7), noTask);
    await thread("release", undefined);
    await assert.rejects(thread("seal", 7), /the thread has no graph/);
  } finally {
    port1.close();
    port2.close();
  }
});

test("an edge its sender's thread cut fails its task with a failure that only follows another", async (t) => {
  const planned = await planTasks(t, { columns: "i::BIGINT AS k", scans: 2, scanRows: 2048, sql: "SELECT k FROM t" });
  const { port1, port2 } = new MessageChannel();
  // This test is thread 1: it holds the other end of thread 0's port to it.
  const between = new MessageChannel();
  runThread(port1 as unknown as Port, openNodeSpillFile, yieldNow);
  const thread = connect<ThreadMethods>(port2 as unknown as Port, { memory: async () => ({ value: undefined, transfer: [] }) });
  const peer = connect<{ accept(edge: { taskId: number; input: number; stream: ReadableStream<Uint8Array> }): Promise<{ value: undefined; transfer: Transferable[] }> }>(
    between.port2 as unknown as Port,
    {},
  );
  for (const port of [port1, port2, between.port2]) port.start();
  try {
    await thread("connect", { ports: [null, between.port1] }, [between.port1]);
    await thread("begin", { module: await coordinatorModule(), memory: { rowMemoryBytes: MIB, budgetShare: 1 } });
    const { id: taskId, slot, kind, program } = planned.root;
    await thread("prepare", { task: { taskId, slot, kind, program }, inputs: 2, output: { kind: "sink" } });
    // As a scan here whose write met a pipe its consumer had closed: `createScanEdges` then cuts
    // its other pipes with that failure, and this one's readable is on thread 0.
    const met = createBoundedBytePipe({ maxBufferedBytes: 8, owner: "task-0-p0" });
    await met.readable.cancel(new Error("its reducer went away"));
    const closed = await met.writable.getWriter().write(new Uint8Array(1)).then(() => undefined, (error: unknown) => error);
    assert.ok(isSecondary(closed));
    const cut = createBoundedBytePipe({ maxBufferedBytes: 8, owner: "task-0-p1" });
    cut.abort(closed);
    await peer("accept", { taskId, input: 0, stream: cut.readable }, [cut.readable]);
    await assert.rejects(thread("ended", taskId), (error: unknown) => {
      assert.match(String(error), /write to closed bounded pipe \(cancel: its reducer went away\) \[task-0-p0\]/);
      assert.equal(classOf(error), "retryable");
      assert.ok(isSecondary(error), "the copy of the failure that crossed with the stream has no mark: the edge gives it one");
      return true;
    });
  } finally {
    for (const port of [port1, port2, between.port2]) port.close();
  }
});

test("a task's output its thread cut reaches the finalizer as a failure that only follows another", async (t) => {
  const planned = await planTasks(t, { columns: "i::BIGINT AS k", scans: 2, scanRows: 2048, sql: "SELECT k FROM t" });
  const threads = await startNodeThreads(1);
  try {
    const { remote } = await threads.graph({ read: async () => ({ bytes: new Uint8Array(), fresh: true }), nextUnit: () => null, memory: () => undefined }, { rowMemoryBytes: MIB, budgetShare: 1 });
    const { id: taskId, slot, kind, program } = planned.root;
    let body: ReadableStream<Uint8Array> | undefined;
    const task = await remote.prepareTask({ taskId, slot, kind, program }, 2, { kind: "stream", attach: (stream) => (body = stream) });
    // As the runner stops a reducer whose scan met a closed pipe: the thread cuts the task's
    // output with that failure, and the finalizer reads it here.
    const met = createBoundedBytePipe({ maxBufferedBytes: 8, owner: "task-0-p0" });
    await met.readable.cancel(new Error("its reducer went away"));
    const closed = await met.writable.getWriter().write(new Uint8Array(1)).then(() => undefined, (error: unknown) => error);
    await task.abort(closed);
    assert.ok(body);
    await assert.rejects(body.getReader().read(), (error: unknown) => {
      assert.match(String(error), /write to closed bounded pipe/);
      assert.equal(classOf(error), "retryable");
      assert.ok(isSecondary(error), "the copy that crossed with the stream has no mark");
      return true;
    });
  } finally {
    threads.stop();
  }
});

test("a query on threads reports its sender's failure with its class, not the one its edges carry", async () => {
  const source = blobSource(await openAsBlob(SAMPLE));
  let reads = 0;
  const unreadable: QuerySource = {
    ...source,
    read: async (offset, length) => {
      if ((reads += 1) > 6) throw new WcolError("bad_input", "the file is not Parquet after all");
      return source.read(offset, length);
    },
  };
  // What reads an edge its sender cut with that failure: one that only follows it.
  const edge = new ReadableStream<Uint8Array>({ start: (controller) => controller.error(new WcolError("bad_input", "the file is not Parquet after all")) });
  await assert.rejects(fromThread(edge).getReader().read(), (error: unknown) => isSecondary(error) && classOf(error) === "retryable");
  const grouped = "SELECT WatchID, URL, Title, COUNT(*) AS c FROM hits GROUP BY WatchID, URL, Title ORDER BY c DESC LIMIT 1";
  await assert.rejects(queryOnThreads(2, grouped, unreadable), (error: unknown) => {
    assert.match(String(error), /the file is not Parquet after all/);
    assert.equal(classOf(error), "bad_input");
    return true;
  });
});

test("threads hold nothing of a step's graph once it has run", async () => {
  const source = blobSource(await openAsBlob(SAMPLE));
  const sql = "WITH a AS (SELECT UserID, COUNT(*) AS c FROM hits GROUP BY UserID) SELECT c, COUNT(*) AS n FROM a GROUP BY c ORDER BY n DESC, c LIMIT 5";
  let [graphs, held, heldAsNextBegan] = [0, 0, 0];
  const start = async () => {
    const threads = await startNodeThreads(2);
    return {
      ...threads,
      graph: async (...args: Parameters<typeof threads.graph>) => {
        heldAsNextBegan += held;
        const graph = await threads.graph(...args);
        graphs += 1;
        held += 1;
        return { ...graph, release: () => graph.release().then(() => void (held -= 1)) };
      },
    };
  };
  assert.equal((await queryOnThreads(2, sql, source, undefined, start)).text, (await query(sql, source)).text);
  assert.ok(graphs >= 1, `${graphs} graphs on threads`);
  assert.deepEqual([held, heldAsNextBegan], [0, 0]);
});

test("threads give the answers one gives", async () => {
  const source = blobSource(await openAsBlob(SAMPLE));
  for (const sql of [
    "SELECT COUNT(*) FROM hits",
    "SELECT SUM(ResolutionWidth), MIN(URL) FROM hits WHERE AdvEngineID <> 0",
    "SELECT RegionID, COUNT(DISTINCT UserID) AS u FROM hits GROUP BY RegionID ORDER BY u DESC, RegionID LIMIT 10",
    "SELECT RegionID, COUNT(*) AS c, SUM(Age), COUNT(DISTINCT UserID), COUNT(DISTINCT URL) FROM hits GROUP BY RegionID ORDER BY c DESC, RegionID LIMIT 10",
    "SELECT URL, COUNT(*) AS c FROM hits WHERE RegionID = -1 GROUP BY URL",
    "SELECT * FROM hits WHERE URL LIKE '%google%' ORDER BY EventTime, WatchID LIMIT 10",
    "SELECT COUNT(*), SUM(LENGTH(a.Title)), MAX(b.URL) FROM hits a JOIN hits b ON a.WatchID = b.WatchID",
    "WITH a AS (SELECT UserID, COUNT(*) AS c FROM hits GROUP BY UserID) SELECT c, COUNT(*) AS n FROM a GROUP BY c ORDER BY n DESC, c LIMIT 5",
    "SELECT UserID, WatchID, ROW_NUMBER() OVER (PARTITION BY UserID ORDER BY WatchID) AS r FROM hits ORDER BY r DESC, UserID, WatchID LIMIT 5",
    "WITH r (id, name) AS (VALUES (229, 'one'), (2, 'two')) SELECT r.name, COUNT(*) AS c FROM hits JOIN r ON RegionID = r.id GROUP BY r.name ORDER BY r.name",
  ]) {
    const one = await query(sql, source);
    for (const threads of [2, 3]) assert.equal((await queryOnThreads(threads, sql, source)).text, one.text, `${threads} threads: ${sql}`);
  }
});

test("an INTERVAL moves dates, and STRFTIME writes them, as DuckDB does", async () => {
  const source = blobSource(await openAsBlob(path.join(ROOT, "tests/fixtures/features/days.parquet")));
  const { text } = await query("SELECT EventDate + INTERVAL '1 month 2 hours' AS due, STRFTIME(EventDate, '%a %d %b %Y') AS day FROM hits WHERE UserID = -9181512033394222426", source);
  assert.deepEqual((JSON.parse(text) as { rows: unknown[][] }).rows, [["2013-07-20 02:00:00", "Thu 20 Jun 2013"]]);
});

test("SQRT, LN, POWER, SPLIT_PART and TRY_CAST give what DuckDB gives", async () => {
  const source = blobSource(await openAsBlob(SAMPLE));
  const { text } = await query("SELECT ROUND(SUM(SQRT(ResolutionWidth)), 3), ROUND(MAX(LN(ResolutionWidth + 1)), 6), SUM(POWER(Age, 2)), MAX(SPLIT_PART(URL, '/', 3)), COUNT(TRY_CAST(UserID / 1000000000 AS INTEGER)) FROM hits", source);
  assert.deepEqual((JSON.parse(text) as { rows: unknown[][] }).rows, [[19861769.534, 8.796036, 619117113, "wildberries.ru", 264550]]);
});

test("threads read a file themselves, and count what they read", async () => {
  // In memory: Node does not clone a blob of a file on disk.
  const file = new Blob([fs.readFileSync(SAMPLE)]);
  const sql = "SELECT RegionID, COUNT(*) FROM hits GROUP BY RegionID ORDER BY COUNT(*) DESC, RegionID LIMIT 10";
  const one = await query(sql, blobSource(file));
  let footerReads = 0;
  const footerOnly: QuerySource = { ...blobSource(file), read: async (offset, length) => {
    if (offset < file.size / 2) throw new Error("a scan read through the query worker");
    footerReads += 1;
    return blobSource(file).read(offset, length);
  } };
  const two = await queryOnThreads(2, sql, footerOnly, undefined, () => startNodeThreads(2, undefined, file));
  assert.equal(two.text, one.text);
  assert.ok(two.stats.reads > footerReads);
  assert.equal(two.stats.bytesRead, one.stats.bytesRead);
});

test("threads spill within their budget, and answer as one that has room", async () => {
  const source = blobSource(await openAsBlob(SAMPLE));
  const sql = "SELECT WatchID, URL, COUNT(*) AS c FROM hits GROUP BY WatchID, URL ORDER BY c DESC, WatchID LIMIT 20";
  const tight = await queryOnThreads(2, sql, source, 128 * MIB);
  assert.equal(tight.text, (await query(sql, source)).text);
  assert.ok(tight.stats.spilledBytes > 1 * MIB, `spilled ${tight.stats.spilledBytes} bytes`);
  assert.ok(tight.stats.peakMemoryBytes <= 128 * MIB, `held ${tight.stats.peakMemoryBytes} bytes`);
});

test("a table a step writes on threads counts in the query's memory", async () => {
  const source = blobSource(await openAsBlob(SAMPLE));
  const table = (columns: string) => `WITH a AS (SELECT ${columns}, COUNT(*) AS c FROM hits GROUP BY ${columns}) SELECT SUM(x.c) FROM a x JOIN a y ON x.WatchID = y.WatchID`;
  const [wide, narrow] = [await queryOnThreads(2, table("WatchID, URL"), source), await queryOnThreads(2, table("WatchID"), source)];
  assert.equal(wide.text, narrow.text);
  assert.ok(wide.stats.peakMemoryBytes > narrow.stats.peakMemoryBytes + 10 * MIB, `${wide.stats.peakMemoryBytes} and ${narrow.stats.peakMemoryBytes} bytes`);
});

test("a query on threads that fails stops them, and says why", async () => {
  const source = blobSource(await openAsBlob(SAMPLE));
  let ended = 0;
  const start = async () => {
    const threads = await startNodeThreads(2);
    return {
      ...threads,
      stop: () => {
        threads.stop();
        ended += 1;
      },
    };
  };
  const grouped = "SELECT WatchID, URL, Title, COUNT(*) AS c FROM hits GROUP BY WatchID, URL, Title ORDER BY c DESC LIMIT 1";
  const overBudget = (error: unknown) => error instanceof Error && /needs more than its 64 MiB memory budget/.test(error.message) && classOf(error) === "refused";
  await assert.rejects(queryOnThreads(2, grouped, source, 64 * MIB, start), overBudget);
  assert.equal(ended, 1);
  let reads = 0;
  const failing: QuerySource = {
    ...source,
    read: async (offset, length) => {
      if ((reads += 1) > 6) throw new Error("the disk went away");
      return source.read(offset, length);
    },
  };
  await assert.rejects(queryOnThreads(2, grouped, failing, undefined, start), /the disk went away/);
  assert.equal(ended, 2);
});

test("a query that fails does not wait on a thread that answers nothing", { timeout: 60_000 }, async () => {
  const source = blobSource(await openAsBlob(SAMPLE));
  // As one deep in a Wasm call: it is never told to end, so never says it has.
  const deaf: OpenThread = (failed) => {
    const worker = openNodeThread(failed);
    return {
      ...worker,
      postMessage: (message, transfer) => {
        if ((message as { method?: string }).method !== "end") worker.postMessage(message, transfer);
      },
    };
  };
  let reads = 0;
  const failing: QuerySource = {
    ...source,
    read: async (offset, length) => {
      if ((reads += 1) > 6) throw new Error("the disk went away");
      return source.read(offset, length);
    },
  };
  const grouped = "SELECT WatchID, URL, Title, COUNT(*) AS c FROM hits GROUP BY WatchID, URL, Title ORDER BY c DESC LIMIT 1";
  await assert.rejects(queryOnThreads(2, grouped, failing, undefined, () => startNodeThreads(2, deaf)), /the disk went away/);
});

test("a thread that does not start fails the query", async () => {
  const source = blobSource(await openAsBlob(SAMPLE));
  let stopped = 0;
  const start = () =>
    startNodeThreads(2, (failed) => {
      setImmediate(() => failed(new Error("it did not load")));
      return { postMessage: () => undefined, addEventListener: () => undefined, terminate: () => void (stopped += 1) };
    });
  await assert.rejects(queryOnThreads(2, "SELECT RegionID, COUNT(*) FROM hits GROUP BY RegionID", source, undefined, start), /it did not load/);
  assert.equal(stopped, 2);
});

test("the browser refuses Parquet output before it runs", async () => {
  const source = blobSource(await openAsBlob(SAMPLE));
  const request = planRequestFor(browserProfile(), "SELECT RegionID FROM hits", "hits", { kind: "file", name: "hits.parquet" }, 0);
  const body = { ...JSON.parse(request.body), output: { format: "parquet", bucket: "out", prefix: "x/" } };
  const footer = await readParquetFooter(source.read, source.size);
  const plan = planJob(await instantiateCoordinatorWasm(), { ...request, body: JSON.stringify(body), footers: [{ fileSize: source.size, footer }] });
  assert.throws(() => admit(plan), /Parquet output does not run in the browser/);
});

test("a query whose groups outgrow their memory spills them, and answers as one that has room", async () => {
  const source = blobSource(await openAsBlob(SAMPLE));
  for (const keys of ["OS, UserAgent, AdvEngineID", "WatchID, URL"]) {
    const sql = `SELECT ${keys}, COUNT(*) AS c FROM hits GROUP BY ${keys} ORDER BY c DESC, ${keys} LIMIT 20`;
    const [tight, roomy] = [await query(sql, source, 64 * MIB), await query(sql, source)];
    assert.equal(tight.text, roomy.text, keys);
    assert.ok(tight.stats.peakMemoryBytes <= 64 * MIB, `held ${tight.stats.peakMemoryBytes} bytes`);
    assert.equal(roomy.stats.spilledBytes, 0, keys);
    if (keys === "WatchID, URL") assert.ok(tight.stats.spilledBytes > 1 * MIB, `spilled ${tight.stats.spilledBytes} bytes`);
  }
});

test("distinct counts of several columns share the memory of one", async () => {
  const source = blobSource(await openAsBlob(SAMPLE));
  const sql = "SELECT URL, COUNT(DISTINCT WatchID) AS w, COUNT(DISTINCT UserID) AS u FROM hits GROUP BY URL ORDER BY w DESC, URL LIMIT 10";
  const [tight, roomy] = [await query(sql, source, 128 * MIB), await query(sql, source)];
  assert.equal(tight.text, roomy.text);
  assert.ok(tight.stats.peakMemoryBytes <= 128 * MIB, `held ${tight.stats.peakMemoryBytes} bytes`);
});

test("a join beside a distinct count keeps the memory its rows have alone", async () => {
  const source = blobSource(await openAsBlob(SAMPLE));
  const sql = "SELECT p.RegionID, COUNT(*) AS n, COUNT(DISTINCT q.UserID) AS u FROM hits p JOIN hits q ON p.WatchID = q.WatchID GROUP BY p.RegionID ORDER BY n DESC, u DESC, p.RegionID LIMIT 10";
  const { stats } = await queryOnThreads(4, sql, source, 512 * MIB);
  assert.equal(stats.spilledBytes, 0);
});

test("distinct counts that fit in the budget run where nothing can be spilled, though one group has most of them", async () => {
  const source = blobSource(await openAsBlob(SAMPLE));
  const sql = "SELECT SearchPhrase, COUNT(DISTINCT WatchID) AS w, COUNT(DISTINCT URL), COUNT(DISTINCT Title) FROM hits GROUP BY SearchPhrase ORDER BY w DESC, SearchPhrase LIMIT 10";
  const request = { sql, table: "hits", location: { kind: "file", name: "hits.parquet" } } as const;
  const threads = { count: 4, start: () => startNodeThreads(4) };
  const { text, stats } = await runBrowserQuery({ ...HOST, request, source, threads, openSpill: null });
  assert.equal(text, (await query(sql, source)).text);
  assert.equal(stats.spilledBytes, 0);
});

test("a join whose rows outgrow their memory spills them, and answers as one that has room", async () => {
  const source = blobSource(await openAsBlob(SAMPLE));
  const sql = "SELECT COUNT(*), SUM(LENGTH(a.Title)), MAX(b.URL) FROM hits a JOIN hits b ON a.WatchID = b.WatchID";
  const [tight, roomy] = [await query(sql, source, 224 * MIB), await query(sql, source)];
  assert.equal(tight.text, roomy.text);
  assert.ok(tight.stats.spilledBytes > 1 * MIB, `spilled ${tight.stats.spilledBytes} bytes`);
  assert.equal(roomy.stats.spilledBytes, 0);
});

test("a query that outgrows its budget for all it spills is stopped, and its spill file deleted", async () => {
  const source = blobSource(await openAsBlob(SAMPLE));
  let open = 0;
  const openSpill = async () => {
    const file = await openNodeSpillFile();
    open += 1;
    return { ...file, remove: () => file.remove().then(() => void (open -= 1)) };
  };
  const sql = "SELECT WatchID, URL, Title, COUNT(*) AS c FROM hits GROUP BY WatchID, URL, Title ORDER BY c DESC LIMIT 1";
  const request = { sql, table: "hits", location: { kind: "file", name: "hits.parquet" } } as const;
  const run = runBrowserQuery({ ...HOST, limits: { memoryBytes: 64 * MIB }, request, source, openSpill });
  await assert.rejects(run, /was stopped: it needs more than its 64 MiB memory budget/);
  assert.equal(open, 0);
});

test("a query that cannot open a spill file fails with why, of groups and of a join's rows", async () => {
  const source = blobSource(await openAsBlob(SAMPLE));
  const broken = async () => {
    throw new Error("the disk is full");
  };
  const cases: [sql: string, memoryBytes: number][] = [
    ["SELECT WatchID, URL, COUNT(*) AS c FROM hits GROUP BY WatchID, URL ORDER BY c DESC LIMIT 1", 64 * MIB],
    ["SELECT COUNT(*), SUM(LENGTH(a.Title)), MAX(b.URL) FROM hits a JOIN hits b ON a.WatchID = b.WatchID", 224 * MIB],
  ];
  for (const [sql, memoryBytes] of cases) {
    const request = { sql, table: "hits", location: { kind: "file", name: "hits.parquet" } } as const;
    const run = (openSpill: (() => Promise<never>) | null) => runBrowserQuery({ ...HOST, limits: { memoryBytes }, request, source, openSpill });
    await assert.rejects(run(broken), /the disk is full/, sql);
    await assert.rejects(run(null), (error) => /needs more than its memory, and this page has no private storage/.test(String(error)) && classOf(error) === "refused", sql);
  }
});

test("private storage is what a spill file opens in", async (t) => {
  const files = new Set<string>();
  const directory = (createSyncAccessHandle: () => Promise<object>) => ({
    getDirectoryHandle: async () => directory(createSyncAccessHandle),
    getFileHandle: async (name: string) => {
      files.add(name);
      return { createSyncAccessHandle };
    },
    removeEntry: async (name: string) => void files.delete(name),
  });
  const refuses = async () => {
    throw new Error("no access handle here");
  };
  const pages: [what: string, storage: object, has: boolean][] = [
    ["no storage", {}, false],
    ["a directory refused", { getDirectory: refuses }, false],
    ["a directory whose files do not open", { getDirectory: async () => directory(refuses) }, false],
    ["one whose files open", { getDirectory: async () => directory(async () => ({ close() {} })) }, true],
  ];
  const own = Object.getOwnPropertyDescriptor(globalThis, "navigator");
  t.after(() => own && Object.defineProperty(globalThis, "navigator", own));
  for (const [what, storage, has] of pages) {
    const locks = { request: async (_name: string, held: () => Promise<unknown>) => held() };
    Object.defineProperty(globalThis, "navigator", { value: { storage, locks }, configurable: true });
    assert.equal(await hasPrivateStorage(), has, what);
    assert.equal(files.size, 0, `${what} is left a file`);
    // A thread opens its own, and is told why it cannot.
    if (!has) await assert.rejects(openSpillFile(), (error) => /no private storage/.test(String(error)) && classOf(error) === "refused", what);
  }
});

test("a spill run is read back across the parts it was written in, beside another's", async () => {
  const spill = querySpill(openNodeSpillFile);
  try {
    const [first, other] = [await spill.bucket.createMultipartUpload("a"), await spill.bucket.createMultipartUpload("b")];
    const parts = [await first.uploadPart(1, Uint8Array.of(1, 2, 3))];
    await other.uploadPart(1, Uint8Array.of(9, 9));
    parts.push(await first.uploadPart(2, Uint8Array.of(4, 5, 6)));
    await first.complete(parts);
    const got = async (offset: number, length: number) => [...new Uint8Array(await (await spill.bucket.get("a", { range: { offset, length } }))!.arrayBuffer())];
    assert.deepEqual(await got(0, 6), [1, 2, 3, 4, 5, 6]);
    assert.deepEqual(await got(2, 2), [3, 4]);
    assert.deepEqual(await got(4, 2), [5, 6]);
    assert.equal(await spill.bucket.get("b", { range: { offset: 0, length: 1 } }), null, "a run whose upload did not complete");
    assert.equal(spill.bytesWritten(), 8);
  } finally {
    await spill.end();
  }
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

/** One file served in ranges, with only the headers given: a browser hides those that are not exposed. */
function replaceable(first: { text: string; headers?: Record<string, string>; sized?: boolean }) {
  let file = first;
  const server = http.createServer((request, response) => {
    const bytes = Buffer.from(file.text);
    const [, start, end] = (/bytes=(\d+)-(\d*)/.exec(request.headers.range ?? "") ?? []).map(Number);
    if (start === undefined || start >= bytes.byteLength) {
      response.writeHead(416).end();
      return;
    }
    if (request.method === "HEAD") {
      response.writeHead(206, { ...file.headers, "Content-Length": String(bytes.byteLength) }).end();
      return;
    }
    const range = file.sized === false ? undefined : { "Content-Range": `bytes ${start}-${end}/${bytes.byteLength}` };
    response.writeHead(206, { ...file.headers, ...range }).end(bytes.subarray(start, (end ?? start) + 1));
  });
  return { server, replace: (next: typeof first) => void (file = next) };
}

test("a read of a file replaced since it was opened fails, by what its server exposes", async () => {
  const etag = (tag: string) => ({ headers: { ETag: tag } });
  const [noon, later] = ["Sun, 27 Dec 2026 12:00:00 GMT", "Sun, 27 Dec 2026 12:00:01 GMT"];
  const modified = (at: string, tag?: string) => ({ headers: { "Last-Modified": at, ...(tag && { ETag: tag }) } });
  const old = "the old file";
  type File = Parameters<typeof replaceable>[0];
  const cases: { what: string; opened: File; now: File; changed: boolean }[] = [
    { what: "another ETag, of the same size", opened: { text: old, ...etag('"1"') }, now: { text: "the new file", ...etag('"2"') }, changed: true },
    { what: "another ETag, and no size", opened: { text: old, sized: false, ...etag('"1"') }, now: { text: "the new file", sized: false, ...etag('"2"') }, changed: true },
    { what: "a weak ETag, as a file just written may have", opened: { text: old, ...etag('"1"') }, now: { text: "the new file", ...etag('W/"1"') }, changed: true },
    { what: "another size, and no ETag", opened: { text: old }, now: { text: "the new, longer file" }, changed: true },
    { what: "a shorter file, and neither", opened: { text: old, sized: false }, now: { text: "new", sized: false }, changed: true },
    { what: "another Last-Modified, of the same size, and no ETag", opened: { text: old, ...modified(noon) }, now: { text: "the new file", ...modified(later) }, changed: true },
    { what: "another Last-Modified, and a weak ETag", opened: { text: old, ...modified(noon, 'W/"1"') }, now: { text: "the new file", ...modified(later, 'W/"1"') }, changed: true },
    { what: "a Last-Modified no longer sent", opened: { text: old, ...modified(noon) }, now: { text: "the new file" }, changed: true },
    { what: "one Last-Modified, and an ETag no longer weak", opened: { text: old, ...modified(noon, 'W/"1"') }, now: { text: old, ...modified(noon, '"1"') }, changed: false },
    { what: "another Last-Modified under one strong ETag, as another machine may send", opened: { text: old, ...modified(noon, '"1"') }, now: { text: old, ...modified(later, '"1"') }, changed: false },
    { what: "the same file", opened: { text: old, ...etag('"1"') }, now: { text: old, ...etag('"1"') }, changed: false },
    { what: "a weak ETag throughout, which says nothing", opened: { text: old, ...etag('W/"1"') }, now: { text: old, ...etag('W/"2"') }, changed: false },
  ];
  for (const { what, opened, now, changed } of cases) {
    const { server, replace } = replaceable(opened);
    const served = await listening(server);
    try {
      const source = await urlSource(`${served.url}/t.parquet`);
      assert.equal(String.fromCharCode(...(await source.read(4, 3))), "old", what);
      replace(now);
      const read = source.read(4, 3);
      if (changed) await assert.rejects(read, (error) => /changed while the query read it/.test(String(error)) && classOf(error) === "retryable", what);
      else assert.equal(String.fromCharCode(...(await read)), "old", what);
    } finally {
      await served.close();
    }
  }
});

test("a query whose URL's file is replaced before it reads the columns fails, and asked again reads the new one", async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "wcol-replaced-"));
  const file = path.join(dir, "t.parquet");
  fs.copyFileSync(path.join(ROOT, "tests/fixtures/duckdb_nulls.parquet"), file);
  const served = await listening(rangeServer([{ prefix: "/", dir }]));
  const url = `${served.url}/t.parquet`;
  const sql = "SELECT COUNT(DISTINCT d) FROM hits";
  // Asked between the footer and the first column.
  const replace = async () => {
    const later = new Date(fs.statSync(file).mtimeMs + 1000);
    fs.utimesSync(file, later, later);
    return true;
  };
  try {
    await assert.rejects(queryUrl(sql, await urlSource(url), replace), (error) => /changed while the query read it/.test(String(error)) && classOf(error) === "retryable");
    assert.equal(JSON.parse((await queryUrl(sql, await urlSource(url), async () => true)).text).rows.length, 1);
  } finally {
    await served.close();
    fs.rmSync(dir, { recursive: true });
  }
});

test("only a strong ETag names a version that a footer is kept by", async () => {
  const named = async (headers: Record<string, string>) => {
    const served = await listening(replaceable({ text: "a file", headers }).server);
    try {
      return (await urlSource(`${served.url}/t.parquet`)).version !== undefined;
    } finally {
      await served.close();
    }
  };
  const modified = { "Last-Modified": "Sun, 27 Dec 2026 12:00:00 GMT" };
  assert.deepEqual([await named({ ...modified, ETag: '"1"' }), await named({ ...modified, ETag: 'W/"1"' }), await named(modified), await named({})], [true, false, false, false]);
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
