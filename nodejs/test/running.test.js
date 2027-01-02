// A query as something that runs: what it holds, and when it lets go.

import assert from 'node:assert/strict';
import { execFile } from 'node:child_process';
import { writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { setImmediate as soon, setTimeout as sleep } from 'node:timers/promises';
import { promisify } from 'node:util';
import { Worker } from 'node:worker_threads';
import { query, WcolError } from '../index.js';
import { addon } from '../native.js';
import { HITS, TINY } from './files.js';
import { collect, held, parquetFiles, threads, within } from './process.js';

const hits = HITS;
const MIB = 2 ** 20;
/** Twice the sample, of which every row takes a while. */
const LONG = 'SELECT WatchID, URL, Title, Referer FROM hits';
const long = (options) => query({ hits: [HITS, HITS] }, LONG, { threads: 4, ...options });

/** As many rows, made faster than they are read: the next batch is there before the last is done. */
const quick = (options) =>
  query({ hits: [HITS, HITS] }, 'SELECT WatchID, RegionID FROM hits', { threads: 4, ...options });
/** Keep JavaScript's thread for `ms`, as a reader that computes does. */
const compute = (ms) => {
  const until = performance.now() + ms;
  while (performance.now() < until);
};

/** Whether nothing of a query is left: neither its threads nor its files. */
async function assertQuiet(before) {
  assert.ok(await within(5, () => threads() <= before), `${threads()} threads, ${before} before`);
  assert.ok(await within(5, () => (parquetFiles() ?? 0) === 0));
}

// The first query makes what Node.js keeps, such as its own threads.
await query({ t: TINY }, 'SELECT id FROM t').all();
const idle = threads();

// A new thread often gets the number of the one that ended last, which crashed mimalloc 3.3.
test('a Worker that ends may be the first to load the package', async () => {
  const load = `import(${JSON.stringify(new URL('../index.js', import.meta.url))})`;
  const rows = `query({ t: ${JSON.stringify(TINY)} }, 'SELECT id FROM t').all()`;
  const ask = `${load}.then(async ({ query }) => console.log((await ${rows}).length))`;
  const program = `
    import { once } from 'node:events';
    import { Worker } from 'node:worker_threads';
    for (let n = 0; n < 6; n++) await once(new Worker(${JSON.stringify(ask)}, { eval: true }), 'exit');`;
  const flags = ['--input-type=module', '-e', program];
  const { stdout } = await promisify(execFile)(process.execPath, flags);
  assert.deepEqual(stdout.trim().split('\n'), Array(6).fill('8'));
});

test('a query nobody reads runs nothing', async () => {
  const unread = [query({ t: 'no such file' }, 'not SQL')];
  for (let n = 0; n < 1000; n++) unread.push(query({ hits }, LONG));
  await sleep(50);
  assert.ok(threads() <= idle);
  assert.equal(parquetFiles() ?? 0, 0);
  assert.equal(unread.length, 1001);
});

test('an answer larger than the memory waits for a slow reader', async () => {
  await collect();
  const [before, memory] = [process.memoryUsage().rss, 128 * MIB];
  const wide = `SELECT WatchID, ${'abcdefgh'.split('').map((name) => `URL AS ${name}`)} FROM hits`;
  let [rows, bytes, most] = [0, 0, 0];
  const tables = { hits: Array(4).fill(HITS) };
  for await (const batch of query(tables, wide, { threads: 2, memory }).columns()) {
    if (rows === 0) await sleep(500);
    rows += batch.rows;
    for (const { values } of batch.columns) {
      bytes += values.byteLength ?? values.reduce((sum, value) => sum + value.length, 0);
    }
    // Without the strings of the batches before, which V8 would else free when it pleases: some
    // 800 MiB of them, and in one run on CI more than the bound below allows.
    await collect();
    most = Math.max(most, process.memoryUsage().rss);
  }
  assert.equal(rows, 2_000_000);
  const grew = most - before;
  console.log(`${Math.round(bytes / MIB)} MiB read, ${Math.round(grew / MIB)} MiB held at most`);
  assert.ok(bytes > 8 * memory);
  // What is held is the batch in hand, the query's memory and what the allocator has not given
  // back: some 400 MiB, whatever the answer's size.
  assert.ok(grew < bytes - memory, `${grew} held of ${bytes} read`);
  await assertQuiet(idle);
});

test('a loop that ends early stops its query', async () => {
  for await (const row of long()) {
    assert.equal(typeof row.WatchID, 'bigint');
    break;
  }
  for await (const batch of long().columns()) {
    assert.ok(batch.rows > 0);
    break;
  }
  await assertQuiet(idle);
});

test('an abort ends a query with its reason', async () => {
  const reason = new Error('enough');
  await assert.rejects(long({ signal: AbortSignal.abort(reason) }).all(), reason);

  const waiting = new AbortController();
  const sorted = 'SELECT URL, Title FROM hits ORDER BY Title DESC, URL';
  const all = query({ hits: [HITS, HITS] }, sorted, { signal: waiting.signal }).all();
  setTimeout(() => waiting.abort(reason), 20);
  const from = performance.now();
  await assert.rejects(all, reason);
  assert.ok(performance.now() - from < 1000);

  const between = new AbortController();
  let rows = 0;
  const reading = async () => {
    for await (const batch of long({ signal: between.signal }).columns()) {
      rows += batch.rows;
      between.abort(reason);
    }
  };
  await assert.rejects(reading(), reason);
  assert.ok(rows > 0 && rows < 1_000_000);
  await assertQuiet(idle);
});

test('an abort while the reader is busy ends its next read at once', async (t) => {
  // Of the query only its first batch and its end are heard, so that only the abort can end the
  // read: this query waits for its reader, and ends once it is stopped.
  const { start } = addon;
  t.mock.method(addon, 'start', (tables, request, on) => {
    // A read that did not end would keep this process up.
    t.after(() => on('ended'));
    let quiet = false;
    return start(tables, request, (...event) => {
      if (!quiet || event[0] === 'failed') on(...event);
      quiet ||= event[0] === 'batch';
    });
  });
  const [reason, reader] = [new Error('enough'), new AbortController()];
  const batches = long({ signal: reader.signal }).columns();
  assert.equal((await batches.next()).done, false);
  reader.abort(reason);
  await assert.rejects(Promise.race([batches.next(), soon()]), reason);
  await assertQuiet(idle);
});

test('a timer has its turn between two batches', async () => {
  let fired = 0;
  const timer = setInterval(() => {
    fired += 1;
  }, 1);
  let batches = 0;
  for await (const _batch of quick().columns()) {
    compute(5);
    batches += 1;
  }
  const columns = fired;
  await quick().all();
  clearInterval(timer);
  const said = `${columns} times in columns, ${fired - columns} in rows, of ${batches} batches`;
  assert.ok(batches > 10 && Math.min(columns, fired - columns) > batches / 2, said);
});

test('a timeout ends a loop that never waits', async () => {
  const timeout = { name: 'TimeoutError' };
  let read = 0;
  const columns = async () => {
    for await (const { rows } of quick({ signal: AbortSignal.timeout(50) }).columns()) {
      compute(20);
      read += rows;
    }
  };
  await assert.rejects(columns(), timeout);
  assert.ok(read < 500_000, `${read} rows read in columns`);

  read = 0;
  const rows = async () => {
    for await (const _row of quick({ signal: AbortSignal.timeout(50) })) read += 1;
  };
  await assert.rejects(rows(), timeout);
  assert.ok(read < 1_000_000, `${read} rows read`);
  await assertQuiet(idle);
});

test('a query forgotten half read is stopped once it is garbage', async () => {
  const forget = async () => {
    const rows = long({ signal: new AbortController().signal })[Symbol.asyncIterator]();
    assert.equal((await rows.next()).done, false);
  };
  await forget();
  assert.ok(threads() > idle);
  const quiet = async () => {
    await collect();
    return threads() <= idle;
  };
  assert.ok(await within(10, quiet), `${threads()} threads, ${idle} before`);
  assert.equal(parquetFiles() ?? 0, 0);
});

test('queries at once each give their own answer', async () => {
  const region = (id) =>
    query({ hits }, `SELECT COUNT(*) AS n, MIN(URL) AS u FROM hits WHERE RegionID = ${id}`, {
      threads: 2,
    }).all();
  const ids = [229, 2, 1, 84, 32, 208];
  const alone = [];
  for (const id of ids) alone.push(await region(id));
  assert.deepStrictEqual(await Promise.all(ids.map(region)), alone);
  assert.equal(new Set(alone.map(([{ n }]) => n)).size, ids.length);
});

test('reads made at once take turns, and lose no row', async () => {
  const rows = query({ t: TINY }, 'SELECT id FROM t ORDER BY id')[Symbol.asyncIterator]();
  const reads = await Promise.all(Array.from({ length: 10 }, () => rows.next()));
  const ids = reads.map(({ value }) => value?.id);
  assert.deepStrictEqual(ids, [1, 2, 3, 4, 5, 6, 7, 8, undefined, undefined]);
  assert.ok(reads[9].done);
});

test('rows that were read are let go as soon as the next is asked for', async () => {
  const rows = query({ t: TINY }, 'SELECT id FROM t')[Symbol.asyncIterator]();
  const first = new WeakRef((await rows.next()).value);
  for (let n = 1; n < 8; n++) await rows.next();
  const ninth = rows.next();
  await collect();
  assert.equal(first.deref(), undefined);
  assert.ok((await ninth).done);
  assert.ok((await rows.next()).done);
});

test('a program at rest holds no memory of the queries it ran', async () => {
  const sql = 'SELECT URL, COUNT(*) AS n FROM hits GROUP BY URL ORDER BY n DESC LIMIT 5000';
  const after = [];
  for (let n = 1; n <= 300; n++) {
    if (n % 3 === 0) for await (const _row of query({ hits }, sql, { threads: 4 }));
    else if (n % 3 === 1) await Array.fromAsync(query({ hits }, sql, { threads: 4 }).columns());
    else for await (const row of long()) if (row) break;
    if (n % 100 > 0) continue;
    const busy = held();
    await sleep(2000);
    await collect();
    after.push([busy, held()]);
  }
  console.log(`MiB held after 100 queries, then at rest: ${after.join(' | ')}`);
  // What stays is Node.js's own, however many queries ran.
  const [busy, rest] = [after.map(([busy]) => busy), after.map(([, rest]) => rest)];
  assert.ok(rest[2] - rest[0] < 25);
  assert.ok(Math.max(...busy) - rest[2] > 100);
  await assertQuiet(idle);
});

test('a failure says what kind it is', async () => {
  const fails = (tables, sql, options) => query(tables, sql, options).all();
  const bad = join(tmpdir(), `wcol-not-parquet-${process.pid}`);
  writeFileSync(bad, 'not a Parquet file at all');
  const cases = [
    [{ hits }, 'SELECT nope FROM hits', {}, 'WCOL_BAD_INPUT', /unknown column/],
    [{ hits }, 'SELECT FROM WHERE', {}, 'WCOL_REFUSED', /./],
    [{ hits }, "SELECT COUNT(*) FROM hits WHERE URL = 'x", {}, 'WCOL_BAD_INPUT', /invalid sql: unterminated string literal at 38/],
    [{ t: 'none.parquet' }, 'SELECT 1 FROM t', {}, 'WCOL_BAD_INPUT', /^none\.parquet: /],
    [{ t: bad }, 'SELECT 1 FROM t', {}, 'WCOL_BAD_INPUT', /not a Parquet file/],
    [{ hits }, LONG, { memory: 1 * MIB }, 'WCOL_REFUSED', /limit is 1048576/],
    [{ t: 's3://b/k.parquet' }, 'SELECT 1 FROM t', {}, 'WCOL_REFUSED', /in S3 and at URLs/],
    [{ t: 'http://127.0.0.1:9/f' }, 'SELECT 1 FROM t', {}, 'WCOL_REFUSED', /in S3 and at URLs/],
  ];
  for (const [tables, sql, options, code, message] of cases) {
    await assert.rejects(fails(tables, sql, options), (error) => {
      assert.ok(error instanceof WcolError);
      assert.equal(error.code, code, error.message);
      assert.match(error.message, message);
      return true;
    });
  }
  await assertQuiet(idle);
});

test('what cannot be asked is refused at once', async () => {
  const typed = (message) => ({ name: 'TypeError', message });
  assert.throws(() => query({}, 'SELECT 1'), typed(/one table/));
  assert.throws(() => query({ hits }, undefined), typed(/SQL/));
  assert.throws(() => query({ hits }, 'SELECT 1', { threads: 0 }), typed(/threads/));
  assert.throws(() => query({ hits }, 'SELECT 1', { memory: 1.5 }), typed(/memory/));
  const once = query({ t: TINY }, 'SELECT id FROM t');
  await once.all();
  await assert.rejects(once.all(), typed(/read before/));
  assert.throws(() => once.columns(), typed(/read before/));
});

/** Run `body`, a module's, in a process of its own. */
const child = (body) => {
  const index = new URL('../index.js', import.meta.url);
  const head = `import { query } from ${JSON.stringify(index.href)};
    const long = () => query({ hits: Array(2).fill(${JSON.stringify(HITS)}) }, ${JSON.stringify(LONG)});`;
  const args = ['--input-type=module', '-e', `${head}\n${body}`];
  return promisify(execFile)(process.execPath, args, { timeout: 60_000 });
};

test('a process stays up for a query it waits for, and for no other', async () => {
  const waits = 'console.log((await long().all()).length);';
  assert.equal((await child(waits)).stdout, '1000000\n');
  const forgets = 'const rows = long()[Symbol.asyncIterator](); await rows.next(); console.log("end");';
  assert.equal((await child(forgets)).stdout, 'end\n');
});

test('a process ends in the middle of a query', async () => {
  const exits = 'setTimeout(() => process.exit(0), 100); for await (const row of long()) row;';
  assert.equal((await child(exits)).stderr, '');
  const throws = 'for await (const row of long()) throw new Error("mine");';
  await assert.rejects(child(throws), (error) => error.code === 1 && /mine/.test(error.stderr));
});

test('workers run queries, and may be ended in the middle of one', async () => {
  const body = `
    import { query } from ${JSON.stringify(new URL('../index.js', import.meta.url).href)};
    import { parentPort } from 'node:worker_threads';
    const rows = query({ hits: ${JSON.stringify(HITS)} }, ${JSON.stringify(LONG)}, { threads: 2 });
    let n = 0;
    for await (const row of rows) if (++n === 1000) parentPort.postMessage('reading');
    parentPort.postMessage(n);`;
  const url = new URL(`data:text/javascript,${encodeURIComponent(body)}`);
  const message = (worker) =>
    new Promise((resolve, reject) => worker.once('message', resolve).once('error', reject));
  for (let round = 0; round < 3; round++) {
    const workers = [new Worker(url), new Worker(url), new Worker(url)];
    assert.deepEqual(await Promise.all(workers.map(message)), Array(3).fill('reading'));
    const [kept, ...ended] = workers;
    // Listened for first: it may be done before the others have ended.
    const count = message(kept);
    const exit = new Promise((resolve) => kept.once('exit', resolve));
    await Promise.all(ended.map((worker) => worker.terminate()));
    assert.equal(await count, 500_000);
    await exit;
  }
  await assertQuiet(idle);
});
