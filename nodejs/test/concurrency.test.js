// A connection whose queries may run several at once.

import assert from 'node:assert/strict';
import { copyFileSync, mkdtempSync, renameSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { after, test } from 'node:test';
import { connect } from '../index.js';
import { addon } from '../native.js';
import { HITS, TINY } from './files.js';
import { collect, parquetFiles } from './process.js';
import { noted, together } from './runs.js';

const COUNT = 'SELECT COUNT(*) AS n FROM t';
const LONG = 'SELECT WatchID, URL, Title, Referer FROM t';
const reason = new Error('enough');

const folder = mkdtempSync(join(tmpdir(), 'wcol-concurrency-'));
after(() => rmSync(folder, { recursive: true }));

/** The rows of a query that has started, and waits to be read on. */
async function started(db, sql, options) {
  const rows = db.query(sql, options)[Symbol.asyncIterator]();
  assert.equal((await rows.next()).done, false);
  return rows;
}
async function rest(rows) {
  let count = 1;
  for await (const row of rows) count += row ? 1 : 0;
  return count;
}

test('as many queries run at once as were asked for, in order', async (t) => {
  const runs = noted(t);
  const db = connect({ t: HITS }, { concurrency: 3 });
  const sqls = Array.from({ length: 12 }, (_, n) => `SELECT ${n} AS n, MAX(URL) AS u FROM t`);
  const answers = await Promise.all(sqls.map((sql) => db.query(sql).all()));
  assert.deepEqual(answers.map(([{ n }]) => n), sqls.map((_, n) => n));
  assert.deepEqual(runs.map(({ sql }) => sql), sqls);
  assert.equal(together(runs), 3);
  await db.close();
});

test('queries that start together open the files once', async (t) => {
  if (parquetFiles() === undefined) return t.skip('this system does not say which files are open');
  const db = connect({ t: Array(50).fill(HITS) }, { concurrency: 4 });
  const reading = await Promise.all([1, 2, 3, 4].map(() => started(db, LONG)));
  assert.equal(parquetFiles(), 50);
  for (const rows of reading) await rows.return();
  await db.close();
  assert.equal(parquetFiles(), 0);
});

test('memory and threads are for all of them together', async (t) => {
  const { start } = addon;
  const asked = [];
  t.mock.method(addon, 'start', (connection, request, on) => {
    const { memory, threads } = JSON.parse(request);
    asked.push([memory, threads]);
    return start(connection, request, on);
  });
  const MiB = 2 ** 20;
  for (const options of [
    {},
    { concurrency: 4 },
    { memory: 900 * MiB, threads: 6 },
    { memory: 900 * MiB, threads: 6, concurrency: 4 },
    { memory: 900 * MiB, threads: 9, concurrency: 4 },
  ]) {
    const db = connect({ t: HITS }, options);
    await db.query(COUNT).all();
    await db.close();
  }
  assert.deepEqual(asked, [
    [{ part: 2 }, undefined],
    [{ part: 8 }, undefined],
    [{ bytes: 900 * MiB }, 6],
    [{ bytes: 225 * MiB }, 1],
    [{ bytes: 225 * MiB }, 2],
  ]);
});

test('with next to no memory for each, a query is refused for that', async () => {
  const why = { code: 'WCOL_REFUSED', message: /^each query has \d+ bytes of memory, .*`memory`.*`concurrency`$/ };
  const many = { concurrency: Number.MAX_SAFE_INTEGER };
  for (const options of [{ concurrency: 4, memory: 3 }, { concurrency: 2000, memory: 2 ** 30 }, many]) {
    const db = connect({ t: TINY }, options);
    await assert.rejects(db.query('SELECT id FROM t').all(), why);
    await db.close();
  }
});

test('a query that fails, is left or is aborted gives its place to the next', async (t) => {
  const runs = noted(t);
  const db = connect({ t: HITS }, { concurrency: 2 });
  const gone = new AbortController();
  const [left, aborted] = [await started(db, LONG), await started(db, LONG, { signal: gone.signal })];
  // Both places are taken, and the next two wait.
  const waiting = new AbortController();
  const never = assert.rejects(db.query('SELECT 1 AS never FROM t', { signal: waiting.signal }).all(), reason);
  const failed = assert.rejects(db.query('SELECT nope FROM t').all(), { code: 'WCOL_BAD_INPUT' });
  const last = db.query(COUNT).all();
  assert.equal(runs.length, 2);
  waiting.abort(reason);
  await never;
  await left.return();
  await failed;
  assert.deepEqual(await last, [{ n: 500_000 }]);
  gone.abort(reason);
  await assert.rejects(rest(aborted), reason);
  // Each place is free again.
  const both = [await started(db, LONG), await started(db, LONG)];
  for (const rows of both) await rows.return();
  assert.deepEqual(runs.map(({ sql }) => sql), [LONG, LONG, 'SELECT nope FROM t', COUNT, LONG, LONG]);
  assert.equal(together(runs), 2);
  await db.close();
});

test('a place given back just as a query that waits is aborted is not lost', async (t) => {
  const refused = new Error('no thread');
  const refuse = () => {
    throw refused;
  };
  t.mock.method(addon, 'start', refuse, { times: 1 });
  const db = connect({ t: TINY });
  const gone = new AbortController();
  const failed = assert.rejects(db.query(COUNT).all(), refused);
  const aborted = assert.rejects(db.query(COUNT, { signal: gone.signal }).all(), reason);
  gone.abort(reason);
  await Promise.all([failed, aborted]);
  assert.deepEqual(await db.query(COUNT, { signal: AbortSignal.timeout(10_000) }).all(), [{ n: 8 }]);
  await db.close();
});

test('a query aborted just as it gets its place gives it back', async (t) => {
  const refused = new Error('no thread');
  const gone = new AbortController();
  // The place goes to the query that waits as soon as this has thrown, and the abort comes before
  // that query goes on.
  const refuse = () => {
    queueMicrotask(() => gone.abort(reason));
    throw refused;
  };
  t.mock.method(addon, 'start', refuse, { times: 1 });
  const db = connect({ t: TINY });
  const failed = assert.rejects(db.query(COUNT).all(), refused);
  const aborted = assert.rejects(db.query(COUNT, { signal: gone.signal }).all(), reason);
  await Promise.all([failed, aborted]);
  assert.deepEqual(await db.query(COUNT, { signal: AbortSignal.timeout(10_000) }).all(), [{ n: 8 }]);
  await db.close();
});

test('nothing is kept of a query that was aborted while it waited', async () => {
  const db = connect({ t: HITS });
  const running = await started(db, LONG);
  const aborted = async () => {
    const gone = new AbortController();
    const never = assert.rejects(db.query(COUNT, { signal: gone.signal }).all(), reason);
    gone.abort(reason);
    await never;
    return new WeakRef(gone.signal);
  };
  const signals = await Promise.all(Array.from({ length: 1000 }, aborted));
  const next = db.query(COUNT).all();
  await collect();
  assert.equal(signals.filter((signal) => signal.deref()).length, 0);
  await running.return();
  assert.deepEqual(await next, [{ n: 500_000 }]);
  await db.close();
});

test('a query inside a loop over the rows of another has its place', async () => {
  const db = connect({ t: HITS }, { concurrency: 2 });
  let inner = 0;
  for await (const row of db.query(LONG)) {
    if (row && inner < 3) inner += (await db.query(COUNT).all()).length;
  }
  assert.equal(inner, 3);
  await db.close();
});

test('it closes once every query that runs or waits has ended', async () => {
  const db = connect({ t: HITS }, { concurrency: 3 });
  const reading = [await started(db, LONG), await started(db, LONG)];
  const waiting = [COUNT, COUNT, COUNT].map((sql) => db.query(sql).all());
  let closed = false;
  const closing = db.close().then(() => (closed = true));
  await assert.rejects(db.query(COUNT).all(), { code: 'WCOL_CLOSED' });
  assert.deepEqual(await Promise.all(waiting), waiting.map(() => [{ n: 500_000 }]));
  assert.equal(await rest(reading[0]), 500_000);
  assert.equal(closed, false);
  assert.equal(await rest(reading[1]), 500_000);
  await closing;
  assert.equal(parquetFiles() ?? 0, 0);
});

test('a file put in the place of one that is read is the next query’s alone', async (t) => {
  if (process.platform === 'win32') return t.skip('Windows does not let one replace a file that is open');
  const path = join(folder, 'changes.parquet');
  copyFileSync(HITS, path);
  const db = connect({ t: path }, { concurrency: 2 });
  const before = await started(db, LONG);
  copyFileSync(TINY, join(folder, 'other.parquet'));
  renameSync(join(folder, 'other.parquet'), path);
  assert.deepEqual(await db.query(COUNT).all(), [{ n: 8 }]);
  assert.equal(await rest(before), 500_000);
  await db.close();
});

test('how many is a whole number above 0, however large', async () => {
  await connect({ t: TINY }, { concurrency: Number.MAX_SAFE_INTEGER }).close();
  for (const concurrency of [0, -1, 1.5, '2', null, NaN]) {
    const why = { name: 'TypeError', message: 'concurrency must be a whole number above 0.' };
    assert.throws(() => connect({ t: TINY }, { concurrency }), why);
  }
});
