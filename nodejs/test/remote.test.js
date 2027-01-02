// Files in S3 and at URLs: read by a program that asks for them, and by no other.

import assert from 'node:assert/strict';
import { copyFileSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { connect, query, WcolError } from '../index.js';
import { HITS, TINY } from './files.js';
import { within } from './process.js';
import { bucket, SECRET } from './s3.js';

const COUNT = 'SELECT COUNT(*) AS n FROM t';
const TOP =
  'SELECT RegionID, COUNT(*) AS n FROM t GROUP BY RegionID ORDER BY n DESC, RegionID LIMIT 5';
const LONG = 'SELECT WatchID, URL, Title, Referer FROM t';
const THERE = 's3://lake/a b/hits.parquet';
const SMALL = 's3://lake/tiny.parquet';
const remote = true;

/** An S3 that has the two files, and their names there and at URLs with a signature. */
async function lake(t) {
  const s3 = await bucket(t, { 'lake/a b/hits.parquet': HITS, 'lake/tiny.parquet': TINY });
  const url = (name) => `${s3.url}/lake/${name}?signature=HUSH`;
  return { s3, hits: url('a%20b/hits.parquet'), tiny: url('tiny.parquet') };
}

const ask = (t, sql = COUNT, options) => query({ t }, sql, options).all();
async function fails(answer, code, message) {
  await assert.rejects(answer, (error) => {
    assert.ok(error instanceof WcolError);
    assert.equal(error.code, code, error.message);
    assert.match(error.message, message);
    assert.ok(!error.message.includes(SECRET) && !error.message.includes('HUSH'), error.message);
    return true;
  });
}

test('it is off unless the program asks for it', async (t) => {
  const { s3, tiny } = await lake(t);
  for (const name of [SMALL, 'S3A://lake/tiny.parquet', tiny]) {
    for (const files of [name, [TINY, name], { files: name }]) {
      for (const options of [undefined, {}, { remote: false }, { remote: undefined }]) {
        await fails(ask(files, COUNT, options), 'WCOL_REFUSED', /`remote: true`/);
      }
      const db = connect({ t: files });
      await fails(db.query(COUNT).all(), 'WCOL_REFUSED', /`remote: true`/);
      await db.close();
    }
  }
  assert.deepEqual(s3.asked, []);
  // What is not a boolean is a mistake, and may be a name's own.
  for (const wrong of ['false', 1, null]) {
    const why = { name: 'TypeError', message: /^remote must be true or false/ };
    assert.throws(() => query({ t: SMALL }, COUNT, { remote: wrong }), why);
    assert.throws(() => connect({ t: SMALL }, { remote: wrong }), why);
  }
});

test('a file there answers as one here, in S3 and at a URL', async (t) => {
  const { hits, tiny } = await lake(t);
  for (const name of [THERE, hits]) {
    for (const sql of [COUNT, TOP]) {
      assert.deepEqual(await ask(name, sql, { remote }), await ask(HITS, sql));
    }
  }
  const all = { files: [THERE, HITS, hits], types: { EventDate: 'DATE' } };
  assert.deepEqual(await ask(all, COUNT, { remote }), [{ n: 1_500_000 }]);
  const joined = 'SELECT COUNT(*) AS n FROM t JOIN u ON t.id = u.id JOIN v ON u.id = v.id';
  const tables = { t: SMALL, u: TINY, v: tiny };
  assert.deepEqual(await query(tables, joined, { remote }).all(), [{ n: 8 }]);
});

test('what is not read there says what to do', async (t) => {
  const { s3 } = await lake(t);
  for (const at of ['s3://lake', `${s3.url}/lake`]) {
    await fails(ask(`${at}/a.csv`, COUNT, { remote }), 'WCOL_REFUSED', /CSV.*copy it here first/);
    await fails(ask(`${at}/*.parquet`, COUNT, { remote }), 'WCOL_REFUSED', /name each file/);
  }
  assert.deepEqual(s3.asked, []);
});

test('a failure there says what kind it is', async (t) => {
  const { s3, hits } = await lake(t);
  const none = ask('s3://lake/none.parquet', COUNT, { remote });
  await fails(none, 'WCOL_BAD_INPUT', /s3:\/\/lake\/none\.parquet: .*404/);
  for (const name of [THERE, hits]) {
    // Opened, and another by the time its columns are read.
    s3.changesAt = s3.asked.length + 1;
    await fails(ask(name, TOP, { remote }), 'WCOL_RETRYABLE', /it changed while a query read it/);
  }
  process.env.AWS_ACCESS_KEY_ID = 'ANOTHER';
  await fails(ask(SMALL, COUNT, { remote }), 'WCOL_BAD_INPUT', /tiny\.parquet: .*403/);
});

test('a connection reads a new version, and its files here stay open', async (t) => {
  const { s3 } = await lake(t);
  const folder = mkdtempSync(join(tmpdir(), 'wcol-remote-'));
  t.after(() => rmSync(folder, { recursive: true }));
  s3.files['lake/changes.parquet'] = join(folder, 'changes.parquet');
  copyFileSync(HITS, s3.files['lake/changes.parquet']);
  const db = connect({ t: 's3://lake/changes.parquet', u: TINY }, { remote });
  assert.deepEqual(await db.query(COUNT).all(), [{ n: 500_000 }]);
  copyFileSync(TINY, s3.files['lake/changes.parquet']);
  assert.deepEqual(await db.query(COUNT).all(), [{ n: 8 }]);
  assert.deepEqual(await db.query('SELECT COUNT(*) AS n FROM u').all(), [{ n: 8 }]);
  await db.close();
});

test('a query that no answer comes for ends with its reader', async (t) => {
  const { s3 } = await lake(t);
  const db = connect({ t: THERE, u: TINY }, { remote });
  for (const answered of [0, 1]) {
    s3.silentAt = s3.asked.length + answered;
    const gone = new AbortController();
    const waits = assert.rejects(db.query(TOP, { signal: gone.signal }).all(), /enough/);
    assert.ok(await within(20, () => s3.asked.length > s3.silentAt));
    const from = performance.now();
    gone.abort(new Error('enough'));
    await waits;
    s3.silentAt = Infinity;
    // The next one starts once the run has ended too.
    assert.deepEqual(await db.query(COUNT).all(), [{ n: 500_000 }]);
    assert.ok(performance.now() - from < 5000);
  }
  const rows = db.query(LONG)[Symbol.asyncIterator]();
  await rows.next();
  s3.silentAt = s3.asked.length;
  await rows.return();
  s3.silentAt = Infinity;
  assert.deepEqual(await db.query(COUNT).all(), [{ n: 500_000 }]);

  // Aborted half way, where the reader has taken what there was and waits for more.
  const gone = new AbortController();
  let read = 0;
  let from = 0;
  const all = async () => {
    for await (const batch of db.query(LONG, { signal: gone.signal }).columns()) {
      if (read === 0) {
        s3.silentAt = s3.asked.length;
        setTimeout(() => {
          from = performance.now();
          gone.abort(new Error('enough'));
        }, 500);
      }
      read += batch.rows;
    }
  };
  await assert.rejects(all(), /enough/);
  assert.ok(read > 0 && read < 500_000, `${read} rows read`);
  s3.silentAt = Infinity;
  assert.deepEqual(await db.query(COUNT).all(), [{ n: 500_000 }]);
  assert.ok(performance.now() - from < 2000);
  await db.close();
});
