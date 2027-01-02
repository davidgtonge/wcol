// An answer as an Arrow IPC stream, as the `apache-arrow` package reads it. `answers.test.js`
// compares every query's values.

import assert from 'node:assert/strict';
import { createHash } from 'node:crypto';
import { join } from 'node:path';
import { test } from 'node:test';
import { RecordBatchReader, tableFromIPC } from 'apache-arrow';
import { connect, query } from '../index.js';
import { arrowColumns } from './expected.js';
import { DUCKDB, FEATURES, HITS, TINY, TYPES } from './files.js';
import { collect, parquetFiles, threads, within } from './process.js';

const t = TYPES;
const hits = HITS;
const LONG = 'SELECT WatchID, URL, Title, Referer FROM hits';
const reason = new Error('enough');

/** Bytes as hexadecimal digits. */
const hex = (/** @type {Uint8Array} */ bytes) => Buffer.from(bytes).toString('hex');

/** Each column of `sql`'s answer: its type as Arrow names it, and its values. */
async function read(tables, sql, options) {
  const table = await tableFromIPC(query(tables, sql, options).arrow());
  return Object.fromEntries(
    arrowColumns(table).map((column, at) => [column.name, { ...column, type: `${table.schema.fields[at].type}` }]),
  );
}

test('each type is the one docs/arrow.md says, with its value and its NULL', async () => {
  const columns = {
    i8: ['Int32', -57],
    i32: ['Int32', -1950000000],
    u32: ['Int64', 50000000n],
    i64: ['Int64', -8800000000000000000n],
    s: ['Utf8', 'name 1'],
    b: ['Binary', '6231'],
    f: ['Float64', 0.25],
    bo: ['Bool', false],
    d: ['Date32<DAY>', 393],
    t: ['Time64<MICROSECOND>', 2017013001n],
    ts: ['Timestamp<MICROSECOND>', 8380799500007n],
    ts_ms: ['Timestamp<MILLISECOND>', 981176706003n],
    tz: ['Timestamp<MICROSECOND, UTC>', 1591014600000000n],
    dec4: ['Decimal[4e+2]', -377n],
    dec18: ['Decimal[18e+3]', -432098766543210n],
    'dec4 * dec4 AS product': ['Decimal[19e+4]', 142129n],
    uuid: ['FixedSizeBinary[16]', 'c4ca4238a0b923820dcc509a6f75849b'],
  };
  const answer = await read({ t }, `SELECT ${Object.keys(columns)} FROM t ORDER BY i`);
  const expected = Object.entries(columns).map(([name, [type, value]]) => [name.split(' AS ').at(-1), type, value, null]);
  const given = Object.entries(answer).map(([name, { type, values: [, value, , none] }]) => {
    return [name, type, value instanceof Uint8Array ? hex(value) : value, none];
  });
  assert.deepEqual(given, expected);

  const sql = 'SELECT COUNT(*) AS n, SUM(i32) AS s, SUM(dec4) AS d, SUM(dec4 * dec4) AS p, AVG(i8) AS a FROM t';
  const types = Object.values(await read({ t }, sql)).map(({ type }) => type);
  assert.deepEqual(types, ['Int64', 'Decimal[38e0]', 'Decimal[38e+2]', 'Decimal[38e+4]', 'Float64']);

  const { f } = await read({ t: join(FEATURES, 'floats.parquet') }, 'SELECT f FROM t WHERE f < 0 ORDER BY f DESC LIMIT 1');
  assert.deepEqual(f, { name: 'f', type: 'Float32', values: [Math.fround(-0.42857143)] });
  const millis = await read({ t: join(DUCKDB, 'time-millis.parquet') }, 'SELECT t FROM t');
  assert.equal(millis.t.type, 'Time32<MILLISECOND>');

  const table = await tableFromIPC(query({ t }, 'SELECT uuid FROM t').arrow());
  assert.equal(table.schema.fields[0].metadata.get('ARROW:extension:name'), 'arrow.uuid');
});

test('text is the same with and without a dictionary in its file', async () => {
  // The file has SearchPhrase by a dictionary, and URL without one in four of its five row groups.
  const sql = "SELECT WatchID, SearchPhrase, URL FROM hits WHERE SearchPhrase <> ''";
  const rows = await query({ hits }, sql).all();
  const { WatchID, SearchPhrase, URL } = await read({ hits }, sql);
  assert.deepEqual([SearchPhrase.type, URL.type], ['Utf8', 'Utf8']);
  const given = WatchID.values.map((id, at) => `${id} ${SearchPhrase.values[at]} ${URL.values[at]}`);
  assert.ok(given.length > 10_000);
  // Batches come in any order.
  assert.deepEqual(given.sort(), rows.map((row) => `${row.WatchID} ${row.SearchPhrase} ${row.URL}`).sort());
});

test('a sum past 64 bits is exact, where a typed array has no place for it', async () => {
  const sql = 'SELECT SUM(UserID) AS s FROM hits';
  const [{ s }] = await query({ hits }, sql).all();
  assert.ok(s > 2n ** 63n);
  assert.deepEqual((await read({ hits }, sql)).s.values, [s]);
});

test('bytes come as they are, and text that is not UTF-8 is refused', async () => {
  const { blobs } = await read({ t: join(DUCKDB, 'blob.parquet') }, 'SELECT blobs FROM t ORDER BY ids');
  assert.deepEqual([blobs.type, blobs.values.map(hex)], ['Binary', ['0400', '040080', '03ff00ff']]);

  const text = query({ t: join(DUCKDB, 'invalid_utf8_dba.parquet') }, 'SELECT * FROM t').arrow();
  const refused = { code: 'WCOL_BAD_INPUT', message: 'column X1: it holds text that is not UTF-8' };
  await assert.rejects(Array.fromAsync(text), refused);
});

test('an answer of no rows still has its schema, and one of many batches every row', async () => {
  const none = await tableFromIPC(query({ hits }, 'SELECT WatchID, URL FROM hits WHERE UserID = -5').arrow());
  assert.equal(none.numRows, 0);
  assert.deepEqual(none.schema.fields.map((field) => `${field}`), ['WatchID: Int64', 'URL: Utf8']);

  const pieces = await Array.fromAsync(query({ hits }, LONG).arrow());
  const batches = [...RecordBatchReader.from(pieces)];
  // Each piece but the last, which ends the stream, is a batch.
  assert.equal(batches.length, pieces.length - 1);
  assert.ok(batches.length > 10);
  assert.equal(batches.reduce((rows, batch) => rows + batch.numRows, 0), 500_000);
});

test('pieces can be kept: what comes after changes none, nor does a garbage collection', async () => {
  const digest = (piece) => createHash('sha256').update(piece).digest('hex');
  const [kept, before] = [[], []];
  for await (const piece of query({ hits }, LONG).arrow()) {
    kept.push(piece);
    before.push(digest(piece));
  }
  await collect();
  // Queries whose memory would be what was let go too soon.
  for (let n = 0; n < 3; n++) for await (const piece of query({ hits }, LONG).arrow()) assert.ok(piece);
  await collect();
  assert.deepEqual(kept.map(digest), before);
});

test('parameters are as in rows', async () => {
  const sql = 'SELECT WatchID, Title, ? AS given FROM hits WHERE CounterID = ? ORDER BY WatchID, Title LIMIT 20';
  const options = { params: ["it's", 38] };
  const rows = await query({ hits }, sql, options).all();
  assert.equal(rows.length, 20);
  const { WatchID, Title, given } = await read({ hits }, sql, options);
  assert.deepEqual(rows, WatchID.values.map((id, at) => ({ WatchID: id, Title: Title.values[at], given: given.values[at] })));
});

test('a stream that is left, aborted or fails gives its place to the next', async () => {
  await query({ t: TINY }, 'SELECT id FROM t').all();
  const idle = threads();
  const db = connect({ hits });
  for await (const piece of db.query(LONG).arrow()) {
    assert.ok(piece.length > 0);
    break;
  }
  const gone = new AbortController();
  const reading = async () => {
    for await (const piece of db.query(LONG, { signal: gone.signal }).arrow()) gone.abort(piece && reason);
  };
  await assert.rejects(reading(), reason);
  const failed = Array.fromAsync(db.query('SELECT nope FROM hits').arrow());
  await assert.rejects(failed, { code: 'WCOL_BAD_INPUT', message: /unknown column/ });
  assert.equal((await tableFromIPC(db.query('SELECT COUNT(*) AS n FROM hits').arrow())).get(0).n, 500_000n);
  await db.close();
  assert.ok(await within(5, () => threads() <= idle));
  assert.equal(parquetFiles() ?? 0, 0);
});

test('an answer is read once, whichever way', () => {
  const once = query({ t: TINY }, 'SELECT id FROM t');
  once.arrow();
  const again = { name: 'TypeError', message: /read before/ };
  assert.throws(() => once.arrow(), again);
  assert.throws(() => once.columns(), again);
});
