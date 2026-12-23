// What each type is in JavaScript, in both forms, and that it follows from the type alone.

import assert from 'node:assert/strict';
import { mkdtemp, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { query } from '../index.js';
import { wcol } from './command.js';
import { DUCKDB, HITS, TINY, TYPES } from './files.js';

const t = TYPES;

/** Row 1's value of each column of `t` as a row has it, and as a batch of columns does. */
const EVERY_TYPE = {
  i8: { type: 'int32', row: -57 },
  i16: { type: 'int32', row: -31200 },
  i32: { type: 'int32', row: -1950000000 },
  i64: { type: 'int64', row: -8800000000000000000n },
  u8: { type: 'int32', row: 6 },
  u16: { type: 'int32', row: 1600 },
  u32: { type: 'int53', row: 50000000 },
  u64: { type: 'int64', row: 200000000000000000n },
  s: { type: 'text', row: 'name 1' },
  e: { type: 'text', row: 'busy' },
  b: { type: 'text', row: 'b1' },
  f: { type: 'double', row: 0.25 },
  bo: { type: 'boolean', row: false, column: 0 },
  d: { type: 'date', row: '1971-01-29', column: 393 },
  t: {
    type: 'time',
    unit: 'us',
    utc: false,
    row: '00:33:37.013001',
    column: 2017013001n,
  },
  ts: {
    type: 'timestamp',
    unit: 'us',
    utc: false,
    row: '1970-04-07 23:59:59.500007',
    column: 8380799500007n,
  },
  ts_ms: {
    type: 'timestamp',
    unit: 'ms',
    utc: false,
    row: '2001-02-03 05:05:06.003',
    column: 981176706003n,
  },
  tz: {
    type: 'timestamp',
    unit: 'us',
    utc: true,
    row: '2020-06-01 12:30:00+00',
    column: 1591014600000000n,
  },
  dec4: { type: 'decimal', scale: 2, row: '-3.77', column: -377n },
  dec18: { type: 'decimal', scale: 3, row: '-432098766543.210', column: -432098766543210n },
  uuid: { type: 'uuid', row: 'c4ca4238-a0b9-2382-0dcc-509a6f75849b' },
};
const NAMES = Object.keys(EVERY_TYPE);

test('a row has each type as it says, and null for NULL', async () => {
  const rows = await query({ t }, `SELECT ${NAMES.join(', ')} FROM t ORDER BY i`).all();
  assert.equal(rows.length, 40);
  const expected = NAMES.map((name) => [name, EVERY_TYPE[name].row]);
  assert.deepStrictEqual(rows[1], Object.fromEntries(expected));
  assert.deepStrictEqual(rows[3], Object.fromEntries(NAMES.map((name) => [name, null])));
});

test('a batch has each type as it says, and valid 0 for NULL', async () => {
  const sql = `SELECT ${NAMES.join(', ')} FROM t ORDER BY i`;
  const [batch, ...rest] = await Array.fromAsync(query({ t }, sql).columns());
  assert.equal(rest.length, 0);
  assert.equal(batch.rows, 40);
  for (const { name, valid, values, ...described } of batch.columns) {
    const { row, column = row, ...expected } = EVERY_TYPE[name];
    assert.deepStrictEqual(described, expected, name);
    assert.equal(values.length, 40, name);
    assert.strictEqual(values[1], column, name);
    assert.deepEqual([valid[1], valid[3]], [1, 0], name);
    if (Array.isArray(values)) assert.equal(values[3], null, name);
  }
});

/** The type of each result column of `sql`, and the row it gives, in both forms. */
async function typed(tables, sql) {
  const [row] = await query(tables, sql).all();
  const [batch] = await Array.fromAsync(query(tables, sql).columns());
  return { row: Object.values(row), types: batch.columns.map((column) => column.type) };
}

test('an integer is a number or a bigint by its type, not by its value', async () => {
  const sql =
    'SELECT COUNT(*), COUNT(i64), SUM(i8), SUM(i8) * 0, MIN(i64), MAX(i8), MAX(i8) + 1, AVG(i8) FROM t';
  const { row, types } = await typed({ t }, sql);
  assert.deepStrictEqual(row, [40, 34, -69n, 0n, -9000000000000000000n, 57, 58, -69 / 34]);
  const int64 = ['int53', 'int53', 'int64', 'int64', 'int64', 'int32', 'int53', 'double'];
  assert.deepStrictEqual(types, int64);
});

test('a column of NULLs has the type it would have with values', async () => {
  const sql =
    'SELECT SUM(i64) AS s, SUM(f) AS f, MAX(d) AS d, MAX(s) AS t, MAX(bo) AS b, MIN(uuid) AS u, ' +
    'AVG(dec4) AS a FROM t WHERE i8 > 1000';
  const { row, types } = await typed({ t }, sql);
  assert.deepStrictEqual(row, Array(7).fill(null));
  assert.deepStrictEqual(types, ['int64', 'double', 'date', 'text', 'boolean', 'uuid', 'double']);
});

test('a sum past 64 bits is exact in a row, and refused in a typed array', async () => {
  const sql = 'SELECT SUM(UserID) AS s FROM hits';
  const [{ s }] = await query({ hits: HITS }, sql).all();
  const parts = await query({ hits: HITS }, 'SELECT UserID % 1000 AS r, SUM(UserID) AS s, SUM(UserID / 1000000) AS m FROM hits GROUP BY r').all();
  assert.equal(typeof s, 'bigint');
  assert.equal(s, parts.reduce((sum, part) => sum + part.s, 0n));
  assert.ok(s > 2n ** 63n);
  await assert.rejects(Array.fromAsync(query({ hits: HITS }, sql).columns()), {
    code: 'WCOL_REFUSED',
    message: /column s: a sum is past 64 bits: read this answer's rows/,
  });
});

test('a decimal keeps its digits, and its average is a number', async () => {
  const sql = 'SELECT SUM(dec18) AS s, AVG(dec4) AS a, MAX(dec18) AS m, COUNT(*) AS n FROM t';
  const { row, types } = await typed({ t }, sql);
  const rows = await query({ t }, 'SELECT dec18, dec4 FROM t WHERE i8 IS NOT NULL').all();
  /** The digits of all of one column's values, added. */
  const added = (name) =>
    rows.reduce((sum, value) => sum + BigInt(value[name].replace('.', '')), 0n);
  assert.equal(BigInt(row[0].replace('.', '')), added('dec18'));
  assert.ok(Math.abs(row[1] - Number(added('dec4')) / 100 / rows.length) < 1e-9);
  assert.deepStrictEqual(row.slice(2), ['555555545555.550', 40]);
  assert.deepStrictEqual(types, ['decimal', 'double', 'decimal', 'int53']);
});

test('booleans are booleans through a window, and count when summed', async () => {
  const sql =
    'SELECT id, b, LAG(b) OVER (ORDER BY id) AS before, SUM(b) OVER () AS s FROM tiny ORDER BY id';
  const rows = await query({ tiny: TINY }, sql).all();
  assert.deepStrictEqual(rows.slice(0, 4), [
    { id: 1, b: true, before: null, s: 4n },
    { id: 2, b: false, before: true, s: 4n },
    { id: 3, b: null, before: false, s: 4n },
    { id: 4, b: true, before: null, s: 4n },
  ]);
  const { row, types } = await typed(
    { tiny: TINY },
    'WITH c AS (SELECT g, SUM(b) AS s FROM tiny GROUP BY g) SELECT SUM(s), MAX(s) FROM c',
  );
  assert.deepStrictEqual(row, [4n, 2n]);
  assert.deepStrictEqual(types, ['int64', 'int64']);
});

test('text of any script comes back whole, whether or not it is ASCII', async () => {
  const text = await query({ tiny: TINY }, 'SELECT s FROM tiny ORDER BY id').all();
  assert.deepStrictEqual(
    text.map(({ s }) => s),
    ['apple', 'Banana', null, 'cherry pie', '', 'apple', 'Äpfel', 'naïve café'],
  );
});

test('doubles keep NaN, and the largest of them', async () => {
  const rows = await query({ tiny: TINY }, 'SELECT d FROM tiny ORDER BY id').all();
  assert.deepStrictEqual(rows.slice(3, 6).map(({ d }) => d), [0, NaN, 1e300]);
});

test('a file may be told which integers are dates', async () => {
  const types = { EventDate: 'DATE', EventTime: 'TIMESTAMP_S' };
  const tables = { hits: { files: [HITS], types } };
  const { row, types: named } = await typed(
    tables,
    'SELECT MIN(EventDate) AS d, MIN(EventTime) AS t FROM hits',
  );
  assert.match(row[0], /^2013-07-\d\d$/);
  assert.match(row[1], /^2013-07-\d\d \d\d:\d\d:\d\d$/);
  assert.deepStrictEqual(named, ['date', 'timestamp']);
});

test('a CSV file is a table, and may be told which columns are text', async () => {
  const folder = await mkdtemp(join(tmpdir(), 'wcol-csv-'));
  try {
    const files = join(folder, 't.csv');
    await writeFile(files, 'id,code,day,price\n1,10,2020-01-02,1.5\n2,20,,-3\n');
    const all = 'SELECT * FROM t ORDER BY id';
    const second = { id: 2n, code: 20n, day: null, price: -3 };
    assert.deepStrictEqual((await query({ t: files }, all).all())[1], second);
    const tables = { t: { files, types: { code: /** @type {const} */ ('VARCHAR') } } };
    const first = { id: 1n, code: '10', day: '2020-01-02', price: 1.5 };
    assert.deepStrictEqual((await query(tables, all).all())[0], first);
  } finally {
    await rm(folder, { recursive: true });
  }
});

test('columns of one name are kept apart, and any name is a property', async () => {
  const sql = 'SELECT id AS a, n AS a, id AS "a:1", s AS "__proto__", g AS "x\\"`${1}" FROM tiny ORDER BY id LIMIT 1';
  const [row] = await query({ tiny: TINY }, sql.replace('\\"', '')).all();
  assert.deepStrictEqual(Object.entries(row), [
    ['a', 1],
    ['a:1', 10n],
    ['a:1:1', 1],
    ['__proto__', 'apple'],
    ['x`${1}', 'a'],
  ]);
});

test('an answer of no rows still says what its columns are', async () => {
  const sql = 'SELECT i64, s, d FROM t WHERE i8 > 1000';
  assert.deepStrictEqual(await query({ t }, sql).all(), []);
  const batches = await Array.fromAsync(query({ t }, sql).columns());
  assert.equal(batches.length, 1);
  assert.equal(batches[0].rows, 0);
  assert.deepStrictEqual(
    batches[0].columns.map(({ name, type, values }) => [name, type, values.length]),
    [
      ['i64', 'int64', 0],
      ['s', 'text', 0],
      ['d', 'date', 0],
    ],
  );
});

test('two files are one table', async () => {
  const [{ n }] = await query({ tiny: [TINY, TINY] }, 'SELECT COUNT(*) AS n FROM tiny').all();
  assert.equal(n, 16);
});

test('a TIME outside the day is refused in both forms, as in the JSON', async () => {
  const t = join(DUCKDB, 'invalid_time/time_neg.parquet');
  const refused = { code: 'WCOL_BAD_INPUT', message: /TIME -3600000000 in MICROS is not a time of day/ };
  await assert.rejects(query({ t }, 'SELECT t FROM t').all(), refused);
  await assert.rejects(Array.fromAsync(query({ t }, 'SELECT t FROM t').columns()), refused);
});

test('bytes that are not UTF-8 read as U+FFFD, as in the JSON', async () => {
  const sql = 'SELECT blobs FROM t ORDER BY ids';
  const t = join(DUCKDB, 'blob.parquet');
  const read = ['\u0004\0', '\u0004\0\uFFFD', '\u0003\uFFFD\0\uFFFD'];
  assert.deepStrictEqual((await query({ t }, sql).all()).map(({ blobs }) => blobs), read);
  const [{ columns }] = await Array.fromAsync(query({ t }, sql).columns());
  assert.deepStrictEqual(columns[0].values, read);
  const { stdout } = await wcol(t, sql, '--table', 't');
  assert.deepStrictEqual(JSON.parse(stdout).rows.flat(), read);
});
