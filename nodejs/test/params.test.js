// A query's parameters: each value is what its literal is, and no text of one is ever SQL.

import assert from 'node:assert/strict';
import { test } from 'node:test';
import { connect, query } from '../index.js';
import { HITS, TINY, TYPES } from './files.js';

const t = TYPES;

/** The batches of `sql` of `t`, so its names and types too. */
const batches = (sql, options) => Array.fromAsync(query({ t }, sql, options).columns());

/** What would be SQL, or end a literal, a name or a comment of it. */
const HOSTILE = [
  "'",
  "''",
  "' OR 1 = 1 --",
  "'; DROP TABLE tiny; --",
  "\\' OR 1 = 1 --",
  '\\',
  '"s"',
  '*/ 1 /*',
  '-- x\n',
  'a\0b',
  '\0',
  '?',
  '$1',
  '$name',
  '$$',
  '%_',
  'é\u2028\u{1F986}',
  '',
];

test('a value gives the answer of its literal, whatever it is beside', async () => {
  const time = new Date('2020-06-01T12:30:00Z');
  for (const [param, literal] of [
    [6, '6'],
    [-57, '-57'],
    [-0, '0'],
    [3e9, '3000000000'],
    [2 ** 53 - 1, '9007199254740991'],
    [-8800000000000000000n, '-8800000000000000000'],
    [-(2n ** 63n), '-9223372036854775808'],
    [0.25, '0.25e0'],
    [-3.77, '-3.77e0'],
    [1e300, '1e300'],
    [true, 'TRUE'],
    [false, 'FALSE'],
    [null, 'NULL'],
    ['name 1', "'name 1'"],
    ['1971-01-29', "'1971-01-29'"],
    [time, "TIMESTAMP '2020-06-01 12:30:00'"],
  ]) {
    /** The answer of `sql` with `?` in the place of each `literal`, or why there is none. */
    const both = async (sql) => {
      const marked = sql.split('@');
      const params = Array(marked.length - 1).fill(param);
      const asked = [batches(marked.join('?'), { params }), batches(marked.join(literal))];
      const [given, written] = await Promise.allSettled(asked);
      assert.equal(given.status, written.status, `${sql} of ${literal}: ${given.reason}`);
      assert.deepStrictEqual(given.value, written.value, `${sql} of ${literal}`);
      assert.equal(given.reason?.code, written.reason?.code);
      return given.status === 'fulfilled';
    };
    assert.ok(await both('SELECT @ AS v, i8 FROM t ORDER BY i LIMIT 2'), literal);
    const beside = [];
    for (const column of ['i8', 'i64', 'u64', 'f', 's', 'bo', 'd', 'ts', 'tz', 'dec4', 'dec18']) {
      const where = `${column} = @ OR ${column} > @ OR ${column} IN (@, NULL)`;
      const sql = `SELECT COUNT(*) AS n, MIN(${column}) AS low FROM t WHERE ${where}`;
      if (await both(sql)) beside.push(column);
    }
    assert.ok(beside.length > 0, literal);
  }
});

test('a hostile text is only a text', async () => {
  const db = connect({ tiny: TINY });
  for (const text of HOSTILE) {
    const sql = 'SELECT ? AS text, COUNT(*) AS n FROM tiny WHERE s = ? OR s IN (?)';
    const n = text === '' ? 1 : 0;
    const rows = await db.query(sql, { params: [text, text, text] }).all();
    assert.deepStrictEqual(rows, [{ text, n }], JSON.stringify(text));
    const named = await db.query('SELECT $v AS text', { params: { v: text } }).all();
    assert.deepStrictEqual(named, [{ text }]);
  }
  const long = `'${'é?'.repeat(2 ** 19)}'`;
  const rows = await db.query('SELECT COUNT(*) AS n FROM tiny WHERE s <> ?', { params: [long] }).all();
  assert.deepStrictEqual(rows, [{ n: 7 }]);
  await db.close();
});

test('a mark in a text, a name or a comment is not a parameter', async () => {
  const sql = `SELECT '? $1' AS "$1 ?", ? /* ? $2 */ AS n FROM tiny -- ?\nLIMIT ?`;
  assert.deepStrictEqual(await query({ tiny: TINY }, sql, { params: [7, 1] }).all(), [
    { '$1 ?': '? $1', n: 7 },
  ]);
});

test('parameters are by order, by number or by name, and name their column', async () => {
  const db = connect({ tiny: TINY });
  const one = (sql, params) => db.query(`${sql} LIMIT 1`, { params }).all();
  assert.deepStrictEqual(await one('SELECT ?, ? + 1 FROM tiny', [1, 2]), [{ $1: 1, '($2 + 1)': 3 }]);
  assert.deepStrictEqual(await one('SELECT $2 AS a, $1 AS b, $2 AS c FROM tiny', ['x', 'y']), [
    { a: 'y', b: 'x', c: 'y' },
  ]);
  const named = { low: 2, s: 'cherry pie' };
  assert.deepStrictEqual(await one('SELECT id FROM tiny WHERE id > $low AND s = $s', named), [
    { id: 4 },
  ]);
  await db.close();
});

test('a query of many steps reads each parameter as its literal', async () => {
  const db = connect({ hits: HITS, tiny: TINY });
  const values = [20, '%a%', 5, 0.29, new Date('2013-07-01'), null];
  const literals = ['20', "'%a%'", '5', '0.29', "TIMESTAMP '2013-07-01 00:00:00'", 'NULL'];
  for (const sql of [
    `SELECT RegionID, SUM(CASE WHEN URL LIKE $2 THEN $1 ELSE 0 END) AS g, COUNT(*) AS n FROM hits
      WHERE CounterID > $1 GROUP BY RegionID HAVING COUNT(*) > $3 * $1
      ORDER BY n DESC, RegionID LIMIT $3`,
    `SELECT COUNT(*) AS n, MAX($2) AS s FROM hits WHERE UserID > (SELECT AVG(UserID) + $1 FROM hits
      WHERE URL LIKE $2) AND RegionID IN (SELECT RegionID FROM hits WHERE CounterID = $1 OR URL = $6)`,
    `WITH top AS (SELECT RegionID AS r, COUNT(*) AS visits FROM hits WHERE Title LIKE $2 GROUP BY r
      ORDER BY visits DESC, r LIMIT $3)
      SELECT r, visits, id, SUM(visits + $1) OVER (ORDER BY r, id ROWS BETWEEN $3 PRECEDING AND CURRENT ROW) AS s
      FROM top LEFT JOIN tiny ON id = r % $3 AND id < $1 WHERE visits > $1 ORDER BY r, id`,
    'SELECT QUANTILE_CONT(RegionID, $4) AS a, QUANTILE_DISC(RegionID, $4) AS b FROM hits',
    `SELECT id, $5 AS d FROM tiny WHERE id > $3 UNION ALL SELECT $1 AS id, $5 AS d ORDER BY id`,
  ]) {
    const used = [...new Set(sql.match(/\$\d/g))];
    const params = Object.fromEntries(used.map((mark) => [`p${mark[1]}`, values[mark[1] - 1]]));
    const given = await db.query(sql.replace(/\$(\d)/g, '$p$1'), { params }).all();
    const written = await db.query(sql.replace(/\$(\d)/g, (_, at) => literals[at - 1])).all();
    assert.ok(given.length > 0, sql);
    assert.deepStrictEqual(given.map(Object.values), written.map(Object.values), sql);
  }
  await db.close();
});

test('the values are those there were when the query was asked', async () => {
  const db = connect({ tiny: TINY });
  const params = [1];
  const first = db.query('SELECT ? AS n', { params });
  params[0] = 2;
  const second = db.query('SELECT ? AS n', { params });
  params.pop();
  assert.deepStrictEqual(await Promise.all([first.all(), second.all()]), [[{ n: 1 }], [{ n: 2 }]]);
  await db.close();
});

test('each parameter needs a value, and each value a parameter', async () => {
  const bad = (message) => ({ name: 'WcolError', code: 'WCOL_BAD_INPUT', message });
  const style = "a query's parameters are all ?, all numbered, as $1, or all named, as $name";
  for (const [sql, params, why] of [
    ['SELECT ?, ?', [1], "the query's parameter $2 has no value"],
    ['SELECT ?', undefined, "the query's parameter $1 has no value"],
    ['SELECT $x', { y: 1 }, "the query's parameter $x has no value"],
    ['SELECT ?', [1, 2], 'a value for $2, which is no parameter of the query'],
    ['SELECT 1', { toString: 1 }, 'a value for $toString, which is no parameter of the query'],
    ['SELECT ?, $1', [1], style],
    ['SELECT ?, $x', { x: 1 }, style],
  ]) {
    await assert.rejects(query({ t }, sql, { params }).all(), bad(why), sql);
  }
  const name = /a parameter stands for a value, and not for a name/;
  await assert.rejects(query({ t }, 'SELECT i8 FROM ?', { params: ['t'] }).all(), bad(name));
  await assert.rejects(query({ t }, 'SELECT t.? FROM t', { params: ['i8'] }).all(), bad(name));
  const key = /a parameter as a key of GROUP BY, ORDER BY or DISTINCT ON/;
  await assert.rejects(query({ t }, 'SELECT i8 FROM t ORDER BY ?', { params: ['i8'] }).all(), bad(key));
});

test('what is no value is refused at once, and says which', () => {
  const db = connect({ t });
  for (const value of [
    undefined,
    NaN,
    Infinity,
    2n ** 63n,
    {},
    [1],
    Buffer.from('x'),
    Symbol('x'),
    () => 1,
    new Date(NaN),
    new Date('+010000-01-01'),
    new String('x'),
    '\uD800',
  ]) {
    const why = { name: 'TypeError', message: /^The value of \$2 must be null, a boolean, a finite/ };
    assert.throws(() => db.query('SELECT ?, ?', { params: [1, value] }), why);
    assert.throws(() => query({ t }, 'SELECT ?, ?', { params: [1, value] }), why);
  }
  assert.throws(() => db.query('SELECT ?', { params: Array(1) }), /value of \$1/);
  assert.throws(() => db.query('SELECT $a', { params: { a: undefined } }), /value of \$a/);
  for (const params of [null, 1, 'x']) {
    assert.throws(() => db.query('SELECT ?', { params }), { name: 'TypeError', message: /^params/ });
  }
});
