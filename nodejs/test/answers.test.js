// Every query of the repository's lists, in both forms, against the JSON the `wcol` command
// prints: the feature matrix, five randomized ClickBench runs, and ClickBench itself.

import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { after, describe, test } from 'node:test';
import { query } from '../index.js';
import { wcol } from './command.js';
import { FEATURES, HITS } from './files.js';

const ROOT = join(import.meta.dirname, '../..');
/** The types ClickBench's tables give the integers `hits` stores. */
const CLICKBENCH = {
  EventDate: 'DATE',
  EventTime: 'TIMESTAMP_S',
  ClientEventTime: 'TIMESTAMP_S',
  LocalEventTime: 'TIMESTAMP_S',
};
const threads = 2;
const memory = 2 ** 30;

/** The queries of `list`, each over its `tables` or over `file` as table `hits`. */
const cases = (/** @type {string} */ list, types = {}) =>
  readFileSync(join(FEATURES, list), 'utf8')
    .trim()
    .split('\n')
    .map((line) => JSON.parse(line))
    .map(({ id, file, sql, tables = { hits: [file] } }) => {
      const named = Object.entries(tables).map(([name, files]) => {
        return [name, { files: files.map((path) => join(ROOT, path)), types }];
      });
      return { id, sql, tables: Object.fromEntries(named) };
    });
const clickbench = readFileSync(join(ROOT, 'clickbench/wcol/queries.sql'), 'utf8')
  .trim()
  .split('\n')
  .map((sql, n) => ({ id: `Q${n}`, sql, tables: { hits: { files: [HITS], types: CLICKBENCH } } }));

/** The JSON's parsed answer, all of its rows, or an error that says what the command said. */
async function json({ sql, tables }) {
  const args = ['--row-cap', '0', '--threads', `${threads}`, '--memory', `${memory}`];
  for (const [name, { files }] of Object.entries(tables)) args.push('--source', `${name}=${files}`);
  const typed = Object.entries(tables.hits?.types ?? {}).map(([column, type]) => `${column}=${type}`);
  if (typed.length > 0) args.push('--types', typed.join());
  const { status, stdout, stderr } = await wcol(...args, sql);
  if (status !== 0) throw new Error(stderr.trimEnd());
  return JSON.parse(stdout);
}

/** A number that a double may not hold is text in the JSON. */
const integer = (/** @type {bigint} */ value) =>
  Number.isSafeInteger(Number(value)) ? Number(value) : String(value);
const double = (/** @type {number} */ value) => (Number.isFinite(value) ? value + 0 : String(value));
/** A decimal is a number in the JSON, or text where its digits are too many. */
const decimal = (/** @type {string} */ text) =>
  typeof integer(BigInt(text.replace('.', ''))) === 'number' ? Number(text) : text;

const pad = (/** @type {number | bigint} */ value, width = 2) => String(value).padStart(width, '0');
/** `days` after 1970-01-01, as the JSON has it. */
function date(/** @type {number} */ days) {
  const at = new Date(days * 86_400_000);
  const [year, bc] = at.getUTCFullYear() > 0 ? [at.getUTCFullYear(), ''] : [1 - at.getUTCFullYear(), ' (BC)'];
  return `${pad(year, 4)}-${pad(at.getUTCMonth() + 1)}-${pad(at.getUTCDate())}${bc}`;
}
const UNITS = { s: 1n, ms: 1_000n, us: 1_000_000n, ns: 1_000_000_000n };
/** `units` after midnight. */
function time(units, unit, utc) {
  const seconds = units / UNITS[unit];
  const part = units % UNITS[unit];
  const digits = String(UNITS[unit]).length - 1;
  const fraction = part === 0n ? '' : `.${pad(part, digits).replace(/0+$/, '')}`;
  const clock = [seconds / 3600n, (seconds / 60n) % 60n, seconds % 60n].map((n) => pad(n));
  return `${clock.join(':')}${fraction}${utc ? '+00' : ''}`;
}
function timestamp(units, unit, utc) {
  const day = 86_400n * UNITS[unit];
  const rest = ((units % day) + day) % day;
  return `${date(Number((units - rest) / day))} ${time(rest, unit, utc)}`;
}

/** A value of a batch's column, as the JSON has it. */
function printed({ type, unit, utc, scale, values }, row) {
  const value = values[row];
  switch (type) {
    case 'int64':
      return integer(value);
    case 'double':
      return double(value);
    case 'date':
      return date(value);
    case 'time':
      return time(value, unit, utc);
    case 'timestamp':
      return timestamp(value, unit, utc);
    case 'decimal': {
      const digits = pad(value < 0n ? -value : value, scale + 1);
      const at = digits.length - scale;
      const text = scale ? `${digits.slice(0, at)}.${digits.slice(at)}` : digits;
      return decimal(value < 0n ? `-${text}` : text);
    }
    default:
      return value;
  }
}

/** A value of a row, as the JSON has it. `type` is its column's. */
function cell(type, value) {
  if (value === null) return null;
  if (typeof value === 'bigint') return integer(value);
  if (typeof value === 'boolean') return Number(value);
  if (typeof value === 'number') return double(value);
  return type === 'decimal' ? decimal(value) : value;
}

/** The answer in both forms, as the JSON's rows. */
async function both({ sql, tables }) {
  const options = { threads, memory };
  const batches = await Array.fromAsync(query(tables, sql, options).columns());
  const columns = batches.flatMap(({ rows, columns }) =>
    Array.from({ length: rows }, (_, row) =>
      columns.map((column) => (column.valid[row] === 0 ? null : printed(column, row))),
    ),
  );
  const named = batches[0].columns.map((column) => column.type);
  const rows = [];
  for await (const row of query(tables, sql, options)) {
    rows.push(Object.values(row).map((value, at) => cell(named[at], value)));
  }
  return { names: batches[0].columns.map((column) => column.name), columns, rows };
}

const lines = (rows) => rows.map((row) => JSON.stringify(row)).sort();
const near = (x, y) =>
  x === y || (typeof x === 'number' && Math.abs(x - y) <= 1e-9 * Math.max(Math.abs(x), Math.abs(y)));

/** Whether `ours` are the rows `theirs`, in some order: threads add doubles in any. */
function same(ours, theirs) {
  const [a, b] = [lines(ours), lines(theirs)];
  if (a.length !== b.length) return false;
  if (a.every((line, at) => line === b[at])) return true;
  const values = (line) => JSON.parse(line);
  return a.every((line, at) => values(line).every((x, i) => near(x, values(b[at])[i])));
}

/** Whether which rows `sql` gives, of those that tie, is its run's to choose. */
const mayTie = (sql) => /LIMIT|ROW_NUMBER|LAG|LEAD|FIRST_VALUE|LAST_VALUE/i.test(sql);

const lists = {
  'the feature matrix': cases('cases.jsonl'),
  'randomized ClickBench': cases('random-clickbench.jsonl', CLICKBENCH),
  ClickBench: clickbench,
};
for (const [name, queries] of Object.entries(lists)) {
  describe(name, { concurrency: 4 }, () => {
    const ended = { answered: 0, tied: 0, refused: 0 };
    after(() => {
      console.log(`${name}: ${JSON.stringify(ended)} of ${queries.length}`);
      assert.ok(ended.answered > queries.length / 2);
      assert.ok(ended.tied < queries.length / 20);
    });
    for (const asked of queries) {
      test(`${asked.id}`, async () => {
        const [theirs, ours] = await Promise.allSettled([json(asked), both(asked)]);
        if (theirs.status === 'rejected') {
          assert.equal(ours.reason?.message, theirs.reason.message, asked.sql);
          assert.notEqual(ours.reason.code, 'WCOL_BUG', ours.reason.message);
          ended.refused++;
          return;
        }
        // Digits past 64 bits have no typed array.
        if (ours.reason?.message.includes('past 64 bits')) return;
        assert.equal(ours.status, 'fulfilled', `${asked.sql}: ${ours.reason?.message}`);
        assert.deepStrictEqual(ours.value.names, theirs.value.columns);
        const expected = theirs.value.rows;
        const { rows, columns } = ours.value;
        const equal = same(rows, expected) && same(columns, expected);
        if (!equal && mayTie(asked.sql)) {
          assert.deepStrictEqual([rows.length, columns.length], [expected.length, expected.length]);
          ended.tied++;
          return;
        }
        const start = (value) => JSON.stringify(value).slice(0, 300);
        assert.ok(equal, `${asked.sql}\n${start(rows)}\n${start(columns)}\n${start(expected)}`);
        ended.answered++;
      });
    }
  });
}
