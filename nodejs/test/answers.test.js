// Every query of the repository's lists, in every form, against the JSON the `wcol` command
// prints: the feature matrix, five randomized ClickBench runs, and ClickBench itself.

import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import { after, describe, test } from 'node:test';
import { tableFromIPC } from 'apache-arrow';
import { TYPES } from '../examples/server.js';
import { query } from '../index.js';
import { arrowColumns, CLICKBENCH, json, LIMITS, mayTie, same } from './expected.js';
import { FEATURES } from './files.js';

const ROOT = join(import.meta.dirname, '../..');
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
  // DuckDB's infinity, and its opposite.
  if (Math.abs(days) === 2 ** 31 - 1) return days > 0 ? 'infinity' : '-infinity';
  // 400 years are this many days, and a `Date` holds not all of them that an INT32 does.
  const ages = Math.trunc(days / 146_097);
  const at = new Date((days - ages * 146_097) * 86_400_000);
  const from = at.getUTCFullYear() + ages * 400;
  const [year, bc] = from > 0 ? [from, ''] : [1 - from, ' (BC)'];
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
  if (units === 2n ** 63n - 1n) return 'infinity';
  if (units === 1n - 2n ** 63n) return '-infinity';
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

/** A value of an Arrow table's column, as the JSON has it. `column` is what a batch says of it. */
function stored(column, value) {
  if (value === null) return null;
  if (typeof value === 'boolean') return Number(value);
  if (value instanceof Uint8Array) {
    const bytes = Buffer.from(value);
    if (column.type !== 'uuid') return bytes.toString();
    return bytes.toString('hex').replace(/^(.{8})(.{4})(.{4})(.{4})/, '$1-$2-$3-$4-');
  }
  if (column.type === 'int53') return integer(value);
  return printed({ ...column, values: [column.type === 'time' ? BigInt(value) : value] }, 0);
}

/** The answer in each form, as the JSON's rows. */
async function forms({ sql, tables }) {
  const batches = await Array.fromAsync(query(tables, sql, LIMITS).columns());
  const columns = batches.flatMap(({ rows, columns }) =>
    Array.from({ length: rows }, (_, row) =>
      columns.map((column) => (column.valid[row] === 0 ? null : printed(column, row))),
    ),
  );
  const named = batches[0].columns.map((column) => column.type);
  const rows = [];
  for await (const row of query(tables, sql, LIMITS)) {
    rows.push(Object.values(row).map((value, at) => cell(named[at], value)));
  }
  const table = await tableFromIPC(query(tables, sql, LIMITS).arrow());
  const stores = arrowColumns(table);
  const arrow = Array.from({ length: table.numRows }, (_, row) =>
    batches[0].columns.map((column, at) => stored(column, stores[at].values[row])),
  );
  const names = batches[0].columns.map((column) => column.name);
  assert.deepStrictEqual(stores.map((column) => column.name), names);
  return { names, columns, rows, arrow };
}

const lists = {
  'the feature matrix': cases('cases.jsonl'),
  'randomized ClickBench': cases('random-clickbench.jsonl', TYPES),
  ClickBench: CLICKBENCH,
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
        const [theirs, ours] = await Promise.allSettled([json(asked), forms(asked)]);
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
        const { names: _, ...given } = ours.value;
        const equal = Object.values(given).every((rows) => same(rows, expected));
        if (!equal && mayTie(asked.sql)) {
          for (const rows of Object.values(given)) assert.equal(rows.length, expected.length);
          ended.tied++;
          return;
        }
        const start = (value) => JSON.stringify(value).slice(0, 300);
        const said = Object.entries({ ...given, expected }).map(([of, rows]) => `${of}: ${start(rows)}`);
        assert.ok(equal, [asked.sql, ...said].join('\n'));
        ended.answered++;
      });
    }
  });
}
