import { events } from './events.js';

export { WcolError } from './error.js';

/**
 * @import { Batch, Column, Options, Query as QueryOf, Row, Tables } from './index.d.ts'
 *
 * A result column as the add-on describes it: `Column` without its values.
 * @typedef {{ name: string, type: Column['type'], [detail: string]: unknown }} Named
 */

const ARRAYS = {
  boolean: Uint8Array,
  int32: Int32Array,
  int53: Float64Array,
  int64: BigInt64Array,
  double: Float64Array,
  date: Int32Array,
  time: BigInt64Array,
  timestamp: BigInt64Array,
  decimal: BigInt64Array,
};

/**
 * Each of `count` values of a batch's column in JavaScript, `null` where `valid` is 0. The one
 * place that decides what a value is there, but for what the add-on writes as text
 * (`printed` of `rust/wcol-nodejs/src/values.rs`): a DECIMAL, a date or a time in rows.
 * @param {Column['type']} type
 * @param {number} count
 * @param {Uint8Array} valid
 * @param {ArrayBuffer | string} values
 * @param {ArrayBuffer | undefined} ends where each value of a text ends, after a 0
 */
function valuesOf(type, count, valid, values, ends) {
  /** @type {(row: number) => Row[string]} */
  let value;
  if (typeof values === 'string') {
    const at = new Uint32Array(/** @type {ArrayBuffer} */ (ends));
    const text = (/** @type {number} */ row) => values.slice(at[row], at[row + 1]);
    // A sum past 64 bits comes as its digits.
    value = type === 'int64' ? (row) => BigInt(text(row)) : text;
  } else {
    const array = new ARRAYS[/** @type {keyof typeof ARRAYS} */ (type)](values);
    value = type === 'boolean' ? (row) => array[row] === 1 : (row) => array[row];
  }
  const out = new Array(count);
  for (let row = 0; row < count; row++) out[row] = valid[row] === 0 ? null : value(row);
  return out;
}

/** A name for each column, the second `a` being `a:1`, as an object holds one of each. */
function distinct(/** @type {Named[]} */ columns) {
  const taken = new Set();
  return columns.map(({ name }) => {
    let own = name;
    for (let n = 1; taken.has(own); n++) own = `${name}:${n}`;
    taken.add(own);
    return own;
  });
}

/**
 * A function that makes row `row` of columns' values, written out as an object literal: V8 makes
 * these in less than half the time it takes to fill an object name by name.
 * @param {string[]} names
 * @returns {(columns: Row[string][][], row: number) => Row}
 */
function rowMaker(names) {
  // `__proto__` in a literal is not a property unless its name is computed.
  const key = (/** @type {string} */ name) =>
    name === '__proto__' ? '["__proto__"]' : JSON.stringify(name);
  const fields = names.map((name, at) => `${key(name)}: columns[${at}][row]`);
  return /** @type {any} */ (new Function('columns', 'row', `return { ${fields.join(', ')} }`));
}

/** The answer's rows, an array a batch. */
async function* rowBatches(/** @type {object} */ request, /** @type {AbortSignal=} */ signal) {
  /** @type {Named[]} */
  let columns = [];
  let make = rowMaker([]);
  for await (const [kind, ...rest] of events({ ...request, form: 'rows' }, signal)) {
    if (kind === 'columns') {
      columns = JSON.parse(rest[0]);
      make = rowMaker(distinct(columns));
      continue;
    }
    const [count, ...parts] = rest;
    const values = columns.map(({ type }, at) => {
      const [valid, values, ends] = parts.slice(3 * at, 3 * at + 3);
      return valuesOf(type, count, new Uint8Array(valid), values, ends);
    });
    yield Array.from({ length: count }, (_, row) => make(values, row));
  }
}

/** The answer's batches of typed arrays, at least one. */
async function* columnBatches(/** @type {object} */ request, /** @type {AbortSignal=} */ signal) {
  /** @type {Named[]} */
  let columns = [];
  let empty = true;
  for await (const [kind, ...rest] of events({ ...request, form: 'columns' }, signal)) {
    if (kind === 'columns') {
      columns = JSON.parse(rest[0]);
      continue;
    }
    const [rows, ...parts] = rest;
    yield batch(columns, rows, parts);
    empty = false;
  }
  // Text and none of it.
  if (empty) yield batch(columns, 0, columns.flatMap(none));
}

/** What the add-on would say of a column of no rows. */
const none = (/** @type {Named} */ { type }) =>
  type in ARRAYS
    ? [new ArrayBuffer(0), new ArrayBuffer(0), undefined]
    : [new ArrayBuffer(0), '', new ArrayBuffer(4)];

/**
 * @param {Named[]} columns
 * @param {number} rows
 * @param {any[]} parts three a column: its NULLs, its values, and where a text's end
 * @returns {Batch}
 */
function batch(columns, rows, parts) {
  const typed = columns.map((column, at) => {
    const [flags, values, ends] = parts.slice(3 * at, 3 * at + 3);
    const valid = new Uint8Array(flags);
    const array = ARRAYS[/** @type {keyof typeof ARRAYS} */ (column.type)];
    return {
      ...column,
      valid,
      values: array ? new array(values) : valuesOf(column.type, rows, valid, values, ends),
    };
  });
  return { rows, columns: /** @type {Column[]} */ (typed) };
}

/**
 * Rows one at a time out of batches of them. An async generator would do this in two lines, and
 * take twice as long to hand over a row.
 * @implements {AsyncIterableIterator<Row>}
 */
class Rows {
  #batches;
  /** @type {Row[]} */
  #rows = [];
  #at = 0;
  /** @type {Promise<any>} */
  #last = Promise.resolve();

  constructor(/** @type {AsyncGenerator<Row[], void>} */ batches) {
    this.#batches = batches;
  }

  [Symbol.asyncIterator]() {
    return this;
  }

  /** @returns {Promise<IteratorResult<Row, undefined>>} */
  next() {
    if (this.#at < this.#rows.length) {
      return Promise.resolve({ value: this.#rows[this.#at++], done: false });
    }
    // Reads that wait for a batch take turns.
    this.#last = this.#last.then(() => this.#take());
    return this.#last;
  }

  async #take() {
    while (this.#at >= this.#rows.length) {
      const { value, done } = await this.#batches.next();
      if (done) return { value: undefined, done };
      this.#rows = value;
      this.#at = 0;
    }
    return { value: this.#rows[this.#at++], done: false };
  }

  async return() {
    this.#rows = [];
    await this.#batches.return();
    return { value: undefined, done: true };
  }
}

/** @implements {QueryOf<Row>} */
class Query {
  #request;
  #signal;
  #read = false;

  constructor(/** @type {object} */ request, /** @type {AbortSignal=} */ signal) {
    this.#request = request;
    this.#signal = signal;
  }

  /**
   * @template T
   * @param {(request: object, signal?: AbortSignal) => T} how
   */
  #once(how) {
    if (this.#read) throw new TypeError('This query was read before: call query() again.');
    this.#read = true;
    return how(this.#request, this.#signal);
  }

  [Symbol.asyncIterator]() {
    return new Rows(this.#once(rowBatches));
  }

  async all() {
    const batches = [];
    for await (const rows of this.#once(rowBatches)) batches.push(rows);
    return batches.flat();
  }

  columns() {
    return this.#once(columnBatches);
  }
}

/**
 * What the add-on is asked to run: `Request` of `rust/wcol-nodejs/src/run.rs`, without its form.
 * @param {Tables} tables
 * @param {string} sql
 * @param {Options} options
 */
function request(tables, sql, { threads, memory }) {
  const named = Object.entries(tables).map(([name, given]) => {
    const { files, types = {} } =
      typeof given === 'string' || Array.isArray(given) ? { files: given } : given;
    return [name, { files: [files].flat(), types }];
  });
  if (named.length === 0) throw new TypeError('A query reads at least one table.');
  if (typeof sql !== 'string') throw new TypeError('The SQL must be a string.');
  for (const [name, value] of Object.entries({ threads, memory })) {
    if (value !== undefined && !(Number.isSafeInteger(value) && value > 0)) {
      throw new TypeError(`${name} must be a whole number above 0.`);
    }
  }
  return { tables: Object.fromEntries(named), sql, threads, memory };
}

/**
 * @param {Tables} tables
 * @param {string} sql
 * @param {Options} [options]
 * @returns {any}
 */
export function query(tables, sql, options = {}) {
  return new Query(request(tables, sql, options), options.signal);
}
