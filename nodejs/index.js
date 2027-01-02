import { Connection } from './events.js';

export { WcolError } from './error.js';

/**
 * @import { Batch, Column, Connection as Connected, ConnectOptions, Files, Limits, Options, Param, Params, Query as QueryOf, Row, Table, Tables } from './index.d.ts'
 * @import { Answered } from './native.js'
 *
 * A result column as the add-on describes it: `Column` without its values.
 * @typedef {{ name: string, type: Column['type'], [detail: string]: unknown }} Named
 *
 * A column's three parts of a batch, as the add-on sends them (`column` of
 * `rust/wcol-nodejs/src/values.rs`): its NULLs, its values, and where each value of a text ends.
 * @typedef {[valid: ArrayBuffer, values: ArrayBuffer | string, ends: ArrayBuffer | undefined]} Parts
 *
 * A column of some of an answer's rows.
 * @typedef {{ column: Named, valid: Uint8Array, values: Parts[1], ends: Parts[2] }} Sent
 *
 * How an answer comes (`Answer` of `rust/wcol-nodejs/src/run.rs`).
 * @typedef {'rows' | 'columns' | 'arrow'} Form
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
 * @param {number} count
 * @param {Sent} sent its `ends` are where each value of a text ends, after a 0
 */
function valuesOf(count, { column: { type }, valid, values, ends }) {
  /** @type {(row: number) => Row[string]} */
  let value;
  if (typeof values === 'string') {
    const at = new Uint32Array(/** @type {ArrayBuffer} */ (ends));
    const text = (/** @type {number} */ row) => values.slice(at[row], at[row + 1]);
    // A sum past 64 bits comes as its digits.
    value = type === 'int64' ? (row) => BigInt(text(row)) : text;
  } else {
    const array = new ARRAYS[/** @type {keyof typeof ARRAYS} */ (type)](values);
    value =
      type === 'boolean'
        ? (row) => array[row] === 1
        : (row) => /** @type {number | bigint} */ (array[row]);
  }
  const out = /** @type {Row[string][]} */ (new Array(count));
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
  // oxlint-disable-next-line typescript/no-implied-eval -- the text is column names as JSON, and a compiled row is several times faster to make
  const made = new Function('columns', 'row', `return { ${fields.join(', ')} }`);
  return /** @type {(columns: Row[string][][], row: number) => Row} */ (made);
}

/**
 * An answer's events as batches, at least one. `reader` is asked once an answer, with its
 * columns, for what makes a batch of a count of rows and each column's parts. The one place that
 * reads an event.
 * @template T
 * @param {AsyncIterable<Answered>} events
 * @param {(named: Named[]) => (rows: number, columns: Sent[]) => T} reader
 * @returns {AsyncGenerator<T, void, void>}
 */
async function* batches(events, reader) {
  /** @type {Named[]} */
  let named = [];
  let read = reader(named);
  let empty = true;
  for await (const event of events) {
    if (event[0] === 'columns') {
      named = /** @type {Named[]} */ (JSON.parse(event[1]));
      read = reader(named);
      continue;
    }
    const [, rows, ...parts] = event;
    const columns = named.map((column, at) => {
      // Three a column, which an event's type cannot say.
      const [valid, values, ends] = /** @type {Parts} */ (parts.slice(3 * at, 3 * at + 3));
      return { column, valid: new Uint8Array(valid), values, ends };
    });
    yield read(rows, columns);
    empty = false;
  }
  if (empty) yield read(0, named.map(none));
}

/**
 * What the add-on would say of a column of no rows: a text and none of it, or no numbers.
 * @returns {Sent}
 */
const none = (/** @type {Named} */ column) => ({
  column,
  valid: new Uint8Array(0),
  ...(column.type in ARRAYS
    ? { values: new ArrayBuffer(0), ends: undefined }
    : { values: '', ends: new ArrayBuffer(4) }),
});

/** What makes a batch's rows, an array of them, for an answer of columns `named`. */
function rowsOf(/** @type {Named[]} */ named) {
  const make = rowMaker(distinct(named));
  return (/** @type {number} */ rows, /** @type {Sent[]} */ columns) => {
    const values = columns.map((sent) => valuesOf(rows, sent));
    return Array.from({ length: rows }, (_, row) => make(values, row));
  };
}

/**
 * A batch of typed arrays.
 * @param {number} rows
 * @param {Sent[]} columns
 * @returns {Batch}
 */
function batch(rows, columns) {
  const typed = columns.map((sent) => {
    const { column, valid, values } = sent;
    // Text is the one kind of column that comes as a string here, and has no typed array.
    const array = ARRAYS[/** @type {keyof typeof ARRAYS} */ (column.type)];
    return {
      ...column,
      valid,
      values: typeof values === 'string' ? valuesOf(rows, sent) : new array(values),
    };
  });
  return { rows, columns: /** @type {Column[]} */ (typed) };
}

/**
 * The bytes of an answer as an Arrow IPC stream, each batch's in an array of its own.
 * @param {AsyncIterable<Answered>} events
 */
async function* pieces(events) {
  for await (const event of events) {
    const [, , bytes] = /** @type {['batch', rows: number, bytes: ArrayBuffer]} */ (event);
    yield new Uint8Array(bytes);
  }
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
  /** @type {Promise<IteratorResult<Row, undefined>> | undefined} */
  #last;

  constructor(/** @type {AsyncGenerator<Row[], void>} */ batches) {
    this.#batches = batches;
  }

  [Symbol.asyncIterator]() {
    return this;
  }

  /** @returns {Promise<IteratorResult<Row, undefined>>} */
  next() {
    if (this.#at < this.#rows.length) {
      return Promise.resolve({ value: /** @type {Row} */ (this.#rows[this.#at++]), done: false });
    }
    // Reads that wait for a batch take turns. The first starts the query now, so that queries
    // run in the order they are read.
    this.#last = this.#last ? this.#last.then(() => this.#take()) : this.#take();
    return this.#last;
  }

  /** @returns {Promise<IteratorResult<Row, undefined>>} */
  async #take() {
    while (this.#at >= this.#rows.length) {
      // These are all read: let them go now, not once the next batch is here.
      this.#rows = [];
      const { value, done } = await this.#batches.next();
      if (done) return { value: undefined, done };
      this.#rows = value;
      this.#at = 0;
    }
    return { value: /** @type {Row} */ (this.#rows[this.#at++]), done: false };
  }

  /** @returns {Promise<IteratorReturnResult<undefined>>} */
  async return() {
    this.#rows = [];
    await this.#batches.return();
    return { value: undefined, done: true };
  }
}

/** @implements {QueryOf<Row>} */
class Query {
  #run;
  #read = false;

  /** @param {(form: Form) => AsyncIterable<Answered>} run gives its events */
  constructor(run) {
    this.#run = run;
  }

  #once(/** @type {Form} */ form) {
    if (this.#read) throw new TypeError('This query was read before: call query() again.');
    this.#read = true;
    return this.#run(form);
  }

  [Symbol.asyncIterator]() {
    return new Rows(batches(this.#once('rows'), rowsOf));
  }

  async all() {
    const all = [];
    for await (const rows of batches(this.#once('rows'), rowsOf)) all.push(rows);
    return all.flat();
  }

  columns() {
    return batches(this.#once('columns'), () => batch);
  }

  arrow() {
    return pieces(this.#once('arrow'));
  }
}

/**
 * A query whose rows are `R`: its caller says what they are, and nothing here checks it.
 * @template R
 * @param {(form: Form) => AsyncIterable<Answered>} run
 * @returns {QueryOf<R>}
 */
const queryOf = (run) => /** @type {QueryOf<R>} */ (/** @type {unknown} */ (new Query(run)));

/**
 * A connection to `tables`, as `index.d.ts` takes them, for `places` queries at once.
 * @param {Tables} tables
 * @param {Files} files
 * @param {number} places
 */
function opened(tables, { remote = false }, places) {
  if (typeof remote !== 'boolean') throw new TypeError('remote must be true or false.');
  const named = Object.entries(tables).map(([name, given]) => {
    const { files, types = {} } = /** @type {Table} */ (
      typeof given === 'string' || Array.isArray(given) ? { files: given } : given
    );
    return [name, [files].flat(), types];
  });
  if (named.length === 0) throw new TypeError('A query reads at least one table.');
  return new Connection(named, remote, places);
}

/** Refuses any of `counts`, options by their names, that is not one. */
function checkCounts(/** @type {{ [name: string]: number | undefined }} */ counts) {
  for (const [name, value] of Object.entries(counts)) {
    if (value !== undefined && !(Number.isSafeInteger(value) && value > 0)) {
      throw new TypeError(`${name} must be a whole number above 0.`);
    }
  }
}

/**
 * What each of `places` queries at once runs within, as the add-on takes it: an even part of
 * `threads`, if they are given, and of `memory`, or without that, of one of `parts` parts of what
 * the process may use.
 * @param {Limits} limits
 * @param {number} parts
 * @param {number} places
 */
function limitsOf({ threads, memory }, parts, places) {
  checkCounts({ threads, memory });
  return {
    threads: threads && Math.max(1, Math.floor(threads / places)),
    memory: memory === undefined ? { part: parts * places } : { bytes: Math.floor(memory / places) },
  };
}

/**
 * The value of parameter `name` with the type it has in SQL, as the add-on takes it
 * (`rust/wcol-nodejs/src/params.rs`): a whole number that a double tells from the next is an
 * integer, and any other a DOUBLE.
 * @param {string | number} name
 * @param {Param} value
 */
function given(name, value) {
  if (value === null) return 'null';
  if (typeof value === 'boolean') return { boolean: value };
  // Half of a surrogate pair is no character, and has no UTF-8.
  if (typeof value === 'string' && !/\p{Surrogate}/u.test(value)) return { text: value };
  if (typeof value === 'bigint' && BigInt.asIntN(64, value) === value) return { integer: `${value}` };
  if (Number.isSafeInteger(value)) return { integer: String(value) };
  if (Number.isFinite(value)) return { double: String(value) };
  if (value instanceof Date && value.getUTCFullYear() >= 1 && value.getUTCFullYear() <= 9999) {
    return { time: value.getTime() };
  }
  const may =
    'null, a boolean, a finite number, a bigint of 64 bits, a string of valid Unicode, or a Date ' +
    'of the years 1 to 9999';
  throw new TypeError(`The value of $${name} must be ${may}.`);
}

/**
 * What is asked, as the add-on takes it. The values are read now: their array may be another
 * query's by the time this one runs.
 * @param {string} sql
 * @param {Params} [params]
 */
function asked(sql, params = []) {
  if (typeof sql !== 'string') throw new TypeError('The SQL must be a string.');
  if (typeof params !== 'object' || params === null) {
    throw new TypeError('params must be an array of values, or an object of them by name.');
  }
  /** @type {(readonly [name: string | number, value: Param])[]} */
  const named = Array.isArray(params)
    ? // A `?` or `$1` is the parameter of that number. A hole reads as `undefined`.
      Array.from(params, (/** @type {Param} */ value, at) => /** @type {const} */ ([at + 1, value]))
    : Object.entries(params);
  const values = named.map(([name, value]) => /** @type {const} */ ([name, given(name, value)]));
  return { sql, params: Object.fromEntries(values) };
}

/**
 * @param {Tables} tables
 * @param {ConnectOptions} [options]
 * @returns {Connected}
 */
export function connect(tables, { concurrency = 1, ...options } = {}) {
  checkCounts({ concurrency });
  const connection = opened(tables, options, concurrency);
  // No more of its queries run together, so they may use more than each of `query`'s.
  const limits = limitsOf(options, 2, concurrency);
  return {
    query(sql, { params, signal } = {}) {
      const request = { ...asked(sql, params), ...limits };
      return queryOf((form) => connection.events({ ...request, form }, signal));
    },
    close: () => connection.close(),
  };
}

/**
 * @template [R=Row]
 * @param {Tables} tables
 * @param {string} sql
 * @param {Options} [options]
 * @returns {QueryOf<R>}
 */
export function query(tables, sql, { params, signal, ...options } = {}) {
  const connection = opened(tables, options, 1);
  const request = { ...asked(sql, params), ...limitsOf(options, 4, 1) };
  return queryOf(async function* (form) {
    try {
      yield* connection.events({ ...request, form }, signal);
    } finally {
      void connection.close();
    }
  });
}
