/**
 * Ask `sql` of tables of Parquet or CSV files. Nothing runs until the answer is read, and it can be
 * read once: as rows, all at once, or as columns.
 *
 * ```js
 * for await (const row of query({ hits: 'hits.parquet' }, 'SELECT * FROM hits LIMIT 10')) {
 *   console.log(row);
 * }
 * ```
 */
export function query<R = Row>(tables: Tables, sql: string, options?: Options): Query<R>;

/**
 * Keep `tables` open for many queries, which start in the order they are first read, and run one at
 * a time unless `concurrency` says more. The first one opens the files.
 *
 * ```js
 * const db = connect({ hits: 'hits.parquet' });
 * const [count, first] = await Promise.all([
 *   db.query('SELECT COUNT(*) AS n FROM hits').all(),
 *   db.query('SELECT * FROM hits LIMIT 10').all(),
 * ]);
 * await db.close();
 * ```
 */
export function connect(tables: Tables, options?: ConnectOptions): Connection;

export interface Connection {
  /**
   * Ask `sql` of the tables, as they are when it starts. Reading the answer takes its place in the
   * queue, and the next query starts once this one has ended, failed or been stopped.
   *
   * So do not wait for a second query inside a loop over the rows of a first: once the first's
   * answer is large, each waits for the other. Read the first with `all()`. With `concurrency`, as
   * many such loops at once as that wait for each other too.
   *
   * `signal` ends it, or takes it out of the queue.
   */
  query<R = Row>(sql: string, options?: Asked): Query<R>;
  /**
   * Take no more queries, and close the files once the answers being read, or waited for, have
   * ended. A query read after this fails with `WCOL_CLOSED`.
   */
  close(): Promise<void>;
}

/** The tables a query reads, by their names in the SQL. */
export interface Tables {
  [name: string]: string | readonly string[] | Table;
}

export interface Table {
  /**
   * Paths of its files, which have the same columns. With `remote`, also Parquet files in S3,
   * `s3://bucket/name.parquet`, and at URLs.
   */
  files: string | readonly string[];
  /**
   * Integer columns that hold days or seconds since 1970, where the file does not say so. Of a
   * CSV file, only columns to read as text, `VARCHAR`.
   */
  types?: { [column: string]: 'DATE' | 'TIMESTAMP_S' | 'VARCHAR' };
}

export interface Limits {
  /**
   * Threads that run a query, and for `connect()`, all that run at once together. Default: one for
   * each core, for each query.
   */
  threads?: number;
  /**
   * Bytes a query may use, and for `connect()`, all that run at once together. Past it, a query
   * writes to temporary files, or is refused if it cannot. Default: half of what the process may use
   * for `connect()`, and a quarter for `query()`, each of which has its own.
   */
  memory?: number;
}

export interface Files {
  /**
   * `true` if the tables' files may be in S3 and at URLs too. Never set it where your users choose
   * the names: whoever does has this process send requests, from its network, and to S3 with its
   * credentials. Default: `false`, which refuses such a name.
   */
  remote?: boolean;
}

export interface Asked {
  /**
   * What the SQL's parameters stand for: an array for `?`, or for `$1`, `$2` and on, and an object
   * for `$name`. Each needs a value, and each value a parameter.
   *
   * ```js
   * db.query('SELECT * FROM hits WHERE Title = ? LIMIT ?', { params: [title, 10] });
   * db.query('SELECT * FROM hits WHERE Title = $title', { params: { title } });
   * ```
   */
  params?: Params;
  /** Ends the query: its reader then gets `signal.reason`. */
  signal?: AbortSignal;
}

export type Params = readonly Param[] | { readonly [name: string]: Param };

/**
 * A parameter's value, which is never read as SQL. Its type there:
 * - a `number` that is a safe integer is an INTEGER or BIGINT, and any other finite one a DOUBLE;
 * - a `bigint` of 64 bits is an INTEGER or BIGINT;
 * - a `Date` of the years 1 to 9999 is a TIMESTAMP, in UTC;
 * - a `string` is text, a `boolean` a BOOLEAN, and `null` is NULL.
 */
export type Param = null | boolean | number | bigint | string | Date;

export interface ConnectOptions extends Limits, Files {
  /**
   * Queries that run at once, at most: for short ones that would wait behind long ones. They read
   * the same open files. Each may use an even part of `memory`, and of `threads` if you give them,
   * also while it runs alone. Each has a thread at least, so with fewer `threads` than queries at
   * once, more than `threads` run. Default: 1.
   */
  concurrency?: number;
}

export interface Options extends Limits, Files, Asked {}

/** A query's answer. A loop that ends early stops the query. */
export interface Query<R = Row> extends AsyncIterable<R> {
  /** Every row, in memory. */
  all(): Promise<R[]>;
  /** The answer in batches of typed arrays. */
  columns(): AsyncIterableIterator<Batch>;
  /**
   * The answer as the bytes of an Arrow IPC stream, which `tableFromIPC` of `apache-arrow` reads,
   * a batch in each array. The first has the schema too, also of an answer of no rows. What each
   * type is there: https://github.com/davidgtonge/wcol/blob/main/docs/arrow.md#types-of-an-answer
   */
  arrow(): AsyncIterable<Uint8Array>;
}

/**
 * A row, by column name. What a value is follows from its column's type:
 * - `number` for INT8 to INT32, COUNT, FLOAT, DOUBLE and AVG;
 * - `bigint` for INT64 and every SUM of integers, however small;
 * - `string` for text, UUID, DECIMAL (`'12.50'`), DATE (`'2026-12-23'`), TIME and TIMESTAMP;
 * - `boolean` for BOOLEAN, and `null` for NULL.
 *
 * The second column named `a` is `a:1`.
 */
export interface Row {
  [column: string]: null | boolean | number | bigint | string;
}

/** Some of an answer's rows. An answer of no rows is one batch of none. */
export interface Batch {
  rows: number;
  /** One for each column of the query, in its order. */
  columns: Column[];
}

export type Column = {
  name: string;
  /** A byte a row: 0 where it is NULL, and its value then has no meaning. */
  valid: Uint8Array;
} & (
  | { type: 'boolean'; values: Uint8Array }
  | { type: 'int32'; values: Int32Array }
  /** Integers that a double holds exactly: counts, ranks, lengths, parts of a date. */
  | { type: 'int53'; values: Float64Array }
  | { type: 'int64'; values: BigInt64Array }
  | { type: 'double'; values: Float64Array }
  | { type: 'text' | 'uuid'; values: (string | null)[] }
  /** Days since 1970-01-01. */
  | { type: 'date'; values: Int32Array }
  /** Units since midnight, or since 1970-01-01 00:00. `utc` where the file says it is UTC. */
  | {
      type: 'time' | 'timestamp';
      unit: 's' | 'ms' | 'us' | 'ns';
      utc: boolean;
      values: BigInt64Array;
    }
  /** Units of 10^-scale: 1250 of scale 2 is 12.50. */
  | { type: 'decimal'; scale: number; values: BigInt64Array }
);

/** Why a query failed. */
export class WcolError extends Error {
  code:
    /** WCOL does not run this query, or not within this memory. */
    | 'WCOL_REFUSED'
    /** A file that is not there, or not Parquet or CSV, data that is not valid, or text that is not SQL. */
    | 'WCOL_BAD_INPUT'
    /** The machine failed it, such as a full disk, or a file was written to: try again. */
    | 'WCOL_RETRYABLE'
    /** The connection was closed before this query was read. */
    | 'WCOL_CLOSED'
    /** A fault in WCOL. */
    | 'WCOL_BUG'
    /** Thrown by the import: WCOL does not run on this machine. */
    | 'WCOL_UNSUPPORTED_PLATFORM';
}
