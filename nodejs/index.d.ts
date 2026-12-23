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

/** The tables a query reads, by their names in the SQL. */
export interface Tables {
  [name: string]: string | readonly string[] | Table;
}

export interface Table {
  /** Paths of its files, at most 128, which have the same columns. */
  files: string | readonly string[];
  /**
   * Integer columns that hold days or seconds since 1970, where the file does not say so. Of a
   * CSV file, only columns to read as text, `VARCHAR`.
   */
  types?: { [column: string]: 'DATE' | 'TIMESTAMP_S' | 'VARCHAR' };
}

export interface Options {
  /** Threads that run the query. Default: one for each core. */
  threads?: number;
  /**
   * Bytes this query may use. Past it, a query writes to temporary files, or is refused if it
   * cannot. Default: a quarter of what the process may use. Each query has its own.
   */
  memory?: number;
  /** Ends the query: its reader then gets `signal.reason`. */
  signal?: AbortSignal;
}

/** A query's answer. A loop that ends early stops the query. */
export interface Query<R = Row> extends AsyncIterable<R> {
  /** Every row, in memory. */
  all(): Promise<R[]>;
  /** The answer in batches of typed arrays. */
  columns(): AsyncIterableIterator<Batch>;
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
    /** A file that is not there, or not Parquet or CSV, or data that is not valid. */
    | 'WCOL_BAD_INPUT'
    /** The machine failed it, such as a full disk: it may work another time. */
    | 'WCOL_RETRYABLE'
    /** A fault in WCOL. */
    | 'WCOL_BUG'
    /** Thrown by the import: WCOL does not run on this machine. */
    | 'WCOL_UNSUPPORTED_PLATFORM';
}
