/** Messages between the page's `createWcol` client and the query worker. */

import type { QueryStats } from "./query.ts";

/** A query's source as posted to the worker: a file (posted without copying) or a URL. */
export type PostedSource = { kind: "file"; file: Blob; name: string } | { kind: "url"; url: string };

export type QueryMessage = {
  id: number;
  sql: string;
  /** The name the SQL reads the source as. */
  table: string;
  source: PostedSource;
  memoryBytes?: number;
  rowCap?: number;
};

export type QueryAnswer = {
  columns: string[];
  /** Cells as JSON gives them; 64-bit integers are strings, so none loses precision. */
  rows: unknown[][];
  /** Set when the answer stopped at the row cap. */
  truncated: boolean;
  stats: QueryStats;
};

export type ReplyMessage = { id: number; ok: true; answer: QueryAnswer } | { id: number; ok: false; error: string };
