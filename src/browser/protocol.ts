/** Messages between the page's `createWcol` client and the query worker. */

import type { ErrorReceipt } from "../runtime/error-class.ts";
import type { QueryStats } from "./query.ts";

/** A query's source as posted to the worker: a file (posted without copying) or a URL. */
export type PostedSource = { kind: "file"; file: Blob; name: string } | { kind: "url"; url: string };

export type QueryMessage = {
  kind: "query";
  id: number;
  sql: string;
  /** The name the SQL reads the source as. */
  table: string;
  source: PostedSource;
  memoryBytes?: number;
  threads?: number;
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

/** What the worker posts of query `id`: its end, or a question it waits on, which `confirmed` answers. */
export type WorkerMessage =
  | { kind: "answer"; id: number; answer: QueryAnswer }
  | ({ kind: "error"; id: number } & ErrorReceipt)
  | { kind: "confirm"; id: number; downloadBytes: number };

export type PageMessage = QueryMessage | { kind: "confirmed"; id: number; goOn: boolean };
