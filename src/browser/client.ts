/**
 * The page's API: `query(sql, source)` runs a SQL query over one Parquet file in a Web Worker
 * and resolves with its rows. The source is a `File` or `Blob` (read in slices) or the URL of
 * a server that answers range requests.
 */

import type { QueryAnswer, QueryMessage, ReplyMessage } from "./protocol.ts";

export type { QueryAnswer } from "./protocol.ts";
export type { QueryStats } from "./query.ts";

export type QueryOptions = {
  /** The name the SQL reads the source as; `hits` unless set. */
  table?: string;
  /** Wasm memory the query may use: 64 MiB to 4 GiB, 1 GiB unless set. */
  memoryBytes?: number;
  /** Rows the answer may hold; 10,000 unless set. */
  rowCap?: number;
};

export type Wcol = {
  query(sql: string, source: Blob | string, options?: QueryOptions): Promise<QueryAnswer>;
  /** Stops the worker; queries still running fail. */
  terminate(): void;
};

/** A client with its own worker, `worker.js` beside this script unless `workerUrl` says. */
export function createWcol(workerUrl: string | URL = new URL("./worker.js", import.meta.url)): Wcol {
  const worker = new Worker(workerUrl, { type: "module" });
  const pending = new Map<number, { resolve: (answer: QueryAnswer) => void; reject: (error: Error) => void }>();
  let nextId = 1;
  const failAll = (error: Error) => {
    for (const { reject } of pending.values()) reject(error);
    pending.clear();
  };
  worker.addEventListener("message", (event: MessageEvent<ReplyMessage>) => {
    const reply = event.data;
    const waiter = pending.get(reply.id);
    if (!waiter) return;
    pending.delete(reply.id);
    if (reply.ok) waiter.resolve(reply.answer);
    else waiter.reject(new Error(reply.error));
  });
  worker.addEventListener("error", (event) => failAll(new Error(`query worker failed: ${event.message || "it did not load"}`)));
  return {
    query: (sql, source, options = {}) =>
      new Promise((resolve, reject) => {
        const id = nextId++;
        pending.set(id, { resolve, reject });
        const message: QueryMessage = {
          id,
          sql,
          table: options.table ?? "hits",
          source:
            typeof source === "string"
              ? { kind: "url", url: new URL(source, location.href).href }
              : { kind: "file", file: source, name: source instanceof File ? source.name : "blob.parquet" },
          memoryBytes: options.memoryBytes,
          rowCap: options.rowCap,
        };
        worker.postMessage(message);
      }),
    terminate: () => {
      worker.terminate();
      failAll(new Error("the query worker was stopped"));
    },
  };
}
