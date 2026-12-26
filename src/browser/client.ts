/**
 * The page's API: `query(sql, source)` runs a SQL query over one Parquet file in a Web Worker
 * and resolves with its rows. The source is a `File` or `Blob` (read in slices) or the URL of
 * a server that answers range requests.
 */

import type { PageMessage, QueryAnswer, WorkerMessage } from "./protocol.ts";
import { WcolError } from "../runtime/error-class.ts";

export type { QueryAnswer } from "./protocol.ts";
export type { QueryStats } from "./query.ts";

export type QueryOptions = {
  /** The name the SQL reads the source as; `hits` unless set. */
  table?: string;
  /** Wasm memory the query may use: 64 MiB to 4 GiB, 1 GiB unless set. */
  memoryBytes?: number;
  /**
   * Web Workers the query's scans and groups are shared between, 1 to 8. Unless set, up to 4, as
   * the machine has cores and the query 256 MiB for each; 1 where the browser passes no streams
   * between workers.
   */
  threads?: number;
  /** Rows the answer may hold; 10,000 unless set. */
  rowCap?: number;
  /**
   * Asked before each graph of the query that reads its URL, with the bytes the graph's plan may
   * read of it: false ends the query there. A query runs unasked without it.
   */
  confirmDownload?: (bytes: number) => boolean | Promise<boolean>;
};

type Waiter = {
  resolve: (answer: QueryAnswer) => void;
  reject: (error: unknown) => void;
  confirmDownload: NonNullable<QueryOptions["confirmDownload"]>;
};

export type Wcol = {
  query(sql: string, source: Blob | string, options?: QueryOptions): Promise<QueryAnswer>;
  /** Stops the worker; queries still running fail. */
  terminate(): void;
};

/** A client with its own worker, `worker.js` beside this script unless `workerUrl` says. */
export function createWcol(workerUrl: string | URL = new URL("./worker.js", import.meta.url)): Wcol {
  const worker = new Worker(workerUrl, { type: "module" });
  const post = (message: PageMessage) => worker.postMessage(message);
  const pending = new Map<number, Waiter>();
  let nextId = 1;
  const failAll = (error: Error) => {
    for (const { reject } of pending.values()) reject(error);
    pending.clear();
  };
  const confirm = async (id: number, bytes: number, waiter: Waiter) => {
    let goOn = false;
    try {
      goOn = await waiter.confirmDownload(bytes);
    } catch (error) {
      waiter.reject(error);
    }
    post({ kind: "confirmed", id, goOn });
  };
  worker.addEventListener("message", (event: MessageEvent<WorkerMessage>) => {
    const message = event.data;
    const waiter = pending.get(message.id);
    if (!waiter) return;
    if (message.kind === "confirm") {
      void confirm(message.id, message.downloadBytes, waiter);
      return;
    }
    pending.delete(message.id);
    if (message.kind === "answer") waiter.resolve(message.answer);
    else waiter.reject(new WcolError(message.errorClass, message.error));
  });
  worker.addEventListener("error", (event) => failAll(new WcolError("retryable", `query worker failed: ${event.message || "it did not load"}`)));
  return {
    query: (sql, source, options = {}) =>
      new Promise((resolve, reject) => {
        const id = nextId++;
        pending.set(id, { resolve, reject, confirmDownload: options.confirmDownload ?? (() => true) });
        post({
          kind: "query",
          id,
          sql,
          table: options.table ?? "hits",
          source:
            typeof source === "string"
              ? { kind: "url", url: new URL(source, location.href).href }
              : { kind: "file", file: source, name: source instanceof File ? source.name : "blob.parquet" },
          memoryBytes: options.memoryBytes,
          threads: options.threads,
          rowCap: options.rowCap,
        });
      }),
    terminate: () => {
      worker.terminate();
      failAll(new WcolError("retryable", "the query worker was stopped"));
    },
  };
}
