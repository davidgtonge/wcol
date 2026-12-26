/**
 * The query worker, and each thread it starts for a query (`thread.ts`), which is this script again
 * so that a page serves one: WCOL's coordinator Wasm in a Web Worker. It compiles the module once,
 * streamed beside this script, and runs one query at a time on fresh instances of it
 * (`runBrowserQuery`), keeping URLs' footers between queries (`footerCache`).
 */

import { instantiateWasm } from "../runtime/host/wasm.ts";
import type { Port } from "./calls.ts";
import type { PageMessage, QueryAnswer, QueryMessage, WorkerMessage } from "./protocol.ts";
import { browserProfile, defaultThreads } from "./profile.ts";
import { runBrowserQuery, type QueryWasm } from "./query.ts";
import { blobSource, footerCache, FOOTER_CACHE_BYTES, urlSource } from "./source.ts";
import { deleteLeftSpill, hasPrivateStorage, openSpillFile } from "./spill.ts";
import { runThread } from "./thread.ts";
import { canRunThreads, startThreads, type OpenThread } from "./threads.ts";
import { messageYield } from "./yield.ts";
import { errorReceipt, WcolError } from "../runtime/error-class.ts";

let compiled: Promise<WebAssembly.Module> | undefined;
const footers = footerCache(FOOTER_CACHE_BYTES);

/**
 * The module, compiled once while it downloads; each query instantiates its own. A download that
 * fails is not kept: the next query tries again.
 */
function compiledModule(): Promise<WebAssembly.Module> {
  compiled ??= compile("wcol_coordinator.wasm").catch((error: unknown) => {
    compiled = undefined;
    throw error;
  });
  return compiled;
}

async function compile(name: string): Promise<WebAssembly.Module> {
  const response = await fetch(new URL(name, import.meta.url));
  if (!response.ok) throw new WcolError("retryable", `${name}: ${response.status} ${response.statusText}`);
  return WebAssembly.compileStreaming(response);
}

const yieldNow = messageYield();

const post = (message: WorkerMessage) => self.postMessage(message);

/** This script's name for a worker of its own that runs a query's thread. */
const THREAD = "wcol-thread";

/** The query worker, as a thread of it sees it. */
const queryPort: Port = {
  postMessage: (message, transfer) => self.postMessage(message, { transfer }),
  addEventListener: (type, listener) => self.addEventListener(type, listener),
};

// A thread whose script fails is `retryable`, as a query worker that fails is (`client.ts`): the
// event says only that it stopped, not whether a fault of ours or the browser's stopped it.
const openThread: OpenThread = (failed) => {
  const worker = new Worker(import.meta.url, { type: "module", name: THREAD });
  worker.addEventListener("error", (event) => failed(new WcolError("retryable", `a query thread failed: ${event.message || "it did not load"}`)));
  return worker;
};

function threadsOf({ threads, memoryBytes }: QueryMessage): number {
  if (canRunThreads()) return threads ?? defaultThreads(navigator.hardwareConcurrency, memoryBytes);
  if (threads !== undefined && threads > 1) throw new WcolError("refused", "this browser cannot run a query on threads: it does not pass streams between workers");
  return 1;
}

/** Settles the question the running query waits on; one query runs at a time. */
let confirmed: (goOn: boolean) => void = () => {};

async function answer(message: QueryMessage): Promise<QueryAnswer> {
  const limits = { memoryBytes: message.memoryBytes, rowCap: message.rowCap };
  const count = threadsOf(message);
  // What the caller asked for is checked before the module is fetched.
  browserProfile({ ...limits, threads: count });
  const module = await compiledModule();
  const wasm: QueryWasm = () => instantiateWasm(module);
  const { source, location } =
    message.source.kind === "file"
      ? { source: blobSource(message.source.file), location: { kind: "file", name: message.source.name } as const }
      : { source: await urlSource(message.source.url), location: { kind: "url", url: message.source.url } as const };
  const confirmDownload = (downloadBytes: number) =>
    new Promise<boolean>((resolve) => {
      confirmed = resolve;
      post({ kind: "confirm", id: message.id, downloadBytes });
    });
  const request = { sql: message.sql, table: message.table, location };
  const start = () => startThreads(count, module, openThread, message.source.kind === "file" ? message.source.file : undefined);
  const { text, stats } = await runBrowserQuery({ wasm, limits, request, source, footer: footers, yieldNow, openSpill: (await hasPrivateStorage()) ? openSpillFile : null, confirmDownload, threads: { count, start } });
  const parsed = JSON.parse(text) as { columns: string[]; rows: unknown[][]; truncated?: boolean };
  return { columns: parsed.columns, rows: parsed.rows, truncated: parsed.truncated === true, stats };
}

function runQueryWorker(): void {
  // Room on the disk, not what a query needs: one that fails to spill says why.
  void deleteLeftSpill().catch((error: unknown) => console.warn("old spill files could not be deleted", error));

  // One query at a time: each holds up to its whole memory budget.
  let queue: Promise<void> = Promise.resolve();

  self.addEventListener("message", (event: MessageEvent<PageMessage>) => {
    const message = event.data;
    if (message.kind === "confirmed") {
      confirmed(message.goOn);
      return;
    }
    const { id } = message;
    queue = queue.then(async () => {
      try {
        post({ kind: "answer", id, answer: await answer(message) });
      } catch (error) {
        post({ kind: "error", id, ...errorReceipt(error) });
        // A query that fails stops its threads where they are, with their spill files.
        void deleteLeftSpill().catch((error: unknown) => console.warn("old spill files could not be deleted", error));
      }
    });
  });
}

if (self.name === THREAD) runThread(queryPort, openSpillFile, yieldNow);
else runQueryWorker();
