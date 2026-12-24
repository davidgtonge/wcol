/**
 * The query worker: WCOL's coordinator Wasm in a Web Worker. It compiles the module once,
 * streamed beside this script, and runs one query at a time on fresh instances of it
 * (`runBrowserQuery`), keeping URLs' footers between queries (`footerCache`).
 */

import { instantiateWasm } from "../runtime/host/wasm.ts";
import type { PageMessage, QueryAnswer, QueryMessage, WorkerMessage } from "./protocol.ts";
import { browserProfile } from "./profile.ts";
import { runBrowserQuery, type QueryWasm } from "./query.ts";
import { blobSource, footerCache, FOOTER_CACHE_BYTES, urlSource } from "./source.ts";
import { deleteLeftSpill, openSpillFile } from "./spill.ts";
import { startThreads } from "./threads.ts";
import { messageYield } from "./yield.ts";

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
  if (!response.ok) throw new Error(`${name}: ${response.status} ${response.statusText}`);
  return WebAssembly.compileStreaming(response);
}

const yieldNow = messageYield();

const post = (message: WorkerMessage) => self.postMessage(message);

/** Settles the question the running query waits on; one query runs at a time. */
let confirmed: (goOn: boolean) => void = () => {};

async function answer(message: QueryMessage): Promise<QueryAnswer> {
  const profile = browserProfile({ memoryBytes: message.memoryBytes, rowCap: message.rowCap, threads: message.threads });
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
  const { text, stats } = await runBrowserQuery(wasm, profile, request, source, footers, yieldNow, openSpillFile, confirmDownload, () => startThreads(profile.threads, module));
  const parsed = JSON.parse(text) as { columns: string[]; rows: unknown[][]; truncated?: boolean };
  return { columns: parsed.columns, rows: parsed.rows, truncated: parsed.truncated === true, stats };
}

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
      post({ kind: "error", id, error: error instanceof Error ? error.message : String(error) });
    }
  });
});
