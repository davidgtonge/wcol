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
import { errorReceipt, WcolError } from "../runtime/error-class.ts";

let compiled: Promise<QueryWasm> | undefined;
const footers = footerCache(FOOTER_CACHE_BYTES);

/**
 * The module, compiled once while it downloads; each query instantiates its own. A download that
 * fails is not kept: the next query tries again.
 */
function compiledWasm(): Promise<QueryWasm> {
  compiled ??= compile("wcol_coordinator.wasm").then(
    (module) => () => instantiateWasm(module),
    (error: unknown) => {
      compiled = undefined;
      throw error;
    },
  );
  return compiled;
}

async function compile(name: string): Promise<WebAssembly.Module> {
  const response = await fetch(new URL(name, import.meta.url));
  if (!response.ok) throw new WcolError("retryable", `${name}: ${response.status} ${response.statusText}`);
  return WebAssembly.compileStreaming(response);
}

/**
 * A yield to the event loop that is not clamped: `setTimeout` waits 4 ms once nested, and
 * the tasks yield every few steps. A message to ourselves is a fresh task with no delay.
 */
function messageYield(): () => Promise<void> {
  const channel = new MessageChannel();
  const waiting: (() => void)[] = [];
  channel.port1.onmessage = () => waiting.shift()?.();
  return () =>
    new Promise((resolve) => {
      waiting.push(resolve);
      channel.port2.postMessage(null);
    });
}

const yieldNow = messageYield();

const post = (message: WorkerMessage) => self.postMessage(message);

/** Settles the question the running query waits on; one query runs at a time. */
let confirmed: (goOn: boolean) => void = () => {};

async function answer(message: QueryMessage): Promise<QueryAnswer> {
  const profile = browserProfile({ memoryBytes: message.memoryBytes, rowCap: message.rowCap });
  const wasm = await compiledWasm();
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
  const { text, stats } = await runBrowserQuery(wasm, profile, request, source, footers, yieldNow, openSpillFile, confirmDownload);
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
      post({ kind: "error", id, ...errorReceipt(error) });
    }
  });
});
