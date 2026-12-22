/**
 * The query worker: WCOL's coordinator and node Wasm in one Web Worker. It compiles both
 * modules once, streamed beside this script, and runs one query at a time on fresh instances
 * of them (`runBrowserQuery`), keeping URLs' footers between queries (`footerCache`).
 */

import { instantiateWasm } from "../runtime/host/wasm.ts";
import type { QueryAnswer, QueryMessage, ReplyMessage } from "./protocol.ts";
import { browserProfile } from "./profile.ts";
import { runBrowserQuery, type QueryWasm } from "./query.ts";
import { blobSource, footerCache, FOOTER_CACHE_BYTES, urlSource } from "./source.ts";

let modules: Promise<QueryWasm> | undefined;
const footers = footerCache(FOOTER_CACHE_BYTES);

/**
 * Both modules, compiled once while they download; each query instantiates its own. A download
 * that fails is not kept: the next query tries again.
 */
function compiledWasm(): Promise<QueryWasm> {
  modules ??= Promise.all([compile("wcol_coordinator.wasm"), compile("wcol_node.wasm")]).then(
    ([coordinator, node]) => ({
      coordinator: () => instantiateWasm(coordinator),
      node: () => instantiateWasm(node),
    }),
    (error: unknown) => {
      modules = undefined;
      throw error;
    },
  );
  return modules;
}

async function compile(name: string): Promise<WebAssembly.Module> {
  const response = await fetch(new URL(name, import.meta.url));
  if (!response.ok) throw new Error(`${name}: ${response.status} ${response.statusText}`);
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

async function answer(message: QueryMessage): Promise<QueryAnswer> {
  const profile = browserProfile({ memoryBytes: message.memoryBytes, rowCap: message.rowCap });
  const wasm = await compiledWasm();
  const { source, location } =
    message.source.kind === "file"
      ? { source: blobSource(message.source.file), location: { kind: "file", name: message.source.name } as const }
      : { source: await urlSource(message.source.url), location: { kind: "url", url: message.source.url } as const };
  const { text, stats } = await runBrowserQuery(wasm, profile, { sql: message.sql, table: message.table, location }, source, footers, yieldNow);
  const parsed = JSON.parse(text) as { columns: string[]; rows: unknown[][]; truncated?: boolean };
  return { columns: parsed.columns, rows: parsed.rows, truncated: parsed.truncated === true, stats };
}

// One query at a time: each holds up to its whole memory budget.
let queue: Promise<void> = Promise.resolve();

self.addEventListener("message", (event: MessageEvent<QueryMessage>) => {
  const message = event.data;
  queue = queue.then(async () => {
    let reply: ReplyMessage;
    try {
      reply = { id: message.id, ok: true, answer: await answer(message) };
    } catch (error) {
      reply = { id: message.id, ok: false, error: error instanceof Error ? error.message : String(error) };
    }
    self.postMessage(reply);
  });
});
