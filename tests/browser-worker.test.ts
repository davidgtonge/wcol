/**
 * The query worker's own script in Node: the worker's `self`, its Wasm downloads and its
 * message channel are stood in for here, and everything behind them is the real code.
 */
import assert from "node:assert/strict";
import fs, { openAsBlob } from "node:fs";
import path from "node:path";
import { after, before, test } from "node:test";
import type { QueryMessage, ReplyMessage } from "../src/browser/protocol.ts";
import { ROOT } from "../scripts/harness.ts";

const wasmDir = path.join(ROOT, "rust/target/wasm32-unknown-unknown/release");
const SAMPLE = path.join(ROOT, "data/hits_subset_500k.parquet");

const real = { fetch: globalThis.fetch, MessageChannel: globalThis.MessageChannel };
const channels: MessageChannel[] = [];

after(() => {
  Object.assign(globalThis, real);
  // An open port keeps the process alive.
  for (const channel of channels) channel.port1.close();
});

let online = false;
let downloads = 0;
let ask: (event: { data: QueryMessage }) => void = () => assert.fail("the worker does not listen");
let answered: (reply: ReplyMessage) => void = () => undefined;

before(async () => {
  Object.assign(globalThis, {
    self: {
      addEventListener: (_type: "message", listener: typeof ask) => void (ask = listener),
      postMessage: (reply: ReplyMessage) => answered(reply),
    },
    MessageChannel: class extends real.MessageChannel {
      constructor() {
        super();
        channels.push(this);
      }
    },
    fetch: async (url: URL) => {
      downloads += 1;
      if (!online) throw new TypeError("Failed to fetch");
      const bytes = fs.readFileSync(path.join(wasmDir, path.basename(url.pathname)));
      return new Response(bytes, { headers: { "content-type": "application/wasm" } });
    },
  });
  await import("../src/browser/worker.ts");
});

async function query(id: number, sql = "SELECT COUNT(*) FROM hits", memoryBytes?: number): Promise<ReplyMessage> {
  const file = await openAsBlob(SAMPLE);
  return new Promise((resolve) => {
    answered = resolve;
    ask({ data: { id, sql, table: "hits", source: { kind: "file", file, name: "hits.parquet" }, memoryBytes } });
  });
}

test("a query after a failed Wasm download downloads it again", async () => {
  assert.deepEqual(await query(1), { id: 1, ok: false, error: "Failed to fetch" });
  online = true;
  const second = await query(2);
  assert.ok(second.ok, JSON.stringify(second));
  assert.deepEqual(second.answer.rows, [[500_000]]);
  // Both modules, compiled once: a third query downloads nothing.
  const before = downloads;
  assert.ok((await query(3)).ok);
  assert.equal(downloads, before);
});

test("the query after one stopped for its memory runs", async () => {
  online = true;
  const groups = "SELECT WatchID, URL, Title, COUNT(*) AS c FROM hits GROUP BY WatchID, URL, Title ORDER BY c DESC LIMIT 1";
  const stopped = await query(1, groups, 64 * 1024 * 1024);
  assert.ok(!stopped.ok && /was stopped: it needs more than its 64 MiB memory budget/.test(stopped.error), JSON.stringify(stopped));
  const next = await query(2);
  assert.ok(next.ok, JSON.stringify(next));
  assert.deepEqual(next.answer.rows, [[500_000]]);
});
