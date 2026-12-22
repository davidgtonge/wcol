/**
 * The page's client and its query worker, the worker in a thread of its own as a Web Worker is:
 * the question before a download, and stopping a query, which is how the page cancels one.
 */
import assert from "node:assert/strict";
import fs from "node:fs";
import type http from "node:http";
import type { AddressInfo } from "node:net";
import path from "node:path";
import { after, before, test, type TestContext } from "node:test";
import { Worker as Thread } from "node:worker_threads";
import esbuild from "esbuild";
import { createWcol, type Wcol } from "../src/browser/client.ts";
import { ROOT } from "../scripts/harness.ts";
import { rangeServer } from "../scripts/serve-browser.ts";

/** What the query worker uses of a Web Worker's global scope, over its thread's port. */
const SELF = `const { parentPort } = require("node:worker_threads");
globalThis.self = {
  addEventListener: (type, listener) => parentPort.on(type, (data) => listener({ data })),
  postMessage: (message) => parentPort.postMessage(message),
};`;

/** What the client uses of a Web Worker, over a thread that runs the script it is given. */
class ThreadWorker {
  readonly #thread: Thread;
  constructor(script: string) {
    this.#thread = new Thread(script, { eval: true });
  }
  addEventListener(type: "message" | "error", listener: (event: { data?: unknown; message?: string }) => void): void {
    if (type === "message") this.#thread.on("message", (data: unknown) => listener({ data }));
    else this.#thread.on("error", (error) => listener({ message: String(error) }));
  }
  postMessage(message: unknown): void {
    this.#thread.postMessage(message);
  }
  terminate(): void {
    void this.#thread.terminate();
  }
}

let server: http.Server;
let hits: string;
/** The query worker's script, bundled as the page's is. */
let worker: string;
const COUNT = "SELECT COUNT(*) FROM hits WHERE AdvEngineID <> 0";
/** Seconds of work, so that it still runs when it is stopped. */
const SLOW = "SELECT REGEXP_REPLACE(Referer, '^https?://(?:www\\.)?([^/]+)/.*$', '\\1') AS k, COUNT(DISTINCT URL), MIN(Title) FROM hits GROUP BY k";

before(async () => {
  server = rangeServer([
    { prefix: "/data/", dir: path.join(ROOT, "data") },
    { prefix: "/", dir: path.join(ROOT, "rust/target/wasm32-unknown-unknown/release") },
  ]);
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const site = `http://127.0.0.1:${(server.address() as AddressInfo).port}/`;
  hits = `${site}data/hits_subset_500k.parquet`;
  const bundle = await esbuild.build({
    entryPoints: [path.join(ROOT, "src/browser/worker.ts")],
    bundle: true,
    format: "iife",
    target: "es2022",
    define: { "import.meta.url": JSON.stringify(site) },
    banner: { js: SELF },
    write: false,
  });
  worker = bundle.outputFiles[0]?.text ?? assert.fail("no bundle");
  Object.assign(globalThis, { Worker: ThreadWorker, location: { href: hits } });
});
after(() => server.close());

/** A client of its own worker, which ends with test `t` if it has not before. */
function clientFor(t: TestContext): Wcol {
  const wcol = createWcol(worker);
  t.after(() => wcol.terminate());
  return wcol;
}

test("a query waits for its download to be confirmed, and ends if it is not", async (t) => {
  const wcol = clientFor(t);
  const asked: number[] = [];
  const confirmDownload = (goOn: boolean) => async (bytes: number) => {
    asked.push(bytes);
    return goOn;
  };
  await assert.rejects(wcol.query(COUNT, hits, { confirmDownload: confirmDownload(false) }), /its download was turned down/);
  const { rows, stats } = await wcol.query(COUNT, hits, { confirmDownload: confirmDownload(true) });
  assert.equal(rows.length, 1);
  assert.equal(asked.length, 2);
  // Its footer was kept from the query turned down.
  assert.equal(stats.bytesRead, asked[1]);
  const failing = () => Promise.reject(new Error("no one to ask"));
  await assert.rejects(wcol.query(COUNT, hits, { confirmDownload: failing }), /no one to ask/);
  assert.deepEqual((await wcol.query(COUNT, hits)).rows, rows, "a query with no one to ask runs");
  const file = new Blob([fs.readFileSync(path.join(ROOT, "data/hits_subset_500k.parquet"))]);
  const local = () => assert.fail("a file here downloads nothing");
  assert.deepEqual((await wcol.query(COUNT, file, { confirmDownload: local })).rows, rows);
});

test("a stopped worker's query fails at once, while it waits or runs, and another worker answers the next", async (t) => {
  const waiting = clientFor(t);
  const stopWhenAsked = async () => {
    waiting.terminate();
    return true;
  };
  await assert.rejects(waiting.query(SLOW, hits, { confirmDownload: stopWhenAsked }), /the query worker was stopped/);

  const running = clientFor(t);
  const stopSoon = async () => {
    setTimeout(() => running.terminate(), 50);
    return true;
  };
  await assert.rejects(running.query(SLOW, hits, { confirmDownload: stopSoon }), /the query worker was stopped/);

  assert.equal((await clientFor(t).query(COUNT, hits)).rows.length, 1);
});
