/** A browser query's threads in Node: the browser's, each in a `worker_threads` worker. */
import fs from "node:fs";
import path from "node:path";
import { Worker, type Transferable } from "node:worker_threads";
import { startThreads, type OpenThread, type QueryThreads } from "../../src/browser/threads.ts";
import { ROOT } from "../../scripts/harness.ts";

const WASM = path.join(ROOT, "rust/target/wasm32-unknown-unknown/release/wcol_coordinator.wasm");

export const coordinatorModule = () => WebAssembly.compile(fs.readFileSync(WASM));

export const openNodeThread: OpenThread = (failed) => {
  // Node strips the types of a worker's script itself, and `WcolError` has a parameter property.
  const worker = new Worker(new URL("./thread-worker.ts", import.meta.url), { execArgv: [...process.execArgv, "--experimental-transform-types"] });
  worker.on("error", (error) => failed(error instanceof Error ? error : new Error(String(error))));
  return {
    postMessage: (message, transfer) => worker.postMessage(message, transfer as unknown as Transferable[]),
    addEventListener: (_type, listener) => void worker.on("message", (data: unknown) => listener({ data } as MessageEvent)),
    terminate: () => void worker.terminate(),
  };
};

export async function startNodeThreads(count: number, open = openNodeThread, file?: Blob): Promise<QueryThreads> {
  return startThreads(count, await coordinatorModule(), open, file);
}
