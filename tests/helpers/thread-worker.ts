/** A query's thread in a Node worker (`threads.ts`): the browser's own, on this host's port and disk. */
import { parentPort } from "node:worker_threads";
import type { Port } from "../../src/browser/calls.ts";
import { runThread } from "../../src/browser/thread.ts";
import { openNodeSpillFile } from "./spill-file.ts";

if (!parentPort) throw new Error("a thread runs in a worker");
runThread(parentPort as unknown as Port, openNodeSpillFile, () => new Promise((resolve) => setImmediate(resolve)));
