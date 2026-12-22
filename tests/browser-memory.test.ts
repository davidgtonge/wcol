/**
 * One Web Worker runs all of a page's queries (`src/browser/worker.ts`), each on fresh Wasm
 * instances (`runBrowserQuery`): once a query has ended, nothing may hold its memory.
 */
import assert from "node:assert/strict";
import { openAsBlob } from "node:fs";
import path from "node:path";
import { test } from "node:test";
import { browserProfile } from "../src/browser/profile.ts";
import { runBrowserQuery } from "../src/browser/query.ts";
import { blobSource, footerCache } from "../src/browser/source.ts";
import { instantiateCoordinatorWasm, instantiateNodeWasm } from "../src/runtime/host/wasm-node.ts";
import { ROOT } from "../scripts/harness.ts";
import { stillHeld } from "./helpers/collect-garbage.ts";

test("a query's Wasm memory goes when it ends", async () => {
  const memories: WeakRef<WebAssembly.Memory>[] = [];
  const watched =
    <T extends { memory: WebAssembly.Memory }>(make: () => Promise<T>) =>
    async (): Promise<T> => {
      const instance = await make();
      memories.push(new WeakRef(instance.memory));
      return instance;
    };
  const wasm = { coordinator: watched(instantiateCoordinatorWasm), node: watched(instantiateNodeWasm) };
  const source = blobSource(await openAsBlob(path.join(ROOT, "data/hits_subset_500k.parquet")));
  const yieldNow = () => new Promise<void>((resolve) => setImmediate(resolve));
  for (const sql of [
    "SELECT COUNT(*) FROM hits",
    "SELECT SUM(AdvEngineID), AVG(ResolutionWidth) FROM hits",
    "SELECT RegionID, COUNT(*) AS c FROM hits GROUP BY RegionID ORDER BY c DESC LIMIT 3",
  ]) {
    await runBrowserQuery(wasm, browserProfile(), { sql, table: "hits", location: { kind: "file", name: "hits.parquet" } }, source, footerCache(0), yieldNow);
  }
  assert.ok(memories.length >= 3, `${memories.length} instances`);
  assert.equal(await stillHeld(memories), 0, `of ${memories.length} instances`);
});
