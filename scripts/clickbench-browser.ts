/**
 * The ClickBench queries as the browser runs them, in Node: the browser profile, the shared job
 * flow and the in-process adapter, over a local Parquet file, each answer checked against
 * DuckDB. Only the Wasm loaders and the file reads are Node's.
 *
 *   npm run clickbench:browser [-- file.parquet]
 *
 * `BROWSER_MEMORY_MIB` sets the budget (default 1024), `BROWSER_THREADS` the threads (default 1); `CLICKBENCH_ONLY=Q1,Q2` picks queries.
 */
import fs from "node:fs/promises";
import path from "node:path";
import { browserProfile } from "../src/browser/profile.ts";
import { runBrowserQuery } from "../src/browser/query.ts";
import { footerCache, FOOTER_CACHE_BYTES } from "../src/browser/source.ts";
import { instantiateCoordinatorWasm } from "../src/runtime/host/wasm-node.ts";
import { openNodeSpillFile } from "../tests/helpers/spill-file.ts";
import { startNodeThreads } from "../tests/helpers/threads.ts";
import { clickbenchQueries } from "./clickbench-catalog.ts";
import { expectedSql, oracleFor, rowsMatch } from "./clickbench-oracle.ts";
import { assert, asText, localDuckDb, ROOT } from "./harness.ts";

const parquet = process.argv[2] ?? path.join(ROOT, "data/hits_subset_500k.parquet");
const only = (process.env.CLICKBENCH_ONLY ?? "").split(",").filter(Boolean);
const threads = Number(process.env.BROWSER_THREADS ?? 1);
const profile = browserProfile({ memoryBytes: Number(process.env.BROWSER_MEMORY_MIB ?? 1024) * 1024 * 1024, threads });

const file = await fs.open(parquet, "r");
const size = (await file.stat()).size;
const source = {
  size,
  read: async (offset: number, length: number) => {
    const out = new Uint8Array(length);
    const { bytesRead } = await file.read(out, 0, length, offset);
    if (bytesRead !== length) throw new Error(`short read at ${offset}: ${bytesRead} of ${length}`);
    return out;
  },
};
const yieldNow = () => new Promise<void>((resolve) => setImmediate(resolve));
// As the worker keeps them; a local file names no version, so each query reads its footer.
const footers = footerCache(FOOTER_CACHE_BYTES);
const duckRows = await localDuckDb(parquet);

const failures: string[] = [];
const queries = clickbenchQueries(ROOT).filter((query) => only.length === 0 || only.includes(query.name));
try {
  for (const { name, sql } of queries) {
    let line: Record<string, unknown>;
    try {
      const { text, stats } = await runBrowserQuery(instantiateCoordinatorWasm, profile, { sql, table: "hits", location: { kind: "file", name: path.basename(parquet) } }, source, footers, yieldNow, openNodeSpillFile, undefined, () => startNodeThreads(threads));
      const answer = JSON.parse(text) as { rows: unknown[][]; truncated?: boolean };
      const ours = asText(answer.rows);
      const oracle = oracleFor(sql);
      const ok = answer.truncated !== true && rowsMatch(ours, await duckRows(expectedSql(oracle, ours)), oracle);
      if (!ok) failures.push(`${name}: ${ours.length} rows do not match DuckDB`);
      line = {
        name,
        status: ok ? "match" : "mismatch",
        rows: ours.length,
        planMs: Math.round(stats.planMs),
        runMs: Math.round(stats.runMs),
        reads: stats.reads,
        bytesRead: stats.bytesRead,
        spilledMiB: Math.round(stats.spilledBytes / 1024 / 1024),
        peakMiB: Math.round(stats.peakMemoryBytes / 1024 / 1024),
      };
    } catch (error) {
      failures.push(`${name}: ${error instanceof Error ? error.message : String(error)}`);
      line = { name, status: "failed", error: error instanceof Error ? error.message : String(error) };
    }
    console.log(JSON.stringify(line));
  }
} finally {
  await file.close();
}
console.log(JSON.stringify({ ran: queries.length, failures }, null, 2));
assert(failures.length === 0, `${failures.length} queries failed`);
