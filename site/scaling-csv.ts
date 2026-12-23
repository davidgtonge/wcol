/**
 * Writes docs/results/scaling-grid.csv, which the Benchmarks page reads, from the records of the
 * resource matrix's runner (one JSON line a query, engine and configuration).
 *
 *   npx tsx site/scaling-csv.ts <records.jsonl>...
 *
 * Give the oldest file first: where two files hold an engine with the same threads and memory, the
 * later file's records replace the earlier's. Within a file, a query measured again because other
 * work disturbed it counts once, by its undisturbed record.
 */

import fs from "node:fs";
import path from "node:path";

/** The fields this reads of a record (scripts/matrix/schema.ts on the runner's branch). */
type MatrixRecord = {
  readonly date: string;
  readonly engine: "wcol" | "duckdb" | "clickhouse";
  readonly engine_version: string;
  readonly cpu_model: string;
  readonly machine_memory_bytes: number;
  readonly physical_cores: number;
  /** One on each core, or two on each: 12 are both threads of six cores. */
  readonly allocated_vcpus: number;
  readonly memory_limit_bytes: number;
  readonly engine_memory_budget_bytes: number;
  readonly query: number;
  readonly status: string;
  readonly correctness: string | null;
  readonly cold_ms: number | null;
  readonly hot_runs_ms: readonly (number | null)[];
  readonly startup_ms: number | null;
  readonly peak_anon_bytes: number;
  /** What the engine's processes sent to storage, the average of its tries. It counts a page as it is
   * written, so temporary data deleted before it reached the disk is in it. The files' own sizes
   * would not do: WCOL's temporary files have no name, so nothing outside it sees them. */
  readonly spill_written_bytes: number;
  readonly disturbed: boolean;
};

/** `startup_ms` is the engine's at the row's cores and memory, the same for every query.
 * `peak_memory_mib` is the engine's own memory, without the file cache. */
const HEADER = "date,engine,version,machine,cores,threads,memory_mib,budget_mib,query,status,answer,try1_ms,try2_ms,try3_ms,startup_ms,peak_memory_mib,written_mib,disturbed";
const ENGINES = ["wcol", "duckdb", "clickhouse"];
const MIB = 2 ** 20;

const files = process.argv.slice(2);
if (files.length === 0) throw new Error("usage: npx tsx site/scaling-csv.ts <records.jsonl>...");

/** Each engine's records at each configuration, by query. */
const grid = new Map<string, Map<number, MatrixRecord>>();
for (const file of files) {
  const configurations = new Map<string, Map<number, MatrixRecord>>();
  for (const line of fs.readFileSync(file, "utf8").trim().split("\n")) {
    const record = JSON.parse(line) as MatrixRecord;
    const key = `${record.engine}|${record.allocated_vcpus}|${record.memory_limit_bytes}`;
    const queries = configurations.get(key) ?? new Map<number, MatrixRecord>();
    const seen = queries.get(record.query);
    if (!seen || seen.disturbed || !record.disturbed) queries.set(record.query, record);
    configurations.set(key, queries);
  }
  for (const [key, queries] of configurations) grid.set(key, queries);
}

const row = (r: MatrixRecord) =>
  [
    r.date.slice(0, 10),
    r.engine,
    r.engine === "wcol" ? r.engine_version.slice(0, 8) : (r.engine_version.match(/\d+(\.\d+)+/)?.[0] ?? r.engine_version),
    `"${r.cpu_model}, ${Math.round(r.machine_memory_bytes / 2 ** 30)} GiB"`,
    r.physical_cores,
    r.allocated_vcpus,
    r.memory_limit_bytes / MIB,
    r.engine_memory_budget_bytes / MIB,
    `Q${r.query}`,
    r.status,
    r.correctness ?? "",
    ...[r.cold_ms, ...r.hot_runs_ms, r.startup_ms].map((ms) => ms ?? ""),
    Math.round(r.peak_anon_bytes / MIB),
    Math.round(r.spill_written_bytes / MIB),
    r.disturbed,
  ].join(",");

const rows = [...grid.values()]
  .flatMap((queries) => [...queries.values()])
  .sort(
    (a, b) =>
      a.allocated_vcpus - b.allocated_vcpus ||
      a.memory_limit_bytes - b.memory_limit_bytes ||
      ENGINES.indexOf(a.engine) - ENGINES.indexOf(b.engine) ||
      a.query - b.query,
  )
  .map(row);
const out = path.join(import.meta.dirname, "../docs/results/scaling-grid.csv");
fs.writeFileSync(out, `${HEADER}\n${rows.join("\n")}\n`);
console.log(`wrote ${out}: ${rows.length} rows`);
