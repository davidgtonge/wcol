/**
 * Writes docs/results/clickbench-published.csv, which the home and Benchmarks pages read: how many
 * times faster WCOL is than DuckDB and ClickHouse in ClickBench's published results, on each
 * machine that ClickBench ran it on. All three read the same Parquet file.
 *
 *   npx tsx site/clickbench-csv.ts <commit of ClickHouse/ClickBench>
 */

import fs from "node:fs";
import path from "node:path";
import { type Metric, QUERIES, type Result, timeOf, tries } from "../scripts/clickbench-entry/clickbench.ts";
import { geomean } from "./results.ts";

const HEADER = "clickbench_commit,machine,vcpus,memory_gib,wcol_date,against,against_date,hot_times_faster,cold_times_faster";
const SYSTEMS = { wcol: "WCOL (Parquet, single)", duckdb: "DuckDB (Parquet, single)", clickhouse: "ClickHouse (Parquet, single)" } as const;
/** ClickBench's machines, smallest first: each one's vCPUs and GiB of memory, as AWS lists them. */
const MACHINES = [
  ["t3a.small", 2, 2],
  ["c6a.large", 2, 4],
  ["c6a.xlarge", 4, 8],
  ["c6a.2xlarge", 8, 16],
  ["c6a.4xlarge", 16, 32],
  ["c8g.4xlarge", 16, 32],
  ["c6a.metal", 192, 384],
  ["c7a.metal-48xl", 192, 384],
  ["c8g.metal-48xl", 192, 384],
] as const;

const commit = process.argv[2];
if (!commit) throw new Error("usage: npx tsx site/clickbench-csv.ts <commit of ClickHouse/ClickBench>");
const response = await fetch(`https://raw.githubusercontent.com/ClickHouse/ClickBench/${commit}/data.generated.js`);
if (!response.ok) throw new Error(`ClickBench's results at ${commit}: HTTP ${response.status}`);
const script = await response.text();
/** The file is `const data = [...]`, with a comma after its last entry. */
const results = JSON.parse(script.slice(script.indexOf("["), script.lastIndexOf("]") + 1).replace(/,\s*\]$/, "]")) as Result[];

const newest = (system: string, machine: string): Result => {
  const [result] = results.filter((one) => one.system === system && one.machine === machine).sort((a, b) => b.date.localeCompare(a.date));
  if (!result) throw new Error(`ClickBench has no result of ${system} on ${machine}`);
  return result;
};

/** A query's time in seconds: the page's sentences count on every engine having answered all of them. */
function secondsOf(result: Result, query: number, metric: Metric): number {
  const time = timeOf(tries(result, query), metric);
  if (time === null) throw new Error(`${result.system} has no ${metric} time for Q${query} on ${result.machine}`);
  return time;
}

/** How many times faster `one` is than `other`, by the ratio that ClickBench scores with. */
const timesFaster = (one: Result, other: Result, metric: Metric) =>
  geomean(Array.from({ length: QUERIES }, (_, query) => (secondsOf(other, query, metric) + 0.01) / (secondsOf(one, query, metric) + 0.01)));

const known = new Set<string>(MACHINES.map(([machine]) => machine));
const unknown = results.find(({ system, machine }) => system === SYSTEMS.wcol && !known.has(machine));
if (unknown) throw new Error(`add ${unknown.machine} to MACHINES`);

const rows = MACHINES.flatMap(([machine, vcpus, memoryGib]) => {
  const wcol = newest(SYSTEMS.wcol, machine);
  return (["duckdb", "clickhouse"] as const).map((against) => {
    const other = newest(SYSTEMS[against], machine);
    const times = (["hot", "cold"] as const).map((metric) => timesFaster(wcol, other, metric).toFixed(3));
    return [commit, machine, vcpus, memoryGib, wcol.date, against, other.date, ...times].join(",");
  });
});
const out = path.join(import.meta.dirname, "../docs/results/clickbench-published.csv");
fs.writeFileSync(out, `${HEADER}\n${rows.join("\n")}\n`);
console.log(`wrote ${out}: ${rows.length} rows`);
