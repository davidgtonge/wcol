/**
 * Writes a bench.yml run's results as docs/results/ci-full-hits-<commit>.csv, which the
 * Benchmarks page reads. It needs the GitHub CLI, signed in.
 *
 *   npx tsx site/bench-csv.ts <run id>
 */

import { execFileSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

type Result = {
  readonly name: string;
  readonly wcol: { readonly status: string; readonly ms?: number; readonly verdict?: string; readonly spilledBytes?: readonly number[] };
  readonly duckdb?: { readonly ms: number | null };
};

const HEADER =
  "date,commit,run,arch,machine,threads,budget_gib,duckdb,timing,query,wcol_ms,duckdb_ms,ratio_plus_10ms,wcol_answer,wcol_spilled_bytes,duckdb_temp_peak_bytes,source";
const TIMING =
  "fastest of 5 runs; each engine's runs in one process per query; each run plans, and neither engine re-reads the footer (WCOL's footer cache, DuckDB's parquet_metadata_cache)";
const RUNNERS = [
  ["x86-64", "ubuntu-24.04"],
  ["arm64", "ubuntu-24.04-arm"],
] as const;

const run = process.argv[2];
if (!run) throw new Error("usage: npx tsx site/bench-csv.ts <run id>");
const gh = (...args: string[]) => execFileSync("gh", ["run", ...args], { encoding: "utf8", maxBuffer: 1 << 28 });

const { headSha, createdAt } = JSON.parse(gh("view", run, "--json", "headSha,createdAt")) as { headSha: string; createdAt: string };
const [commit, date] = [headSha.slice(0, 7), createdAt.slice(0, 10)];
const log = gh("view", run, "--log");
const downloads = fs.mkdtempSync(path.join(os.tmpdir(), "wcol-bench-"));
gh("download", run, "--dir", downloads);

const rows = RUNNERS.flatMap(([arch, runner]) => {
  // The job's Machine step prints lscpu's model name, such as "AMD EPYC 9V45 96-Core Processor".
  const cpu = log.match(new RegExp(`^full hits \\(${arch}\\)\\tMachine\\t.*Model name: +(.+?)(?: \\d+-Core Processor)?$`, "m"))?.[1];
  if (!cpu) throw new Error(`run ${run} does not name the ${arch} runner's CPU`);
  const [file = ""] = fs.readdirSync(path.join(downloads, `bench-${arch}`)).filter((name) => name.endsWith(".jsonl"));
  const lines = fs.readFileSync(path.join(downloads, `bench-${arch}`, file), "utf8").trim().split("\n");
  return lines.map((line) => {
    const { name, wcol, duckdb } = JSON.parse(line) as Result;
    if (wcol.ms === undefined || typeof duckdb?.ms !== "number") throw new Error(`${name} has no time on ${arch}: ${wcol.status}`);
    const ratio = ((wcol.ms + 10) / (duckdb.ms + 10)).toFixed(3);
    const machine = `"GitHub ${runner} runner, ${cpu}, 4 vCPUs, 16 GB"`;
    const source = `"bench.yml run ${run}, artifact bench-${arch}, ${file}"`;
    const spilled = Math.max(0, ...(wcol.spilledBytes ?? []));
    return [date, commit, run, arch, machine, 4, 12, "2.0.1", `"${TIMING}"`, name, Number(wcol.ms.toFixed(3)), duckdb.ms, ratio, wcol.verdict, spilled, 0, source].join(",");
  });
});
fs.rmSync(downloads, { recursive: true });

const out = path.join(import.meta.dirname, "../docs/results", `ci-full-hits-${commit}.csv`);
fs.writeFileSync(out, `${HEADER}\n${rows.join("\n")}\n`);
console.log(`wrote ${out}: ${rows.length} rows`);
