/**
 * Convert a `native-vs-duckdb` results JSONL file into `docs/results/ci-full-hits-<commit>.csv`
 * for the static site (same columns as committed CI exports).
 *
 *   npx tsx site/scripts/export-ci-bench-csv.ts data/native-vs-duckdb/results-....jsonl
 *
 * Env: `GITHUB_SHA`, `GITHUB_RUN_ID`, `ARCH` (x86-64 | arm64), `RUNNER` (runner label), optional `MACHINE` description,
 * optional `CPU` (bench.yml passes lscpu's model name, since arm64's /proc/cpuinfo has none;
 * otherwise /proc/cpuinfo's `model name`).
 *
 * bench.yml writes one CSV per architecture, as artifacts `bench-csv-x86-64` and `bench-csv-arm64`.
 * To publish a run on the site, append the arm64 file's data rows to the x86-64 file (both are
 * named `ci-full-hits-<commit>.csv`) and commit the result under docs/results/.
 */

import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../..");
const jsonl = process.argv[2];
if (!jsonl || !fs.existsSync(jsonl)) {
  console.error("usage: export-ci-bench-csv.ts <results.jsonl>");
  process.exit(1);
}

type Line = {
  name: string;
  wcol: { status: string; ms?: number; verdict?: string; spilledBytes?: number[] };
  duckdb?: { ms: number | null };
};

const lines = fs
  .readFileSync(jsonl, "utf8")
  .trim()
  .split("\n")
  .map((l) => JSON.parse(l) as Line);

const commit = (process.env.GITHUB_SHA ?? "local").slice(0, 7);
const run = process.env.GITHUB_RUN_ID ?? "0";
const arch = process.env.ARCH ?? "x86-64";
function cpuModel(): string {
  if (process.env.CPU) return process.env.CPU;
  if (!fs.existsSync("/proc/cpuinfo")) return arch;
  const line = fs
    .readFileSync("/proc/cpuinfo", "utf8")
    .split("\n")
    .find((l) => /^model name\s*:/.test(l));
  return line ? line.split(":")[1]!.trim() : arch;
}
const runner = process.env.RUNNER ?? "ubuntu-24.04";
const machine = process.env.MACHINE ?? `GitHub ${runner} runner, ${cpuModel()}, 4 vCPUs, 16 GB`;
const date = new Date().toISOString().slice(0, 10);
const duckdb = "2.0.1";
const timing =
  "fastest of 5 runs; each engine's runs in one process per query; each run plans, and neither engine re-reads the footer (WCOL's footer cache, DuckDB's parquet_metadata_cache)";

const header =
  "date,commit,run,arch,machine,threads,budget_gib,duckdb,timing,query,wcol_ms,duckdb_ms,ratio_plus_10ms,wcol_answer,wcol_spilled_bytes,duckdb_temp_peak_bytes,source";

const rows = lines.map((line) => {
  const wcolMs = line.wcol.ms === undefined ? "" : Number(line.wcol.ms.toFixed(3));
  const duckMs = line.duckdb?.ms ?? "";
  const ratio =
    typeof wcolMs === "number" && typeof duckMs === "number" ? (wcolMs + 10) / (duckMs + 10) : "";
  const answer =
    line.wcol.status === "ok" ? (line.wcol.verdict ?? "") : `${line.wcol.status}`;
  const spilled = line.wcol.spilledBytes?.reduce((a, b) => Math.max(a, b), 0) ?? 0;
  const source = `bench.yml run ${run}, artifact bench-${arch}, ${path.basename(jsonl)}`;
  return [
    date,
    commit,
    run,
    arch,
    `"${machine}"`,
    4,
    process.env.BUDGET_GIB ?? 12,
    duckdb,
    `"${timing}"`,
    line.name,
    wcolMs,
    duckMs,
    typeof ratio === "number" ? ratio.toFixed(3) : ratio,
    answer,
    spilled,
    0,
    `"${source}"`,
  ].join(",");
});

const out = path.join(ROOT, "docs/results", `ci-full-hits-${commit}.csv`);
fs.writeFileSync(out, header + "\n" + rows.join("\n") + "\n");
console.log(`wrote ${out} (${rows.length} queries)`);