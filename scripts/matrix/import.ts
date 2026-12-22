/**
 * Import earlier CI runs' results as matrix records, labelled with their methodology
 * (`ci-results.ts`), into `benchmarks/results/ci-<run id>.jsonl`:
 *
 *   node scripts/matrix/import.ts <run id>...
 *
 * Reads each run's jobs, logs (CPU model, vCPUs, memory, settings) and artifacts with `gh`
 * from davidgtonge/wcol (REPO). Handles `bench.yml`, `clickbench-entry.yml`, `hot-lab.yml` and
 * `cold-bench.yml` runs (a matrix run's records as they are); a file it writes is the same
 * for the same run.
 */
import { execFileSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { ROOT } from "../harness.ts";
import {
  envOf,
  fromBench,
  fromClickBench,
  fromHotLab,
  machineOf,
  type BenchLine,
  type ClickBenchResult,
  type EntryAnswer,
  type HotLabLine,
  type Job,
} from "./ci-results.ts";
import { parseResults, type Arch, type Engine, type Result } from "./schema.ts";

const REPO = process.env.REPO ?? "davidgtonge/wcol";
const OUT = path.join(ROOT, "benchmarks/results");

type RunInfo = {
  workflowName: string;
  headSha: string;
  url: string;
  jobs: { databaseId: number; name: string; startedAt: string; conclusion: string }[];
};

const gh = (...args: string[]) => execFileSync("gh", args, { encoding: "utf8", maxBuffer: 256 << 20 });
const jsonLines = <T>(file: string): T[] =>
  fs
    .readFileSync(file, "utf8")
    .split("\n")
    .filter((line) => line.trim().length > 0)
    .map((line) => JSON.parse(line) as T);
const filesIn = (dir: string, pattern: RegExp) => (fs.existsSync(dir) ? fs.readdirSync(dir).filter((name) => pattern.test(name)).sort() : []);

/** The artifact directory of a job: its arch, and for a sweep its budget (`bench-x86-64-0.5`). */
function artifactOf(dir: string, name: string, arch: Arch): string {
  const budget = /, ([\d.]+) GiB\)/.exec(name)?.[1];
  const wanted = (artifact: string) => {
    const [, suffix] = artifact.split(arch);
    return suffix !== undefined && suffix === (budget === undefined ? "" : `-${budget}`);
  };
  // cold-bench.yml's DataFusion build uploads its binary, not results.
  const found = fs.readdirSync(dir).filter((artifact) => !artifact.startsWith("datafusion-cli") && wanted(artifact));
  if (found.length !== 1) throw new Error(`job "${name}": artifacts ${found.join(", ") || "none"} in ${dir}`);
  return path.join(dir, found[0]!);
}

function versionsOf(env: Record<string, string>, text: string): Partial<Record<Engine, string>> {
  const clickhouse = /ClickHouse (?:local|server|client) version ([\d.]+)/.exec(text)?.[1];
  const polars = /^Polars: (\S+)/m.exec(text)?.[1];
  const datafusion = /^DataFusion: datafusion-cli (\S+)/m.exec(text)?.[1];
  const duckdb = env.DUCKDB_VERSION ?? /^(v\d+\.\d+\.\d+)/m.exec(text)?.[1] ?? /DuckDB .*version (\d+\.\d+\.\d+)/.exec(text)?.[1];
  return {
    ...(duckdb === undefined ? {} : { duckdb: duckdb.startsWith("v") ? duckdb : `v${duckdb}` }),
    ...(clickhouse === undefined ? {} : { clickhouse }),
    ...(polars === undefined ? {} : { polars }),
    ...(datafusion === undefined ? {} : { datafusion }),
  };
}

function importRun(id: string): Result[] {
  const info = JSON.parse(gh("run", "view", id, "--repo", REPO, "--json", "workflowName,headSha,url,jobs")) as RunInfo;
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), `matrix-import-${id}-`));
  gh("run", "download", id, "--repo", REPO, "-D", dir);
  const benchJobs = info.jobs.filter((job) => job.conclusion !== "skipped" && !job.name.startsWith("datafusion-cli"));
  const results = benchJobs.flatMap((job) => {
    const arch: Arch = /\barm64\b/.test(job.name) ? "arm64" : "x86-64";
    const log = gh("api", `repos/${REPO}/actions/jobs/${job.databaseId}/logs`);
    const artifact = artifactOf(dir, job.name, arch);
    const read = (name: string) => (fs.existsSync(path.join(artifact, name)) ? fs.readFileSync(path.join(artifact, name), "utf8") : "");
    // A matrix run's records are written as they are.
    const matrix = filesIn(path.join(artifact, "results"), /\.jsonl$/).map((file) => path.join(artifact, "results", file));
    if (matrix.length > 0) return matrix.flatMap((file) => parseResults(fs.readFileSync(file, "utf8"), file));
    const machineText = read("lscpu.txt") || read("machine.txt") || log;
    const machine = machineOf(machineText);
    const env = envOf(log);
    const context: Job = {
      run: `ci-${id}`,
      source: { kind: "import", url: `${info.url}/job/${job.databaseId}`, workflow: info.workflowName, artifact: path.basename(artifact) },
      date: job.startedAt,
      host: arch === "arm64" ? "github-ubuntu-24.04-arm" : "github-ubuntu-24.04",
      arch,
      cpu_model: machineOf(log).cpu_model !== "unknown" ? machineOf(log).cpu_model : machine.cpu_model,
      machine_vcpus: machine.machine_vcpus,
      machine_memory_bytes: (machine.memory_gib ?? 16) * 2 ** 30,
      // GitHub's arm64 runners have no SMT; an x86-64 runner's topology is known only where
      // the job printed lscpu.
      physical_cores: machine.physical_cores ?? (arch === "arm64" ? machine.machine_vcpus : null),
      commit: info.headSha,
      env,
      versions: { ...versionsOf(env, `${log}\n${read("versions.txt")}\n${read("clickhouse-parquet.log")}\n${read("duckdb-parquet.log")}`), wcol: info.headSha.slice(0, 8) },
    };
    switch (info.workflowName) {
      case "Bench":
        return filesIn(artifact, /^results-.*\.jsonl$/).flatMap((file) => fromBench(context, jsonLines<BenchLine>(path.join(artifact, file))));
      case "ClickBench entry":
      case "Cold bench": {
        const answers = fs.existsSync(path.join(artifact, "answers.jsonl")) ? jsonLines<EntryAnswer>(path.join(artifact, "answers.jsonl")) : null;
        const line = (name: string) => new RegExp(`^${name}: (.+)$`, "m").exec(read("machine.txt"))?.[1];
        const notes =
          info.workflowName === "Cold bench"
            ? `CI cold-bench.yml: ClickBench's driver on a ${machine.machine_vcpus} vCPU, 16 GB GitHub runner, no external limits; ` +
              `threads ${line("Threads") ?? "each engine's default"}, memory limit ${line("Memory limit") ?? "each engine's default"}; ` +
              "startup, then three tries a query, the page cache dropped (a server restarted) before the first."
            : "CI clickbench-entry.yml: ClickBench's driver on a 4 vCPU, 16 GB GitHub runner, each engine on its defaults; " +
              "startup, then three tries a query, the page cache dropped (a server restarted) before the first.";
        return filesIn(artifact, /\.json$/)
          .filter((file) => file !== "queries.json")
          .flatMap((file) => fromClickBench(context, JSON.parse(read(file)) as ClickBenchResult, file === "wcol.json" ? answers : null, notes));
      }
      case "Hot lab":
        return fromHotLab(context, jsonLines<HotLabLine>(path.join(artifact, "results.jsonl")));
      default:
        throw new Error(`run ${id}: no import for workflow ${info.workflowName}`);
    }
  });
  fs.rmSync(dir, { recursive: true, force: true });
  return results;
}

const ids = process.argv.slice(2);
if (ids.length === 0) {
  console.error("usage: import.ts <run id>...");
  process.exit(2);
}
fs.mkdirSync(OUT, { recursive: true });
for (const id of ids) {
  const order = (result: Result) => `${result.arch} ${result.engine_memory_budget_bytes ?? 0} ${result.engine} ${String(result.query).padStart(2, "0")}`;
  const results = importRun(id).sort((a, b) => (order(a) < order(b) ? -1 : order(a) > order(b) ? 1 : 0));
  const file = path.join(OUT, `ci-${id}.jsonl`);
  fs.writeFileSync(file, results.map((result) => JSON.stringify(result)).join("\n") + "\n");
  const counts = new Map<string, number>();
  for (const result of results) counts.set(result.status, (counts.get(result.status) ?? 0) + 1);
  console.log(`${path.relative(ROOT, file)}: ${results.length} records, ${[...counts].map(([status, n]) => `${n} ${status}`).join(", ")}`);
}
