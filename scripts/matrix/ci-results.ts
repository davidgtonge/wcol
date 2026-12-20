/**
 * Earlier CI results as matrix records (`schema.ts`), each labelled with how it was measured.
 * Pure: `import.ts` downloads the artifacts and logs and writes what these return.
 *
 * Three kinds of artifact:
 * - **`bench.yml`** (`scripts/native-vs-duckdb.ts`): WCOL's `native_bench` and DuckDB's CLI,
 *   a process per query and engine, `THREADS` threads and a `BUDGET_GIB` budget each, the
 *   engine's own; no cgroup. WCOL counts one untimed run, then `RUNS` timed ones; DuckDB runs
 *   `RUNS`; each keeps the file's metadata between its runs. So there is no cold time, and the
 *   hot time is the fastest of the runs. WCOL's answers are checked against the cached DuckDB
 *   answers; DuckDB's are not. Where WCOL failed, the script did not run DuckDB: `not_run`.
 * - **`clickbench-entry.yml`**: ClickBench's own driver, each engine on its defaults (all
 *   cores; WCOL's budget three quarters of the machine, DuckDB's 80%, ClickHouse's server 90%):
 *   startup, then three tries a query, the page cache dropped before the first.
 * - **`hot-lab.yml`**: ClickBench's tries for ClickHouse (a server) and DuckDB (a process a
 *   try), the page cache dropped first; WCOL at 4 threads and 12 GiB, its two hot tries each a
 *   new process that reads the footer (`--footer-cache 0`); its cold try was not timed.
 */
import type { Arch, Correctness, Engine, Methodology, Result, Source, Status } from "./schema.ts";
import { QUERIES, SCHEMA_VERSION } from "./schema.ts";

const GIB = 2 ** 30;

/** What the job's log and the run say of the machine and settings. */
export type Job = {
  readonly run: string;
  readonly source: Extract<Source, { kind: "import" }>;
  readonly date: string;
  readonly host: string;
  readonly arch: Arch;
  readonly cpu_model: string;
  readonly machine_vcpus: number;
  readonly machine_memory_bytes: number;
  readonly physical_cores: number | null;
  /** The commit the workflow ran at, WCOL's. */
  readonly commit: string;
  /** The job's environment, as its log prints it. */
  readonly env: Readonly<Record<string, string>>;
  readonly versions: Readonly<Partial<Record<Engine, string>>>;
};

/** The machine of a job from its log: the CPU model, vCPUs, memory and topology lines. */
export function machineOf(log: string): Pick<Job, "cpu_model" | "machine_vcpus" | "physical_cores"> & { memory_gib: number | null } {
  const text = log.replace(/^\S+Z /gm, "");
  const field = (name: string) => new RegExp(`^${name}:\\s+(.+)$`, "m").exec(text)?.[1]?.trim();
  const cpus = Number(field("CPU\\(s\\)") ?? /^(\d+)$/m.exec(text)?.[1] ?? NaN);
  const perCore = Number(field("Thread\\(s\\) per core") ?? NaN);
  const cores = Number(field("Core\\(s\\) per socket") ?? NaN) * Number(field("Socket\\(s\\)") ?? 1);
  const memory = /^Mem:\s+(\d+)/m.exec(text)?.[1];
  return {
    cpu_model: field("Model name") ?? "unknown",
    machine_vcpus: cpus,
    physical_cores: Number.isFinite(cores) && Number.isFinite(perCore) ? cores : null,
    memory_gib: memory === undefined ? null : Number(memory),
  };
}

/** The job's environment variables as its log prints them, the last value of each. */
export function envOf(log: string): Record<string, string> {
  const env: Record<string, string> = {};
  for (const match of log.matchAll(/^\S+Z {3}([A-Z][A-Z0-9_]*): (.*)$/gm)) env[match[1]!] = match[2]!.trim();
  return env;
}

const record = (job: Job, methodology: Methodology, fields: Partial<Result> & Pick<Result, "engine" | "query" | "status">): Result => ({
  schema: SCHEMA_VERSION,
  run: job.run,
  source: job.source,
  methodology,
  date: job.date,
  host: job.host,
  arch: job.arch,
  cpu_model: job.cpu_model,
  machine_vcpus: job.machine_vcpus,
  machine_memory_bytes: job.machine_memory_bytes,
  dataset: "hits",
  engine_version: job.versions[fields.engine] ?? "unknown",
  commit: fields.engine === "wcol" ? job.commit : null,
  flags: "",
  allocated_vcpus: job.machine_vcpus,
  physical_cores: job.physical_cores,
  threads: null,
  cpuset: null,
  memory_limit_bytes: null,
  engine_memory_budget_bytes: null,
  why: null,
  correctness: null,
  cold_ms: null,
  hot_runs_ms: [],
  startup_ms: null,
  peak_rss_bytes: null,
  peak_cgroup_memory_bytes: null,
  peak_anon_bytes: null,
  peak_file_bytes: null,
  engine_peak_bytes: null,
  spill_written_bytes: null,
  spill_read_bytes: null,
  spill_peak_bytes: null,
  engine_spill_written_bytes: null,
  engine_spill_read_bytes: null,
  engine_spill_runs: null,
  engine_spill_splits: null,
  try_costs: null,
  load_before: null,
  load_after: null,
  runner_jobs: null,
  foreign_cpu_cores: null,
  disturbed: false,
  ...fields,
});

const queryNumber = (name: string) => Number(name.slice(1));

/** A failure's status from the engine's own words. WCOL refuses a plan whose floors exceed its
 * budget before any task runs; an engine that stops at its own budget is out of memory. */
export function statusOf(why: string): Exclude<Status, "ok" | "not_run" | "incorrect_answer"> {
  if (/floors .* over the host's budget/.test(why)) return "planning_refusal";
  if (/\bunsupported\b|not supported|Not implemented|refused/i.test(why)) return "unsupported";
  if (/out of memory|could not allocate|failed to allocate|MEMORY_LIMIT_EXCEEDED|memory limit|resident .* over/i.test(why)) {
    return "out_of_memory";
  }
  if (/timed? ?out|over \d+ min|TIMEOUT_EXCEEDED/i.test(why)) return "timeout";
  return "execution_failure";
}

// ---- bench.yml: scripts/native-vs-duckdb.ts's lines.

type BenchEngine = {
  status: string;
  why?: string | null;
  verdict?: "match" | "differs" | "uncached";
  ms?: number | null;
  runs?: number[];
  maxRssBytes?: number | null;
  peakBytes?: number;
  tempPeakBytes?: number | null;
  spilledBytes?: number[];
};
export type BenchLine = { name: string; load: string; wcol: BenchEngine; duckdb?: BenchEngine };

const BENCH_NOTES =
  "CI bench.yml (scripts/native-vs-duckdb.ts): the engine's own budget and threads on a 4 vCPU, 16 GB GitHub runner, " +
  "not cgroup-enforced; a process per query and engine, the file's metadata kept between runs; hot = fastest of the runs " +
  "(WCOL after one untimed counted run); no cold run. The runner's CPU model varies from job to job.";

export function fromBench(job: Job, lines: readonly BenchLine[]): Result[] {
  const runs = Number(job.env.RUNS ?? 2);
  const threads = Number(job.env.THREADS ?? 4);
  const budget = Math.round(Number(job.env.BUDGET_GIB ?? 2) * GIB);
  const methodology: Methodology = {
    enforcement: "engine_budget",
    timing: "fastest_of_n",
    tries: runs,
    cold: "none",
    page_cache: "outside",
    notes: BENCH_NOTES,
  };
  const load = (line: BenchLine) => (Number.isFinite(Number(line.load)) ? [Number(line.load)] : null);
  const byName = new Map(lines.map((line) => [line.name, line]));
  return Array.from({ length: QUERIES }, (_, query) => {
    const line = byName.get(`Q${query}`);
    const common = { query, threads, engine_memory_budget_bytes: budget, load_before: line ? load(line) : null };
    const wcol = line?.wcol;
    const duck = line?.duckdb;
    const wcolRecord =
      wcol === undefined
        ? record(job, methodology, { ...common, engine: "wcol", status: "not_run", why: "not in the run's results" })
        : wcol.status !== "ok"
          ? record(job, methodology, { ...common, engine: "wcol", status: statusOf(wcol.why ?? wcol.status), why: wcol.why ?? wcol.status })
          : record(job, methodology, {
              ...common,
              engine: "wcol",
              status: wcol.verdict === "differs" ? "incorrect_answer" : "ok",
              correctness: wcol.verdict === "uncached" ? "unchecked" : (wcol.verdict ?? "unchecked"),
              hot_runs_ms: wcol.runs ?? [],
              flags: `native_bench --runs ${runs} --nodes ${threads} --threads ${threads} --memory ${budget}`,
              peak_rss_bytes: wcol.maxRssBytes ?? null,
              engine_peak_bytes: wcol.peakBytes ?? null,
              spill_written_bytes: wcol.spilledBytes && wcol.spilledBytes.length > 0 ? Math.max(...wcol.spilledBytes) : null,
              spill_peak_bytes: wcol.tempPeakBytes ?? null,
            });
    const duckFlags = `memory_limit=${job.env.BUDGET_GIB ?? 2}GiB threads=${threads} parquet_metadata_cache=true`;
    const duckRecord =
      duck === undefined || duck.status === "skipped"
        ? record(job, methodology, {
            ...common,
            engine: "duckdb",
            status: "not_run",
            why: line === undefined ? "not in the run's results" : "native-vs-duckdb.ts ran DuckDB only where WCOL succeeded",
          })
        : duck.status !== "ok"
          ? record(job, methodology, { ...common, engine: "duckdb", status: statusOf(duck.why ?? duck.status), why: duck.why ?? duck.status, flags: duckFlags })
          : record(job, methodology, {
              ...common,
              engine: "duckdb",
              status: "ok",
              correctness: "unchecked",
              hot_runs_ms: duck.runs ?? [],
              flags: duckFlags,
              peak_rss_bytes: duck.maxRssBytes ?? null,
              spill_peak_bytes: duck.tempPeakBytes ?? null,
            });
    return [wcolRecord, duckRecord];
  }).flat();
}

// ---- clickbench-entry.yml: ClickBench result files.

export type ClickBenchResult = {
  system: string;
  startup_time: number | null;
  result: (number | null)[][];
};
export type EntryAnswer = { name: string; status: "match" | "wrong" | "failed"; why?: string };

const ENTRY_ENGINE: Readonly<Record<string, Engine>> = {
  "WCOL (Parquet, single)": "wcol",
  "DuckDB (Parquet, single)": "duckdb",
  "ClickHouse (Parquet, single)": "clickhouse",
  "Polars (Parquet)": "polars",
  "DataFusion (Parquet, single)": "datafusion",
};

const ENTRY_FLAGS: Readonly<Record<Engine, string>> = {
  wcol: "native_run defaults: a worker a core, budget 3/4 of physical memory",
  duckdb: "ClickBench duckdb-parquet defaults: threads = cores, memory_limit 80% of RAM",
  clickhouse: "ClickBench clickhouse-parquet defaults: max_threads = cores, server memory 90% of RAM",
  polars: "ClickBench polars defaults: a thread a core, no memory limit",
  datafusion: "ClickBench datafusion defaults: target_partitions = cores, no memory limit",
};

/** A ClickBench driver's result (clickbench-entry.yml, cold-bench.yml), `notes` its method. */
export function fromClickBench(job: Job, result: ClickBenchResult, answers: readonly EntryAnswer[] | null, notes: string): Result[] {
  const engine = ENTRY_ENGINE[result.system];
  if (engine === undefined) throw new Error(`no engine for ClickBench system ${result.system}`);
  if (result.result.length !== QUERIES) throw new Error(`${result.system}: ${result.result.length} queries`);
  const methodology: Methodology = {
    enforcement: "none",
    timing: "clickbench",
    tries: 3,
    cold: "dropped",
    page_cache: "outside",
    notes,
  };
  const answer = new Map((answers ?? []).map((one) => [one.name, one]));
  const seconds = (time: number | null | undefined) => (time === null || time === undefined ? null : time * 1000);
  return result.result.map((tries, query) => {
    const checked = answer.get(`Q${query}`);
    const ran = tries.some((time) => time !== null);
    const correctness: Correctness = checked === undefined ? "unchecked" : checked.status === "match" ? "match" : "differs";
    const status: Status = !ran ? "execution_failure" : correctness === "differs" ? "incorrect_answer" : "ok";
    return record(job, methodology, {
      engine,
      query,
      status,
      why: ran ? (checked?.why ?? null) : "every try failed (ClickBench records no reason)",
      correctness: ran ? correctness : null,
      cold_ms: seconds(tries[0]),
      hot_runs_ms: tries.slice(1).map(seconds),
      startup_ms: seconds(result.startup_time),
      threads: job.machine_vcpus,
      flags: ENTRY_FLAGS[engine],
    });
  });
}

// ---- hot-lab.yml: scripts/hot-lab/run.py's lines.

type LabTries = { tries: (number | null)[]; errors: string[] };
type LabWcol = { status: string; why?: string; runs?: { ms: number }[] };
export type HotLabLine = {
  name: string;
  clickhouse: LabTries;
  duckdb: LabTries;
  wcol: { server: LabWcol & { counted?: { peak_bytes?: number } }; per_try: LabWcol[] };
};

export function fromHotLab(job: Job, lines: readonly HotLabLine[]): Result[] {
  const methodology: Methodology = {
    enforcement: "none",
    timing: "clickbench",
    tries: 3,
    cold: "dropped",
    page_cache: "outside",
    notes:
      "CI hot-lab.yml (draft PR #30's rerun): ClickBench's tries on a 4 vCPU, 16 GB GitHub runner, the page cache dropped before " +
      "the first; ClickHouse a server and DuckDB a process a try, on their defaults; WCOL at 4 threads and a 12 GiB budget, its " +
      "hot tries each a new native_bench process that reads the footer, its cold try untimed.",
  };
  const fromTries = (engine: Engine, query: number, lab: LabTries): Result => {
    const ran = lab.tries.some((time) => time !== null);
    const why = lab.errors[0] ?? null;
    return record(job, methodology, {
      engine,
      query,
      status: ran ? "ok" : statusOf(why ?? "failed"),
      why,
      correctness: ran ? "unchecked" : null,
      cold_ms: lab.tries[0] === null || lab.tries[0] === undefined ? null : lab.tries[0] * 1000,
      hot_runs_ms: lab.tries.slice(1).map((time) => (time === null ? null : time * 1000)),
      threads: job.machine_vcpus,
      flags: engine === "duckdb" ? ENTRY_FLAGS.duckdb : ENTRY_FLAGS.clickhouse,
    });
  };
  return lines.flatMap((line) => {
    const query = queryNumber(line.name);
    const tries = line.wcol.per_try.map((one) => (one.status === "ok" ? (one.runs?.[0]?.ms ?? null) : null));
    const failed = line.wcol.per_try.find((one) => one.status !== "ok");
    const wcol = record(job, methodology, {
      engine: "wcol",
      query,
      status: failed === undefined ? "ok" : statusOf(failed.why ?? failed.status),
      why: failed?.why ?? null,
      correctness: failed === undefined ? "unchecked" : null,
      hot_runs_ms: tries,
      threads: Number(job.env.THREADS ?? 4),
      engine_memory_budget_bytes: Number(job.env.MEM_GIB ?? 12) * GIB,
      engine_peak_bytes: line.wcol.server.counted?.peak_bytes ?? null,
      flags: "native_bench --runs 1 --footer-cache 0 --threads 4 --nodes 4 --memory 12GiB, a process a try",
    });
    return [fromTries("clickhouse", query, line.clickhouse), fromTries("duckdb", query, line.duckdb), wcol];
  });
}
