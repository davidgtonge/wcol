/**
 * The resource matrix's result record (docs/matrix.md): one line of `benchmarks/results/*.jsonl`
 * for one engine, one configuration (machine, CPUs, memory) and one ClickBench query. Every
 * measurement the runner makes (`run.ts`) and every earlier CI result it imports (`import.ts`)
 * is a record of this shape; the charts and the report (`report.ts`) read nothing else.
 *
 * Three kinds of memory are kept apart, and none is called a limit unless it was one:
 * - **cgroup** (`memory_limit_bytes`, `peak_cgroup_memory_bytes`, `peak_anon_bytes`,
 *   `peak_file_bytes`): the hard limit the kernel enforced on every process of the engine,
 *   and what it charged them, page cache included; `null` where nothing was enforced;
 * - **process** (`peak_rss_bytes`): the engine processes' resident high-water mark;
 * - **engine** (`engine_memory_budget_bytes`, `engine_peak_bytes`): the budget the engine was
 *   told to keep within (WCOL `--memory`, DuckDB `memory_limit`, ClickHouse
 *   `max_memory_usage`), which it enforces on itself, and its own count of what it used.
 */

/** 2 added the engine's own spill counters (`engine_spill_*`), 3 each try's I/O and memory
 * stalls (`try_costs`); an older record reads with them `null`. */
export const SCHEMA_VERSION = 3;
export const QUERIES = 43;

export const ENGINES = ["wcol", "duckdb", "clickhouse", "polars", "datafusion"] as const;
export type Engine = (typeof ENGINES)[number];

export const STATUSES = [
  "ok",
  "planning_refusal",
  "out_of_memory",
  "timeout",
  "unsupported",
  "incorrect_answer",
  "execution_failure",
  "not_run",
] as const;
/** What became of a query: `ok` ran within its limits with no answer found wrong; the rest say
 * why it has no time. `incorrect_answer` ran, but its answer differs from DuckDB's reference. */
export type Status = (typeof STATUSES)[number];

/** WCOL's answer checked under the oracle's rules (`clickbench-oracle.ts`), and another
 * engine's after its cells are put in the reference's form: `match_at_tie` matches except for
 * rows tied with the last at a LIMIT, which any engine may choose; `unchecked` has no
 * reference (or, imported, was never checked). */
export type Correctness = "match" | "match_at_tie" | "differs" | "unchecked";

/** Where a record came from: this runner, or an earlier CI run's artifact. */
export type Source =
  | { readonly kind: "matrix" }
  | { readonly kind: "import"; readonly url: string; readonly workflow: string; readonly artifact: string };

/**
 * How it was measured.
 * - `enforcement`: `cgroup`, a hard cgroup v2 limit on memory (no swap) and CPUs around every
 *   engine process; `engine_budget`, only the engine's own budget and thread count, on a
 *   machine with more memory; `none`, the engine's defaults.
 * - `timing`: `clickbench`, ClickBench's tries: the first cold (`cold` says how), the others
 *   hot, a new process a try for embedded engines and one server for ClickHouse;
 *   `fastest_of_n`, `tries` runs in one process, the footer or metadata kept between them,
 *   after an untimed run: no cold time.
 * - `cold`: how the first try's page cache was emptied: `evicted`, the data file's and the
 *   engine's files' pages dropped (`posix_fadvise`), as on a shared machine; `dropped`, the
 *   whole page cache (`drop_caches`), as ClickBench does; `none`.
 * - `page_cache`: `charged`, the engine's page cache counted in its cgroup limit, as on a
 *   machine of that size; `outside`, not limited.
 */
export type Methodology = {
  readonly enforcement: "cgroup" | "engine_budget" | "none";
  readonly timing: "clickbench" | "fastest_of_n";
  readonly tries: number;
  readonly cold: "evicted" | "dropped" | "none";
  readonly page_cache: "charged" | "outside";
  readonly notes: string;
};

export type Arch = "x86-64" | "arm64";

export type Result = {
  readonly schema: typeof SCHEMA_VERSION;
  /** The run, shared by all of its records: `<host>-<UTC time>` or the CI run's id. */
  readonly run: string;
  readonly source: Source;
  readonly methodology: Methodology;
  /** When the query was measured, ISO 8601 UTC. */
  readonly date: string;
  /** The machine: a name for a host, or the CI runner's label. */
  readonly host: string;
  readonly arch: Arch;
  readonly cpu_model: string;
  readonly machine_vcpus: number;
  readonly machine_memory_bytes: number;
  readonly dataset: string;
  readonly engine: Engine;
  readonly engine_version: string;
  /** WCOL's commit; other engines' builds are in their version. */
  readonly commit: string | null;
  /** The engine's settings as given, for the record. */
  readonly flags: string;
  /** CPUs the engine could run on, the distinct cores among them, and its worker threads. */
  readonly allocated_vcpus: number | null;
  readonly physical_cores: number | null;
  readonly threads: number | null;
  readonly cpuset: string | null;
  readonly memory_limit_bytes: number | null;
  readonly engine_memory_budget_bytes: number | null;
  /** ClickBench's query number, 0 to 42. */
  readonly query: number;
  readonly status: Status;
  readonly why: string | null;
  readonly correctness: Correctness | null;
  readonly cold_ms: number | null;
  /** Each hot try's time, `null` for a try that failed. */
  readonly hot_runs_ms: readonly (number | null)[];
  /** The configuration's startup (ClickBench's: the median of three cold starts). */
  readonly startup_ms: number | null;
  readonly peak_rss_bytes: number | null;
  readonly peak_cgroup_memory_bytes: number | null;
  readonly peak_anon_bytes: number | null;
  readonly peak_file_bytes: number | null;
  readonly engine_peak_bytes: number | null;
  /** Bytes the engine wrote to and read back from its spill directory, and its peak size. */
  readonly spill_written_bytes: number | null;
  readonly spill_read_bytes: number | null;
  readonly spill_peak_bytes: number | null;
  /** The engine's own spill counters, from a run apart from the timed tries in the same limits
   * (WCOL: `native_bench`'s, summed over its reducers): bytes spilled to runs and read back
   * (WCOL's count both include the blocks it kept in memory rather than wrote, so they can
   * exceed what reached the disk, `spill_written_bytes`), runs written, and partitions that
   * filled the table when read back and were split again.
   * `null` where the engine does not count them, or that run did not finish. */
  readonly engine_spill_written_bytes: number | null;
  readonly engine_spill_read_bytes: number | null;
  readonly engine_spill_runs: number | null;
  readonly engine_spill_splits: number | null;
  /** Each try that ran, in order, from its cgroup's counters before and after it (`TryCost`);
   * `null` where they were not read. */
  readonly try_costs: readonly TryCost[] | null;
  /** The 1, 5 and 15 minute load averages before the query's first try and after its last. */
  readonly load_before: readonly number[] | null;
  readonly load_after: readonly number[] | null;
  /** The most other CI jobs seen running on the machine during the query (`null`: unknown). */
  readonly runner_jobs: number | null;
  /** CPU time the machine spent outside the runner while the query ran, in cores (busy time in
   * `/proc/stat` less the runner's own cgroup's, over wall time); `null`: unknown. Load averages
   * count the engines' own threads, so this, not them, says whether other work competed. */
  readonly foreign_cpu_cores: number | null;
  /** Measured while other work was running: to be run again. */
  readonly disturbed: boolean;
};

/** What a try cost besides time: bytes its cgroup read from and wrote to the device the data
 * and spill directory are on (the data file's pages it read again, its spill, and its dirty
 * pages written back while it ran, whichever try dirtied them), and the milliseconds some or
 * all of its tasks stalled waiting for memory (reclaim, and refaults of pages it lost). */
export type TryCost = { readonly disk_read_bytes: number; readonly disk_written_bytes: number; readonly memory_some_ms: number; readonly memory_full_ms: number };

const NUMBER_OR_NULL = [
  "allocated_vcpus",
  "physical_cores",
  "threads",
  "memory_limit_bytes",
  "engine_memory_budget_bytes",
  "cold_ms",
  "startup_ms",
  "peak_rss_bytes",
  "peak_cgroup_memory_bytes",
  "peak_anon_bytes",
  "peak_file_bytes",
  "engine_peak_bytes",
  "spill_written_bytes",
  "spill_read_bytes",
  "spill_peak_bytes",
  "engine_spill_written_bytes",
  "engine_spill_read_bytes",
  "engine_spill_runs",
  "engine_spill_splits",
  "runner_jobs",
  "foreign_cpu_cores",
] as const;
const STRING = ["run", "date", "host", "cpu_model", "dataset", "engine_version", "flags"] as const;

/** A record read from a results file, checked once here: a line of another shape, or of
 * another schema version, is an error, never skipped; a version 1 or 2 record is read as
 * version 3. */
export function parseResult(text: string, where: string): Result {
  const read = JSON.parse(text) as Record<string, unknown>;
  const fail = (why: string): never => {
    throw new Error(`${where}: ${why}`);
  };
  const value =
    read.schema === 1
      ? { ...read, schema: SCHEMA_VERSION, engine_spill_written_bytes: null, engine_spill_read_bytes: null, engine_spill_runs: null, engine_spill_splits: null, try_costs: null }
      : read.schema === 2
        ? { ...read, schema: SCHEMA_VERSION, try_costs: null }
        : read;
  if (value.schema !== SCHEMA_VERSION) fail(`schema ${String(value.schema)}, not ${SCHEMA_VERSION}`);
  for (const key of STRING) if (typeof value[key] !== "string") fail(`${key} is not a string`);
  for (const key of NUMBER_OR_NULL) if (value[key] !== null && typeof value[key] !== "number") fail(`${key} is not a number or null`);
  if (!ENGINES.includes(value.engine as Engine)) fail(`engine ${String(value.engine)}`);
  if (!STATUSES.includes(value.status as Status)) fail(`status ${String(value.status)}`);
  if (value.arch !== "x86-64" && value.arch !== "arm64") fail(`arch ${String(value.arch)}`);
  const query = value.query;
  if (typeof query !== "number" || !Number.isInteger(query) || query < 0 || query >= QUERIES) fail(`query ${String(query)}`);
  if (!Array.isArray(value.hot_runs_ms)) fail("hot_runs_ms is not a list");
  if (value.try_costs !== null && !Array.isArray(value.try_costs)) fail("try_costs is not a list or null");
  const source = value.source as Source | undefined;
  if (source?.kind !== "matrix" && source?.kind !== "import") fail("source has no kind");
  const methodology = value.methodology as Methodology | undefined;
  if (methodology === undefined || typeof methodology.tries !== "number") fail("methodology has no tries");
  if (value.status === "ok" && value.cold_ms === null && (value.hot_runs_ms as unknown[]).every((ms) => ms === null)) {
    fail("an ok query with no time");
  }
  return value as unknown as Result;
}

/** Every record of a results file's text. */
export function parseResults(text: string, file: string): Result[] {
  return text
    .split("\n")
    .flatMap((line, at) => (line.trim().length === 0 ? [] : [parseResult(line, `${file}:${at + 1}`)]));
}

/** A query's hot time: its fastest hot try. */
export function hotMs(result: Result): number | null {
  const times = result.hot_runs_ms.filter((ms): ms is number => ms !== null);
  return times.length === 0 ? null : Math.min(...times);
}
