/** The measurements in docs/results that the site shows: the newest CI run against DuckDB, the grid of all three engines on one machine, and ClickBench's published results. */

import fs from "node:fs";
import path from "node:path";

export type BenchRow = {
  readonly query: string;
  readonly wcolMs: number;
  readonly duckdbMs: number;
  /** WCOL's time over DuckDB's, 10 ms added to both, as ClickBench does. */
  readonly ratio: number;
  readonly matched: boolean;
};

/** One bench.yml run on one CPU architecture. */
export type BenchRun = {
  readonly file: string;
  readonly date: string;
  readonly run: string;
  readonly commit: string;
  readonly cpu: string;
  readonly rows: readonly BenchRow[];
};

/** The columns read here; bench-csv.ts writes them. */
type RunColumn = "date" | "run" | "commit" | "arch" | "machine" | "query" | "wcol_ms" | "duckdb_ms" | "wcol_answer";

export function parseCsv<Name extends string>(text: string): Record<Name, string>[] {
  const cells = (line: string) => [...line.matchAll(/(?:^|,)(?:"([^"]*)"|([^,]*))/g)].map((m) => m[1] ?? m[2] ?? "");
  const [header = "", ...lines] = text.trim().split("\n");
  const names = cells(header);
  return lines.map((line) => {
    const values = cells(line);
    return Object.fromEntries(names.map((name, i) => [name, values[i]])) as Record<Name, string>;
  });
}

function runOf(file: string, arch: string, all: readonly Record<RunColumn, string>[]): BenchRun {
  const rows = all.filter((row) => row.arch === arch);
  const first = rows[0];
  if (!first) throw new Error(`no ${arch} rows in ${file}`);
  return {
    file,
    date: first.date,
    run: first.run,
    commit: first.commit,
    cpu: first.machine.split(", ")[1] ?? first.machine,
    rows: rows.map((row) => {
      const [wcolMs, duckdbMs] = [Number(row.wcol_ms), Number(row.duckdb_ms)];
      return { query: row.query, wcolMs, duckdbMs, ratio: (wcolMs + 10) / (duckdbMs + 10), matched: row.wcol_answer === "match" };
    }),
  };
}

/** The newest run in `dir`: GitHub's run ids grow with time. */
export function latestRun(dir: string): { x86: BenchRun; arm: BenchRun } {
  const newest = fs
    .readdirSync(dir)
    .filter((file) => /^ci-full-hits-\w+\.csv$/.test(file))
    .map((file) => ({ file, rows: parseCsv<RunColumn>(fs.readFileSync(path.join(dir, file), "utf8")) }))
    .sort((a, b) => Number(b.rows[0]?.run) - Number(a.rows[0]?.run))[0];
  if (!newest) throw new Error(`no ci-full-hits-*.csv in ${dir}`);
  return { x86: runOf(newest.file, "x86-64", newest.rows), arm: runOf(newest.file, "arm64", newest.rows) };
}

export const geomean = (ratios: readonly number[]) => Math.exp(ratios.reduce((sum, ratio) => sum + Math.log(ratio), 0) / ratios.length);

export const meanRatio = (rows: readonly BenchRow[]): number => geomean(rows.map((row) => row.ratio));

export function totalSeconds(run: BenchRun, engine: "wcolMs" | "duckdbMs"): string {
  return `${(run.rows.reduce((sum, row) => sum + row[engine], 0) / 1000).toFixed(1)} s`;
}

export const ENGINES = ["wcol", "duckdb", "clickhouse"] as const;
export type Engine = (typeof ENGINES)[number];
export const NAME: Readonly<Record<Engine, string>> = { wcol: "WCOL", duckdb: "DuckDB", clickhouse: "ClickHouse" };

export type Answer = {
  readonly query: string;
  /** Why the engine gave no answer; `null` if it gave one. */
  readonly failure: string | null;
  /** The faster of the second and third tries. */
  readonly ms: number;
  /** The first try, with the file out of the cache. */
  readonly coldMs: number;
};

/** One engine with one number of threads and one memory limit. */
export type Cell = {
  readonly engine: Engine;
  readonly version: string;
  readonly dates: readonly string[];
  /** One on each core, and past the machine's cores two on each: 12 threads are six cores. */
  readonly threads: number;
  readonly memoryMib: number;
  /** What the engine was told to use of the limit. */
  readonly budgetMib: number;
  readonly answers: readonly Answer[];
  /** How many of the queries it answered. */
  readonly finished: number;
  /** The total of the queries' times, and of their first tries: `null` unless it answered them all. */
  readonly seconds: number | null;
  readonly coldSeconds: number | null;
  readonly startupMs: number;
  /** The most of its own memory, without the file cache, that a query took. */
  readonly peakMemoryMib: number;
  /** The most a query wrote to disk. */
  readonly writtenMib: number;
};

export type Grid = { readonly machine: string; readonly cells: readonly Cell[] };

type GridColumn = "date" | "engine" | "version" | "machine" | "threads" | "memory_mib" | "budget_mib" | "query" | "status" | "try1_ms" | "try2_ms" | "try3_ms" | "startup_ms" | "peak_memory_mib" | "written_mib";

/** An `incorrect_answer` is an answer all the same: the page names the one there is. */
const FAILURE: Readonly<Record<string, string | null>> = {
  ok: null,
  incorrect_answer: null,
  out_of_memory: "out of memory",
  planning_refusal: "refused: needs more memory",
  timeout: "stopped after 300 s",
  execution_failure: "failed",
};

function answerOf(row: Record<GridColumn, string>): Answer {
  const failure = FAILURE[row.status];
  if (failure === undefined) throw new Error(`${row.query}: unknown status ${row.status}`);
  return { query: row.query, failure, ms: Math.min(Number(row.try2_ms), Number(row.try3_ms)), coldMs: Number(row.try1_ms) };
}

export function readGrid(file: string): Grid {
  const rows = parseCsv<GridColumn>(fs.readFileSync(file, "utf8"));
  const cellOf = (row: Record<GridColumn, string>) => `${row.engine} ${row.threads} ${row.memory_mib}`;
  const cells = [...new Set(rows.map(cellOf))].map((cell): Cell => {
    const group = rows.filter((row) => cellOf(row) === cell);
    const { engine, version, threads, memory_mib, budget_mib, startup_ms } = group[0]!;
    const answers = group.map(answerOf);
    const finished = answers.filter((answer) => answer.failure === null).length;
    const total = (of: (answer: Answer) => number) => (finished === answers.length ? answers.reduce((sum, answer) => sum + of(answer), 0) / 1000 : null);
    return {
      engine: engine as Engine,
      version,
      dates: group.map((row) => row.date),
      threads: Number(threads),
      memoryMib: Number(memory_mib),
      budgetMib: Number(budget_mib),
      answers,
      finished,
      seconds: total((answer) => answer.ms),
      coldSeconds: total((answer) => answer.coldMs),
      startupMs: Number(startup_ms),
      peakMemoryMib: Math.max(...group.map((row) => Number(row.peak_memory_mib))),
      writtenMib: Math.max(...group.map((row) => Number(row.written_mib))),
    };
  });
  return { machine: rows[0]!.machine, cells };
}

/** How many times faster WCOL is than another engine on one of ClickBench's machines, in its published results. */
export type Published = {
  /** ClickBench's commit with the results. */
  readonly commit: string;
  readonly machine: string;
  readonly vcpus: number;
  readonly memoryMib: number;
  readonly wcolDate: string;
  readonly against: Exclude<Engine, "wcol">;
  readonly againstDate: string;
  readonly hot: number;
  readonly cold: number;
};

/** The columns that clickbench-csv.ts writes. */
type PublishedColumn = "clickbench_commit" | "machine" | "vcpus" | "memory_gib" | "wcol_date" | "against" | "against_date" | "hot_times_faster" | "cold_times_faster";

/** The home and Benchmarks pages say that WCOL is faster than DuckDB on every machine, so no other results are read. */
export function readPublished(file: string): Published[] {
  const published = parseCsv<PublishedColumn>(fs.readFileSync(file, "utf8")).map((row) => ({
    commit: row.clickbench_commit,
    machine: row.machine,
    vcpus: Number(row.vcpus),
    memoryMib: Number(row.memory_gib) * 1024,
    wcolDate: row.wcol_date,
    against: row.against as Published["against"],
    againstDate: row.against_date,
    hot: Number(row.hot_times_faster),
    cold: Number(row.cold_times_faster),
  }));
  if (published.some(({ against, hot, cold }) => against === "duckdb" && Math.min(hot, cold) <= 1)) throw new Error("WCOL is no longer faster than DuckDB on all of ClickBench's machines: change the text on it");
  return published;
}

/** WCOL over ClickBench's 43 queries, with each query's whole process held to a limit. */
export type LowMemory = { readonly limitMb: number; readonly seconds: number; readonly slowest: number; readonly writtenGb: number };

/** WCOL on Cloudflare against ClickBench's published result of Amazon Athena, both reading the same file. */
export type AgainstAthena = {
  readonly file: string;
  readonly date: string;
  readonly athenaDate: string;
  readonly rows: readonly AthenaRow[];
};

/** Seconds: a query's first try, and the faster of its second and third. */
export type AthenaRow = { readonly query: string; readonly first: number; readonly repeat: number; readonly athenaFirst: number; readonly athenaRepeat: number };

type AthenaColumn = "date" | "query" | "wcol_first_s" | "wcol_second_s" | "wcol_third_s" | "athena_date" | "athena_first_s" | "athena_second_s" | "athena_third_s";

/** The home and Benchmarks pages say that WCOL's totals are the lower ones, so no other results are read. */
export function readAgainstAthena(file: string): AgainstAthena {
  const all = parseCsv<AthenaColumn>(fs.readFileSync(file, "utf8"));
  const rows = all.map((row) => ({
    query: row.query,
    first: Number(row.wcol_first_s),
    repeat: Math.min(Number(row.wcol_second_s), Number(row.wcol_third_s)),
    athenaFirst: Number(row.athena_first_s),
    athenaRepeat: Math.min(Number(row.athena_second_s), Number(row.athena_third_s)),
  }));
  const against = { file: path.basename(file), date: all[0]!.date, athenaDate: all[0]!.athena_date, rows };
  if (rows.length !== 43 || athenaTotal(against, "first") >= athenaTotal(against, "athenaFirst") || athenaTotal(against, "repeat") >= athenaTotal(against, "athenaRepeat")) throw new Error(`WCOL is not faster than Athena over all 43 queries in ${file}: change the text on it`);
  return against;
}

export const athenaTotal = ({ rows }: AgainstAthena, time: Exclude<keyof AthenaRow, "query">): number => sum(rows.map((row) => row[time]));

const sum = (values: readonly number[]) => values.reduce((total, value) => total + value, 0);

/** The first pass at each limit, the least memory last. */
export function readLowMemory(file: string): LowMemory[] {
  const rows = parseCsv<"pass" | "memory_limit_mb" | "query" | "seconds" | "spill_written_mb">(fs.readFileSync(file, "utf8"));
  return distinct(rows.map((row) => Number(row.memory_limit_mb))).reverse().map((limitMb) => {
    const at = rows.filter((row) => Number(row.memory_limit_mb) === limitMb);
    const pass = at.filter((row) => row.pass === at[0]!.pass);
    if (pass.length !== 43) throw new Error(`${pass.length} queries at ${limitMb} MB in ${file}`);
    const seconds = pass.map((row) => Number(row.seconds));
    return { limitMb, seconds: sum(seconds), slowest: Math.max(...seconds), writtenGb: sum(pass.map((row) => Number(row.spill_written_mb))) / 1000 };
  });
}

/** How many of ClickBench's 43 queries an engine finished in 96 MB, at any of the settings tried. */
export type InLittleMemory = { readonly name: string; readonly version: string; readonly finished: number };

/** Each engine as the page names it. Polars and DataFusion also ran from Python, where they finished fewer, so those rows are left out. */
const ENGINE_NAMES: Readonly<Record<string, string | null>> = {
  wcol: "WCOL",
  iceblood: "iceblood, a process for each query",
  "iceblood (server)": "iceblood, as a server",
  zpq: "zpq",
  datafusion: "DataFusion",
  "datafusion (Python)": null,
  rudb: "rudb",
  clickhouse: "ClickHouse",
  polars: "Polars",
  "polars (Python)": null,
  roastedduck: "RoastedDuck",
  sail: "Sail",
  duckdb: "DuckDB",
  pintaildb: "PintailDB",
  krishiv: "Krishiv",
  hyper: "Hyper",
  chdb: "chDB",
  tritium: "tritium",
  keyten: "Keyten",
  ctrlb: "CtrlB",
  spiceai: "Spice.ai",
  opteryx: "Opteryx",
  pivot: "Pivot",
  cedardb: "CedarDB",
};

/** The engines with the most queries finished first. A run that was paused for other work does not count, as a pause can help an engine. */
export function readInLittleMemory(file: string): InLittleMemory[] {
  const rows = parseCsv<"engine" | "version" | "settings" | "query" | "result">(fs.readFileSync(file, "utf8"));
  const engines = [...new Set(rows.map((row) => row.engine))].flatMap((engine): InLittleMemory[] => {
    const name = ENGINE_NAMES[engine];
    if (name === undefined) throw new Error(`no name for ${engine} in ${file}`);
    if (name === null) return [];
    const runs = rows.filter((row) => row.engine === engine);
    const finished = new Set(runs.filter((row) => row.result === "finished" && !row.settings.includes("paused")).map((row) => row.query));
    return [{ name, version: runs[0]!.version, finished: finished.size }];
  });
  const all = engines.filter(({ finished }) => finished === 43).map(({ name }) => name);
  if (all.join() !== "WCOL") throw new Error(`the Benchmarks page says that only WCOL finished every query in 96 MB, but ${file} has ${listed(all)}`);
  return engines.sort((a, b) => b.finished - a.finished || a.name.localeCompare(b.name));
}

export const memoryName = (mib: number) => (mib < 1024 ? `${mib} MiB` : `${mib / 1024} GiB`);
/** The machine's cores. */
export const CORES = 6;
export const threadsName = (threads: number) => (threads > CORES ? `${threads} threads` : `${threads} core${threads === 1 ? "" : "s"}`);
export const distinct = (values: readonly number[]) => [...new Set(values)].sort((a, b) => a - b);
/** The middle of the times an engine took to start. */
export const middleStartup = (cells: readonly Cell[], engine: Engine): number => middleOf(cells.filter((cell) => cell.engine === engine).map((cell) => cell.startupMs));
export const middleOf = (values: readonly number[]) => [...values].sort((a, b) => a - b)[Math.floor(values.length / 2)]!;

/** The queries `slow` lost most time on to `fast`, together at least four fifths of the time between their totals. */
export function costliest(slow: Cell, fast: Cell): { readonly queries: readonly string[]; readonly seconds: number } {
  const lost = slow.answers.map((answer, i) => ({ query: answer.query, seconds: (answer.ms - fast.answers[i]!.ms) / 1000 })).sort((a, b) => b.seconds - a.seconds);
  const enough = 0.8 * (slow.seconds! - fast.seconds!);
  let seconds = 0;
  const queries: string[] = [];
  for (const one of lost) {
    if (seconds >= enough) break;
    seconds += one.seconds;
    queries.push(one.query);
  }
  return { queries, seconds };
}

/** How many times as fast as `other` an engine is, on the geometric mean over the queries both answered. Like ClickBench, it adds 10 ms to each time, so that the shortest queries do not decide it. */
export function timesAsFast(one: Cell, other: Cell, of: (answer: Answer) => number): { readonly times: number; readonly queries: number } {
  const ratios = one.answers.flatMap((answer, i) => {
    const against = other.answers[i]!;
    return answer.failure === null && against.failure === null ? [(of(against) + 10) / (of(answer) + 10)] : [];
  });
  return { times: geomean(ratios), queries: ratios.length };
}

/**
 * ClickBench's cold score of each engine at one configuration. A query's ratio is its first try, plus the time to
 * start, over the fastest engine's; a query without an answer counts as twice the engine's slowest, and as 600 s at
 * least. The score is the geometric mean of the ratios.
 */
function coldScores(cells: readonly Cell[], startup: "with startup" | "without startup"): number[] {
  const times = cells.map((cell) => cell.answers.map((answer) => (answer.failure === null ? answer.coldMs + (startup === "with startup" ? cell.startupMs : 0) : null)));
  const fastest = times[0]!.map((_, q) => Math.min(...times.map((some) => some[q] ?? Infinity)));
  return times.map((some) => {
    const missing = 2 * Math.max(300_000, ...some.map((ms) => ms ?? 0));
    const ratios = some.flatMap((ms, q) => (fastest[q] === Infinity ? [] : [((ms ?? missing) + 10) / (fastest[q]! + 10)]));
    return geomean(ratios);
  });
}

export const fasterOn = (one: Cell, other: Cell) => one.answers.filter((answer, i) => answer.ms < other.answers[i]!.ms).length;
export const listed = (items: readonly string[]) => (items.length < 2 ? items.join() : `${items.slice(0, -1).join(", ")} and ${items.at(-1)}`);

/** Such as "20 December". */
export const dayText = (date: string) => new Date(date).toLocaleDateString("en-GB", { day: "numeric", month: "long", timeZone: "UTC" });

/** The days the cells were measured, such as "20 and 21 December". */
export function daysOf(cells: readonly Cell[]): string {
  const days = [...new Set(cells.flatMap((cell) => cell.dates))].sort().map(dayText);
  const month = days[0]!.split(" ")[1]!;
  return days.every((day) => day.endsWith(month)) ? `${listed(days.map((day) => day.split(" ")[0]!))} ${month}` : listed(days);
}

/** A page must not outlive the numbers it quotes. */
export function cellAt(cells: readonly Cell[], engine: Engine, threads: number, memoryMib: number): Cell {
  const cell = cells.find((one) => one.engine === engine && one.threads === threads && one.memoryMib === memoryMib);
  if (!cell) throw new Error(`the scaling grid has no ${engine} with ${threads} threads and ${memoryMib} MiB`);
  return cell;
}

/** The engines' cold scores at a cell's configuration. */
export const scoresAt = (cells: readonly Cell[], { threads, memoryMib }: Cell, startup: "with startup" | "without startup") => coldScores(ENGINES.map((engine) => cellAt(cells, engine, threads, memoryMib)), startup);

/** An engine's cells at the configurations where its cold score is the best. */
export const bestScored = (cells: readonly Cell[], engine: Engine, startup: "with startup" | "without startup"): Cell[] =>
  cells.filter((cell) => {
    const scores = scoresAt(cells, cell, startup);
    return cell.engine === engine && scores[ENGINES.indexOf(engine)] === Math.min(...scores);
  });
