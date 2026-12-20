/**
 * Matrix records (`schema.ts`) gathered into points: one engine at one configuration of one
 * machine, over the 43 queries. Pure; the charts (`charts.ts`) and the report (`report.ts`)
 * draw and tabulate these and nothing else.
 *
 * - A **series** is what a chart draws as one line: an engine at one version on one machine,
 *   measured one way. Its points differ only in CPUs and memory.
 * - A point's **memory** is its hard limit where one was enforced, else the engine's budget
 *   (`enforced` says which); a point with neither has none and is drawn on no memory axis.
 * - A query **ran** when it gave an answer within the limits, whether or not the answer matched
 *   DuckDB's (`incorrect_answer` ran: its time is the engine's for its own entry's query text,
 *   which for another engine can differ in meaning, such as ClickHouse's `length` in bytes). A
 *   point is **complete** when all 43 ran. Its totals sum the queries that ran; an incomplete
 *   point's total is over fewer queries, so it is never joined to a line.
 * - A query measured twice at one configuration (a rerun) counts once: the latest record not
 *   marked disturbed, else the latest.
 */
import type { Engine, Methodology, Result, Status } from "./schema.ts";
import { hotMs, QUERIES } from "./schema.ts";

export type Point = {
  readonly series: string;
  readonly engine: Engine;
  readonly label: string;
  readonly host: string;
  readonly arch: Result["arch"];
  readonly cpu_model: string;
  readonly dataset: string;
  readonly methodology: Methodology;
  readonly run: string;
  readonly runs: readonly string[];
  readonly date: string;
  readonly vcpus: number | null;
  readonly cores: number | null;
  readonly threads: number | null;
  readonly memory_bytes: number | null;
  readonly enforced: boolean;
  readonly engine_memory_budget_bytes: number | null;
  /** The configuration's record of each query, in query order; missing queries are absent. */
  readonly records: readonly Result[];
  readonly statuses: Readonly<Partial<Record<Status, number>>>;
  /** Queries measured at all (43 once the configuration has run through). */
  readonly measured: number;
  /** Queries that ran to an answer within the limits. */
  readonly ran: number;
  /** Of those, the answers not found wrong. */
  readonly ok: number;
  /** Of those, the answers checked and found right. */
  readonly verified: number;
  readonly complete: boolean;
  readonly hot_total_ms: number | null;
  readonly cold_total_ms: number | null;
  readonly startup_ms: number | null;
  readonly peak_rss_bytes: number | null;
  readonly peak_cgroup_memory_bytes: number | null;
  readonly peak_anon_bytes: number | null;
  readonly spill_written_bytes: number | null;
  readonly spill_peak_bytes: number | null;
  readonly disturbed: number;
};

const ENGINE_NAMES: Readonly<Record<Engine, string>> = {
  wcol: "WCOL",
  duckdb: "DuckDB",
  clickhouse: "ClickHouse",
  polars: "Polars",
  datafusion: "DataFusion",
};
export const engineName = (engine: Engine): string => ENGINE_NAMES[engine];

/** The series of a record: engine, version and machine, and how it was measured. An imported
 * run is its own series: another run of the same commit was another VM, not a rerun. */
export function seriesOf(result: Result): string {
  const m = result.methodology;
  return [
    result.source.kind === "import" ? result.run : "",
    result.host,
    result.arch,
    result.cpu_model,
    result.dataset,
    result.engine,
    result.engine_version,
    result.commit ?? "",
    m.enforcement,
    m.timing,
    m.cold,
    m.page_cache,
  ].join("|");
}

/** The configuration of a record within its series. */
const configOf = (result: Result): string =>
  [result.allocated_vcpus, result.physical_cores, result.threads, result.memory_limit_bytes, result.engine_memory_budget_bytes].join("|");

/** A query that gave an answer within the limits, right or not. */
export const ran = (record: Result): boolean => record.status === "ok" || record.status === "incorrect_answer";

const later = (a: Result, b: Result): Result => {
  if (a.disturbed !== b.disturbed) return a.disturbed ? b : a;
  return a.date >= b.date ? a : b;
};

const sum = (values: readonly (number | null)[]): number | null => {
  const known = values.filter((value): value is number => value !== null);
  return known.length === 0 ? null : known.reduce((total, value) => total + value, 0);
};
const max = (values: readonly (number | null)[]): number | null => {
  const known = values.filter((value): value is number => value !== null);
  return known.length === 0 ? null : Math.max(...known);
};

/** Every point of `results`, ordered by series, then CPUs, then memory. */
export function pointsOf(results: readonly Result[]): Point[] {
  const latest = new Map<string, Result>();
  for (const result of results) {
    const key = `${seriesOf(result)}#${configOf(result)}#${result.query}`;
    const seen = latest.get(key);
    latest.set(key, seen === undefined ? result : later(seen, result));
  }
  const groups = new Map<string, Result[]>();
  for (const [key, result] of latest) {
    const group = key.slice(0, key.lastIndexOf("#"));
    groups.set(group, [...(groups.get(group) ?? []), result]);
  }
  const points = [...groups.values()].map((records) => pointOf(records.sort((a, b) => a.query - b.query)));
  const order = (point: Point) =>
    `${point.series}|${String(point.vcpus ?? 0).padStart(4, "0")}|${String(point.memory_bytes ?? 0).padStart(16, "0")}`;
  return points.sort((a, b) => (order(a) < order(b) ? -1 : order(a) > order(b) ? 1 : 0));
}

function pointOf(records: readonly Result[]): Point {
  const first = records[0]!;
  const statuses: Partial<Record<Status, number>> = {};
  for (const record of records) statuses[record.status] = (statuses[record.status] ?? 0) + 1;
  const answered = records.filter(ran);
  const ok = answered.filter((record) => record.status === "ok");
  const runs = [...new Set(records.map((record) => record.run))].sort();
  // A WCOL build's commit, and the variant after it where one of several ran (`engines.ts`).
  const commit = first.commit?.slice(0, 8);
  const version =
    first.engine === "wcol" && commit !== undefined ? (first.engine_version.startsWith(`${commit} `) ? first.engine_version : commit) : first.engine_version.split(" ")[0]!;
  return {
    series: seriesOf(first),
    engine: first.engine,
    label: `${engineName(first.engine)} ${version}`,
    host: first.host,
    arch: first.arch,
    cpu_model: first.cpu_model,
    dataset: first.dataset,
    methodology: first.methodology,
    run: runs[runs.length - 1]!,
    runs,
    date: records.reduce((last, record) => (record.date > last ? record.date : last), first.date),
    vcpus: first.allocated_vcpus,
    cores: first.physical_cores,
    threads: first.threads,
    memory_bytes: first.memory_limit_bytes ?? first.engine_memory_budget_bytes,
    enforced: first.memory_limit_bytes !== null,
    engine_memory_budget_bytes: first.engine_memory_budget_bytes,
    records,
    statuses,
    measured: records.length,
    ran: answered.length,
    ok: ok.length,
    verified: ok.filter((record) => record.correctness === "match" || record.correctness === "match_at_tie").length,
    complete: answered.length === QUERIES,
    hot_total_ms: sum(answered.map(hotMs)),
    cold_total_ms: sum(answered.map((record) => record.cold_ms)),
    startup_ms: first.startup_ms,
    peak_rss_bytes: max(records.map((record) => record.peak_rss_bytes)),
    peak_cgroup_memory_bytes: max(records.map((record) => record.peak_cgroup_memory_bytes)),
    peak_anon_bytes: max(records.map((record) => record.peak_anon_bytes)),
    spill_written_bytes: sum(records.map((record) => record.spill_written_bytes)),
    spill_peak_bytes: max(records.map((record) => record.spill_peak_bytes)),
    disturbed: records.filter((record) => record.disturbed).length,
  };
}

/** ClickBench's shift, added to both times before a ratio, so that a query answered in a few
 * milliseconds (from the footer) does not swing the mean. */
export const SHIFT_MS = 10;

export type Speedup = {
  readonly wcol: Point;
  readonly other: Point;
  readonly metric: "hot" | "cold";
  /** The geometric mean over `queries` of (other + 10 ms) / (WCOL + 10 ms): above 1, WCOL is faster. */
  readonly geomean: number;
  readonly queries: number;
  /** Both engines ran all 43 queries: the mean is over the whole workload, not a common subset. */
  readonly full: boolean;
};

/** Whether two points measured the same configuration of the same machine, so that their times
 * compare: an imported run's points only within that run (a CI runner's CPU varies by job). */
export function comparable(a: Point, b: Point): boolean {
  const same = (point: Point) =>
    [
      point.host,
      point.arch,
      point.cpu_model,
      point.dataset,
      point.vcpus,
      point.threads ?? "",
      point.memory_bytes ?? "",
      point.enforced,
      point.methodology.timing,
      point.methodology.cold,
      point.records[0]?.source.kind === "import" ? point.run : "",
    ].join("|");
  return same(a) === same(b);
}

/** WCOL's speedup over `other` on the queries both ran, or `null` if they share none. */
export function speedupOf(wcol: Point, other: Point, metric: "hot" | "cold"): Speedup | null {
  const time = (record: Result) => (metric === "hot" ? hotMs(record) : record.cold_ms);
  const theirs = new Map(other.records.filter(ran).map((record) => [record.query, time(record)]));
  const logs = wcol.records.flatMap((record) => {
    const mine = ran(record) ? time(record) : null;
    const their = theirs.get(record.query);
    return mine === null || their === null || their === undefined ? [] : [Math.log((their + SHIFT_MS) / (mine + SHIFT_MS))];
  });
  if (logs.length === 0) return null;
  return {
    wcol,
    other,
    metric,
    geomean: Math.exp(logs.reduce((total, log) => total + log, 0) / logs.length),
    queries: logs.length,
    full: wcol.complete && other.complete && logs.length === QUERIES,
  };
}

/** Every WCOL point's speedup over each comparable point of another engine. */
export function speedups(points: readonly Point[], metric: "hot" | "cold"): Speedup[] {
  return points
    .filter((point) => point.engine === "wcol")
    .flatMap((wcol) =>
      points
        .filter((other) => other.engine !== "wcol" && comparable(wcol, other))
        .flatMap((other) => {
          const speedup = speedupOf(wcol, other, metric);
          return speedup === null ? [] : [speedup];
        }),
    );
}

/** ClickBench's cold score of each point among `group` (comparable points of one machine and
 * configuration): per query, (time + 10 ms) / (the fastest point's + 10 ms), a missing time
 * counting as twice the point's slowest (at least 300 s), then their geometric mean. */
export function coldScores(group: readonly Point[]): Map<Point, number> {
  const cold = (point: Point, query: number) => {
    const record = point.records.find((one) => one.query === query);
    return record !== undefined && ran(record) && record.cold_ms !== null ? record.cold_ms + (point.startup_ms ?? 0) : null;
  };
  const best = Array.from({ length: QUERIES }, (_, query) => {
    const times = group.map((point) => cold(point, query)).filter((time): time is number => time !== null);
    return times.length === 0 ? null : Math.min(...times);
  });
  return new Map(
    group.map((point) => {
      const times = Array.from({ length: QUERIES }, (_, query) => cold(point, query));
      const missing = 2 * Math.max(300_000, ...times.map((time) => time ?? 0));
      const logs = best.flatMap((fastest, query) =>
        fastest === null ? [] : [Math.log((SHIFT_MS + (times[query] ?? missing)) / (SHIFT_MS + fastest))],
      );
      return [point, Math.exp(logs.reduce((total, log) => total + log, 0) / Math.max(1, logs.length))];
    }),
  );
}
