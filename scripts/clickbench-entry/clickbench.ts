/**
 * ClickBench's result file and score, as ClickBench computes them, for the dry run of the entry
 * in `clickbench/wcol` (`.github/workflows/clickbench-entry.yml`).
 *
 * - `resultFromLog` builds a result file from a benchmark log as ClickBench's `sink.parser`
 *   does (`prepare-database.sql`): the header lines its `cloud-init.sh` writes, the lines of
 *   `lib/benchmark-common.sh`, and its checks of a good run.
 * - `score` is the summary of its page (`index.html`): per query, (time + 10 ms) over (the
 *   fastest system's time + 10 ms), a missing time counting as twice the system's slowest (at
 *   least 300 s), and their geometric mean. A cold run is the first try plus the startup time;
 *   a hot run the faster of the other two.
 */

export const QUERIES = 43;

export type Metric = "hot" | "cold";

/** A result file, its fields in ClickBench's order (`collect-new-results.py`). */
export type Result = {
  readonly system: string;
  readonly date: string;
  readonly machine: string;
  readonly cluster_size: number;
  readonly proprietary: string;
  readonly hardware: string;
  readonly tuned: string;
  readonly tags: readonly string[];
  readonly load_time: number;
  readonly data_size: number;
  readonly concurrent_qps: number | null;
  readonly concurrent_error_ratio: number | null;
  readonly startup_time: number | null;
  readonly result: readonly (readonly (number | null)[])[];
  /** From the system's `template.json`, not the result file: the page adds no startup then. */
  readonly query_time_includes_startup?: string;
};

const first = (log: string, pattern: RegExp): string | undefined => pattern.exec(log)?.[1];
const all = (log: string, pattern: RegExp): string[] => [...log.matchAll(pattern)].map((match) => match[1]!);
const nullable = (text: string | undefined): number | null => (text === undefined || text === "null" ? null : Number(text));
const seconds = (text: string): number | null => (text === "null" ? null : Math.round(Number(text) * 1000) / 1000);

/** The result file of a benchmark log, or why ClickBench would drop the run. */
export function resultFromLog(log: string, machine: string, date: string): Result {
  const header = (name: string) => {
    const value = first(log, new RegExp(`${name}: ([^\\n]+)`));
    if (value === undefined) throw new Error(`the log has no "${name}:" line`);
    return value;
  };
  // ClickBench takes each load time's whole seconds, and sums the lines.
  const loads = all(log, /Load time:\s*(?:COPY \d+\n)?(\d+)/g);
  const sizes = all(log, /Data size: *(\d+)/g);
  const runtimes = [...log.matchAll(/\n *\[([\d.]+|null),\s*([\d.]+|null),\s*([\d.]+|null)\]/g)].map((match) =>
    match.slice(1, 4).map(seconds),
  );
  const result: Result = {
    system: header("System name"),
    date,
    machine,
    cluster_size: 1,
    proprietary: header("Proprietary"),
    hardware: "cpu",
    tuned: header("Tuned"),
    tags: JSON.parse(header("Tags")) as string[],
    load_time: loads.reduce((sum, load) => sum + Number(load), 0),
    data_size: sizes.reduce((sum, size) => sum + Number(size), 0),
    concurrent_qps: nullable(first(log, /Concurrent QPS: ([0-9.]+|null)/)),
    concurrent_error_ratio: nullable(first(log, /Concurrent error ratio: ([0-9.]+|null)/)),
    startup_time: nullable(first(log, /Startup time: ([0-9.]+|null)/)),
    result: runtimes,
  };
  if (loads.length === 0) throw new Error("the log has no load time");
  if (runtimes.length !== QUERIES) throw new Error(`the log has ${runtimes.length} queries' times, not ${QUERIES}`);
  if (result.data_size < 5e9) throw new Error(`the data size, ${result.data_size}, is under 5 GB`);
  if (!runtimes.some((tries) => tries.some((time) => time !== null && time > 0.1))) throw new Error("no try took over 0.1 s");
  return result;
}

/** A result file's text, laid out as ClickBench's sink writes it. */
export function formatResult(result: Result): string {
  const value = (number: number | null) => (number === null ? "null" : String(number));
  const rows = result.result.map((tries) => `        [${tries.map(value).join(", ")}]`).join(",\n");
  return `{
    "system": ${JSON.stringify(result.system)},
    "date": "${result.date}",
    "machine": "${result.machine}",
    "cluster_size": 1,
    "proprietary": "${result.proprietary}",
    "hardware": "cpu",
    "tuned": "${result.tuned}",
    "tags": ${JSON.stringify(result.tags)},
    "load_time": ${result.load_time},
    "data_size": ${result.data_size},
    "concurrent_qps": ${value(result.concurrent_qps)},
    "concurrent_error_ratio": ${value(result.concurrent_error_ratio)},
    "startup_time": ${value(result.startup_time)},
    "result": [
${rows}
]
}
`;
}

/** Whether the page leaves a system out of a metric's baseline and summary. */
const excluded = (result: Result, metric: Metric): boolean =>
  metric === "cold" && (result.tags.includes("in-memory") || result.tags.includes("no-cold"));

const startupAdded = (result: Result): boolean =>
  (result.startup_time ?? 0) > 0 && !excluded(result, "cold") && result.query_time_includes_startup !== "yes";

/** A query's three tries, its cold one with the startup time added where the page adds it. */
export function tries(result: Result, query: number): readonly (number | null)[] {
  const times = result.result[query]!;
  if (times[0] === null || times[0] === undefined || !startupAdded(result)) return times;
  return [times[0] + result.startup_time!, times[1] ?? null, times[2] ?? null];
}

/** A query's cold time (its first try) or hot time (the faster of the other two, if both ran). */
export function timeOf(times: readonly (number | null)[], metric: Metric): number | null {
  const [cold, second, third] = times;
  if (metric === "cold") return cold ?? null;
  return second !== null && second !== undefined && third !== null && third !== undefined ? Math.min(second, third) : null;
}

/** Each system's score among `results`, in their order: the geometric mean over the queries of
 * its ratio to the fastest system, `null` for a system the metric leaves out. */
export function score(results: readonly Result[], metric: Metric): (number | null)[] {
  const candidates = results.filter((result) => !excluded(result, metric));
  // The page takes each try's fastest across systems, then the metric of those.
  const baseline = Array.from({ length: QUERIES }, (_, query) =>
    timeOf(
      [0, 1, 2].map((at) => {
        const times = candidates.map((result) => tries(result, query)[at]).filter((time): time is number => time != null);
        return times.length > 0 ? Math.min(...times) : null;
      }),
      metric,
    ),
  );
  return results.map((result) => {
    if (excluded(result, metric)) return null;
    const times = Array.from({ length: QUERIES }, (_, query) => timeOf(tries(result, query), metric));
    const missing = 2 * Math.max(300, ...times.map((time) => time ?? 0));
    const logs = baseline.flatMap((best, query) =>
      best === null ? [] : [Math.log((0.01 + (times[query] ?? missing)) / (0.01 + best))],
    );
    return logs.length > 0 ? Math.exp(logs.reduce((sum, log) => sum + log, 0) / logs.length) : null;
  });
}

/** The sum of a system's times for a metric, and how many queries have none. */
export function total(result: Result, metric: Metric): { seconds: number; missing: number } {
  const times = Array.from({ length: QUERIES }, (_, query) => timeOf(tries(result, query), metric));
  return {
    seconds: times.reduce<number>((sum, time) => sum + (time ?? 0), 0),
    missing: times.filter((time) => time === null).length,
  };
}
