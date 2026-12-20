/**
 * The cold bench's results (`.github/workflows/cold-bench.yml`), from what each entry's run left:
 * ClickBench's result file and scores (`../clickbench-entry/clickbench.ts`), each try's wall time
 * and page cache as the wrapper saw them (`query`), startup by kind (`engine.sh`), WCOL's split
 * cold runs (`wcol-split.sh`) and its answers against DuckDB's (`../clickbench-entry/answers.ts`).
 * Pure: `report.ts` reads the files and writes what these return.
 *
 * Three cold times, kept apart:
 * - **engine**: the first try as the engine timed it, the result file's. WCOL's runs from opening
 *   the file to the answer written; DuckDB's and ClickHouse's are their own timers.
 * - **ClickBench**: the engine's, plus the startup time, as ClickBench's page adds it.
 * - **end to end**: the entry's `./query` from launch to exit, so a process a query counts its
 *   start once, inside; a server's start (ClickBench's startup time) is added, as it ran before.
 */
import { QUERIES, score, timeOf, total, tries as cbTries, type Result } from "../clickbench-entry/clickbench.ts";

/** One try of a query: the engine's time as the driver recorded it, and the wrapper's view. */
export type Try = {
  readonly query: number;
  readonly at: number;
  /** Seconds, as the engine reported them; `null` if the try failed. */
  readonly engine: number | null;
  /** Seconds of the entry's `./query`, launch to exit. */
  readonly wall: number;
  /** Bytes of hits.parquet in the page cache as the try started. */
  readonly cached: number | null;
  readonly exit: number;
};

export type StartupKind = "process" | "cold" | "warm";

/** Three tries of a startup kind (`engine.sh`). */
export type Startup = {
  readonly system: string;
  readonly server: boolean;
  readonly kind: StartupKind;
  readonly wall_s: readonly number[];
  readonly engine_s: readonly (number | null)[];
  readonly median_wall_s: number;
};

/** One entry's run: its ClickBench directory name, result file, tries and startups. */
export type System = {
  readonly name: string;
  readonly result: Result;
  readonly tries: readonly Try[];
  readonly startup: readonly Startup[];
};

/** A query's report from `native_bench --timing` (`wcol-split.sh`). */
export type Split = {
  readonly name: string;
  readonly status: string;
  readonly why?: string;
  readonly runs?: readonly { readonly ms: number; readonly cpu_ms: number; readonly split_ms: Readonly<Record<string, number>> }[];
  readonly process_wall_ms: number;
};

/** A WCOL answer against DuckDB's (`answers.ts`). */
export type Answer = { readonly name: string; readonly status: string; readonly why?: string };

const SHORT: Readonly<Record<string, string>> = {
  wcol: "WCOL",
  "duckdb-parquet": "DuckDB",
  "clickhouse-parquet": "ClickHouse",
  polars: "Polars",
  datafusion: "DataFusion",
};
export const shortName = (system: string): string => SHORT[system] ?? system;

const lines = (text: string): string[] => text.split("\n").filter((line) => line.trim().length > 0);

/** Each try of a run: the driver's `result.csv` (`<query from 1>,<try>,<seconds|null>`) beside
 * the wrapper's `tries.csv` (`<cached bytes>,<start>,<end>,<exit>`), written in the same order. */
export function parseTries(resultCsv: string, triesCsv: string): Try[] {
  const driver = lines(resultCsv);
  const wrapper = lines(triesCsv);
  if (driver.length !== wrapper.length) throw new Error(`${driver.length} tries in result.csv, ${wrapper.length} in tries.csv`);
  return driver.map((line, at) => {
    const [query, tried, engine] = line.split(",");
    const [cached, start, end, exit] = wrapper[at].split(",");
    return {
      query: Number(query) - 1,
      at: Number(tried),
      engine: engine === "null" ? null : Number(engine),
      wall: Number(end) - Number(start),
      cached: cached === "null" || cached === "" ? null : Number(cached),
      exit: Number(exit),
    };
  });
}

const tryOf = (system: System, query: number, at: number): Try | undefined =>
  system.tries.find((tried) => tried.query === query && tried.at === at);

const isServer = (system: System): boolean => system.startup.some((startup) => startup.server);

export type Metric = "hot" | "cold" | "coldEngine" | "coldEndToEnd";

/** A query's time under a metric, `null` if it has none. */
export function timeFor(system: System, query: number, metric: Metric): number | null {
  switch (metric) {
    case "hot":
      return timeOf(cbTries(system.result, query), "hot");
    case "cold":
      return timeOf(cbTries(system.result, query), "cold");
    case "coldEngine":
      return system.result.result[query]?.[0] ?? null;
    case "coldEndToEnd": {
      const first = tryOf(system, query, 1);
      if (first === undefined || first.engine === null) return null;
      return first.wall + (isServer(system) ? (system.result.startup_time ?? 0) : 0);
    }
  }
}

/** The result file with each cold try its end-to-end time and no startup to add: ClickBench's
 * cold score of it counts each start once. */
const endToEnd = (system: System): Result => ({
  ...system.result,
  startup_time: null,
  result: system.result.result.map((times, query) => [timeFor(system, query, "coldEndToEnd"), times[1] ?? null, times[2] ?? null]),
});

export type Scores = {
  readonly hot: number | null;
  readonly cold: number | null;
  readonly coldEngine: number | null;
  readonly coldEndToEnd: number | null;
};

/** ClickBench's scores among `systems` (the geometric mean of each query's time + 10 ms over the
 * fastest's + 10 ms), and the cold score of the engines' own times, without the startup
 * ClickBench adds, and of end-to-end times. */
export function scores(systems: readonly System[]): Scores[] {
  const results = systems.map((system) => system.result);
  const engineOnly = results.map((result) => ({ ...result, startup_time: null }));
  const [hot, cold, coldEngine, coldEndToEnd] = [
    score(results, "hot"),
    score(results, "cold"),
    score(engineOnly, "cold"),
    score(systems.map(endToEnd), "cold"),
  ];
  return systems.map((_, at) => ({
    hot: hot[at] ?? null,
    cold: cold[at] ?? null,
    coldEngine: coldEngine[at] ?? null,
    coldEndToEnd: coldEndToEnd[at] ?? null,
  }));
}

/** The sum of a system's times under a metric, and how many queries have none. */
export function sum(system: System, metric: Metric): { seconds: number; missing: number } {
  if (metric === "hot" || metric === "cold") return total(system.result, metric);
  const times = Array.from({ length: QUERIES }, (_, query) => timeFor(system, query, metric));
  return { seconds: times.reduce<number>((acc, time) => acc + (time ?? 0), 0), missing: times.filter((time) => time === null).length };
}

/** How many queries each system is fastest at (ties count for each). */
export function wins(systems: readonly System[], metric: Metric): number[] {
  const won = systems.map(() => 0);
  for (let query = 0; query < QUERIES; query++) {
    const times = systems.map((system) => timeFor(system, query, metric));
    const best = Math.min(...times.filter((time): time is number => time !== null));
    times.forEach((time, at) => {
      if (time !== null && time === best) won[at] += 1;
    });
  }
  return won;
}

/** The most of hits.parquet the page cache held as any cold try started, and the least as any
 * hot try did. */
export function cacheAtStart(system: System): { coldMax: number | null; hotMin: number | null } {
  const of = (cold: boolean) => system.tries.filter((tried) => (tried.at === 1) === cold).map((tried) => tried.cached);
  const known = (values: (number | null)[]) => values.filter((value): value is number => value !== null);
  const [cold, hot] = [known(of(true)), known(of(false))];
  return { coldMax: cold.length > 0 ? Math.max(...cold) : null, hotMin: hot.length > 0 ? Math.min(...hot) : null };
}

/** WCOL's split cold runs summed: first runs, and their footer and planning; the faster of runs
 * 2 and 3 (the footer cached in the process); and how many queries ran all three. */
export function splitTotals(split: readonly Split[]): { cold: number; footer: number; plan: number; hot: number; ran: number } {
  const ran = split.flatMap((query) => {
    const [first, second, third] = query.runs ?? [];
    return query.status === "ok" && first && second && third ? [{ first, hot: Math.min(second.ms, third.ms) }] : [];
  });
  const add = (of: (run: (typeof ran)[number]) => number) => ran.reduce((acc, run) => acc + of(run), 0);
  return {
    cold: add((run) => run.first.ms),
    footer: add((run) => run.first.split_ms.footer ?? 0),
    plan: add((run) => run.first.split_ms.plan ?? 0),
    hot: add((run) => run.hot),
    ran: ran.length,
  };
}

const s = (seconds: number | null | undefined, digits = 3): string => (seconds == null ? "–" : seconds.toFixed(digits));
const total3 = (system: System, metric: Metric): string => {
  const { seconds, missing } = sum(system, metric);
  return `${seconds.toFixed(2)}${missing > 0 ? ` (${missing} missing)` : ""}`;
};
const bytes = (value: number | null): string => (value === null ? "–" : value < 1 << 20 ? `${value} B` : `${(value / (1 << 20)).toFixed(0)} MiB`);

export type Report = {
  readonly title: string;
  /** `key: value` facts of the machine and the run, in order. */
  readonly machine: readonly (readonly [string, string])[];
  readonly versions: readonly (readonly [string, string])[];
  readonly systems: readonly System[];
  readonly settings: Readonly<Record<string, string>>;
  readonly split: readonly Split[];
  readonly answers: readonly Answer[];
};

/** The run's summary, as Markdown. */
export function summary(report: Report): string {
  const { systems } = report;
  const scored = scores(systems);
  const [hotWins, coldWins, engineWins, e2eWins] = [
    wins(systems, "hot"),
    wins(systems, "cold"),
    wins(systems, "coldEngine"),
    wins(systems, "coldEndToEnd"),
  ];
  const startup = (system: System, kind: StartupKind) => system.startup.find((row) => row.kind === kind);
  const out: string[] = [`## ${report.title}`, ""];

  out.push(
    "### Scores and totals",
    "",
    "ClickBench's scores among these systems on this runner: each query's time + 10 ms over the fastest system's + 10 ms, geometric mean over 43 (1 is best). " +
      "Hot is the faster of tries 2 and 3; cold (ClickBench) is try 1 plus the startup time, as ClickBench's page adds it; " +
      "cold, engine only, is try 1 as the engine timed it, with no startup (a server already running, a process's start not counted); " +
      "cold end to end is try 1's `./query` from launch to exit, plus a server's startup time, so each start counts once.",
    "",
    "| System | Hot score | Cold score | Cold score, engine only | Cold score, end to end | Hot total, s | Cold total, engine, s | Cold total + startup, s | Cold total, end to end, s | Startup, s | Won hot | Won cold | Won cold, engine only | Won cold, end to end |",
    "|---|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|--:|",
    ...systems.map(
      (system, at) =>
        `| ${system.result.system} | ${s(scored[at].hot)} | ${s(scored[at].cold)} | ${s(scored[at].coldEngine)} | ${s(scored[at].coldEndToEnd)} | ` +
        `${total3(system, "hot")} | ${total3(system, "coldEngine")} | ${total3(system, "cold")} | ${total3(system, "coldEndToEnd")} | ` +
        `${s(system.result.startup_time)} | ${hotWins[at]} | ${coldWins[at]} | ${engineWins[at]} | ${e2eWins[at]} |`,
    ),
    "",
  );

  out.push(
    "### Startup",
    "",
    "Median of 3, wall seconds, each from a new process. **ClickBench**: the driver's startup time (a server: launch to its first answer; " +
      "a process a query: its trivial query through `./query`, from dropped caches; WCOL's is `SELECT COUNT(*) FROM hits`, which reads the footer). " +
      "**Process**: the binary started to do nothing (`--version`; Polars: `import polars`), from dropped caches. " +
      "**Q0 cold**: `SELECT COUNT(*) FROM hits` through `./query`, from dropped caches (a server started after the drop, not counted). " +
      "**Q0 warm**: the same with the binary and footer in the page cache, the engine new (a server restarted). Engine-reported times in brackets.",
    "",
    "| System | ClickBench startup | Process | Q0 cold | Q0 warm |",
    "|---|--:|--:|--:|--:|",
    ...systems.map((system) => {
      const kind = (name: StartupKind) => {
        const row = startup(system, name);
        if (row === undefined) return "–";
        const engine = [...row.engine_s].filter((time): time is number => time !== null).sort((a, b) => a - b);
        const median = engine.length === 3 ? ` (${s(engine[1])})` : "";
        return `${s(row.median_wall_s)}${median}`;
      };
      return `| ${shortName(system.name)} | ${s(system.result.startup_time)} | ${kind("process")} | ${kind("cold")} | ${kind("warm")} |`;
    }),
    "",
  );

  out.push(
    "### Were the cold runs cold?",
    "",
    "Bytes of hits.parquet (14.8 GB) in the page cache as each try started (`fincore`), after the driver dropped the caches before try 1.",
    "",
    "| System | Most at any cold try | Least at any hot try |",
    "|---|--:|--:|",
    ...systems.map((system) => {
      const { coldMax, hotMin } = cacheAtStart(system);
      return `| ${shortName(system.name)} | ${bytes(coldMax)} | ${bytes(hotMin)} |`;
    }),
    "",
  );

  const answer = (query: number) => report.answers.find((row) => row.name === `Q${query}`)?.status ?? "–";
  out.push(
    "### Each query, seconds",
    "",
    "Cold: try 1 as the engine timed it; e2e: try 1 end to end (see above); hot: the faster of tries 2 and 3. WCOL's answer is against DuckDB's on this runner.",
    "",
    `| Query | ${systems.map((system) => `${shortName(system.name)} cold | e2e | hot`).join(" | ")} | WCOL answer |`,
    `|---|${systems.map(() => "--:|--:|--:").join("|")}|---|`,
    ...Array.from({ length: QUERIES }, (_, query) => {
      const cells = systems.map((system) =>
        [timeFor(system, query, "coldEngine"), timeFor(system, query, "coldEndToEnd"), timeFor(system, query, "hot")].map((time) => s(time)).join(" | "),
      );
      return `| Q${query} | ${cells.join(" | ")} | ${answer(query)} |`;
    }),
    "",
  );

  if (report.split.length > 0) {
    const totals = splitTotals(report.split);
    out.push(
      "### WCOL's cold runs, split",
      "",
      "`native_bench --timing`, a process a query after dropping the caches, three runs: the first reads and parses the footer from disk, " +
        "plans and runs (cold); the others take the footer from the process's cache, as a long-lived host would (hot, no footer read).",
      "",
      "| Queries | Cold total, s | Footer read and parse, s | Planning, s | Hot total (footer cached), s |",
      "|--:|--:|--:|--:|--:|",
      `| ${totals.ran} of ${report.split.length} | ${s(totals.cold / 1000)} | ${s(totals.footer / 1000)} | ${s(totals.plan / 1000)} | ${s(totals.hot / 1000)} |`,
      "",
    );
  }

  if (report.answers.length > 0) {
    const matched = report.answers.filter((row) => row.status === "match").length;
    const wrong = report.answers.filter((row) => row.status !== "match").map((row) => `${row.name} ${row.status}`);
    out.push("### Answers", "", `${matched} of ${report.answers.length} WCOL answers (the entry's \`./query\`) match DuckDB's on this runner.${wrong.length > 0 ? ` Not matching: ${wrong.join(", ")}.` : ""}`, "");
  }

  out.push("### Machine and versions", "", "| | |", "|---|---|", ...[...report.machine, ...report.versions].map(([key, value]) => `| ${key} | ${value} |`), "");
  out.push(
    "### Threads and memory each engine ran with",
    "",
    ...systems.flatMap((system) => [`**${shortName(system.name)}**`, "", "```", (report.settings[system.name] ?? "").trim(), "```", ""]),
  );
  return out.join("\n");
}

/** Every try as CSV rows. */
export function triesCsv(systems: readonly System[]): string {
  const rows = systems.flatMap((system) =>
    system.tries.map((tried) => [system.name, `Q${tried.query}`, tried.at, tried.engine ?? "", tried.wall.toFixed(6), tried.cached ?? "", tried.exit].join(",")),
  );
  return ["system,query,try,engine_s,wall_s,cached_bytes,exit", ...rows].join("\n") + "\n";
}

/** Every startup try as CSV rows. */
export function startupCsv(systems: readonly System[]): string {
  const rows = systems.flatMap((system) =>
    [{ kind: "clickbench", wall_s: [system.result.startup_time], engine_s: [] as (number | null)[] }, ...system.startup].flatMap((row) =>
      row.wall_s.map((wall, at) => [system.name, row.kind, at + 1, wall ?? "", row.engine_s[at] ?? ""].join(",")),
    ),
  );
  return ["system,kind,try,wall_s,engine_s", ...rows].join("\n") + "\n";
}

/** Each query's times under every metric, every try, WCOL's split and its answer. */
export function queriesJson(report: Report): unknown[] {
  return Array.from({ length: QUERIES }, (_, query) => ({
    query: `Q${query}`,
    systems: Object.fromEntries(
      report.systems.map((system) => [
        system.name,
        {
          cold_engine_s: timeFor(system, query, "coldEngine"),
          cold_clickbench_s: timeFor(system, query, "cold"),
          cold_end_to_end_s: timeFor(system, query, "coldEndToEnd"),
          hot_s: timeFor(system, query, "hot"),
          tries: system.tries.filter((tried) => tried.query === query),
        },
      ]),
    ),
    wcol_split: report.split.find((row) => row.name === `Q${query}`) ?? null,
    wcol_answer: report.answers.find((row) => row.name === `Q${query}`) ?? null,
  }));
}
