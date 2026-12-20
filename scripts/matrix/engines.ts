/**
 * How the matrix runs each engine (docs/matrix.md): as its ClickBench entry runs it, with
 * ClickBench's query text for that entry, and with the configuration's threads, memory budget
 * and spill directory given through the engine's own settings. Each answer is printed in a
 * form the runner can read back (`answers.ts`); the time is the engine's own, as ClickBench
 * records it.
 *
 * - **WCOL**: `clickbench/wcol`'s `native_run`, a process a try: `--threads`, `--memory` (its
 *   budget, which it plans within and spills to keep under), its spill under `TMPDIR`.
 * - **DuckDB**: `duckdb-parquet`'s CLI over `hits.db` (a view of the Parquet file), a process a
 *   try: `threads`, `memory_limit`, `temp_directory`, and `parquet_metadata_cache` as its
 *   entry sets it.
 * - **ClickHouse**: `clickhouse-parquet`'s server (a `File(Parquet)` table), one server a
 *   query and a client a try: `max_threads`, `max_memory_usage`, and half of it before an
 *   external GROUP BY or sort, its spill in `tmp_path`. Its own server memory limit is left to
 *   its default, 90% of what the cgroup allows.
 */
import { spawnSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { parseCsv, parseTsv } from "./answers.ts";
import type { Engine } from "./schema.ts";

/** What one measurement gives the engine. */
export type Settings = {
  readonly threads: number;
  /** The engine's own memory budget; `null` leaves its default. */
  readonly budget: number | null;
  readonly spill: string;
};

/** A command to run, inside the measurement's cgroup. */
export type Invocation = {
  readonly command: string;
  readonly args: readonly string[];
  readonly input: string;
  readonly cwd: string;
  readonly env: Readonly<Record<string, string>>;
};

/** A try's outcome as the engine reported it. */
export type Outcome = { readonly ok: true; readonly ms: number; readonly rows: string[][] } | { readonly ok: false; readonly why: string };

export type Spec = {
  readonly engine: Engine;
  /** The spec's name in cgroups, logs and the runner's output: the engine's, or a WCOL build's
   * `wcol-<variant>`. */
  readonly name: string;
  readonly version: string;
  readonly commit: string | null;
  /** Files dropped from the page cache before a cold start: the binary and the data. */
  readonly files: readonly string[];
  /** ClickBench's 43 queries in the engine's own entry's text. */
  readonly queries: readonly string[];
  /** Which text DuckDB's reference answers: the engine's own (`own`, where the oracle can run
   * it, so that a function such as WCOL's `length` is checked for what it was asked), or the
   * oracle's catalog (`catalog`, for another SQL dialect), as the engine's dialect means it. */
  readonly reference: { readonly kind: "own" } | { readonly kind: "catalog"; readonly meant: (sql: string) => string };
  /** The query ClickBench times for startup, through the engine's `./query`; for a server, its
   * start until it answers instead. */
  readonly startupSql: string;
  readonly flags: (settings: Settings) => string;
  readonly query: (sql: string, settings: Settings) => Invocation;
  readonly parse: (status: number, stdout: string, stderr: string) => Outcome;
  readonly server?: {
    /** Write the server's configuration for `settings`, then the command that starts it. */
    readonly start: (settings: Settings) => Invocation;
    readonly ready: () => boolean;
    readonly pidFile: string;
  };
  /** A run apart from the timed tries, in the same limits, that reports the engine's own spill
   * counters (`EngineSpill`): for an engine that has one. */
  readonly spill?: {
    readonly query: (sql: string, settings: Settings) => Invocation;
    readonly parse: (stdout: string) => EngineSpill | null;
  };
};

/** The engine's own spill counters for a query (schema.ts, `engine_spill_*`). */
export type EngineSpill = { readonly written: number; readonly read: number; readonly runs: number; readonly splits: number };

/** WCOL's spill counters from `native_bench`'s line for one query: its first run's, summed over
 * its reducers; `null` if the query did not run. */
export function wcolSpillOf(stdout: string): EngineSpill | null {
  const line = stdout.trim().split("\n").pop();
  if (line === undefined || line === "") return null;
  type Volume = { bytes: number; runs: number };
  const report = JSON.parse(line) as { status?: string; runs?: { pipeline?: { reduce?: { spill?: { spilled: Volume; read: Volume; split: number } } } }[] };
  const spill = report.status === "ok" ? report.runs?.[0]?.pipeline?.reduce?.spill : undefined;
  return spill === undefined ? null : { written: spill.spilled.bytes, read: spill.read.bytes, runs: spill.spilled.runs, splits: spill.split };
}

/** A WCOL build: its `native_run`, the commit it was built from (else its version is
 * `native_run --version`'s), `native_bench` from the same commit for its spill counters (`null`:
 * not recorded), and, for one of several variants run side by side (a lab's knobs), its label
 * and environment. Each build is a series of its own. */
export type WcolBuild = {
  readonly run: string;
  readonly commit: string | null;
  readonly bench: string | null;
  readonly variant: { readonly label: string; readonly env: Readonly<Record<string, string>> } | null;
};

/** `--wcol-variants`: `label=<dir>[:NAME=VALUE...]`, `;` between variants, each directory a
 * build as `setup.sh` installs it (`<prefix>/wcol/<commit>/`: `native_run`, and `native_bench`
 * for the spill counters where it has one), its commit the directory's name. */
export function variantsOf(text: string): WcolBuild[] {
  return text.split(";").map((part) => {
    const match = /^([A-Za-z0-9_-]+)=([^:]+)((?::[A-Z0-9_]+=[^:]*)*)$/.exec(part.trim());
    if (match === null) throw new Error(`--wcol-variants: ${part}: give label=<dir>[:NAME=VALUE...]`);
    const [, label, given, knobs] = match as unknown as [string, string, string, string];
    const dir = path.resolve(given);
    const name = path.basename(dir);
    return {
      run: path.join(dir, "native_run"),
      commit: /^[0-9a-f]{40}$/.test(name) ? name : null,
      bench: fs.existsSync(path.join(dir, "native_bench")) ? path.join(dir, "native_bench") : null,
      variant: { label, env: Object.fromEntries([...knobs.matchAll(/:([A-Z0-9_]+)=([^:]*)/g)].map(([, knob, value]) => [knob!, value!])) },
    };
  });
}

/** Where the engines are: each one's binary, a ClickBench checkout, and the work directory. */
export type Places = {
  readonly clickbench: string;
  readonly work: string;
  readonly data: string;
  readonly dataset: string;
  readonly wcol: readonly WcolBuild[];
  readonly duckdb: string;
  readonly clickhouse: string;
  readonly clickhousePort: number;
};

const lines = (file: string) =>
  fs
    .readFileSync(file, "utf8")
    .split("\n")
    .filter((line) => line.trim().length > 0);
const tail = (text: string) => text.trim().split("\n").slice(-6).join("\n").slice(-600);
const mib = (bytes: number) => Math.floor(bytes / 2 ** 20);

function wcol(places: Places, root: string, build: WcolBuild): Spec {
  const { commit, variant } = build;
  const env = variant?.env ?? {};
  const knobs = Object.entries(env).map(([name, value]) => `${name}=${value} `).join("");
  const version = commit === null ? spawnSync(build.run, ["--version"], { encoding: "utf8" }).stdout.trim() : commit.slice(0, 8);
  return {
    engine: "wcol",
    name: variant === null ? "wcol" : `wcol-${variant.label}`,
    version: variant === null ? version : `${version} ${variant.label}`,
    commit,
    files: [build.run, places.data],
    queries: lines(path.join(root, "clickbench/wcol/queries.sql")),
    reference: { kind: "own" },
    startupSql: "SELECT COUNT(*) FROM hits",
    flags: (settings) => `${knobs}native_run --threads ${settings.threads}${settings.budget === null ? "" : ` --memory ${settings.budget}`}`,
    query: (sql, settings) => ({
      command: build.run,
      args: [places.data, sql.trim().replace(/;$/, ""), "--threads", String(settings.threads), ...(settings.budget === null ? [] : ["--memory", String(settings.budget)])],
      input: "",
      cwd: places.work,
      env: { ...env, TMPDIR: settings.spill },
    }),
    spill: spillRun(places, build.bench, env),
    parse: (status, stdout, stderr) => {
      const ms = /([\d.]+) ms, /.exec(stderr)?.[1];
      if (status !== 0 || ms === undefined) return { ok: false, why: tail(stderr) || `exit ${status}` };
      const answer = JSON.parse(stdout) as { rows: unknown[][]; truncated?: boolean };
      return { ok: true, ms: Number(ms), rows: answer.rows.map((row) => row.map((value) => (value === null ? "null" : String(value)))) };
    },
  };
}

/** WCOL's spill run: `native_bench` on one query, with `native_run`'s threads, scans and budget.
 * A build that has `--timing` runs it alone; an older one counts its allocations in a run first. */
function spillRun(places: Places, bench: string | null, env: Readonly<Record<string, string>>): Spec["spill"] {
  if (bench === null) return undefined;
  const usage = spawnSync(bench, [], { encoding: "utf8" });
  const timing = /--timing/.test(`${usage.stdout}${usage.stderr}`);
  return {
    query: (sql, settings) => ({
      command: bench,
      args: [
        places.data,
        "--runs",
        "1",
        ...(timing ? ["--timing"] : []),
        "--threads",
        String(settings.threads),
        "--nodes",
        String(settings.threads),
        ...(settings.budget === null ? [] : ["--memory", String(settings.budget)]),
      ],
      input: `${JSON.stringify({ name: "query", sql: sql.trim().replace(/;$/, "") })}\n`,
      cwd: places.work,
      env: { ...env, TMPDIR: settings.spill },
    }),
    parse: wcolSpillOf,
  };
}

function duckdb(places: Places): Spec {
  const binary = places.duckdb;
  const dir = path.join(places.work, `duckdb-${places.dataset}`);
  const entry = path.join(places.clickbench, "duckdb-parquet");
  if (!fs.existsSync(path.join(dir, "hits.db"))) {
    fs.mkdirSync(dir, { recursive: true });
    fs.rmSync(path.join(dir, "hits.parquet"), { force: true });
    fs.symlinkSync(places.data, path.join(dir, "hits.parquet"));
    const made = spawnSync(binary, ["-no-agent", "hits.db", "-f", path.join(entry, "create.sql")], { cwd: dir, encoding: "utf8" });
    if (made.status !== 0) throw new Error(`duckdb create.sql: ${made.stderr}`);
  }
  const version = spawnSync(binary, ["--version"], { encoding: "utf8" }).stdout.trim();
  const settingsSql = (settings: Settings) =>
    [
      `SET threads=${settings.threads}`,
      ...(settings.budget === null ? [] : [`SET memory_limit='${mib(settings.budget)}MiB'`]),
      `SET temp_directory='${settings.spill}'`,
      "SET max_temp_directory_size='1TiB'",
      "SET parquet_metadata_cache=true",
    ].join("; ");
  return {
    engine: "duckdb",
    name: "duckdb",
    version,
    commit: null,
    files: [binary, path.join(dir, "hits.db"), places.data],
    queries: lines(path.join(entry, "queries.sql")),
    reference: { kind: "own" },
    startupSql: "SELECT 1",
    flags: settingsSql,
    query: (sql, settings) => ({
      command: binary,
      args: ["-no-agent", "hits.db", "-c", settingsSql(settings), "-c", ".mode csv", "-c", ".headers off", "-c", ".nullvalue null", "-c", ".timer on", "-c", sql],
      input: "",
      cwd: dir,
      env: {},
    }),
    parse: (status, stdout, stderr) => {
      const times = [...stdout.matchAll(/^Run Time \(s\): real ([\d.]+)/gm)].map((match) => Number(match[1]) * 1000);
      if (status !== 0 || times.length === 0) return { ok: false, why: tail(stderr || stdout) || `exit ${status}` };
      return { ok: true, ms: times[times.length - 1]!, rows: parseCsv(stdout.replace(/^Run Time \(s\):.*\n?/gm, "")) };
    },
  };
}

function clickhouse(places: Places): Spec {
  const binary = places.clickhouse;
  const dir = path.join(places.work, `clickhouse-${places.dataset}`);
  const entry = path.join(places.clickbench, "clickhouse-parquet");
  const port = String(places.clickhousePort);
  const env = { TZ: "UTC" };
  const client = (args: readonly string[], input = "") => spawnSync(binary, ["client", "--port", port, ...args], { cwd: dir, input, encoding: "utf8", env: { ...process.env, ...env } });
  const ready = () => client(["--query", "SELECT 1"]).status === 0;
  const configure = (settings: Settings) => {
    fs.mkdirSync(path.join(dir, "server-data/user_files"), { recursive: true });
    fs.writeFileSync(
      path.join(dir, "config.yaml"),
      [
        "path: ./server-data/",
        `tmp_path: ${settings.spill}/`,
        "user_files_path: ./user_files/",
        "logger:",
        "    level: warning",
        "    log: ./server-data/clickhouse-server.log",
        "    errorlog: ./server-data/clickhouse-server.err.log",
        `tcp_port: ${port}`,
        `http_port: ${places.clickhousePort + 1}`,
        "listen_host: 127.0.0.1",
        "users_config: users.yaml",
        "timezone: UTC",
        "quick_startup: true",
        "",
      ].join("\n"),
    );
    const memory =
      settings.budget === null
        ? []
        : [
            `            max_memory_usage: ${settings.budget}`,
            `            max_bytes_before_external_group_by: ${Math.floor(settings.budget / 2)}`,
            `            max_bytes_before_external_sort: ${Math.floor(settings.budget / 2)}`,
          ];
    fs.writeFileSync(
      path.join(dir, "users.yaml"),
      [
        "profiles:",
        "    default:",
        `            max_threads: ${settings.threads}`,
        ...memory,
        "users:",
        "    default:",
        "        password: ''",
        "        networks:",
        "            ip: '::/0'",
        "        profile: default",
        "        quota: default",
        "        access_management: 1",
        "quotas:",
        "    default: {}",
        "",
      ].join("\n"),
    );
  };
  const start = (settings: Settings): Invocation => {
    configure(settings);
    return {
      command: binary,
      args: ["server", "--config-file=config.yaml", "--pid-file=server-data/clickhouse.pid"],
      input: "",
      cwd: dir,
      env,
    };
  };
  // The table, once: ClickBench's create.sql over the file in user_files.
  if (!fs.existsSync(path.join(dir, "server-data/metadata/default/hits.sql"))) {
    const settings = { threads: 4, budget: null, spill: path.join(places.work, "spill") };
    fs.mkdirSync(settings.spill, { recursive: true });
    const server = start(settings);
    const link = path.join(dir, "server-data/user_files/hits.parquet");
    fs.rmSync(link, { force: true });
    fs.symlinkSync(places.data, link);
    const child = spawnSync("bash", ["-c", `setsid nohup "$@" > server-data/stdout.log 2>&1 < /dev/null &`, "bash", server.command, ...server.args], {
      cwd: dir,
      env: { ...process.env, ...env },
    });
    if (child.status !== 0) throw new Error("clickhouse server did not start");
    for (let tries = 0; tries < 600 && !ready(); tries++) spawnSync("sleep", ["0.2"]);
    const made = client([], fs.readFileSync(path.join(entry, "create.sql"), "utf8"));
    const pid = fs.readFileSync(path.join(dir, "server-data/clickhouse.pid"), "utf8").trim();
    spawnSync("kill", [pid]);
    for (let tries = 0; tries < 600 && spawnSync("kill", ["-0", pid]).status === 0; tries++) spawnSync("sleep", ["0.1"]);
    if (made.status !== 0) throw new Error(`clickhouse create.sql: ${made.stderr}`);
  }
  const version = /version ([\d.]+)/.exec(spawnSync(binary, ["--version"], { encoding: "utf8" }).stdout)?.[1] ?? "unknown";
  return {
    engine: "clickhouse",
    name: "clickhouse",
    version,
    commit: null,
    files: [binary, places.data],
    queries: lines(path.join(entry, "queries.sql")),
    reference: { kind: "catalog", meant: dotMatchesNewline },
    startupSql: "SELECT 1",
    flags: (settings) =>
      `max_threads=${settings.threads}` +
      (settings.budget === null ? "" : ` max_memory_usage=${settings.budget} max_bytes_before_external_group_by=max_bytes_before_external_sort=${Math.floor(settings.budget / 2)}`),
    query: (sql) => ({ command: binary, args: ["client", "--port", port, "--time", "--format=TSV"], input: sql, cwd: dir, env }),
    parse: (status, stdout, stderr) => {
      const time = stderr
        .trim()
        .split("\n")
        .filter((line) => /^[\d.]+$/.test(line.trim()))
        .pop();
      // Its exception's own line, not the query text it echoes after it.
      const exception = /Code: \d+\. DB::Exception:[^\n]*/.exec(stderr)?.[0];
      if (status !== 0 || time === undefined) return { ok: false, why: (exception ?? tail(stderr)).slice(0, 600) || `exit ${status}` };
      return { ok: true, ms: Number(time) * 1000, rows: parseTsv(stdout) };
    },
    server: { start, ready, pidFile: path.join(dir, "server-data/clickhouse.pid") },
  };
}

/** ClickHouse's regular expressions let `.` match a newline, unlike RE2's default, which DuckDB
 * keeps: the reference sets RE2's `s` flag in each pattern, so that a value with a newline (a
 * few of Q28's referers) is checked as ClickHouse means it, not counted as a wrong answer. */
export const dotMatchesNewline = (sql: string): string => sql.replace(/\b(REGEXP_REPLACE\s*\([^,]+,\s*)'/gi, "$1'(?s)");

/** The specs of `engines`, each prepared once for the dataset (DuckDB's view, ClickHouse's
 * table), outside any measurement. `root` is the WCOL checkout the runner runs from. */
export function specsOf(engines: readonly Engine[], places: Places, root: string): Spec[] {
  return engines.flatMap((engine) => {
    switch (engine) {
      case "wcol":
        return places.wcol.map((build) => wcol(places, root, build));
      case "duckdb":
        return [duckdb(places)];
      case "clickhouse":
        return [clickhouse(places)];
      case "polars":
      case "datafusion":
        throw new Error(`${engine}: not yet in the matrix (docs/matrix.md, "Adding an engine")`);
    }
  });
}
