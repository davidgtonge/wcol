/**
 * WCOL natively against DuckDB's CLI on one file, both under one memory budget and thread
 * count, each query in its own process per engine, and each engine's spill measured alike.
 *
 *   npx tsx scripts/native-vs-duckdb.ts <file.parquet>
 *
 * Env: `ONLY` (`Q32,Q33`), `RUNS` (2), `THREADS` (4), `IO_THREADS` (WCOL's I/O pool threads,
 * its default unset), `BUDGET_GIB` (2), `KILL_GIB` (6), `MIN_FREE_GIB` (20),
 * `ORACLE_CACHE` (`data/oracle-cache`), `SPILL_ROOT` (a directory in the system's temporary one),
 * `DUCKDB` (`skip` runs WCOL alone, as where DuckDB has not been cleared to run on the file),
 * `NATIVE_BENCH` (a `native_bench` built elsewhere, such as a baseline's, run instead of this
 * checkout's), `PREVIOUS` (an earlier run's results, whose ratios the summary compares).
 *
 * Every engine process is measured the same way, with no allocator environment variables
 * (`Malloc*`, `MALLOC_*`): any inherited ones are dropped, so each engine runs on its own
 * allocator's defaults. The OS's counts are read once the process has exited and before it is
 * reaped (a reaped pid has none, and a reused one would be another process's), on macOS from
 * `proc_pid_rusage` and on Linux from `/proc/<pid>/io`.
 * - **footprint peak:** the process's physical footprint at its highest, as the kernel keeps it
 *   (`ri_lifetime_max_phys_footprint`, what `/usr/bin/time -l` prints as peak memory footprint).
 *   This is the process measure: resident pages an allocator has freed stay counted until the
 *   OS reclaims them, so the resident peak of a process that runs a query several times climbs
 *   across the runs, while the footprint drops them. Linux keeps none: `null` there;
 * - **resident peak:** the process's `ru_maxrss`, beside it; the process is killed past
 *   `KILL_GIB` resident, polled;
 * - **peak temporary bytes:** the bytes allocated under the engine's own spill directory,
 *   polled every `POLL_MS`. Each starts empty: WCOL's is its `TMPDIR`, under which a run makes
 *   its spill directory; DuckDB's is its `temp_directory`;
 * - **bytes written, as the OS counts them.** On macOS, `ri_logical_writes` counts every byte
 *   the process wrote, file metadata included: on full hits, 1–5% over WCOL's own count of its
 *   spill bytes. `ri_diskio_byteswritten` counts what reached the disk: it misses bytes deleted
 *   or overwritten before they were flushed, so it is lower, much lower for an engine that
 *   reuses its temporary blocks. On a 1 GiB `dd` the disk count was exact and the logical one
 *   0.8% over. On Linux they are `wchar`, every byte passed to a write, and `write_bytes`, every
 *   byte sent to the storage layer, counted when its page is dirtied, so deleted spill counts
 *   too. A process runs several executions, so both are divided by them: WCOL's `native_bench`
 *   runs a query once counting allocations, then `RUNS` times timed; DuckDB runs it `RUNS` times.
 *
 * WCOL also reports, from its fastest run, its grants and its combiners' and reducers' traffic
 * with the reducers' spill counters, and for each timed run its own count of the bytes it
 * spilled (its spill files' bytes). Time is the fastest of `RUNS` executions, and each execution
 * plans the query. Both engines keep the file's parsed metadata between their executions, as a
 * server that stays up between queries does, and as ClickBench's hot runs allow:
 * - **DuckDB** runs with `parquet_metadata_cache` set (2.0.1 leaves it off, and its external
 *   file cache skips local files). Its first execution reads and parses the footer; later ones
 *   reuse it while the file's device, inode, size and modification time are unchanged.
 * - **WCOL's `native_bench`** reads and parses the footer once, before its counted run, and its
 *   timed runs plan from that one.
 *
 * So with `RUNS` of 2 or more the fastest execution is a warm one for both; with 1, DuckDB's
 * only execution reads its metadata and WCOL's does not. WCOL's answer is checked against
 * DuckDB's cached answers (`ORACLE_CACHE`, keyed as `cf-production-jobs.ts` keys them); DuckDB's
 * own is only timed.
 *
 * Disk: a run is stopped, and so is the driver, when free space falls under `MIN_FREE_GIB`.
 * Time it only under the brief's `flock`, at a load under 3; each query's load is recorded.
 *
 * It ends with a Markdown table of each query's times, their ratio and WCOL's verdict, and the
 * ratios' geometric mean, also written to `GITHUB_STEP_SUMMARY` when set. Each ratio adds
 * 10 ms to both times first, as ClickBench's do: Q0 and Q6 are answered from the footer in a
 * few milliseconds, and their raw ratios alone would move the mean a lot. It fails if any of
 * WCOL's answers differs, or WCOL refuses a query, fails or is stopped; never on speed.
 * CI's `bench` workflow runs it on full hits on x86-64 and arm64 (`docs/ci.md`).
 */
import { execFileSync, spawn, spawnSync } from "node:child_process";
import { createHash } from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { clickbenchQueries } from "./clickbench-catalog.ts";
import { duckSql, oracleFor, rowsMatch } from "./clickbench-oracle.ts";
import { asText, assert, ROOT } from "./harness.ts";

const GIB = 1024 ** 3;
const RUNS = Number(process.env.RUNS ?? 2);
const THREADS = Number(process.env.THREADS ?? 4);
const IO_THREADS = process.env.IO_THREADS;
const BUDGET_GIB = Number(process.env.BUDGET_GIB ?? 2);
const KILL_GIB = Number(process.env.KILL_GIB ?? 6);
const DUCKDB = process.env.DUCKDB !== "skip";
const MIN_FREE_GIB = Number(process.env.MIN_FREE_GIB ?? 20);
const POLL_MS = 100;
const TIMEOUT_MS = 15 * 60_000;
/** The URL `cf-production-jobs.ts` asked DuckDB about when it filled the oracle cache. */
const REMOTE = "https://datasets.clickhouse.com/hits_compatible/hits.parquet";
const CACHE = process.env.ORACLE_CACHE ?? path.join(ROOT, "data/oracle-cache");
const SPILL_ROOT = process.env.SPILL_ROOT ?? path.join(os.tmpdir(), "native-vs-duckdb");

/** What the OS counted for a process that has exited. */
type Usage = {
  status: number;
  footprintPeakBytes: number | null;
  maxRssBytes: number;
  writtenBytes: number;
  diskWrittenBytes: number;
  diskReadBytes: number;
};

type Watched = {
  stdout: string;
  stderr: string;
  usage: Usage | undefined;
  killed: string | null;
  tempPeakBytes: number;
  wallMs: number;
};

/**
 * Runs a command, waits for it to exit without reaping it, reads the OS's counts for it, then
 * reaps it and writes its usage as JSON to the path it was given first.
 */
const LAUNCH_C = String.raw`
#include <spawn.h>
#include <stdio.h>
#include <string.h>
#include <sys/resource.h>
#include <sys/wait.h>
#ifdef __APPLE__
#include <libproc.h>
#endif
extern char **environ;

/* The exited, unreaped pid's footprint peak (-1 where the OS keeps none), and the bytes it
   wrote, wrote to storage and read from storage. */
static int counts(pid_t pid, long long *footprint, unsigned long long io[3]) {
#ifdef __APPLE__
  struct rusage_info_v4 ri;
  if (proc_pid_rusage(pid, RUSAGE_INFO_V4, (rusage_info_t *)&ri) != 0) return -1;
  *footprint = (long long)ri.ri_lifetime_max_phys_footprint;
  io[0] = ri.ri_logical_writes, io[1] = ri.ri_diskio_byteswritten, io[2] = ri.ri_diskio_bytesread;
#else
  char path[64], name[32];
  unsigned long long value;
  snprintf(path, sizeof path, "/proc/%d/io", (int)pid);
  FILE *in = fopen(path, "r");
  if (!in) return -1;
  while (fscanf(in, " %31[^:]: %llu", name, &value) == 2) {
    if (!strcmp(name, "wchar")) io[0] = value;
    else if (!strcmp(name, "write_bytes")) io[1] = value;
    else if (!strcmp(name, "read_bytes")) io[2] = value;
  }
  fclose(in);
  *footprint = -1;
#endif
  return 0;
}

int main(int argc, char **argv) {
  if (argc < 3) return 2;
  pid_t pid;
  if (posix_spawnp(&pid, argv[2], NULL, NULL, argv + 2, environ) != 0) { perror("spawn"); return 127; }
  siginfo_t info;
  if (waitid(P_PID, pid, &info, WEXITED | WNOWAIT) != 0) { perror("waitid"); return 127; }
  long long footprint;
  unsigned long long io[3] = {0, 0, 0};
  if (counts(pid, &footprint, io) != 0) { perror("counts"); return 127; }
  int status;
  struct rusage ru;
  if (wait4(pid, &status, 0, &ru) != pid) { perror("wait4"); return 127; }
#ifdef __APPLE__
  long long maxRss = ru.ru_maxrss; /* bytes */
#else
  long long maxRss = ru.ru_maxrss * 1024LL; /* KiB */
#endif
  char peak[24] = "null";
  if (footprint >= 0) snprintf(peak, sizeof peak, "%lld", footprint);
  FILE *out = fopen(argv[1], "w");
  if (!out) { perror("report"); return 127; }
  fprintf(out, "{\"status\":%d,\"footprintPeakBytes\":%s,\"maxRssBytes\":%lld,\"writtenBytes\":%llu,\"diskWrittenBytes\":%llu,\"diskReadBytes\":%llu}\n",
    WIFEXITED(status) ? WEXITSTATUS(status) : 128 + WTERMSIG(status), peak, maxRss, io[0], io[1], io[2]);
  fclose(out);
  return 0;
}
`;

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
const mib = (bytes: number) => (bytes / 2 ** 20).toFixed(0);

function freeGib(dir: string): number {
  const stats = fs.statfsSync(dir);
  return (stats.bavail * stats.bsize) / GIB;
}

function rssGib(pid: number): number {
  const out = spawnSync("ps", ["-o", "rss=", "-p", String(pid)], { encoding: "utf8" }).stdout.trim();
  return out ? Number(out) / 1024 ** 2 : 0;
}

function childOf(pid: number): number | undefined {
  const out = spawnSync("pgrep", ["-P", String(pid)], { encoding: "utf8" }).stdout.trim();
  return out ? Number(out.split("\n")[0]) : undefined;
}

/** The bytes allocated to the files under `dir`, as `du` counts them; files may come and go. */
function allocatedBytes(dir: string): number {
  let total = 0;
  for (const entry of fs.readdirSync(dir, { recursive: true, encoding: "utf8" })) {
    total += (fs.lstatSync(path.join(dir, entry), { throwIfNoEntry: false })?.blocks ?? 0) * 512;
  }
  return total;
}

/** This process's environment with `set` added and no allocator variables. */
function engineEnv(set: NodeJS.ProcessEnv = {}): NodeJS.ProcessEnv {
  const env = Object.fromEntries(Object.entries(process.env).filter(([name]) => !/^malloc/i.test(name)));
  return { ...env, ...set };
}

/** An empty directory at `dir`, made afresh. */
function fresh(dir: string): string {
  fs.rmSync(dir, { recursive: true, force: true });
  fs.mkdirSync(dir, { recursive: true });
  return dir;
}

/** The launcher, compiled once into the build directory. */
function launcher(target: string): string {
  const source = path.join(target, "rusage-launch.c");
  const bin = path.join(target, "rusage-launch");
  if (!fs.existsSync(source) || fs.readFileSync(source, "utf8") !== LAUNCH_C || !fs.existsSync(bin)) {
    fs.writeFileSync(source, LAUNCH_C);
    execFileSync("cc", ["-O2", "-o", bin, source], { stdio: "inherit" });
  }
  return bin;
}

/**
 * Run `bin args` through the launcher with `input` on stdin and `env`, polling the bytes under
 * `tempDir`, and kill it past the resident limit, the time limit or the disk floor.
 */
async function watched(launch: string, bin: string, args: string[], input: string, tempDir: string, env: NodeJS.ProcessEnv): Promise<Watched> {
  const report = path.join(SPILL_ROOT, "usage.json");
  fs.rmSync(report, { force: true });
  const started = performance.now();
  const proc = spawn(launch, [report, bin, ...args], { stdio: ["pipe", "pipe", "pipe"], env });
  let stdout = "";
  let stderr = "";
  proc.stdout.on("data", (chunk) => (stdout += chunk));
  proc.stderr.on("data", (chunk) => (stderr += chunk));
  proc.stdin.end(input);
  let finished = false;
  const done = new Promise<void>((resolve) => proc.on("close", () => resolve()));
  void done.then(() => (finished = true));
  let killed: string | null = null;
  let tempPeakBytes = 0;
  let child: number | undefined;
  while (!finished) {
    await sleep(POLL_MS);
    tempPeakBytes = Math.max(tempPeakBytes, allocatedBytes(tempDir));
    child ??= proc.pid === undefined ? undefined : childOf(proc.pid);
    if (child === undefined || killed) continue;
    const gib = rssGib(child);
    const free = freeGib(tempDir);
    if (gib > KILL_GIB) killed = `resident ${gib.toFixed(1)} GiB over ${KILL_GIB}`;
    else if (free < MIN_FREE_GIB) killed = `free disk ${free.toFixed(1)} GiB under ${MIN_FREE_GIB}`;
    else if (performance.now() - started > TIMEOUT_MS) killed = `over ${TIMEOUT_MS / 60_000} min`;
    if (killed) process.kill(child, "SIGKILL");
  }
  await done;
  const usage = fs.existsSync(report) ? (JSON.parse(fs.readFileSync(report, "utf8")) as Usage) : undefined;
  return { stdout, stderr, usage, killed, tempPeakBytes, wallMs: performance.now() - started };
}

function cachedAnswer(oracleSql: string): string[][] | undefined {
  const rewritten = oracleSql.replace(/\bFROM hits\b/i, `FROM read_parquet('${REMOTE}')`);
  const key = createHash("sha256").update(rewritten).digest("hex").slice(0, 24);
  const file = path.join(CACHE, `${key}.json`);
  return fs.existsSync(file) ? (JSON.parse(fs.readFileSync(file, "utf8")) as string[][]) : undefined;
}

/** WCOL's answer against DuckDB's cached one; a members oracle is never cached. */
type Verdict = "match" | "differs" | "uncached";

/** A query's line of the results, as far as the summary reads it. */
type Line = {
  name: string;
  load: string;
  wcol: { status: string; why?: string; verdict?: Verdict; ms?: number };
  duckdb?: { status: string; why: string | null; ms: number | null };
};

/** ClickBench's shift, added to both times before their ratio, so that a time near zero, as
 * of an answer from the footer, does not dominate it. */
const SHIFT_MS = 10;

/** WCOL's time over DuckDB's, each shifted, where both ran. */
const ratioOf = (line: Line) =>
  line.wcol.ms !== undefined && typeof line.duckdb?.ms === "number" ? (line.wcol.ms + SHIFT_MS) / (line.duckdb.ms + SHIFT_MS) : undefined;

/** A line that fails the run: WCOL refused, failed, was stopped, or answered wrongly. DuckDB's
 * failures are listed but fail nothing: they are not WCOL's to fix. */
const failed = (line: Line) => line.wcol.status !== "ok" || line.wcol.verdict === "differs";

const geomean = (values: number[]) => Math.exp(values.reduce((sum, value) => sum + Math.log(value), 0) / values.length);

const signed = (fraction: number) => `${fraction >= 0 ? "+" : ""}${(fraction * 100).toFixed(1)}%`;

/** The run as Markdown: each query's times, their ratio, its change from `previous`'s ratio and
 * WCOL's verdict, then the ratios' geometric mean beside `previous`'s over the same queries. */
function summary(title: string, lines: Line[], previous: Map<string, number>): string {
  const ms = (value: number | null | undefined) => (value === null || value === undefined ? "-" : value.toFixed(value < 10 ? 2 : 0));
  const verdict = (line: Line) => {
    const wcol = line.wcol.status === "ok" ? (line.wcol.verdict ?? "") : `${line.wcol.status}: ${line.wcol.why ?? ""}`;
    const duck = line.duckdb && line.duckdb.status !== "ok" ? `; DuckDB ${line.duckdb.status}: ${line.duckdb.why ?? ""}` : "";
    return `${wcol}${duck}`.replaceAll("|", "\\|").replaceAll("\n", " ").slice(0, 160);
  };
  const rows = lines.map((line) => {
    const ratio = ratioOf(line);
    const before = previous.get(line.name);
    const change = ratio === undefined || before === undefined ? "-" : signed(ratio / before - 1);
    return `| ${line.name} | ${ms(line.wcol.ms)} | ${ms(line.duckdb?.ms)} | ${ratio?.toFixed(2) ?? "-"} | ${change} | ${verdict(line)} |`;
  });
  const ratios = lines.flatMap((line) => {
    const ratio = ratioOf(line);
    return ratio === undefined ? [] : [{ name: line.name, ratio }];
  });
  const paired = ratios.flatMap(({ name, ratio }) => {
    const before = previous.get(name);
    return before === undefined ? [] : [{ ratio, before }];
  });
  const mean = ratios.length === 0 ? "-" : geomean(ratios.map(({ ratio }) => ratio)).toFixed(3);
  const versus =
    paired.length === 0
      ? ""
      : `; over the ${paired.length} also in the previous run, ${signed(geomean(paired.map((p) => p.ratio)) / geomean(paired.map((p) => p.before)) - 1)}`;
  return [
    title,
    "",
    `| query | WCOL ms | DuckDB ms | WCOL/DuckDB, each +${SHIFT_MS} ms | vs previous | answer |`,
    "| --- | --: | --: | --: | --: | --- |",
    ...rows,
    "",
    `Geometric mean of WCOL/DuckDB over ${ratios.length} queries: **${mean}**${versus}.`,
  ].join("\n");
}

/** The OS's counts for a process, per execution. */
function perExecution(usage: Usage | undefined, executions: number) {
  if (!usage || executions === 0) return null;
  return {
    writtenBytes: Math.round(usage.writtenBytes / executions),
    diskWrittenBytes: Math.round(usage.diskWrittenBytes / executions),
    diskReadBytes: Math.round(usage.diskReadBytes / executions),
  };
}

const file = path.resolve(process.argv[2] ?? "");
assert(process.argv[2] !== undefined && fs.existsSync(file), "usage: native-vs-duckdb.ts <file.parquet>");
assert(RUNS > 0 && THREADS > 0 && BUDGET_GIB > 0, "RUNS, THREADS and BUDGET_GIB must be positive");
const only = new Set((process.env.ONLY ?? "").split(",").filter((name) => name.length > 0));
const queries = clickbenchQueries(ROOT).filter((query) => only.size === 0 || only.has(query.name));
assert(queries.length > 0, "no queries selected");

const rust = path.join(ROOT, "rust");
if (process.env.NATIVE_BENCH === undefined) {
  execFileSync("cargo", ["build", "--release", "-p", "wcol", "--features", "native,alloc-track-native", "--bin", "native_bench"], { cwd: rust, stdio: "inherit" });
}
const target = process.env.CARGO_TARGET_DIR ?? path.join(rust, "target");
const nativeBench = process.env.NATIVE_BENCH ?? path.join(target, "release/native_bench");
const launch = launcher(target);
fs.mkdirSync(SPILL_ROOT, { recursive: true });
const wcolTemp = path.join(SPILL_ROOT, "wcol");
const duckTemp = path.join(SPILL_ROOT, "duckdb");
const outDir = path.join(ROOT, "data/native-vs-duckdb");
fs.mkdirSync(outDir, { recursive: true });
const out = path.join(outDir, `results-${new Date().toISOString().replace(/[:.]/g, "-")}.jsonl`);
const budgetBytes = BUDGET_GIB * GIB;
const previous = new Map(
  (process.env.PREVIOUS ? fs.readFileSync(process.env.PREVIOUS, "utf8").trim().split("\n") : []).flatMap((text) => {
    const line = JSON.parse(text) as Line;
    const ratio = ratioOf(line);
    return ratio === undefined ? [] : [[line.name, ratio] as const];
  }),
);
const lines: Line[] = [];
const record = (line: Line) => {
  lines.push(line);
  fs.appendFileSync(out, JSON.stringify(line) + "\n");
};

/** DuckDB's `RUNS` executions of `query` in one process, and their line of the results. */
async function duckdbRuns(query: { name: string; sql: string }) {
  const script = [
    `SET memory_limit='${BUDGET_GIB}GiB'; SET threads=${THREADS}; SET temp_directory='${fresh(duckTemp)}'; SET max_temp_directory_size='25GiB';`,
    // Its executions share the file's metadata, as WCOL's runs share its footer.
    "SET parquet_metadata_cache=true;",
    `CREATE VIEW hits AS SELECT * FROM read_parquet('${file}');`,
    ".timer on",
    ".mode csv",
    ...Array.from({ length: RUNS }, () => `${duckSql(query.sql).trim().replace(/;$/, "")};`),
  ].join("\n");
  const duck = DUCKDB ? await watched(launch, "duckdb", [], script + "\n", duckTemp, engineEnv()) : undefined;
  const times = [...(duck?.stdout ?? "").matchAll(/Run Time \(s\): real ([\d.]+)/g)].map((m) => Number(m[1]) * 1000);
  const error = duck && /Error:[^\n]*/.exec(duck.stdout + duck.stderr)?.[0];
  const status = !duck ? "skipped" : duck.killed ? "killed" : error ? "error" : times.length === RUNS ? "ok" : "failed";
  const ms = times.length > 0 ? Math.min(...times) : null;
  const os = perExecution(duck?.usage, times.length);
  const line = {
    status,
    why: duck?.killed ?? error ?? null,
    ms,
    runs: times,
    executions: times.length,
    footprintPeakBytes: duck?.usage?.footprintPeakBytes ?? null,
    maxRssBytes: duck?.usage?.maxRssBytes ?? null,
    tempPeakBytes: duck?.tempPeakBytes ?? null,
    os,
  };
  return { duck, line };
}

for (const query of queries) {
  const free = freeGib(SPILL_ROOT);
  const load = os.loadavg()[0]!.toFixed(1);
  if (free < MIN_FREE_GIB) {
    const why = `free disk ${free.toFixed(1)} GiB under ${MIN_FREE_GIB}`;
    record({ name: query.name, load, wcol: { status: "stopped", why } });
    console.log(`stopped before ${query.name}: ${why}`);
    break;
  }
  const wcol = await watched(
    launch,
    nativeBench,
    [
      file,
      "--runs", String(RUNS), "--nodes", String(THREADS), "--threads", String(THREADS), "--memory", String(budgetBytes),
      ...(IO_THREADS === undefined ? [] : ["--io", IO_THREADS]),
    ],
    JSON.stringify(query) + "\n",
    fresh(wcolTemp),
    engineEnv({ TMPDIR: wcolTemp }),
  );
  const line = wcol.stdout.trim().split("\n").filter((l) => l.startsWith("{")).pop();
  // oxlint-disable-next-line typescript/no-explicit-any -- the bench's report, read by path
  const report = line ? (JSON.parse(line) as Record<string, any>) : undefined;
  if (!report || report.status !== "ok") {
    const why = String(wcol.killed ?? report?.why ?? wcol.stderr.slice(-300));
    const status = wcol.killed ? "killed" : (report?.status ?? "failed");
    if (wcol.killed?.startsWith("free disk")) {
      record({ name: query.name, load, wcol: { status, why } });
      console.log(`${query.name.padEnd(4)} wcol ${status}: ${why.slice(0, 120)}`);
      break;
    }
    // DuckDB still runs, so every query has a comparison.
    const { duck, line } = await duckdbRuns(query);
    record({ name: query.name, load, wcol: { status, why }, duckdb: line });
    const duckMs = line.ms === null ? "-" : `${line.ms.toFixed(0)} ms`;
    console.log(`${query.name.padEnd(4)} wcol ${status}: ${why.slice(0, 120)}  |  duckdb ${line.status} ${duckMs}`);
    if (duck?.killed?.startsWith("free disk")) break;
    continue;
  }
  // A members oracle names our answer's groups, so it is never cached: such a query is uncached.
  const oracle = oracleFor(query.sql);
  const expected = oracle.kind === "answer" ? cachedAnswer(oracle.sql) : undefined;
  const verdict: Verdict = expected === undefined ? "uncached" : rowsMatch(asText(report.answer.rows), expected, oracle) ? "match" : "differs";
  type Run = {
    ms: number;
    cpu_ms?: number;
    idle_ms?: number;
    spill_wait_ms?: number;
    spilled_bytes: number;
    grants: number;
    refusals: number;
    granted_bytes: number;
    task_kind: string[];
  };
  const runs = report.runs as (Run & { pipeline: { combine: unknown; reduce: unknown } })[];
  const fastest = runs.reduce((best, run) => (run.ms < best.ms ? run : best));

  const { duck, line: duckLine } = await duckdbRuns(query);
  const { status: duckStatus, ms: duckMs, os: duckOs } = duckLine;
  const wcolOs = perExecution(wcol.usage, runs.length + 1);
  const row = {
    name: query.name,
    load,
    wcol: {
      status: "ok",
      verdict,
      ms: fastest.ms,
      runs: runs.map((run) => run.ms),
      executions: runs.length + 1,
      footprintPeakBytes: wcol.usage?.footprintPeakBytes ?? null,
      maxRssBytes: wcol.usage?.maxRssBytes ?? null,
      peakBytes: report.counted?.peak_bytes,
      tempPeakBytes: wcol.tempPeakBytes,
      os: wcolOs,
      spilledBytes: runs.map((run) => run.spilled_bytes),
      grants: fastest.grants,
      refusals: fastest.refusals,
      grantedBytes: fastest.granted_bytes,
      reducers: fastest.task_kind.filter((kind) => kind === "reducer").length,
      // The process's CPU time, and workers' time with no task to run, summed across them.
      cpuMs: fastest.cpu_ms ?? null,
      idleMs: fastest.idle_ms ?? null,
      // Time tasks' spill puts and reads were out, summed across tasks.
      spillWaitMs: fastest.spill_wait_ms ?? null,
      ioThreads: IO_THREADS === undefined ? null : Number(IO_THREADS),
      // The fastest run's combiner and reducer traffic, the reducers' spill counters among it.
      combine: fastest.pipeline.combine,
      reduce: fastest.pipeline.reduce,
    },
    duckdb: duckLine,
  };
  record(row);
  const memory = (usage: Usage | undefined) =>
    usage === undefined
      ? "fp - rss -"
      : `fp ${(usage.footprintPeakBytes === null ? "-" : mib(usage.footprintPeakBytes)).padStart(5)} rss ${mib(usage.maxRssBytes).padStart(5)}`;
  const os_ = (o: typeof wcolOs) => (o === null ? "-" : `${mib(o.writtenBytes)} (disk ${mib(o.diskWrittenBytes)})`);
  console.log(
    `${query.name.padEnd(4)} load ${load}  wcol ${fastest.ms.toFixed(0).padStart(6)} ms ${memory(wcol.usage)}` +
      ` temp ${mib(wcol.tempPeakBytes).padStart(6)} written ${os_(wcolOs)} spilled ${mib(fastest.spilled_bytes)} ${verdict}` +
      `  |  duckdb ${duckStatus} ${duckMs === null ? "-" : duckMs.toFixed(0).padStart(6)} ms ${memory(duck?.usage)}` +
      ` temp ${mib(duck?.tempPeakBytes ?? 0).padStart(6)} written ${os_(duckOs)}${duckLine.why ? `  (${duckLine.why})` : ""}`,
  );
  if (duck?.killed?.startsWith("free disk")) break;
}
fs.rmSync(SPILL_ROOT, { recursive: true, force: true });
console.log(`results: ${out}`);

const duckVersion = DUCKDB ? spawnSync("duckdb", ["--version"], { encoding: "utf8" }).stdout.trim() : "skipped";
const machine = `${process.platform} ${process.arch}, ${os.cpus().length} CPUs, ${(os.totalmem() / GIB).toFixed(1)} GiB`;
const title =
  `### WCOL against DuckDB ${duckVersion} on ${path.basename(file)}\n\n` +
  `${machine}; ${THREADS} threads and ${BUDGET_GIB} GiB each; fastest of ${RUNS} runs, interleaved by query.`;
const failures = lines.filter(failed).length + queries.length - lines.length;
const verdict = failures === 0 ? "" : `\n\n**${failures} of ${queries.length} queries failed**: a wrong answer, a refusal, a crash, a stop, or never run.`;
const table = summary(title, lines, previous) + verdict;
console.log(`\n${table}`);
if (process.env.GITHUB_STEP_SUMMARY) fs.appendFileSync(process.env.GITHUB_STEP_SUMMARY, `${table}\n`);
if (failures > 0) process.exitCode = 1;
