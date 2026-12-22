/**
 * The resource matrix's runner (docs/matrix.md): ClickBench's queries on each engine, under hard
 * cgroup v2 limits on CPUs and memory, written as matrix records (`schema.ts`), one JSON line a
 * query and engine, appended as they finish.
 *
 *   node scripts/matrix/run.ts --data hits.parquet --dataset hits --clickbench <ClickBench checkout>
 *     --work <dir> [--engines wcol,duckdb,clickhouse] [--wcol <native_run>] [--wcol-commit <sha>]
 *     [--wcol-bench <native_bench>] [--wcol-variants 'label=<dir>[:NAME=VALUE...];...']
 *     [--spill-counters yes]
 *     [--duckdb <duckdb>] [--clickhouse <clickhouse>] [--cpus 4] [--memory 1GiB,2GiB] [--cells 4x8GiB,6x2GiB]
 *     [--queries 0-42] [--seed <n>] [--tries 3] [--timeout 600] [--out <file.jsonl>]
 *     [--host <name>] [--max-foreign-cores 0.5] [--wait-minutes 30] [--min-free-gib 10]
 *     [--reference-memory 8GB]
 *
 * The engines are those cold-bench.yml installs, or `setup.sh`'s on another machine; DuckDB's
 * binary answers the reference queries too. `--wcol-variants` runs several WCOL builds, or one
 * under several environments (a lab's knobs), side by side in place of `--wcol`, each a series
 * of its own (`engines.ts`, `variantsOf`). `--spill-counters no` skips the untimed run that
 * reads WCOL's own spill counters, which do not change from one run to the next.
 *
 * Linux with systemd and cgroup v2; it restarts itself in a delegated scope (through sudo unless
 * root). For each configuration (each of `--cpus` by each of `--memory`, or `--cells`' list in its
 * order), after waiting for the machine to be quiet
 * (no other CI job, under `--max-foreign-cores` of CPU used outside the runner): each engine's startup, three cold starts, the
 * median kept; then each query on each engine in turn (the order rotated a query), in a fresh
 * cgroup: the data file's and the engine's pages dropped from the page cache, a server started
 * inside, then `--tries` tries, the first cold. A try past `--timeout` seconds, or thrashing
 * (`PRESSURE_LIMIT`), is stopped; a query ends at its first failed try. Each answer is checked against DuckDB's (`answers.ts`).
 * After a measurement that other work disturbed the runner waits for quiet, and makes it once more
 * after the rest. `--seed` runs each query on every configuration before the next query, in an
 * order drawn from it (`roundsOf`).
 */
import { spawn, spawnSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { oracleFor } from "../clickbench-oracle.ts";
import { clickbenchQueries } from "../clickbench-catalog.ts";
import { ROOT } from "../harness.ts";
import { launcher, type Usage } from "../launch.ts";
import { verdict } from "./answers.ts";
import { counters, create, delegated, deviceOf, inScope, remove, sample, totals, type Counters } from "./cgroup.ts";
import { specsOf, variantsOf, type EngineSpill, type Invocation, type Settings, type Spec, type WcolBuild } from "./engines.ts";
import { reference } from "./reference.ts";
import { budgetOf, cellsOf, cpuList, cpusFor, enginesOf, queriesOf, roundsOf, statusOfTries, type Cell, type Core, type Try } from "./plan.ts";
import type { Correctness, Methodology, Result, TryCost } from "./schema.ts";
import { SCHEMA_VERSION } from "./schema.ts";

const args = new Map<string, string>();
for (let at = 2; at < process.argv.length; at += 2) {
  const name = process.argv[at]!;
  if (!name.startsWith("--") || process.argv[at + 1] === undefined) throw new Error(`argument ${name}: give --name value`);
  args.set(name.slice(2), process.argv[at + 1]!);
}
const arg = (name: string, fallback?: string): string => {
  const value = args.get(name) ?? fallback;
  if (value === undefined) throw new Error(`--${name} is required`);
  return value;
};

inScope();

const work = path.resolve(arg("work"));
const data = fs.realpathSync(arg("data"));
const dataset = arg("dataset");
const engines = enginesOf(arg("engines", "wcol,duckdb,clickhouse"));
const cells = cellsOf(args.get("cells"), arg("cpus", "4"), arg("memory", "none"));
const queries = queriesOf(arg("queries", "0-42"));
const seed = args.has("seed") ? Number(arg("seed")) : null;
const tries = Number(arg("tries", "3"));
const timeoutMs = Number(arg("timeout", "600")) * 1000;
const maxForeign = Number(arg("max-foreign-cores", "0.5"));
const waitMinutes = Number(arg("wait-minutes", "30"));
const minFreeGib = Number(arg("min-free-gib", "10"));
const spillCountersOn = arg("spill-counters", "yes") === "yes";
const host = arg("host", os.hostname());
const started = new Date();
const run = `${host}-${started.toISOString().slice(0, 16).replace(":", "-")}`;
const out = path.resolve(arg("out", path.join(ROOT, "benchmarks/results", `${run}.jsonl`)));
const logs = path.join(work, "logs", run);
for (const dir of [work, logs, path.dirname(out)]) fs.mkdirSync(dir, { recursive: true });
// The engines spill under the work directory: on a disk, not tmpfs, whose pages would be the
// engine's memory rather than I/O, and which `io.stat` cannot count.
const device = deviceOf(work);
if (device.startsWith("0:")) throw new Error(`--work ${work}: on a filesystem with no block device (tmpfs?); give a directory on a disk`);

const root = delegated();
const launch = launcher(path.join(work, "bin"));
const wcolBuilds: WcolBuild[] = args.has("wcol-variants")
  ? variantsOf(arg("wcol-variants"))
  : [
      {
        run: path.resolve(arg("wcol", "")),
        commit: args.get("wcol-commit") ?? null,
        bench: args.has("wcol-bench") ? path.resolve(arg("wcol-bench")) : null,
        variant: null,
      },
    ];
const specs = specsOf(
  engines,
  {
    clickbench: path.resolve(arg("clickbench")),
    work,
    data,
    dataset,
    wcol: wcolBuilds,
    duckdb: path.resolve(arg("duckdb", "")),
    clickhouse: path.resolve(arg("clickhouse", "")),
    clickhousePort: Number(arg("clickhouse-port", "29000")),
  },
  ROOT,
);
const check = reference({
  dataset,
  file: data,
  duckdb: path.resolve(arg("duckdb")),
  cache: path.join(work, "reference", dataset),
  repoCache: path.join(ROOT, "data/oracle-cache"),
  memory: arg("reference-memory", "8GB"),
});
const catalog = clickbenchQueries(ROOT);

// ---- The machine.

const cores: Core[] = (() => {
  const byCore = new Map<string, number[]>();
  for (const name of fs.readdirSync("/sys/devices/system/cpu").filter((entry) => /^cpu\d+$/.test(entry))) {
    const dir = `/sys/devices/system/cpu/${name}/topology`;
    const id = `${fs.readFileSync(`${dir}/physical_package_id`, "utf8").trim()}:${fs.readFileSync(`${dir}/core_id`, "utf8").trim()}`;
    byCore.set(id, [...(byCore.get(id) ?? []), Number(name.slice(3))]);
  }
  return [...byCore].map(([id, cpus]) => ({ id, cpus: cpus.sort((a, b) => a - b) })).sort((a, b) => a.cpus[0]! - b.cpus[0]!);
})();
const cpuModel = /^model name\s*:\s*(.+)$/m.exec(fs.readFileSync("/proc/cpuinfo", "utf8"))?.[1]?.trim() ?? process.arch;
const arch = process.arch === "arm64" ? "arm64" : "x86-64";

/** Our own ancestors, whose CI job is not another's. */
const ancestors = (() => {
  const pids = new Set<number>();
  for (let pid = process.pid; pid > 1; ) {
    pids.add(pid);
    pid = Number(fs.readFileSync(`/proc/${pid}/stat`, "utf8").replace(/^.*\) /, "").split(" ")[1]);
  }
  return pids;
})();
/** Other CI jobs running on the machine: GitHub runners' `Runner.Worker` processes. */
function runnerJobs(): number {
  let jobs = 0;
  for (const entry of fs.readdirSync("/proc")) {
    if (!/^\d+$/.test(entry) || ancestors.has(Number(entry))) continue;
    try {
      if (fs.readFileSync(`/proc/${entry}/comm`, "utf8").trim() === "Runner.Worker") jobs += 1;
    } catch {
      // The process went away while we looked.
    }
  }
  return jobs;
}
const load = () => os.loadavg().map((value) => Math.round(value * 100) / 100);

/** The machine's busy CPU seconds and the runner's own (its scope's, engines included). */
type CpuTimes = { at: number; busy: number; own: number };
function cpuTimes(): CpuTimes {
  const fields = fs.readFileSync("/proc/stat", "utf8").split("\n")[0]!.trim().split(/\s+/).slice(1).map(Number);
  const idle = fields[3]! + fields[4]!;
  const busy = (fields.slice(0, 8).reduce((sum, value) => sum + value, 0) - idle) / 100;
  const own = Number(/usage_usec (\d+)/.exec(fs.readFileSync(path.join(root, "cpu.stat"), "utf8"))?.[1] ?? 0) / 1e6;
  return { at: performance.now(), busy, own };
}
/** CPU spent outside the runner since `since`: seconds of it, and cores on average. */
function foreignSince(since: CpuTimes): { seconds: number; cores: number } {
  const now = cpuTimes();
  const seconds = Math.max(0, now.busy - since.busy - (now.own - since.own));
  return { seconds, cores: Math.round((seconds / Math.max(0.001, (now.at - since.at) / 1000)) * 100) / 100 };
}
/** Other work competed: over `--max-foreign-cores` on average, and at least a CPU second of it
 * (the machine's own housekeeping, a tenth of a core here, reads high over a 100 ms query). */
const competed = (foreign: { seconds: number; cores: number }) => foreign.cores > maxForeign && foreign.seconds >= 1;
const freeGib = () => {
  const stats = fs.statfsSync(work);
  return (stats.bavail * stats.bsize) / 2 ** 30;
};
const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

/** The pages of `files` dropped from the page cache (`POSIX_FADV_DONTNEED`), for a cold start
 * that leaves the rest of a shared machine's cache alone. */
function evict(files: readonly string[]): void {
  spawnSync("sync");
  for (const file of files) spawnSync("dd", [`if=${fs.realpathSync(file)}`, "iflag=nocache", "count=0"], { stdio: "ignore" });
}

/** The bytes allocated under `dir`; its files may come and go. */
function allocated(dir: string): number {
  let total = 0;
  try {
    for (const entry of fs.readdirSync(dir, { recursive: true, encoding: "utf8" })) total += (fs.lstatSync(path.join(dir, entry), { throwIfNoEntry: false })?.blocks ?? 0) * 512;
  } catch {
    // The directory changed under us; the next poll sees it.
  }
  return total;
}

// ---- Running a process inside a measurement's cgroup.

type Ran = { status: number; stdout: string; stderr: string; usage: Usage | null; wallMs: number; timedOut: boolean };
let launches = 0;

/** Start `invocation` through the launcher inside `cgroup`; resolves when it exits. */
function start(cgroup: string, invocation: Invocation, timeout: number | null): { done: Promise<Ran>; pid: () => number | undefined } {
  const report = path.join(work, `usage-${(launches += 1)}.json`);
  fs.rmSync(report, { force: true });
  const begun = performance.now();
  const child = spawn(launch, [report, "--cgroup", cgroup, invocation.command, ...invocation.args], {
    cwd: invocation.cwd,
    env: { ...Object.fromEntries(Object.entries(process.env).filter(([name]) => !/^malloc/i.test(name))), ...invocation.env },
    stdio: ["pipe", "pipe", "pipe"],
  });
  let stdout = "";
  let stderr = "";
  child.stdout.on("data", (chunk) => (stdout.length < 64 << 20 ? (stdout += chunk) : undefined));
  child.stderr.on("data", (chunk) => (stderr.length < 1 << 20 ? (stderr += chunk) : undefined));
  child.stdin.end(invocation.input);
  let timedOut = false;
  const timer = timeout === null ? undefined : setTimeout(() => ((timedOut = true), fs.writeFileSync(path.join(cgroup, "cgroup.kill"), "1")), timeout);
  const done = new Promise<Ran>((resolve) =>
    child.on("close", (code) => {
      clearTimeout(timer);
      const usage = fs.existsSync(report) ? (JSON.parse(fs.readFileSync(report, "utf8")) as Usage) : null;
      fs.rmSync(report, { force: true });
      resolve({ status: usage?.status ?? code ?? 1, stdout, stderr, usage, wallMs: performance.now() - begun, timedOut });
    }),
  );
  return { done, pid: () => child.pid };
}

/** systemd-oomd's defaults: a cgroup whose memory pressure stays at or over 60% for 30 s is
 * thrashing, its page cache (its binary's pages too) reclaimed and read again, and is killed. A
 * machine with that much memory and no swap would stop it so; left alone it can crawl for many
 * minutes before the kernel's OOM killer acts. */
const PRESSURE_LIMIT = 60;
const PRESSURE_SECONDS = 30;

/** What a measurement's watcher saw while it ran: memory every 50 ms (a query shorter than that
 * may show none: its peak RSS and the cgroup's peak still count it), the spill directory, the
 * disk and memory pressure every second, other CI jobs every two. `stopped` says why the watcher
 * killed the cgroup's processes, if it did. */
type Watch = { anon: number; file: number; spill: number; jobs: number; stopped: string | null; stop: () => void };

/** The cgroup's `full` memory pressure over the last 10 s, in percent. */
const pressure = (cgroup: string) => Number(/full avg10=([\d.]+)/.exec(fs.readFileSync(path.join(cgroup, "memory.pressure"), "utf8"))?.[1] ?? 0);

function watch(cgroup: string, spill: string): Watch {
  const seen: Watch = { anon: 0, file: 0, spill: 0, jobs: 0, stopped: null, stop: () => undefined };
  const kill = (why: string) => {
    if (seen.stopped !== null) return;
    seen.stopped = why;
    fs.writeFileSync(path.join(cgroup, "cgroup.kill"), "1");
  };
  let ticks = 0;
  let pressured = 0;
  const timer = setInterval(() => {
    ticks += 1;
    try {
      const now = sample(cgroup);
      seen.anon = Math.max(seen.anon, now.anon);
      seen.file = Math.max(seen.file, now.file);
    } catch {
      // Removed as we read it.
    }
    if (ticks % 20 === 0) {
      seen.spill = Math.max(seen.spill, allocated(spill));
      if (freeGib() < minFreeGib) kill(`disk-limited: its spill took free disk under ${minFreeGib} GiB, so it was stopped`);
      pressured = pressure(cgroup) >= PRESSURE_LIMIT ? pressured + 1 : 0;
      if (pressured >= PRESSURE_SECONDS) {
        kill(`out of memory: thrashing, its memory pressure at or over ${PRESSURE_LIMIT}% for ${PRESSURE_SECONDS} s, so it was stopped as systemd-oomd would`);
      }
    }
    if (ticks % 40 === 0) seen.jobs = Math.max(seen.jobs, runnerJobs());
  }, 50);
  seen.stop = () => clearInterval(timer);
  return seen;
}

// ---- Startup and queries.

type Config = { vcpus: number; cpus: string; physical: number; limit: number | null; settings: Settings };

async function serverUp(spec: Spec, cgroup: string, settings: Settings): Promise<{ server: ReturnType<typeof start>; readyMs: number | null }> {
  const server = start(cgroup, spec.server!.start(settings), null);
  const begun = performance.now();
  let exited = false;
  void server.done.then(() => (exited = true));
  while (!exited && performance.now() - begun < 120_000) {
    if (spec.server!.ready()) return { server, readyMs: performance.now() - begun };
    await sleep(20);
  }
  return { server, readyMs: null };
}

async function serverDown(spec: Spec, server: ReturnType<typeof start>, cgroup: string): Promise<Ran> {
  const pid = fs.existsSync(spec.server!.pidFile) ? fs.readFileSync(spec.server!.pidFile, "utf8").trim() : String(server.pid() ?? "");
  if (pid) spawnSync("kill", [pid]);
  const stopped = await Promise.race([server.done, sleep(60_000).then(() => null)]);
  if (stopped !== null) return stopped;
  fs.writeFileSync(path.join(cgroup, "cgroup.kill"), "1");
  return server.done;
}

const median = (values: number[]) => [...values].sort((a, b) => a - b)[Math.floor(values.length / 2)]!;

/** ClickBench's startup: three cold starts, the median. A server's runs until it answers; an
 * embedded engine's is its startup query through a new process, launch to exit. */
async function startup(spec: Spec, config: Config): Promise<number | null> {
  const times: number[] = [];
  for (let at = 0; at < 3; at++) {
    const cgroup = create(root, `startup-${spec.name}`, { memoryMax: config.limit, cpus: config.cpus });
    fs.rmSync(config.settings.spill, { recursive: true, force: true });
    fs.mkdirSync(config.settings.spill, { recursive: true });
    evict(spec.files);
    if (spec.server) {
      const { server, readyMs } = await serverUp(spec, cgroup, config.settings);
      await serverDown(spec, server, cgroup);
      if (readyMs !== null) times.push(readyMs);
    } else {
      const ran = await start(cgroup, spec.query(spec.startupSql, config.settings), timeoutMs).done;
      if (ran.status === 0) times.push(ran.wallMs);
    }
    remove(cgroup);
  }
  return times.length === 3 ? median(times) : null;
}

const NOTES =
  "scripts/matrix/run.ts: a hard cgroup v2 limit on memory (no swap) and a cpuset around every engine process, the page cache " +
  "charged to it; the engine's own budget the larger of 3/4 of the limit and the limit less 1 GiB; ClickBench's tries, the first cold (the data file's and " +
  "engine's pages dropped from the page cache, a server restarted), a new process a try for embedded engines; a query ends at its " +
  "first failed try; a cgroup at 60% memory pressure for 30 s is stopped as out of memory, as systemd-oomd would.";

async function measure(spec: Spec, config: Config, query: number, startupMs: number | null): Promise<Result> {
  const date = new Date().toISOString();
  const cgroup = create(root, `q${query}-${spec.name}`, { memoryMax: config.limit, cpus: config.cpus });
  const spill = config.settings.spill;
  fs.rmSync(spill, { recursive: true, force: true });
  fs.mkdirSync(spill, { recursive: true });
  evict(spec.files);
  const loadBefore = load();
  const jobsBefore = runnerJobs();
  const cpuBefore = cpuTimes();
  const seen = watch(cgroup, spill);
  const sql = spec.queries[query]!;
  const outcomes: Try[] = [];
  const usages: Usage[] = [];
  const costs: TryCost[] = [];
  const log: unknown[] = [];
  let server: ReturnType<typeof start> | null = null;
  let serverWhy: string | null = null;
  if (spec.server) {
    const up = await serverUp(spec, cgroup, config.settings);
    server = up.server;
    if (up.readyMs === null) serverWhy = "the server did not answer within 120 s of starting";
  }
  // A query ends at its first failed try: the others are skipped.
  for (let at = 0; at < tries; at++) {
    if (outcomes.some((one) => one.kind !== "ok")) {
      outcomes.push({ kind: "skipped" });
      continue;
    }
    if (serverWhy !== null) {
      outcomes.push({ kind: "failed", why: serverWhy });
      continue;
    }
    const before = counters(cgroup, device);
    const ran = await start(cgroup, spec.query(sql, config.settings), timeoutMs).done;
    costs.push(costOf(before, counters(cgroup, device)));
    if (ran.usage) usages.push(ran.usage);
    log.push({ try: at + 1, status: ran.status, wall_ms: Math.round(ran.wallMs), stderr: ran.stderr.slice(-2000) });
    if (ran.timedOut) {
      outcomes.push({ kind: "timeout", why: `try ${at + 1} over ${timeoutMs / 1000} s` });
      continue;
    }
    if (seen.stopped !== null) {
      outcomes.push({ kind: "failed", why: seen.stopped });
      continue;
    }
    const outcome = spec.parse(ran.status, ran.stdout, ran.stderr);
    outcomes.push(outcome.ok ? { kind: "ok", ms: outcome.ms, rows: outcome.rows } : { kind: "failed", why: outcome.why });
  }
  if (server !== null) {
    const stopped = await serverDown(spec, server, cgroup);
    if (stopped.usage) usages.push(stopped.usage);
    log.push({ server: true, status: stopped.status, stderr: stopped.stderr.slice(-2000) });
  }
  seen.stop();
  const kernel = totals(cgroup);
  remove(cgroup);
  const loadAfter = load();
  const foreign = foreignSince(cpuBefore);
  let { status, why } = statusOfTries(outcomes, kernel.oomKills);
  let correctness: Correctness | null = null;
  const first = outcomes.find((one): one is Extract<Try, { kind: "ok" }> => one.kind === "ok");
  if (first !== undefined) {
    const asked = spec.reference.kind === "own" ? sql.trim().replace(/;$/, "") : spec.reference.meant(catalog[query]!.sql);
    const oracle = oracleFor(asked);
    try {
      correctness = verdict(spec.engine, asked, oracle, first.rows, check(oracle, first.rows));
    } catch (error) {
      correctness = "unchecked";
      why = `${why ?? ""} reference: ${String(error).slice(0, 300)}`.trim();
    }
    if (status === "ok" && correctness === "differs") {
      status = "incorrect_answer";
      why = `${JSON.stringify(first.rows).slice(0, 300)}`;
    }
  }
  const engineSpill = spillCountersOn && spec.spill !== undefined && first !== undefined ? await spillCounters(spec.spill, config, query, sql, log) : null;
  fs.appendFileSync(path.join(logs, "tries.jsonl"), JSON.stringify({ engine: spec.name, query, vcpus: config.vcpus, limit: config.limit, log }) + "\n");
  const ms = (one: Try | undefined) => (one?.kind === "ok" ? Math.round(one.ms * 1000) / 1000 : null);
  const methodology: Methodology = { enforcement: "cgroup", timing: "clickbench", tries, cold: "evicted", page_cache: "charged", notes: `${NOTES} A try is stopped at ${timeoutMs / 1000} s.` };
  const jobs = Math.max(jobsBefore, seen.jobs);
  return {
    schema: SCHEMA_VERSION,
    run,
    source: { kind: "matrix" },
    methodology,
    date,
    host,
    arch,
    cpu_model: cpuModel,
    machine_vcpus: os.cpus().length,
    machine_memory_bytes: os.totalmem(),
    dataset,
    engine: spec.engine,
    engine_version: spec.version,
    commit: spec.commit,
    flags: spec.flags(config.settings),
    allocated_vcpus: config.vcpus,
    physical_cores: config.physical,
    threads: config.settings.threads,
    cpuset: config.cpus,
    memory_limit_bytes: config.limit,
    engine_memory_budget_bytes: config.settings.budget,
    query,
    status,
    why,
    correctness,
    cold_ms: ms(outcomes[0]),
    hot_runs_ms: outcomes.slice(1).map(ms),
    startup_ms: startupMs === null ? null : Math.round(startupMs * 1000) / 1000,
    peak_rss_bytes: usages.length === 0 ? null : Math.max(...usages.map((usage) => usage.maxRssBytes)),
    peak_cgroup_memory_bytes: kernel.peak,
    peak_anon_bytes: seen.anon,
    peak_file_bytes: seen.file,
    engine_peak_bytes: null,
    spill_written_bytes: usages.length === 0 ? null : Math.round(usages.reduce((sum, usage) => sum + usage.diskWrittenBytes, 0) / Math.max(1, outcomes.filter((one) => one.kind !== "skipped").length)),
    spill_read_bytes: null,
    spill_peak_bytes: seen.spill,
    engine_spill_written_bytes: engineSpill?.written ?? null,
    engine_spill_read_bytes: engineSpill?.read ?? null,
    engine_spill_runs: engineSpill?.runs ?? null,
    engine_spill_splits: engineSpill?.splits ?? null,
    try_costs: costs,
    load_before: loadBefore,
    load_after: loadAfter,
    runner_jobs: jobs,
    foreign_cpu_cores: foreign.cores,
    disturbed: jobs > 0 || competed(foreign),
  };
}

const costOf = (before: Counters, after: Counters): TryCost => ({
  disk_read_bytes: after.readBytes - before.readBytes,
  disk_written_bytes: after.writtenBytes - before.writtenBytes,
  memory_some_ms: Math.round((after.someUs - before.someUs) / 1000),
  memory_full_ms: Math.round((after.fullUs - before.fullUs) / 1000),
});

/** The engine's own spill counters from one more run of a query that ran, untimed and after the
 * measurement, in a fresh cgroup with the same limits; `null` if that run did not finish. Its
 * engine may run the query twice (an older WCOL build counts its allocations first), so it has
 * twice a try's time. */
async function spillCounters(spill: NonNullable<Spec["spill"]>, config: Config, query: number, sql: string, log: unknown[]): Promise<EngineSpill | null> {
  const cgroup = create(root, `q${query}-spill`, { memoryMax: config.limit, cpus: config.cpus });
  const dir = config.settings.spill;
  fs.rmSync(dir, { recursive: true, force: true });
  fs.mkdirSync(dir, { recursive: true });
  const seen = watch(cgroup, dir);
  const ran = await start(cgroup, spill.query(sql, config.settings), 2 * timeoutMs).done;
  seen.stop();
  remove(cgroup);
  fs.rmSync(dir, { recursive: true, force: true });
  log.push({ spill_run: true, status: ran.status, wall_ms: Math.round(ran.wallMs), stopped: seen.stopped, stderr: ran.stderr.slice(-2000) });
  if (ran.status !== 0 || ran.timedOut || seen.stopped !== null) return null;
  try {
    return spill.parse(ran.stdout);
  } catch {
    return null;
  }
}

/** Wait for no other CI job and under `--max-foreign-cores` of CPU used outside the runner over
 * 10 s, at most `--wait-minutes`. */
async function quiet(): Promise<void> {
  for (const begun = performance.now(); ; ) {
    const since = cpuTimes();
    await sleep(10_000);
    const jobs = runnerJobs();
    const foreign = foreignSince(since).cores;
    if (jobs === 0 && foreign < maxForeign) return;
    const waited = (performance.now() - begun) / 60_000;
    if (waited >= waitMinutes) {
      console.log(`not quiet after ${waitMinutes} min (${jobs} CI jobs, ${foreign} cores busy elsewhere): going on, results marked disturbed`);
      return;
    }
    console.log(`waiting for a quiet machine: ${jobs} CI jobs, ${foreign} cores busy elsewhere`);
  }
}

const diskLine = (result: Result) => (result.try_costs ?? []).map((cost) => `${(cost.disk_read_bytes / 2 ** 20).toFixed(0)}/${(cost.disk_written_bytes / 2 ** 20).toFixed(0)}`).join(" ");
const stallLine = (result: Result) => (result.try_costs ?? []).map((cost) => cost.memory_full_ms).join("/");
console.log(`${run}: ${engines.join(", ")} on ${dataset}; ${cpuModel}, ${cores.length} cores; results to ${out}`);
const nameOf = ({ vcpus, cpus, limit }: Config) => `${vcpus} vCPUs (${cpus}), ${limit === null ? "no limit" : `${limit / 2 ** 20} MiB`}`;
/** One measurement to make: an engine's query in a configuration. */
type Job = { readonly spec: Spec; readonly config: Config; readonly query: number; readonly startupMs: number | null };

async function record(job: Job): Promise<Result> {
  const result = await measure(job.spec, job.config, job.query, job.startupMs);
  fs.appendFileSync(out, JSON.stringify(result) + "\n");
  const times = [result.cold_ms, ...result.hot_runs_ms].map((ms) => (ms === null ? "-" : ms.toFixed(0))).join("/");
  console.log(
    `  Q${job.query}${seed === null ? "" : ` ${nameOf(job.config)}`} ${job.spec.name.padEnd(10)} ${result.status}${result.correctness ? ` ${result.correctness}` : ""} ${times} ms` +
      ` peak ${(result.peak_cgroup_memory_bytes! / 2 ** 20).toFixed(0)} MiB (anon ${(result.peak_anon_bytes! / 2 ** 20).toFixed(0)})` +
      ` spill ${((result.spill_peak_bytes ?? 0) / 2 ** 20).toFixed(0)} MiB` +
      ` disk read/written ${diskLine(result)} MiB, stalled ${stallLine(result)} ms` +
      (result.engine_spill_written_bytes === null
        ? ""
        : ` (spilled ${(result.engine_spill_written_bytes / 2 ** 20).toFixed(0)} MiB in ${result.engine_spill_runs} runs, read ${((result.engine_spill_read_bytes ?? 0) / 2 ** 20).toFixed(0)} MiB, ${result.engine_spill_splits} splits)`) +
      ` elsewhere ${result.foreign_cpu_cores} cores${result.disturbed ? " DISTURBED" : ""}` +
      (result.why && result.status !== "ok" ? `  ${result.why.replaceAll("\n", " ").slice(0, 160)}` : ""),
  );
  return result;
}

/** A cell's settings and its engines' startup times, measured when the run first comes to it. */
type Ready = { readonly config: Config; readonly startups: ReadonlyMap<string, number | null> };
const ready = new Map<Cell, Ready>();
async function readyFor(cell: Cell): Promise<Ready> {
  const known = ready.get(cell);
  if (known !== undefined) return known;
  const { vcpus, limit } = cell;
  const { cpus, physical } = cpusFor(vcpus, cores);
  const config: Config = {
    vcpus,
    cpus: cpuList(cpus),
    physical,
    limit,
    settings: { threads: vcpus, budget: budgetOf(limit), spill: path.join(work, "spill") },
  };
  const startups = new Map<string, number | null>();
  for (const spec of specs) startups.set(spec.name, await startup(spec, config));
  console.log(`${nameOf(config)}: startup ${[...startups].map(([name, ms]) => `${name} ${ms?.toFixed(0) ?? "-"} ms`).join(", ")}`);
  const made = { config, startups };
  ready.set(cell, made);
  return made;
}

let stopped = false;
const disturbed: Job[] = [];
for (const round of roundsOf(cells, specs, queries, seed)) {
  if (stopped) break;
  await quiet();
  for (const { cell, engine: spec, query } of round) {
    if (freeGib() < minFreeGib) {
      stopped = true;
      break;
    }
    const { config, startups } = await readyFor(cell);
    const job = { spec, config, query, startupMs: startups.get(spec.name) ?? null };
    if (!(await record(job)).disturbed) continue;
    disturbed.push(job);
    await quiet();
  }
}
// Each measurement other work disturbed, once more at the end: the summary keeps an undisturbed
// record over a disturbed one (`summary.ts`).
if (!stopped && disturbed.length > 0) {
  console.log(`again, the ${disturbed.length} measurements other work disturbed`);
  await quiet();
  for (const job of disturbed) {
    if (freeGib() < minFreeGib) {
      stopped = true;
      break;
    }
    await record(job);
  }
}
fs.rmSync(path.join(work, "spill"), { recursive: true, force: true });
console.log(stopped ? `stopped: free disk under ${minFreeGib} GiB before a query` : `done: ${out}`);
