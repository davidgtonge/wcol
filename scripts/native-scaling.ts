/**
 * Native scaling against DuckDB (`docs/native-host.md` stage 4).
 *
 *   npm run bench:scaling -- file.parquet [file.parquet ...]
 *
 * Env: `THREADS` (`1,2,4,8`), `RUNS` (3), `ONLY` (`Q32,Q33`), `ORACLE_MEMORY` (DuckDB's
 * memory_limit, 4GB).
 *
 * For each file and thread count T, `native_bench --threads T --nodes T` plans each ClickBench
 * query for the native host on at most T scans and runs it on T workers, with the file in
 * memory; DuckDB runs it in process with `SET threads = T`, reading the file (from the page
 * cache after its first run). Every answer is checked against DuckDB's at every thread count
 * under the ladder's oracle rules, and only a matching answer is timed.
 *
 * Per query and T, the fastest of `RUNS`: wall time, and CPU time (the process's user and
 * system time over the run: `getrusage` for WCOL, `process.cpuUsage` for DuckDB); for WCOL also
 * peak engine memory, buffers moved on edges, spilled bytes, startup (opening the sessions),
 * workers' idle time and time waiting for the scheduler's lock. The machine's load average is
 * recorded before and after each block, since other builds may share the machine. The report
 * goes to `data/native-scaling/`.
 *
 * Each query's time comes from the fastest of `RUNS` runs made with `native_bench`'s counting
 * allocator off; its peak memory, allocations and each task's heap at open from one run before
 * those, counting every allocation (counting costs about a microsecond an allocation on ten
 * threads at once), with the process's footprint and resident memory as the OS counts them, apart
 * from engine memory. The report's `fields` says which run each of WCOL's fields comes from.
 */
import { execFileSync, spawnSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { catalogQueries, clickbenchQueries } from "./clickbench-catalog.ts";
import { duckSql, expectedSql, oracleFor, rowsMatch } from "./clickbench-oracle.ts";
import { asText, assert, localDuckDb, ROOT } from "./harness.ts";

/** The process's memory over the counted run, as the OS counts it (`null` where it does not say). */
type Process = {
  footprint_start_bytes: number;
  footprint_peak_bytes: number;
  engine_at_footprint_peak_bytes: number;
  resident_start_bytes: number;
  resident_peak_bytes: number;
  reclaimable_at_resident_peak_bytes: number;
};

/** What `native_bench`'s counted run measured. */
type Counted = {
  peak_bytes: number;
  allocations: number;
  task_open_bytes: number[];
  task_heap_bytes: number[];
  task_held_bytes: number[];
  process: Process | null;
};

/** A timed run. */
type WcolRun = {
  ms: number;
  cpu_ms: number;
  spilled_bytes: number;
  idle_ms: number;
  lock_wait_ms: number;
  split_ms: Record<string, number>;
  pipeline?: { copy?: { edge_moves: number; read_bytes: number; input_bytes: number } };
};

type Reported =
  | { name: string; status: "ok"; counted: Counted; runs: WcolRun[]; answer: { rows: unknown[][]; truncated?: boolean } }
  | { name: string; status: "refused" | "plan failed" | "run failed"; why: string };

type Timed = { ms: number; cpuMs: number };

type Cell =
  | { name: string; threads: number; status: "refused" | "plan failed" | "run failed" | "wrong"; why: string }
  | { name: string; threads: number; status: "ok"; wcol: WcolRun & Counted; duckdb: Timed };

type Block = { file: string; threads: number; load: { before: number[]; after: number[] }; cells: Cell[] };

/** Which of `native_bench`'s runs each of WCOL's fields comes from, for the report. */
const FIELDS = {
  counted:
    "peak_bytes (engine memory, within what its graphs reserved or the run fails), allocations, task_open_bytes, " +
    "task_heap_bytes and task_held_bytes (each task's most heap, within the floor and grants it held or the run fails), " +
    "and process (footprint and resident as the OS counts them, " +
    "sampled every millisecond; the margin is footprint less engine bytes at the footprint peak): one run before the timed " +
    "ones, counting every allocation",
  timed: "every other field: the fastest of the timed runs, with counting off",
};

/** A DuckDB run on full hits once took the machine: anything near its size needs the user's OK. */
const MAX_FILE_BYTES = 1 << 30;

const files = process.argv.slice(2).map((file) => path.resolve(ROOT, file));
const threadCounts = (process.env.THREADS ?? "1,2,4,8").split(",").map(Number);
const runs = Number(process.env.RUNS ?? 3);
const only = new Set((process.env.ONLY ?? "").split(",").filter((name) => name.length > 0));
assert(files.length > 0, "usage: native-scaling.ts file.parquet [file.parquet ...]");
for (const file of files) {
  assert(fs.existsSync(file), `missing ${file}`);
  assert(fs.statSync(file).size <= MAX_FILE_BYTES, `${file} is over 1 GiB: ask before running DuckDB on it`);
}
assert(runs > 0 && threadCounts.every((t) => Number.isInteger(t) && t > 0), "RUNS and THREADS must be positive");

const catalog = only.size === 0 ? clickbenchQueries(ROOT) : catalogQueries(ROOT);
const number = (name: string) => Number(name.slice(1));
const queries = catalog
  .filter((query) => only.size === 0 || only.has(query.name))
  .sort((a, b) => number(a.name) - number(b.name));
assert(queries.length > 0, "no queries selected");
const sqlOf = new Map(queries.map((query) => [query.name, query.sql]));

const rust = path.join(ROOT, "rust");
execFileSync("cargo", ["build", "--release", "-p", "wcol", "--features", "native,alloc-track-native", "--bin", "native_bench"], {
  cwd: rust,
  stdio: "inherit",
});
const bench = path.join(process.env.CARGO_TARGET_DIR ?? path.join(rust, "target"), "release/native_bench");

/** WCOL's report of every query on `threads` workers and as many scans. */
function wcol(file: string, threads: number): Reported[] {
  const args = [file, "--runs", String(runs), "--nodes", String(threads), "--threads", String(threads)];
  const ran = spawnSync(bench, args, {
    input: queries.map((query) => JSON.stringify(query)).join("\n"),
    maxBuffer: 256 << 20,
    encoding: "utf8",
  });
  assert(ran.status === 0, `native_bench exited ${ran.status}: ${ran.stderr}`);
  return ran.stdout
    .trim()
    .split("\n")
    .map((line) => JSON.parse(line) as Reported);
}

/** The fastest of `runs` DuckDB runs of `sql`, with that run's CPU time. */
async function duckdbTimed(duck: (sql: string) => Promise<string[][]>, sql: string): Promise<Timed> {
  let best: Timed = { ms: Infinity, cpuMs: 0 };
  for (let run = 0; run < runs; run++) {
    const cpu = process.cpuUsage();
    const started = performance.now();
    await duck(sql);
    const ms = performance.now() - started;
    const used = process.cpuUsage(cpu);
    if (ms < best.ms) best = { ms, cpuMs: (used.user + used.system) / 1000 };
  }
  return best;
}

async function block(file: string, threads: number): Promise<Block> {
  const before = os.loadavg();
  const reported = wcol(file, threads);
  const duck = await localDuckDb(file, threads);
  const cells: Cell[] = [];
  for (const query of reported) {
    if (query.status !== "ok") {
      cells.push({ ...query, threads });
      continue;
    }
    const sql = sqlOf.get(query.name);
    assert(sql !== undefined, `native_bench answered ${query.name}, which was not asked`);
    const oracle = oracleFor(sql);
    const ours = asText(query.answer.rows);
    if (query.answer.truncated || !rowsMatch(ours, await duck(expectedSql(oracle, ours)), oracle)) {
      cells.push({ name: query.name, threads, status: "wrong", why: JSON.stringify(ours).slice(0, 300) });
      continue;
    }
    const fastest = query.runs.reduce((best, run) => (run.ms < best.ms ? run : best));
    const wcol = { ...fastest, ...query.counted };
    cells.push({ name: query.name, threads, status: "ok", wcol, duckdb: await duckdbTimed(duck, duckSql(sql)) });
  }
  return { file, threads, load: { before, after: os.loadavg() }, cells };
}

const fixed = (ms: number) => (ms < 10 ? ms.toFixed(1) : ms.toFixed(0));
const mib = (bytes: number) => (bytes / (1 << 20)).toFixed(1);
const load = (avg: number[]) => avg.map((n) => n.toFixed(2)).join(" ");

function print(file: string, blocks: Block[]) {
  console.log(`\n${path.basename(file)}: fastest of ${runs}; T workers and T scans for WCOL, SET threads = T for DuckDB`);
  for (const b of blocks) console.log(`  T=${b.threads}: load ${load(b.load.before)} -> ${load(b.load.after)}`);
  const ok = (b: Block, name: string) => b.cells.find((cell) => cell.name === name && cell.status === "ok") as Extract<Cell, { status: "ok" }> | undefined;
  const header = blocks.map((b) => `T=${b.threads}`.padStart(13)).join("");
  console.log(`\nwall ms, WCOL / DuckDB\nquery${header}`);
  for (const query of queries) {
    const cells = blocks.map((b) => {
      const cell = ok(b, query.name);
      if (cell) return `${fixed(cell.wcol.ms)}/${fixed(cell.duckdb.ms)}`.padStart(13);
      const other = b.cells.find((c) => c.name === query.name);
      return (other?.status ?? "-").padStart(13);
    });
    console.log(`${query.name.padEnd(5)}${cells.join("")}`);
  }
  console.log("\ntotals over queries that matched at every T");
  const everywhere = queries.filter((query) => blocks.every((b) => ok(b, query.name)));
  const first = blocks[0];
  const sum = (b: Block, pick: (cell: Extract<Cell, { status: "ok" }>) => number) =>
    everywhere.reduce((total, query) => total + pick(ok(b, query.name)!), 0);
  const base = { wcol: sum(first, (c) => c.wcol.ms), duck: sum(first, (c) => c.duckdb.ms) };
  console.log("T   wcol ms  cpu ms  speedup | duckdb ms  cpu ms  speedup | wcol/duckdb  idle ms  lock ms  step ms");
  for (const b of blocks) {
    const wall = sum(b, (c) => c.wcol.ms);
    const duck = sum(b, (c) => c.duckdb.ms);
    const steps = sum(b, (c) => Object.entries(c.wcol.split_ms).reduce((t, [name, ms]) => (name === "other" ? t : t + ms), 0));
    console.log(
      [
        String(b.threads).padEnd(2),
        fixed(wall).padStart(8),
        fixed(sum(b, (c) => c.wcol.cpu_ms)).padStart(7),
        (base.wcol / wall).toFixed(2).padStart(8),
        "|",
        fixed(duck).padStart(9),
        fixed(sum(b, (c) => c.duckdb.cpuMs)).padStart(7),
        (base.duck / duck).toFixed(2).padStart(8),
        "|",
        (wall / duck).toFixed(2).padStart(11),
        fixed(sum(b, (c) => c.wcol.idle_ms)).padStart(8),
        fixed(sum(b, (c) => c.wcol.lock_wait_ms)).padStart(8),
        fixed(steps).padStart(8),
      ].join(" "),
    );
  }
  for (const name of ["Q32", "Q33"]) {
    if (!sqlOf.has(name)) continue;
    console.log(`\n${name}: T  wcol ms  cpu ms  duckdb ms  cpu ms  peak MiB  foot MiB  rss MiB  spilled MiB  edge moves  open ms  idle ms`);
    for (const b of blocks) {
      const cell = ok(b, name);
      if (!cell) {
        console.log(`     ${b.threads}  ${b.cells.find((c) => c.name === name)?.status ?? "-"}`);
        continue;
      }
      const w = cell.wcol;
      console.log(
        [
          `    ${String(b.threads).padStart(2)}`,
          fixed(w.ms).padStart(8),
          fixed(w.cpu_ms).padStart(7),
          fixed(cell.duckdb.ms).padStart(10),
          fixed(cell.duckdb.cpuMs).padStart(7),
          mib(w.peak_bytes).padStart(9),
          (w.process ? mib(w.process.footprint_peak_bytes) : "-").padStart(9),
          (w.process ? mib(w.process.resident_peak_bytes) : "-").padStart(8),
          mib(w.spilled_bytes).padStart(12),
          String(w.pipeline?.copy?.edge_moves ?? 0).padStart(11),
          fixed(w.split_ms.open ?? 0).padStart(8),
          fixed(w.idle_ms).padStart(8),
        ].join(" "),
      );
    }
  }
  const failed = blocks.flatMap((b) => b.cells.filter((cell) => cell.status !== "ok" && cell.status !== "refused"));
  const refused = new Set(blocks.flatMap((b) => b.cells.filter((cell) => cell.status === "refused").map((cell) => cell.name)));
  console.log(`\n${everywhere.length} matched at every T; refused: ${[...refused].join(", ") || "none"}`);
  for (const cell of failed) console.log(`  ${cell.name} T=${cell.threads} ${cell.status}: ${"why" in cell ? cell.why : ""}`);
}

const out = path.join(ROOT, "data/native-scaling");
fs.mkdirSync(out, { recursive: true });
for (const file of files) {
  const blocks: Block[] = [];
  for (const threads of threadCounts) blocks.push(await block(file, threads));
  print(file, blocks);
  const report = path.join(out, `${path.basename(file, ".parquet")}-${new Date().toISOString().replaceAll(":", "-")}.json`);
  fs.writeFileSync(report, JSON.stringify({ file, runs, cpus: os.cpus().length, fields: FIELDS, blocks }, null, 2));
  console.log(`report: ${report}`);
}
