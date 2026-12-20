/**
 * ClickBench natively, against DuckDB (`docs/native-host.md` stage 0).
 *
 *   npm run bench:native -- [--answers] [file.parquet]      (default data/hits_subset_500k.parquet)
 *
 * Env: `RUNS` (3), `NODES` (scans to plan, 1), `THREADS` (workers; 0, the default, runs the
 * single-thread executor), `BUDGET_MIB` (the memory each graph runs within, `--memory`;
 * unbounded when unset), `ONLY` (`Q1,Q2`), `ORACLE_MEMORY` (DuckDB's memory_limit, 4GB),
 * `HINTS` (planner hints added to each job's body, as JSON, such as
 * `{"hashReducers":4,"targetGroupBytes":268435456}`).
 *
 * `native_bench` plans each supported ClickBench query and runs it through `run_native`, its
 * scans reading the file by byte range. Each answer is checked against DuckDB under the
 * ladder's oracle rules first, and only an answer that matches is timed. DuckDB then runs the
 * query itself with one thread and the memory cap, reading the same file (from the page cache
 * after its first run, and its metadata from DuckDB's cache, as `native_bench` keeps the
 * footer). The report goes to `data/native-bench/`, and the script fails if any answer is
 * wrong, refused or failed: every ClickBench query is supported.
 *
 * `--answers` only checks: one run each, and DuckDB answers but is not timed. CI runs it on
 * x86-64 and arm64, on one thread, four, and four within a budget that spills (`docs/ci.md`).
 *
 * Each query's time comes from the fastest of `RUNS` runs made with `native_bench`'s counting
 * allocator off; its peak memory, allocations and each task's heap at open from one run before
 * those, counting every allocation (counting costs about a microsecond an allocation on ten
 * threads at once), with the process's footprint and resident memory as the OS counts them, apart
 * from engine memory. The report's `fields` says which run each of WCOL's fields comes from.
 */
import { execFileSync, spawnSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { catalogQueries, clickbenchQueries } from "./clickbench-catalog.ts";
import { duckSql, expectedSql, oracleFor, rowsMatch } from "./clickbench-oracle.ts";
import { asText, assert, localDuckDb, ROOT } from "./harness.ts";

type Pipeline = {
  combine: {
    rows: number;
    inserted: number;
    updated: number;
    frames: number;
    frame_rows: number;
    bytes: number;
    frame_bytes_min: number;
    frame_bytes_max: number;
    frame_bytes_avg: number;
    flushes: number;
  };
  keying?: {
    keys_built: number;
    keys_hashed: number;
    rows: number;
  };
  scan?: {
    source_ms: number;
    decompress_ms: number;
    decode_ms: number;
    filter_ms: number;
    key_ms: number;
    lookup_ms: number;
    update_ms: number;
    flush_ms: number;
    write_ms: number;
    resume_ms: number;
  };
  copy?: {
    decompressed_bytes: number;
    materialized_bytes: number;
    key_bytes_constructed: number;
    frame_bytes_emitted: number;
    batches: number;
    batch_rows: number;
    batch_rows_avg: number;
  };
  /** Each scan memory part's reservation and the most a scan held; peak null where unmeasured. */
  scan_memory?: Record<string, { reserved: number; peak: number | null }>;
  reduce: {
    frames: number;
    rows: number;
    bytes: number;
    frame_bytes_min: number;
    frame_bytes_max: number;
    frame_bytes_avg: number;
    new_groups: number;
    old_groups: number;
    apply_ms?: number;
    inspect_ms?: number;
    open_ms?: number;
    decode_ms: number;
    upsert_ms: number;
    grow_ms?: number;
    grow_reserve_ms?: number;
    grow_slots_ms?: number;
    grow_reindex_ms?: number;
    release_ms?: number;
    output_ms: number;
    finalize_ms: number;
    other_ms?: number;
    accounted_ms?: number;
    step_ms?: number;
    clocks?: number;
    wait_polls: number;
    wait_ms: number;
    input_ms: number;
    port_output_ms?: number;
  };
};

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
type Run = {
  ms: number;
  spilled_bytes: number;
  tasks: number;
  task_kind?: string[];
  task_combine_bytes?: number[];
  task_reduce_bytes?: number[];
  split_ms: Record<string, number>;
  pipeline?: Pipeline;
};

type Reported =
  | { name: string; status: "ok"; plan_ms: number; counted: Counted; runs: Run[]; answer: { rows: unknown[][]; truncated?: boolean } }
  | { name: string; status: "refused" | "plan failed" | "run failed"; why: string };

type Outcome =
  | { name: string; status: "refused" | "plan failed" | "run failed"; why: string }
  | { name: string; status: "wrong"; why: string }
  | { name: string; status: "ok"; wcol: Run & Counted; wcolRuns: number[]; duckdbRuns: number[] };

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

const argv = process.argv.slice(2);
const answersOnly = argv.includes("--answers");
const file = path.resolve(ROOT, argv.find((arg) => !arg.startsWith("--")) ?? "data/hits_subset_500k.parquet");
const runs = answersOnly ? 1 : Number(process.env.RUNS ?? 3);
const nodes = Number(process.env.NODES ?? 1);
const threads = Number(process.env.THREADS ?? 0);
const budgetMib = process.env.BUDGET_MIB === undefined ? undefined : Number(process.env.BUDGET_MIB);
const only = new Set((process.env.ONLY ?? "").split(",").filter((name) => name.length > 0));
const hints = process.env.HINTS ? (JSON.parse(process.env.HINTS) as Record<string, unknown>) : {};
assert(fs.existsSync(file), `missing ${file}`);
assert(fs.statSync(file).size <= MAX_FILE_BYTES, `${file} is over 1 GiB: ask before running DuckDB on it`);
assert(runs > 0 && nodes > 0, "RUNS and NODES must be positive");
assert(Number.isInteger(threads) && threads >= 0, "THREADS must be a whole number");
assert(budgetMib === undefined || budgetMib > 0, "BUDGET_MIB must be positive");

const catalog = only.size === 0 ? clickbenchQueries(ROOT) : catalogQueries(ROOT);
const queries = catalog.filter((query) => only.size === 0 || only.has(query.name));
assert(queries.length > 0, "no queries selected");

const rust = path.join(ROOT, "rust");
const features = ["--features", "native,alloc-track-native"];
execFileSync("cargo", ["build", "--release", "-p", "wcol", ...features, "--bin", "native_bench"], { cwd: rust, stdio: "inherit" });
const target = process.env.CARGO_TARGET_DIR ?? path.join(rust, "target");
const memory = budgetMib === undefined ? [] : ["--memory", String(budgetMib * 2 ** 20)];
const benchArgs = [file, "--runs", String(runs), "--nodes", String(nodes), "--threads", String(threads), "--hints", JSON.stringify(hints), ...memory];
const bench = spawnSync(path.join(target, "release/native_bench"), benchArgs, {
  input: queries.map((query) => JSON.stringify(query)).join("\n"),
  maxBuffer: 256 << 20,
  encoding: "utf8",
});
assert(bench.status === 0, `native_bench exited ${bench.status}: ${bench.stderr}`);
const reported = bench.stdout
  .trim()
  .split("\n")
  .map((line) => JSON.parse(line) as Reported);
assert(reported.length === queries.length, `native_bench answered ${reported.length} of ${queries.length} queries`);

const duck = await localDuckDb(file, 1);
const sqlOf = new Map(queries.map((query) => [query.name, query.sql]));
const outcomes: Outcome[] = [];
for (const query of reported) {
  if (query.status !== "ok") {
    outcomes.push(query);
    continue;
  }
  const sql = sqlOf.get(query.name);
  assert(sql !== undefined, `native_bench answered ${query.name}, which was not asked`);
  const oracle = oracleFor(sql);
  const ours = asText(query.answer.rows);
  const expected = await duck(expectedSql(oracle, ours));
  if (query.answer.truncated || !rowsMatch(ours, expected, oracle)) {
    const why = query.answer.truncated ? "answer truncated" : `${JSON.stringify(ours).slice(0, 300)} vs DuckDB ${JSON.stringify(expected).slice(0, 300)}`;
    outcomes.push({ name: query.name, status: "wrong", why });
    continue;
  }
  const duckdbRuns: number[] = [];
  for (let run = 0; run < (answersOnly ? 0 : runs); run++) {
    const started = performance.now();
    await duck(duckSql(sql));
    duckdbRuns.push(performance.now() - started);
  }
  const fastest = query.runs.reduce((best, run) => (run.ms < best.ms ? run : best));
  const wcol = { ...fastest, ...query.counted };
  outcomes.push({ name: query.name, status: "ok", wcol, wcolRuns: query.runs.map((run) => run.ms), duckdbRuns });
}

const fixed = (ms: number) => (ms < 10 ? ms.toFixed(2) : ms.toFixed(0));
const mib = (bytes: number) => (bytes / (1 << 20)).toFixed(1);
const hinted = Object.keys(hints).length > 0 ? `, hints ${JSON.stringify(hints)}` : "";
const workers = threads === 0 ? "one thread" : `${threads} threads`;
const budget = budgetMib === undefined ? "" : `, ${budgetMib} MiB`;
const shown = answersOnly ? "answers only" : "fastest run shown, memory from a counted run";
console.log(`\n${path.basename(file)}: ${runs} runs, ${nodes} scan(s), ${workers}${budget}${hinted}; ${shown}`);
if (!answersOnly) console.log("query  wcol ms  duckdb ms  wcol/duckdb  peak MiB  spilled MiB  tasks  split ms");
for (const outcome of outcomes) {
  if (outcome.status !== "ok") {
    console.log(`${outcome.name.padEnd(5)}  ${outcome.status}: ${outcome.why}`);
    continue;
  }
  if (answersOnly) {
    console.log(`${outcome.name.padEnd(5)}  matches DuckDB, spilled ${mib(outcome.wcol.spilled_bytes)} MiB`);
    continue;
  }
  const duckdb = Math.min(...outcome.duckdbRuns);
  const split = Object.entries(outcome.wcol.split_ms)
    .sort(([, a], [, b]) => b - a)
    .map(([name, ms]) => `${name} ${fixed(ms)}`)
    .join(", ");
  console.log(
    [
      outcome.name.padEnd(5),
      fixed(outcome.wcol.ms).padStart(6),
      fixed(duckdb).padStart(9),
      (outcome.wcol.ms / duckdb).toFixed(2).padStart(9),
      mib(outcome.wcol.peak_bytes).padStart(8),
      mib(outcome.wcol.spilled_bytes).padStart(11),
      String(outcome.wcol.tasks).padStart(5),
      ` ${split}`,
    ].join("  "),
  );
  const kinds = outcome.wcol.task_kind ?? [];
  const open = outcome.wcol.task_open_bytes;
  const wire = outcome.wcol.task_combine_bytes ?? [];
  if (open.length > 0) {
    const perTask = kinds.map((kind, i) => `${kind} ${mib(open[i] ?? 0)}`).join("  ");
    const combineWire = wire.reduce((sum, n) => sum + n, 0);
    const maxOpen = open.reduce((max, n) => (n > max ? n : max), 0);
    console.log(`      task open ${perTask}  max ${mib(maxOpen)}  combine wire ${mib(combineWire)}`);
  }
  const proc = outcome.wcol.process;
  if (proc) {
    const margin = proc.footprint_peak_bytes - proc.engine_at_footprint_peak_bytes;
    console.log(
      `      process footprint ${mib(proc.footprint_start_bytes)} → ${mib(proc.footprint_peak_bytes)} (engine there ${mib(proc.engine_at_footprint_peak_bytes)}, margin ${mib(margin)})` +
        `  resident ${mib(proc.resident_start_bytes)} → ${mib(proc.resident_peak_bytes)} (reclaimable ${mib(proc.reclaimable_at_resident_peak_bytes)}) MiB`,
    );
  }
  const p = outcome.wcol.pipeline;
  if (p) {
    const avg = (n: number) => (n < 10 ? n.toFixed(1) : n.toFixed(0));
    console.log(
      `      combine frames ${p.combine.frames} rows/fr ${avg(p.combine.frames ? p.combine.frame_rows / p.combine.frames : 0)} bytes/fr ${avg(p.combine.frame_bytes_avg)} (${p.combine.frame_bytes_min}–${p.combine.frame_bytes_max}) ins ${p.combine.inserted} upd ${p.combine.updated}`,
    );
    if (p.keying) {
      console.log(
        `      keying  rows ${p.keying.rows} built ${p.keying.keys_built} hashed ${p.keying.keys_hashed}`,
      );
    }
    if (p.scan) {
      const s = p.scan;
      console.log(
        `      scan    source ${fixed(s.source_ms)} decomp ${fixed(s.decompress_ms)} decode ${fixed(s.decode_ms)} filter ${fixed(s.filter_ms)} key ${fixed(s.key_ms)} lookup ${fixed(s.lookup_ms)} update ${fixed(s.update_ms)} flush ${fixed(s.flush_ms)} write ${fixed(s.write_ms)} resume ${fixed(s.resume_ms)}`,
      );
    }
    console.log(
      `      reduce  frames ${p.reduce.frames} rows ${p.reduce.rows} new ${p.reduce.new_groups} old ${p.reduce.old_groups} apply ${fixed(p.reduce.apply_ms ?? 0)} inspect ${fixed(p.reduce.inspect_ms ?? 0)} open ${fixed(p.reduce.open_ms ?? 0)} decode ${fixed(p.reduce.decode_ms)} upsert ${fixed(p.reduce.upsert_ms)} grow ${fixed(p.reduce.grow_ms ?? 0)} (res ${fixed(p.reduce.grow_reserve_ms ?? 0)} slots ${fixed(p.reduce.grow_slots_ms ?? 0)} reidx ${fixed(p.reduce.grow_reindex_ms ?? 0)}) fin ${fixed(p.reduce.finalize_ms)} rel ${fixed(p.reduce.release_ms ?? 0)} other ${fixed(p.reduce.other_ms ?? 0)} accounted ${fixed(p.reduce.accounted_ms ?? 0)} step ${fixed(p.reduce.step_ms ?? 0)} in ${fixed(p.reduce.input_ms)} port ${fixed(p.reduce.port_output_ms ?? 0)} wait ${fixed(p.reduce.wait_ms)}`,
    );
    if (p.copy) {
      const c = p.copy;
      const mib = (n: number) => (n / (1 << 20)).toFixed(2);
      const batchAvg = c.batches ? c.batch_rows / c.batches : 0;
      console.log(
        `      copy    decomp ${mib(c.decompressed_bytes)}MiB  materialized ${mib(c.materialized_bytes)}MiB  keys ${mib(c.key_bytes_constructed)}MiB  frames emitted ${mib(c.frame_bytes_emitted)}MiB  batches ${c.batches} rows/batch ${avg(batchAvg)}`,
      );
    }
    if (p.scan_memory) {
      const mib = (n: number) => (n / (1 << 20)).toFixed(2);
      const parts = Object.entries(p.scan_memory)
        .filter(([, part]) => part.reserved > 0)
        .map(([name, part]) => `${name} ${part.peak == null ? "" : `${mib(part.peak)}/`}${mib(part.reserved)}`);
      console.log(`      memory  (peak/reserved MiB) ${parts.join("  ")}`);
    }
  }
}
const count = (status: Outcome["status"]) => outcomes.filter((outcome) => outcome.status === status).length;
console.log(
  `\n${count("ok")} matched${answersOnly ? "" : " and timed"}, ${count("wrong")} wrong, ${count("refused")} refused, ` +
    `${count("plan failed") + count("run failed")} failed, of ${outcomes.length}`,
);

const out = path.join(ROOT, "data/native-bench");
fs.mkdirSync(out, { recursive: true });
const report = path.join(out, `${path.basename(file, ".parquet")}-${new Date().toISOString().replaceAll(":", "-")}.json`);
fs.writeFileSync(report, JSON.stringify({ file, runs, nodes, threads, budgetMib, hints, fields: FIELDS, outcomes }, null, 2));
console.log(`report: ${report}`);
if (count("ok") < outcomes.length) process.exitCode = 1;
