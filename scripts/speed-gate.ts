/**
 * The speed gate (`docs/speed-gate.md`): `native_bench`'s work counters on the committed 500k
 * sample, and with `--instructions` the instructions each query executes under cachegrind,
 * against `scripts/speed-gate-baseline.json`. It fails when any of them grows past its slack.
 *
 *   npm run gate:speed [-- --instructions] [-- --update]
 *
 * `--instructions` needs valgrind (Linux), and its counts are CI's: x86-64 with AVX2, where glibc
 * and `memchr` pick other code than on arm64 or under emulation. `--update` rewrites the
 * baseline from this run, which is then committed for review; without `--instructions` it keeps
 * the baseline's instruction counts. Every run writes what it measured to `data/speed-gate.json`,
 * in the baseline's form, which CI keeps as an artifact.
 * Env: `NATIVE_BENCH` (a `native_bench` built elsewhere, run instead of building this tree's).
 *
 * Every query runs on the single-thread executor, whose counters repeat exactly from run to
 * run. With `--threads`, I/O threads interleave with the worker, and peak memory and
 * allocations vary from run to run.
 */
import { execFileSync, spawnSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { catalogQueries } from "./clickbench-catalog.ts";
import { assert, ROOT } from "./harness.ts";

const FILE = path.join(ROOT, "data/hits_subset_500k.parquet");
const BASELINE = path.join(ROOT, "scripts/speed-gate-baseline.json");
const MEASURED = path.join(ROOT, "data/speed-gate.json");
/** Four reducers with 64 KiB tables, so the reducers spill on 500k rows, and those of Q13, Q16,
 * Q32 and Q33 merge runs before their last pass. */
const HINTS = { hashReducers: 4, targetGroupBytes: 65_536 };
/** The queries that spill under `HINTS`, and five that do not: aggregates without groups, a
 * small group by, a string filter, a top-k that reads late, and a filtered string group by. */
const QUERIES = ["Q2", "Q4", "Q7", "Q8", "Q9", "Q13", "Q16", "Q20", "Q23", "Q31", "Q32", "Q33", "Q37"];
/** How much instructions may grow by. They repeat to about a millionth under cachegrind; at 3%
 * Q32 passed its rank breaking ties by unpacking both keys again (+2.7% on 500k rows). */
const INSTRUCTION_SLACK = 0.01;

type Volume = { runs: number; records: number; bytes: number };

/** The fields of `native_bench`'s report the gate reads. */
type Counted = { peak_bytes: number; allocations: number };
type Run = {
  reserved_peak_bytes: number;
  spilled_bytes: number;
  pipeline: {
    combine: { bytes: number };
    keying: { keys_hashed: number };
    reduce: { widenings: number; spill: { spilled: Volume; read: Volume; rebuilt: number } };
    copy: { read_bytes: number; input_bytes: number; decompressed_bytes: number; materialized_bytes: number; key_bytes_constructed: number };
  };
};
type Report =
  | { name: string; status: "ok"; counted: Counted; runs: Run[] }
  | { name: string; status: "refused" | "plan failed" | "run failed"; why: string };

/** Each counter, read from a query's counted run and its timed run, and the fraction it may grow
 * by before the gate fails. Volumes and counts of work repeat exactly, so any growth is a change
 * in what the engine does. Memory has 1% for changes of layout, and allocations 3%. */
const COUNTERS: Record<string, { of: (counted: Counted, run: Run) => number; slack: number }> = {
  peak_bytes: { of: (counted) => counted.peak_bytes, slack: 0.01 },
  allocations: { of: (counted) => counted.allocations, slack: 0.03 },
  reserved_peak_bytes: { of: (_, run) => run.reserved_peak_bytes, slack: 0.01 },
  spilled_bytes: { of: (_, run) => run.spilled_bytes, slack: 0 },
  spill_runs: { of: (_, run) => run.pipeline.reduce.spill.spilled.runs, slack: 0 },
  partitions_rebuilt: { of: (_, run) => run.pipeline.reduce.spill.rebuilt, slack: 0 },
  spill_read_bytes: { of: (_, run) => run.pipeline.reduce.spill.read.bytes, slack: 0 },
  widenings: { of: (_, run) => run.pipeline.reduce.widenings, slack: 0 },
  decompressed_bytes: { of: (_, run) => run.pipeline.copy.decompressed_bytes, slack: 0 },
  materialized_bytes: { of: (_, run) => run.pipeline.copy.materialized_bytes, slack: 0 },
  key_bytes_built: { of: (_, run) => run.pipeline.copy.key_bytes_constructed, slack: 0 },
  keys_hashed: { of: (_, run) => run.pipeline.keying.keys_hashed, slack: 0 },
  frame_bytes: { of: (_, run) => run.pipeline.combine.bytes, slack: 0 },
  host_copy_bytes: { of: (_, run) => run.pipeline.copy.read_bytes + run.pipeline.copy.input_bytes, slack: 0 },
};

/** Each query's counters by name, and its instructions where measured. */
type Measured = Record<string, Record<string, number>>;

/** One value against the baseline's. */
type Change = { query: string; counter: string; base: number | undefined; now: number; slack: number };

const failed = (change: Change) => change.base === undefined || change.now > change.base * (1 + change.slack);

/** Every measured value that differs from the baseline's, or that the baseline lacks. */
function compare(baseline: Measured, measured: Measured): Change[] {
  return Object.entries(measured).flatMap(([query, values]) =>
    Object.entries(values)
      .map(([counter, now]) => ({
        query,
        counter,
        base: baseline[query]?.[counter],
        now,
        slack: COUNTERS[counter]?.slack ?? INSTRUCTION_SLACK,
      }))
      .filter((change) => change.base !== change.now),
  );
}

function describe(change: Change): string {
  const { query, counter, base, now, slack } = change;
  const verdict = failed(change) ? "FAIL" : now < (base ?? 0) ? "smaller" : "within slack";
  const delta = base === undefined ? "not in the baseline" : base === 0 ? "from 0" : `${(((now - base) / base) * 100).toFixed(2)}%`;
  const values = `${base?.toLocaleString("en") ?? "-"} → ${now.toLocaleString("en")}`;
  return `${query.padEnd(4)} ${counter.padEnd(20)} ${values.padStart(31)}  ${delta.padStart(9)}  slack ${slack * 100}%  ${verdict}`;
}

/** A query's counters from its report. */
function counters(report: Report): Record<string, number> {
  assert(report.status === "ok", `${report.name}: ${report.status}${report.status === "ok" ? "" : `: ${report.why}`}`);
  const [run] = report.runs;
  assert(run !== undefined, `${report.name}: no timed run`);
  return Object.fromEntries(Object.entries(COUNTERS).map(([name, counter]) => [name, counter.of(report.counted, run)]));
}

/** `native_bench`'s arguments: one timed run after the counted one, one scan, one thread. */
const benchArgs = [FILE, "--runs", "1", "--nodes", "1", "--hints", JSON.stringify(HINTS)];

/** Run `queries` through `native_bench`, under `wrap` (a command and its arguments) if given. */
function runBench(bench: string, queries: string[], wrap: string[] = []) {
  const [command, ...args] = [...wrap, bench, ...benchArgs];
  assert(command !== undefined, "no command");
  const ran = spawnSync(command, args, {
    input: queries.map((name) => JSON.stringify({ name, sql: sqlOf.get(name) })).join("\n"),
    encoding: "utf8",
    maxBuffer: 64 << 20,
  });
  assert(ran.status === 0, `${command} exited ${ran.status}: ${ran.stderr}`);
  return { reports: ran.stdout.trim().split("\n").map((line) => JSON.parse(line) as Report), stderr: ran.stderr };
}

/** The instructions `native_bench` executes for `query`, footer read, counted and timed run all. */
function instructions(bench: string, query: string): number {
  const { reports, stderr } = runBench(bench, [query], ["valgrind", "--tool=cachegrind", "--cache-sim=no", "--cachegrind-out-file=/dev/null"]);
  reports.forEach(counters);
  const refs = /I\s+refs:\s+([\d,]+)/.exec(stderr)?.[1];
  assert(refs !== undefined, `${query}: no instruction count from cachegrind: ${stderr.slice(-500)}`);
  return Number(refs.replaceAll(",", ""));
}

const flags = new Set(process.argv.slice(2));
const unknown = [...flags].filter((flag) => flag !== "--update" && flag !== "--instructions");
assert(unknown.length === 0, `unknown arguments ${unknown.join(" ")}: use --instructions, --update`);
const sqlOf = new Map(catalogQueries(ROOT).map((query) => [query.name, query.sql]));
assert(fs.existsSync(FILE), `missing ${FILE}`);

const rust = path.join(ROOT, "rust");
if (process.env.NATIVE_BENCH === undefined) {
  const features = ["--features", "native,alloc-track-native"];
  execFileSync("cargo", ["build", "--release", "-p", "wcol", ...features, "--bin", "native_bench"], { cwd: rust, stdio: "inherit" });
}
const bench = process.env.NATIVE_BENCH ?? path.join(process.env.CARGO_TARGET_DIR ?? path.join(rust, "target"), "release/native_bench");

const started = performance.now();
const measured: Measured = Object.fromEntries(runBench(bench, QUERIES).reports.map((report) => [report.name, counters(report)]));
assert(QUERIES.every((name) => name in measured), `native_bench did not answer every query of ${QUERIES.join(", ")}`);
const countersMs = performance.now() - started;
if (flags.has("--instructions")) {
  for (const query of QUERIES) {
    const at = performance.now();
    measured[query] = { ...measured[query], instructions: instructions(bench, query) };
    console.log(`${query}: ${measured[query]?.instructions?.toLocaleString("en")} instructions (${((performance.now() - at) / 1000).toFixed(1)} s under cachegrind)`);
  }
}

const baseline: Measured = fs.existsSync(BASELINE) ? JSON.parse(fs.readFileSync(BASELINE, "utf8")) : {};
const kept = (query: string) => (flags.has("--instructions") ? {} : { instructions: baseline[query]?.instructions });
const written = Object.fromEntries(QUERIES.map((query) => [query, { ...measured[query], ...kept(query) }]));
fs.mkdirSync(path.dirname(MEASURED), { recursive: true });
fs.writeFileSync(MEASURED, `${JSON.stringify(written, null, 2)}\n`);

const changes = compare(baseline, measured);
const instructionsMeasured = flags.has("--instructions") ? " and instructions" : ", instructions not measured";
console.log(`\nspeed gate: ${QUERIES.length} queries, ${Object.keys(COUNTERS).length} counters each (${(countersMs / 1000).toFixed(1)} s)${instructionsMeasured}`);
changes.forEach((change) => console.log(describe(change)));
if (flags.has("--update")) {
  fs.writeFileSync(BASELINE, `${JSON.stringify(written, null, 2)}\n`);
  console.log(`rewrote ${path.relative(ROOT, BASELINE)}: commit it with the change that moved it`);
} else if (changes.some(failed)) {
  console.log(
    `\n${changes.filter(failed).length} past their slack against ${path.relative(ROOT, BASELINE)}. If the change is intended, ` +
      `rewrite the baseline (\`npm run gate:speed -- --update\`, or ${path.relative(ROOT, MEASURED)} from a CI run) and commit it.`,
  );
  process.exitCode = 1;
} else {
  console.log(changes.length === 0 ? "every value matches the baseline" : "no value grew past its slack");
}
