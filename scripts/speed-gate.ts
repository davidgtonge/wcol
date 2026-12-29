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
 *
 * A few queries also run on the native host's default memory path, under `<query> shared`:
 * no `targetGroupBytes`, so the host sizes each reducer's table to its share of `--memory`
 * (`docs/native-host.md` section 6). So do the joins, which are the gate's own queries, of the
 * sample to itself: ClickBench has none.
 */
import { execFileSync, spawnSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { functionsFrom } from "./cachegrind.ts";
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
/** The native host's default: four reducers, each table sized to its share of `MEMORY`. */
const SHARED_HINTS = { hashReducers: 4 };
/** 32 MiB, where Q32's floors and the host's structures take 23 MB: its reducers' shares hold
 * a fraction of their groups, so they grow to them, spill and rebuild. */
const MEMORY = 32 << 20;
/** The queries run on that path: Q32, and A3, whose sketches widen the reducers' states as
 * they grow. A refusal of a growth within a share would fail the gate. */
const SHARED_QUERIES = ["Q32", "A3"];
/** 40 MiB, where the joins' floors take up to 37 MB: too little for the tables of the LEFT and the
 * SEMI JOIN, which spill. */
const JOIN_MEMORY = 40 << 20;
/** Joins as the planner makes them, with no hint: of a few rows and all of the sample's, one that
 * holds texts, and one with a condition beside its key. */
const JOINS = {
  "inner join": `SELECT l.RegionID, COUNT(*) AS n, SUM(r.ResolutionWidth) AS width
    FROM hits l JOIN hits r ON l.WatchID = r.WatchID
    WHERE r.AdvEngineID <> 0 GROUP BY l.RegionID ORDER BY n DESC, l.RegionID LIMIT 10`,
  "left join": `SELECT l.RegionID, COUNT(*) AS n, COUNT(r.SearchPhrase) AS found, MIN(r.SearchPhrase) AS least
    FROM hits l LEFT JOIN hits r ON l.WatchID = r.WatchID AND r.SearchPhrase <> ''
    WHERE l.AdvEngineID <> 0 GROUP BY l.RegionID ORDER BY n DESC, l.RegionID LIMIT 10`,
  "semi join": `SELECT COUNT(*) AS n, SUM(l.ResolutionWidth) AS width
    FROM hits l SEMI JOIN hits r ON r.UserID = l.UserID AND r.WatchID > l.WatchID
    WHERE l.AdvEngineID <> 0`,
};
/** How much instructions may grow by. They repeat to about a millionth under cachegrind; at 3%
 * Q32 passed its rank breaking ties by unpacking both keys again (+2.7% on 500k rows). */
const INSTRUCTION_SLACK = 0.01;
/** Q16's: it counts 1.3% more in about one run of 25 of the same engine (`docs/speed-gate.md`). */
const Q16_INSTRUCTION_SLACK = 0.015;

type Volume = { runs: number; records: number; bytes: number };

/** The fields of `native_bench`'s report the gate reads. */
type Counted = { peak_bytes: number; allocations: number };
type Run = {
  reserved_peak_bytes: number;
  grants: number;
  refusals: number;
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
  grants: { of: (_, run) => run.grants, slack: 0 },
  refusals: { of: (_, run) => run.refusals, slack: 0 },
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
        slack: COUNTERS[counter]?.slack ?? (query === "Q16" ? Q16_INSTRUCTION_SLACK : INSTRUCTION_SLACK),
      }))
      .filter((change) => change.base !== change.now),
  );
}

function describe(change: Change): string {
  const { query, counter, base, now, slack } = change;
  const verdict = failed(change) ? "FAIL" : now < (base ?? 0) ? "smaller" : "within slack";
  const delta = base === undefined ? "not in the baseline" : base === 0 ? "from 0" : `${(((now - base) / base) * 100).toFixed(2)}%`;
  const values = `${base?.toLocaleString("en") ?? "-"} → ${now.toLocaleString("en")}`;
  return `${query.padEnd(10)} ${counter.padEnd(20)} ${values.padStart(31)}  ${delta.padStart(9)}  slack ${slack * 100}%  ${verdict}`;
}

/** `report`, once its query has run. */
function answered(report: Report): Report & { status: "ok" } {
  assert(report.status === "ok", `${report.name}: ${report.status}${report.status === "ok" ? "" : `: ${report.why}`}`);
  return report;
}

/** A query's counters from its report. */
function counters(given: Report): Record<string, number> {
  const report = answered(given);
  const [run] = report.runs;
  assert(run !== undefined, `${report.name}: no timed run`);
  return Object.fromEntries(Object.entries(COUNTERS).map(([name, counter]) => [name, counter.of(report.counted, run)]));
}

/** A query the gate runs, under the name its values go by, and `native_bench`'s arguments for
 * it past the common ones. */
type Case = { name: string; sql: string; args: string[] };

/** What `native_bench` runs under: a command and its arguments, and all its environment. */
type Under = { wrap: string[]; env: NodeJS.ProcessEnv };

/** Run `cases`, which share their arguments, through `native_bench` on one scan and one thread,
 * with `benchArgs` for which runs it makes. */
function runBench(bench: string, cases: Case[], benchArgs: string[], under: Under = { wrap: [], env: process.env }) {
  const caseArgs = cases[0]?.args ?? [];
  assert(cases.every((c) => c.args === caseArgs), "cases of one run share their arguments");
  const [command, ...args] = [...under.wrap, bench, FILE, "--nodes", "1", ...benchArgs, ...caseArgs];
  assert(command !== undefined, "no command");
  const ran = spawnSync(command, args, {
    input: cases.map(({ name, sql }) => JSON.stringify({ name, sql })).join("\n"),
    encoding: "utf8",
    maxBuffer: 64 << 20,
    env: under.env,
  });
  assert(ran.status === 0, `${command} exited ${ran.status}: ${ran.stderr}`);
  return { reports: ran.stdout.trim().split("\n").map((line) => JSON.parse(line) as Report), stderr: ran.stderr };
}

/** Cachegrind, counting only what runs. Chasing conditional branches makes it count instructions
 * that never run: it joins `a && b`'s two branches into one block when `b` cannot fault, and
 * counts `b` on every row that `a` turns away. Register allocation alone moved Q7 1.9% that way. */
const CACHEGRIND = ["valgrind", "--tool=cachegrind", "--cache-sim=no", "--vex-guest-chase=no"];
const { PATH } = process.env;
assert(PATH !== undefined, "no PATH, on which to find valgrind");
/** All the environment of the query's process while its instructions are counted. It is fixed
 * because a pull request's job has more variables than main's, and mimalloc and glibc read every
 * one as they start, at 3,300 instructions each. One that a query needs is named here:
 * - `PATH`, to find valgrind;
 * - mimalloc gives no freed memory back to the OS, which it does by the clock: two runs of one
 *   build differed by up to 0.6% on Q37;
 * - glibc's `memset` never uses `rep stosb`, which cachegrind counts as an instruction a byte:
 *   clearing buffers would be most of Q37's count, and its work lost in the slack. */
const COUNTED_ENV = {
  PATH,
  MIMALLOC_PURGE_DELAY: "-1",
  GLIBC_TUNABLES: `glibc.cpu.x86_rep_stosb_threshold=${2 ** 40}`,
};
/** Where each query's cachegrind output is kept, `<query>.out`: `cg_annotate` reads one, and two
 * runs' differ by function where their counts differ. CI uploads them beside `MEASURED`. */
const CACHEGRIND_OUT = path.join(ROOT, "data/speed-gate-cachegrind");
const cachegrindOut = (c: Case) => path.join(CACHEGRIND_OUT, `${c.name.replaceAll(" ", "-")}.out`);

/** The share of a case's instructions from which the log lists a function. One that moved by 1%
 * of the case ran more than this in one of the two runs at least, so it is in that run's log. */
const LISTED_SHARE = 0.005;
/** How much of a function's name the log shows. */
const NAME_WIDTH = 120;

/** Log where `c`'s instructions went, by function, in a group that the log's reader opens. The
 * counts are plain digits, for a script to compare two logs. */
function logFunctions(c: Case) {
  console.log(`::group::${c.name} by function, each from ${LISTED_SHARE * 100}% of its instructions`);
  for (const { name, instructions } of functionsFrom(fs.readFileSync(cachegrindOut(c), "utf8"), LISTED_SHARE)) {
    console.log(`${String(instructions).padStart(12)}  ${name.slice(0, NAME_WIDTH)}`);
  }
  console.log("::endgroup::");
}

/** The instructions `native_bench` executes for `c`: the footer read, the plan and one run, which
 * clears every zeroed allocation. mimalloc clears one only if its memory was used before, which
 * hangs on how the smallest allocations lie: that alone moved Q37 from 25 to 53 million. */
function instructions(bench: string, c: Case): number {
  const under = { wrap: [...CACHEGRIND, `--cachegrind-out-file=${cachegrindOut(c)}`], env: COUNTED_ENV };
  const { reports, stderr } = runBench(bench, [c], ["--instructions"], under);
  reports.forEach(answered);
  const refs = /I\s+refs:\s+([\d,]+)/.exec(stderr)?.[1];
  assert(refs !== undefined, `${c.name}: no instruction count from cachegrind: ${stderr.slice(-500)}`);
  return Number(refs.replaceAll(",", ""));
}

const flags = new Set(process.argv.slice(2));
const unknown = [...flags].filter((flag) => flag !== "--update" && flag !== "--instructions");
assert(unknown.length === 0, `unknown arguments ${unknown.join(" ")}: use --instructions, --update`);
const sqlOf = new Map(catalogQueries(ROOT).map((query) => [query.name, query.sql]));
assert(fs.existsSync(FILE), `missing ${FILE}`);
const caseOf = (args: string[], suffix: string) => (query: string) => {
  const sql = sqlOf.get(query);
  assert(sql !== undefined, `${query} is not a supported catalog query`);
  return { name: `${query}${suffix}`, sql, args };
};
const planned = QUERIES.map(caseOf(["--hints", JSON.stringify(HINTS)], ""));
const shared = SHARED_QUERIES.map(caseOf(["--hints", JSON.stringify(SHARED_HINTS), "--memory", `${MEMORY}`], " shared"));
const joinArgs = ["--memory", `${JOIN_MEMORY}`];
const joins = Object.entries(JOINS).map(([name, sql]) => ({ name, sql, args: joinArgs }));
const CASES = [...planned, ...shared, ...joins];

const rust = path.join(ROOT, "rust");
if (process.env.NATIVE_BENCH === undefined) {
  const features = ["--features", "native,alloc-track-native"];
  // Unstripped, so cachegrind's output names the engine's functions: the code is the same.
  const env = { ...process.env, CARGO_PROFILE_RELEASE_STRIP: "false" };
  execFileSync("cargo", ["build", "--release", "-p", "wcol", ...features, "--bin", "native_bench"], { cwd: rust, stdio: "inherit", env });
}
const bench = process.env.NATIVE_BENCH ?? path.join(process.env.CARGO_TARGET_DIR ?? path.join(rust, "target"), "release/native_bench");

const started = performance.now();
const reports = [planned, shared, joins].flatMap((cases) => runBench(bench, cases, ["--runs", "1"]).reports);
const measured: Measured = Object.fromEntries(reports.map((report) => [report.name, counters(report)]));
const names = CASES.map((c) => c.name);
assert(names.every((name) => name in measured), `native_bench did not answer every query of ${names.join(", ")}`);
const countersMs = performance.now() - started;
if (flags.has("--instructions")) {
  fs.rmSync(CACHEGRIND_OUT, { recursive: true, force: true });
  fs.mkdirSync(CACHEGRIND_OUT, { recursive: true });
  for (const c of CASES) {
    const at = performance.now();
    measured[c.name] = { ...measured[c.name], instructions: instructions(bench, c) };
    console.log(`${c.name}: ${measured[c.name]?.instructions?.toLocaleString("en")} instructions (${((performance.now() - at) / 1000).toFixed(1)} s under cachegrind)`);
    logFunctions(c);
  }
}

const baseline: Measured = fs.existsSync(BASELINE) ? JSON.parse(fs.readFileSync(BASELINE, "utf8")) : {};
const kept = (name: string) => (flags.has("--instructions") ? {} : { instructions: baseline[name]?.instructions });
const written = Object.fromEntries(names.map((name) => [name, { ...measured[name], ...kept(name) }]));
fs.mkdirSync(path.dirname(MEASURED), { recursive: true });
fs.writeFileSync(MEASURED, `${JSON.stringify(written, null, 2)}\n`);

const changes = compare(baseline, measured);
const instructionsMeasured = flags.has("--instructions") ? " and instructions" : ", instructions not measured";
console.log(`\nspeed gate: ${CASES.length} queries, ${Object.keys(COUNTERS).length} counters each (${(countersMs / 1000).toFixed(1)} s)${instructionsMeasured}`);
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
