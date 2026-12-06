/**
 * ClickBench on the v2 host natively, against DuckDB (`docs/native-host.md` stage 0).
 *
 *   npm run bench:native -- [file.parquet]      (default data/hits_subset_500k.parquet)
 *
 * Env: `RUNS` (3), `NODES` (scans to plan, 1), `ONLY` (`Q1,Q2`), `ORACLE_MEMORY` (DuckDB's
 * memory_limit, 4GB), `HINTS` (planner hints added to each job's body, as JSON, such as
 * `{"hashReducers":4,"targetGroupBytes":268435456}`).
 *
 * `native_bench` plans each supported ClickBench query with `"host":"v2"` and runs it
 * through `run_native` with the file in memory, on one thread. Each answer is checked against
 * DuckDB under the ladder's oracle rules first, and only an answer that matches is timed.
 * DuckDB then runs the query itself with one thread and the memory cap, reading the same
 * file (from the page cache after its first run). Refused queries are listed with the v2
 * host's reason. The report goes to `data/native-bench/`.
 */
import { execFileSync, spawnSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { clickbenchQueries } from "./clickbench-catalog.ts";
import { duckSql, oracleFor, rowsMatch } from "./clickbench-oracle.ts";
import { asText, assert, localDuckDb, ROOT } from "./harness.ts";

type Run = {
  ms: number;
  peak_bytes: number;
  spilled_bytes: number;
  tasks: number;
  split_ms: Record<string, number>;
};

type Reported =
  | { name: string; status: "ok"; plan_ms: number; runs: Run[]; answer: { rows: unknown[][]; truncated?: boolean } }
  | { name: string; status: "refused" | "plan failed" | "run failed"; why: string };

type Outcome =
  | { name: string; status: "refused" | "plan failed" | "run failed"; why: string }
  | { name: string; status: "wrong"; why: string }
  | { name: string; status: "ok"; v2: Run; v2Runs: number[]; duckdbRuns: number[] };

/** A DuckDB run on full hits once took the machine: anything near its size needs the user's OK. */
const MAX_FILE_BYTES = 1 << 30;

const file = path.resolve(ROOT, process.argv[2] ?? "data/hits_subset_500k.parquet");
const runs = Number(process.env.RUNS ?? 3);
const nodes = Number(process.env.NODES ?? 1);
const only = new Set((process.env.ONLY ?? "").split(",").filter((name) => name.length > 0));
const hints = process.env.HINTS ? (JSON.parse(process.env.HINTS) as Record<string, unknown>) : {};
assert(fs.existsSync(file), `missing ${file}`);
assert(fs.statSync(file).size <= MAX_FILE_BYTES, `${file} is over 1 GiB: ask before running DuckDB on it`);
assert(runs > 0 && nodes > 0, "RUNS and NODES must be positive");

const queries = clickbenchQueries(ROOT).filter((query) => only.size === 0 || only.has(query.name));
assert(queries.length > 0, "no queries selected");

const rust = path.join(ROOT, "rust");
const features = ["--features", "native,alloc-track-native"];
execFileSync("cargo", ["build", "--release", "-p", "wcol", ...features, "--bin", "native_bench"], { cwd: rust, stdio: "inherit" });
const target = process.env.CARGO_TARGET_DIR ?? path.join(rust, "target");
const bench = spawnSync(path.join(target, "release/native_bench"), [file, "--runs", String(runs), "--nodes", String(nodes), "--hints", JSON.stringify(hints)], {
  input: queries.map((query) => JSON.stringify(query)).join("\n"),
  maxBuffer: 256 << 20,
  encoding: "utf8",
});
assert(bench.status === 0, `native_bench exited ${bench.status}: ${bench.stderr}`);
const reported = bench.stdout
  .trim()
  .split("\n")
  .map((line) => JSON.parse(line) as Reported);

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
  const expected = await duck(oracle.sql);
  const ours = asText(query.answer.rows);
  if (query.answer.truncated || !rowsMatch(ours, expected, oracle)) {
    const why = query.answer.truncated ? "answer truncated" : `${JSON.stringify(ours).slice(0, 300)} vs DuckDB ${JSON.stringify(expected).slice(0, 300)}`;
    outcomes.push({ name: query.name, status: "wrong", why });
    continue;
  }
  const duckdbRuns: number[] = [];
  for (let run = 0; run < runs; run++) {
    const started = performance.now();
    await duck(duckSql(sql));
    duckdbRuns.push(performance.now() - started);
  }
  const fastest = query.runs.reduce((best, run) => (run.ms < best.ms ? run : best));
  outcomes.push({ name: query.name, status: "ok", v2: fastest, v2Runs: query.runs.map((run) => run.ms), duckdbRuns });
}

const fixed = (ms: number) => (ms < 10 ? ms.toFixed(2) : ms.toFixed(0));
const mib = (bytes: number) => (bytes / (1 << 20)).toFixed(1);
const hinted = Object.keys(hints).length > 0 ? `, hints ${JSON.stringify(hints)}` : "";
console.log(`\n${path.basename(file)}: ${runs} runs, ${nodes} scan(s), one thread${hinted}; fastest run shown`);
console.log("query  v2 ms  duckdb ms  v2/duckdb  peak MiB  spilled MiB  tasks  split ms");
for (const outcome of outcomes) {
  if (outcome.status !== "ok") {
    console.log(`${outcome.name.padEnd(5)}  ${outcome.status}: ${outcome.why}`);
    continue;
  }
  const duckdb = Math.min(...outcome.duckdbRuns);
  const split = Object.entries(outcome.v2.split_ms)
    .sort(([, a], [, b]) => b - a)
    .map(([name, ms]) => `${name} ${fixed(ms)}`)
    .join(", ");
  console.log(
    [
      outcome.name.padEnd(5),
      fixed(outcome.v2.ms).padStart(6),
      fixed(duckdb).padStart(9),
      (outcome.v2.ms / duckdb).toFixed(2).padStart(9),
      mib(outcome.v2.peak_bytes).padStart(8),
      mib(outcome.v2.spilled_bytes).padStart(11),
      String(outcome.v2.tasks).padStart(5),
      ` ${split}`,
    ].join("  "),
  );
}
const count = (status: Outcome["status"]) => outcomes.filter((outcome) => outcome.status === status).length;
console.log(
  `\n${count("ok")} matched and timed, ${count("wrong")} wrong, ${count("refused")} refused, ` +
    `${count("plan failed") + count("run failed")} failed, of ${outcomes.length}`,
);

const out = path.join(ROOT, "data/native-bench");
fs.mkdirSync(out, { recursive: true });
const report = path.join(out, `${path.basename(file, ".parquet")}-${new Date().toISOString().replaceAll(":", "-")}.json`);
fs.writeFileSync(report, JSON.stringify({ file, runs, nodes, hints, outcomes }, null, 2));
console.log(`report: ${report}`);
