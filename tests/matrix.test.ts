/**
 * The resource matrix's pure parts (docs/matrix.md): its plans, answer checks, records, points
 * and charts, from small inputs. The runner's cgroups and engines are exercised on a Linux box
 * (`npm run matrix:run`), not here.
 */
import { strict as assert } from "node:assert";
import { describe, it } from "node:test";
import { oracleFor } from "../scripts/clickbench-oracle.ts";
import { canonical, parseCsv, parseTsv, verdict } from "../scripts/matrix/answers.ts";
import { byCpu, CHARTS, chartA, chartB } from "../scripts/matrix/charts.ts";
import { envOf, statusOf } from "../scripts/matrix/ci-results.ts";
import { dotMatchesNewline, variantsOf, wcolSpillOf } from "../scripts/matrix/engines.ts";
import { budgetOf, cellsOf, cpuList, cpusFor, memoryOf, queriesOf, rotate, roundsOf, statusOfTries, type Core, type Try } from "../scripts/matrix/plan.ts";
import { parseResult, QUERIES, SCHEMA_VERSION, type Result } from "../scripts/matrix/schema.ts";
import { pointsOf, speedups } from "../scripts/matrix/summary.ts";

const GIB = 2 ** 30;

/** A Ryzen 5 3600: six cores, each with SMT siblings n and n + 6. */
const RYZEN: Core[] = Array.from({ length: 6 }, (_, core) => ({ id: `0:${core}`, cpus: [core, core + 6] }));

function record(over: Partial<Result>): Result {
  return {
    schema: SCHEMA_VERSION,
    run: "box-2026-12-20T00-00",
    source: { kind: "matrix" },
    methodology: { enforcement: "cgroup", timing: "clickbench", tries: 3, cold: "evicted", page_cache: "charged", notes: "test" },
    date: "2026-12-20T00:00:00.000Z",
    host: "box",
    arch: "x86-64",
    cpu_model: "AMD Ryzen 5 3600 6-Core Processor",
    machine_vcpus: 12,
    machine_memory_bytes: 64 * GIB,
    dataset: "hits",
    engine: "wcol",
    engine_version: "abcdef01",
    commit: "abcdef0123456789abcdef0123456789abcdef01",
    flags: "",
    allocated_vcpus: 4,
    physical_cores: 4,
    threads: 4,
    cpuset: "0-3",
    memory_limit_bytes: GIB,
    engine_memory_budget_bytes: 0.75 * GIB,
    query: 0,
    status: "ok",
    why: null,
    correctness: "match",
    cold_ms: 200,
    hot_runs_ms: [100, 90],
    startup_ms: 10,
    peak_rss_bytes: 100 << 20,
    peak_cgroup_memory_bytes: 200 << 20,
    peak_anon_bytes: 100 << 20,
    peak_file_bytes: 100 << 20,
    engine_peak_bytes: null,
    spill_written_bytes: 0,
    spill_read_bytes: null,
    spill_peak_bytes: 0,
    engine_spill_written_bytes: null,
    engine_spill_read_bytes: null,
    engine_spill_runs: null,
    engine_spill_splits: null,
    try_costs: null,
    load_before: [0, 0, 0],
    load_after: [0, 0, 0],
    runner_jobs: 0,
    foreign_cpu_cores: 0,
    disturbed: false,
    ...over,
  };
}

/** All 43 queries of one engine at one configuration, each `hot` ms hot. */
const workload = (over: Partial<Result>, hot: number): Result[] =>
  Array.from({ length: QUERIES }, (_, query) => record({ ...over, query, cold_ms: hot * 2, hot_runs_ms: [hot, hot] }));

describe("matrix plans", () => {
  it("gives distinct physical cores up to the core count, then SMT siblings", () => {
    assert.deepEqual(cpusFor(1, RYZEN), { cpus: [0], physical: 1 });
    assert.deepEqual(cpusFor(4, RYZEN), { cpus: [0, 1, 2, 3], physical: 4 });
    assert.deepEqual(cpusFor(6, RYZEN), { cpus: [0, 1, 2, 3, 4, 5], physical: 6 });
    assert.deepEqual(cpusFor(12, RYZEN), { cpus: [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11], physical: 6 });
    assert.deepEqual(cpusFor(8, RYZEN), { cpus: [0, 1, 2, 3, 6, 7, 8, 9], physical: 4 });
    assert.throws(() => cpusFor(16, RYZEN), /16 vCPUs/);
  });

  it("writes cpusets as ranges", () => {
    assert.equal(cpuList([0, 1, 2, 3]), "0-3");
    assert.equal(cpuList([0, 1, 2, 3, 6, 7, 8, 9]), "0-3,6-9");
    assert.equal(cpuList([5]), "5");
  });

  it("reads memory and gives the engine 3/4 of a hard limit, or all but 1 GiB past 4 GiB", () => {
    assert.equal(memoryOf("256MiB"), 256 << 20);
    assert.equal(memoryOf("0.5GiB"), GIB / 2);
    assert.equal(memoryOf("none"), null);
    assert.throws(() => memoryOf("1G"), /MiB or GiB/);
    assert.equal(budgetOf(GIB), 0.75 * GIB);
    assert.equal(budgetOf(4 * GIB), 3 * GIB);
    assert.equal(budgetOf(8 * GIB), 7 * GIB);
    assert.equal(budgetOf(null), null);
  });

  it("runs a configuration's queries together without a seed", () => {
    const cells = cellsOf("1x1GiB,2x2GiB", "", "");
    const rounds = roundsOf(cells, ["a", "b"], [0, 1], null);
    assert.deepEqual(
      rounds.map((round) => round.map(({ cell, engine, query }) => `${cell.vcpus}${engine}${query}`)),
      [
        ["1a0", "1b0", "1b1", "1a1"],
        ["2a0", "2b0", "2b1", "2a1"],
      ],
    );
  });
  it("runs a query everywhere before the next with a seed, in an order that repeats", () => {
    const cells = cellsOf("1x1GiB,2x2GiB,4x2GiB,6x2GiB", "", "");
    const engines = ["a", "b", "c"];
    const queries = queriesOf("0-42");
    const names = (seed: number) => roundsOf(cells, engines, queries, seed).map((round) => round.map(({ cell, engine, query }) => `${query} ${cell.vcpus}${engine}`));
    const rounds = names(7);
    const all = (query: number) => cells.flatMap((cell) => engines.map((engine) => `${query} ${cell.vcpus}${engine}`)).sort();
    assert.deepEqual(rounds.map((round) => [...round].sort()), queries.map(all));
    assert.deepEqual(rounds, names(7));
    assert.notDeepEqual(rounds, names(8));
    assert.ok(new Set(rounds.map((round) => round.map((step) => step.split(" ")[1]).join())).size > 30, "the order changes from query to query");
    // Each engine comes first in its configuration about as often as the others.
    const first = rounds.flatMap((round) => round.filter((_, at) => at % engines.length === 0).map((step) => step.at(-1)));
    for (const engine of engines) assert.ok(first.filter((one) => one === engine).length > first.length / 5, engine);
  });
  it("rotates engines a place a query", () => {
    assert.deepEqual(rotate(["a", "b", "c"], 0), ["a", "b", "c"]);
    assert.deepEqual(rotate(["a", "b", "c"], 1), ["b", "c", "a"]);
    assert.deepEqual(rotate(["a", "b", "c"], 5), ["c", "a", "b"]);
    assert.deepEqual(queriesOf("0-2,Q8,40"), [0, 1, 2, 8, 40]);
  });

  it("names a query's status from its tries, the cgroup's OOM kill first", () => {
    const ok: Try = { kind: "ok", ms: 1, rows: [] };
    assert.deepEqual(statusOfTries([ok, ok, ok], 0), { status: "ok", why: null });
    assert.equal(statusOfTries([ok, { kind: "timeout", why: "over" }, { kind: "skipped" }], 0).status, "timeout");
    assert.equal(statusOfTries([{ kind: "failed", why: "killed" }], 1).status, "out_of_memory");
    assert.equal(statusOfTries([{ kind: "failed", why: "Code: 241. DB::Exception: MEMORY_LIMIT_EXCEEDED" }], 0).status, "out_of_memory");
    assert.equal(statusOfTries([{ kind: "failed", why: "syntax error" }], 0).status, "execution_failure");
  });
});

describe("matrix answers", () => {
  it("parses DuckDB's CSV and ClickHouse's TSV", () => {
    assert.deepEqual(parseCsv('a,"b,c"\n"x ""y""",null\n'), [
      ["a", "b,c"],
      ['x "y"', "null"],
    ]);
    assert.deepEqual(parseCsv('"two\nlines",1\n'), [["two\nlines", "1"]]);
    assert.deepEqual(parseTsv("a\\tb\t\\N\nc\t1\n"), [
      ["a\tb", "null"],
      ["c", "1"],
    ]);
  });

  it("writes dates, timestamps and floats the reference's way", () => {
    assert.equal(canonical("2013-07-15"), "15901");
    assert.equal(canonical("2013-07-15 00:01:00"), String(Date.UTC(2013, 6, 15, 0, 1) / 1000));
    assert.equal(canonical("1409.15200850000001"), "1409.1520085");
    assert.equal(canonical("2.491364783150886e+18"), "2491364783150886000");
    assert.equal(canonical("hello"), "hello");
  });

  it("checks WCOL exactly and other engines up to ties", () => {
    const sql = "SELECT k, COUNT(*) AS c FROM hits GROUP BY k ORDER BY c DESC LIMIT 3";
    const oracle = oracleFor(sql);
    const expected = [
      ["a", "9"],
      ["b", "5"],
      ["c", "5"],
    ];
    assert.equal(verdict("wcol", sql, oracle, expected, expected), "match");
    assert.equal(verdict("duckdb", sql, oracle, [["a", "9"], ["c", "5"], ["b", "5"]], expected), "match_at_tie");
    // Another row with the key at the LIMIT is as right.
    assert.equal(verdict("clickhouse", sql, oracle, [["a", "9"], ["b", "5"], ["d", "5"]], expected), "match_at_tie");
    assert.equal(verdict("clickhouse", sql, oracle, [["a", "9"], ["b", "5"], ["d", "4"]], expected), "differs");
    assert.equal(verdict("clickhouse", sql, oracle, [["a", "8"], ["b", "5"], ["c", "5"]], expected), "differs");
  });

  it("lets a run of ties cut by an OFFSET hold other rows", () => {
    const sql = "SELECT k, COUNT(*) AS c FROM hits GROUP BY k ORDER BY c DESC LIMIT 3 OFFSET 10";
    const expected = [
      ["a", "27"],
      ["b", "27"],
      ["c", "26"],
    ];
    assert.equal(verdict("duckdb", sql, oracleFor(sql), [["x", "27"], ["a", "27"], ["c", "26"]], expected), "match_at_tie");
  });
});

describe("matrix records", () => {
  it("reads a record once and refuses another shape", () => {
    const line = JSON.stringify(record({}));
    assert.equal(parseResult(line, "t").engine, "wcol");
    assert.throws(() => parseResult(JSON.stringify({ ...record({}), schema: 0 }), "t"), /schema 0/);
    assert.throws(() => parseResult(JSON.stringify({ ...record({}), foreign_cpu_cores: "x" }), "t"), /foreign_cpu_cores/);
    assert.throws(() => parseResult(JSON.stringify(record({ status: "ok", cold_ms: null, hot_runs_ms: [null] })), "t"), /no time/);
  });

  it("reads a version 1 or 2 record with no engine spill counters or try costs", () => {
    const { engine_spill_written_bytes: _w, engine_spill_read_bytes: _r, engine_spill_runs: _n, engine_spill_splits: _s, try_costs: _c, ...old } = record({});
    const read = parseResult(JSON.stringify({ ...old, schema: 1 }), "t");
    assert.equal(read.schema, SCHEMA_VERSION);
    assert.equal(read.engine_spill_splits, null);
    assert.equal(read.try_costs, null);
    const two = parseResult(JSON.stringify({ ...old, engine_spill_written_bytes: 1, engine_spill_read_bytes: 1, engine_spill_runs: 1, engine_spill_splits: 1, schema: 2 }), "t");
    assert.equal(two.engine_spill_splits, 1);
    assert.equal(two.try_costs, null);
  });

  it("runs a grid's cells in the order given, or every count by every limit", () => {
    assert.deepEqual(cellsOf("4x32GiB,6x2GiB,1x256MiB", "4", "none"), [
      { vcpus: 4, limit: 32 * GIB },
      { vcpus: 6, limit: 2 * GIB },
      { vcpus: 1, limit: 256 * 2 ** 20 },
    ]);
    assert.deepEqual(cellsOf(undefined, "2,4", "1GiB,none"), [
      { vcpus: 2, limit: GIB },
      { vcpus: 2, limit: null },
      { vcpus: 4, limit: GIB },
      { vcpus: 4, limit: null },
    ]);
    assert.throws(() => cellsOf("4,1GiB", "4", "none"), /<vCPUs>x<memory>/);
  });

  it("asks DuckDB's regular expressions to let a dot match a newline, as ClickHouse's do", () => {
    const q28 = "SELECT REGEXP_REPLACE(Referer, '^https?://(?:www\\.)?([^/]+)/.*$', '\\1') AS k FROM hits";
    assert.equal(dotMatchesNewline(q28), "SELECT REGEXP_REPLACE(Referer, '(?s)^https?://(?:www\\.)?([^/]+)/.*$', '\\1') AS k FROM hits");
    assert.equal(dotMatchesNewline("SELECT COUNT(*) FROM hits"), "SELECT COUNT(*) FROM hits");
  });

  it("reads WCOL variants: a build's directory, its commit, and its knobs", () => {
    const sha = "9e751a5bc4be49795da03b8fa486146299e61664";
    const [main, lab] = variantsOf(`main=/e/wcol/${"a".repeat(40)};B6=/e/wcol/${sha}:WCOL_LAB_BITS=6:WCOL_LAB_RESERVE=1`);
    assert.deepEqual(main, { run: `/e/wcol/${"a".repeat(40)}/native_run`, commit: "a".repeat(40), bench: null, variant: { label: "main", env: {} } });
    assert.equal(lab?.commit, sha);
    assert.deepEqual(lab?.variant, { label: "B6", env: { WCOL_LAB_BITS: "6", WCOL_LAB_RESERVE: "1" } });
    assert.throws(() => variantsOf("/e/wcol/x"), /label=<dir>/);
  });

  it("takes WCOL's spill counters from native_bench's first run", () => {
    const volume = (runs: number, bytes: number) => ({ runs, records: 0, bytes });
    const spill = { spilled: volume(12, 4096), read: volume(30, 8192), split: 929 };
    const line = JSON.stringify({ status: "ok", runs: [{ pipeline: { reduce: { spill } } }], name: "query" });
    assert.deepEqual(wcolSpillOf(`${line}\n`), { written: 4096, read: 8192, runs: 12, splits: 929 });
    assert.equal(wcolSpillOf(JSON.stringify({ status: "refused", why: "over budget" })), null);
    assert.equal(wcolSpillOf(""), null);
  });

  it("names an imported failure's status from its message", () => {
    assert.equal(statusOf("the tasks' floors and the host's structures are 357216646 bytes, over the host's budget of 201326592"), "planning_refusal");
    assert.equal(statusOf("Error: could not allocate 64 MiB"), "out_of_memory");
    assert.equal(statusOf("segfault"), "execution_failure");
    assert.deepEqual(envOf("2026-12-19T10:00:00.0000000Z   BUDGET_GIB: 12\n"), { BUDGET_GIB: "12" });
  });
});

describe("matrix points", () => {
  it("labels a WCOL variant by its commit and name", () => {
    const sha = "9e751a5bc4be49795da03b8fa486146299e61664";
    const [plain] = pointsOf([record({ engine: "wcol", commit: sha, engine_version: "9e751a5b" })]);
    const [variant] = pointsOf([record({ engine: "wcol", commit: sha, engine_version: "9e751a5b LZ4" })]);
    assert.equal(plain?.label, "WCOL 9e751a5b");
    assert.equal(variant?.label, "WCOL 9e751a5b LZ4");
  });

  it("keeps a rerun's record, not a disturbed one", () => {
    const disturbed = record({ disturbed: true, date: "2026-12-20T01:00:00.000Z", hot_runs_ms: [500, 500] });
    const quiet = record({ date: "2026-12-20T00:30:00.000Z" });
    const [point] = pointsOf([disturbed, quiet]);
    assert.equal(point?.hot_total_ms, 90);
    assert.equal(point?.disturbed, 0);
  });

  it("counts a differing answer as ran, not as right", () => {
    const records = workload({}, 10).map((one) => (one.query === 5 ? { ...one, status: "incorrect_answer" as const, correctness: "differs" as const } : one));
    const [point] = pointsOf(records);
    assert.equal(point?.ran, QUERIES);
    assert.equal(point?.ok, QUERIES - 1);
    assert.equal(point?.complete, true);
  });

  it("gives WCOL's speedup over the whole workload only when both ran it all", () => {
    const wcol = workload({}, 90);
    const duckdb = workload({ engine: "duckdb", engine_version: "v2.0.1", commit: null }, 190);
    const [full] = speedups(pointsOf([...wcol, ...duckdb]), "hot");
    assert.equal(full?.full, true);
    assert.equal(full?.queries, QUERIES);
    assert.ok(Math.abs(full!.geomean - 2) < 1e-9, `${full?.geomean}`);
    const refused = duckdb.map((one) => (one.query === 0 ? { ...one, status: "out_of_memory" as const, hot_runs_ms: [], cold_ms: null } : one));
    const [part] = speedups(pointsOf([...wcol, ...refused]), "hot");
    assert.equal(part?.full, false);
    assert.equal(part?.queries, QUERIES - 1);
  });
});

describe("matrix charts", () => {
  const results = [256, 512, 1024, 2048].flatMap((mib) => {
    const memory = { memory_limit_bytes: mib << 20, engine_memory_budget_bytes: (mib << 20) * 0.75 };
    const wcol = workload(memory, 1000 / mib);
    // DuckDB fails one query at 512 MiB: that point is incomplete.
    const duckdb = workload({ ...memory, engine: "duckdb", engine_version: "v2.0.1", commit: null }, 2000 / mib).map((one) =>
      mib === 512 && one.query === 7 ? { ...one, status: "out_of_memory" as const, cold_ms: null, hot_runs_ms: [] } : one,
    );
    return [...wcol, ...duckdb];
  });

  it("draws the same bytes from the same records", () => {
    const first = CHARTS.map((chart) => chart(pointsOf(results))?.svg);
    const again = CHARTS.map((chart) => chart(pointsOf([...results].reverse()))?.svg);
    assert.deepEqual(again, first);
    assert.ok(first.filter((svg) => svg !== undefined).length >= 4);
  });

  it("never joins a line across an incomplete configuration", () => {
    const svg = chartA(pointsOf(results))!.svg;
    const paths = (engine: string) => [...svg.matchAll(new RegExp(`class="e-${engine} line" d="([^"]+)"`, "g"))].map((match) => match[1]!.split("M").length - 1);
    // WCOL: one line of three segments; DuckDB: only 1 GiB to 2 GiB is joined.
    assert.deepEqual(paths("wcol"), [3]);
    assert.deepEqual(paths("duckdb"), [1]);
    assert.match(svg, /42\/43 ran/);
  });

  // Cores by memory: 1 core at 1 and 2 GiB, 2 cores at 1, 2 and 4, 4 cores at 2, 4 and 8, and
  // 12 vCPUs on 6 cores at 2 and 8.
  const grid = (
    [
      [1, 1, [1, 2]],
      [2, 2, [1, 2, 4]],
      [4, 4, [2, 4, 8]],
      [12, 6, [2, 8]],
    ] as const
  ).flatMap(([vcpus, cores, memories]) =>
    memories.flatMap((gib) => workload({ allocated_vcpus: vcpus, physical_cores: cores, threads: vcpus, memory_limit_bytes: gib * GIB, engine_memory_budget_bytes: 0.75 * gib * GIB }, 1000 / vcpus)),
  );

  it("orders CPU configurations by count, not by name", () => {
    assert.deepEqual(
      byCpu(pointsOf(grid)).map(([cpu]) => cpu),
      ["x86-64 · 1 core", "x86-64 · 2 cores", "x86-64 · 4 cores", "x86-64 · 12 vCPUs on 6 cores (SMT)"],
    );
  });

  it("draws time against CPUs at the three memories measured at the most CPU counts", () => {
    const titles = [...chartB(pointsOf(grid))!.svg.matchAll(/x86-64 · (\d+ GiB) limit/g)].map((match) => match[1]);
    // 2 GiB has four CPU counts; 1, 4 and 8 GiB two each, the larger first on a tie.
    assert.deepEqual([...new Set(titles)], ["2 GiB", "4 GiB", "8 GiB"]);
  });
});
