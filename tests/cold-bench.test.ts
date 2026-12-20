/**
 * The cold bench's results (`scripts/cold-bench/cold.ts`): tries joined from the driver's and the
 * wrapper's files, the three cold times kept apart, scores, wins and the cache check.
 */
import { strict as assert } from "node:assert";
import { describe, it } from "node:test";
import { QUERIES, type Result } from "../scripts/clickbench-entry/clickbench.ts";
import { cacheAtStart, parseTries, scores, splitTotals, sum, summary, timeFor, wins, type Split, type Startup, type System } from "../scripts/cold-bench/cold.ts";

const result = (name: string, times: (query: number) => [number, number, number], startup: number): Result => ({
  system: `${name} (Parquet, single)`,
  date: "2026-12-20",
  machine: "m",
  cluster_size: 1,
  proprietary: "no",
  hardware: "cpu",
  tuned: "no",
  tags: [],
  load_time: 0,
  data_size: 14779976446,
  concurrent_qps: null,
  concurrent_error_ratio: null,
  startup_time: startup,
  result: Array.from({ length: QUERIES }, (_, query) => times(query)),
});

/** `actual` within a nanosecond of `expected`. */
const near = (actual: number | null | undefined, expected: number) => assert.ok(actual != null && Math.abs(actual - expected) < 1e-9, `${actual} is not ${expected}`);

const startup = (name: string, server: boolean): Startup[] =>
  (["process", "cold", "warm"] as const).map((kind) => ({ system: name, server, kind, wall_s: [0.01, 0.02, 0.03], engine_s: [null, null, null], median_wall_s: 0.02 }));

/** A system whose every query's tries took `times`, each `./query` `overhead` seconds longer, with
 * `cached` bytes in the page cache as a cold try started and the whole file as a hot one did. */
function system(name: string, times: [number, number, number], start: number, server: boolean, overhead = 0.005, cached = 0): System {
  const tries = Array.from({ length: QUERIES }, (_, query) =>
    times.map((engine, at) => ({ query, at: at + 1, engine, wall: engine + overhead, cached: at === 0 ? cached : 14779976446, exit: 0 })),
  ).flat();
  return { name, result: result(name, () => times, start), tries, startup: startup(name, server) };
}

describe("the cold bench's tries", () => {
  it("joins the driver's time of each try with the wrapper's wall time and page cache, in order", () => {
    const tries = parseTries("1,1,0.250\n1,2,0.100\n1,3,null\n", "0,100.000000,100.400000,0\n14779976446,101.0,101.2,0\n14779976446,102.0,102.1,1\n");
    assert.deepEqual(
      tries.map(({ query, at, engine, cached, exit }) => ({ query, at, engine, cached, exit })),
      [
        { query: 0, at: 1, engine: 0.25, cached: 0, exit: 0 },
        { query: 0, at: 2, engine: 0.1, cached: 14779976446, exit: 0 },
        { query: 0, at: 3, engine: null, cached: 14779976446, exit: 1 },
      ],
    );
    near(tries[0].wall, 0.4);
    assert.throws(() => parseTries("1,1,0.2\n1,2,0.1\n", "0,1,2,0\n"), /2 tries in result.csv, 1 in tries.csv/);
  });
});

describe("the three cold times", () => {
  const wcol = system("wcol", [0.2, 0.1, 0.12], 0.06, false);
  const clickhouse = system("clickhouse-parquet", [0.1, 0.05, 0.05], 1, true);

  it("keeps the engine's time, ClickBench's (startup added) and end to end (a server's start added once) apart", () => {
    assert.equal(timeFor(wcol, 3, "coldEngine"), 0.2);
    near(timeFor(wcol, 3, "cold"), 0.26);
    // A process a query counts its start inside ./query's wall time: nothing is added.
    near(timeFor(wcol, 3, "coldEndToEnd"), 0.205);
    // A server started before the try: its startup time is added to the client's wall time.
    near(timeFor(clickhouse, 3, "coldEndToEnd"), 1.105);
    assert.equal(timeFor(wcol, 3, "hot"), 0.1);
    assert.ok(Math.abs(sum(wcol, "coldEndToEnd").seconds - 0.205 * QUERIES) < 1e-6);
  });

  it("scores end-to-end cold times as ClickBench scores its cold runs, a start counted once", () => {
    const [ours, theirs] = scores([wcol, clickhouse]);
    assert.equal(ours.coldEndToEnd, 1);
    near(theirs.coldEndToEnd, 1.115 / 0.215);
    // ClickBench's own cold score adds each system's startup to its engine time.
    assert.equal(ours.cold, 1);
    near(theirs.cold, 1.11 / 0.27);
    // Without the startup, the engines' own cold times alone.
    near(ours.coldEngine, 0.21 / 0.11);
    assert.equal(theirs.coldEngine, 1);
    assert.equal(theirs.hot, 1);
  });

  it("counts the queries each system is fastest at, a tie for each", () => {
    const tied = system("duckdb-parquet", [0.1, 0.1, 0.2], 0.2, false);
    assert.deepEqual(wins([wcol, clickhouse, tied], "hot"), [0, QUERIES, 0]);
    assert.deepEqual(wins([wcol, tied], "hot"), [QUERIES, QUERIES]);
    assert.deepEqual(wins([wcol, clickhouse], "coldEndToEnd"), [QUERIES, 0]);
  });
});

describe("the cache check", () => {
  it("reports the most of the file cached as a cold try started, and the least as a hot one did", () => {
    assert.deepEqual(cacheAtStart(system("wcol", [0.2, 0.1, 0.1], 0.06, false, 0.005, 4096)), { coldMax: 4096, hotMin: 14779976446 });
  });
});

describe("WCOL's split cold runs", () => {
  it("sums the first runs, their footer and planning, and the faster later run, of queries that ran three", () => {
    const run = (ms: number, footer: number) => ({ ms, cpu_ms: ms, split_ms: { footer, plan: 1 } });
    const split: Split[] = [
      { name: "Q0", status: "ok", runs: [run(30, 25), run(2, 0), run(1, 0)], process_wall_ms: 40 },
      { name: "Q1", status: "ok", runs: [run(100, 20), run(50, 0), run(60, 0)], process_wall_ms: 120 },
      { name: "Q2", status: "run failed", why: "x", process_wall_ms: 5 },
    ];
    assert.deepEqual(splitTotals(split), { cold: 130, footer: 45, plan: 2, hot: 51, ran: 2 });
  });
});

describe("the summary", () => {
  it("has every section, and a row for every query", () => {
    const markdown = summary({
      title: "x86-64",
      machine: [["CPU", "AMD EPYC 7763"]],
      versions: [["WCOL", "abc"]],
      systems: [system("wcol", [0.2, 0.1, 0.1], 0.06, false), system("clickhouse-parquet", [0.1, 0.05, 0.05], 1, true)],
      settings: { wcol: "4 workers" },
      split: [],
      answers: [{ name: "Q0", status: "match" }],
    });
    for (const heading of ["Scores and totals", "Startup", "Were the cold runs cold?", "Each query, seconds", "Answers", "Machine and versions"]) {
      assert.ok(markdown.includes(`### ${heading}`), heading);
    }
    assert.ok(markdown.includes("| Q42 |"));
    assert.ok(markdown.includes("1 of 1 WCOL answers"));
  });
});
