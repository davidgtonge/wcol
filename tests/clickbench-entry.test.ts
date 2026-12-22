/**
 * The dry run's copy of ClickBench's result parser and score (`scripts/clickbench-entry/clickbench.ts`),
 * on logs laid out as ClickBench's driver and cloud-init write them, and the randomized benchmark's
 * `query` (`clickbench/wcol/random`) around a stand-in for native_run.
 */
import { strict as assert } from "node:assert";
import { spawnSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, it } from "node:test";
import { QUERIES, resultFromLog, score, total, type Result } from "../scripts/clickbench-entry/clickbench.ts";

function log(times: (q: number) => string, extra = ""): string {
  const lines = Array.from({ length: QUERIES }, (_, q) => times(q));
  return [
    "System name: Engine (Parquet, single)",
    "Proprietary: no",
    "Tuned: no",
    'Tags: ["Rust","embedded","stateless"]',
    "Disk usage before: 100",
    "bench: startup: 'SELECT COUNT(*) FROM hits' took 0.050 s",
    "Load time: 0.004",
    "Startup time: 0.050",
    ...lines,
    "Data size: 14779976446",
    "Concurrent QPS: null",
    "Concurrent error ratio: null",
    extra,
    "System: engine",
  ].join("\n");
}

const result = (fields: Partial<Result>): Result => ({
  ...resultFromLog(log(() => "[0.2,0.1,0.1],"), "m", "2026-12-20"),
  ...fields,
});

describe("ClickBench's result file from a log", () => {
  it("takes the header, the whole seconds of the load, and every query's tries", () => {
    const parsed = resultFromLog(log((q) => (q === 5 ? "[null,null,null]," : `[1.5,0.5,${q / 100}],`)), "c6a.4xlarge", "2026-12-20");
    assert.equal(parsed.system, "Engine (Parquet, single)");
    assert.deepEqual(parsed.tags, ["Rust", "embedded", "stateless"]);
    assert.equal(parsed.load_time, 0);
    assert.equal(parsed.data_size, 14779976446);
    assert.equal(parsed.startup_time, 0.05);
    assert.equal(parsed.concurrent_qps, null);
    assert.equal(parsed.result.length, QUERIES);
    assert.deepEqual(parsed.result[5], [null, null, null]);
    assert.deepEqual(parsed.result[42], [1.5, 0.5, 0.42]);
  });

  it("refuses a run ClickBench would drop", () => {
    assert.throws(() => resultFromLog(log((q) => (q === 0 ? "" : "[1,1,1],")), "m", "d"), /42 queries' times/);
    assert.throws(() => resultFromLog(log(() => "[0.05,0.05,0.05],"), "m", "d"), /no try took over 0.1 s/);
  });
});

describe("ClickBench's score", () => {
  it("is 1 for the fastest system and the geometric mean of 10 ms-shifted ratios for others", () => {
    const fast = result({ system: "fast" });
    const slow = result({ system: "slow", result: fast.result.map(() => [0.2, 0.39, 0.4]) });
    const [one, ratio] = score([fast, slow], "hot");
    assert.equal(one, 1);
    assert.ok(Math.abs(ratio! - 0.4 / 0.11) < 1e-9);
  });

  it("adds the startup time to the cold try, and counts a missing query as twice the slowest, at least 300 s", () => {
    const base = result({ system: "base" });
    const missing = result({ system: "missing", result: base.result.map((tries, q) => (q === 0 ? [null, null, null] : tries)) });
    const [, cold] = score([base, missing], "cold");
    // Every other query ties; Q0's cold time is 600 s against the base's 0.2 + 0.05.
    assert.ok(Math.abs(cold! - Math.exp(Math.log(600.01 / 0.26) / QUERIES)) < 1e-9);
    const hot = total(missing, "hot");
    assert.equal(hot.missing, 1);
    assert.ok(Math.abs(hot.seconds - 0.1 * (QUERIES - 1)) < 1e-9);
  });
});

describe("the randomized benchmark's query", () => {
  /** The script on `sql` with `nativeRun` as its native_run, for `workers` at once if the harness says. */
  const run = (nativeRun: string, sql: string, workers?: string) => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "wcol-random-query-"));
    try {
      fs.copyFileSync("clickbench/wcol/random/query", path.join(dir, "query"));
      fs.writeFileSync(path.join(dir, "native_run"), `#!/bin/bash\n${nativeRun}\n`, { mode: 0o755 });
      const { RANDOM_PARALLEL_QUERIES: _, ...env } = process.env;
      const ran = spawnSync("./query", {
        cwd: dir,
        input: sql,
        encoding: "utf8",
        env: workers === undefined ? env : { ...env, RANDOM_PARALLEL_QUERIES: workers },
      });
      return { ...ran, dir: fs.realpathSync(dir) };
    } finally {
      fs.rmSync(dir, { recursive: true });
    }
  };

  it("gives each process its share, the dates' types, no row cap, and a spill folder beside the data", () => {
    const echo = `printf '%s\\n' "$@" "$(cd "$TMPDIR" && pwd -P)"; echo '12.5 ms, 3 tasks on 2 workers' >&2`;
    const sql = "SELECT 'a  b', \"c\" FROM hits";
    const { status, stdout, stderr, dir } = run(echo, sql, "8");
    assert.equal(status, 0);
    const types = "EventDate=DATE,EventTime=TIMESTAMP_S,ClientEventTime=TIMESTAMP_S,LocalEventTime=TIMESTAMP_S";
    const args = ["hits.parquet", sql, "--share", "8", "--types", types, "--row-cap", "0"];
    assert.deepEqual(stdout.trimEnd().split("\n"), [...args, path.join(dir, "spill")]);
    assert.equal(stderr, "0.0125\n");
    assert.match(run(echo, sql).stdout, /--share\n4\n/);
  });

  it("fails with native_run's own error and status, and no time", () => {
    const { status, stdout, stderr } = run("echo 'no such column' >&2; exit 3", "SELECT x FROM hits");
    assert.deepEqual([status, stdout, stderr], [3, "", "no such column\n"]);
  });
});
