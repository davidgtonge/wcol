/**
 * Every ClickBench query of the ladder on hits_subset_500k, through the shared job flow and the
 * in-process host, checked against DuckDB by the ladder's own oracle (`scripts/clickbench-oracle.ts`).
 */
import fs from "node:fs";
import path from "node:path";
import { strict as assert } from "node:assert";
import { describe, it } from "node:test";
import { planJob, readParquetFooter } from "../src/runtime/coordinator/plan-dispatch.ts";
import { runJob } from "../src/runtime/coordinator/job-flow.ts";
import { runLocalGraph } from "./helpers/in-process.ts";
import { instantiateCoordinatorWasm } from "../src/runtime/host/wasm-node.ts";
import { expectedSql, oracleFor, rowsMatch } from "../scripts/clickbench-oracle.ts";
import { asText, localDuckDb } from "../scripts/harness.ts";

const parquet = path.join(process.cwd(), "data/hits_subset_500k.parquet");
/** As the ladder's: past every answer here, so none is cut short. */
const ROW_CAP = 100_000;

type Query = { label: string; sql: string };

function loadQueries(): Query[] {
  const tsv = fs.readFileSync(path.join(process.cwd(), "scripts/clickbench-queries.tsv"), "utf8");
  return tsv
    .split("\n")
    .filter((line) => line.includes("\t"))
    .map((line) => {
      const [label, sql] = line.split("\t");
      return { label: label!, sql: sql!.trim().replace(/;$/, "") };
    });
}

async function runSuite(options: {
  maxNodes: number;
  hashReducers: number;
  minBytesPerNode?: number;
  requireMultiplex: boolean;
  groupSpill?: boolean;
  /** The answer's input budget; the runner's default when absent. */
  finalizerInputBytes?: number;
}) {
  assert.ok(fs.existsSync(parquet), `missing ${parquet}`);
  const queries = loadQueries();
  const coordinator = await instantiateCoordinatorWasm();
  const size = fs.statSync(parquet).size;
  const readAt = async (offset: number, length: number) => {
    const fh = await fs.promises.open(parquet, "r");
    try {
      const out = new Uint8Array(length);
      await fh.read(out, 0, length, offset);
      return out;
    } finally {
      await fh.close();
    }
  };
  const footer = await readParquetFooter(readAt, size);
  const duckRows = await localDuckDb(parquet);

  const unsupported: string[] = [];
  const failures: string[] = [];
  const multiplexed: string[] = [];
  let ran = 0;
  for (const { label, sql } of queries) {
    // Too many groups for a JSON answer once reducers send them: the ladder exports these.
    if (options.requireMultiplex && JSON_TOO_LARGE.has(label)) continue;
    const request = {
      body: JSON.stringify({
        sources: { hits: { key: "http://example.invalid/hits.parquet" } },
        sql,
        output: { format: "json", rowCap: ROW_CAP },
        ...(options.groupSpill ? { groupSpill: true } : {}),
      }),
      footers: [{ fileSize: size, footer }],
      maxNodes: options.maxNodes,
      minBytesPerNode: options.minBytesPerNode,
      hashReducers: options.hashReducers,
    };
    let planned: ReturnType<typeof planJob>;
    try {
      planned = planJob(coordinator, request);
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      if (/unsupported|unexpected token/i.test(message)) {
        unsupported.push(label);
        continue;
      }
      failures.push(`${label} plan: ${message}`);
      continue;
    }
    if (planned.kind !== "json") {
      failures.push(`${label} planned ${planned.kind}`);
      continue;
    }
    try {
      const graph = planned.graph;
      if (graph.kind === "graph" && graph.edges.some((edge) => edge.partition !== undefined)) {
        const parts = graph.edges.filter((edge) => edge.partition !== undefined);
        const scans = new Set(parts.map((edge) => edge.from)).size;
        const reducers = new Set(parts.map((edge) => edge.partition)).size;
        const wantScans = ONE_ROW_GROUP.has(label) ? 1 : 2;
        if (options.requireMultiplex && (scans < wantScans || reducers < 2)) {
          failures.push(`${label} hash exchange is ${scans} scan(s) × ${reducers} reducer(s)`);
        } else multiplexed.push(`${label} ${scans}×${reducers}`);
      }
      // A late job's graph picks the rows by id; its read-back, planned next, reads them in that order.
      const answer = await runJob(
        coordinator,
        planned,
        {
          run: (plan) => runLocalGraph(plan, readAt, { finalizerInputBytes: options.finalizerInputBytes }),
          keep: () => Promise.reject(new Error(`${label}: ClickBench writes no step table`)),
          planNext: (steps) => {
            const next = planJob(coordinator, request, steps);
            if (next.kind !== "json") throw new Error(`${label}: planned ${next.kind}`);
            return next;
          },
        },
        Number.MAX_SAFE_INTEGER,
      );
      if (answer.kind !== "json") throw new Error(`${label}: answered ${answer.kind}`);
      const json = answer.text;
      const parsed = JSON.parse(json) as { rows?: unknown[][]; truncated?: boolean };
      const ours = asText(parsed.rows ?? []);
      const oracle = oracleFor(sql);
      ran++;
      if (parsed.truncated || !rowsMatch(ours, await duckRows(expectedSql(oracle, ours)), oracle)) {
        failures.push(`${label} rows ${ours.length}${parsed.truncated ? " (truncated)" : ""} do not match DuckDB`);
      }
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      failures.push(`${label}: ${message}`);
    }
  }
  return { unsupported, failures, ran, multiplexed };
}

/**
 * `CounterID = 62` matches one row group of this subset, and row-group pruning reads only that
 * one: one unit is one scan, however many nodes are allowed.
 */
const ONE_ROW_GROUP = new Set(["Q36", "Q37", "Q38", "Q39", "Q40", "Q41", "Q42"]);

/** Unbounded GROUP BYs whose exchanged groups pass the JSON answer cap (exports in the ladder). */
const JSON_TOO_LARGE = new Set(["S7", "S10"]);

/**
 * With one scan the root takes its partial groups before any LIMIT cuts them: Q18, Q32, Q33,
 * Q34 and S10 send it 8–26 MiB, past the default 8 MiB. Raised, as the browser raises it to its
 * memory, every answer here is checked; the guard itself is `finalizer-input-guard.test.ts`'s.
 */
const ONE_SCAN_INPUT_BYTES = 64 * 1024 * 1024;

describe("clickbench on the local ABI host", { concurrency: 1 }, () => {
  it("runs every planner-supported query against hits_subset_500k", async () => {
    const { unsupported, failures, ran } = await runSuite({
      maxNodes: 1,
      hashReducers: 1,
      requireMultiplex: false,
      finalizerInputBytes: ONE_SCAN_INPUT_BYTES,
    });
    assert.deepEqual(unsupported, []);
    assert.ok(ran >= 50, `ran ${ran}`);
    assert.deepEqual(failures, []);
  });

  it("runs them through a 2×2 hash exchange when the group key can be partitioned", async () => {
    const { unsupported, failures, ran, multiplexed } = await runSuite({
      maxNodes: 2,
      minBytesPerNode: 1,
      hashReducers: 2,
      requireMultiplex: true,
      groupSpill: true,
    });
    assert.deepEqual(unsupported, []);
    assert.ok(ran >= 50, `ran ${ran}`);
    assert.ok(multiplexed.length >= 8, `only ${multiplexed.length} queries multiplexed: ${multiplexed.join(", ")}`);
    assert.deepEqual(failures, []);
  });
});
