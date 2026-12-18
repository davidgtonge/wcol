/**
 * Real node Wasm on the in-process host, 2 scans × 2 hash reducers, every row in one partition.
 * A scan ends every port's stream with an End frame (`docs/scan-task.md`), so the partition
 * with no rows still opens its edges, and its reducer finishes with no groups. A scan that
 * never opens an edge is reported with completeInput, which the reducer sees as an absent
 * producer.
 */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { strict as assert } from "node:assert";
import { describe, it } from "node:test";
import { DuckDBInstance } from "@duckdb/node-api";
import { isHashReducer } from "../src/runtime/coordinator/execution-graph.ts";
import { rootBytes, runGraph, type PreparedTask } from "../src/runtime/coordinator/run-graph.ts";
import { planJob, readParquetFooter, resultJson } from "../src/runtime/coordinator/plan-dispatch.ts";
import { localWork } from "../src/runtime/coordinator/unit-claims.ts";
import { createInProcessRemote } from "../src/runtime/host/in-process.ts";
import { instantiateCoordinatorWasm, slotWasm } from "../src/runtime/host/wasm-node.ts";
import { fileRangeReader } from "./helpers/streams.ts";

const parquet = path.join(os.tmpdir(), `wcol-direct-rpc-${process.pid}.parquet`);

const readFileAt = fileRangeReader(parquet);

describe("real wasm direct RPC hash exchange", () => {
  it("runs 2×2 with a partition that gets no rows and rejects a late edge", async (t) => {
    t.after(() => fs.rmSync(parquet, { force: true }));
    const duck = await (await DuckDBInstance.create(":memory:")).connect();
    await duck.run(
      `COPY (SELECT 7 AS k FROM range(4096)) TO '${parquet.replaceAll("'", "''")}' (FORMAT PARQUET, ROW_GROUP_SIZE 2048)`,
    );
    const expected = await duck.runAndReadAll(
      `SELECT k, COUNT(*) AS c FROM '${parquet.replaceAll("'", "''")}' GROUP BY k ORDER BY k`,
    );
    const expectedRows = (expected.getRows() as unknown[][]).map((row) =>
      row.map((value) => (value === null ? null : String(value))),
    );

    const coordinator = await instantiateCoordinatorWasm();
    const size = fs.statSync(parquet).size;
    const footer = await readParquetFooter(readFileAt, size);
    const planned = planJob(coordinator, {
      body: JSON.stringify({
        sources: { t: { key: "http://example.invalid/t.parquet" } },
        sql: "SELECT k, COUNT(*) AS c FROM t GROUP BY k ORDER BY k",
        output: { format: "json" },
        hashReducers: 2,
      }),
      footers: [{ fileSize: size, footer }],
      maxNodes: 2,
      batchRows: 128,
      minBytesPerNode: 1,
      hashReducers: 2,
    });
    assert.equal(planned.kind, "json");
    if (planned.kind !== "json" || planned.graph.kind !== "graph") {
      throw new Error("hash query did not plan a graph");
    }
    const plan = planned.graph;
    const partitioned = plan.edges.filter((edge) => edge.partition !== undefined);
    const scanIds = [...new Set(partitioned.map((edge) => edge.from))];
    assert.equal(scanIds.length, 2, `expected 2 scans, got ${scanIds.join(",")}`);
    assert.equal(new Set(partitioned.map((edge) => edge.partition)).size, 2);

    const local = createInProcessRemote({
      instance: slotWasm,
      readAt: (_source, offset, length) => readFileAt(offset, length),
      nextUnit: localWork(plan.tasks),
    });
    const handles = new Map<number, PreparedTask>();
    const opened: number[] = [];
    const result = await runGraph({
      plan,
      remote: {
        ...local,
        prepareTask: async (task, inputs, output) => {
          const handle = await local.prepareTask(task, inputs, output);
          handles.set(task.taskId, handle);
          return handle;
        },
        runScan: async (task, scanIndex, output, open) => {
          const ran = await local.runScan(task, scanIndex, output, open);
          if (ran.kind === "edges") opened.push(...ran.openedPartitions);
          return ran;
        },
      },
    });
    const rows = rootBytes(plan, result);
    assert.ok(rows.byteLength > 0, "finalizer produced no rows");
    assert.ok(opened.length > 0, "no partition was opened");
    const json = JSON.parse(resultJson(coordinator, plan, rows, planned.rowCap)) as {
      rows?: unknown[][];
    };
    const ours = (json.rows ?? []).map((row) =>
      row.map((value) => (value === null ? null : String(value))),
    );
    assert.deepEqual(ours, expectedRows);
    const reducer = plan.tasks.find((task) => isHashReducer(task.program));
    const sealed = reducer && handles.get(reducer.id);
    assert.ok(sealed, "a reducer was prepared");
    await assert.rejects(sealed.accept(0, new ReadableStream({ start(c) { c.close(); } })), /after seal/);
  });
});
