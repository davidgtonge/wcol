/** Real programs and streams for the stream pool's tests: a query's tasks, from the planner. */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import type { TestContext } from "node:test";
import { DuckDBInstance } from "@duckdb/node-api";
import type { ExecutionTask } from "../../src/runtime/coordinator/execution-graph.ts";
import { planJob, readParquetFooter, resultJson } from "../../src/runtime/coordinator/plan-dispatch.ts";
import { claimingReadAt } from "../../src/runtime/coordinator/unit-claims.ts";
import { OUTPUT_SLOTS, portKiB } from "../../src/runtime/host/port-budget.ts";
import { createStreamPool, type SourceReadAt, type StreamPool } from "../../src/runtime/host/stream-pool.ts";
import { instantiateCoordinatorWasm, slotWasm } from "../../src/runtime/host/wasm-node.ts";
import { chunksOf, fileRangeReader } from "./streams.ts";

export type PlannedTasks = {
  readonly scans: readonly ExecutionTask[];
  readonly root: ExecutionTask;
  readonly readAt: SourceReadAt;
  /** The rows the root task's output holds. */
  rowsOf(output: Uint8Array): unknown[][];
};

/**
 * `sql`'s tasks over a table `t` of its own: `columns` of the row number `i`, for `scans` row
 * groups of `scanRows` rows (for DuckDB, a multiple of 2,048), each read by one scan.
 */
export async function planTasks(
  t: TestContext,
  query: { columns: string; scans: number; scanRows: number; sql: string; hashReducers?: number },
): Promise<PlannedTasks> {
  const file = path.join(os.tmpdir(), `wcol-planned-tasks-${process.pid}-${Math.random().toString(36).slice(2)}.parquet`);
  t.after(() => fs.rmSync(file, { force: true }));
  const rows = query.scans * query.scanRows;
  const duck = await (await DuckDBInstance.create(":memory:")).connect();
  await duck.run(
    `COPY (SELECT ${query.columns} FROM range(${rows}) t(i)) TO '${file.replaceAll("'", "''")}' (FORMAT PARQUET, ROW_GROUP_SIZE ${query.scanRows})`,
  );
  const read = fileRangeReader(file);
  const coordinator = await instantiateCoordinatorWasm();
  const fileSize = fs.statSync(file).size;
  const planned = planJob(coordinator, {
    body: JSON.stringify({
      sources: { t: { key: "http://example.invalid/t.parquet" } },
      sql: query.sql,
      output: { format: "json", rowCap: rows },
    }),
    footers: [{ fileSize, footer: await readParquetFooter(read, fileSize) }],
    maxNodes: query.scans,
    minBytesPerNode: 1,
    hashReducers: query.hashReducers,
  });
  if (planned.kind !== "json" || planned.graph.kind !== "graph") throw new Error("the query did not plan a graph");
  const graph = planned.graph;
  const root = graph.tasks.find((task) => task.id === graph.rootTaskId);
  const scans = graph.tasks.filter((task) => !graph.edges.some((edge) => edge.to === task.id));
  if (!root || scans.length !== query.scans) throw new Error(`planned ${scans.length} scans, not ${query.scans}`);
  return {
    scans,
    root,
    readAt: (_source, offset, length) => read(offset, length),
    rowsOf: (output) => (JSON.parse(resultJson(coordinator, graph, output, planned.rowCap)) as { rows: unknown[][] }).rows,
  };
}

/** A pool running `task`, a scan its own units only, whatever other scans have left. */
export async function openTask(
  task: ExecutionTask,
  ports: { inputs: number; outputs: number },
  readAt: SourceReadAt,
  yieldToEventLoop?: () => Promise<void>,
): Promise<StreamPool> {
  const units = [...(task.work?.ownUnits ?? [])];
  return createStreamPool({
    ...ports,
    inputSize: 64,
    outputSize: portKiB(OUTPUT_SLOTS, ports.outputs),
    wasm: await slotWasm(task.slot),
    graph: { program: task.program },
    readAt: claimingReadAt(readAt, () => units.shift() ?? null),
    yieldToEventLoop,
  });
}

/** Each scan's stream to the root, a chunk a slot, as its pool sent it. */
export async function scanStreams(planned: PlannedTasks): Promise<Uint8Array[][]> {
  const streams: Uint8Array[][] = [];
  for (const scan of planned.scans) {
    const pool = await openTask(scan, { inputs: 0, outputs: 1 }, planned.readAt);
    streams.push(await chunksOf(pool.outputStreams[0]!));
    await pool.close();
  }
  return streams;
}
