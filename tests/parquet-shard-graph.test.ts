import { strict as assert } from "node:assert";
import { describe, it } from "node:test";
import {
  hashShardedParquetExport,
  localExportProgram,
  partitionParquetWriterTasks,
  rangeSortParquetExport,
} from "../src/runtime/coordinator/parquet-shard-graph.ts";
import type { GraphPlan } from "../src/runtime/coordinator/job-replay.ts";

describe("parquet shard graph helpers", () => {
  it("finds the colocated shard export program of a hash reducer", () => {
    const plan: GraphPlan = {
      kind: "graph",
      tasks: [
        { id: 0, slot: 0, program: new Uint8Array([0xff, 0, 0, 0, 1, 16]), requestCount: 0, fetchedBytes: 0 },
        { id: 1, slot: 1, program: new Uint8Array([0xff, 1, 0, 0, 0, 17, 0, 0, 0, 0]), requestCount: 0, fetchedBytes: 0 },
      ],
      edges: [{ from: 0, to: 1, transport: "colocated" }],
      rootTaskId: 1,
      rootOutput: "parquet",
      finalizer: { kind: "none" },
      resultColumns: new Uint8Array(),
    };
    assert.ok(localExportProgram(plan, 0));
    assert.ok(hashShardedParquetExport(plan, [0]));
    // A single-producer finalizer merges its input: it is not a streaming shard export.
    const merging = { ...plan, tasks: [plan.tasks[0]!, { ...plan.tasks[1]!, program: new Uint8Array([0xff, 1, 0, 0, 0, 15, 1, 0, 0, 0]) }] };
    assert.equal(localExportProgram(merging, 0), undefined);
    // The v2 host's shard export is a finaliser whose input streams; one that merges is not.
    const v2 = (input: number) => ({
      ...plan,
      tasks: [plan.tasks[0]!, { ...plan.tasks[1]!, program: new Uint8Array([0xff, 1, 0, 0, 0, 20, 1, 0, 0, 0, input]) }],
    });
    assert.ok(localExportProgram(v2(1), 0));
    assert.ok(hashShardedParquetExport(v2(1), [0]));
    assert.equal(localExportProgram(v2(0), 0), undefined);
  });

  it("detects range-sort partition writers", () => {
    const worker = new Uint8Array([0xff, 1, 0, 0, 0, 13, 1, 0, 0, 0, 1, 0, 0, 0, 0, 1, 4, 0, 0, 0, 0]);
    const plan: GraphPlan = {
      kind: "graph",
      tasks: [
        { id: 0, slot: 0, program: new Uint8Array([0xff, 0, 0, 0, 1, 12]), requestCount: 0, fetchedBytes: 0 },
        { id: 1, slot: 1, program: worker, requestCount: 0, fetchedBytes: 0 },
        { id: 2, slot: 2, program: worker, requestCount: 0, fetchedBytes: 0 },
      ],
      edges: [
        { from: 0, to: 1, transport: "do_rpc_wcs", partition: 0 },
        { from: 0, to: 2, transport: "do_rpc_wcs", partition: 1 },
      ],
      rootTaskId: 1,
      rootOutput: "parquet",
      finalizer: { kind: "concat_parquet", partitionOrder: [1, 2] },
      resultColumns: new Uint8Array(),
    };
    assert.ok(rangeSortParquetExport(plan));
  });

  it("detects range-sort workers that take a port per scan", () => {
    // Two scans, so each worker's coordinator program declares 2 producers.
    const worker = new Uint8Array([0xff, 1, 0, 0, 0, 13, 2, 0, 0, 0, 1, 0, 0, 0, 0, 1, 4, 0, 0, 0, 0]);
    const scan = new Uint8Array([0xff, 0, 0, 0, 1, 12]);
    const plan: GraphPlan = {
      kind: "graph",
      tasks: [
        { id: 0, slot: 0, program: scan, requestCount: 0, fetchedBytes: 0 },
        { id: 1, slot: 1, program: scan, requestCount: 0, fetchedBytes: 0 },
        { id: 2, slot: 2, program: worker, requestCount: 0, fetchedBytes: 0 },
        { id: 3, slot: 3, program: worker, requestCount: 0, fetchedBytes: 0 },
      ],
      edges: [0, 1].flatMap((from) => [
        { from, to: 2, transport: "do_rpc_wcs" as const, partition: 0 },
        { from, to: 3, transport: "do_rpc_wcs" as const, partition: 1 },
      ]),
      rootTaskId: 2,
      rootOutput: "parquet",
      finalizer: { kind: "concat_parquet", partitionOrder: [2, 3] },
      resultColumns: new Uint8Array(),
    };
    assert.deepEqual(partitionParquetWriterTasks(plan), [2, 3]);
    assert.ok(rangeSortParquetExport(plan));
    // The v2 host's range workers are v2 finalisers.
    const v2Worker = worker.slice();
    v2Worker[5] = 20;
    const v2Tasks = plan.tasks.map((task) => (task.id >= 2 ? { ...task, program: v2Worker } : task));
    assert.deepEqual(partitionParquetWriterTasks({ ...plan, tasks: v2Tasks }), [2, 3]);
    // A worker that sends on is not a writer, and rows are not a Parquet export.
    const sendsOn = { ...plan, edges: [...plan.edges, { from: 3, to: 9, transport: "colocated" as const }] };
    assert.deepEqual(partitionParquetWriterTasks(sendsOn), []);
    assert.equal(rangeSortParquetExport({ ...plan, rootOutput: "rows" }), false);
  });
});
