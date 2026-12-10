import { strict as assert } from "node:assert";
import { describe, it } from "node:test";
import {
  hashShardedParquetExport,
  localExportProgram,
  partitionParquetWriterTasks,
  rangeSortParquetExport,
} from "../src/runtime/coordinator/parquet-shard-graph.ts";
import type { GraphPlan } from "../src/runtime/coordinator/job-replay.ts";

/** A finaliser program of one producer, whose input is `input` (1: one reducer's groups, streamed). */
const exporting = (input: number) => new Uint8Array([0xff, 1, 0, 0, 0, 20, 1, 0, 0, 0, input]);
/** A finaliser of `producers` streams: a range-sort worker when it takes partitions. */
const worker = (producers: number) => new Uint8Array([0xff, 1, 0, 0, 0, 20, producers, 0, 0, 0, 0]);
const scan = new Uint8Array([0xff, 1, 0, 0, 0, 19]);

describe("parquet shard graph helpers", () => {
  it("finds the colocated shard export program of a hash reducer", () => {
    const plan: GraphPlan = {
      kind: "graph",
      tasks: [
        { id: 0, slot: 0, program: new Uint8Array([0xff, 1, 0, 0, 0, 18]), requestCount: 0, fetchedBytes: 0 },
        { id: 1, slot: 1, program: exporting(1), requestCount: 0, fetchedBytes: 0 },
      ],
      edges: [{ from: 0, to: 1, transport: "colocated" }],
      rootTaskId: 1,
      rootOutput: "parquet",
      finalizer: { kind: "none" },
      resultColumns: new Uint8Array(),
    };
    assert.ok(localExportProgram(plan, 0));
    assert.ok(hashShardedParquetExport(plan, [0]));
    // A finaliser that merges its input is not a streaming shard export.
    const merging = { ...plan, tasks: [plan.tasks[0]!, { ...plan.tasks[1]!, program: exporting(0) }] };
    assert.equal(localExportProgram(merging, 0), undefined);
  });

  it("detects range-sort partition writers", () => {
    const plan: GraphPlan = {
      kind: "graph",
      tasks: [
        { id: 0, slot: 0, program: scan, requestCount: 0, fetchedBytes: 0 },
        { id: 1, slot: 1, program: worker(1), requestCount: 0, fetchedBytes: 0 },
        { id: 2, slot: 2, program: worker(1), requestCount: 0, fetchedBytes: 0 },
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
    // Two scans, so each worker's finaliser program declares 2 producers.
    const plan: GraphPlan = {
      kind: "graph",
      tasks: [
        { id: 0, slot: 0, program: scan, requestCount: 0, fetchedBytes: 0 },
        { id: 1, slot: 1, program: scan, requestCount: 0, fetchedBytes: 0 },
        { id: 2, slot: 2, program: worker(2), requestCount: 0, fetchedBytes: 0 },
        { id: 3, slot: 3, program: worker(2), requestCount: 0, fetchedBytes: 0 },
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
    // A worker that sends on is not a writer, and rows are not a Parquet export.
    const sendsOn = { ...plan, edges: [...plan.edges, { from: 3, to: 9, transport: "colocated" as const }] };
    assert.deepEqual(partitionParquetWriterTasks(sendsOn), []);
    assert.equal(rangeSortParquetExport({ ...plan, rootOutput: "rows" }), false);
  });
});
