import assert from "node:assert/strict";
import { describe, it, type TestContext } from "node:test";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { DuckDBInstance } from "@duckdb/node-api";
import { planJob, readParquetFooter } from "../src/runtime/coordinator/plan-dispatch.ts";
import { COORDINATOR_SLOT, type ExecutionPlan } from "../src/runtime/execution-graph.ts";
import { bySlot, runGraph, type GraphRemote, type PreparedTask } from "../src/runtime/coordinator/run-graph.ts";
import { localWork } from "../src/runtime/coordinator/unit-claims.ts";
import { WcolError } from "../src/runtime/error-class.ts";
import { createInProcessRemote } from "../src/runtime/coordinator/in-process.ts";
import type { WcolStreamWasm } from "../src/runtime/host/wasm-stream.ts";
import { instantiateNodeWasm, instantiateCoordinatorWasm, slotWasm } from "../src/runtime/host/wasm-node.ts";
import { runLocalGraph } from "./helpers/in-process.ts";
import { fileRangeReader } from "./helpers/streams.ts";

function graphOf(planned: ReturnType<typeof planJob>): Extract<ExecutionPlan, { kind: "graph" }> {
  const graph = planned.kind === "json" ? planned.graph : undefined;
  if (graph?.kind !== "graph") throw new Error("bad plan");
  return graph;
}

/**
 * A hash plan of `COUNT(*) GROUP BY k` over the `k` that `table.select` gives, written to a
 * Parquet file that lasts as long as `t`; `hints` go in the job's body.
 */
async function countByKey(
  t: TestContext,
  table: { select: string; rowGroupSize?: number },
  host: { maxNodes: number; batchRows: number; minBytesPerNode?: number },
  hints: { groupSpill?: boolean; targetGroupBytes?: number } = {},
) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "wcol-abort-"));
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }));
  const parquet = path.join(dir, "t.parquet");
  const duck = await (await DuckDBInstance.create(":memory:")).connect();
  const rowGroups = table.rowGroupSize === undefined ? "" : `, ROW_GROUP_SIZE ${table.rowGroupSize}`;
  await duck.run(`COPY (${table.select}) TO '${parquet.replaceAll("'", "''")}' (FORMAT PARQUET${rowGroups})`);
  const readAt = fileRangeReader(parquet);
  const coordinator = await instantiateCoordinatorWasm();
  const size = fs.statSync(parquet).size;
  const planned = planJob(coordinator, {
    body: JSON.stringify({
      sources: { t: { key: "http://example.invalid/t.parquet" } },
      sql: "SELECT k, COUNT(*) AS c FROM t GROUP BY k",
      output: { format: "json" },
      hashReducers: 2,
      ...hints,
    }),
    footers: [{ fileSize: size, footer: await readParquetFooter(readAt, size) }],
    hashReducers: 2,
    ...host,
  });
  return { coordinator, graph: graphOf(planned), readAt };
}

/** The in-process host for `graph`, reading `readAt`. */
function inProcess(graph: Extract<ExecutionPlan, { kind: "graph" }>, readAt: (offset: number, length: number) => Promise<Uint8Array>) {
  return createInProcessRemote({
    instance: slotWasm,
    readAt: (_source, offset, length) => readAt(offset, length),
    nextUnit: localWork(graph.tasks),
  });
}

/** The coordinator module, except that its first output take throws `error`. */
function failingFinalizerWasm(wasm: WcolStreamWasm, error: Error): WcolStreamWasm {
  return {
    ...wasm,
    wcs_sp_out_ptr: () => {
      throw error;
    },
  };
}

describe("hash job failure propagation", () => {
  it("scan failure aborts finalizer (no hang)", { timeout: 30_000 }, async (t) => {
    const { graph, readAt } = await countByKey(t, { select: "SELECT 1 AS k FROM range(256)" }, { maxNodes: 1, batchRows: 128 });

    const local = inProcess(graph, readAt);
    await assert.rejects(
      () =>
        runGraph({
          plan: graph,
          remote: {
            ...local,
            runScan: async () => {
              throw new Error("scan failed");
            },
          },
        }),
      /scan failed/,
    );
  });

  it("a task whose pool cannot open fails, and refuses its edges and seal with that failure", async (t) => {
    const { graph, readAt } = await countByKey(t, { select: "SELECT 1 AS k FROM range(256)" }, { maxNodes: 1, batchRows: 128 });
    const task = { taskId: 1, slot: 1, kind: "reducer" as const, program: new Uint8Array([1, 2, 3]) };
    const prepared = await inProcess(graph, readAt).prepareTask(task, 2, { kind: "sink" });
    const stream = new ReadableStream<Uint8Array>();
    const accepted = await prepared.accept(0, stream).then(() => undefined, (error: unknown) => error);
    const failed = await prepared.failure;
    assert.ok(failed, "the task failed");
    assert.equal(accepted, failed.error);
    await assert.rejects(prepared.completeInput(1), failed.error as Error);
    await assert.rejects(prepared.seal(), failed.error as Error);
  });

  it("finalizer failure aborts remote scans and surfaces its own error", { timeout: 30_000 }, async (t) => {
    // Cloudflare shape: aborting a reducer does not reach the scan DOs, so a scan
    // stays in flight until the coordinator aborts it. Before, the job waited for
    // the stall watchdog and reported "stalled" instead of the finalizer error.
    const { graph, readAt } = await countByKey(t, { select: "SELECT 1 AS k FROM range(256)" }, { maxNodes: 1, batchRows: 128 });

    const scanAborts = new Map<number, () => void>();
    const abortedTasks: number[] = [];
    await assert.rejects(
      () =>
        runGraph({
          plan: graph,
          // The finalizer runs here; the reducers and scans are remote ones that never finish.
          remote: bySlot(inProcess(graph, readAt), {
            prepareTask: async (task, _inputs, output) => {
              if (output.kind === "stream") {
                output.attach(
                  new ReadableStream<Uint8Array>({
                    start(controller) {
                      setTimeout(() => controller.error(new Error("reducer egress lost")), 20);
                    },
                  }),
                );
              }
              return {
                invokedSlots: [task.slot],
                accept: async () => undefined,
                completeInput: async () => undefined,
                seal: async () => null,
                abort: async () => undefined,
                failure: Promise.resolve(null),
              };
            },
            runScan: (task) =>
              new Promise((_resolve, reject) => {
                scanAborts.set(task.taskId, () => reject(new Error("scan aborted")));
              }),
            abortTask: async (task) => {
              abortedTasks.push(task.taskId);
              scanAborts.get(task.taskId)?.();
            },
          }),
        }),
      /reducer egress lost/,
    );
    assert.ok(scanAborts.size > 0, "scans were started");
    assert.deepEqual(
      [...scanAborts.keys()].filter((id) => !abortedTasks.includes(id)),
      [],
      "every in-flight scan was aborted",
    );
  });

  it("finalizer failure aborts reducers (no hang)", { timeout: 60_000 }, async (t) => {
    const { coordinator, graph, readAt } = await countByKey(
      t,
      { select: "SELECT printf('user-%d', i) AS k FROM range(4096) t(i)" },
      { maxNodes: 1, batchRows: 512 },
      { groupSpill: true, targetGroupBytes: 32 * 1024 },
    );

    await assert.rejects(
      () =>
        runLocalGraph(graph, readAt, {
          taskPipeBytes: 64 * 1024,
          instance: async (slot) =>
            slot === COORDINATOR_SLOT ? failingFinalizerWasm(coordinator, new Error("finalizer failed")) : instantiateNodeWasm(),
        }),
      /finalizer failed/,
    );
  });

  it("a fatal producer failure cancels the other scan streams", { timeout: 60_000 }, async (t) => {
    const { graph, readAt } = await countByKey(
      t,
      { select: "SELECT i::BIGINT AS k FROM range(4096) t(i)", rowGroupSize: 2048 },
      { maxNodes: 2, batchRows: 256, minBytesPerNode: 1 },
    );
    const scans = new Set(
      graph.edges.filter((edge) => edge.partition !== undefined).map((edge) => edge.from),
    );
    assert.ok(scans.size >= 2, `expected at least two scans, got ${scans.size}`);

    const fatal = new WcolError(
      "bad_input",
      "wcs: dictionary_entry_too_large (scope=0 column=0 index=0 encoded=80 max=64)",
    );
    const aborted: unknown[] = [];
    let streamCancelled = false;
    let releaseScan1: (error: unknown) => void = () => undefined;
    const scan1Gate = new Promise<never>((_resolve, reject) => {
      releaseScan1 = reject;
    });
    let markAttached: () => void = () => undefined;
    const attached = new Promise<void>((resolve) => {
      markAttached = resolve;
    });
    const handles: PreparedTask[] = [];
    // Scans may start before reducers are prepared: wait for the first one.
    let firstHandleReady: () => void = () => undefined;
    const firstHandle = new Promise<void>((resolve) => {
      firstHandleReady = resolve;
    });
    const local = inProcess(graph, readAt);
    const remote: GraphRemote = {
      ...local,
      prepareTask: async (task, inputs, output) => {
        const handle = await local.prepareTask(task, inputs, output);
        if (task.slot === COORDINATOR_SLOT) return handle;
        const reducer: PreparedTask = {
          ...handle,
          abort: async (error) => {
            aborted.push(error);
            releaseScan1(error);
            await handle.abort(error);
          },
        };
        handles.push(reducer);
        firstHandleReady();
        return reducer;
      },
      runScan: async (task, scanIndex) => {
        if (scanIndex === 0) {
          await attached;
          throw fatal;
        }
        const stream = new ReadableStream<Uint8Array>({
          start(controller) {
            controller.enqueue(new Uint8Array([1, 2, 3, 4]));
          },
          cancel() {
            streamCancelled = true;
          },
        });
        await firstHandle;
        await handles[0]!.accept(scanIndex, stream);
        markAttached();
        await scan1Gate;
        return { kind: "edges", openedPartitions: [], sentBytes: 0, invokedSlots: [task.slot] };
      },
    };

    await assert.rejects(
      () => runGraph({ plan: graph, remote, maxActiveScans: 2 }),
      /wcs: dictionary_entry_too_large/,
    );
    assert.ok(aborted.length >= 2, `reducers aborted ${aborted.length}`);
    for (const error of aborted) {
      assert.match(error instanceof Error ? error.message : String(error), /dictionary_entry_too_large/);
    }
    assert.equal(streamCancelled, true);
  });
});
