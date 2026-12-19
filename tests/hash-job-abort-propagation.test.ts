import assert from "node:assert/strict";
import { describe, it } from "node:test";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { DuckDBInstance } from "@duckdb/node-api";
import { planJob, readParquetFooter } from "../src/runtime/coordinator/plan-dispatch.ts";
import { COORDINATOR_SLOT, type ExecutionPlan } from "../src/runtime/coordinator/execution-graph.ts";
import { NO_FAILURE, bySlot, runGraph, type GraphRemote, type PreparedTask } from "../src/runtime/coordinator/run-graph.ts";
import { localWork } from "../src/runtime/coordinator/unit-claims.ts";
import { WcolError } from "../src/runtime/error-class.ts";
import { createInProcessRemote } from "../src/runtime/host/in-process.ts";
import type { WcolStreamWasm } from "../src/runtime/host/wasm-stream.ts";
import { instantiateNodeWasm, instantiateCoordinatorWasm, slotWasm } from "../src/runtime/host/wasm-node.ts";
import { runLocalGraph } from "./helpers/in-process.ts";

function graphOf(planned: ReturnType<typeof planJob>): Extract<ExecutionPlan, { kind: "graph" }> {
  const graph = planned.kind === "json" ? planned.graph : undefined;
  if (graph?.kind !== "graph") throw new Error("bad plan");
  return graph;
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
    const parquet = path.join(os.tmpdir(), `wcol-abort-scan-${process.pid}.parquet`);
    t.after(() => fs.rmSync(parquet, { force: true }));
    const duck = await (await DuckDBInstance.create(":memory:")).connect();
    await duck.run(
      `COPY (SELECT 1 AS k FROM range(256)) TO '${parquet.replaceAll("'", "''")}' (FORMAT PARQUET)`,
    );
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
    const coordinator = await instantiateCoordinatorWasm();
    const size = fs.statSync(parquet).size;
    const footer = await readParquetFooter(readAt, size);
    const planned = planJob(coordinator, {
      body: JSON.stringify({
        sources: { t: { key: "http://example.invalid/t.parquet" } },
        sql: "SELECT k, COUNT(*) AS c FROM t GROUP BY k",
        output: { format: "json" },
        hashReducers: 2,
      }),
      footers: [{ fileSize: size, footer }],
      maxNodes: 1,
      batchRows: 128,
      hashReducers: 2,
    });
    const graph = graphOf(planned);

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

  it("finalizer failure aborts remote scans and surfaces its own error", { timeout: 30_000 }, async (t) => {
    // Cloudflare shape: aborting a reducer does not reach the scan DOs, so a scan
    // stays in flight until the coordinator aborts it. Before, the job waited for
    // the stall watchdog and reported "stalled" instead of the finalizer error.
    const parquet = path.join(os.tmpdir(), `wcol-abort-remote-scan-${process.pid}.parquet`);
    t.after(() => fs.rmSync(parquet, { force: true }));
    const duck = await (await DuckDBInstance.create(":memory:")).connect();
    await duck.run(
      `COPY (SELECT 1 AS k FROM range(256)) TO '${parquet.replaceAll("'", "''")}' (FORMAT PARQUET)`,
    );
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
    const coordinator = await instantiateCoordinatorWasm();
    const size = fs.statSync(parquet).size;
    const footer = await readParquetFooter(readAt, size);
    const planned = planJob(coordinator, {
      body: JSON.stringify({
        sources: { t: { key: "http://example.invalid/t.parquet" } },
        sql: "SELECT k, COUNT(*) AS c FROM t GROUP BY k",
        output: { format: "json" },
        hashReducers: 2,
      }),
      footers: [{ fileSize: size, footer }],
      maxNodes: 1,
      batchRows: 128,
      hashReducers: 2,
    });
    const graph = graphOf(planned);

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
                failure: NO_FAILURE,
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
    const parquet = path.join(os.tmpdir(), `wcol-abort-finalizer-${process.pid}.parquet`);
    t.after(() => fs.rmSync(parquet, { force: true }));
    const duck = await (await DuckDBInstance.create(":memory:")).connect();
    await duck.run(
      `COPY (SELECT printf('user-%d', i) AS k FROM range(4096) t(i)) TO '${parquet.replaceAll("'", "''")}' (FORMAT PARQUET)`,
    );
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
    const coordinator = await instantiateCoordinatorWasm();
    const size = fs.statSync(parquet).size;
    const footer = await readParquetFooter(readAt, size);
    const planned = planJob(coordinator, {
      body: JSON.stringify({
        sources: { t: { key: "http://example.invalid/t.parquet" } },
        sql: "SELECT k, COUNT(*) AS c FROM t GROUP BY k",
        output: { format: "json" },
        hashReducers: 2,
        groupSpill: true,
        targetGroupBytes: 32 * 1024,
      }),
      footers: [{ fileSize: size, footer }],
      maxNodes: 1,
      batchRows: 512,
      hashReducers: 2,
    });
    const graph = graphOf(planned);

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
    const parquet = path.join(os.tmpdir(), `wcol-abort-fatal-${process.pid}.parquet`);
    t.after(() => fs.rmSync(parquet, { force: true }));
    const duck = await (await DuckDBInstance.create(":memory:")).connect();
    await duck.run(
      `COPY (SELECT i::BIGINT AS k FROM range(4096) t(i)) TO '${parquet.replaceAll("'", "''")}' (FORMAT PARQUET, ROW_GROUP_SIZE 2048)`,
    );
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
    const coordinator = await instantiateCoordinatorWasm();
    const size = fs.statSync(parquet).size;
    const footer = await readParquetFooter(readAt, size);
    const planned = planJob(coordinator, {
      body: JSON.stringify({
        sources: { t: { key: "http://example.invalid/t.parquet" } },
        sql: "SELECT k, COUNT(*) AS c FROM t GROUP BY k",
        output: { format: "json" },
        hashReducers: 2,
      }),
      footers: [{ fileSize: size, footer }],
      maxNodes: 2,
      batchRows: 256,
      minBytesPerNode: 1,
      hashReducers: 2,
    });
    const graph = graphOf(planned);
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
