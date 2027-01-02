/**
 * Parquet exports whose reducers run in containers: `WcolReducer` objects over native reducer
 * processes (`rust/wcol-reducer-server`), each export uploaded by its object and acknowledged
 * with a receipt, as a node reducer's is. The exported rows must match DuckDB's. Needs
 * `cargo build -p wcol-reducer-server`.
 */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { strict as assert } from "node:assert";
import { describe, it } from "node:test";
import { DuckDBInstance } from "@duckdb/node-api";
import { WcolReducer } from "../cloudflare/src/node/reducer-container.ts";
import { installNodeWasm } from "../cloudflare/src/wasm.ts";
import type { ExecutionPlan } from "../src/runtime/execution-graph.ts";
import { planJob, readParquetFooter } from "../src/runtime/coordinator/plan-dispatch.ts";
import { runGraph, sinkObjects, type GraphRemote, type ObjectPart, type PreparedTask } from "../src/runtime/coordinator/run-graph.ts";
import type { ExportObject } from "../src/runtime/host/hive-upload-sink.ts";
import { localWork } from "../src/runtime/coordinator/unit-claims.ts";
import { instantiateCoordinatorWasm, instantiateNodeWasm } from "../src/runtime/host/wasm-node.ts";
import { createEdgeScans } from "./helpers/edge-scans.ts";
import { nativeContainers, reducerBin } from "./helpers/in-process-cluster.ts";
import { createMemoryR2SpillBucket, type MemoryR2SpillBucket } from "./helpers/memory-r2-spill-bucket.ts";
import { fileRangeReader } from "./helpers/streams.ts";

const root = path.resolve(path.dirname(new URL(import.meta.url).pathname), "..");
const parquet = path.join(root, "data/hits_subset_500k.parquet");
const readAt = fileRangeReader(parquet);

installNodeWasm(instantiateNodeWasm);

type Graph = Extract<ExecutionPlan, { kind: "graph" }>;
type Containers = ReturnType<typeof nativeContainers>;
type Container = ReturnType<Containers["container"]>;

/** A container reducer object: its container, storage, alarm and `waitUntil`, with `OUTPUT` for exports. */
function containerReducer(container: Container, output: MemoryR2SpillBucket): WcolReducer {
  const rows = new Map<string, unknown>();
  const state = {
    container,
    storage: {
      get: async (key: string) => rows.get(key),
      put: async (key: string, value: unknown) => void rows.set(key, value),
      async setAlarm() {},
      async deleteAlarm() {},
    },
    waitUntil() {},
  };
  return new WcolReducer(state as unknown as DurableObjectState, { OUTPUT: output } as unknown as ConstructorParameters<typeof WcolReducer>[1]);
}

/** `sql`'s Parquet export over the hits subset, by two hash reducers. */
async function exportGraph(sql: string): Promise<Graph> {
  const size = fs.statSync(parquet).size;
  const planned = planJob(await instantiateCoordinatorWasm(), {
    body: JSON.stringify({
      sources: { hits: { key: "http://example.invalid/hits.parquet" } },
      sql,
      output: { format: "parquet", bucket: "output", prefix: "out/" },
      hashReducers: 2,
    }),
    footers: [{ fileSize: size, footer: await readParquetFooter(readAt, size) }],
    maxNodes: 4,
    minBytesPerNode: 1,
    batchRows: 4096,
    hashReducers: 2,
  });
  if (planned.kind !== "parquet" || planned.graph.kind !== "graph") throw new Error("expected a Parquet graph");
  return planned.graph;
}

/** Run `sql`'s export with each reducer in a container. */
async function exportWithContainers(sql: string, output: MemoryR2SpillBucket, containers: Containers): Promise<ObjectPart[]> {
  const graph = await exportGraph(sql);
  const scans = createEdgeScans({ wasm: await instantiateNodeWasm(), readAt, nextUnit: localWork(graph.tasks) });
  const remote: GraphRemote = {
    prepareTask: async (task, inputs, out) => {
      if (out.kind !== "export") throw new Error("every reducer of a Parquet export exports");
      const reducer = containerReducer(containers.container(), output);
      const attempt = { jobId: "job", executionAttempt: 1, step: undefined };
      const handle = await reducer.prepareTask({
        ...attempt,
        deployId: "",
        heartbeatMs: 60_000,
        taskId: task.taskId,
        slot: task.slot,
        program: task.program,
        sources: [],
        inputs,
        output: {
          kind: "parquet",
          objectKey: `_jobs/job/a1/t${out.taskId}.parquet`,
          outputBucket: "output",
          layout: graph.output?.layout ?? "single_file",
          exportProgram: out.program,
        },
      });
      const receipt = new Response(handle.body).text().then((text) => (JSON.parse(text) as { objects: ExportObject[] }).objects);
      receipt.catch(() => undefined);
      const prepared: PreparedTask = {
        invokedSlots: handle.invokedSlots,
        accept: async (scanIndex, stream) => {
          await reducer.acceptEdge({ ...attempt, scanTaskId: -1, scanIndex, partition: 0, stream });
        },
        completeInput: (scanIndex) => reducer.completeScan({ ...attempt, scanIndex }),
        seal: async () => {
          await reducer.sealInputs(attempt);
          return { kind: "objects", objects: await receipt };
        },
        abort: (error) => reducer.abortAttempt({ ...attempt, error: String(error) }),
        // A failed container fails its receipt, which the seal awaits.
        failure: Promise.resolve(null),
      };
      scans.ready(task.taskId, prepared);
      return prepared;
    },
    runScan: scans.runScan,
  };
  return sinkObjects(await runGraph({ plan: graph, remote }));
}

describe("container reducer exports", { skip: (!fs.existsSync(reducerBin) && "build wcol-reducer-server first") || (!fs.existsSync(parquet) && "hits subset missing") }, () => {
  it("upload each reducer's groups as a Parquet part, as node reducers do", { timeout: 120_000 }, async () => {
    const output = createMemoryR2SpillBucket();
    const spillRoot = fs.mkdtempSync(path.join(os.tmpdir(), "wcol-container-export-"));
    const containers = nativeContainers(spillRoot);
    try {
      const sql = "SELECT UserID, COUNT(*) AS c FROM hits GROUP BY UserID";
      const parts = await exportWithContainers(sql, output, containers);
      assert.equal(parts.length, 2, "one part per reducer");
      const files = parts.map((part) => {
        const bytes = output.objects.get(part.objectKey);
        assert.ok(bytes, `${part.objectKey} was uploaded`);
        assert.equal(bytes.byteLength, part.bytes);
        const file = path.join(spillRoot, `${part.taskId}.parquet`);
        fs.writeFileSync(file, bytes);
        return `'${file}'`;
      });
      const duck = await (await DuckDBInstance.create(":memory:")).connect();
      const ours = `SELECT UserID, c FROM read_parquet([${files.join(", ")}])`;
      const expected = sql.replace("FROM hits", `FROM '${parquet}'`);
      const differing = await duck.runAndReadAll(
        `SELECT count(*) FROM ((${ours} EXCEPT ALL ${expected}) UNION ALL (${expected} EXCEPT ALL ${ours}))`,
      );
      const rows = await duck.runAndReadAll(`SELECT count(*) FROM (${ours})`);
      assert.equal(Number(differing.getRows()[0]![0]), 0, "the exported groups are DuckDB's");
      assert.ok(Number(rows.getRows()[0]![0]) > 0);
    } finally {
      containers.stop();
      fs.rmSync(spillRoot, { recursive: true, force: true });
    }
  });

  it("answer an abort with the reducer's own failure, before and after its output says it broke", { timeout: 60_000 }, async () => {
    const spillRoot = fs.mkdtempSync(path.join(os.tmpdir(), "wcol-container-failure-"));
    const containers = nativeContainers(spillRoot);
    try {
      const graph = await exportGraph("SELECT UserID, COUNT(*) AS c FROM hits GROUP BY UserID");
      const reducers = new Set(graph.edges.filter((edge) => edge.partition !== undefined).map((edge) => edge.to));
      const task = graph.tasks.find((one) => reducers.has(one.id))!;
      const inputs = graph.edges.filter((edge) => edge.to === task.id).length;
      const attempt = { jobId: "job", executionAttempt: 1, step: undefined };
      for (const readFirst of [false, true]) {
        const container = containers.container();
        const reducer = containerReducer(container, createMemoryR2SpillBucket());
        const handle = await reducer.prepareTask({
          ...attempt,
          deployId: "",
          heartbeatMs: 60_000,
          taskId: task.id,
          slot: task.slot,
          program: task.program,
          sources: [],
          inputs,
          output: { kind: "body" },
        });
        const garbage = new Blob([new Uint8Array(4096).fill(7)]).stream() as ReadableStream<Uint8Array>;
        // The reducer may fail while the edge is still being sent, or after.
        await reducer.acceptEdge({ ...attempt, scanTaskId: -1, scanIndex: 0, partition: 0, stream: garbage }).catch(() => undefined);
        const running = async () => (await (await container.getTcpPort().fetch("http://reducer/status")).text()).startsWith("running");
        while (await running()) await new Promise((resolve) => setTimeout(resolve, 10));
        if (readFirst) await assert.rejects(new Response(handle.body).arrayBuffer(), /container reducer: /);
        const failure = await reducer.abortAttempt({ ...attempt, error: "a scan's edge broke" });
        assert.match(failure?.error ?? "", /^container reducer: task 0: /);
        assert.equal(failure?.errorClass, "bug");
      }
    } finally {
      containers.stop();
      fs.rmSync(spillRoot, { recursive: true, force: true });
    }
  });
});
