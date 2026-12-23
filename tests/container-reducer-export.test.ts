/**
 * Parquet exports whose reducers run in containers: `WcolReducer` objects over native reducer
 * processes (`rust/wcol-reducer-server`), each export uploaded by its object and acknowledged
 * with a receipt, as a node reducer's is. The exported rows must match DuckDB's. Needs
 * `cargo build -p wcol-reducer-server`.
 */
import { spawn, type ChildProcess } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { strict as assert } from "node:assert";
import { describe, it } from "node:test";
import { DuckDBInstance } from "@duckdb/node-api";
import { WcolReducer } from "../cloudflare/src/node/reducer-container.ts";
import { installNodeWasm } from "../cloudflare/src/wasm.ts";
import type { ExecutionPlan } from "../src/runtime/coordinator/execution-graph.ts";
import { planJob, readParquetFooter } from "../src/runtime/coordinator/plan-dispatch.ts";
import { runGraph, sinkObjects, type GraphRemote, type ObjectPart, type PreparedTask, type SinkObject } from "../src/runtime/coordinator/run-graph.ts";
import { claimingReadAt, localWork } from "../src/runtime/coordinator/unit-claims.ts";
import { runScanStreamPool } from "../src/runtime/host/run-scan-stream-pool.ts";
import { instantiateCoordinatorWasm, instantiateNodeWasm } from "../src/runtime/host/wasm-node.ts";
import { createMemoryR2SpillBucket, type MemoryR2SpillBucket } from "./helpers/memory-r2-spill-bucket.ts";

const root = path.resolve(path.dirname(new URL(import.meta.url).pathname), "..");
const reducerBin = path.join(root, "rust/target/debug/wcol-reducer-server");
const parquet = path.join(root, "data/hits_subset_500k.parquet");

installNodeWasm(instantiateNodeWasm);

type Graph = Extract<ExecutionPlan, { kind: "graph" }>;

let nextPort = 20_000 + Math.floor(Math.random() * 20_000);

/** A container that runs the native reducer as a local process, reached on its port. */
function nativeContainer(spillDir: string) {
  let child: ChildProcess | undefined;
  let exited = Promise.resolve();
  let base = "";
  return {
    images: { reducer: "reducer" },
    get running() {
      return child !== undefined && child.exitCode === null && child.signalCode === null;
    },
    start() {
      const port = nextPort++;
      base = `http://127.0.0.1:${port}`;
      const started = spawn(reducerBin, [], { env: { ...process.env, PORT: String(port), TMPDIR: spillDir }, stdio: "inherit" });
      exited = new Promise((resolve) => started.once("exit", () => resolve()));
      child = started;
    },
    monitor: () => exited,
    async destroy() {
      child?.kill();
      await exited;
    },
    async setInactivityTimeout() {},
    getTcpPort: () => ({
      fetch(url: string, init?: RequestInit) {
        const { pathname, search } = new URL(url);
        const streaming = init?.body instanceof ReadableStream ? { duplex: "half" } : {};
        return fetch(`${base}${pathname}${search}`, { ...init, ...streaming } as RequestInit);
      },
    }),
  };
}

/** A container reducer object: its container, alarm and `waitUntil`, with `OUTPUT` for exports. */
function containerReducer(container: ReturnType<typeof nativeContainer>, output: MemoryR2SpillBucket): WcolReducer {
  const state = {
    container,
    storage: { async setAlarm() {}, async deleteAlarm() {} },
    waitUntil() {},
  };
  return new WcolReducer(state as unknown as DurableObjectState, { OUTPUT: output } as unknown as ConstructorParameters<typeof WcolReducer>[1]);
}

type ReadAt = (offset: number, length: number) => Promise<Uint8Array>;

function hitsReader(fd: number): ReadAt {
  return async (offset, length) => {
    const out = new Uint8Array(length);
    fs.readSync(fd, out, 0, length, offset);
    return out;
  };
}

/** `sql`'s Parquet export over the hits subset, by two hash reducers. */
async function exportGraph(sql: string, readAt: ReadAt): Promise<Graph> {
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
async function exportWithContainers(sql: string, output: MemoryR2SpillBucket, spillRoot: string): Promise<ObjectPart[]> {
  const fd = fs.openSync(parquet, "r");
  const readAt = hitsReader(fd);
  try {
    const node = await instantiateNodeWasm();
    const graph = await exportGraph(sql, readAt);
    const nextUnit = localWork(graph.tasks);
    const ready = new Map<number, { promise: Promise<PreparedTask>; resolve: (r: PreparedTask) => void }>();
    const reducerFor = (taskId: number) => {
      let entry = ready.get(taskId);
      if (!entry) {
        let resolve!: (r: PreparedTask) => void;
        const promise = new Promise<PreparedTask>((done) => (resolve = done));
        entry = { promise, resolve };
        ready.set(taskId, entry);
      }
      return entry;
    };
    const containers: GraphRemote = {
      prepareTask: async (task, expectedScans, out) => {
        if (out.kind !== "export") throw new Error("every reducer of a Parquet export exports");
        const reducer = containerReducer(nativeContainer(path.join(spillRoot, String(task.taskId))), output);
        const attempt = { jobId: "job", executionAttempt: 1, step: undefined };
        const handle = await reducer.prepareReducer({
          ...attempt,
          deployId: "",
          heartbeatMs: 60_000,
          taskId: task.taskId,
          slot: task.slot,
          program: task.program,
          sources: [],
          expectedScans,
          output: {
            kind: "parquet",
            objectKey: `_jobs/job/a1/t${out.taskId}.parquet`,
            outputBucket: "",
            layout: graph.output?.layout ?? "single_file",
            exportProgram: out.program,
          },
        });
        const receipt = new Response(handle.body).text().then((text) => (JSON.parse(text) as { objects: SinkObject[] }).objects);
        receipt.catch(() => undefined);
        const prepared: PreparedTask = {
          invokedSlots: handle.invokedSlots,
          accept: async (scanIndex, stream) => {
            await reducer.acceptScanEdge({ ...attempt, scanTaskId: -1, scanIndex, partition: 0, stream });
          },
          completeInput: (scanIndex) => reducer.completeScan({ ...attempt, scanIndex }),
          seal: async () => {
            await reducer.sealReducer(attempt);
            return { kind: "objects", objects: await receipt };
          },
          abort: (error) => reducer.abortHashAttempt({ ...attempt, error: String(error) }),
          // A failed container fails its receipt, which the seal awaits.
          failure: Promise.resolve(null),
        };
        reducerFor(task.taskId).resolve(prepared);
        return prepared;
      },
      runScan: async (task, scanIndex, out) => {
        if (out.kind !== "edges") throw new Error("a hash scan sends edges");
        const destinations = out.destinations;
        const opened: number[] = [];
        const edges: Promise<void>[] = [];
        const ran = await runScanStreamPool({
          wasm: node,
          program: task.program,
          partitionCount: Math.max(...destinations.map((d) => d.partition)) + 1,
          readAt: claimingReadAt((_source, offset, length) => readAt(Number(offset), length), () => nextUnit(task.taskId)),
          onPartitionStream: (partition, body) => {
            const dest = destinations.find((d) => d.partition === partition)!;
            opened.push(partition);
            edges.push(reducerFor(dest.taskId).promise.then((reducer) => reducer.accept(scanIndex, body)));
          },
        });
        await Promise.all(edges);
        return { kind: "edges", openedPartitions: opened, sentBytes: ran.profile.outputBytes, invokedSlots: [task.slot] };
      },
    };
    return sinkObjects(await runGraph({ plan: graph, remote: containers }));
  } finally {
    fs.closeSync(fd);
  }
}

describe("container reducer exports", { skip: (!fs.existsSync(reducerBin) && "build wcol-reducer-server first") || (!fs.existsSync(parquet) && "hits subset missing") }, () => {
  it("upload each reducer's groups as a Parquet part, as node reducers do", { timeout: 120_000 }, async () => {
    const output = createMemoryR2SpillBucket();
    const spillRoot = fs.mkdtempSync(path.join(os.tmpdir(), "wcol-container-export-"));
    try {
      const sql = "SELECT UserID, COUNT(*) AS c FROM hits GROUP BY UserID";
      const parts = await exportWithContainers(sql, output, spillRoot);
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
      fs.rmSync(spillRoot, { recursive: true, force: true });
    }
  });

  it("answer an abort with the reducer's own failure, before and after its output says it broke", { timeout: 60_000 }, async () => {
    const spillRoot = fs.mkdtempSync(path.join(os.tmpdir(), "wcol-container-failure-"));
    const fd = fs.openSync(parquet, "r");
    try {
      const graph = await exportGraph("SELECT UserID, COUNT(*) AS c FROM hits GROUP BY UserID", hitsReader(fd));
      const reducers = new Set(graph.edges.filter((edge) => edge.partition !== undefined).map((edge) => edge.to));
      const task = graph.tasks.find((one) => reducers.has(one.id))!;
      const expectedScans = graph.edges.filter((edge) => edge.to === task.id).length;
      const attempt = { jobId: "job", executionAttempt: 1, step: undefined };
      for (const readFirst of [false, true]) {
        const container = nativeContainer(spillRoot);
        const reducer = containerReducer(container, createMemoryR2SpillBucket());
        const handle = await reducer.prepareReducer({
          ...attempt,
          deployId: "",
          heartbeatMs: 60_000,
          taskId: task.id,
          slot: task.slot,
          program: task.program,
          sources: [],
          expectedScans,
        });
        const garbage = new Blob([new Uint8Array(4096).fill(7)]).stream() as ReadableStream<Uint8Array>;
        // The reducer may fail while the edge is still being sent, or after.
        await reducer.acceptScanEdge({ ...attempt, scanTaskId: -1, scanIndex: 0, partition: 0, stream: garbage }).catch(() => undefined);
        const running = async () => (await (await container.getTcpPort().fetch("http://reducer/status")).text()).startsWith("running");
        while (await running()) await new Promise((resolve) => setTimeout(resolve, 10));
        if (readFirst) await assert.rejects(new Response(handle.body).arrayBuffer(), /container reducer: /);
        const failure = await reducer.abortHashAttempt({ ...attempt, error: "a scan's edge broke" });
        assert.match(failure?.error ?? "", /^container reducer: task 0: /);
        assert.equal(failure?.errorClass, "bug");
      }
    } finally {
      fs.closeSync(fd);
      fs.rmSync(spillRoot, { recursive: true, force: true });
    }
  });
});
