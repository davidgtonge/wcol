/** CREATE MODEL: its rounds over real nodes in this process, and a node's resident graph alone. */
import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { describe, it, test } from "node:test";
import { setTimeout as sleep } from "node:timers/promises";
import type { ResidentKMeansRoundParams } from "../cloudflare/src/node/types.ts";
import { WcolError } from "../src/runtime/error-class.ts";
import { type BeforeCall, inProcessCluster, installWorkerWasm, jobBucket, parquetOf, SOURCE } from "./helpers/in-process-cluster.ts";

installWorkerWasm();

const NODES = 2;
/** Points spread evenly, so that three clusters take many rounds to settle. */
const dir = fs.mkdtempSync(path.join(os.tmpdir(), "wcol-model-"));
const source = await parquetOf("SELECT (i * 7919) % 1009 AS x, (i * 104729) % 997 AS y FROM range(20000) r(i)", dir);
fs.rmSync(dir, { recursive: true });

/** A model trained on `nodes` nodes, each call of theirs after `before`: its record once it has ended, and what it published. */
async function trained(jobId: string, before: BeforeCall, nodes = NODES, bucket = jobBucket(source)) {
  const jobs = inProcessCluster(bucket, { before });
  const accepted = await jobs.submit({
    jobId,
    sources: { t: { bucket: "output", key: SOURCE } },
    sql: "CREATE MODEL m OPTIONS (model_type='kmeans', num_clusters=3, max_iterations=6) AS SELECT x, y FROM t",
    maxNodes: nodes,
    minBytesPerNode: 1,
  });
  assert.equal(accepted.status, 202, JSON.stringify(accepted.body));
  for (;;) {
    const { state } = await jobs.status(jobId);
    if (state === "completed" || state === "failed") break;
    await sleep(10);
  }
  await jobs.idle();
  const model = bucket.objects.get("_models/m/model.json");
  return { record: await jobs.status(jobId), model: model && (JSON.parse(new TextDecoder().decode(model)) as { centroids: number[] }) };
}

/** The attempt and iteration of a node's round; undefined of any other call. */
const roundOf = ({ method, params }: Parameters<BeforeCall>[0]) =>
  method === "runResidentKMeansRound" ? (params as ResidentKMeansRoundParams) : undefined;

describe("training a model", () => {
  it("commits each round, and a later attempt goes on from the last, to the same model", { timeout: 60_000 }, async () => {
    const whole: number[] = [];
    const once = await trained("once", (call) => void whole.push(roundOf(call)?.iteration ?? 0));
    assert.equal(once.record.state, "completed", JSON.stringify(once.record));
    const last = Math.max(...whole);
    assert.ok(last > 3, `trained in ${last} rounds`);

    const rounds: string[] = [];
    const released: number[] = [];
    let lost = false;
    const resumed = await trained("resumed", (call) => {
      const round = roundOf(call);
      if (round) rounds.push(`${round.executionAttempt}:${round.iteration}`);
      if (call.method === "releaseResidentKMeans") released.push((call.params as ResidentKMeansRoundParams).executionAttempt);
      if (round?.iteration !== 3 || lost) return;
      lost = true;
      throw new WcolError("retryable", "resident node lost");
    });
    assert.equal(resumed.record.state, "completed", JSON.stringify(resumed.record));
    assert.equal(resumed.record.executionAttempt, 2);
    const asked = (attempt: number, from: number, to: number) => Array.from({ length: to - from + 1 }, (_, at) => `${attempt}:${from + at}`);
    assert.deepEqual([...new Set(rounds)], [...asked(1, 1, 3), ...asked(2, 3, last)]);
    assert.deepEqual(released, [1, 1, 2, 2]);
    assert.deepEqual(resumed.record.modelSummary, once.record.modelSummary);
    assert.ok(once.model);
    assert.deepEqual(resumed.model?.centroids, once.model.centroids);
  });

  it("stops the one node of a lost attempt before the next begins", { timeout: 60_000 }, async () => {
    const bucket = jobBucket(source);
    // What a node writes of a session once it has let its rows go.
    const released = () => [...bucket.objects.keys()].filter((key) => key.endsWith("-resident-memory.json"));
    const atLoad: string[][] = [];
    const { record } = await trained(
      "one-node",
      ({ method, params }) => {
        if (method === "loadResidentKMeans") atLoad.push(released());
        // The first attempt loses its node, whose release is lost with it.
        const { executionAttempt } = params as { executionAttempt: number };
        if (executionAttempt === 1 && /^(runResidentKMeansRound|releaseResidentKMeans)$/.test(method)) throw new WcolError("retryable", "resident node lost");
      },
      1,
      bucket,
    );
    assert.deepEqual([record.state, record.executionAttempt], ["completed", 2], JSON.stringify(record));
    assert.deepEqual(atLoad, [[], ["_jobs/one-node/a1/t0-resident-memory.json"]]);
  });

  it("releases its nodes once every call of a failed round has ended, and fails for the round", { timeout: 60_000 }, async () => {
    let asked = 0;
    let active = 0;
    let released = 0;
    const { record, model } = await trained("failed-round", async (call) => {
      if (roundOf(call)) {
        asked += 1;
        if (asked === 1) throw new WcolError("bug", "resident node lost");
        active += 1;
        await sleep(100);
        assert.equal(released, 0, "a node was released while another worked");
        active -= 1;
      }
      if (call.method === "releaseResidentKMeans") {
        assert.equal(active, 0);
        released += 1;
        throw new Error("release unavailable after node loss");
      }
    });
    assert.deepEqual([record.state, record.errorClass, record.error], ["failed", "bug", "resident node lost"]);
    assert.deepEqual([asked, released, model], [NODES, NODES, undefined]);
  });
});

test("runStreamPool retains the planned graph through rounds and releases it explicitly", async () => {
  await residentRun();
});

/** A model's one task, loaded and run for two rounds that give the same partials. */
async function residentRun(): Promise<void> {
  const { readFile } = await import("node:fs/promises");
  const { instantiateNodeWasm, instantiateCoordinatorWasm } = await import(
    "../src/runtime/host/wasm-node.ts"
  );
  const { planJob, readParquetFooter } = await import(
    "../src/runtime/coordinator/plan-dispatch.ts"
  );
  const { runStreamPool } = await import(
    "../src/runtime/host/run-stream-pool.ts"
  );
  const { prepareResidentKMeans } = await import(
    "../src/runtime/host/iterative-wasm.ts"
  );
  const file = new Uint8Array(
    await readFile(new URL("./fixtures/duckdb_nulls.parquet", import.meta.url)),
  );
  const coordinator = await instantiateCoordinatorWasm();
  const node = await instantiateNodeWasm();
  const footer = await readParquetFooter(
    async (offset, length) => file.slice(offset, offset + length),
    file.byteLength,
  );
  const planned = planJob(coordinator, {
    body: JSON.stringify({
      sources: { t: { key: "http://example.invalid/t.parquet" } },
      sql: "CREATE MODEL m OPTIONS (model_type='kmeans', num_clusters=2) AS SELECT d, p FROM t WHERE d > 0",
    }),
    footers: [{ fileSize: file.byteLength, footer }],
    maxNodes: 1,
  });
  assert.ok(planned.kind === "model" && planned.graph.kind === "graph");
  assert.equal(planned.graph.tasks.length, 1);
  const [task] = planned.graph.tasks;
  assert.ok(task);
  let graph:
    | import("../src/runtime/host/resident-graph.ts").ResidentGraph
    | undefined;
  let reads = 0;
  await assert.rejects(
    runStreamPool({
      wasm: node,
      plan: task.program,
      residentMemoryLimitBytes: 0,
      layout: { inputs: 0, outputs: 1 },
      host: {
        writePort: () => assert.fail("invalid budget must not execute"),
        yield: async () => {},
      },
      onResidentReady: () => assert.fail("invalid budget must not load"),
    }),
    /positive 32-bit byte count/,
  );
  const stats = await runStreamPool({
    wasm: node,
    plan: task.program,
    residentMemoryLimitBytes: 2 * 1024 * 1024,
    layout: { inputs: 0, outputs: 1 },
    readAt: async (_source, offset, length) => {
      reads++;
      return file.slice(Number(offset), Number(offset) + length);
    },
    host: {
      writePort: () => assert.fail("resident data must stay inside Rust"),
      yield: async () => {},
    },
    onResidentReady: (ready) => {
      graph = ready;
    },
  });
  assert.ok(graph);
  const resident = graph;
  try {
    assert.ok(reads > 0);
    assert.equal(stats.outputBytes, 0);
    const loadedReads = reads;
    const loadedMemory = await resident.memory();
    assert.ok(loadedMemory.featureBytes > 0);
    assert.equal(loadedMemory.normalizePeakBytes, 0);
    assert.equal(loadedMemory.limitBytes, 2 * 1024 * 1024);
    const prepared = prepareResidentKMeans(coordinator, resident.metadata, {
      dimensions: 2,
      clusters: 2,
      maxIterations: 100,
      tolerance: 1e-4,
      seed: 42,
    });
    await assert.rejects(resident.request(2, prepared.state), /phase/);
    await resident.request(1, prepared.normalization);
    const normalizedMemory = await resident.memory();
    assert.ok(normalizedMemory.featureBytes * 2 <= loadedMemory.featureBytes);
    assert.equal(
      normalizedMemory.normalizePeakBytes,
      loadedMemory.featureBytes + normalizedMemory.featureBytes,
    );
    assert.ok(normalizedMemory.wasmMemoryBytes >= loadedMemory.wasmMemoryBytes);
    const first = await resident.request(2, prepared.state);
    assert.ok(first.byteLength > 0);
    assert.deepEqual(await resident.request(2, prepared.state), first);
    assert.equal(
      reads,
      loadedReads,
      "resident rounds must not reload their source",
    );
  } finally {
    await resident.release();
  }
  await resident.release();
  await assert.rejects(resident.request(2, new Uint8Array()), /unavailable/);
}
