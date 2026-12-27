import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { strict as assert } from "node:assert";
import { describe, it } from "node:test";
import { runJob, type QueryPlan } from "../src/runtime/coordinator/job-flow.ts";
import type { GraphPlan } from "../src/runtime/coordinator/job-replay.ts";
import { planJob, readParquetFooter, type JobPlanRequest, type ReadAt } from "../src/runtime/coordinator/plan-dispatch.ts";
import { resultColumnNames } from "../src/runtime/execution-graph.ts";
import { claimingReadAt } from "../src/runtime/host/claim-read.ts";
import { runStreamPool } from "../src/runtime/host/run-stream-pool.ts";
import type { WcolStreamWasm } from "../src/runtime/host/wasm-stream.ts";
import { runLocalGraph } from "./helpers/in-process.ts";
import { instantiateCoordinatorWasm, instantiateNodeWasm } from "../src/runtime/host/wasm-node.ts";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const hits = path.join(root, "data/hits_subset_500k.parquet");

const QUERIES = [
  "SELECT COUNT(*) FROM hits",
  "SELECT COUNT(*) FROM hits WHERE AdvEngineID <> 0",
  "SELECT SUM(AdvEngineID), COUNT(*), AVG(ResolutionWidth) FROM hits",
  "SELECT RegionID, COUNT(DISTINCT UserID) AS u FROM hits GROUP BY RegionID ORDER BY u DESC LIMIT 10",
  "SELECT SearchPhrase, COUNT(*) AS c FROM hits WHERE SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY c DESC LIMIT 10",
  "SELECT COUNT(*) FROM hits WHERE URL LIKE '%google%'",
  "SELECT SUM(ResolutionWidth), SUM(ResolutionWidth + 1), SUM(ResolutionWidth + 2) FROM hits",
];

function fileReader(file: string) {
  const fd = fs.openSync(file, "r");
  const size = fs.fstatSync(fd).size;
  let calls = 0;
  let bytes = 0;
  return {
    size,
    stats: () => ({ calls, bytes }),
    reset: () => {
      calls = 0;
      bytes = 0;
    },
    read: async (offset: number, length: number): Promise<Uint8Array> => {
      calls += 1;
      bytes += length;
      const out = new Uint8Array(length);
      fs.readSync(fd, out, 0, length, offset);
      return out;
    },
    close: () => fs.closeSync(fd),
  };
}

/** One scan program on its own, its output dropped: with no other scan to steal from, it runs exactly its own units. */
async function runScanAlone(wasm: WcolStreamWasm, program: Uint8Array, readAt: ReadAt, ownUnits: readonly number[] = []): Promise<void> {
  const units = [...ownUnits];
  await runStreamPool({
    wasm,
    plan: program,
    layout: { inputs: 0, outputs: 1 },
    readAt: claimingReadAt((_source, offset, length) => readAt(offset, length), () => units.shift() ?? null),
    host: {
      writePort: async () => {},
      yield: () => new Promise((resolve) => setTimeout(resolve, 0)),
    },
  });
}

/**
 * The planner's request for a JSON job over the hits subset, on at most `maxNodes` scan slots.
 * The subset's 500,000 rows are enough for it to group a text key by fingerprint (`fingerprintRows`).
 */
function hitsRequest(sql: string, file: { size: number; footer: Uint8Array }, maxNodes: number): JobPlanRequest {
  return {
    body: JSON.stringify({ sources: { hits: { key: "http://example.invalid/hits.parquet" } }, sql, output: { format: "json" }, fingerprintRows: 1 }),
    footers: [{ fileSize: file.size, footer: file.footer }],
    maxNodes,
  };
}

/** The job's graph after `steps`, each what a step's root printed: with none, its first. */
function planHits(coordinator: WcolStreamWasm, request: JobPlanRequest, steps: readonly Uint8Array[] = []): QueryPlan {
  const planned = planJob(coordinator, request, steps);
  if (planned.kind !== "json") throw new Error(`${request.body}: planned ${planned.kind}`);
  return planned;
}

/**
 * Opcodes the stream pool runs for a query (rust/wcol-exec/src/program/stream_program.rs): 18
 * is a hash reducer, 19 a scan, 20 a finaliser.
 */
const NODE_OPCODES = new Set([18, 19, 20]);

function assertNoSqlInProgram(program: Uint8Array): void {
  assert.equal(program[0], 0xff, "plan prefix");
  assert.ok(program.byteLength >= 6, "program header");
  const count = new DataView(program.buffer, program.byteOffset, program.byteLength).getUint32(1, true);
  assert.equal(count, 1, "one operator");
  const opcode = program[5]!;
  assert.ok(NODE_OPCODES.has(opcode), `opcode ${opcode} is not a node opcode`);
  assert.ok(!Buffer.from(program).toString("latin1").toLowerCase().includes("select"), "SQL text in program");
}

describe("queries run from the physical plan", { skip: !fs.existsSync(hits) && "hits subset missing" }, () => {
  it("node programs carry no SQL and, together, read exactly the planned bytes", async () => {
    const coordinator = await instantiateCoordinatorWasm();
    const node = await instantiateNodeWasm();
    const reader = fileReader(hits);
    try {
      const file = { size: reader.size, footer: await readParquetFooter(reader.read, reader.size) };
      // The job's first graph, which picks its groups: a second reads their text back.
      const first = planHits(coordinator, hitsRequest(QUERIES[4]!, file, 2));
      assert.ok(first.step, "its groups are picked by fingerprint");
      const dispatch = first.graph;
      assert.equal(dispatch.kind, "graph");
      if (dispatch.kind !== "graph") return;
      for (const task of dispatch.tasks) assertNoSqlInProgram(task.program);
      const workers = dispatch.tasks.filter((t) => t.id !== dispatch.rootTaskId);
      assert.ok(workers.length >= 1);
      // Scans deal their units by cost at plan time, so one scan's reads need not match the
      // figures planned for it; all of them together read every planned byte once.
      reader.reset();
      for (const task of workers) await runScanAlone(node, task.program, reader.read, task.work?.ownUnits);
      const sum = (pick: (task: (typeof workers)[number]) => number) => workers.reduce((total, task) => total + pick(task), 0);
      assert.deepEqual(reader.stats(), { calls: sum((task) => task.requestCount), bytes: sum((task) => task.fetchedBytes) });
      const count = planHits(coordinator, hitsRequest(QUERIES[0]!, file, 2)).graph;
      assert.equal(count.kind, "footer", "COUNT(*) comes from the footer");
    } finally {
      reader.close();
    }
  });

  it("matches across 1, 2 and 4 nodes", async () => {
    const coordinator = await instantiateCoordinatorWasm();
    const reader = fileReader(hits);
    try {
      const file = { size: reader.size, footer: await readParquetFooter(reader.read, reader.size) };
      for (const sql of QUERIES) {
        let expected: string | undefined;
        for (const nodeCount of [1, 2, 4]) {
          reader.reset();
          // Each node count places its roots apart, so each answer is read with its own plans.
          const request = hitsRequest(sql, file, nodeCount);
          const graphs: GraphPlan[] = [];
          const answer = await runJob(
            coordinator,
            planHits(coordinator, request),
            {
              run: (graph) => {
                graphs.push(graph);
                return runLocalGraph(graph, reader.read);
              },
              keep: () => Promise.reject(new Error(`${sql}: no step writes a table`)),
              planNext: (steps) => planHits(coordinator, request, steps),
            },
            Number.MAX_SAFE_INTEGER,
          );
          if (answer.kind !== "json") throw new Error(`${sql}: answered ${answer.kind}`);
          for (const task of graphs.flatMap((graph) => graph.tasks)) assertNoSqlInProgram(task.program);
          if (!expected) expected = answer.text;
          assert.equal(answer.text, expected, `${sql} on ${nodeCount} nodes`);
          const scans = graphs.flatMap((graph) => graph.tasks.filter((task) => graph.edges.every((edge) => edge.to !== task.id)));
          assert.equal(reader.stats().calls, scans.reduce((n, task) => n + task.requestCount, 0), `${sql}: reads made`);
          assert.equal(reader.stats().bytes, scans.reduce((n, task) => n + task.fetchedBytes, 0), `${sql}: bytes read`);
        }
      }
    } finally {
      reader.close();
    }
  });
});

describe("a job plan's wire", () => {
  const options = "model_type='kmeans', num_clusters=2, max_iterations=7, seed=5, tolerance=0.25";
  const requests = {
    json: { sql: "SELECT d, p FROM t", output: { format: "json" } },
    parquet: { sql: "SELECT d, p FROM t", output: { format: "parquet", bucket: "output", prefix: "out/" } },
    model: { sql: `CREATE MODEL m OPTIONS (${options}) AS SELECT d, p FROM t` },
  };

  it("is read to its end for each kind of job, and is a bug cut short anywhere", async () => {
    const wasm = await instantiateCoordinatorWasm();
    const file = new Uint8Array(fs.readFileSync(path.join(root, "tests/fixtures/duckdb_nulls.parquet")));
    const footer = await readParquetFooter((offset, length) => file.slice(offset, offset + length), file.byteLength);
    let written = 0;
    /** The coordinator's Wasm, whose plan's last `cut` bytes are lost. */
    const planner = (cut: number): WcolStreamWasm => ({
      ...wasm,
      wcol_plan_job: (ptr: number, length: number) => (written = wasm.wcol_plan_job?.(ptr, length) ?? 0) - cut,
    });
    for (const [kind, request] of Object.entries(requests)) {
      const body = JSON.stringify({ sources: { t: { key: "http://example.invalid/t.parquet" } }, ...request });
      const plan = (cut: number) => planJob(planner(cut), { body, footers: [{ fileSize: file.byteLength, footer }], maxNodes: 1 });
      const planned = plan(0);
      assert.equal(planned.kind, kind);
      if (planned.kind === "parquet") assert.deepEqual([planned.bucket, planned.prefix], ["output", "out/"]);
      if (planned.kind === "model") {
        assert.deepEqual([planned.name, planned.options], ["m", { numClusters: 2, maxIterations: 7, seed: 5, tolerance: 0.25 }]);
        assert.deepEqual(resultColumnNames(planned.graph.resultColumns), ["d", "p"]);
      }
      const whole = written;
      for (let cut = 1; cut < whole; cut++) assert.throws(() => plan(cut), { errorClass: "bug" }, `${kind} cut by ${cut} of ${whole} bytes`);
    }
  });
});
