import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { strict as assert } from "node:assert";
import { describe, it } from "node:test";
import type { ExecutionPlan } from "../src/runtime/coordinator/execution-graph.ts";
import { planJob, readParquetFooter, resultJson } from "../src/runtime/coordinator/plan-dispatch.ts";
import type { WcolStreamWasm } from "../src/runtime/host/wasm-stream.ts";
import { runNodeProgram, runPlannedQuery } from "./helpers/run-local-graph.ts";
import { loadCoordinatorWasm, loadNodeWasm } from "../src/runtime/host/wasm-node.ts";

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

/** A JSON job's graph over the hits subset, planned for at most `maxNodes` scan slots. */
function planHits(coordinator: WcolStreamWasm, sql: string, file: { size: number; footer: Uint8Array }, maxNodes: number): ExecutionPlan {
  const planned = planJob(coordinator, {
    body: JSON.stringify({ sources: { hits: { key: "http://example.invalid/hits.parquet" } }, sql, output: { format: "json" } }),
    footers: [{ fileSize: file.size, footer: file.footer }],
    maxNodes,
  });
  assert.equal(planned.kind, "json", sql);
  assert.ok(!planned.late, `${sql} plans a late read`);
  return planned.graph;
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
    const coordinator = await loadCoordinatorWasm();
    const node = await loadNodeWasm();
    const reader = fileReader(hits);
    try {
      const footer = await readParquetFooter(reader.read, reader.size);
      const dispatch = planHits(coordinator, QUERIES[4]!, { size: reader.size, footer }, 2);
      assert.equal(dispatch.kind, "graph");
      if (dispatch.kind !== "graph") return;
      for (const task of dispatch.tasks) assertNoSqlInProgram(task.program);
      const workers = dispatch.tasks.filter((t) => t.id !== dispatch.rootTaskId);
      assert.ok(workers.length >= 1);
      // Scans deal their units by cost at plan time, so one scan's reads need not match the
      // figures planned for it; all of them together read every planned byte once.
      reader.reset();
      for (const task of workers) await runNodeProgram(node, task.program, reader.read, task.work?.ownUnits);
      const sum = (pick: (task: (typeof workers)[number]) => number) => workers.reduce((total, task) => total + pick(task), 0);
      assert.deepEqual(reader.stats(), { calls: sum((task) => task.requestCount), bytes: sum((task) => task.fetchedBytes) });
      const count = planHits(coordinator, QUERIES[0]!, { size: reader.size, footer }, 2);
      assert.equal(count.kind, "footer", "COUNT(*) comes from the footer");
    } finally {
      reader.close();
    }
  });

  it("matches across 1, 2 and 4 nodes", async () => {
    const wasm = { node: await loadNodeWasm(), coordinator: await loadCoordinatorWasm() };
    const reader = fileReader(hits);
    try {
      const footer = await readParquetFooter(reader.read, reader.size);
      for (const sql of QUERIES) {
        const planned = planHits(wasm.coordinator, sql, { size: reader.size, footer }, 2);
        if (planned.kind === "graph") {
          for (const task of planned.tasks) assertNoSqlInProgram(task.program);
        }
        let expected: string | undefined;
        for (const nodeCount of [1, 2, 4]) {
          reader.reset();
          // Each node count places its root apart, so each result is read with its own plan.
          const plan = planHits(wasm.coordinator, sql, { size: reader.size, footer }, nodeCount);
          const result = await runPlannedQuery(wasm, plan, reader.read);
          const json = resultJson(wasm.coordinator, plan, result.rows);
          if (!expected) expected = json;
          assert.equal(json, expected, `${sql} on ${nodeCount} nodes`);
          assert.equal(reader.stats().calls, result.plannedRequests, `${sql}: reads made`);
          assert.equal(reader.stats().bytes, result.plannedBytes, `${sql}: bytes read`);
        }
      }
    } finally {
      reader.close();
    }
  });
});
