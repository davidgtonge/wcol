import { strict as assert } from "node:assert";
import { readFileSync } from "node:fs";
import { describe, it } from "node:test";
import {
  COORDINATOR_SLOT,
  decodeExecutionPlanWire,
  EDGE_TRANSPORTS,
  TASK_KINDS,
  WHOLE_STREAM,
  WIRE_TAG_EXECUTION_GRAPH,
  WIRE_TAG_FOOTER_ROWS,
} from "../src/runtime/execution-graph.ts";

/** A reducer's byte among Rust's task kinds. */
const REDUCER = 1;

describe("execution graph wire", () => {
  it("decodes footer rows tag 0", () => {
    const rows = new Uint8Array([1, 2, 3]);
    const wire = new Uint8Array(5 + rows.byteLength);
    wire[0] = WIRE_TAG_FOOTER_ROWS;
    new DataView(wire.buffer).setUint32(1, rows.byteLength, true);
    wire.set(rows, 5);
    const plan = decodeExecutionPlanWire(wire);
    assert.ok(plan.kind === "footer", plan.kind);
    assert.deepEqual(plan.rows, rows);
  });

  it("decodes a graph: its task with its kind, its edge, and no output plan", () => {
    const plan = decodeExecutionPlanWire(graphWire(3));
    assert.ok(plan.kind === "graph", plan.kind);
    assert.equal(plan.rootTaskId, 0);
    assert.deepEqual(plan.tasks, [{ id: 0, slot: COORDINATOR_SLOT, kind: "reducer", requestCount: 0, fetchedBytes: 0, program: new Uint8Array([0]) }]);
    assert.deepEqual(plan.edges, [{ from: 0, to: 0, transport: "do_rpc_wcs", partition: 3 }]);
    assert.equal(plan.rootOutput, "parquet");
    assert.equal(plan.output, undefined);
    assert.deepEqual(plan.finalizer, { kind: "none" });
  });

  it("leaves a whole-stream edge unpartitioned", () => {
    const plan = decodeExecutionPlanWire(graphWire(WHOLE_STREAM));
    assert.ok(plan.kind === "graph", plan.kind);
    assert.equal(plan.edges[0]?.partition, undefined);
  });

  it("gives a task a program that is sent without the rest of the graph", () => {
    const plan = decodeExecutionPlanWire(graphWire(3));
    assert.ok(plan.kind === "graph", plan.kind);
    // As a call to another object, or a message to another Worker, copies it.
    const sent = structuredClone(plan.tasks[0]!.program);
    assert.equal(sent.byteLength, 1);
    assert.equal(sent.buffer.byteLength, 1);
  });

  it("names each tag, task kind and transport as Rust writes it", () => {
    // Rust's `the_wire_bytes_are_those_the_typescript_decoder_is_held_to` holds its encoder to the same file.
    const pinned = JSON.parse(readFileSync(new URL("./fixtures/graph-wire.json", import.meta.url), "utf8")) as {
      footerTag: number;
      graphTag: number;
      taskKinds: string[];
      edgeTransports: string[];
    };
    assert.equal(WIRE_TAG_FOOTER_ROWS, pinned.footerTag);
    assert.equal(WIRE_TAG_EXECUTION_GRAPH, pinned.graphTag);
    assert.deepEqual([...TASK_KINDS], pinned.taskKinds);
    // The native host's threads come last: no Worker is sent a graph with one.
    assert.deepEqual([...EDGE_TRANSPORTS, "thread"], pinned.edgeTransports);
  });
});

/** One reducer on the coordinator's slot, an edge of `partition`, a Parquet root, and no output plan. */
function graphWire(partition: number): Uint8Array {
  const parts: number[] = [WIRE_TAG_EXECUTION_GRAPH];
  const pushU32 = (n: number) => {
    parts.push(n & 255, (n >> 8) & 255, (n >> 16) & 255, (n >> 24) & 255);
  };
  pushU32(1);
  pushU32(0);
  pushU32(COORDINATOR_SLOT);
  parts.push(REDUCER);
  pushU32(0);
  parts.push(...new Uint8Array(8));
  pushU32(1);
  parts.push(0);
  pushU32(0xffff_ffff); // no run-time work
  pushU32(1);
  pushU32(0);
  pushU32(0);
  parts.push(1);
  pushU32(partition);
  pushU32(0);
  parts.push(1); // root output: parquet
  parts.push(0, 0); // no output plan, no finalizer
  return new Uint8Array(parts);
}

describe("execution graph wire errors", () => {
  const changed = (at: number, byte: number) => graphWire(3).map((was, index) => (index === at ? byte : was));

  it("rejects an unknown root output byte instead of defaulting it", () => {
    assert.throws(() => decodeExecutionPlanWire(changed(graphWire(3).length - 3, 9)), /unknown root output 9/);
  });

  it("rejects a task kind and a transport it does not know, the native host's threads among them", () => {
    assert.throws(() => decodeExecutionPlanWire(changed(13, TASK_KINDS.length)), /unknown task kind 5/);
    const transport = graphWire(3).length - 12;
    assert.equal(graphWire(3)[transport], 1);
    assert.throws(() => decodeExecutionPlanWire(changed(transport, EDGE_TRANSPORTS.length)), /unknown edge transport 3/);
  });

  it("classes a wire cut short anywhere as a bug: the plan is WCOL's own, and no attempt reads it whole", () => {
    const whole = graphWire(3);
    for (let length = 0; length < whole.length; length++) {
      assert.throws(() => decodeExecutionPlanWire(whole.subarray(0, length)), { errorClass: "bug" }, `cut to ${length} bytes`);
    }
    const footer = new Uint8Array([WIRE_TAG_FOOTER_ROWS, 3, 0, 0, 0, 1, 2]);
    assert.throws(() => decodeExecutionPlanWire(footer), { errorClass: "bug", message: "plan wire of 7 bytes ends inside the field at byte 5" });
  });

  it("rejects the tags of earlier layouts", () => {
    for (const tag of [4, 5, 6]) {
      assert.throws(() => decodeExecutionPlanWire(changed(0, tag)), { errorClass: "bug", message: `unsupported plan wire tag ${tag}` });
    }
  });
});
