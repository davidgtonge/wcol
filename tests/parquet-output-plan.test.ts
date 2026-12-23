import { strict as assert } from "node:assert";
import { describe, it } from "node:test";
import {
  decodeExecutionPlanWire,
  WIRE_TAG_EXECUTION_GRAPH_V3,
} from "../src/runtime/coordinator/execution-graph.ts";

describe("output plan wire v3", () => {
  it("decodes output plan and concat finaliser trailer", () => {
    const parts: number[] = [WIRE_TAG_EXECUTION_GRAPH_V3];
    const pushU32 = (n: number) => {
      parts.push(n & 255, (n >> 8) & 255, (n >> 16) & 255, (n >> 24) & 255);
    };
    pushU32(0);
    pushU32(0);
    pushU32(0);
    parts.push(1); // root output: parquet
    parts.push(1); // has an output plan
    const format = parts.push(1) - 1; // format: parquet
    parts.push(0); // layout: single file
    const bucket = new TextEncoder().encode("b");
    pushU32(bucket.byteLength);
    parts.push(...bucket);
    const prefix = new TextEncoder().encode("p/");
    pushU32(prefix.byteLength);
    parts.push(...prefix);
    const objectKeyFlag = parts.push(0) - 1; // no object key
    parts.push(1); // finalizer: concat parquet
    pushU32(2);
    pushU32(0);
    pushU32(1);
    pushU32(0);
    const wire = new Uint8Array(parts);
    const plan = decodeExecutionPlanWire(wire);
    assert.equal(plan.kind, "graph");
    if (plan.kind !== "graph") return;
    assert.equal(plan.output?.layout, "single_file");
    assert.equal(plan.finalizer.kind, "concat_parquet");
    if (plan.finalizer.kind === "concat_parquet") {
      assert.deepEqual(plan.finalizer.partitionOrder, [0, 1]);
    }
    const changed = (at: number, byte: number) => wire.map((was, index) => (index === at ? byte : was));
    // Rust writes one format and never an object key: another value is a broken plan.
    assert.throws(() => decodeExecutionPlanWire(changed(format, 0)), /unknown output format 0/);
    assert.throws(() => decodeExecutionPlanWire(changed(objectKeyFlag, 1)), /unknown object key flag 1/);
  });
});
