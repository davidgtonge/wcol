import assert from "node:assert/strict";
import { test } from "node:test";
import { EDGE_READ_AHEAD, portBytes } from "../src/runtime/host/port-budget.ts";

const readAheadKiB = (scans: number): number => portBytes(EDGE_READ_AHEAD, scans) / 1024;

test("edges keep their read-ahead up to 64 and split a fixed total beyond", () => {
  assert.equal(readAheadKiB(32), 64);
  assert.equal(readAheadKiB(64), 64);
  assert.equal(readAheadKiB(100), 32, "rounded down to a power of two");
  assert.equal(readAheadKiB(128), 32);
});

test("one edge, or none, gets the largest size; very many get the floor", () => {
  assert.equal(readAheadKiB(1), 64);
  assert.equal(readAheadKiB(0), 64);
  assert.equal(readAheadKiB(10_000), 16);
});
