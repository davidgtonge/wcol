import assert from "node:assert/strict";
import { test } from "node:test";
import { functionsFrom } from "../scripts/cachegrind.ts";

const OUT = `desc: I1 cache: unused
cmd: native_bench hits.parquet
events: Ir
fl=/rust/src/reduce.rs
fn=wcol_aggregate::reduce::step::h0123456789abcdef
10 600
12 100
fl=/rust/src/vec.rs
fn=wcol_aggregate::reduce::step::h0123456789abcdef
7 200
fl=???
fn=memset
0 95
fn=wcol_exec::scan::open.llvm.1234
3 5
summary: 1000
`;

test("a case's functions are summed over their files, without what a build adds to their names", () => {
  assert.deepEqual(functionsFrom(OUT, 0), [
    { name: "wcol_aggregate::reduce::step", instructions: 900 },
    { name: "memset", instructions: 95 },
    { name: "wcol_exec::scan::open", instructions: 5 },
  ]);
});

test("a function under the share is left out, one at it is not", () => {
  const names = (share: number) => functionsFrom(OUT, share).map(({ name }) => name);
  assert.deepEqual(names(0.005), ["wcol_aggregate::reduce::step", "memset", "wcol_exec::scan::open"]);
  assert.deepEqual(names(0.0051), ["wcol_aggregate::reduce::step", "memset"]);
});
