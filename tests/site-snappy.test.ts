/** The page on Snappy says in words what its tables say in numbers: here, that the results still say so. */

import assert from "node:assert/strict";
import { test } from "node:test";
import { snappyPage, speeds } from "../site/walkthroughs/snappy.ts";

const { over, columnsOf, repeats, behind } = speeds;

test("the page's sentences on who is faster follow the results", () => {
  const small = over("x86-64-v3", "decompress", "C++ snappy") - 1;
  assert.ok(small > 0 && small < 0.1);
  assert.ok(over("x86-64-v3 gcc", "decompress", "C++ snappy") > 2);
  assert.ok(over("arm64", "decompress", "C++ snappy") > 1 + small);
  for (const run of ["x86-64-v3", "arm64"] as const) {
    assert.ok(over(run, "decompress", "snap") > 1);
    assert.ok(over(run, "compress", "snap") > 1);
    assert.ok(over(run, "compress", "C++ snappy") < 1);
  }
  assert.ok(Math.abs(over("blocks of 4 KiB", "compress", "snap") - 1) < 0.01);
  assert.ok(Math.abs(over("decisions", "compress", "wcol-snappy", "unsafe, no checks") - 1) < 0.01);
  assert.deepEqual([behind("decompress", "snap"), behind("compress", "snap")], [["EventTime"], ["UserID", "ClientIP"]]);
  const columns = columnsOf("x86-64-v3");
  assert.deepEqual([columns.length, columns.filter(repeats).length], [32, 23]);
});

test("the page shows the crate's own code, and no number that is missing", () => {
  const page = snappyPage();
  assert.match(page, /rest\.first_chunk::&lt;SLOP&gt;/);
  assert.doesNotMatch(page, /NaN|undefined|Infinity/);
});
