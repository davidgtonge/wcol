/** The page on Snappy says in words what its tables say in numbers: here, that the results still say so. */

import assert from "node:assert/strict";
import { test } from "node:test";
import { snappyPage, speeds } from "../site/walkthroughs/snappy.ts";

const { over, columnsOf, repeats } = speeds;

test("the page's sentences on who is faster follow the results", () => {
  assert.ok(over("x86-64-v3", "decompress", "snap") > 1);
  assert.ok(over("x86-64-v3", "decompress", "C++ snappy") < 1);
  assert.ok(over("x86-64-v3 gcc", "decompress", "C++ snappy") > 2);
  for (const library of ["snap", "C++ snappy"]) {
    assert.ok(over("arm64", "decompress", library) > 1);
    for (const run of ["x86-64-v3", "blocks of 4 KiB", "arm64"] as const) assert.ok(over(run, "compress", library) < 1);
  }
  const columns = columnsOf("x86-64-v3");
  assert.deepEqual([columns.length, columns.filter(repeats).length], [32, 23]);
});

test("the page shows the crate's own code, and no number that is missing", () => {
  const page = snappyPage();
  assert.match(page, /rest\.first_chunk::&lt;SLOP&gt;/);
  assert.doesNotMatch(page, /NaN|undefined|Infinity/);
});
