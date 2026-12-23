/**
 * ZSTD pages in both Wasm modules: a job of one scan runs it on the coordinator, and one of two
 * on the nodes.
 */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { strict as assert } from "node:assert";
import { after, before, describe, it } from "node:test";
import { inProcessCluster, installWorkerWasm, jobBucket, parquetOf, SOURCE } from "./helpers/in-process-cluster.ts";

installWorkerWasm();

let dir: string;
let source: Uint8Array;

before(async () => {
  dir = fs.mkdtempSync(path.join(os.tmpdir(), "wcol-zstd-"));
  source = await parquetOf("SELECT i::INTEGER AS i, 'w' || (i % 13) AS s FROM range(20000) r(i)", dir, "ZSTD");
});

after(() => {
  fs.rmSync(dir, { recursive: true, force: true });
});

describe("ZSTD pages", () => {
  for (const [module, maxNodes] of [["coordinator", 1], ["node", 2]] as const) {
    it(`decode in the ${module} Wasm`, { timeout: 60_000 }, async () => {
      const answer = await inProcessCluster(jobBucket(source)).submit({
        jobId: `zstd-${module}`,
        sources: { t: { bucket: "output", key: SOURCE } },
        sql: "SELECT COUNT(*) AS n, SUM(i) AS total, COUNT(DISTINCT s) AS words, MAX(s) AS last FROM t",
        output: { format: "json" },
        maxNodes,
        minBytesPerNode: 1,
      });
      assert.equal(answer.status, 200, JSON.stringify(answer.body).slice(0, 500));
      const [row] = answer.body.rows as unknown[][];
      assert.deepEqual(row?.map(String), ["20000", "199990000", "13", "w9"]);
    });
  }
});
