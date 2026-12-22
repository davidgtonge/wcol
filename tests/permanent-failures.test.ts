/** Failures another attempt would meet again say so, whichever host reads or answers. */
import { strict as assert } from "node:assert";
import fs from "node:fs";
import http from "node:http";
import type { AddressInfo } from "node:net";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { describe, it } from "node:test";
import { pinnedFooters, readFooter } from "../cloudflare/src/coordinator/plan.ts";
import type { GraphJobEnv } from "../cloudflare/src/coordinator/record.ts";
import { type QueryPlan, runJob } from "../src/runtime/coordinator/job-flow.ts";
import { planJob, readParquetFooter } from "../src/runtime/coordinator/plan-dispatch.ts";
import type { GraphResult } from "../src/runtime/coordinator/run-graph.ts";
import { classOf, type ErrorClass } from "../src/runtime/error-class.ts";
import { HttpRangeSource } from "../src/runtime/host/ports/http-range.ts";
import { type R2RangeBucket, R2RangeSource } from "../src/runtime/host/ports/r2-read.ts";
import { instantiateCoordinatorWasm } from "../src/runtime/host/wasm-node.ts";

const flat = new Uint8Array(fs.readFileSync(path.resolve(path.dirname(fileURLToPath(import.meta.url)), "fixtures/flat.parquet")));

async function failsAs(errorClass: ErrorClass, why: RegExp, run: () => Promise<unknown>): Promise<void> {
  const error = await run().then(
    () => assert.fail("did not fail"),
    (failure: unknown) => failure,
  );
  assert.match(String(error), why);
  assert.equal(classOf(error), errorClass);
}

/** An R2 bucket of the objects `objects`, each of version `etag`. */
function bucketOf(objects: Record<string, Uint8Array>, etag: string) {
  return {
    async head(key: string) {
      return objects[key] ? { size: objects[key].byteLength, etag } : null;
    },
    async get(key: string, options?: { range?: { offset?: number; length?: number }; onlyIf?: { etagMatches?: string } }) {
      const bytes = objects[key];
      if (!bytes) return null;
      const wanted = options?.onlyIf?.etagMatches;
      if (wanted !== undefined && wanted !== etag) return { size: bytes.byteLength, etag, body: null };
      const { offset = 0, length = bytes.byteLength } = options?.range ?? {};
      return new Response(bytes.slice(offset, offset + length));
    },
    async put() {},
  };
}

const envOf = (objects: Record<string, Uint8Array>, etag = "v1") => ({ OUTPUT: bucketOf(objects, etag) }) as unknown as GraphJobEnv;

describe("a JSON answer over its limit", () => {
  const answer = async (sql: string, root: Uint8Array) => {
    const wasm = await instantiateCoordinatorWasm();
    const readAt = async (offset: number, length: number) => flat.slice(offset, offset + length);
    const body = JSON.stringify({ sources: { t: { bucket: "output", key: "flat.parquet" } }, sql, output: { format: "json" } });
    const footers = [{ fileSize: flat.byteLength, footer: await readParquetFooter(readAt, flat.byteLength) }];
    const plan = planJob(wasm, { body, footers, maxNodes: 1, batchRows: 1024 }) as QueryPlan;
    const graphs = {
      run: async (graph: { rootTaskId: number }) =>
        ({ sinks: [{ taskId: graph.rootTaskId, output: { kind: "bytes", bytes: root } }] }) as unknown as GraphResult,
      keep: () => assert.fail("no table"),
      planNext: () => assert.fail("no step"),
    };
    return runJob(wasm, plan, graphs, 8);
  };

  it("is bad input, answered from the footer or by a graph", async () => {
    await failsAs("bad_input", /json result exceeds 8 bytes/, () => answer("SELECT COUNT(*) FROM t", new Uint8Array()));
    await failsAs("bad_input", /json result exceeds 8 bytes/, () => answer("SELECT * FROM t", new Uint8Array(9)));
  });
});

describe("a source", () => {
  const location = { bucket: "output", key: "flat.parquet" };

  it("that does not exist, or is empty, is bad input", async () => {
    await failsAs("bad_input", /object not found/, () => readFooter(envOf({}), location));
    await failsAs("bad_input", /object has no size/, () => readFooter(envOf({ "flat.parquet": new Uint8Array() }), location));
  });

  it("that changed while its job ran is bad input", async () => {
    const pinned = [{ location, etag: "v1", size: flat.byteLength }];
    await failsAs("bad_input", /source changed/, () => pinnedFooters(envOf({ "flat.parquet": flat }, "v2"), pinned));
    const bucket = bucketOf({ "flat.parquet": flat }, "v2") as unknown as R2RangeBucket;
    await failsAs("bad_input", /object changed/, () => new R2RangeSource(bucket, "flat.parquet", "v1").read(0, 4));
  });

  it("that changed behind a URL while its job ran is bad input", async () => {
    const server = http.createServer((_request, response) => {
      response.writeHead(206, { etag: '"v2"', "content-range": `bytes 0-3/${flat.byteLength}` }).end(flat.subarray(0, 4));
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    try {
      const url = `http://127.0.0.1:${(server.address() as AddressInfo).port}/flat.parquet`;
      await failsAs("bad_input", /changed during the scan/, () => new HttpRangeSource(url, { etag: '"v1"' }).read(0, 4));
    } finally {
      server.closeAllConnections();
      server.close();
    }
  });

  it("read again after it went missing stays retryable: a job's own files are read the same way", async () => {
    const gone = bucketOf({}, "v1") as unknown as R2RangeBucket;
    await failsAs("retryable", /object missing/, () => new R2RangeSource(gone, "flat.parquet", "v1").read(0, 4));
  });
});
