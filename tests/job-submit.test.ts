import { strict as assert } from "node:assert";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { describe, it } from "node:test";
import { jobLimits, parseJobRequest } from "../cloudflare/src/coordinator/job-request.ts";
import { jobKey, type GraphJobContext, type GraphJobRecord } from "../cloudflare/src/coordinator/record.ts";
import { submitGraphJob } from "../cloudflare/src/coordinator/submit.ts";
import { installCoordinatorWasm } from "../cloudflare/src/wasm.ts";
import { loadCoordinatorWasm } from "../src/runtime/host/wasm.ts";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const flat = new Uint8Array(fs.readFileSync(path.join(root, "tests/fixtures/flat.parquet")));

installCoordinatorWasm(loadCoordinatorWasm);

/** One R2 object, `flat.parquet`, with an etag; other writes are kept and read back. */
function bucket() {
  const objects = new Map<string, Uint8Array>([["flat.parquet", flat]]);
  const read = (bytes: Uint8Array) => ({
    body: new Uint8Array(),
    size: bytes.byteLength,
    etag: "v1",
    arrayBuffer: async () => bytes.slice().buffer,
    text: async () => new TextDecoder().decode(bytes),
  });
  return {
    async head(key: string) {
      const bytes = objects.get(key);
      return bytes ? { size: bytes.byteLength, etag: "v1" } : null;
    },
    async get(key: string, options?: { range?: { offset: number; length: number } }) {
      const bytes = objects.get(key);
      if (!bytes) return null;
      const range = options?.range;
      return read(range ? bytes.subarray(range.offset, range.offset + range.length) : bytes);
    },
    async put(key: string, value: string | Uint8Array) {
      objects.set(key, typeof value === "string" ? new TextEncoder().encode(value) : value);
      return { etag: "v1" };
    },
    async list() {
      return { objects: [], truncated: false };
    },
    async delete() {},
  };
}

/**
 * A coordinator whose alarm claims attempt 2 as soon as the job is accepted, so the request's
 * own first attempt has been superseded before it runs.
 */
function supersededContext(): GraphJobContext {
  const rows = new Map<string, unknown>();
  const store = {
    async get(key: string) {
      return rows.get(key);
    },
    async put(key: string, value: unknown) {
      rows.set(key, structuredClone(value));
    },
    async delete(key: string) {
      return rows.delete(key);
    },
    async setAlarm() {},
  };
  const claimByAlarm = () => {
    for (const [key, value] of rows) {
      const record = value as GraphJobRecord;
      if (key === jobKey(record.jobId) && record.executionAttempt === 1) {
        rows.set(key, { ...record, executionAttempt: 2, state: "running" });
      }
    }
  };
  return {
    env: { OUTPUT: bucket() },
    store,
    async transaction<T>(run: (txn: typeof store) => Promise<T>) {
      const out = await run(store);
      claimByAlarm();
      return out;
    },
    async setAlarm() {},
    async getAlarm() {
      return null;
    },
    async deleteAlarm() {},
    waitUntil() {},
    async list() {
      return new Map(rows);
    },
    work: new Map(),
    live: new Map(),
  } as unknown as GraphJobContext;
}

describe("job submission", () => {
  it("answers a superseded request with where its job stands", async () => {
    const body = JSON.stringify({
      jobId: "job",
      sources: { t: { bucket: "output", key: "flat.parquet" } },
      sql: "SELECT COUNT(*) FROM t",
      output: { format: "json" },
    });
    const parsed = parseJobRequest(body, jobLimits({}));
    assert.equal(parsed.kind, "ok");
    if (parsed.kind !== "ok") return;
    const response = await submitGraphJob(supersededContext(), parsed.request);
    const text = await response.text();
    assert.equal(response.status, 202, text);
    assert.deepEqual(JSON.parse(text), { jobId: "job", kind: "json", state: "running" });
  });
});
