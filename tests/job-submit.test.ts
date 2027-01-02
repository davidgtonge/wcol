import { strict as assert } from "node:assert";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { describe, it } from "node:test";
import { WcolCoordinator } from "../cloudflare/src/coordinator/coordinator.ts";
import { jobLimits, parseJobRequest } from "../cloudflare/src/coordinator/job-request.ts";
import type { GraphJobContext } from "../cloudflare/src/coordinator/context.ts";
import { jobKey, type GraphJobRecord } from "../cloudflare/src/coordinator/record.ts";
import { RUN_APART } from "../cloudflare/src/job-objects.ts";
import { jobSettings } from "../cloudflare/src/coordinator/settings.ts";
import { submitGraphJob } from "../cloudflare/src/coordinator/submit.ts";
import { createCoordinatorWasm, installCoordinatorWasm, objectWasm } from "../cloudflare/src/wasm.ts";
import { instantiateCoordinatorWasm } from "../src/runtime/host/wasm-node.ts";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const flat = new Uint8Array(fs.readFileSync(path.join(root, "tests/fixtures/flat.parquet")));

installCoordinatorWasm(instantiateCoordinatorWasm);

/**
 * One R2 object, `flat.parquet`, with an etag; other writes are kept and read back, except
 * those `failPut` fails, once it says so.
 */
function bucket(failPut: (key: string) => boolean | Promise<boolean> = () => false) {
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
      if (await failPut(key)) throw new Error(`R2 refused ${key}`);
      objects.set(key, typeof value === "string" ? new TextEncoder().encode(value) : value);
      return { etag: "v1" };
    },
    async list() {
      return { objects: [], truncated: false };
    },
    async delete() {},
  };
}

/** A coordinator Wasm holder that says whether it holds an instance. */
function trackedWasm() {
  const inner = objectWasm(createCoordinatorWasm);
  let held = false;
  return {
    held: () => held,
    load: () => {
      held = true;
      return inner.load();
    },
    reset: () => {
      held = false;
      inner.reset();
    },
  };
}

/** A job context over in-memory storage; `afterTransaction` sees the rows once each transaction ends. */
function memoryContext(wasm: GraphJobContext["wasm"] = objectWasm(createCoordinatorWasm), afterTransaction: (rows: Map<string, unknown>) => void = () => undefined): GraphJobContext {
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
  return {
    env: { OUTPUT: bucket() },
    store,
    async transaction<T>(run: (txn: typeof store) => Promise<T>) {
      const out = await run(store);
      afterTransaction(rows);
      return out;
    },
    async setAlarm() {},
    async getAlarm() {
      return null;
    },
    async deleteAlarm() {},
    waitUntil() {},
    admitting: new Set(),
    work: new Map(),
    live: new Map(),
    storing: new Map(),
    liveness: new Map(),
    wasm,
    settings: jobSettings({}),
  } as unknown as GraphJobContext;
}

/**
 * A coordinator whose alarm claims attempt 2 as soon as the job is accepted, so the request's
 * own first attempt has been superseded before it runs.
 */
function supersededContext(): GraphJobContext {
  return memoryContext(undefined, (rows) => {
    for (const [key, value] of rows) {
      const record = value as GraphJobRecord;
      if (key === jobKey(record.jobId) && record.executionAttempt === 1) {
        rows.set(key, { ...record, executionAttempt: 2, state: "running" });
      }
    }
  });
}

/**
 * A coordinator Durable Object over in-memory storage, with `env`'s settings. `faults` fail
 * R2 writes, and say why a storage write of a job record fails, if it does.
 */
function coordinator(
  env: Record<string, string | undefined>,
  faults: { put?: (key: string) => boolean | Promise<boolean>; store?: (record: Partial<GraphJobRecord>) => string | undefined } = {},
) {
  const rows = new Map<string, unknown>();
  const store = {
    async get(key: string) {
      return structuredClone(rows.get(key));
    },
    async put(key: string, value: unknown) {
      const refused = faults.store?.(value as Partial<GraphJobRecord>);
      if (refused) throw new Error(refused);
      rows.set(key, structuredClone(value));
    },
    async delete(key: string) {
      return rows.delete(key);
    },
    async setAlarm() {},
  };
  const storage = {
    ...store,
    async transaction<T>(run: (txn: typeof store) => Promise<T>) {
      return run(store);
    },
    async getAlarm() {
      return null;
    },
    async deleteAlarm() {},
  };
  const state = { storage, waitUntil() {} } as unknown as DurableObjectState;
  const bindings = { OUTPUT: bucket(faults.put), WCOL_NODE: {}, ...env } as unknown as ConstructorParameters<typeof WcolCoordinator>[1];
  return new WcolCoordinator(state, bindings);
}

const countJob = (jobId: string, fields: Record<string, unknown> = {}) =>
  new Request("http://coordinator/jobs", {
    method: "POST",
    body: JSON.stringify({
      sql: "SELECT COUNT(*) FROM t",
      ...fields,
      jobId,
      sources: { t: { bucket: "output", key: "flat.parquet" } },
      output: { format: "json" },
    }),
  });

describe("coordinator settings", () => {
  it("answers with whole-number settings", async () => {
    const response = await coordinator({ WCOL_DISPATCH_CONCURRENCY: "4", WCOL_JOB_SYNC_MS: " 30000 " }).fetch(countJob("good"));
    const text = await response.text();
    assert.equal(response.status, 200, text);
    assert.equal(JSON.parse(text).jobId, "good");
  });

  it("does nothing of a job without the bucket its Worker should be bound to, and says so", async () => {
    const unbound = coordinator({ OUTPUT: undefined });
    for (const request of [countJob("unbound"), new Request("http://coordinator/jobs?jobId=unbound")]) {
      const response = await unbound.fetch(request);
      assert.equal(response.status, 500);
      assert.deepEqual(await response.json(), { error: "R2 output binding is missing", errorClass: "bug" });
    }
  });

  it("refuses a job when a setting is not a value it takes, naming it", async () => {
    for (const [name, value] of [
      ["WCOL_DISPATCH_CONCURRENCY", "2.5"],
      ["WCOL_JOB_SYNC_MS", "soon"],
      ["WCOL_STALL_MS", "500"],
      ["WCOL_JSON_MAX_BYTES", "0"],
      ["WCOL_MAX_NODES", "1.5"],
      ["WCOL_MAX_REDUCERS", "abc"],
      ["WCOL_MAX_CONTAINER_INSTANCE", "standard1"],
    ] as const) {
      const response = await coordinator({ [name]: value }).fetch(countJob(`bad-${name}`));
      const text = await response.text();
      assert.equal(response.status, 500, `${name}=${value}: ${text}`);
      assert.match(JSON.parse(text).error, new RegExp(name), text);
      assert.equal(JSON.parse(text).errorClass, "bug", text);
    }
  });
});

describe("job submission", () => {
  const mistyped: readonly [string, unknown][] = [
    ["idempotencyKey", 5],
    ["maxNodes", "4"],
    ["minBytesPerNode", 1.5],
    ["minBytesPerNode", 2 ** 32],
    ["hashReducers", "8"],
    ["hashReducers", -1],
    ["targetGroupBytes", "16 MiB"],
    ["maxActiveIngress", 65],
    ["reducers", "containers"],
    ["reducerInstance", "standard1"],
    ["failFirstAttemptTaskId", 2],
    ["now", "2026-01-01"],
    ["now", 2 ** 60],
  ];
  it("refuses a request to fail a task unless the deployment allows fault injection", async () => {
    const refused = await coordinator({}).fetch(countJob("injected", { failFirstAttemptTaskId: "n2" }));
    assert.equal(refused.status, 400);
    assert.deepEqual(await refused.json(), {
      error: "failFirstAttemptTaskId is for tests: this deployment does not set WCOL_FAULT_INJECTION",
      errorClass: "bad_input",
    });
    const limits = (env: { WCOL_FAULT_INJECTION?: string }) => parseJobRequest(JSON.stringify({ jobId: "j", failFirstAttemptTaskId: "n2" }), jobLimits(env));
    assert.equal(limits({ WCOL_FAULT_INJECTION: "0" }).kind, "invalid");
    const allowed = limits({ WCOL_FAULT_INJECTION: "1" });
    assert.equal(allowed.kind === "ok" ? allowed.request.failTaskId : undefined, 2);
  });

  for (const [field, value] of mistyped) {
    it(`refuses ${field}: ${JSON.stringify(value)} as bad input, naming the field`, async () => {
      const response = await coordinator({}).fetch(countJob("mistyped", { [field]: value }));
      const text = await response.text();
      assert.equal(response.status, 400, text);
      const answer = JSON.parse(text) as { error: string; errorClass: string };
      assert.match(answer.error, new RegExp(field));
      assert.equal(answer.errorClass, "bad_input");
    });
  }

  it("refuses a URL source where none is allowed, with the status of its class", async () => {
    const body = JSON.stringify({ jobId: "url", sources: { t: { key: "https://example.com/flat.parquet" } }, sql: "SELECT COUNT(*) FROM t", output: { format: "json" } });
    const response = await coordinator({}).fetch(new Request("http://coordinator/jobs", { method: "POST", body }));
    const text = await response.text();
    assert.equal(response.status, 422, text);
    assert.deepEqual(JSON.parse(text), { error: "URL sources are disabled here (WCOL_URL_SOURCE_HOSTS is unset)", errorClass: "refused" });
  });

  it("answers text that no SQL is with 400, and SQL it may only not read with 422", async () => {
    const post = async (sql: string) => {
      const body = JSON.stringify({ jobId: "sql", sources: { t: { bucket: "output", key: "flat.parquet" } }, sql, output: { format: "json" } });
      const response = await coordinator({}).fetch(new Request("http://coordinator/jobs", { method: "POST", body }));
      return { status: response.status, ...((await response.json()) as { error: string; errorClass: string }) };
    };
    assert.deepEqual(await post("SELECT COUNT(*) FROM t WHERE a = 'x"), {
      status: 400,
      error: "plan job: invalid sql: unterminated string literal at 33",
      errorClass: "bad_input",
    });
    assert.deepEqual(await post("SELECT [a] FROM t"), {
      status: 422,
      error: "plan job: sql is not supported by the planner: unexpected character at 7",
      errorClass: "refused",
    });
  });

  it("takes a field that is null, or a count of 0, as left out", async () => {
    const unset = { maxNodes: 0, hashReducers: 0, targetGroupBytes: null, groupSpill: null, reducers: null, reducerInstance: null };
    const response = await coordinator({}).fetch(countJob("unset", unset));
    assert.equal(response.status, 200, await response.text());
  });

  it("answers a failed attempt with its own cause when recording it fails too", async () => {
    const store = (record: Partial<GraphJobRecord>) => {
      if (record.state === "completed") return "the commit was lost";
      return record.failedAttempts === 1 ? "storage is unavailable" : undefined;
    };
    const response = await coordinator({}, { store }).fetch(countJob("commit-failure"));
    const text = await response.text();
    // Storage's own failure, which WCOL did not class: another request may not meet it.
    assert.equal(response.status, 503, text);
    assert.deepEqual(JSON.parse(text), { jobId: "commit-failure", error: "the commit was lost", errorClass: "retryable" });
  });

  it("answers a repeated request with the first one's rows, which that one did not wait to store", async () => {
    let store: (failed: boolean) => void = () => undefined;
    const held = new Promise<boolean>((resolve) => (store = resolve));
    const jobs = coordinator({}, { put: (key) => key.endsWith("/result.json") && held });
    const first = (await (await jobs.fetch(countJob("twice"))).json()) as { rows: unknown[][] };
    assert.deepEqual(first.rows, [[4]]);
    const again = jobs.fetch(countJob("twice"));
    store(false);
    const second = (await (await again).json()) as { state: string; idempotent: boolean; result?: { rows: unknown[][] }; resultKept?: boolean };
    assert.equal(second.idempotent, true);
    assert.equal(second.state, "completed");
    assert.deepEqual(second.result?.rows, first.rows);
    assert.equal(second.resultKept, undefined);
  });

  it("says that a completed job's rows were not kept, when the write its request did not wait for failed", async () => {
    let store: (failed: boolean) => void = () => undefined;
    const held = new Promise<boolean>((resolve) => (store = resolve));
    const jobs = coordinator({}, { put: (key) => key.endsWith("/result.json") && held });
    const keyed = () => jobs.fetch(countJob("unkept", { idempotencyKey: "once" }));
    const first = (await (await keyed()).json()) as { rows: unknown[][] };
    assert.deepEqual(first.rows, [[4]]);
    store(true);
    // The request sent again, as docs/job-api.md tells a client to, and the job asked for.
    const asked = [await keyed(), await jobs.fetch(new Request("http://coordinator/jobs?jobId=unkept"))];
    for (const response of asked) {
      const status = (await response.json()) as { state: string; result?: unknown; resultKept?: boolean };
      assert.deepEqual([status.state, status.result, status.resultKept], ["completed", undefined, false]);
    }
  });

  it("answers a repeated idempotency key with the first one's rows, though no recovery file was written", async () => {
    const pending = new Promise<boolean>(() => undefined);
    for (const [jobId, unwritten] of [["pending", pending], ["refused", true]] as const) {
      let store: (failed: boolean) => void = () => undefined;
      const held = new Promise<boolean>((resolve) => (store = resolve));
      const put = (key: string) => (/\/(graph|descriptor)-/.test(key) ? unwritten : key.endsWith("/result.json") && held);
      const jobs = coordinator({}, { put });
      const keyed = () => jobs.fetch(countJob(jobId, { idempotencyKey: "once" }));
      const first = (await (await keyed()).json()) as { rows: unknown[][] };
      assert.deepEqual(first.rows, [[4]]);
      const again = keyed();
      store(false);
      const second = (await (await again).json()) as { jobId: string; idempotent: boolean; result?: { rows: unknown[][] } };
      assert.equal(second.idempotent, true);
      assert.equal(second.jobId, jobId);
      assert.deepEqual(second.result?.rows, first.rows);
    }
  });

  it("reads the clock once for a job: when it was accepted, unless the request says when", async () => {
    const jobs = coordinator({});
    const ask = async (jobId: string, fields: Record<string, unknown>) => {
      const sql = "SELECT CURRENT_TIMESTAMP AS at FROM t LIMIT 1";
      const response = await jobs.fetch(countJob(jobId, { sql, ...fields }));
      const answer = (await response.json()) as { idempotent?: boolean; rows?: string[][]; result?: { rows: string[][] } };
      return { idempotent: answer.idempotent, at: (answer.rows ?? answer.result?.rows)?.[0]?.[0] };
    };
    const before = Date.now();
    const first = await ask("clock", { idempotencyKey: "clock" });
    const at = Date.parse(`${first.at?.replace(" ", "T").replace("+00", "")}Z`);
    assert.ok(before <= at && at <= Date.now(), first.at);
    await new Promise((resolve) => setTimeout(resolve, 2));
    assert.deepEqual(await ask("clock", { idempotencyKey: "clock" }), { idempotent: true, at: first.at });
    assert.notEqual((await ask("later", {})).at, first.at);
    assert.equal((await ask("told", { now: 1_500_000 })).at, "1970-01-01 00:00:01.5+00");
  });

  it("answers a job id used before, sent again with an idempotency key, with 409", async () => {
    const jobs = coordinator({});
    assert.equal((await jobs.fetch(countJob("taken"))).status, 200);
    const response = await jobs.fetch(countJob("taken", { idempotencyKey: "new-key" }));
    const text = await response.text();
    assert.equal(response.status, 409, text);
    assert.deepEqual(JSON.parse(text), { error: "job id was used with a different request", errorClass: "bad_input" });
  });

  it("answers an idempotency key used before with another request with 409", async () => {
    const jobs = coordinator({});
    assert.equal((await jobs.fetch(countJob("first", { idempotencyKey: "key" }))).status, 200);
    const response = await jobs.fetch(countJob("second", { idempotencyKey: "key" }));
    const text = await response.text();
    assert.equal(response.status, 409, text);
    assert.deepEqual(JSON.parse(text), { error: "idempotency key was used with a different request", errorClass: "bad_input" });
  });

  it("sends a job that comes while another is admitted to run apart, and its repeats, and takes the next", async () => {
    const jobs = coordinator({});
    const status = async (jobId: string) => (await jobs.fetch(countJob(jobId))).status;
    const [first, second] = await Promise.all([status("first"), status("second")]);
    assert.deepEqual([first, second], [200, RUN_APART]);
    // It may have run apart by now: here it would run twice.
    assert.equal(await status("second"), RUN_APART);
    assert.equal(await status("third"), 200);
  });

  it("answers a job it does not hold with 404", async () => {
    for (const path of ["/jobs?jobId=none", "/jobs/live?jobId=none"]) {
      const response = await coordinator({}).fetch(new Request(`http://coordinator${path}`));
      assert.equal(response.status, 404);
      assert.deepEqual(await response.json(), { error: "unknown job", errorClass: "bad_input" });
    }
  });

  it("drops the instance it planned on when the request starts no job", async () => {
    const wasm = trackedWasm();
    const ctx = memoryContext(wasm);
    const count = { jobId: "held", sources: { t: { bucket: "output", key: "flat.parquet" } }, sql: "SELECT COUNT(*) FROM t", output: { format: "json" } };
    const submit = async (body: Record<string, unknown>) => {
      const parsed = parseJobRequest(JSON.stringify(body), jobLimits({}));
      assert.equal(parsed.kind, "ok");
      return parsed.kind === "ok" ? (await submitGraphJob(ctx, parsed.request)).status : 0;
    };
    assert.equal(await submit(count), 200);
    for (const [body, status] of [
      // The same request again, which its job answers.
      [count, 200],
      // The job's id with another request.
      [{ ...count, maxNodes: 1 }, 409],
      // A URL source, which this deployment does not read.
      [{ ...count, sources: { t: { key: "https://example.com/flat.parquet" } } }, 422],
    ] as const) {
      assert.equal(await submit(body), status);
      assert.equal(wasm.held(), false, `after ${status}`);
    }
  });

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
