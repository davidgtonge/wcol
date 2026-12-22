/**
 * The coordinator Worker entry compiles its module once per isolate and gives each
 * coordinator object its own instance, dropped after each attempt: a trap in one job must
 * reach neither another job in that isolate nor the same job's next attempt. The isolate
 * outlives them all, and holds no ended attempt's memory. The real entry is bundled as the
 * Worker build bundles it, and its objects run in this process.
 */
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { strict as assert } from "node:assert";
import { after, before, describe, it } from "node:test";
import { build, type Plugin } from "esbuild";
import { stillHeld } from "./helpers/collect-garbage.ts";
import { inProcessCluster, installWorkerWasm, jobBucket, parquetOf, SOURCE, workerModules } from "./helpers/in-process-cluster.ts";

const root = path.resolve(path.dirname(new URL(import.meta.url).pathname), "..");

// Nodes in this process load their Wasm as the node entry does.
installWorkerWasm();

/** Coordinator instances made so far, and whether the next one traps when it opens a graph. */
const coordinatorInstances = { made: 0, poisonNext: false };
/** The memory of every instance made, coordinators' and nodes', for as long as anything holds it. */
const memories: WeakRef<WebAssembly.Memory>[] = [];

/**
 * An instance whose stream pool can never open again, as after a trap mid-call: every later
 * `wcs_sp_open_graph` throws. Planning exports still work.
 */
function poisoned(instance: WebAssembly.Instance): WebAssembly.Instance {
  const trap = () => {
    throw new WebAssembly.RuntimeError("unreachable");
  };
  return { exports: { ...instance.exports, wcs_sp_open_graph: trap } } as WebAssembly.Instance;
}

const instantiate = WebAssembly.instantiate.bind(WebAssembly);
WebAssembly.instantiate = (async (source: WebAssembly.Module, imports?: WebAssembly.Imports) => {
  const instance = await instantiate(source, imports);
  memories.push(new WeakRef(instance.exports.memory as WebAssembly.Memory));
  if (source !== workerModules.coordinator) return instance;
  coordinatorInstances.made += 1;
  if (!coordinatorInstances.poisonNext) return instance;
  coordinatorInstances.poisonNext = false;
  return poisoned(instance);
}) as typeof WebAssembly.instantiate;

/** The coordinator entry, its `.wasm` import bound to the compiled module above. */
async function bundledCoordinatorEntry(dir: string) {
  (globalThis as { __coordinatorModule?: WebAssembly.Module }).__coordinatorModule = workerModules.coordinator;
  const stubs: Plugin = {
    name: "worker-imports",
    setup(stub) {
      stub.onResolve({ filter: /^cloudflare:workers$/ }, () => ({ path: path.join(root, "cloudflare/workers-stub.ts") }));
      stub.onResolve({ filter: /\.wasm$/ }, (args) => ({ path: args.path, namespace: "compiled-module" }));
      stub.onLoad({ filter: /.*/, namespace: "compiled-module" }, () => ({ contents: "export default globalThis.__coordinatorModule;" }));
      stub.onResolve({ filter: /\.html$/ }, (args) => ({ path: args.path, namespace: "no-console" }));
      stub.onLoad({ filter: /.*/, namespace: "no-console" }, () => ({ contents: 'export default "";' }));
    },
  };
  const outfile = path.join(dir, "coordinator-entry.mjs");
  await build({
    entryPoints: [path.join(root, "cloudflare/src/coordinator/entry.ts")],
    outfile,
    bundle: true,
    format: "esm",
    platform: "node",
    target: "es2022",
    logLevel: "warning",
    loader: { ".wcol": "binary" },
    define: { __RECORDINGS__: "{}", __CONSOLE_CSP__: '""' },
    plugins: [stubs],
  });
  return (await import(pathToFileURL(outfile).href)) as { WcolCoordinator: NonNullable<Parameters<typeof inProcessCluster>[1]>["Coordinator"] };
}

const KEYS = 20;
const ROWS = 40_000;
const job = (jobId: string) => ({
  jobId,
  sources: { t: { bucket: "output", key: SOURCE } },
  sql: "SELECT k, COUNT(*) AS c FROM t GROUP BY k ORDER BY k",
  output: { format: "json" },
  maxNodes: 2,
  minBytesPerNode: 1,
  hashReducers: 2,
  reducers: "node",
});
const counts = Array.from({ length: KEYS }, (_, k) => [k, ROWS / KEYS]);

let dir: string;
let source: Uint8Array;
let entry: Awaited<ReturnType<typeof bundledCoordinatorEntry>>;

before(async () => {
  dir = fs.mkdtempSync(path.join(os.tmpdir(), "wcol-coordinator-wasm-"));
  source = await parquetOf(`SELECT (i % ${KEYS})::INTEGER AS k FROM range(${ROWS}) r(i)`, dir);
  entry = await bundledCoordinatorEntry(dir);
});

after(() => {
  fs.rmSync(dir, { recursive: true, force: true });
});

describe("coordinator Wasm instances", () => {
  it("keeps a trap in one job's instance from the next attempt and from other jobs", { timeout: 60_000 }, async () => {
    const jobs = inProcessCluster(jobBucket(source), { Coordinator: entry.WcolCoordinator });
    const rowsOf = (body: Record<string, unknown>) => (body.rows as unknown[][]).map((row) => row.map(Number));

    // Job A plans and runs its first attempt on an instance that traps in its finalizer; its
    // second attempt must get a fresh one.
    coordinatorInstances.poisonNext = true;
    const a = await jobs.submit(job("job-a"));
    assert.equal(a.status, 200, JSON.stringify(a.body).slice(0, 500));
    assert.deepEqual(rowsOf(a.body), counts);

    const b = await jobs.submit(job("job-b"));
    assert.equal(b.status, 200, JSON.stringify(b.body).slice(0, 500));
    assert.deepEqual(rowsOf(b.body), counts);

    // A's trapping instance, a fresh one for its retry, and B's own.
    assert.equal(coordinatorInstances.made, 3);
  });

  it("holds no memory of an attempt that has ended, whichever way it ran", { timeout: 60_000 }, async () => {
    const jobs = inProcessCluster(jobBucket(source), { Coordinator: entry.WcolCoordinator });
    memories.length = 0;
    const submit = async (jobId: string, more: Record<string, unknown> = {}) => {
      const { status, body } = await jobs.submit({ ...job(jobId), ...more });
      assert.equal(status, 200, JSON.stringify(body).slice(0, 500));
      return body;
    };
    await submit("held-hash");
    // One task, on the coordinator's own slot.
    assert.equal((await submit("held-local", { sql: "SELECT SUM(k) AS s FROM t", maxNodes: 1, hashReducers: 1 })).nodeCount, 1);
    // An attempt that traps, and the one after it.
    coordinatorInstances.poisonNext = true;
    await submit("held-trapped");
    // On full hits a coordinator's is 15.5 MiB: nine kept ones pass an isolate's limit, which resets it.
    assert.equal(await stillHeld(memories), 0, `of ${memories.length} instances`);
  });
});
