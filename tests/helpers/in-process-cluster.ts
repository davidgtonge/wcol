/**
 * A job's Durable Objects in this process, as one isolate would hold them: coordinators,
 * nodes and container reducers behind fake namespaces, over an in-memory R2 bucket, with
 * native-reducer containers run as local processes.
 */
import { spawn, type ChildProcess } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { DuckDBInstance } from "@duckdb/node-api";
import { WcolCoordinator } from "../../cloudflare/src/coordinator/coordinator.ts";
import { jobKey } from "../../cloudflare/src/coordinator/record.ts";
import { WcolNode } from "../../cloudflare/src/node/node.ts";
import { askJob, submitJob } from "../../cloudflare/src/job-objects.ts";
import { WcolReducer } from "../../cloudflare/src/node/reducer-container.ts";
import { installCoordinatorWasm, installNodeWasm, instantiateWorkerWasm } from "../../cloudflare/src/wasm.ts";
import type { R2GetOptions, R2PutOptions } from "../../src/runtime/host/ports/r2-bucket.ts";
import { createMemoryR2SpillBucket } from "./memory-r2-spill-bucket.ts";

const root = path.resolve(path.dirname(new URL(import.meta.url).pathname), "../..");
const wasmDir = path.join(root, "rust/target/wasm32-unknown-unknown/release");
export const reducerBin = path.join(root, "rust/target/debug/wcol-reducer-server");

/** Each Worker's module, compiled once as its entry's bundled import is. */
export const workerModules = {
  node: new WebAssembly.Module(fs.readFileSync(path.join(wasmDir, "wcol_node.wasm"))),
  coordinator: new WebAssembly.Module(fs.readFileSync(path.join(wasmDir, "wcol_coordinator.wasm"))),
};

/** Install both Worker loaders as the entries do: a fresh instance for each object. */
export function installWorkerWasm(): void {
  installNodeWasm(() => instantiateWorkerWasm(workerModules.node, "node"));
  installCoordinatorWasm(() => instantiateWorkerWasm(workerModules.coordinator, "coordinator"));
}

/** The source table's key in the job bucket. */
export const SOURCE = "t.parquet";

/** A Parquet file of `select`'s rows, in many small row groups so each scan makes many reads. */
export async function parquetOf(select: string, dir: string, codec = "SNAPPY"): Promise<Uint8Array> {
  const file = path.join(dir, SOURCE);
  const duck = await (await DuckDBInstance.create(":memory:")).connect();
  await duck.run(`COPY (${select}) TO '${file}' (FORMAT PARQUET, COMPRESSION ${codec}, ROW_GROUP_SIZE 2048)`);
  return new Uint8Array(fs.readFileSync(file));
}

export type Slow = { readMs: number; stopAfter?: number; spillReadMs?: number };

const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

/**
 * The job's R2 bucket: in memory, one etag for every object. Each ranged read of the source
 * takes `readMs`, or never answers once `stopAfter` reads have been served; each read of a
 * spilled run takes `spillReadMs`. `lastSourceRead` is when the scans last read.
 */
export function jobBucket(source: Uint8Array, slow: Slow = { readMs: 0 }) {
  const memory = createMemoryR2SpillBucket();
  memory.objects.set(SOURCE, source);
  let reads = 0;
  const etag = "v1";
  return {
    ...memory,
    objects: memory.objects,
    lastSourceRead: 0,
    async head(key: string) {
      const bytes = memory.objects.get(key);
      return bytes ? { size: bytes.byteLength, etag, arrayBuffer: async () => new ArrayBuffer(0), text: async () => "" } : null;
    },
    async get(key: string, options?: R2GetOptions) {
      if (key === SOURCE && options?.range) {
        reads += 1;
        if (slow.stopAfter !== undefined && reads > slow.stopAfter) return new Promise<never>(() => undefined);
        await sleep(slow.readMs);
        this.lastSourceRead = Date.now();
      }
      if (key.includes("/wcol-spill/")) await sleep(slow.spillReadMs ?? 0);
      const object = await memory.get(key, options);
      return object && { ...object, size: memory.objects.get(key)?.byteLength, etag };
    },
    async put(key: string, value: string | Uint8Array | ReadableStream, options?: R2PutOptions) {
      if (options?.onlyIf?.etagDoesNotMatch === "*" && memory.objects.has(key)) return null;
      const put = await memory.put(key, value);
      return put && { ...put, etag };
    },
  };
}

/** Objects by name, made on first use, as a Durable Object namespace hands them out. */
function namespace<T>(make: (name: string) => T) {
  const objects = new Map<string, T>();
  return {
    idFromName: (name: string) => name,
    get(id: string): T {
      let object = objects.get(id);
      if (!object) objects.set(id, (object = make(id)));
      return object;
    },
  };
}

let nextPort = 20_000 + Math.floor(Math.random() * 10_000);

/**
 * A port for the next native reducer. Below 32768, where Linux takes the ports of outgoing
 * connections from: this process has many open, and a reducer cannot listen on one's port.
 */
export const reducerPort = () => nextPort++;

/** Containers that run the native reducer as a local process; `stop` ends every one. */
export function nativeContainers(spillRoot: string) {
  const children = new Set<ChildProcess>();
  const container = () => {
    let child: ChildProcess | undefined;
    let exited = Promise.resolve();
    let base = "";
    return {
      images: { reducer: "reducer" },
      get running() {
        return child !== undefined && child.exitCode === null && child.signalCode === null;
      },
      start() {
        const port = reducerPort();
        base = `http://127.0.0.1:${port}`;
        const spillDir = fs.mkdtempSync(path.join(spillRoot, "reducer-"));
        const started = spawn(reducerBin, [], { env: { ...process.env, PORT: String(port), TMPDIR: spillDir }, stdio: "inherit" });
        exited = new Promise((resolve) => started.once("exit", () => resolve()));
        children.add(started);
        child = started;
      },
      monitor: () => exited,
      async destroy() {
        child?.kill();
        await exited;
      },
      async setInactivityTimeout() {},
      getTcpPort: () => ({
        fetch(url: string, init?: RequestInit) {
          const { pathname, search } = new URL(url);
          const streaming = init?.body instanceof ReadableStream ? { duplex: "half" } : {};
          return fetch(`${base}${pathname}${search}`, { ...init, ...streaming } as RequestInit);
        },
      }),
    };
  };
  return {
    container,
    /** How many have been started. */
    started: () => children.size,
    stop() {
      for (const child of children) child.kill();
    },
  };
}

type WaitUntil = (work: Promise<unknown>) => void;

/**
 * A coordinator whose object can die: while `gone`, it records nothing of its job. `record` and
 * `expire` read the job's stored record and end its lease, as time would; `transactions` counts
 * its writes, as each write of a job's record is one.
 */
export function mortalCoordinator(jobId: string) {
  const life = { gone: false, transactions: 0 };
  let stored: DurableObjectStorage | undefined;
  const storage = (): DurableObjectStorage => {
    if (!stored) throw new Error("the coordinator has not started");
    return stored;
  };
  class Mortal extends WcolCoordinator {
    constructor(state: DurableObjectState, env: never) {
      const transaction = state.storage.transaction.bind(state.storage);
      state.storage.transaction = ((run: Parameters<typeof transaction>[0]) => {
        if (life.gone) return Promise.reject(new Error("this object is gone"));
        life.transactions += 1;
        return transaction(run);
      }) as typeof transaction;
      stored = state.storage;
      super(state, env);
    }
  }
  const record = async (): Promise<Record<string, unknown>> => ((await storage().get(jobKey(jobId))) as Record<string, unknown> | undefined) ?? {};
  const expire = async () => storage().put(jobKey(jobId), { ...(await record()), leaseUntil: 0 });
  return { life, Mortal, record, expire };
}

/** A coordinator object's storage: rows and an alarm that never fires (no recovery here). */
function coordinatorState(waitUntil: WaitUntil): DurableObjectState {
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
  const storage = {
    ...store,
    transaction: <T>(run: (txn: typeof store) => Promise<T>) => run(store),
    getAlarm: async () => null,
    deleteAlarm: async () => {},
    deleteAll: async () => rows.clear(),
  };
  return { storage, waitUntil } as unknown as DurableObjectState;
}

/** Each object's alarm, by its name: storage outlives the instance that wrote it. None fires here. */
type Alarms = Map<string, number>;

/** A node or container-reducer object's state. */
function taskState(name: string, alarms: Alarms, waitUntil: WaitUntil, container?: unknown): DurableObjectState {
  const rows = new Map<string, unknown>();
  return {
    id: { toString: () => name },
    storage: {
      get: async (key: string) => rows.get(key),
      put: async (key: string, value: unknown) => void rows.set(key, value),
      setAlarm: async (at: number) => void alarms.set(name, at),
      getAlarm: async () => alarms.get(name) ?? null,
      deleteAlarm: async () => void alarms.delete(name),
    },
    container,
    waitUntil,
    abort() {},
  } as unknown as DurableObjectState;
}

/** A call on its way to a node object, `prepareTask` apart. */
export type BeforeCall = (call: { name: string; method: string; params: unknown }) => Promise<void> | void;

/**
 * Node objects by name. A stub's calls reach the object's current instance, a `prepareTask`
 * after `prepareMs`, and any call once `before` it has settled, or not at all if that fails. When `replaced` says so of an object whose `prepareTask` has returned, a
 * new instance on the same storage takes its later calls, and the one that was prepared runs
 * on: nothing tells its caller.
 */
function nodeNamespace(make: (name: string) => WcolNode, replaced: (name: string) => boolean, prepareMs: number, before: BeforeCall | undefined) {
  const instances = new Map<string, WcolNode>();
  const current = (name: string): WcolNode => {
    const instance = instances.get(name) ?? make(name);
    instances.set(name, instance);
    return instance;
  };
  const prepareTask = async (name: string, params: Parameters<WcolNode["prepareTask"]>[0]) => {
    if (prepareMs > 0) await sleep(prepareMs);
    const handle = await current(name).prepareTask(params);
    if (replaced(name)) instances.delete(name);
    return handle;
  };
  return {
    idFromName: (name: string) => name,
    get: (name: string) =>
      new Proxy({} as WcolNode, {
        get(_, method) {
          if (method === "prepareTask") return (params: Parameters<WcolNode["prepareTask"]>[0]) => prepareTask(name, params);
          const instance = current(name);
          const call: unknown = Reflect.get(instance, method);
          if (typeof call !== "function") return call;
          if (!before) return call.bind(instance);
          return async (params: unknown) => {
            await before({ name, method: String(method), params });
            return call.call(instance, params);
          };
        },
      }),
  };
}

type CoordinatorClass = new (state: DurableObjectState, env: never) => { fetch(request: Request): Promise<Response>; alarm?(): Promise<void> };

/** One coordinator per job id, wired to nodes and reducers by their bindings. */
export function inProcessCluster(
  output: ReturnType<typeof jobBucket>,
  options: {
    env?: Record<string, string>;
    containers?: ReturnType<typeof nativeContainers>;
    Coordinator?: CoordinatorClass;
    /** Which node objects lose their instance once prepared (see `nodeNamespace`); none unless set. */
    replaced?: (name: string) => boolean;
    /** How long each node's `prepareTask` is on its way; edges can overtake it. */
    prepareMs?: number;
    /** What each call of a node waits for on its way (see `nodeNamespace`). */
    before?: BeforeCall;
  } = {},
) {
  // A test deployment: its jobs may ask for a task to fail (`failFirstAttemptTaskId`).
  const env: Record<string, unknown> = { OUTPUT: output, WCOL_JOB_SYNC_MS: "120000", WCOL_FAULT_INJECTION: "1", ...options.env };
  const Coordinator = options.Coordinator ?? WcolCoordinator;
  const kept: Promise<unknown>[] = [];
  const waitUntil: WaitUntil = (work) => void kept.push(work);
  const coordinators = namespace(() => new Coordinator(coordinatorState(waitUntil), env as never));
  /** Heartbeat calls on a coordinator from node objects and from container-reducer objects. */
  const beats = { node: 0, reducer: 0 };
  const beatingAs = (kind: keyof typeof beats) => ({
    idFromName: coordinators.idFromName,
    get: (id: string) =>
      new Proxy(coordinators.get(id), {
        get(target, name) {
          if (name === "heartbeat") beats[kind] += 1;
          return Reflect.get(target, name);
        },
      }),
  });
  env.WCOL_COORDINATOR = coordinators;
  // Apart: a slot's node and its container reducer have one name.
  const alarms: Alarms = new Map();
  const reducerAlarms: Alarms = new Map();
  env.WCOL_NODE = nodeNamespace(
    (name) => new WcolNode(taskState(name, alarms, waitUntil), { ...env, WCOL_COORDINATOR: beatingAs("node") } as never),
    options.replaced ?? (() => false),
    options.prepareMs ?? 0,
    options.before,
  );
  env.WCOL_REDUCER_CONTAINER = namespace(
    (name) => new WcolReducer(taskState(name, reducerAlarms, waitUntil, options.containers?.container()), { ...env, WCOL_COORDINATOR: beatingAs("reducer") } as never),
  );
  return {
    beats,
    /** The node and container-reducer objects that hold a task: each has its alarm set until it lets go. */
    holding: () => [...alarms.keys(), ...reducerAlarms.keys()].sort(),
    /** Resolves once everything the objects gave `waitUntil` has settled, and what that started. */
    async idle() {
      for (let work = kept.splice(0); work.length > 0; work = kept.splice(0)) await Promise.allSettled(work);
    },
    /** `POST /jobs` on the job's coordinator: its status and JSON answer. */
    async submit(body: Record<string, unknown> & { jobId: string }) {
      const request = new Request("http://coordinator/jobs", { method: "POST", body: JSON.stringify(body) });
      const response = await coordinators.get(body.jobId).fetch(request);
      return { status: response.status, body: JSON.parse(await response.text()) as Record<string, unknown> };
    },
    /** `POST /jobs` as the front Worker takes it: on the shared objects if they are free. */
    async post(body: Record<string, unknown> & { jobId: string }) {
      const response = await submitJob({ WCOL_COORDINATOR: coordinators as never }, body.jobId, body);
      return { status: response.status, body: JSON.parse(await response.text()) as Record<string, unknown> };
    },
    /** `GET /jobs/:id` as the front Worker takes it. */
    async ask(jobId: string) {
      const response = await askJob({ WCOL_COORDINATOR: coordinators as never }, jobId, "/jobs");
      return { status: response.status, body: JSON.parse(await response.text()) as Record<string, unknown> };
    },
    /** The job's recovery alarm, as it fires. */
    async alarm(jobId: string) {
      await coordinators.get(jobId).alarm?.();
    },
    /** `GET /jobs` on the job's coordinator: its record. */
    async status(jobId: string) {
      const response = await coordinators.get(jobId).fetch(new Request(`http://coordinator/jobs?jobId=${jobId}`));
      return JSON.parse(await response.text()) as Record<string, unknown>;
    },
  };
}
