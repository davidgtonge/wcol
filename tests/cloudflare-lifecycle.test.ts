import { strict as assert } from "node:assert";
import { describe, it } from "node:test";
import { graphOf, loadPrepared } from "../cloudflare/src/coordinator/plan.ts";
import { publishModel, publishParquet, publishedPointerMatches } from "../cloudflare/src/coordinator/publish.ts";
import { graphObjectKey, type GraphJobRecord, type JobDescriptor } from "../cloudflare/src/coordinator/record.ts";
import { abortAttemptOnNode, acceptEdgeOnNode, completeScanOnNode, refuseScanEdge, sealInputsOnNode } from "../cloudflare/src/node/reducer.ts";
import { WcolNode } from "../cloudflare/src/node/node.ts";
import { WcolReducer } from "../cloudflare/src/node/reducer-container.ts";
import { destinationForPort } from "../cloudflare/src/node/scan.ts";
import { createPoolInputLatch } from "../src/runtime/host/pool-streams.ts";
import {
  NODE_HASH_LEASE_MS,
  alarmDue,
  claimNode,
  releaseNode,
  touchNodeLease,
} from "../cloudflare/src/node/session.ts";
import { emptyHashIngress, type HashIngressHolder } from "../cloudflare/src/node/types.ts";
import { createHostBytes } from "../src/runtime/host/host-bytes.ts";
import { WIRE_TAG_FOOTER_ROWS } from "../src/runtime/execution-graph.ts";
import { openJob, type StoredJob } from "./helpers/job-record.ts";
import { createMemoryR2SpillBucket } from "./helpers/memory-r2-spill-bucket.ts";

describe("node execution lease", () => {
  it("rejects a second execution and ignores a stale release", () => {
    const now = 1_000;
    const first = claimNode({ kind: "unclaimed" }, 1, { jobId: "job", executionAttempt: 1 }, now);
    assert.throws(() => claimNode(first, 2, { jobId: "other", executionAttempt: 1 }), /node is executing job attempt 1/);
    const second = claimNode(releaseNode(first, 1, "stream settled", now).hold, 2, { jobId: "job", executionAttempt: 2 }, now);
    const stale = releaseNode(second, first.execution.id, "stream settled", now);
    assert.equal(stale.released, null);
    assert.equal(stale.hold, second);
    const ended = releaseNode(second, second.execution.id, "stream settled", now);
    assert.equal(ended.released, second);
    assert.equal(ended.hold.kind, "released");
  });

  it("keeps a progressing reducer past the original alarm", () => {
    const now = 5_000;
    const held = claimNode({ kind: "unclaimed" }, 1, { jobId: "job", executionAttempt: 1 }, now);
    const alarmAt = now + NODE_HASH_LEASE_MS;
    assert.equal(alarmDue(held, null), alarmAt);
    touchNodeLease(held.execution, alarmAt - 1);
    assert.equal(alarmDue(held, null), alarmAt - 1 + NODE_HASH_LEASE_MS);
  });

  it("does not abort a different attempt", () => {
    let aborted = false;
    const holder = {
      session: {
        jobId: "live",
        executionAttempt: 2,
        latch: {
          abort() {
            aborted = true;
          },
        },
      },
    } as unknown as HashIngressHolder;
    abortAttemptOnNode(holder, { jobId: "old", executionAttempt: 1, error: "stale" });
    assert.equal(aborted, false);
    assert.equal(holder.session?.jobId, "live");
  });
});

describe("a task prepared on a node", () => {
  it("is refused when its attempt was aborted while the node's alarm was being set", async () => {
    const state = { abort: async (): Promise<unknown> => undefined };
    const storage = { setAlarm: () => state.abort(), deleteAlarm: async () => undefined };
    const node = new WcolNode({ id: "node", storage, waitUntil: () => undefined } as unknown as DurableObjectState, {} as never);
    const attempt = { jobId: "job", executionAttempt: 1, step: 0 };
    state.abort = () => node.abortAttempt({ ...attempt, error: "superseded" });
    const params = { ...attempt, deployId: "", heartbeatMs: 1_000, taskId: 1, slot: 1, program: new Uint8Array(), sources: [], inputs: 1, output: { kind: "body" as const } };
    await assert.rejects(node.prepareTask(params), /attempt 1 of job was released on this node before its task was prepared/);
  });
});

describe("hash scan ports", () => {
  it("routes by partition id and rejects an unknown port", () => {
    const destinations = [{ partition: 2, slot: 9 }, { partition: 0, slot: 4 }];
    assert.equal(destinationForPort(destinations, 0).slot, 4);
    assert.throws(() => destinationForPort(destinations, 1), /missing destination 1/);
  });
});

/** A scan edge that records whether the reducer read it to its end or cancelled it. */
function edgeStream(chunks: number) {
  const seen = { pulled: 0, cancelled: false };
  const stream = new ReadableStream<Uint8Array>({
    pull(controller) {
      if (seen.pulled === chunks) return controller.close();
      seen.pulled += 1;
      controller.enqueue(new Uint8Array(4096));
    },
    cancel() {
      seen.cancelled = true;
    },
  });
  return { stream, seen };
}

/** The hash session of `job`'s attempt `executionAttempt`, with one input. */
function heldIngress(executionAttempt: number): HashIngressHolder {
  return { ...emptyHashIngress(), session: { jobId: "job", executionAttempt, latch: createPoolInputLatch(1), hostBytes: createHostBytes() } };
}

/** A node on which a task of a job's step 0 is about to end: its output, and the work that ends it there. */
async function endingNode() {
  const work: Promise<unknown>[] = [];
  const waitUntil = (promise: Promise<unknown>) => void work.push(promise);
  const storage = { setAlarm: async () => undefined, deleteAlarm: async () => undefined };
  const node = new WcolNode({ id: "node", storage, waitUntil } as unknown as DurableObjectState, {} as never);
  // A task with no program ends as soon as it is prepared.
  const empty = { taskId: 1, slot: 1, program: new Uint8Array(), sources: [], inputs: 1, output: { kind: "body" as const } };
  const { body } = await node.prepareTask({ jobId: "job", executionAttempt: 1, step: 0, deployId: "", heartbeatMs: 1_000, ...empty });
  return { node, output: new Response(body).arrayBuffer(), ended: Promise.all(work) };
}

describe("a reducer that ends", () => {
  it("takes its seal at any moment of its end", async () => {
    for (let ticks = 0; ticks < 20; ticks++) {
      const { node, output } = await endingNode();
      await output;
      for (let tick = 0; tick < ticks; tick++) await Promise.resolve();
      await node.sealInputs({ jobId: "job", executionAttempt: 1, step: 0 });
    }
  });
});

describe("refused scan edges", () => {
  it("are read to their end, not cancelled: a cancelled RPC stream leaves the call open", async () => {
    const { stream, seen } = edgeStream(3);
    refuseScanEdge(stream);
    await new Promise((resolve) => setTimeout(resolve, 0));
    assert.equal(seen.pulled, 3);
    assert.equal(seen.cancelled, false);
  });

  it("a stale attempt's edge, completion and seal are refused, its stream left whole for the refusal", async () => {
    const holder = heldIngress(2);
    const stale = { jobId: "job", executionAttempt: 1, step: undefined, scanTaskId: 0, scanIndex: 0, partition: 0 };
    const { stream, seen } = edgeStream(1);
    await assert.rejects(acceptEdgeOnNode(holder, { ...stale, stream }), /stale hash attempt job@1; have job@2/);
    assert.deepEqual([stream.locked, seen.cancelled], [false, false]);
    assert.throws(() => completeScanOnNode(holder, stale), /stale hash attempt/);
    assert.throws(() => sealInputsOnNode(holder, stale), /stale hash attempt/);
  });

  it("a duplicate edge fails with its stream left whole for the refusal", async () => {
    const holder = heldIngress(1);
    const params = { jobId: "job", executionAttempt: 1, step: undefined, scanTaskId: 0, scanIndex: 0, partition: 0 };
    const first = edgeStream(1);
    void acceptEdgeOnNode(holder, { ...params, stream: first.stream });
    const second = edgeStream(2);
    await assert.rejects(acceptEdgeOnNode(holder, { ...params, stream: second.stream }), /duplicate acceptScanEdge/);
    assert.equal(second.seen.cancelled, false);
    assert.equal(second.stream.locked, false);
    refuseScanEdge(second.stream);
    await new Promise((resolve) => setTimeout(resolve, 0));
    assert.equal(second.seen.pulled, 2);
  });

  it("are read to their end by a container reducer aborted before its container is up", async () => {
    const storage = { setAlarm: async () => undefined, deleteAlarm: async () => undefined };
    const state = { container: { running: false }, storage, waitUntil: () => undefined };
    const reducer = new WcolReducer(state as unknown as DurableObjectState, {} as never);
    const attempt = { jobId: "job", executionAttempt: 1 };
    const { stream, seen } = edgeStream(3);
    const accepted = reducer.acceptEdge({ ...attempt, step: undefined, scanTaskId: 0, scanIndex: 0, partition: 0, stream });
    await reducer.abortAttempt({ ...attempt, error: "another scan failed" });
    await assert.rejects(accepted, /attempt aborted: another scan failed/);
    await new Promise((resolve) => setTimeout(resolve, 0));
    assert.deepEqual(seen, { pulled: 3, cancelled: false });
  });

  it("are refused by a node their step ended on, and wait on it for a later step's reducer", { timeout: 10_000 }, async () => {
    const { node, ended } = await endingNode();
    // Its body ends first; the node has ended the step once this work is done.
    await ended;
    const attempt = { jobId: "job", executionAttempt: 1 };
    const sendEdge = (step: number) =>
      node.acceptEdge({ ...attempt, step, scanTaskId: 0, scanIndex: 0, partition: 0, stream: edgeStream(1).stream });
    await assert.rejects(sendEdge(0), /not the active node session/);
    const early = sendEdge(1);
    const settled = early.then(() => "accepted", () => "refused");
    assert.equal(await Promise.race([settled, new Promise((resolve) => setTimeout(resolve, 20, "waiting"))]), "waiting");
    await node.abortAttempt(attempt);
    await assert.rejects(early, /aborted or superseded/);
  });
});

describe("job publication", () => {
  it("keeps each submission's graph at its own digest", () => {
    assert.equal(graphObjectKey("job", "abc"), "_jobs/job/graph-abc.bin");
    assert.notEqual(graphObjectKey("job", "abc"), graphObjectKey("job", "def"));
  });

  it("does not complete a job when the pointer conditional put loses", async () => {
    const record = runningRecord();
    let stored = record as StoredJob;
    const ctx = fakeCtx(stored, (next) => {
      stored = next;
    }, async (_key, options) => (options?.onlyIf ? null : { etag: "manifest" }), async () =>
      JSON.stringify({ jobId: "other", parts: [{ attempt: 1, objectKey: "old", bytes: 1 }] }),
    );
    await assert.rejects(
      () => publishParquet(ctx, record, { kind: "parquet", bucket: "output", prefix: "out/" }, [part()], 1),
      /published pointer out\/_manifest.json already exists/,
    );
    assert.equal(stored.state, "running");
  });

  it("adopts a pointer that already names this attempt", async () => {
    const record = runningRecord();
    let stored = record as StoredJob;
    const manifest = {
      jobId: "job",
      attempt: 1,
      parts: [{ attempt: 1, objectKey: "out/part.parquet", bytes: 3, taskId: 1 }],
    };
    const ctx = fakeCtx(stored, (next) => {
      stored = next;
    }, async () => null, async () => JSON.stringify(manifest));
    assert.equal(publishedPointerMatches(JSON.stringify(manifest), "job", 1), true);
    await publishParquet(ctx, record, { kind: "parquet", bucket: "output", prefix: "out/" }, [part()], 1);
    assert.equal(stored.state, "completed");
    assert.equal(stored.manifestKey, "_jobs/job/a1/manifest.json");
  });

  it("publishes model artifacts create-once and records status metadata", async () => {
    const record = runningRecord({ kind: "model" });
    let stored = record as StoredJob;
    const created = fakeCtx(stored, (next) => { stored = next; }, async () => ({ etag: "model" }), async () => "");
    await publishModel(created, record, 1, { kind: "model", name: "segments" }, {
      centroids: [0.5, 1.5], features: ["income", "spending"], means: [10, 20], scales: [2, 4],
      options: { numClusters: 1, maxIterations: 10, seed: 42, tolerance: 1e-4 },
    }, { iterations: 3, converged: true, inertia: 0.25 });
    assert.equal(stored.state, "completed");
    assert.equal(stored.modelKey, "_models/segments/model.json");
    assert.deepEqual(stored.modelSummary, { iterations: 3, converged: true, inertia: 0.25 });

    const collisionRecord = runningRecord({ kind: "model" });
    const collision = fakeCtx(collisionRecord, () => undefined, async () => null, async () => "");
    await assert.rejects(() => publishModel(collision, record, 1, { kind: "model", name: "segments" }, {
      centroids: [], features: [], means: [], scales: [], options: { numClusters: 1, maxIterations: 10, seed: 42, tolerance: 1e-4 },
    }, { iterations: 1, converged: false, inertia: 0 }), /model segments already exists/);
  });
});

describe("job recovery", () => {
  it("answers a footer job from its stored plan's rows", async () => {
    const rows = [1, 2, 3];
    const columns = [9, 8];
    const wire = new Uint8Array([WIRE_TAG_FOOTER_ROWS, rows.length, 0, 0, 0, ...rows, columns.length, 0, 0, 0, ...columns]);
    const OUTPUT = createMemoryR2SpillBucket();
    OUTPUT.objects.set(graphObjectKey("job", "abc"), wire);
    const descriptor: JobDescriptor = { sources: [], rowCap: 10, byteCap: 100, kind: "json" };
    const ctx = { env: { OUTPUT } } as unknown as Parameters<typeof loadPrepared>[0];
    const prepared = await loadPrepared(ctx, "job", descriptor, "abc");
    assert.equal(graphOf(prepared.plan), null);
    assert.deepEqual(prepared.plan.graph, {
      kind: "footer",
      rows: new Uint8Array(rows),
      resultColumns: new Uint8Array(columns),
    });
  });
});

const runningRecord = openJob;

function part() {
  return { objectKey: "out/part.parquet", bytes: 3, taskId: 1, parts: 1, partitionValues: [] as [] };
}

function fakeCtx(
  initial: GraphJobRecord,
  save: (record: StoredJob) => void,
  put: (key: string, options?: { onlyIf?: { etagDoesNotMatch?: string } }) => Promise<{ etag?: string } | null>,
  text: () => Promise<string>,
) {
  let stored = initial;
  const store = {
    async get() {
      return stored;
    },
    async put(_key: string, value: StoredJob) {
      stored = value;
      save(value);
    },
  };
  return {
    env: {
      OUTPUT: {
        put(_key: string, _body: string, options?: { onlyIf?: { etagDoesNotMatch?: string } }) {
          return put(_key, options);
        },
        async get() {
          return { body: new Uint8Array(), text };
        },
        async list() {
          return { objects: [] };
        },
        async delete() {},
      },
    },
    store,
    transaction: async <T>(run: (txn: typeof store) => Promise<T>) => run(store),
    async deleteAlarm() {},
    waitUntil() {},
  } as unknown as Parameters<typeof publishParquet>[0];
}
