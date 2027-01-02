/**
 * Who holds a node (`NodeHold`), at the moments a task's own awaits leave room for the attempt
 * to be stopped: an abort, or a purge of the node's storage. The programs are the planner's and
 * run in the node's Wasm; storage and the bucket are in memory.
 */
import { strict as assert } from "node:assert";
import { readFile } from "node:fs/promises";
import { describe, it } from "node:test";
import { WcolNode } from "../cloudflare/src/node/node.ts";
import { planConcatProgram, planJob, readParquetFooter } from "../src/runtime/coordinator/plan-dispatch.ts";
import { deferred } from "../src/runtime/concurrency.ts";
import { instantiateCoordinatorWasm, instantiateNodeWasm } from "../src/runtime/host/wasm-node.ts";
import { installNodeWasm } from "../cloudflare/src/wasm.ts";
import { createMemoryR2SpillBucket } from "./helpers/memory-r2-spill-bucket.ts";

const attempt = { jobId: "job", executionAttempt: 1 };
const source = { bucket: "output", key: "t.parquet", etag: null };

/** A node over a bucket that holds the table `t`. `io.onSetAlarm` and `io.onRead` run inside its awaits. */
async function nodeOverTable() {
  const file = new Uint8Array(await readFile(new URL("./fixtures/duckdb_nulls.parquet", import.meta.url)));
  const bucket = createMemoryR2SpillBucket();
  await bucket.put(source.key, file);
  const io = {
    onSetAlarm: async (): Promise<void> => undefined,
    onRead: async (): Promise<void> => undefined,
    onWrite: async (): Promise<void> => undefined,
    onDeleteAll: async (): Promise<void> => undefined,
    reads: 0,
    alarm: null as number | null,
    /** Why the object's instance was ended, if it was. */
    destroyed: deferred<string>(),
  };
  const put = bucket.put.bind(bucket);
  bucket.put = async (...args: Parameters<typeof put>) => {
    await io.onWrite();
    return put(...args);
  };
  const get = bucket.get.bind(bucket);
  bucket.get = async (...args: Parameters<typeof get>) => {
    io.reads += 1;
    await io.onRead();
    return get(...args);
  };
  // Each write takes a turn, as storage does, and they land in the order they were asked for.
  const turn = () => new Promise<void>((resolve) => setTimeout(resolve, 0));
  const storage = {
    async setAlarm(at: number) {
      await io.onSetAlarm();
      await turn();
      io.alarm = at;
    },
    async deleteAlarm() {
      await turn();
      io.alarm = null;
    },
    getAlarm: async () => io.alarm,
    // It deletes the object's alarm with its rows.
    async deleteAll() {
      await io.onDeleteAll();
      await turn();
      io.alarm = null;
    },
    sql: { exec: () => [] },
  };
  const node = new WcolNode({ id: "node", storage, waitUntil: () => undefined, abort: io.destroyed.resolve } as unknown as DurableObjectState, { OUTPUT: bucket } as never);
  const footer = await readParquetFooter(async (offset, length) => file.slice(offset, offset + length), file.byteLength);
  const plan = (request: object) =>
    planJob(coordinator, {
      body: JSON.stringify({ sources: { t: { key: "http://example.invalid/t.parquet" } }, ...request }),
      footers: [{ fileSize: file.byteLength, footer }],
      maxNodes: 1,
    });
  return { node, bucket, io, plan };
}

/** The Wasm instances the nodes here have made. */
let instances = 0;
installNodeWasm(() => {
  instances += 1;
  return instantiateNodeWasm();
});
const coordinator = await instantiateCoordinatorWasm();

/** The one task of `planned`, as the coordinator sends it to a node. */
function onlyTask(planned: ReturnType<typeof planJob>) {
  if (planned.graph.kind !== "graph" || planned.graph.tasks.length !== 1) throw new Error("the request did not plan one task");
  const [task] = planned.graph.tasks;
  if (!task) throw new Error("the graph has no task");
  return { ...attempt, step: undefined, deployId: "", heartbeatMs: 60_000, taskId: task.id, slot: 0, program: task.program, sources: [source] };
}

const model = "CREATE MODEL m OPTIONS (model_type='kmeans', num_clusters=2) AS SELECT d, p FROM t WHERE d > 0";
const residentLoad = (held: Awaited<ReturnType<typeof nodeOverTable>>) => ({ ...onlyTask(held.plan({ sql: model })), sessionId: "session", startIteration: 1 });
const shard = (held: Awaited<ReturnType<typeof nodeOverTable>>) => ({
  ...onlyTask(held.plan({ sql: "SELECT d, p FROM t", output: { format: "parquet", bucket: "output", prefix: "out/" } })),
  objectKey: "out/part-0.parquet",
  outputBucket: "output",
  layout: "partitioned" as const,
});

/** `call` once, inside the node's next await of `what`. */
function during(io: Awaited<ReturnType<typeof nodeOverTable>>["io"], what: "onSetAlarm" | "onRead" | "onWrite" | "onDeleteAll", call: () => Promise<unknown>): void {
  io[what] = async () => {
    io[what] = async () => undefined;
    await call();
  };
}

describe("a resident K-means load on a node", () => {
  it("keeps the graph it loads, for the rounds that follow", async () => {
    const held = await nodeOverTable();
    const { moments } = await held.node.loadResidentKMeans(residentLoad(held));
    assert.ok(moments.byteLength > 0);
    await held.node.releaseResidentKMeans({ ...attempt, sessionId: "session" });
  });

  it("is refused, and reads nothing, when its attempt was aborted while the node's alarm was being set", async () => {
    const held = await nodeOverTable();
    during(held.io, "onSetAlarm", () => held.node.abortAttempt({ ...attempt, error: "superseded" }));
    await assert.rejects(held.node.loadResidentKMeans(residentLoad(held)), /attempt 1 of job was released on this node before its task was prepared/);
    assert.equal(held.io.reads, 0);
  });

  it("fails, and keeps no graph, when its attempt was aborted while it read its source", async () => {
    const held = await nodeOverTable();
    during(held.io, "onRead", () => held.node.abortAttempt({ ...attempt, error: "superseded" }));
    await assert.rejects(held.node.loadResidentKMeans(residentLoad(held)), /node execution released: abortAttempt/);
  });
});

describe("a node's alarm", () => {
  /** The writes that a release does not wait for have landed. */
  const landed = () => new Promise((resolve) => setTimeout(resolve, 5));

  it("is the resident session's between its rounds, and is set again if it goes off before the session ends", async (test) => {
    const held = await nodeOverTable();
    await held.node.loadResidentKMeans(residentLoad(held));
    await landed();
    const due = held.io.alarm;
    assert.ok(due !== null && due > Date.now());
    held.io.alarm = null;
    await held.node.alarm();
    assert.equal(held.io.alarm, due);
    test.mock.timers.enable({ apis: ["Date"], now: due });
    await held.node.alarm();
    assert.equal(held.io.alarm, null);
    const session = { ...attempt, sessionId: "session", normalization: new Uint8Array() };
    await assert.rejects(held.node.normalizeResidentKMeans(session), /resident K-means session is missing or fenced/);
  });

  it("ends a task whose lease ran out, and is set again if it goes off before that", async (test) => {
    const held = await nodeOverTable();
    const [reading, reread] = [deferred(), deferred()];
    during(held.io, "onRead", async () => {
      reading.resolve();
      await reread.promise;
    });
    const ran = assert.rejects(held.node.runParquetShardTask(shard(held)), /node execution released: lease expired/);
    await reading.promise;
    const due = held.io.alarm;
    assert.ok(due !== null);
    held.io.alarm = null;
    await held.node.alarm();
    assert.ok(held.io.alarm !== null && held.io.alarm >= due);
    // The task may have renewed its lease once more before its read stopped it.
    test.mock.timers.enable({ apis: ["Date"], now: held.io.alarm + 60_000 });
    await held.node.alarm();
    reread.resolve();
    await ran;
    await landed();
    assert.equal(held.io.alarm, null);
  });

  it("is gone once the attempt is aborted, with its resident session", async () => {
    const held = await nodeOverTable();
    await held.node.loadResidentKMeans(residentLoad(held));
    await held.node.abortAttempt({ ...attempt, error: "superseded" });
    assert.equal(held.io.alarm, null);
  });
});

describe("a Parquet shard task on a node", () => {
  it("writes its object", async () => {
    const held = await nodeOverTable();
    const { objects } = await held.node.runParquetShardTask(shard(held));
    assert.deepEqual(objects.map((object) => object.objectKey), ["out/part-0.parquet"]);
    assert.ok(held.bucket.objects.has("out/part-0.parquet"));
  });

  it("stops, and writes no object, when its attempt is aborted while it reads its source", async () => {
    const held = await nodeOverTable();
    during(held.io, "onRead", () => held.node.abortAttempt({ ...attempt, error: "superseded" }));
    await assert.rejects(held.node.runParquetShardTask(shard(held)), /node execution released: abortAttempt/);
    assert.equal(held.bucket.objects.has("out/part-0.parquet"), false);
  });
});

describe("a concat task on a node", () => {
  /** Two shards, written by the node, and the task that joins them into one file. */
  async function shardsToJoin(held: Awaited<ReturnType<typeof nodeOverTable>>) {
    const sourceKeys = ["out/part-0.parquet", "out/part-1.parquet"];
    for (const objectKey of sourceKeys) await held.node.runParquetShardTask({ ...shard(held), objectKey });
    const footers = await Promise.all(
      sourceKeys.map(async (key) => {
        const bytes = held.bucket.objects.get(key) ?? new Uint8Array();
        return { fileSize: bytes.byteLength, footer: await readParquetFooter(async (offset, length) => bytes.slice(offset, offset + length), bytes.byteLength) };
      }),
    );
    return { ...attempt, deployId: "", slot: 0, program: planConcatProgram(coordinator, footers), sourceKeys, outputKey: "out/all.parquet", outputBucket: "output" };
  }

  it("joins its shards into one object", async () => {
    const held = await nodeOverTable();
    const { bytes } = await held.node.runConcatTask(await shardsToJoin(held));
    assert.equal(held.bucket.objects.get("out/all.parquet")?.byteLength, bytes);
  });

  it("stops, and writes no object, when its attempt is aborted while it reads a shard", async () => {
    const held = await nodeOverTable();
    const join = await shardsToJoin(held);
    during(held.io, "onRead", () => held.node.abortAttempt({ ...attempt, error: "superseded" }));
    await assert.rejects(held.node.runConcatTask(join), /node execution released: abortAttempt/);
    assert.equal(held.bucket.objects.has("out/all.parquet"), false);
  });

  it("stops, and writes no object, when its attempt is aborted while it uploads the file's last part", async () => {
    const held = await nodeOverTable();
    const join = await shardsToJoin(held);
    const resume = held.bucket.resumeMultipartUpload.bind(held.bucket);
    held.bucket.resumeMultipartUpload = (key, uploadId) => {
      const upload = resume(key, uploadId);
      const uploadPart = upload.uploadPart.bind(upload);
      upload.uploadPart = async (...part) => {
        await held.node.abortAttempt({ ...attempt, error: "superseded" });
        return uploadPart(...part);
      };
      return upload;
    };
    await assert.rejects(held.node.runConcatTask(join), /node execution released: abortAttempt/);
    assert.equal(held.bucket.objects.has("out/all.parquet"), false);
  });
});

describe("a node whose storage is purged while a K-means load holds it", () => {
  it("keeps no session of a load that finished as the purge came to delete the storage: it would have no alarm to end it", async () => {
    const held = await nodeOverTable();
    const [reading, deleting] = [deferred(), deferred()];
    during(held.io, "onRead", async () => {
      reading.resolve();
      await deleting.promise;
    });
    const load = held.node.loadResidentKMeans(residentLoad(held));
    await reading.promise;
    during(held.io, "onDeleteAll", async () => {
      deleting.resolve();
      await load;
    });
    await held.node.purgeStorage();
    const session = { ...attempt, sessionId: "session", normalization: new Uint8Array() };
    await assert.rejects(held.node.normalizeResidentKMeans(session), /resident K-means session is missing or fenced/);
    assert.equal(held.io.alarm, null);
  });
});

describe("a node's Wasm", () => {
  it("is each task's own: none is left for the next, and a task cut off late leaves the next one its own", async () => {
    const held = await nodeOverTable();
    const before = instances;
    await held.node.runParquetShardTask(shard(held));
    assert.equal(instances - before, 1);
    const [reading, reread] = [deferred(), deferred()];
    during(held.io, "onRead", async () => {
      reading.resolve();
      await reread.promise;
    });
    const cutOff = assert.rejects(held.node.runParquetShardTask(shard(held)), /node execution released: abortAttempt/);
    await reading.promise;
    await held.node.abortAttempt({ ...attempt, error: "superseded" });
    // The next attempt's task reads while the last of the one before it ends.
    during(held.io, "onRead", async () => {
      reread.resolve();
      await cutOff;
    });
    await held.node.runParquetShardTask({ ...shard(held), executionAttempt: 2, objectKey: "out/next.parquet" });
    assert.equal(instances - before, 3);
    assert.ok(held.bucket.objects.has("out/next.parquet"));
  });

  it("is not made for a task whose attempt was aborted while the node's alarm was being set", async () => {
    const held = await nodeOverTable();
    const before = instances;
    during(held.io, "onSetAlarm", () => held.node.abortAttempt({ ...attempt, error: "superseded" }));
    await assert.rejects(held.node.runParquetShardTask(shard(held)), /attempt 1 of job was released on this node before its task was prepared/);
    assert.equal(instances - before, 0);
  });

  it("is not made for a scan whose attempt was aborted before the scan came to load it", async () => {
    const held = await nodeOverTable();
    const before = instances;
    // A traced scan writes its trace first.
    during(held.io, "onWrite", () => held.node.abortAttempt({ ...attempt, error: "superseded" }));
    const scan = { ...shard(held), trace: true, reducerRuntime: "node" as const, destinations: [{ partition: 0, slot: 1 }], scanIndex: 0 };
    const { body } = await held.node.runTask(scan);
    const receipt = await new Response(body).text().catch(String);
    assert.deepEqual([instances - before, receipt.includes("attempt 1 of job was released on this node before its task was prepared")], [0, true], receipt);
  });
});

describe("a node of the shared objects", () => {
  it("is taken by a later job from what is left of the one before, whose failure it does not tell", async () => {
    const held = await nodeOverTable();
    const [reading, go] = [deferred(), deferred()];
    during(held.io, "onRead", async () => {
      reading.resolve();
      await go.promise;
    });
    const first = held.node.runParquetShardTask(shard(held)).then(() => "ran", String);
    await reading.promise;
    const next = { ...shard(held), jobId: "next", objectKey: "out/next.parquet" };
    await held.node.runParquetShardTask(next);
    go.resolve();
    assert.match(await first, /node execution released: a later job came/);
    assert.deepEqual([...held.bucket.objects.keys()].filter((key) => key.startsWith("out/")), ["out/next.parquet"]);
    assert.equal(await held.node.abortAttempt({ jobId: "next", executionAttempt: 1 }), undefined);
  });

  it("is not destroyed for an aborted attempt while a later job has it", async () => {
    const held = await nodeOverTable();
    let destroyed = false;
    void held.io.destroyed.promise.then(() => (destroyed = true));
    await held.node.abortAttempt({ ...attempt, error: "superseded" });
    const go = deferred();
    during(held.io, "onRead", () => go.promise);
    const next = held.node.runParquetShardTask({ ...shard(held), jobId: "next", objectKey: "out/next.parquet" });
    await new Promise((resolve) => setTimeout(resolve, 2_500));
    assert.equal(destroyed, false);
    go.resolve();
    await next;
    assert.ok(held.bucket.objects.has("out/next.parquet"));
  });
});

describe("a node whose storage is purged", () => {
  it("is released: the task that held it stops, and the claim that waited for it is let in", async () => {
    const held = await nodeOverTable();
    const reading = deferred();
    const purged = deferred();
    during(held.io, "onRead", async () => {
      reading.resolve();
      await purged.promise;
    });
    const first = held.node.runParquetShardTask(shard(held)).then(() => "ran", String);
    await reading.promise;
    // The attempt's next task waits for the node.
    const next = held.node.runParquetShardTask({ ...shard(held), objectKey: "out/next.parquet" });
    // Its first read waits until the purge's own writes have landed.
    const armed: boolean[] = [];
    during(held.io, "onRead", async () => {
      await new Promise((resolve) => setTimeout(resolve, 20));
      armed.push(held.io.alarm !== null);
    });
    await held.node.purgeStorage();
    const waited = await Promise.race([next.then(() => "ran"), new Promise((resolve) => setTimeout(resolve, 2_000, "still waiting"))]);
    purged.resolve();
    assert.match(await first, /node execution released: storage purged/);
    assert.equal(waited, "ran");
    assert.deepEqual(armed, [true], "the task let in runs under its own lease alarm");
    assert.deepEqual([...held.bucket.objects.keys()].filter((key) => key.startsWith("out/")), ["out/next.parquet"]);
  });
});

describe("an aborted node", () => {
  it("answers the abort, and is then destroyed with the calls still open on it", async () => {
    const held = await nodeOverTable();
    assert.equal(await held.node.abortAttempt({ ...attempt, error: "superseded" }), undefined);
    assert.equal(await held.io.destroyed.promise, "attempt 1 of job was aborted");
  });
});
