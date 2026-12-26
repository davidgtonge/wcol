import { strict as assert } from "node:assert";
import { describe, it } from "node:test";
import { readBytes } from "../cloudflare/src/coordinator/node-remote.ts";
import { taskSources } from "../cloudflare/src/coordinator/record.ts";
import { streamed, type StreamedTask } from "../cloudflare/src/node/program.ts";
import { readScanReceipt, readUploadReceipt, type ScanReceipt } from "../cloudflare/src/node/receipts.ts";
import { isSecondary, WcolError } from "../src/runtime/error-class.ts";

const body = (value: unknown) => new TextEncoder().encode(typeof value === "string" ? value : JSON.stringify(value));

const whole: ScanReceipt = {
  openedPartitions: [0, 2],
  bytes: 70,
  partitionBytes: { "0": 30, "2": 40 },
  colo: "VIE",
  invokedSlots: [3],
  admits: [{ partition: 0, waitMs: 4, sentAt: 1000 }],
  sourceReads: 2,
  sourceReadBytes: 4096,
};

const thrownBy = (read: () => unknown): WcolError => {
  try {
    read();
  } catch (error) {
    assert.ok(error instanceof WcolError, String(error));
    return error;
  }
  return assert.fail("the receipt was read");
};

describe("a scan's receipt", () => {
  it("reads a whole one as it was written", () => {
    assert.deepEqual(readScanReceipt(body(whole)), whole);
  });

  it("throws the failure it reports, with its class", () => {
    const failed = thrownBy(() => readScanReceipt(body({ error: "the scan's cause", errorClass: "bad_input" })));
    assert.equal(failed.errorClass, "bad_input");
    assert.equal(failed.message, "the scan's cause");
  });

  it("is a bug when a field is missing or mistyped, rather than a scan that opened nothing", () => {
    for (const field of Object.keys(whole) as (keyof ScanReceipt)[]) {
      for (const value of [undefined, null, true]) {
        const failed = thrownBy(() => readScanReceipt(body({ ...whole, [field]: value })));
        assert.equal(failed.errorClass, "bug", `${field}: ${String(value)}`);
        assert.equal(failed.message, "scan receipt is not whole");
      }
    }
    assert.equal(thrownBy(() => readScanReceipt(body({ ...whole, openedPartitions: [-1] }))).errorClass, "bug");
    assert.equal(thrownBy(() => readScanReceipt(body({ ...whole, admits: [{ partition: 0 }] }))).errorClass, "bug");
  });

  it("may come whole to another attempt when it is no JSON at all: empty, or cut short", () => {
    for (const [text, message] of [
      ["", "scan receipt did not arrive whole: 0 bytes that are not JSON"],
      ['{"openedPartitions":[', "scan receipt did not arrive whole: 21 bytes that are not JSON"],
    ] as const) {
      const failed = thrownBy(() => readScanReceipt(body(text)));
      assert.equal(failed.errorClass, "retryable");
      assert.equal(failed.message, message);
    }
    assert.equal(thrownBy(() => readUploadReceipt(body(""))).errorClass, "retryable");
  });

  it("is a bug when it is JSON but no object", () => {
    for (const text of ["[]", "null", "7"]) {
      const failed = thrownBy(() => readScanReceipt(body(text)));
      assert.equal(failed.errorClass, "bug");
      assert.equal(failed.message, "scan receipt is not a JSON object");
    }
    assert.equal(thrownBy(() => readUploadReceipt(body("[]"))).errorClass, "bug");
  });
});

describe("an upload's receipt", () => {
  it("names the objects the task wrote", () => {
    const objects = [
      { objectKey: "a/part-0.parquet", bytes: 10, rows: 3, partitionValues: ["x=1"] },
      { objectKey: "a/part-1.parquet", bytes: 12, partitionValues: [] },
    ];
    assert.deepEqual(readUploadReceipt(body({ objects })), objects);
    assert.deepEqual(readUploadReceipt(body({ objects: [] })), []);
  });

  it("is a bug when it names none, or names them otherwise", () => {
    for (const receipt of [{}, { objects: null }, { objects: [{ objectKey: "a", bytes: "10", partitionValues: [] }] }, { objects: [{ bytes: 1, partitionValues: [] }] }]) {
      const failed = thrownBy(() => readUploadReceipt(body(receipt)));
      assert.equal(failed.errorClass, "bug");
      assert.equal(failed.message, "parquet upload produced no receipt");
    }
  });
});

describe("reading a node's body", () => {
  it("fails with the stall that cancelled the read, rather than end with what had come", async () => {
    const stream = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(new Uint8Array([1]));
      },
    });
    let stall: (error: WcolError) => void = () => undefined;
    const stalled = new Promise<WcolError>((resolve) => (stall = resolve));
    const read = readBytes(stream, stalled);
    await new Promise((resolve) => setTimeout(resolve, 0));
    stall(new WcolError("bug", "stalled: no task progress"));
    await assert.rejects(read, /stalled: no task progress/);
  });

  it("reads a body to its end", async () => {
    const stream = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(new Uint8Array([1, 2]));
        controller.enqueue(new Uint8Array([3]));
        controller.close();
      },
    });
    assert.deepEqual([...(await readBytes(stream, new Promise<WcolError>(() => undefined)))], [1, 2, 3]);
  });
});

describe("a task's streamed body", () => {
  const never = new Promise<WcolError>(() => undefined);
  const task = (onFailure: StreamedTask["onFailure"], owns = true) => {
    const seen = { resets: 0, work: [] as Promise<unknown>[] };
    const streamedTask: StreamedTask = {
      env: {},
      wasm: { load: () => Promise.reject(new Error("no Wasm in this test")), reset: () => void (seen.resets += 1) },
      jobId: "job",
      attempt: 1,
      taskId: 4,
      slot: 2,
      waitUntil: (work) => void seen.work.push(work),
      ownsSession: () => owns,
      onFailure,
    };
    return { streamedTask, seen };
  };

  it("carries what the task writes, and drops the task's Wasm when it ends", async () => {
    const { streamedTask, seen } = task("abort");
    const out = streamed(streamedTask, async (write, chunks) => {
      await write(new Uint8Array([1, 2]));
      assert.equal(chunks(), 1);
    });
    assert.deepEqual([...(await readBytes(out, never))], [1, 2]);
    await Promise.all(seen.work);
    assert.equal(seen.resets, 1);
  });

  it("ends with the failure as a receipt for a reader that waits on one", async () => {
    const { streamedTask } = task("receipt");
    const out = streamed(streamedTask, async () => {
      throw new WcolError("bad_input", "unknown column");
    });
    const read = await readBytes(out, never);
    assert.deepEqual(JSON.parse(new TextDecoder().decode(read)), { error: "unknown column", errorClass: "bad_input" });
    const reported = thrownBy(() => readScanReceipt(read));
    assert.deepEqual([reported.errorClass, reported.message], ["bad_input", "unknown column"]);
  });

  it("keeps the mark of a failure that only follows another, from the node to the coordinator", async () => {
    const { streamedTask } = task("receipt");
    const out = streamed(streamedTask, async () => {
      throw new WcolError("retryable", "edge closed", { secondary: true });
    });
    const read = await readBytes(out, never);
    const followed = thrownBy(() => readScanReceipt(read));
    assert.deepEqual([followed.message, isSecondary(followed)], ["edge closed", true]);
  });

  it("fails the body otherwise", async () => {
    const { streamedTask } = task("abort");
    const out = streamed(streamedTask, async () => {
      throw new WcolError("retryable", "connection reset");
    });
    await assert.rejects(readBytes(out, never), /connection reset/);
  });

  it("leaves the Wasm of a node that a newer execution owns", async () => {
    const { streamedTask, seen } = task("abort", false);
    await readBytes(streamed(streamedTask, async () => undefined), never);
    await Promise.all(seen.work);
    assert.equal(seen.resets, 0);
  });
});

describe("a job's sources as its tasks read them", () => {
  it("carry each source's pin with it, and no pin for a source that has none", () => {
    const sources = taskSources({
      sources: [
        { location: { bucket: "output", key: "a.parquet" }, etag: "v1", size: 10 },
        { location: { url: "https://example.com/b.parquet" }, etag: "", size: 20 },
      ],
    });
    assert.deepEqual(sources, [
      { bucket: "output", key: "a.parquet", etag: "v1" },
      { url: "https://example.com/b.parquet", etag: null },
    ]);
  });
});
