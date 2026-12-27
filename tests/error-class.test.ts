import { strict as assert } from "node:assert";
import { describe, it } from "node:test";
import { preferHashFailure } from "../src/runtime/coordinator/run-graph.ts";
import http from "node:http";
import type { AddressInfo } from "node:net";
import { sourceBucket } from "../cloudflare/src/node/program.ts";
import { browserProfile } from "../src/browser/profile.ts";
import { readParquetFooter } from "../src/runtime/coordinator/plan-dispatch.ts";
import { finalizerInputGuard } from "../src/runtime/coordinator/task-errors.ts";
import { classOf, classOfStatus, errorClassOfCode, errorReceipt, httpStatusOf, isSecondary, receiptError, WcolError, type ErrorClass } from "../src/runtime/error-class.ts";
import { createBoundedBytePipe } from "../src/runtime/host/ports/rpc.ts";
import { HttpRangeSource } from "../src/runtime/host/ports/http-range.ts";
import { R2MultipartWritePort } from "../src/runtime/host/ports/r2-write.ts";
import { createPoolInputLatch } from "../src/runtime/host/pool-streams.ts";
import { createSharedBytePool } from "../src/runtime/host/shared-byte-pool.ts";
import { createMemoryR2SpillBucket } from "./helpers/memory-r2-spill-bucket.ts";

/** Asserts `error` is a failure WCOL classed as `errorClass`, saying `message`. */
function classed(errorClass: ErrorClass, message: RegExp): (error: unknown) => boolean {
  return (error) => {
    assert.ok(error instanceof WcolError, `a plain error: ${String(error)}`);
    assert.match(error.message, message);
    assert.equal(error.errorClass, errorClass, error.message);
    return true;
  };
}

describe("error classes", () => {
  it("read a Wasm module's class codes, and a missing one as a bug", () => {
    assert.deepEqual([1, 2, 3, 4, 0, 9].map(errorClassOfCode), ["refused", "bad_input", "retryable", "bug", "bug", "bug"]);
  });

  it("class a failure WCOL did not class as the platform's, which another attempt may not meet", () => {
    assert.equal(classOf(new WcolError("bad_input", "too large")), "bad_input");
    assert.equal(classOf(new Error("Network connection lost.")), "retryable");
    assert.equal(classOf("reset"), "retryable");
  });

  it("class JavaScript's own error types as the platform's too: it throws them as WCOL's code can", () => {
    // As `fetch` rejects when it reaches no server, in Node, browsers and Workers.
    assert.equal(classOf(new TypeError("fetch failed")), "retryable");
    assert.equal(classOf(new RangeError("Array buffer allocation failed")), "retryable");
    assert.equal(classOf(new SyntaxError("Unexpected end of JSON input")), "retryable");
  });

  it("carry a class across a receipt, where an RPC keeps only the message", () => {
    const sent = errorReceipt(new WcolError("refused", "wcs: unsupported encoding"));
    const received = receiptError(JSON.parse(JSON.stringify(sent)));
    assert.ok(received instanceof WcolError);
    assert.equal(received.errorClass, "refused");
    assert.equal(received.message, "wcs: unsupported encoding");
    assert.equal(receiptError({ error: "lost", errorClass: "nonsense" })?.errorClass, "retryable");
    assert.equal(receiptError({}), undefined);
  });

  it("keep the failure that caused an abort over the cancels the abort caused", () => {
    const cause = new WcolError("refused", "wcs: dictionary_entry_too_large (scope=1 column=2 index=0 max=65523)");
    const cancel = new Error("ReadableStream received over RPC disconnected prematurely.");
    const overload = new Error("Durable Object is overloaded");
    assert.equal(preferHashFailure(cancel, cause), cause);
    assert.equal(preferHashFailure(cause, cancel), cause);
    assert.equal(preferHashFailure(cancel, overload), overload);
  });

  /** What a scan's write meets once its edge was closed under it. */
  async function closedPipeFailure(): Promise<unknown> {
    const pipe = createBoundedBytePipe({ maxBufferedBytes: 8, owner: "scan-3-p1" });
    await pipe.readable.cancel(new Error("reducer 44 went away"));
    return pipe.writable.getWriter().write(new Uint8Array(1)).then(() => undefined, (error: unknown) => error);
  }

  it("mark a write to a closed edge as secondary, and report it only when no cause is known", async () => {
    const closed = await closedPipeFailure();
    assert.ok(closed instanceof WcolError && closed.errorClass === "retryable", String(closed));
    assert.equal(closed.message, "write to closed bounded pipe (cancel: reducer 44 went away) [scan-3-p1]");
    assert.ok(isSecondary(closed));
    const cause = new Error("Network connection lost.");
    assert.equal(preferHashFailure(closed, cause), cause);
    assert.equal(preferHashFailure(cause, closed), cause);
    assert.equal(preferHashFailure(null, closed), closed);
    // By the mark, not by what the message says.
    const worded = new Error(closed.message);
    assert.ok(!isSecondary(worded) && !isSecondary(cause) && !("secondary" in new WcolError("retryable", "lost")));
    assert.equal(preferHashFailure(worded, cause), worded);
  });

  it("carry the mark where the failure travels: a receipt, an RPC's plain error, the finalizer's prefix", async () => {
    const closed = await closedPipeFailure();
    const cause = new Error("Network connection lost.");
    const received = receiptError(JSON.parse(JSON.stringify(errorReceipt(closed))));
    assert.ok(isSecondary(received));
    assert.equal(preferHashFailure(received, cause), cause);
    assert.deepEqual(errorReceipt(cause), { error: "Network connection lost.", errorClass: "retryable" });
    assert.ok(!isSecondary(receiptError({ error: "lost", errorClass: "retryable" })));
    // As a Durable Object RPC rethrows it: a plain `Error` with the same properties.
    assert.ok(isSecondary(Object.assign(new Error("lost"), { errorClass: "retryable", secondary: true })));
    const guarded = finalizerInputGuard(1024).wrap(new ReadableStream({ pull: () => Promise.reject(closed) }), "task 7");
    const prefixed = await guarded.getReader().read().then(() => undefined, (error: unknown) => error);
    assert.ok(prefixed instanceof WcolError && prefixed.message.startsWith("task 7: write to closed bounded pipe"), String(prefixed));
    assert.ok(isSecondary(prefixed));
  });

  it("answer each class with the status the reducer server gives it", () => {
    assert.deepEqual((["bad_input", "refused", "retryable", "bug"] as const).map(httpStatusOf), [400, 422, 503, 500]);
  });

  it("class a server's refusal by whether it may pass", () => {
    assert.deepEqual([408, 425, 429, 500, 503].map(classOfStatus), Array(5).fill("retryable"));
    assert.deepEqual([400, 401, 403, 404, 416].map(classOfStatus), Array(5).fill("bad_input"));
  });

  it("keep what caused a failure beside its class", () => {
    const cause = new TypeError("fetch failed");
    assert.equal(new WcolError("retryable", "no answer", { cause }).cause, cause);
  });
});

describe("the errors WCOL makes", () => {
  it("class a file that is not Parquet as bad input, and a footer past the limit as refused", async () => {
    const tail = (length: number, magic = "PAR1") => () => {
      const bytes = new Uint8Array(8);
      new DataView(bytes.buffer).setUint32(0, length, true);
      bytes.set(new TextEncoder().encode(magic), 4);
      return bytes;
    };
    await assert.rejects(readParquetFooter(tail(1), 11), classed("bad_input", /^file is too small to be Parquet$/));
    await assert.rejects(readParquetFooter(tail(1, "PAR2"), 100), classed("bad_input", /^missing Parquet footer magic$/));
    await assert.rejects(readParquetFooter(tail(0), 100), classed("bad_input", /^invalid Parquet footer length$/));
    const large = 32 * 1024 * 1024 + 1;
    await assert.rejects(readParquetFooter(tail(large), large + 12), classed("refused", /^parquet footer of 33554433 bytes is unreasonably large$/));
  });

  it("class a setting or a source the sender got wrong as bad input", () => {
    assert.throws(() => browserProfile({ memoryBytes: 1 }), classed("bad_input", /^memory budget must be 64 MiB to 4096 MiB, not 0 MiB$/));
    assert.throws(() => browserProfile({ rowCap: 0 }), classed("bad_input", /^row cap must be a positive integer, not 0$/));
    assert.throws(() => sourceBucket({ OUTPUT: createMemoryR2SpillBucket() }, "nowhere"), classed("bad_input", /^unknown bucket nowhere$/));
  });

  it("class a broken rule of its own as a bug, which no attempt mends", () => {
    assert.throws(() => createPoolInputLatch(0), classed("bug", /^a task that takes edges needs at least one input$/));
    const latch = createPoolInputLatch(1);
    latch.seal();
    assert.throws(() => latch.accept(0, new ReadableStream()), classed("bug", /^acceptScanEdge after seal$/));
    assert.throws(() => createSharedBytePool(0), classed("bug", /^byte pool must be positive$/));
    assert.throws(() => new R2MultipartWritePort({} as never, "key", { partBytes: 1 }), classed("bug", /^multipart parts must be at least \d+ bytes$/));
    assert.throws(() => createSharedBytePool(8).tryAcquire(9), classed("bug", /^chunk is 9 bytes and the byte pool is 8$/));
  });

  it("class a stop that follows another failure as retryable: the cause, when known, outranks it", async () => {
    const pool = createSharedBytePool(8);
    pool.abort();
    await assert.rejects(pool.acquire(1), classed("retryable", /^byte pool aborted$/));
  });

  it("class what a URL's server answers as Rust's client does", async () => {
    const server = http.createServer((request, response) => {
      switch (request.url) {
        case "/whole":
          return response.writeHead(200).end("file");
        case "/moved":
          return response.writeHead(302, { location: "/whole" }).end();
        case "/sizeless":
          return response.writeHead(206).end("12345678");
        case "/other":
          return response.writeHead(206, { "content-range": "bytes 0-3/100" }).end("12345678");
        case "/slow":
          return response.writeHead(408).end();
        case "/down":
          return response.writeHead(503, { "retry-after": "0" }).end();
        case undefined:
        default:
          return response.writeHead(404).end();
      }
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const size = (at: string) => new HttpRangeSource(`http://127.0.0.1:${(server.address() as AddressInfo).port}${at}`).contentLength();
    try {
      await assert.rejects(size("/whole"), classed("refused", /range request was ignored \(status 200\)$/));
      await assert.rejects(size("/moved"), classed("refused", /redirected \(status 302\), and redirects are not followed$/));
      await assert.rejects(size("/none"), classed("bad_input", /failed with status 404$/));
      await assert.rejects(size("/slow"), classed("retryable", /failed with status 408$/));
      await assert.rejects(size("/sizeless"), classed("refused", /^content-range is missing$/));
      await assert.rejects(size("/other"), classed("refused", /content-range does not match the body$/));
      await assert.rejects(size("/down"), classed("retryable", /failed after \d+ attempts: .* failed with status 503$/));
    } finally {
      server.close();
    }
  });
});
