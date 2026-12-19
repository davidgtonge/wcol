import { strict as assert } from "node:assert";
import { describe, it } from "node:test";
import { preferHashFailure } from "../src/runtime/coordinator/run-graph.ts";
import { classOf, errorClassOfCode, errorReceipt, receiptError, WcolError } from "../src/runtime/error-class.ts";

describe("error classes", () => {
  it("read a Wasm module's class codes, and a missing one as a bug", () => {
    assert.deepEqual([1, 2, 3, 4, 0, 9].map(errorClassOfCode), ["refused", "bad_input", "retryable", "bug", "bug", "bug"]);
  });

  it("class a failure WCOL did not class as the platform's, which another attempt may not meet", () => {
    assert.equal(classOf(new WcolError("bad_input", "too large")), "bad_input");
    assert.equal(classOf(new Error("Network connection lost.")), "retryable");
    assert.equal(classOf("reset"), "retryable");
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
    const cause = new WcolError("bad_input", "wcs: dictionary_entry_too_large (scope=1 column=2 index=0 encoded=90000 max=65523)");
    const cancel = new Error("transport EOF before FRAME_END");
    const overload = new Error("Durable Object is overloaded");
    assert.equal(preferHashFailure(cancel, cause), cause);
    assert.equal(preferHashFailure(cause, cancel), cause);
    assert.equal(preferHashFailure(cancel, overload), overload);
  });
});
