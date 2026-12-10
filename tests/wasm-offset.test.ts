import { strict as assert } from "node:assert";
import { describe, it } from "node:test";
import { wasmMemoryOffset } from "../src/runtime/host/wasm.ts";

describe("Wasm memory offsets", () => {
  it("treats signed FFI pointers above 2GiB as unsigned", () => {
    assert.equal(wasmMemoryOffset(-2045419224), 2_249_548_072);
  });
});
