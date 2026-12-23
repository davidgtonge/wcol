/** Wasm hands its host addresses as signed 32-bit numbers, so those past 2 GiB arrive negative. */
import { strict as assert } from "node:assert";
import { it } from "node:test";
import { wasmMemoryU8 } from "../src/runtime/host/wasm.ts";

it("reads and writes Wasm memory past 2 GiB", () => {
  const PAGE = 64 * 1024;
  const address = 2 ** 31 + 8;
  // Only the page touched below takes real memory.
  const memory = new WebAssembly.Memory({ initial: 2 ** 31 / PAGE + 1 });
  wasmMemoryU8({ memory }, address | 0, 3).set([1, 2, 3]);
  assert.deepEqual([...new Uint8Array(memory.buffer, address, 3)], [1, 2, 3]);
  assert.throws(() => wasmMemoryU8({ memory }, -1, 2), /out of bounds/);
});
