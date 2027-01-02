/** Node Wasm between the tasks of one isolate: used again once a task ended well, by one task at a time. */
import { strict as assert } from "node:assert";
import { it } from "node:test";
import { installNodeWasm, isolateWasm, keepNodeWasm, objectWasm, takeNodeWasm } from "../cloudflare/src/wasm.ts";
import type { WcolStreamWasm } from "../src/runtime/host/wasm-stream.ts";

const MIB = 1024 * 1024;
let bytes = 40 * MIB;
installNodeWasm(async () => ({ memory: { buffer: { byteLength: bytes } } }) as unknown as WcolStreamWasm);
const task = () => objectWasm(takeNodeWasm, keepNodeWasm);
const settled = () => new Promise((resolve) => setImmediate(resolve));

it("gives an instance to the next task only once its own has ended well and let go", async () => {
  const first = task();
  const wasm = await first.load();
  first.ended();
  const beside = task();
  assert.notEqual(await beside.load(), wasm, "the first still holds it");
  first.reset();
  beside.reset();
  await settled();
  const next = task();
  assert.equal(await next.load(), wasm);
  next.reset();
  await settled();
  const afterFailure = task();
  assert.notEqual(await afterFailure.load(), wasm, "its last task did not end well");
  assert.deepEqual([isolateWasm().made, isolateWasm().reused], [3, 1]);
});

it("keeps one instance, and none that has grown large", async () => {
  const tasks = [task(), task()];
  const [one, two] = await Promise.all(tasks.map((each) => each.load()));
  for (const each of tasks) {
    each.ended();
    each.reset();
  }
  await settled();
  const later = [task(), task()];
  const taken = await Promise.all(later.map((each) => each.load()));
  assert.equal(taken.filter((wasm) => wasm === one || wasm === two).length, 1);
  bytes = 65 * MIB;
  const large = task();
  const grown = await large.load();
  large.ended();
  large.reset();
  await settled();
  assert.notEqual(await task().load(), grown);
});
