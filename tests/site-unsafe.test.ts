/** Every pull request runs this, so `unsafe` cannot reach a new file without the Security page saying why. */
import { strict as assert } from "node:assert";
import { it } from "node:test";
import { unsafeCounts, unsafeTable } from "../site/unsafe.ts";

it("explains every shipped file that uses unsafe Rust", () => {
  assert.ok(unsafeCounts().size > 0, "found the Rust source");
  unsafeTable();
});
