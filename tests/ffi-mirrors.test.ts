/**
 * The numbers TypeScript hosts keep a copy of, against the Rust that defines them: a host
 * reads a Wasm module's status bits, op codes and class codes by value, and nothing else
 * says when a copy is left behind.
 */
import { strict as assert } from "node:assert";
import fs from "node:fs";
import path from "node:path";
import { describe, it } from "node:test";
import { fileURLToPath } from "node:url";
import { errorClassOfCode } from "../src/runtime/error-class.ts";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const read = (file: string) => fs.readFileSync(path.join(root, file), "utf8");

/** The whole number `pattern`'s first group finds in `file`. */
function numberIn(file: string, pattern: RegExp): number {
  const found = pattern.exec(read(file))?.[1];
  assert.ok(found !== undefined, `${file} has nothing like ${pattern}`);
  return Number(found.replaceAll("_", ""));
}

const rustConst = (file: string, name: string) => numberIn(file, new RegExp(`\\bconst ${name}: \\w+ = ([\\d_]+);`));
const tsConst = (file: string, name: string) => numberIn(file, new RegExp(`\\bconst ${name} = ([\\d_]+);`));

/** Each copy: the TypeScript file and name, and the Rust file and name it copies. */
const MIRRORS: readonly (readonly [ts: string, tsName: string, rust: string, rustName: string])[] = [
  ...["STEP_PROGRESS", "STEP_FINISHED", "STEP_FAILED", "STEP_SPILL_EXEC", "STEP_RESIDENT_READY"].map(
    (name) => ["src/runtime/host/pool-step.ts", name, "rust/wcol-exec/src/stream_pool/mod.rs", name] as const,
  ),
  ["src/runtime/host/pool-step.ts", "SPILL_OP_GROW", "rust/wcol-exec/src/transport/spill.rs", "SPILL_OP_GROW"],
  ...["SPILL_OP_RUN_PUT", "SPILL_OP_RUN_COMMIT", "SPILL_OP_RUN_READ"].map(
    (name) => ["src/runtime/host/spill-r2-pool-driver.ts", name, "rust/wcol-exec/src/transport/spill.rs", name] as const,
  ),
  ["src/runtime/host/stream-pool.ts", "MAX_INPUT_PORTS", "rust/wcol-exec/src/transport/ports.rs", "MAX_STREAM_INPUT_PORTS"],
  ["src/runtime/host/stream-pool.ts", "MAX_OUTPUT_PORTS", "rust/wcol-exec/src/transport/ports.rs", "MAX_STREAM_OUTPUT_PORTS"],
  ["src/runtime/coordinator/plan-dispatch.ts", "BATCH_ROWS", "rust/wcol/src/query.rs", "BATCH_ROWS"],
];

describe("TypeScript's copies of Rust's numbers", () => {
  for (const [ts, tsName, rust, rustName] of MIRRORS) {
    it(`${tsName} in ${ts} is ${rustName} in ${rust}`, () => {
      assert.equal(tsConst(ts, tsName), rustConst(rust, rustName));
    });
  }

  it("reads a class code as the class Rust's ErrorClass::code gives it", () => {
    const names = { Refused: "refused", BadInput: "bad_input", Retryable: "retryable", Bug: "bug" } as const;
    const codes = [...read("rust/wcol-data/src/error.rs").matchAll(/Self::(\w+) => (\d+),/g)];
    assert.deepEqual(new Set(codes.map(([, name]) => name)), new Set(Object.keys(names)));
    for (const [, name, code] of codes) {
      assert.equal(errorClassOfCode(Number(code)), names[name as keyof typeof names], `${name} is code ${code}`);
    }
  });
});
