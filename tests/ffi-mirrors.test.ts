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

/**
 * Rust's numbered families a host reads by value, whole: every constant of a family is copied
 * in the TypeScript file named for it, or is listed in `NOT_MIRRORED` with why no host reads it.
 */
const FAMILIES: readonly { readonly prefix: string; readonly rust: string; readonly ts: Readonly<Record<string, string>> }[] = [
  {
    prefix: "STEP_",
    rust: "rust/wcol-exec/src/stream_pool/mod.rs",
    ts: {
      STEP_PROGRESS: "src/runtime/host/pool-step.ts",
      STEP_FINISHED: "src/runtime/host/pool-step.ts",
      STEP_FAILED: "src/runtime/host/pool-step.ts",
      STEP_SPILL_EXEC: "src/runtime/host/pool-step.ts",
      STEP_RESIDENT_READY: "src/runtime/host/pool-step.ts",
    },
  },
  {
    prefix: "SPILL_OP_",
    rust: "rust/wcol-exec/src/transport/spill.rs",
    ts: {
      SPILL_OP_RUN_PUT: "src/runtime/host/spill-r2-pool-driver.ts",
      SPILL_OP_RUN_COMMIT: "src/runtime/host/spill-r2-pool-driver.ts",
      SPILL_OP_RUN_READ: "src/runtime/host/spill-r2-pool-driver.ts",
      SPILL_OP_GROW: "src/runtime/host/pool-step.ts",
    },
  },
];

/** Rust constants of those families that no TypeScript host reads, and why. */
const NOT_MIRRORED: Readonly<Record<string, string>> = {
  STEP_RUNNABLE: "set whenever the session neither failed, parked nor finished: `stepAsk` reads those three bits and needs no fourth",
};

/** Single numbers copied under a name of TypeScript's own. */
const SINGLES: readonly (readonly [ts: string, tsName: string, rust: string, rustName: string])[] = [
  ["src/runtime/host/stream-pool.ts", "MAX_INPUT_PORTS", "rust/wcol-exec/src/transport/ports.rs", "MAX_STREAM_INPUT_PORTS"],
  ["src/runtime/host/stream-pool.ts", "MAX_OUTPUT_PORTS", "rust/wcol-exec/src/transport/ports.rs", "MAX_STREAM_OUTPUT_PORTS"],
  ["src/runtime/coordinator/plan-dispatch.ts", "BATCH_ROWS", "rust/wcol/src/query.rs", "BATCH_ROWS"],
];

describe("TypeScript's copies of Rust's numbers", () => {
  for (const { prefix, rust, ts } of FAMILIES) {
    it(`copies or sets aside every ${prefix} constant of ${rust}`, () => {
      const defined = [...read(rust).matchAll(new RegExp(`\\bconst (${prefix}\\w+): \\w+ = ([\\d_]+);`, "g"))];
      assert.ok(defined.length > 0, `${rust} defines no ${prefix} constant`);
      for (const [, name = "", value = ""] of defined) {
        const file = ts[name];
        if (file === undefined) {
          assert.ok(name in NOT_MIRRORED, `${name} in ${rust} has no TypeScript copy: copy it, or say in NOT_MIRRORED why no host reads it`);
          continue;
        }
        assert.equal(tsConst(file, name), Number(value.replaceAll("_", "")), `${name} in ${file}`);
      }
      const gone = [...Object.keys(ts), ...Object.keys(NOT_MIRRORED).filter((name) => name.startsWith(prefix))].filter((name) => !defined.some(([, found]) => found === name));
      assert.deepEqual(gone, [], `${rust} no longer defines these`);
    });
  }

  for (const [ts, tsName, rust, rustName] of SINGLES) {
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
