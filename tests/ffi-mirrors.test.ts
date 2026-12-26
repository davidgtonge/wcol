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
import { COORDINATOR_SLOT, OUTPUT_FINALIZERS, OUTPUT_LAYOUTS, ROOT_OUTPUTS, WHOLE_STREAM } from "../src/runtime/execution-graph.ts";
import { CLAIM_SOURCE, NO_UNIT } from "../src/runtime/host/claim-read.ts";
import { RESIDENT_COMMAND } from "../src/runtime/host/resident-graph.ts";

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

  it("asks a scan's next unit as the read Rust's scan makes, and reads its answer of none", () => {
    const limits: Readonly<Record<string, number>> = { "u16::MAX": 0xffff, "u32::MAX": 0xffff_ffff };
    const rust = read("rust/wcol-exec/src/program/types.rs");
    const limitOf = (name: string) => limits[new RegExp(`\\bconst ${name}: \\w+ = (\\w+::MAX);`).exec(rust)?.[1] ?? ""];
    assert.equal(CLAIM_SOURCE, limitOf("CLAIM_SOURCE"));
    assert.equal(NO_UNIT, limitOf("NO_UNIT"));
  });

  it("numbers a resident graph's commands as Rust's ResidentKMeans::command reads them", () => {
    const rust = read("rust/wcol-exec/src/tasks/iterative.rs");
    const queued = [...rust.matchAll(/\((\d+), .*=> Command::(\w+)/g)].map(([, kind, name]) => [name, Number(kind)]);
    const atOnce = [...rust.matchAll(/\bif kind == (\d+) \{/g)].map(([, kind]) => ["MemoryLimit", Number(kind)]);
    assert.deepEqual(
      Object.fromEntries([...atOnce, ...queued]),
      { MemoryLimit: RESIDENT_COMMAND.memoryLimit, Normalize: RESIDENT_COMMAND.normalize, Round: RESIDENT_COMMAND.round, Memory: RESIDENT_COMMAND.memory },
    );
  });

  // `tests/fixtures/graph-wire.json` holds both sides to the wire's tags, task kinds and transports.
  it("names a plan wire's root outputs, layouts and finalizers by the bytes Rust writes", () => {
    const rust = read("rust/wcol-plan/src/plan/execution_graph/wire.rs");
    const snake = (name: string) => name.replace(/(?!^)[A-Z]/g, (upper) => `_${upper}`).toLowerCase();
    /** The names of `family`'s cases in the order of the bytes Rust gives them. */
    const byByte = (family: string, pattern: RegExp): string[] => {
      const named: string[] = [];
      for (const [, name = "", byte] of rust.matchAll(pattern)) named[Number(byte)] = snake(name);
      assert.ok(named.length > 0, `wire.rs writes no ${family}`);
      return named;
    };
    assert.deepEqual(byByte("RootOutputKind", /RootOutputKind::(\w+) => (\d+),/g), [...ROOT_OUTPUTS]);
    assert.deepEqual(byByte("OutputLayout", /OutputLayout::(\w+) => (\d+),/g), [...OUTPUT_LAYOUTS]);
    assert.deepEqual(byByte("OutputFinalizer", /OutputFinalizer::(\w+)(?: \{[^}]*\})? => (?:\{\s*)?out\.push\((\d+)\)/g), [...OUTPUT_FINALIZERS]);
  });

  it("reads the coordinator's slot and a whole stream as Rust's u32::MAX", () => {
    const rust = read("rust/wcol-plan/src/plan/execution_graph/mod.rs");
    for (const [name, value] of [["Coordinator", COORDINATOR_SLOT], ["Whole", WHOLE_STREAM]] as const) {
      assert.match(rust, new RegExp(`Self::${name} => u32::MAX,`), name);
      assert.equal(value, 0xffff_ffff, name);
    }
  });

  it("reads a class code as the class Rust's ErrorClass::code gives it", () => {
    const names = { Refused: "refused", BadInput: "bad_input", Retryable: "retryable", Bug: "bug" } as const;
    const codes = [...read("rust/wcol-data/src/error.rs").matchAll(/Self::(\w+) => (\d+),/g)];
    assert.deepEqual(new Set(codes.map(([, name]) => name)), new Set(Object.keys(names)));
    for (const [, name, code] of codes) {
      assert.equal(errorClassOfCode(Number(code)), names[name as keyof typeof names], `${name} is code ${code}`);
    }
  });
});
