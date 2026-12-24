import { execFileSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { strict as assert } from "node:assert";
import { describe, it } from "node:test";

const rust = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../rust");

/** The WCOL crates each crate may build on, as docs/crate-layout.md lays them out. */
const LAYERS: Readonly<Record<string, readonly string[]>> = {
  "wcol-data": [],
  "wcol-iceberg": [],
  "wcol-aggregate": ["wcol-data"],
  "wcol-predicate": ["wcol-data"],
  "wcol-parquet": ["wcol-data", "wcol-predicate"],
  "wcol-exec": ["wcol-aggregate", "wcol-data", "wcol-parquet", "wcol-predicate"],
  "wcol-plan": ["wcol-aggregate", "wcol-data", "wcol-exec", "wcol-iceberg", "wcol-parquet", "wcol-predicate"],
  "wcol": ["wcol-data", "wcol-exec", "wcol-parquet", "wcol-plan"],
  "wcol-node-wasm": ["wcol-exec"],
  "wcol-coordinator-wasm": ["wcol-exec", "wcol-plan"],
  "wcol-nodejs": ["wcol", "wcol-data", "wcol-exec", "wcol-plan"],
  "wcol-python": ["wcol", "wcol-data"],
  "wcol-reducer-server": ["wcol", "wcol-data", "wcol-exec"],
};

type Metadata = {
  readonly packages: readonly {
    readonly name: string;
    /** `kind` is null for what the crate itself is built on, not its tests or build script. */
    readonly dependencies: readonly { readonly name: string; readonly kind: string | null }[];
  }[];
};

describe("architecture (docs/crate-layout.md)", () => {
  it("builds each crate on the layers below it alone", () => {
    const args = ["metadata", "--format-version", "1", "--no-deps"];
    const { packages }: Metadata = JSON.parse(execFileSync("cargo", args, { cwd: rust, encoding: "utf8" }));
    const crates = new Set(packages.map((crate) => crate.name));
    const layers = packages.map(({ name, dependencies }) => {
      const built = dependencies.filter((on) => on.kind === null && crates.has(on.name)).map((on) => on.name);
      return [name, [...new Set(built)].sort()];
    });
    assert.deepEqual(Object.fromEntries(layers), LAYERS);
  });

  it("keeps wcol-exec's kernels free of its tasks, transport and exports", () => {
    const src = path.join(rust, "wcol-exec/src");
    const files = fs.readdirSync(path.join(src, "kernels"), { recursive: true, encoding: "utf8" });
    const kernels = files.filter((file) => file.endsWith(".rs"));
    assert.ok(kernels.length > 0, "wcol-exec has no kernels");
    for (const file of kernels) {
      const code = fs.readFileSync(path.join(src, "kernels", file), "utf8").replace(/\/\/.*/g, "");
      const upward = /(?<!std::)\b(?:tasks|transport|ffi)::|(?<!std)::(?:tasks|transport|ffi)\b/.exec(code);
      assert.equal(upward, null, `kernels/${file} uses ${upward?.[0]}`);
    }
  });
});
