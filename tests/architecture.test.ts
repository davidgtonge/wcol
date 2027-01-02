import { execFileSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { strict as assert } from "node:assert";
import { describe, it } from "node:test";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const rust = path.join(root, "rust");

function sources(dir: string): string[] {
  const files = fs.readdirSync(dir, { recursive: true, encoding: "utf8" });
  const own = files.filter((file) => /\.(?:ts|js)$/.test(file) && !file.split(path.sep).includes("node_modules"));
  return own.map((file) => path.join(dir, file));
}

/** The WCOL crates each crate may build on, as docs/crate-layout.md lays them out. */
const LAYERS: Readonly<Record<string, readonly string[]>> = {
  "wcol-data": [],
  "wcol-iceberg": [],
  "wcol-delta": ["wcol-data", "wcol-iceberg"],
  "wcol-snappy": [],
  "wcol-http": [],
  "wcol-remote": ["wcol-data"],
  "wcol-cache": ["wcol-data"],
  "wcol-aggregate": ["wcol-data"],
  "wcol-predicate": ["wcol-data"],
  "wcol-parquet": ["wcol-data", "wcol-predicate", "wcol-snappy"],
  "wcol-vortex": ["wcol-data", "wcol-predicate"],
  "wcol-exec": ["wcol-aggregate", "wcol-data", "wcol-parquet", "wcol-predicate", "wcol-vortex"],
  "wcol-plan": ["wcol-aggregate", "wcol-data", "wcol-delta", "wcol-exec", "wcol-iceberg", "wcol-parquet", "wcol-predicate", "wcol-vortex"],
  "wcol-host": ["wcol-data", "wcol-exec", "wcol-plan"],
  "wcol": ["wcol-data", "wcol-exec", "wcol-host", "wcol-parquet", "wcol-plan", "wcol-remote"],
  "wcol-request": ["wcol-data", "wcol-http"],
  "wcol-athena": ["wcol-data", "wcol-http", "wcol-plan", "wcol-remote", "wcol-request"],
  "wcol-lake": ["wcol-cache", "wcol-data", "wcol-plan", "wcol-remote"],
  "wcol-arrow": ["wcol", "wcol-data"],
  "wcol-adbc": ["wcol", "wcol-arrow", "wcol-data", "wcol-plan"],
  "wcol-node-wasm": ["wcol-exec"],
  "wcol-coordinator-wasm": ["wcol-exec", "wcol-plan"],
  "wcol-nodejs": ["wcol", "wcol-arrow", "wcol-data", "wcol-exec", "wcol-host", "wcol-plan"],
  "wcol-python": ["wcol", "wcol-arrow", "wcol-data", "wcol-host"],
  "wcol-reducer-server": ["wcol-data", "wcol-exec", "wcol-host", "wcol-http"],
  "wcol-tables": ["wcol", "wcol-cache", "wcol-data", "wcol-exec", "wcol-host", "wcol-lake", "wcol-parquet", "wcol-plan", "wcol-remote"],
  "wcol-server": ["wcol", "wcol-athena", "wcol-cache", "wcol-data", "wcol-host", "wcol-http", "wcol-lake", "wcol-plan", "wcol-remote", "wcol-request", "wcol-tables"],
};

/** The modules of `wcol-aggregate` that compute, on buffers alone (its AGENTS.md). */
const AGGREGATE_KERNELS = [
  "agg", "arena", "bypass", "bytes", "columns", "fold", "frame", "heap", "key", "pack", "partitions", "rank", "raw", "run", "schema", "sketch", "stream", "table", "text",
];

/**
 * The TypeScript runtime, lowest first: what the graph is, a host that runs one task of it,
 * and a coordinator that runs the graph. A Cloudflare node is a host, so it knows no coordinator.
 * The runtime knows none of what embeds it: the browser page, the Cloudflare Workers with their
 * console, and the Node.js package, which is published alone and imports nothing of the others.
 */
const TS_LAYERS: readonly { readonly folder: string; readonly above: readonly string[] }[] = [
  { folder: "src/runtime/concurrency.ts", above: ["src/runtime/host", "src/runtime/coordinator"] },
  { folder: "src/runtime/error-class.ts", above: ["src/runtime/host", "src/runtime/coordinator"] },
  { folder: "src/runtime/execution-graph.ts", above: ["src/runtime/host", "src/runtime/coordinator"] },
  { folder: "src/runtime/host", above: ["src/runtime/coordinator"] },
  { folder: "src/runtime", above: ["src/browser", "cloudflare", "nodejs"] },
  { folder: "src/browser", above: ["cloudflare", "nodejs"] },
  { folder: "cloudflare/src/node", above: ["src/runtime/coordinator", "cloudflare/src/coordinator"] },
  { folder: "cloudflare/src", above: ["src/browser", "cloudflare/console", "nodejs"] },
  { folder: "cloudflare/console", above: ["src/browser", "nodejs"] },
  { folder: "nodejs", above: ["src", "cloudflare"] },
];
/** A static or dynamic import's, or a re-export's, module. */
const IMPORT = /(?:\bfrom|\bimport)\s*\(?\s*["']([^"']+)["']/g;

/**
 * An error made with no class: `new Error(`, `new TypeError(`, `new RangeError(` and the like,
 * not `new WcolError(`.
 */
const PLAIN_ERROR = /\bnew (?!WcolError\b)\w*Error\(/;

/** `wcol-exec`'s modules, lowest first. Its tests may use any of them. */
const EXEC_MODULES = ["program", "kernels", "transport", "tasks", "stream_pool", "ffi"];
const TEST_FILE = /(?:^|[/\\])(?:tests|testing|fixtures)(?:\.rs$|[/\\])/;

type Metadata = {
  readonly packages: readonly {
    readonly name: string;
    /** `kind` is null for what the crate itself is built on, not its tests or build script. */
    readonly dependencies: readonly { readonly name: string; readonly kind: string | null }[];
    readonly targets: readonly { readonly kind: readonly string[]; readonly src_path: string }[];
  }[];
};

/** The crates of the workspace whose folder in `rust/` is `folder`, as Cargo sees them. */
function cratesOf(folder: string): Metadata["packages"] {
  const args = ["metadata", "--format-version", "1", "--no-deps", "--manifest-path", path.join(folder, "Cargo.toml")];
  const { packages }: Metadata = JSON.parse(execFileSync("cargo", args, { cwd: rust, encoding: "utf8" }));
  return packages;
}

describe("architecture (docs/crate-layout.md)", () => {
  it("embeds in a Rust program with no procedural macro and no C to compile", () => {
    const args = ["tree", "-p", "wcol", "--no-default-features", "--edges", "normal,build", "--prefix", "none", "--format", "{p}", "--locked"];
    const tree = execFileSync("cargo", args, { cwd: rust, encoding: "utf8" });
    const crates = new Set(tree.split("\n").filter(Boolean).map((line) => line.split(" ")[0]!));
    assert.ok(crates.has("wcol-plan"), "read the tree");
    assert.deepEqual(["syn", "quote", "proc-macro2", "cc"].filter((slow) => crates.has(slow)), []);
  });

  it("builds each crate on the layers below it alone", () => {
    const packages = cratesOf(".");
    const crates = new Set(packages.map((crate) => crate.name));
    const layers = packages.map(({ name, dependencies }) => {
      const built = dependencies.filter((on) => on.kind === null && crates.has(on.name)).map((on) => on.name);
      return [name, [...new Set(built)].sort()];
    });
    assert.deepEqual(Object.fromEntries(layers), LAYERS);
  });

  // A lint table would ask it of tests and examples too, whose helpers may unwrap.
  it("has each library and binary root ask clippy for unwrap_used", () => {
    const notShipped = new Set(["test", "example", "bench", "custom-build"]);
    const crates = [...cratesOf("."), ...cratesOf("wcol-datafusion")];
    const shipped = crates.flatMap(({ targets }) => targets.filter(({ kind }) => !kind.some((of) => notShipped.has(of))));
    assert.ok(shipped.length >= crates.length, "a crate has no library or binary");
    const silent = shipped.filter(({ src_path }) => !/^#!\[warn\(clippy::unwrap_used\)\]$/m.test(fs.readFileSync(src_path, "utf8")));
    assert.deepEqual(silent.map(({ src_path }) => path.relative(root, src_path)), [], "add #![warn(clippy::unwrap_used)]");
  });

  it("has each wcol-exec module use only those below it", () => {
    const src = path.join(rust, "wcol-exec/src");
    const files = fs.readdirSync(src, { recursive: true, encoding: "utf8" }).filter((file) => file.endsWith(".rs"));
    for (const [at, module] of EXEC_MODULES.entries()) {
      const above = EXEC_MODULES.slice(at + 1).join("|");
      const own = files.filter((file) => (file === `${module}.rs` || file.startsWith(`${module}${path.sep}`)) && !TEST_FILE.test(file));
      assert.ok(own.length > 0, `wcol-exec has no module ${module}`);
      if (above === "") continue;
      const upward = new RegExp(`\\b(?:crate|super)::(?:\\{[^;]*?)?\\b(?:${above})\\b`);
      for (const file of own) {
        const code = fs.readFileSync(path.join(src, file), "utf8").replace(/\/\/.*/g, "").split(/#\[cfg\(test\)\]\s+mod \w+ \{/)[0] ?? "";
        assert.equal(upward.exec(code)?.[0], undefined, `${file} uses a module above its own`);
      }
    }
  });

  it("has no kernel module of wcol-aggregate take the config, the state or the statistics", () => {
    const src = path.join(rust, "wcol-aggregate/src");
    const files = fs.readdirSync(src, { recursive: true, encoding: "utf8" }).filter((file) => file.endsWith(".rs") && !TEST_FILE.test(file));
    for (const module of AGGREGATE_KERNELS) {
      const own = files.filter((file) => file === `${module}.rs` || file.startsWith(`${module}${path.sep}`));
      assert.ok(own.length > 0, `wcol-aggregate has no module ${module}`);
      for (const file of own) {
        const code = fs.readFileSync(path.join(src, file), "utf8").replace(/\/\/.*/g, "");
        assert.equal(/\bcrate::(?:state|config|stats)\b|\b(?:\w*Config|(?:Reduce|Combine|Spill)Stats)\b/.exec(code)?.[0], undefined, `${file} is a kernel`);
      }
    }
  });

  // Cargo gives `wcol-host` the whole planner, SQL included. It may name the graph it runs and
  // the one constant it sizes a row scan by, and nothing else (`rust/wcol-host/AGENTS.md`).
  it("has wcol-host use of the planner only the graph's types", () => {
    const src = path.join(rust, "wcol-host/src");
    const files = fs.readdirSync(src, { recursive: true, encoding: "utf8" }).filter((file) => file.endsWith(".rs"));
    assert.ok(files.length > 0, "wcol-host has no source");
    const allowed = /^wcol_plan::plan::(?:execution_graph::\w*|physical_plan::ROW_SCAN_EIGHTHS)$/;
    for (const file of files) {
      const code = fs.readFileSync(path.join(src, file), "utf8").replace(/\/\/.*/g, "");
      for (const [used] of code.matchAll(/\bwcol_plan::[\w:]+/g)) {
        assert.match(used, allowed, `${file} uses ${used}`);
      }
    }
  });

  it("has the TypeScript runtime's lower layers import nothing from above", () => {
    for (const { folder, above } of TS_LAYERS) {
      const dir = path.join(root, folder);
      const files = fs.statSync(dir).isFile() ? [dir] : sources(dir);
      assert.ok(files.length > 0, `${folder} has no TypeScript`);
      for (const file of files) {
        for (const [, spec] of fs.readFileSync(file, "utf8").matchAll(IMPORT)) {
          if (spec === undefined || !spec.startsWith(".")) continue;
          const target = path.relative(root, path.resolve(path.dirname(file), spec));
          const upward = above.find((layer) => target === layer || target.startsWith(`${layer}${path.sep}`));
          assert.equal(upward, undefined, `${path.relative(root, file)} imports ${target}, which is above it`);
        }
      }
    }
  });

  it("classes every error the shipped TypeScript makes (src/runtime/error-class.ts)", () => {
    for (const made of ["new Error(", "new TypeError(", "new RangeError(", "new SyntaxError(", "new DOMException("]) {
      assert.equal(PLAIN_ERROR.test(`throw ${made}"why");`), made !== "new DOMException(", made);
    }
    assert.equal(PLAIN_ERROR.test(`throw new WcolError("bug", "why");`), false);
    // Not `cloudflare/console`, a page that shows a job and runs none, nor `nodejs`, whose own
    // `WcolError` has a `code` (`nodejs/error.js`) and whose misuse is a `TypeError`.
    const shipped = [...sources(path.join(root, "src")), ...sources(path.join(root, "cloudflare/src"))];
    const plain = shipped.flatMap((file) => {
      const name = path.relative(root, file);
      const lines = fs.readFileSync(file, "utf8").split("\n");
      return lines.flatMap((line, at) => (PLAIN_ERROR.test(line) ? [`${name}:${at + 1}`] : []));
    });
    assert.deepEqual(plain, [], "make it a WcolError, which says what the failure means for the job");
  });
});
