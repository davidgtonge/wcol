/**
 * Build the node or coordinator Wasm from `rust/` with the pinned toolchain.
 * `rust/.cargo/config.toml` sets panic=abort for wasm32.
 *
 *   node scripts/build-split-wasm.mjs node
 *   node scripts/build-split-wasm.mjs node gzip
 *   node scripts/build-split-wasm.mjs coordinator
 *   node scripts/build-split-wasm.mjs coordinator iceberg
 *
 * Both builds read ZSTD pages: a job of one scan runs it on the coordinator. `gzip` adds the
 * scanner's gzip page decoder to the node build alone, which such a job does not use.
 *
 * `iceberg` lets the coordinator plan over Iceberg tables. The node's scans need nothing for it.
 *
 * Both builds always turn on `kmeans` (`CREATE MODEL`), which native builds leave out: the
 * hosts drive the resident k-means through exports only it links.
 *
 * ZSTD is libzstd, C compiled for wasm32 by the `cc` crate, which needs a clang with the
 * WebAssembly backend: `CC_wasm32_unknown_unknown` and `AR_wasm32_unknown_unknown` name it
 * and its llvm-ar. Unset on macOS, whose own clang has no such backend, they are Homebrew's
 * LLVM (`brew install llvm`); elsewhere `cc` uses `clang` and `llvm-ar` from the path
 * (`apt-get install clang llvm` on Ubuntu).
 */
import { execFileSync } from "node:child_process";
import { gzipSync } from "node:zlib";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { COORDINATOR_EXPORTS, POOL_EXPORTS } from "../src/runtime/host/wasm-exports.ts";
import { PLANNER_EXPORTS, wasmExportNames } from "./node-wasm-exports.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const rustDir = path.join(root, "rust");
const which = process.argv[2];
/** What each module may take beside what it always has. */
const OPTIONAL = { node: "gzip", coordinator: "iceberg" };
const option = process.argv[3];
if (!(which in OPTIONAL) || (option !== undefined && option !== OPTIONAL[which])) {
  console.error("usage: build-split-wasm.mjs node [gzip] | coordinator [iceberg]");
  process.exit(2);
}

const pkg = which === "node" ? "wcol-node-wasm" : "wcol-coordinator-wasm";
const artifact = which === "node" ? "wcol_node.wasm" : "wcol_coordinator.wasm";

const cargo = [
  "build",
  "-p",
  pkg,
  "--target",
  "wasm32-unknown-unknown",
  "--release",
  "--offline",
];
cargo.push("--features", ["kmeans", ...(option ? [option] : [])].join(","));
// Code that no loop over rows runs is made small rather than fast: the parser of regular
// expressions, which a scan runs once as it opens, and the coordinator's planner. For the parser
// that saves 16 KB gzipped of the node module, and costs a pattern some microseconds, or 0.7 ms
// if it is as large as a scan takes. The rest, the search among it, stays at opt-level 3.
const SMALL = ["regex-syntax", ...(which === "coordinator" ? ["wcol-plan"] : [])];
for (const name of SMALL) cargo.push("--config", `profile.release.package.${name}.opt-level="z"`);
/**
 * libzstd without its second decoder, which saves 3.9 KB gzipped. It is only ever used for blocks
 * with over 16 MB of their frame before them, and Parquet's pages are far smaller. The first
 * decodes those too.
 */
const ZSTD_CFLAGS = "-DZSTD_FORCE_DECOMPRESS_SEQUENCES_SHORT=1";
/** Where Homebrew keeps LLVM: as `brew` says, or else its folder on Apple silicon and then on Intel. */
function homebrewLlvm() {
  const places = ["/opt/homebrew/opt/llvm", "/usr/local/opt/llvm"];
  try {
    places.unshift(execFileSync("brew", ["--prefix", "llvm"], { encoding: "utf8", stdio: ["ignore", "pipe", "ignore"] }).trim());
  } catch {
    // No `brew` on the path: LLVM may still be in one of its usual folders.
  }
  return places.map((place) => path.join(place, "bin")).find((bin) => fs.existsSync(path.join(bin, "clang")));
}

/** The C toolchain for libzstd: the environment's, or on macOS Homebrew's LLVM. */
function wasmC() {
  if (process.env.CC_wasm32_unknown_unknown) return {};
  if (process.platform !== "darwin") return {};
  const llvm = homebrewLlvm();
  if (!llvm) {
    console.error(
      "ZSTD's C needs a clang with the WebAssembly backend: `brew install llvm`, or set " +
        "CC_wasm32_unknown_unknown and AR_wasm32_unknown_unknown",
    );
    process.exit(2);
  }
  return {
    CC_wasm32_unknown_unknown: path.join(llvm, "clang"),
    AR_wasm32_unknown_unknown: path.join(llvm, "llvm-ar"),
  };
}

/** The C library `zstd-sys` brings for Wasm, by the prefix of its functions. */
const ZSTD_LIBC = "rust_zstd_wasm_shim_";
const WASM_FEATURES = [
  "--enable-simd",
  "--enable-bulk-memory",
  "--enable-multivalue",
  "--enable-nontrapping-float-to-int",
  "--enable-sign-ext",
];

/** The stack each module has had from the start: Rust's default. */
const STACK_BYTES = 1 << 20;
/**
 * `--low-memory-unused` lets wasm-opt move a constant added to an address into the offset of the
 * load or store, where the sum may not wrap. It takes it that no address under this is used
 * (Binaryen's own number), so that one which a module does use cannot have wrapped.
 */
const LOW_MEMORY = 1024;
/** The linker's symbol for where static data starts: it puts the stack under that, and nothing else. */
const DATA_START = "__global_base";

/** Fail unless the module linked at `file` has its data, and all of its stack, past `LOW_MEMORY`. */
function checkLowMemory(file) {
  const { exports } = new WebAssembly.Instance(new WebAssembly.Module(fs.readFileSync(file)));
  const start = exports[DATA_START]?.value;
  if (start >= LOW_MEMORY + STACK_BYTES) return;
  console.error(`${which} wasm has its data from ${start}, which leaves no stack of ${STACK_BYTES} bytes past ${LOW_MEMORY}`);
  process.exit(1);
}

/**
 * Take `zstd-sys`'s C library out of the module's exports, and with it what nothing calls: its
 * `qsort`, about 35 KB, is for building dictionaries. rustc exports all of it, as each function
 * is `#[no_mangle]`, but no host reads one. libzstd's own calls keep the rest. `DATA_START` goes
 * too, as only `checkLowMemory` reads it.
 */
function dropZstdExports(from, to) {
  const names = wasmExportNames(fs.readFileSync(from));
  const kept = names.filter((name) => !name.startsWith(ZSTD_LIBC) && name !== DATA_START);
  const graph = `${to}.exports.json`;
  fs.writeFileSync(graph, JSON.stringify([
    { name: "host", root: true, reaches: kept },
    ...kept.map((name) => ({ name, export: name })),
  ]));
  // It lists all it takes out on stdout.
  execFileSync("wasm-metadce", [...WASM_FEATURES, from, "--graph-file", graph, "-o", to], {
    stdio: ["ignore", "ignore", "inherit"],
  });
  fs.rmSync(graph);
}

const built = path.join(rustDir, "target/wasm32-unknown-unknown/release", artifact);
execFileSync("cargo", cargo, {
  cwd: rustDir,
  stdio: "inherit",
  env: {
    ...process.env,
    ...wasmC(),
    CFLAGS_wasm32_unknown_unknown: ZSTD_CFLAGS,
    RUSTFLAGS: [
      "-C panic=abort -C target-feature=+simd128",
      `-C link-arg=--export=${DATA_START} -C link-arg=-zstack-size=${LOW_MEMORY + STACK_BYTES}`,
    ].join(" "),
  },
});
// The result takes the place of cargo's own.
const optTemp = `${built}.opt`;
checkLowMemory(built);
dropZstdExports(built, optTemp);
execFileSync(
  "wasm-opt",
  ["-O3", "--low-memory-unused", "--strip-debug", "--strip-producers", ...WASM_FEATURES, optTemp, "-o", optTemp],
  { stdio: "inherit" },
);
fs.renameSync(optTemp, built);

const bytes = fs.readFileSync(built);
const gzipped = gzipSync(bytes).byteLength;
const exports = wasmExportNames(bytes);
console.log(
  JSON.stringify({
    artifact,
    bytes: bytes.byteLength,
    gzipped,
  }),
);

const required = which === "node" ? POOL_EXPORTS : [...POOL_EXPORTS, ...COORDINATOR_EXPORTS];
const missing = required.filter((name) => !exports.includes(name));
if (missing.length) {
  console.error(`${which} wasm is missing exports its hosts call: ${missing.join(", ")}`);
  process.exit(1);
}

if (which === "node") {
  // The user approves each raise. The last was on 2027-01-02, for the joins that look a small table
  // up in the scan, which take some 10,600 gzipped. The gzip build, which CI does not make, has as
  // much more as its decoder took on 2026-12-23.
  //
  // CI's figure decides, from Binaryen 108 on Linux. A Mac with a newer one makes the module some
  // 11,000 bytes smaller. For a figure within 300 bytes of CI's, run this file's cargo,
  // `wasm-metadce` and `wasm-opt` commands in a Debian 12 container with the pinned Rust
  // (`apt-get install binaryen clang llvm`). Measure a change by the whole module: inlining moves
  // code between functions, so their own sizes do not add up to it.
  const [budget, gzipBudget] = option === "gzip" ? [2_006_000, 779_000] : [1_960_000, 750_000];
  const banned = exports.filter((name) => PLANNER_EXPORTS.includes(name));
  if (banned.length) {
    console.error(`node wasm exports planner symbols: ${banned.join(", ")}`);
    process.exit(1);
  }
  if (bytes.byteLength > budget || gzipped > gzipBudget) {
    console.error(
      `node wasm over budget: ${bytes.byteLength} bytes, ${gzipped} gzipped (limits ${budget} / ${gzipBudget})`,
    );
    process.exit(1);
  }
}
