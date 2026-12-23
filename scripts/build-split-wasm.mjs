/**
 * Build the node or coordinator Wasm from `rust/` with the pinned toolchain.
 * `rust/.cargo/config.toml` sets panic=abort for wasm32.
 *
 *   node scripts/build-split-wasm.mjs node
 *   node scripts/build-split-wasm.mjs node gzip
 *   node scripts/build-split-wasm.mjs node zstd
 *   node scripts/build-split-wasm.mjs node gzip,zstd
 *   node scripts/build-split-wasm.mjs coordinator
 *   node scripts/build-split-wasm.mjs coordinator zstd
 *   node scripts/build-split-wasm.mjs coordinator iceberg,zstd
 *
 * `gzip` and `zstd` enable the scanner's gzip and ZSTD page decoders. The coordinator runs a
 * small job's scan itself, so a deployment builds both modules with the same ones. The default
 * builds leave them off.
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
import { NODE_ENTRY_EXPORT, PLANNER_EXPORTS, wasmExportNames } from "./node-wasm-exports.mjs";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const rustDir = path.join(root, "rust");
const which = process.argv[2];
const FEATURES = { node: ["gzip", "zstd"], coordinator: ["gzip", "zstd", "iceberg"] };

function optional(arg) {
  if (arg === undefined) return [];
  const names = arg
    .split(",")
    .map((name) => name.trim())
    .filter(Boolean);
  const unique = new Set(names);
  if (
    names.length === 0 ||
    unique.size !== names.length ||
    names.some((name) => !FEATURES[which]?.includes(name))
  ) {
    return null;
  }
  return names;
}

const features = optional(process.argv[3]);
if ((which !== "node" && which !== "coordinator") || features === null) {
  console.error("usage: build-split-wasm.mjs node|coordinator [gzip,zstd], and iceberg for the coordinator");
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
cargo.push("--features", ["kmeans", ...features].join(","));
/** The C toolchain for libzstd: the environment's, or on macOS Homebrew's LLVM. */
function wasmC() {
  if (!features.includes("zstd") || process.env.CC_wasm32_unknown_unknown) return {};
  if (process.platform !== "darwin") return {};
  const llvm = "/opt/homebrew/opt/llvm/bin";
  if (!fs.existsSync(path.join(llvm, "clang"))) {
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

// wasm-opt rewrites the release artifact in place.
const built = path.join(rustDir, "target/wasm32-unknown-unknown/release", artifact);
const optOut = built;
execFileSync("cargo", cargo, {
  cwd: rustDir,
  stdio: "inherit",
  env: {
    ...process.env,
    ...wasmC(),
    RUSTFLAGS: '-C panic=abort -C target-feature=+simd128',
  },
});
const optTemp = `${optOut}.opt`;
execFileSync(
  "wasm-opt",
  [
    "-O3",
    "--strip-debug",
    "--strip-producers",
    "--enable-simd",
    "--enable-bulk-memory",
    "--enable-multivalue",
    "--enable-nontrapping-float-to-int",
    "--enable-sign-ext",
    built,
    "-o",
    optTemp,
  ],
  { stdio: "inherit" },
);
fs.renameSync(optTemp, optOut);

const bytes = fs.readFileSync(optOut);
const gzipped = gzipSync(bytes).byteLength;
const exports = wasmExportNames(bytes);
console.log(
  JSON.stringify({
    artifact,
    bytes: bytes.byteLength,
    gzipped,
  }),
);

if (which === "node") {
  // Raised from 1,000,000 with run-time scan claims and the compact fragment wire, then
  // from 1,100,000 for sparse partition dictionaries, the compact spill codec and
  // reducer-side distinct ranking, then from 1,120,000 for the scan-side combiner (compact
  // partial columns, reducers merging partial states), then from 1,160,000 for the
  // partitioned Parquet sink (`partitionBy`), then from 1,190,000 for dlmalloc's in-place
  // realloc (about 96 KB), which keeps a growing buffer from holding two copies at once.
  // Resident K-means load/round exports add a small amount of node runtime code; raised
  // from 416,000 with the combiner and from 432,000 with the partitioned sink.
  //
  // Every ceiling was then raised by 110,000-120,000 / 40,000-47,000 for the reducer and its
  // stream pool driver (`tasks/reduce`), which runs `OP_HASH_REDUCER` programs: about
  // 118,000 / 43,000 in each build.
  //
  // Optional page codecs keep their own ceilings so the default Snappy build stays at
  // 1,360,000 / 495,000 (measured 1,332,292 / 483,466). Its byte ceiling was then raised to
  // 1,365,000 for the reducer's approx distinct and sparse sketches (galloping sparse merges,
  // sketch arenas, sketches in spill runs): measured 1,362,356 / 494,852.
  //
  // Then the default and gzip ceilings were raised for the scanner's fragment fields (its scan
  // settings and chunk fields on the wire) with the reducer's sketches merged: the default to
  // 1,380,000 / 501,000 (measured 1,374,696 / 498,981), gzip to 1,425,000 / 531,000 (measured
  // 1,419,750 / 528,258).
  // gzip (miniz_oxide): 1,377,343 / 512,339.
  // The old engine's own page decoder, with its flate2 and ruzstd codecs, has since been deleted:
  // gzip pages decode with the scanner's decoder only, and zstd pages, since, with libzstd.
  //
  // Then raised with the user's approval on 2026-12-17 for `REGEXP_REPLACE` on regex's engines
  // in place of regex-lite (regex-automata's NFA, bounded backtracker and PikeVM, with
  // Unicode's simple case folding, 48,044 / 22,625 of it): measured 1,428,181 / 547,344, gzip
  // 1,465,178 / 572,600. Each keeps the margin the ceilings before it had over main's build
  // then (1,104,769 / 424,273, gzip 1,141,705 / 450,067): 24.9% / 18.1%, gzip 24.8% / 18.0%.
  const codecKey = [...features].sort().join(",");
  //
  // ZSTD pages (libzstd's decoder, C compiled for wasm32) were added on 2026-12-19 with ceilings
  // of their own: the default's and gzip's, plus ZSTD's measured cost with a fifth more room.
  // Measured then: default 1,520,239 / 568,852, zstd 1,624,326 / 604,299 (+104,087 / +35,447),
  // gzip 1,555,397 / 592,706, gzip,zstd 1,659,660 / 629,504.
  //
  // The default's gzip ceiling was raised to 655,000 with the user's approval on 2026-12-23, for
  // scans that stop at a LIMIT and grow their page room: main measured 646,400 on CI before.
  //
  // Then the default's were raised to 1,800,000 / 680,000, and zstd's gzip ceiling to 717,000,
  // with the user's approval on 2026-12-23, for the join task on Workers: measured
  // 1,788,033 / 674,121, zstd 1,891,430 / 710,665. gzip's gzipped ceiling went to 710,000 for
  // the same: measured 1,823,112 / 703,683.
  const ceilings = {
    "": [1_800_000, 680_000],
    gzip: [1_829_000, 710_000],
    zstd: [1_912_000, 717_000],
    "gzip,zstd": [1_958_000, 719_000],
  };
  const [budget, gzipBudget] = ceilings[codecKey];
  const banned = exports.filter((name) => PLANNER_EXPORTS.includes(name));
  if (banned.length) {
    console.error(`node wasm exports planner symbols: ${banned.join(", ")}`);
    process.exit(1);
  }
  if (!exports.includes(NODE_ENTRY_EXPORT)) {
    console.error(`node wasm is missing ${NODE_ENTRY_EXPORT}`);
    process.exit(1);
  }
  if (bytes.byteLength > budget || gzipped > gzipBudget) {
    console.error(
      `node wasm over budget: ${bytes.byteLength} bytes, ${gzipped} gzipped (limits ${budget} / ${gzipBudget})`,
    );
    process.exit(1);
  }
}
