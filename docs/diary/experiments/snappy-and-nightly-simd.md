# Snappy decoder rewrite, nightly `std::simd`, and `x86-64-v3`

<!-- area: parquet-scan -->

> **Partial** (safe-Rust Snappy & `x86-64-v3` merged; nightly `std::simd` rejected) · [PR #39](https://github.com/davidgtonge/wcol/pull/39) · [PR #45](https://github.com/davidgtonge/wcol/pull/45) · [PR #61](https://github.com/davidgtonge/wcol/pull/61) · [PR #66](https://github.com/davidgtonge/wcol/pull/66) · [PR #67](https://github.com/davidgtonge/wcol/pull/67)

## Hypothesis

String-heavy ClickBench queries (Q20–Q27) spend substantial time in Snappy page decompression, and nightly Rust's portable SIMD (`std::simd`) or newer LLVM versions might unlock faster codecs and scan kernels without `unsafe`.

## What was tried & results

- **Snappy decoder lab ([PR #39](https://github.com/davidgtonge/wcol/pull/39)):** Benchmarked WCOL's safe-Rust decoder against `snap`, `minlz`, and C++ snappy (gcc/clang) across 9 full-hits columns. A branchless fast loop moving 64-byte chunks via `select_unpredictable` lifted URL decode from 1.47 → 2.65 GB/s (Xeon) and 2.10 → 3.11 GB/s (Neoverse-N2, branch misses 43 → 9.5/KB), speeding up Q20–Q27 by **18–43%** end-to-end.
- **Nightly `std::simd` & compiler lab ([PR #61](https://github.com/davidgtonge/wcol/pull/61)):**
  - **Compiler version (1.94 vs 1.97 vs nightly + `wcol-predicate/simd`):** Flat geomean across all 43 queries (0.994–1.001×).
  - **Nightly `u8x16::swizzle_dyn` for short overlapping Snappy copies (`sh`):** Used hardware `tbl` on arm64 (+29–41% on UserID/ClientIP) but **scalarised in prebuilt `core` on x86-64 and Wasm**, slowing x86 end-to-end by +2.0% (Q20 +5.2%).
  - **Stable non-overlapping 32-byte copies (`ov`):** Won on **both** arches with zero SIMD or nightly (−3.5% arm64 / −2.8% x86 geomean on 20 string queries; Q24 −10.9%, Q26 −9.1%).
  - **`-C target-cpu=x86-64-v3` on stable 1.94:** Geomean **0.9565×** over default x86-64 (Q1 −20%, Q2 −17%, Q7 −15%, Q29 −12%).
  - **`minlz`:** ran at 0.32–0.77× the speed of WCOL's safe loop.

## Decision

Rejected nightly `std::simd` (closed [PR #39](https://github.com/davidgtonge/wcol/pull/39) and [#61](https://github.com/davidgtonge/wcol/pull/61) as completed labs). Landed the stable-Rust wins directly: branchless Snappy fast loop ([PR #45](https://github.com/davidgtonge/wcol/pull/45)), non-overlapping 32-byte copies ([PR #67](https://github.com/davidgtonge/wcol/pull/67)), and `x86-64-v3` native builds ([PR #66](https://github.com/davidgtonge/wcol/pull/66)).
