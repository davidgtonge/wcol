# Regex engine selection: `regex-lite` vs `regex-automata`

<!-- area: parquet-scan -->

> **Adopted** (`regex-automata` bounded backtracker + PikeVM) · [PR #52](https://github.com/davidgtonge/wcol/pull/52) · [`76155240`](https://github.com/davidgtonge/wcol/commit/76155240) · [`5237dab7`](https://github.com/davidgtonge/wcol/commit/5237dab7)

## Hypothesis

WCOL initially chose `regex-lite` to keep the Wasm binary small, but ClickBench Q28 (`REGEXP_REPLACE` over `Referer`) ran slowly (~1,850 ns/value). Switching to the `regex` crate's backtracker should cut Q28 time dramatically if memory can stay bounded.

## What was tried & results

- **Experiment (branch `regex-experiment`):** Benchmarked `regex` with `perf-backtrack` on Q28's pattern over the 2M sample's referers: dropped per-value latency from **~1,850 ns → ~510 ns** (3.6× faster).
- **Bounding constraint:** The standard `regex` facade could not honour WCOL's strict memory accounting—its backtracker fixed the visited set at 256 KiB (taking a 25 MB stack on a 40 KB value) and kept hidden per-thread caches.
- **Production design ([`76155240`](https://github.com/davidgtonge/wcol/commit/76155240)):** Used `regex-automata` directly with an owned 4 KiB visited set (covering 99.95% of 2M referers), falling back to PikeVM on longer strings, with all NFA + cache memory (~2 MiB) accounted in the scan floor. Preserved RE2 semantics and shared one engine across native and Wasm.
- **Follow-up ([PR #52](https://github.com/davidgtonge/wcol/pull/52), merged):** Short-circuited trailing `.*$` patterns on Q28.

## Decision

Replaced `regex-lite` with bounded `regex-automata` ([`76155240`](https://github.com/davidgtonge/wcol/commit/76155240)), explicitly raising the node Wasm size ceiling ([`5237dab7`](https://github.com/davidgtonge/wcol/commit/5237dab7)) in exchange for 3.6× faster regex execution and bounded memory.
