# Replacing WCOL's hash index with `hashbrown`

<!-- area: aggregation -->

> **Rejected** (kept custom columnar index + added batched probing & prefetch) · [PR #55](https://github.com/davidgtonge/wcol/pull/55) · [`839b0b2b`](https://github.com/davidgtonge/wcol/commit/839b0b2b)

## Hypothesis

Switching WCOL's open-addressed 8-slot tag index to Rust's `hashbrown` (SwissTable SIMD control bytes) should speed up hash table probing and close an observed ~2× microbenchmark gap.

## What was tried & results

- Micro-benchmarked 4M rows (8 B key + 1 sum; 32 B key + 4 sums; 80 B string keys) across 1%, 10%, and 99% uniqueness comparing WCOL's index, `hashbrown` as an index, `hashbrown` storing whole groups inline (AoS), and radix partitioning + WCOL index:
  - **1% unique (32 B key):** WCOL 19.4 ns/row vs `hashbrown` index 18.5 ns/row vs whole-group-in-slot **5.5 ns/row**.
  - **99% unique (8 B key):** WCOL 45.2 ns/row vs `hashbrown` index **73.7 ns/row** vs radix + WCOL **10.1 ns/row**.
- `hashbrown` as a drop-in index was never meaningfully faster (on arm64 NEON its tag group is 8 bytes, identical to WCOL's) and was slower at high uniqueness because growth re-probes hashes in random table order rather than scanning a contiguous hash column.
- The 2–3.5× in-cache advantage came from **AoS whole-group layout** (one cache line for lookup + update), which loses once groups exceed CPU cache.

## Decision

Keep WCOL's custom columnar open-addressed index. Invested instead in batched key probing ([`839b0b2b`](https://github.com/davidgtonge/wcol/commit/839b0b2b)) and run-ahead software prefetching of index slots and candidate keys ([PR #55](https://github.com/davidgtonge/wcol/pull/55), merged).
