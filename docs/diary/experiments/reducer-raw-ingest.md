# Merging Raw frames directly into reducer update kernels

<!-- area: aggregation -->

> **Rejected** (closed unmerged) · [PR #31](https://github.com/davidgtonge/wcol/pull/31)

## Hypothesis

When a reducer ingests forwarded `Raw` frames from a scanner, decoding them into one-row `States` words before merging wastes instructions and memory bandwidth. Merging `Raw` inputs and `States` frames in place should speed up high-cardinality queries like Q32.

## What was tried & results

- Rewrote `wcol-aggregate`'s merge path in [PR #31](https://github.com/davidgtonge/wcol/pull/31) with iterator-generic kernels (`set_rows`, `add_rows`, `extreme_rows`) and four macro families (`counts!`, `ints!`, `floats!`, `addends!`) reading `Raw` and `States` frames in place.
- Single-thread cachegrind on Q32 cut instructions by −5%.
- On full hits (arm64 Neoverse-N2, same CPU against main), wall time did not move: Q32 0.98 → 0.99, suite geomean 0.742 → 0.736.
- Complexity cost: +280 net production lines and four macro families vs main's 88-line column-at-a-time raw decode.

## Decision

Closed [PR #31](https://github.com/davidgtonge/wcol/pull/31) unmerged. The 5% instruction saving did not translate to wall time and did not justify the added code complexity.
