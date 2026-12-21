# Cache-sized receiving window & small-table partition rebuild

<!-- area: aggregation -->

> **Rejected** (closed unmerged) · [PR #20](https://github.com/davidgtonge/wcol/pull/20) · [PR #15](https://github.com/davidgtonge/wcol/pull/15)

## Hypothesis

For high-cardinality `GROUP BY`s whose keys rarely repeat, growing a reducer's hash table out of CPU cache wastes work. Holding the receiving table at a 1 MiB cache-sized window, spilling into 16 partitions, and rebuilding each partition in a freshly opened small table should reduce cache misses.

## What was tried & results

- **Small-table rebuild ([`032177dd`](https://github.com/davidgtonge/wcol/commit/032177dd)) + 1 MiB window ([`2778855c`](https://github.com/davidgtonge/wcol/commit/2778855c)):** Decided once at the first growth past 1 MiB (Rule A: stay at window if filling saved <1/8 bytes). On full hits, Q32 improved −16% and Q13 −14%, but Q33 (+16%), Q34 (+14%), and Q39 (+39%) regressed badly because their groups repeat across the full input (Q33 generated 7,400 window spills).
- **Re-deciding with sampled 16-bit fingerprints (Rule F, [`f463ec61`](https://github.com/davidgtonge/wcol/commit/f463ec61)):** Sampled 1-in-8 hashes into a 128 KiB table to stop windowing once repeats appeared. Fixed Q33/Q34 and kept Q32 at −20%, but regressed Q4, Q8, Q15, Q16, and Q18 by +5–11% and Q39 by +22–42%. Geomean worsened on both arches (arm64 V3 0.772 → 0.792, x86 EPYC 9V74 0.871 → 0.884).
- Both rules added ~130 lines of policy state and increased `Q32 shared` speed-gate grants (32 → 40).

## Decision

Closed [PR #20](https://github.com/davidgtonge/wcol/pull/20) unmerged. Kept [PR #15](https://github.com/davidgtonge/wcol/pull/15) (growing the receiving table into half of its target before first spill) and moved high-cardinality investigation to aggregation caching and ClickHouse profiling.
