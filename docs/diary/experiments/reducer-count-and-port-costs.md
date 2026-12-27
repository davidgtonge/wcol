# Reducer count vs per-port overhead (16 / 32 / 64 vs 128)

> **Rejected** (kept 128 cap; fixed port overhead instead) · [PR #16](https://github.com/davidgtonge/wcol/pull/16) · [PR #17](https://github.com/davidgtonge/wcol/pull/17) · [PR #18](https://github.com/davidgtonge/wcol/pull/18) · [PR #29](https://github.com/davidgtonge/wcol/pull/29) · [PR #33](https://github.com/davidgtonge/wcol/pull/33) · [PR #632](https://github.com/davidgtonge/wcol/pull/632)

## Hypothesis

On a 4-vCPU native host, running 128 hash reducers (32 per core) spends significant time in per-port fan-in and scheduling overhead. Capping reducers at 64, 32, or 16 should reduce wall time on ClickBench full hits.

## What was tried & results

- **First sweep ([PR #16](https://github.com/davidgtonge/wcol/pull/16) / [#17](https://github.com/davidgtonge/wcol/pull/17) / [#18](https://github.com/davidgtonge/wcol/pull/18)):** Changed `HashAggregateConfig::max_reducers` from 128 to 64, 32, and 16. Capping at 16 was clearly slower; 64 gained only ~1.5% overall (~3.5% on arm64 Neoverse-N2).
- **Root-cause fix ([PR #29](https://github.com/davidgtonge/wcol/pull/29), merged):** Cut per-port overhead at 128 reducers directly (ready-port tracking, wake-on-need, full Raw frames).
- **Re-test at 64 on top of #29 ([PR #33](https://github.com/davidgtonge/wcol/pull/33)):** On same-CPU pairs across Xeon 8573C, EPYC 9V74, Neoverse-V3, and Neoverse-N2, 64 vs 128 scattered around zero (−5.4% to +3.8%, no arch average reaching 2%). Heavy grouped queries Q32 (+2% to +15%) and Q33 were consistently slower at 64.
- **Again at 64, for the native host alone ([PR #632](https://github.com/davidgtonge/wcol/pull/632), 2026-12-27, closed):** at most 64 reducers, or 8 a scan if that is more.
  - **At 10 million rows** and 4 threads, opening the reducers is a large part of a short query, so 64 looked good: Q10 28 → 22 ms, Q11 32 → 25 ms, 16 grouping queries 1.08 times faster by geometric mean. Q32 was slower, 287 → 300 ms.
  - **At 100 million rows** it does not show. One pair a processor, 64 over 128, geometric mean of (ms + 10):

    | Processor | 23 grouping queries | 20 others | Q32 | Q33 | Total |
    | --- | ---: | ---: | ---: | ---: | ---: |
    | Neoverse-N2 | 0.979 | 0.986 | 1.046 | 1.012 | 35.9 → 35.4 s |
    | Xeon 6975P-C | 0.972 | 0.972 | 0.984 | 0.980 | 46.7 → 45.5 s |

    The queries without a `GROUP BY`, which the cap cannot touch, moved as much, so the 2 to 3% is the machine's.
  - A cap also moves two other choices made by the count (`many_groups`): whether a `COUNT(DISTINCT)` is partitioned by its group alone, and whether an export with `HAVING` is written as shards.
- **Edge buffers made when first needed (2026-12-27, a prototype, not kept):** with 128 reducers, each edge's consumer buffer was made only if the producer needed a second, and the producer's on its first write. At 10 million rows, opening the tasks took about half the time (Q10 28 → 14 ms, summed over tasks), but ten queries only 1.5% less wall time, Q10 27.0 → 26.7 ms. Most first buffers are used, so the cost only moves. Under mimalloc, which hands used memory out again and so has to clear it, it was no better.

## Decision

Keep the 128 reducer cap and do not add a native-only cap rule. Fixing per-port costs in [PR #29](https://github.com/davidgtonge/wcol/pull/29) eliminated the overhead without sacrificing partition granularity.

The tests of 2026-12-27 change nothing here. Measure a reducer count at 100 million rows: 10 million overstate what opening them costs.
