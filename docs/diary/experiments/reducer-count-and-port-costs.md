# Reducer count vs per-port overhead (16 / 32 / 64 vs 128)

<!-- area: aggregation -->

> **Rejected** (kept 128 cap; fixed port overhead instead) · [PR #16](https://github.com/davidgtonge/wcol/pull/16) · [PR #17](https://github.com/davidgtonge/wcol/pull/17) · [PR #18](https://github.com/davidgtonge/wcol/pull/18) · [PR #29](https://github.com/davidgtonge/wcol/pull/29) · [PR #33](https://github.com/davidgtonge/wcol/pull/33)

## Hypothesis

On a 4-vCPU native host, running 128 hash reducers (32 per core) spends significant time in per-port fan-in and scheduling overhead. Capping reducers at 64, 32, or 16 should reduce wall time on ClickBench full hits.

## What was tried & results

- **First sweep ([PR #16](https://github.com/davidgtonge/wcol/pull/16) / [#17](https://github.com/davidgtonge/wcol/pull/17) / [#18](https://github.com/davidgtonge/wcol/pull/18)):** Changed `HashAggregateConfig::max_reducers` from 128 to 64, 32, and 16. Capping at 16 was clearly slower; 64 gained only ~1.5% overall (~3.5% on arm64 Neoverse-N2).
- **Root-cause fix ([PR #29](https://github.com/davidgtonge/wcol/pull/29), merged):** Cut per-port overhead at 128 reducers directly (ready-port tracking, wake-on-need, full Raw frames).
- **Re-test at 64 on top of #29 ([PR #33](https://github.com/davidgtonge/wcol/pull/33)):** On same-CPU pairs across Xeon 8573C, EPYC 9V74, Neoverse-V3, and Neoverse-N2, 64 vs 128 scattered around zero (−5.4% to +3.8%, no arch average reaching 2%). Heavy grouped queries Q32 (+2% to +15%) and Q33 were consistently slower at 64.

## Decision

Keep the 128 reducer cap and do not add a native-only cap rule. Fixing per-port costs in [PR #29](https://github.com/davidgtonge/wcol/pull/29) eliminated the overhead without sacrificing partition granularity.
