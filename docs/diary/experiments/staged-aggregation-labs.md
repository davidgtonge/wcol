# Staged, hot/cold, and deferred-rebuild aggregation

> **Rejected** (all five variants closed unmerged) · [PR #50](https://github.com/davidgtonge/wcol/pull/50) · [PR #64](https://github.com/davidgtonge/wcol/pull/64) · [PR #68](https://github.com/davidgtonge/wcol/pull/68) · [PR #76](https://github.com/davidgtonge/wcol/pull/76) · [PR #77](https://github.com/davidgtonge/wcol/pull/77) · [PR #343](https://github.com/davidgtonge/wcol/pull/343)

## Hypothesis

ClickHouse and Polars beat WCOL on high-cardinality `GROUP BY` and `COUNT(DISTINCT)` by keeping active hash tables small and staging or partitioning overflow keys for later cache-local rebuilds. Adopting a bounded-working-set reducer should close that gap.

## What was tried & results

Five successive designs were measured on ClickBench full hits (x86-64 and arm64):

- **ClickHouse-style partial indexing ([PR #50](https://github.com/davidgtonge/wcol/pull/50)):** Indexed the first 24,576 groups, staged overflow keys unindexed, and spilled staged rows by partition. Helped Q30 (−12–14%) and Q32 (−4–8%), but double-inserting every key past the window slowed Q12, Q14, Q16, Q18, Q33, and Q34 by +13–18% and failed the speed gate.
- **Hot/cold 2 MiB table cap ([PR #64](https://github.com/davidgtonge/wcol/pull/64)):** Preferred ≤2 MiB tables and bypassed into in-memory 16-way partition blocks when repeat savings fell below 25–50%. Suite-wide wash (0.990–0.998× wall): upsert dropped 17–45%, but encoding blocks added 40–100 ns/record on string keys (Q18, Q33, Q34 +11–17% on arm64) and ClickHouse's lead queries (Q4, Q15, Q35, Q18) barely moved.
- **Frozen-membership & deferred-rebuild sweep ([PR #68](https://github.com/davidgtonge/wcol/pull/68)):** Tested `frozen`, `l1`, and `runs` combiner modes plus `deferred:65536` and `capped:65536` reducers. Every combiner cap slowed down (+6–12%); only `deferred:65536` (append + 16-way partition spill + presized rebuild) won on heavy queries at 12 GiB (0.886–0.970× geomean), while regressing URL-key queries (Q33/Q34 +9–16%).
- **Productionised `reducer-stage` ([PR #77](https://github.com/davidgtonge/wcol/pull/77) & lab [PR #76](https://github.com/davidgtonge/wcol/pull/76)):** Probed up to 4,096 groups then appended in 64k stages with presized rebuilds (+304 prod lines). At 12 GiB it was mixed (staged queries −2–8%, controls +4–9%). At 1 GiB it amplified recursive spills 1.2–3× (Q18 2.9 → 4.4 GiB written, 6.5 → 12.3 s; Q33 387 → 572 splits, 11.4 → 19.0 s).
- **Ending the first filling early ([PR #343](https://github.com/davidgtonge/wcol/pull/343), 2026-12-24):** a reducer whose first 24,576 groups hardly repeated appended its next 8 fillings without a lookup, so that each key was looked up once, in its partition's rebuild. On 2 threads with 2 GB it was quicker (Q4 2.52 → 2.07 s, Q8 3.99 → 3.52 s). At 12 GiB on CI, only Q4 was (0.96× on Neoverse-N2, 0.91× on EPYC 9V45), and Q13, Q16, Q18 and Q33 took 1.5 to 1.6 times as long. With room, main keeps every group in one table and inserts it once, and the rule adds the second insert that it was to remove. Whether a table will fit is not known at 24,576 groups.

## Decision

Closed [PR #50](https://github.com/davidgtonge/wcol/pull/50), [#64](https://github.com/davidgtonge/wcol/pull/64), [#68](https://github.com/davidgtonge/wcol/pull/68), [#77](https://github.com/davidgtonge/wcol/pull/77), and [#343](https://github.com/davidgtonge/wcol/pull/343) unmerged (keeping #77's forwarding bug fix, merged alone as [PR #84](https://github.com/davidgtonge/wcol/pull/84)). Pivoted to cutting per-key aggregation cost ([PR #80](https://github.com/davidgtonge/wcol/pull/80) → [#89](https://github.com/davidgtonge/wcol/pull/89)) and studying spill amplification directly on main ([PR #85](https://github.com/davidgtonge/wcol/pull/85)).
