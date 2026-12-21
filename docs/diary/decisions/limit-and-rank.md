# Bounded two-pass ranking and key-ordered `LIMIT`

<!-- area: aggregation -->

> **Adopted** · [limit-and-rank.md](https://github.com/davidgtonge/wcol/blob/main/rust/wcol-aggregate/docs/limit-and-rank.md) · [PR #5](https://github.com/davidgtonge/wcol/pull/5) · [PR #51](https://github.com/davidgtonge/wcol/pull/51)

## Hypothesis

Queries with `GROUP BY ... ORDER BY ... LIMIT k` (or unordered `LIMIT k`) should not send millions of groups to the finaliser or hold unbounded sort buffers. Pushing bounds into scans and cutting each reducer's output to its top-k groups in bounded memory should cut both network/finaliser work and scan I/O.

## What was tried & results

- **Reducer-side bounded top-k:** Each reducer ranks its resident table (or each rebuilt spill partition) in place with deterministic tiebreaks in query order (`rank::cut_table`), emitting at most `offset + limit` groups to the finaliser.
- **Key-ordered & unordered grouped `LIMIT` ([PR #51](https://github.com/davidgtonge/wcol/pull/51), merged):** For `LIMIT` ordered by group keys (≤1024) or unordered `LIMIT`, both scans and reducers keep only the smallest groups by key and discard rows past the cut early.
- **Row-query top-k bound pushdown ([PR #5](https://github.com/davidgtonge/wcol/pull/5), merged):** For `ORDER BY ... LIMIT k` row scans (like Q23), the coordinator feeds the current top-k threshold back so scanners skip row groups whose footer min/max statistics cannot beat the bound, cutting Q23 wall time from 1,763 ms → 682 ms at 2 GiB.

## Decision

Adopted bounded reducer-side top-k cuts, key-ordered `LIMIT` pruning ([PR #51](https://github.com/davidgtonge/wcol/pull/51)), and scan row-group skipping via top-k thresholds ([PR #5](https://github.com/davidgtonge/wcol/pull/5)).
