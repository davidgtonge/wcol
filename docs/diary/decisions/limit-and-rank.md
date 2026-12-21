# Bounded two-pass ranking and key-ordered `LIMIT`

<!-- area: aggregation -->

> **Adopted** · [limit-and-rank.md](https://github.com/davidgtonge/wcol/blob/main/rust/wcol-aggregate/docs/limit-and-rank.md) · [PR #5](https://github.com/davidgtonge/wcol/pull/5) · [PR #51](https://github.com/davidgtonge/wcol/pull/51)

## Hypothesis

Queries with `GROUP BY ... ORDER BY ... LIMIT k` (or unordered `LIMIT k`) should not send millions of groups to the finaliser or hold unbounded sort buffers. Pushing bounds into scans and cutting each reducer's output to its top-k groups in bounded memory should cut both network/finaliser work and scan I/O.

## What was tried & results

- **Reducer-side bounded top-k:** Each reducer ranks its resident table (or each rebuilt spill partition) in place with deterministic tiebreaks in query order (`rank::cut_table`), emitting at most `offset + limit` groups to the finaliser.
- **Key-ordered & unordered grouped `LIMIT` ([PR #51](https://github.com/davidgtonge/wcol/pull/51), merged):** For `LIMIT` ordered by group keys (≤1024) or unordered `LIMIT`, both scans and reducers keep only the smallest groups by key and discard rows past the cut early.
- **Row-query top-k row-group skipping ([PR #5](https://github.com/davidgtonge/wcol/pull/5), merged):** For `ORDER BY ... LIMIT k` row scans on an integer key (Q23, Q24, Q26), the planner copies the first key's footer min/max into the scan program, and each scan skips row groups its own current bound rules out (bounds are not shared across scans yet). Under Cachegrind on the 2M sample (arm64), Q23 on 4 nodes retired 48% fewer instructions (4,087 M → 2,125 M), and Q24/Q26 79% fewer.

## Decision

Adopted bounded reducer-side top-k cuts, key-ordered `LIMIT` pruning ([PR #51](https://github.com/davidgtonge/wcol/pull/51)), and scan row-group skipping via top-k thresholds ([PR #5](https://github.com/davidgtonge/wcol/pull/5)).
