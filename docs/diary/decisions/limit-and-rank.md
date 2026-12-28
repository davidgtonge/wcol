# Bounded two-pass ranking and key-ordered `LIMIT`

> **Adopted** · [limit-and-rank.md](https://github.com/davidgtonge/wcol/blob/main/rust/wcol-aggregate/docs/limit-and-rank.md) · [PR #5](https://github.com/davidgtonge/wcol/pull/5) · [PR #51](https://github.com/davidgtonge/wcol/pull/51)

## Hypothesis

Queries with `GROUP BY ... ORDER BY ... LIMIT k` (or unordered `LIMIT k`) should not send millions of groups to the finaliser or hold unbounded sort buffers. Pushing bounds into scans and cutting each reducer's output to its top-k groups in bounded memory should cut both network/finaliser work and scan I/O.

## What was tried & results

- **Reducer-side bounded top-k:** Each reducer ranks its resident table (or each rebuilt spill partition) in place with deterministic tiebreaks in query order (`rank::cut_table`), emitting at most `offset + limit` groups to the finaliser.
- **Key-ordered & unordered grouped `LIMIT` ([PR #51](https://github.com/davidgtonge/wcol/pull/51), merged):** For `LIMIT` ordered by group keys (≤1024) or unordered `LIMIT`, both scans and reducers keep only the smallest groups by key and discard rows past the cut early.
- **Row-query top-k row-group skipping ([PR #5](https://github.com/davidgtonge/wcol/pull/5), merged):** For `ORDER BY ... LIMIT k` row scans on an integer key (Q23, Q24, Q26), the planner copies the first key's footer min/max into the scan program, and each scan skips row groups its own current bound rules out (bounds are not shared across scans yet). Under Cachegrind on the 2M sample (arm64), Q23 on 4 nodes retired 48% fewer instructions (4,087 M → 2,125 M), and Q24/Q26 79% fewer.
- **Unordered row `LIMIT`:** A row query under a `LIMIT` with no `ORDER BY` scanned the whole table, and the root dropped all rows but the first few. The plan now reads only the first row groups that hold `offset + limit` rows when no filter runs, in batches of about as many rows, and every scan ends once it has kept that many. `LIMIT 10` over five columns of full hits went from 2,238 to 16.5 ms from launch to first byte (GitHub x86-64 runner, 4 vCPU, warm, 2026-12-22), and `SELECT * FROM hits LIMIT 10`, which failed because a batch of 105 columns left its pages 8 MB, answers in 34 ms.
- **A rank's limit in the scans ([PR #629](https://github.com/davidgtonge/wcol/pull/629)):** For `ROW_NUMBER() ... WHERE rn = 1` and its like, the window tasks already dropped the rows past the limit as they came, but every row was copied, hashed and sent to them first. Each scan now drops them a batch at a time: the first row of each `UserID` in every 32,768 rows of full hits is 21.9 M of 100 M rows. The first visit of each user went from 12.8 to 6.2 s on arm64 and 14.0 to 7.7 s on x86-64 (GitHub runners, 4 threads, 12 GiB, 2026-12-27), and from 9.1 to 7.2 s and 10.8 to 8.9 s with 3 threads in 1 GiB. The bytes spilled hardly changed, since what spilled was mostly the rows kept. Where nearly every row has a partition of its own a scan stops after its first batch, and the time does not change.

## Decision

Adopted bounded reducer-side top-k cuts, key-ordered `LIMIT` pruning ([PR #51](https://github.com/davidgtonge/wcol/pull/51)), and scan row-group skipping via top-k thresholds ([PR #5](https://github.com/davidgtonge/wcol/pull/5)).
