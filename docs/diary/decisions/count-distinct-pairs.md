# Exact `COUNT(DISTINCT)` via group-partitioned pair tables

<!-- area: aggregation -->

> **Adopted** · [count-distinct.md](https://github.com/davidgtonge/wcol/blob/main/rust/wcol-aggregate/docs/count-distinct.md) · [PR #7](https://github.com/davidgtonge/wcol/pull/7) · [PR #11](https://github.com/davidgtonge/wcol/pull/11) · [PR #115](https://github.com/davidgtonge/wcol/pull/115)

## Hypothesis

Exact `COUNT(DISTINCT)` can reuse WCOL's hash reducer and partitioned spill machinery without per-group hash sets by deduplicating `(group, value)` pairs in the same flat table, partitioning by group hash so one group's pairs stay together, and folding each group's pairs into one row at the end.

## What was tried & results

- Stored `(group, value)` pairs in the reducer table and routed/partitioned them by the **group's** hash (`By::Group`). Only when every segment of a partition belongs to a single oversized group does a split partition by the pair's own hash (`By::Key`), carrying the folded group across child partitions.
- **First, folding in hash order ([PR #7](https://github.com/davidgtonge/wcol/pull/7)):** Sorted pairs on group hash rather than by full key comparisons, later with a radix sort on group bits ([PR #58](https://github.com/davidgtonge/wcol/pull/58)).
- **Now, folding in place with no sort ([PR #115](https://github.com/davidgtonge/wcol/pull/115)):** The sort was most of the fold. The table re-indexes its pairs by group and merges each into its group's first row, so it then holds the groups themselves. On full hits at 6 GiB and 6 threads on one shared Mac (medians of 3 runs, interleaved with main), Q13's finalise step went from 1,687 ms to 536 ms and its wall time from 689 ms to 494 ms, with the same answers.
- **Countless distinct combiners ([PR #11](https://github.com/davidgtonge/wcol/pull/11)):** When every aggregate is `COUNT(DISTINCT)`, a pair only needs presence, not a frequency count—scans skip state updates and send empty counts, and folds count each pair once.
- **A wrong answer fixed ([PR #123](https://github.com/davidgtonge/wcol/pull/123)):** `COUNT(DISTINCT x)` beside `COUNT(x)` of the same column gave their sum in both. Reducers now place each aggregate by its position, not by its kind and column, and the feature matrix has cases for it.

## Decision

Implemented exact `COUNT(DISTINCT)` directly on the shared reducer table and partitioned spill path, avoiding nested per-group hash sets and keeping memory strictly bounded.
