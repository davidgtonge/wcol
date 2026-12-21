# Exact `COUNT(DISTINCT)` via group-partitioned pair tables

<!-- area: aggregation -->

> **Adopted** · [count-distinct.md](https://github.com/davidgtonge/wcol/blob/main/rust/wcol-aggregate/docs/count-distinct.md) · [PR #7](https://github.com/davidgtonge/wcol/pull/7) · [PR #11](https://github.com/davidgtonge/wcol/pull/11)

## Hypothesis

Exact `COUNT(DISTINCT)` can reuse WCOL's hash reducer and partitioned spill machinery without per-group hash sets by deduplicating `(group, value)` pairs in the same flat table, partitioning by group hash so one group's pairs stay together, and folding in hash order.

## What was tried & results

- Stored `(group, value)` pairs in the reducer table and routed/partitioned them by the **group's** hash (`By::Group`). Only when every segment of a partition belongs to a single oversized group does a split partition by the pair's own hash (`By::Key`), carrying the folded group across child partitions.
- **Hash-order folding ([PR #7](https://github.com/davidgtonge/wcol/pull/7)):** Folded pairs by sorting on group hash rather than full key comparisons, then further sped reducer pair sorting with radix sort on group bits ([PR #58](https://github.com/davidgtonge/wcol/pull/58)).
- **Countless distinct combiners ([PR #11](https://github.com/davidgtonge/wcol/pull/11)):** When every aggregate is `COUNT(DISTINCT)`, a pair only needs presence, not a frequency count—scans skip state updates and send empty counts, and folds count present runs directly.

## Decision

Implemented exact `COUNT(DISTINCT)` directly on the shared reducer table and partitioned spill path, avoiding nested per-group hash sets and keeping memory strictly bounded.
