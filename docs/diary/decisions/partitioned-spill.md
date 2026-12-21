# 16-way hash-partitioned spill vs sorted multiway merge

<!-- area: memory-spill -->

> **Adopted** · [partitioned-spill.md](https://github.com/davidgtonge/wcol/blob/main/rust/wcol-aggregate/docs/partitioned-spill.md)

## Hypothesis

Sorting spilled runs by key and running a multiway merge requires key comparisons during spill and merge, holds one read buffer per run during merge, and couples memory to run count. Hash-partitioning spills into 16 buckets using 4-bit digits of the already-computed 64-bit hash should avoid key sorting, never re-hash keys on rebuild, and keep rebuild memory O(1) in run count.

## What was tried & results

- Replaced sorted runs and multiway merge with **16-way hash-digit partitioning**: each spill counts groups into 16 partitions by 4 bits of their carried hash and writes columnar blocks carrying each group's 8-byte hash.
- Rebuilds read one partition at a time through a single read buffer into the emptied table. If a partition overflows the table, it splits recursively depth-first on the next 4 hash bits (levels 1–8 use the low 32 bits; levels 9–16 re-hash with a second xxh3 seed).
- **Compressed blocks ([PR #93](https://github.com/davidgtonge/wcol/pull/93), merged):** Every spill block, kept in memory or written to the host, is stored as LZ4 when that saves at least 1/16 of it; the encoding lives inside the block, so host contracts are unchanged. See [spill block compression](/engineering/experiments/spill-compression-lz4-vs-numlz/).
- **Wider fan-out and a rebuild reserve ([PR #85](https://github.com/davidgtonge/wcol/pull/85), closed lab):** 32/64-way splits and a reserved table size before rebuilds were measured behind environment knobs and not adopted; main still splits 16 ways.
- **Termination invariants:** Fixed an infinite-split hazard discovered on Q13/Q33 (where two narrow counts summed past `u8`/`u16` width) by widening columns in place on `refit` before re-inserting, and repacking single-group held-state arenas in place rather than splitting.

## Decision

Replaced sorted-run multiway merge with 16-way hash-partitioned spill across all hosts (native, Workers/R2, browser).
