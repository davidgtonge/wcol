# Sparse HLL sketches in a bump-allocated arena

<!-- area: aggregation -->

> **Adopted** · [sparse-sketches.md](https://github.com/davidgtonge/wcol/blob/main/rust/wcol-aggregate/docs/sparse-sketches.md) · [approx-distinct.md](https://github.com/davidgtonge/wcol/blob/main/rust/wcol-aggregate/docs/approx-distinct.md)

## Hypothesis

Storing a fixed 16 KiB HyperLogLog register array inside every group row wastes memory and bandwidth when most groups have only a handful of distinct values, causing `approx_count_distinct` queries to spill unnecessarily. Keeping sketches in their sparse-or-dense wire encoding inside a separate arena should make memory and merge cost proportional to actual cardinality.

## What was tried & results

- Compared three layouts:
  - **Option A (fixed 16 KiB per row):** Simple fixed rows, but merging a small partial zeroes and scans 16 KiB per group and causes premature spills on `hits_subset_500k`.
  - **Option S1 (inline prefix of K entries + 16 KiB pool blocks):** Needed ~384 B/row for small sketches while mid-size groups (K..5,461 entries) still paid 16 KiB, and still required block tracking everywhere.
  - **Option S2 (sparse/dense wire encoding in a bump-allocated arena):** Each row holds only 2 words (count + offset/capacity into the arena). Sketches stay sparse (sorted 3-byte `(register, rank)` entries) up to 5,461 entries, then densify to 16,384 bytes.
- Merging uses galloping search for sparse-into-sparse (avoiding a 25× slowdown seen with linear walks on small-into-long merges) and 8-byte SWAR maximums for dense-into-dense.

## Decision

Adopted Option S2 (arena-backed sparse/dense sketches). Fixed-size group rows stay `Copy`, memory and spill sizes track true cardinality, and output bytes match the engine oracle byte-for-byte.
