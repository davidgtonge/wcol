# Native partial frames vs PWCL wire format

<!-- area: aggregation -->

> **Adopted** · [native-frames.md](https://github.com/davidgtonge/wcol/blob/main/rust/wcol-aggregate/docs/native-frames.md) · [rows-input.md](https://github.com/davidgtonge/wcol/blob/main/rust/wcol-aggregate/docs/rows-input.md)

## Hypothesis

WCOL's original partial-aggregate wire format (PWCL) encoded every aggregate as 11 stat columns across five encodings and repeated its schema in every frame (~4,700 lines of encoder/decoder and cost-model code). Replacing PWCL with fixed-width native frames—applying LZ4 only on network edges between Durable Objects—should eliminate in-process encode/decode overhead and shrink network traffic on string-heavy queries.

## What was tried & results

- Measured PWCL vs fixed-width native frames (raw and +LZ4) and column-of-words encoding across 20 ClickBench queries on `hits_subset_500k` (4 reducers):
  - **Total wire bytes:** PWCL 44.7 MB → fixed-width raw 1.93× (zero encode cost in-process) → **fixed-width + LZ4 0.74×** (−26% overall).
  - **String-heavy queries** (which dominate traffic) halved with LZ4: Q33 9.41 MB → 0.51×, S10 20.0 MB → 0.51×, Q12 → 0.61× (PWCL never compressed string bytes).
  - **Column-major before LZ4** only moved the total from 0.74× to 0.70×, not enough to justify transposing rows.
  - Added a `Raw` frame variant beside `States` frames so combiners can forward uncombined rows when key cardinality is near-unique.

## Decision

Retired PWCL (~4,700 lines deleted). Adopted fixed-width `States` and `Raw` frames with zero-copy in-process transfer and LZ4 compression only on cross-DO network edges.
