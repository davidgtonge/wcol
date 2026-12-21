# Inline short string keys and inline `memcmp`

<!-- area: aggregation -->

> **Rejected** (no PR opened) · study on base `efd5f8cb`

## Hypothesis

Because `memcmp` accounted for 9.8–17.6% of CI wall time on Q33 and Q8, ClickHouse-style inline storage or inline comparison for short string keys should cut key-lookup overhead.

## What was tried & results

- Measured key-length distributions across ClickBench full hits: most string keys are not short—only 7.2% of `URL`, 7.5% of `Title`, and 13% of non-empty `SearchPhrase` rows are ≤24 bytes (Q28's `k` is short at 72.7% ≤16 B; Q16–Q18 are composite keys, which ClickHouse also stores out-of-line).
- WCOL already stores a 7-bit tag per index slot (rejecting mismatches before touching key bytes) and caches full hashes. Cachegrind confirmed `memcmp` was only 0.1–4.2% of instructions—the 3–10× larger share of wall time was **cache misses loading stored keys**, not comparison instructions.
- Two prototypes tested:
  - Inline compare ≤32 B across `table.rs`, `mark_runs`, and text MIN/MAX: **regressed +0.2% to +2.3%** (Q33 +2.3%) due to worse probe-loop codegen.
  - Inline compare 8–16 B in `table.rs` only: mixed within ±1% (Q15 −1.0%, Q32 −0.8%, Q33 +0.9%, Q12 +0.5%).

## Decision

Rejected without opening a PR. Kept out-of-line key storage with 7-bit tag filtering and run-ahead prefetching ([PR #55](https://github.com/davidgtonge/wcol/pull/55)).
