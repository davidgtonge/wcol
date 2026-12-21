# Spill amplification: rebuild reserve & 32/64-way fan-out

<!-- area: memory-spill -->

> **Rejected** (lab closed unmerged on 2026-12-21; main's 16-way fan-out and rebuilds unchanged) · [PR #85](https://github.com/davidgtonge/wcol/pull/85)

## Hypothesis

At tight memory budgets (1 GiB on full hits), recursive partition splits drive massive write amplification (Q33 splits 356 partitions and writes 6.7 GiB; Q18 splits 414 and writes 4.8 GiB). Reserving one table size of `block_memory` before rebuilds or widening partition fan-out from 16 to 32/64 should reduce multi-level splits.

## What was tried & results

- Built an env-only measurement lab in [PR #85](https://github.com/davidgtonge/wcol/pull/85) (`spill-lab.yml`) running `origin/main` interleaved against four knob configurations on full hits at 0.5, 1, 2, and 12 GiB (x86-64 and arm64):
  - **A (`WCOL_LAB_RESERVE=1`):** Kept blocks leave one table size (`most_held`) of `block_memory` free so rebuilds start with room for ~2× table per partition.
  - **B5 / B6 (`WCOL_LAB_BITS=5|6`):** Split 32-way or 64-way at every spill level instead of 16-way.
  - **AB6:** Both enabled.
- All answers match under every knob; unset leaves main unchanged.

## Decision

[PR #85](https://github.com/davidgtonge/wcol/pull/85) was a measurement lab, never for merge, and was closed in a PR clean-up on 2026-12-21 with its branch kept. No knob was adopted: main still splits 16 ways and keeps no rebuild reserve. Spill volume was cut instead by LZ4 spill blocks ([PR #93](https://github.com/davidgtonge/wcol/pull/93), merged).
