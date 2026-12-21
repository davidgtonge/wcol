# Spill block compression: `numlz` vs `lz4_flex`

<!-- area: memory-spill -->

> **Adopted** (`lz4_flex` on every spill block, merged in PR #93; `numlz` rejected) · [PR #93](https://github.com/davidgtonge/wcol/pull/93) · [`08bca217`](https://github.com/davidgtonge/wcol/commit/08bca217) · [`964e52cb`](https://github.com/davidgtonge/wcol/commit/964e52cb)

## Hypothesis

Because spill blocks are columnar (keys, fixed-width state columns, variable-length bytes), compressing blocks before writing to disk or R2—or while pooled in memory—should cut spill I/O on memory-constrained queries like Q18, Q33, and Q34.

## What was tried & results

- **`numlz` vs `lz4_flex` microbenchmark:** Tested typed numeric LZ (`numlz`) against `lz4_flex` on 300 real dumped spill blocks per query (Q8, Q9, Q16, Q32, Q33). `numlz` achieved similar ratios on keys/states, compressed worse on string bytes (Q33 0.60 vs 0.52; Q16 0.70 vs 0.62), and ran **2–4× slower** to encode and **3–5× slower** to decode.
- **`lz4_flex` on every spill block ([PR #93](https://github.com/davidgtonge/wcol/pull/93), merged):** Stores a block's payload as LZ4 when that saves at least 1/16, else raw; kept (in-memory) blocks are compressed too, so the block grant holds more of them. Host contracts stay opaque. The reducer floor grows by 553.5 KiB (two buffers and the encoder's table).
  - **Hetzner AX41, 1 GiB cgroup (768 MiB budget, disk spill), two tries each:** Q33 41.5 / 66.8 s → 28.1 / 29.8 s (5.17 → 2.50 GiB written); Q18 50.1 / 39.7 s → 23.5 / 25.6 s. A second pair of rounds gave Q33 62.5 / 67.6 → 31.7 / 31.5 s and Q18 29.0 / 34.0 → 21.3 / 23.8 s. Over the spilling queries, LZ4 ran 1.32–1.53× faster than main by geometric mean from 512 MiB to 2 GiB.
  - **Cost:** on the 500k speed gate's tiny blocks, instructions rose where something spills (Q33 +79%, Q13 +65%, Q8 +28%); the gate baseline was rewritten for it ([`3da2669a`](https://github.com/davidgtonge/wcol/commit/3da2669a)).
- **Host-only variant (branch `spill-lz4-host`, [`19c26f98`](https://github.com/davidgtonge/wcol/commit/19c26f98)):** Compressed only blocks written to the host. It ran 0.90× of all-blocks LZ4 at 512 MiB and 1 GiB, so it was parked.
- **Unsafe build ([`964e52cb`](https://github.com/davidgtonge/wcol/commit/964e52cb)):** `lz4_flex`'s unsafe encoder and decoder (its decoder checks every bound in 0.11.7; `unchecked-decode` is never enabled) recovered 20–33% of the instructions LZ4 adds under Cachegrind; `wcol-aggregate` stays `#![deny(unsafe_code)]`.
- **Per-run skip:** stopping LZ4 for a run once a block failed to save a sixteenth hurt Q8 at 1 GiB, so it was dropped.

## Decision

Dropped `numlz`. Merged [PR #93](https://github.com/davidgtonge/wcol/pull/93) on 2026-12-20: LZ4 on every spill block, on every host, with `lz4_flex`'s unsafe build.
