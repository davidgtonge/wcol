# Spill block compression: `numlz` vs `lz4_flex`

<!-- area: memory-spill -->

> **Open** (`numlz` rejected; `lz4_flex` under review in PR #93) · [PR #93](https://github.com/davidgtonge/wcol/pull/93) · [`19c26f98`](https://github.com/davidgtonge/wcol/commit/19c26f98)

## Hypothesis

Because spill blocks are columnar (keys, fixed-width state columns, variable-length bytes), compressing blocks before writing to disk or R2—or while pooled in memory—should cut spill I/O on memory-constrained queries like Q18, Q33, and Q34.

## What was tried & results

- **`numlz` vs `lz4_flex` microbenchmark:** Tested typed numeric LZ (`numlz`) against `lz4_flex` on 300 real dumped spill blocks per query (Q8, Q9, Q16, Q32, Q33). `numlz` achieved similar ratios on keys/states, compressed worse on string bytes (Q33 0.60 vs 0.52; Q16 0.70 vs 0.62), and ran **2–4× slower** to encode and **3–5× slower** to decode.
- **Safe `lz4_flex` on all spill blocks ([PR #93](https://github.com/davidgtonge/wcol/pull/93)):** Stores blocks as LZ4 when compression saves ≥1/16, keeping host contracts opaque (+553.5 KiB accounted floor per reducer).
  - **Hetzner 1 GiB cgroup (768 MiB budget, disk spill):** Q33 dropped **71–78 s → 24–37 s** (disk writes 5.17 → 2.48 GiB, matching ClickHouse's 30 s); Q18 dropped **40–43 s → 27–30 s**.
  - **CI 1 GiB full hits (arm64 N2):** Q33/Q34 ran 0.56–0.59× (14 s → 8.1 s), but moderately spilling queries slowed +8–33% (Q12 +33%, Q16 +25%) because blocks that stayed in memory paid compression CPU for little benefit, and larger floors raised split counts (Q33 387 → 455).
- **Host-only follow-up (branch `spill-lz4-host`, [`19c26f98`](https://github.com/davidgtonge/wcol/commit/19c26f98)):** Compresses only blocks written to the host, keeping in-memory pooled blocks raw.

## Decision

Dropped `numlz`. [PR #93](https://github.com/davidgtonge/wcol/pull/93) remains an open draft while evaluating host-only compression ([`19c26f98`](https://github.com/davidgtonge/wcol/commit/19c26f98)) and minimum block-size thresholds so small/in-memory spills do not regress.
