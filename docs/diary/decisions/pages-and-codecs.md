# Compacting page arena and allocation-free codecs (Snappy, GZIP, libzstd)

<!-- area: parquet-scan -->

> **Adopted** · [pages-and-codecs.md](https://github.com/davidgtonge/wcol/blob/main/rust/wcol-parquet/docs/pages-and-codecs.md) · [PR #27](https://github.com/davidgtonge/wcol/pull/27)

## Hypothesis

Allocating separate worst-case compressed and decompressed page buffers per column wastes memory when column page sizes vary by 30× (`Title` up to 27 MiB vs integer columns <1 MiB). Using one compacting page arena and zero-allocation streaming codecs should keep scanner memory exact and bounded.

## What was tried & results

- **Single compacting page arena:** Replaced per-column page buffers with one pre-allocated `page_bytes` arena holding every column's live decompressed page by offset. Because decoders hold offsets rather than pointers, live pages compact to the front in place when the tail runs out of room.
- **GZIP:** Used pure-Rust `miniz_oxide` core inflate directly into the arena (10.5 KiB reusable state, zero per-page allocation) with `crc32fast` trailer checks (30 GB/s vs 1.2 GB/s scalar; 395 ms vs 470 ms on gzipped hits).
- **ZSTD ([PR #27](https://github.com/davidgtonge/wcol/pull/27), merged):** Compared `ruzstd` (13.4 instr/byte, growing ring buffer, double copy), pure-Rust `zrip` (5.0 instr/byte), and `libzstd` via `zstd-sys` (4.0 instr/byte, nearly matching Snappy's 3.8). Used `ZSTD_initStaticDStream` (232 KiB static workspace, zero allocations) + `ZSTD_d_stableOutBuffer` writing straight into the arena.

## Decision

Adopted the single compacting page arena with allocation-free Snappy, `miniz_oxide` GZIP, and static-context `libzstd` ([PR #27](https://github.com/davidgtonge/wcol/pull/27)).
