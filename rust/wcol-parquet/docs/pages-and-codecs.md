# Page memory and allocation-free codecs: design

Status: approved 2026-12-03, all three decisions as recommended. It changes the plan's memory
model (`docs/scanner-v2-plan.md`) and settles which codecs v2 decodes, and how, without
allocating.

## What the data shows

From `examples/pages.rs` on `data/hits_subset_500k.parquet`:

- **Every column chunk is a single page.** Each of the 105 columns has 5 pages, one per row
  group, of about 100,000 rows each. `Title`'s pages decompress to up to 27 MB (5.3 MB of
  Snappy), `Referer`'s to 10 MB, `URL`'s to 9 MB; integer columns to under 1 MB.
- **A scan holds every column's current page at once.** A batch needs rows from every
  column, so each column's page stays decompressed until its last row is in a batch. In
  batches that stay within a row group (as the engine's already do), that peaks at **59 MiB**
  of decompressed pages, about one row group's worth, at any batch size from 4,096 to 32,768
  rows. Batches that cross row groups would hold two pages per column at the boundary:
  **117 MiB**.
- Compressed pages total at most 14 MiB at once, and dictionaries 1.5 MiB.

So the plan's model, a compressed and a decompressed page buffer per column each sized for
the largest page, is the wrong shape: it pays every column's worst page whether or not that
column has one, and still needs a decompressed copy of every current page. What a scan
actually needs is room for the pages it holds at once, which differ greatly in size.

Holding fewer pages would need the same bytes elsewhere: decoding a whole page into typed
output takes about as much memory as the page for strings, and decompressing a page again for
each batch costs a decompression per batch. Neither is better.

## Proposal: one page arena

- **One arena of `page_bytes`** for the scan, holding each column's current decompressed page.
  `bytes_for` counts it exactly, and it is allocated when the scanner is built.
- **Pages are placed by offset, and moved when space runs out.** A new page goes after the last
  one. When there is no room at the end, the live pages are moved to the front, in place, and
  the new page placed after them. Decoder state ([`Hybrid`], [`DeltaInts`] and the others) holds
  offsets, never references, so a moved page needs only its column's base offset changed. A
  move costs at most the live bytes, and happens only when the end is reached.
- **A page that does not fit even after compaction is an explicit error**, naming the column,
  the row group, the page's size and the arena's. The scanner cannot assemble a batch without
  every column's page, so waiting would not help.
- **Batches never cross row groups**, so the arena holds at most one page per column.
- **Compressed bytes are held only until their page is decompressed**, in the read buffers.
  Uncompressed pages are copied into the arena like decompressed ones, which keeps one place for
  every page. That is one copy more than reading them in place, but far cheaper than decoding.
- **Sizing:** the planner sets `page_bytes`. The footer gives column chunk sizes but not page
  sizes, so a safe size is the largest row group's total uncompressed size over the planned
  columns: 59 MiB for all 105 hits columns, exactly the peak measured above, since each chunk is
  one page there. With a page index in the file, it can use the actual page sizes instead.

This replaces the plan's per-column page buffers. Its read window, dictionary budget and output
batch are unchanged.

## Codecs, without allocating

| Codec | How | Allocation |
|---|---|---|
| Uncompressed | Copy into the arena. | None. |
| Snappy | `codec.rs`, as now. | None. |
| GZIP | Parse the gzip header in `codec.rs`; inflate the DEFLATE stream with `miniz_oxide`'s core decoder into the page; check the trailer's length and CRC-32. | None per page: the decoder's 10.5 KB of state is allocated once and reset per page. |
| ZSTD | Undecided; see below. | |

**GZIP via `miniz_oxide`.** It is pure Rust and `#![forbid(unsafe_code)]`, and its core
`inflate::core::decompress` writes into a buffer it is given, with no `Vec` or `Box`. Given the
whole page as one non-wrapping output buffer, it needs no window of its own. It is already the
backend of the engine's `gzip` feature, through `flate2`, so it adds no new dependency to the
repository. The trailer's CRC-32 is checked with `crc32fast` (decided 2026-12-03), which the
engine already depends on through `flate2`: it uses the CPU's CRC instructions, 30 GB/s against
1.2 GB/s for a safe slicing-by-8 table, and with it v2's gzip is faster than the engine's
(about 395 ms against 470 ms on the hits subset written as gzip). Its `unsafe` is confined to
those instruction paths. Skipping the check would accept corrupt pages. A page must be one gzip
member, as the engine requires: some writers' multi-member pages, which arrow-rs reads, are
rejected as `Gzip`. Reading them would be a small loop over members if a file ever needs it.

**ZSTD has no allocation-free decoder at hand:**

1. **`ruzstd`** (the engine's): decodes each frame into its own growing ring buffer, then
   copies out, so it allocates during decoding and copies every byte twice. Its buffer code uses
   `unsafe` directly. It cannot meet "`step` never allocates" or an exact `bytes_for`.
2. **The C library**, through `zstd-safe`: its one-shot decode into a caller buffer allocates
   nothing once its context exists, and is the fastest option. But it needs a C toolchain,
   including for the Wasm build, which the repository has so far avoided.
3. **A decoder of v2's own** (recommended): pure safe Rust, writing straight into the page
   buffer, with fixed tables (FSE, Huffman, a 128 KiB literals buffer) allocated once. The format
   is fully specified (RFC 8878). It is a substantial piece, roughly 1,500 to 2,500 lines, tested
   against `ruzstd` on generated data and on real zstd Parquet files. Since the output buffer is
   the whole page, it needs no window buffer, which removes the hardest part of a streaming
   decoder.

## Decisions for review

1. **One page arena with compaction**, replacing per-column page buffers, sized by the planner
   from row-group sizes (or page sizes when the file has a page index).
2. **GZIP through `miniz_oxide`'s core decoder**, with v2 parsing the gzip header and checking
   the CRC-32.
3. **ZSTD through a decoder of v2's own** (recommended), built as its own file after the column
   phase, or through the C library if a C toolchain is acceptable.

## Tests

- Arena: pages placed, consumed and compacted in every order, with decoders resuming after a
  move; a page too large for the arena fails with its size.
- GZIP: pages from real gzip Parquet files (generated by DuckDB) against the engine's `gzip`
  feature; a corrupted CRC-32 and length; truncation at every byte; no allocation per page.
- ZSTD (if built): generated data at every compression level and frame shape against `ruzstd`;
  real zstd Parquet pages; truncation; no allocation per page.
