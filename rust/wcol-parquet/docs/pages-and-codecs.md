# Page memory and allocation-free codecs: design

Status: approved 2026-12-03, all three decisions as recommended. It changes the plan's memory
model (`docs/plan.md`) and settles which codecs v2 decodes, and how, without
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
| ZSTD | libzstd's streaming decoder (`codec/zstd.rs`), its context static in a workspace the scanner allocates, writing straight into the page. | None per page: the stream's 232 KiB are allocated when the scanner is built, only for a scan with ZSTD chunks, and counted in `bytes_for`. |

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

**ZSTD through libzstd** (decided 2026-12-19). When this was first written no decoder was at
hand that allocates nothing: `ruzstd` decodes into a growing ring buffer and copies every byte
twice, and the C library needed a C toolchain, which the repository had avoided. A decoder of
v2's own was recommended. Measured since, with cachegrind on every page of the hits subset
written as ZSTD, per decompressed byte: libzstd 4.0 instructions, Snappy 3.8, `ruzstd` 13.4,
gzip 8.7; a pure Rust decoder that writes into the page (`zrip`) 5.0. libzstd is close to
Snappy, so the C toolchain was accepted, and libzstd is used through `zstd-sys` (no wrapper):

- **A static context.** `ZSTD_initStaticDStream` lays libzstd's state out in a workspace the
  decompressor owns, 232 KiB: the context (96 KB in libzstd 1.6.0) and a block of input
  (128 KiB), where a block cut between pieces is gathered. A static context never allocates. It
  cannot decode pre-1.0 (legacy) frames, so `zstd-sys` is built without them.
- **A stable output buffer.** With `ZSTD_d_stableOutBuffer` libzstd writes straight into the page
  and reads matches back from it, so it keeps no window of its own, and a frame of any window
  needs no more memory. libzstd keeps the page's address between pieces, which holds since only
  placing a page moves others (`arena.rs`); it checks the buffer at every call, so a moved page
  would be an error, never a read of where it was.
- **The largest window.** libzstd checks a frame's window against its limit only when it decodes
  in more than one call: a frame that arrives whole is decoded in one pass, unchecked. So that
  whether a frame decodes does not depend on how reads cut it, the limit is the format's
  largest, 2^31 (2^30 on wasm32), not libzstd's default 2^27; with the page as the window it
  costs nothing.
- **Checksums** are verified when a frame has one (DuckDB writes none), as `Checksum`. A frame
  of another size than its page is `PageSize`; anything else libzstd rejects is `Zstd`. After an
  error libzstd's state is undefined, so it is not called again until the next page resets it.
- **One feature,** `zstd`, as gzip is: on by default in the crate, in native builds and, since
  2026-12-23, in both Wasm modules, whose C needs a clang with the WebAssembly backend (`README.md`).

## Decisions for review

1. **One page arena with compaction**, replacing per-column page buffers, sized by the planner
   from row-group sizes (or page sizes when the file has a page index).
2. **GZIP through `miniz_oxide`'s core decoder**, with v2 parsing the gzip header and checking
   the CRC-32.
3. **ZSTD through libzstd's C** (decided 2026-12-19, after the measurements above), a static
   streaming context with a stable output buffer, behind the `zstd` feature.

## Tests

- Arena: pages placed, consumed and compacted in every order, with decoders resuming after a
  move; a page too large for the arena fails with its size.
- GZIP: pages from real gzip Parquet files (generated by DuckDB) against the engine's `gzip`
  feature; a corrupted CRC-32 and length; truncation at every byte; no allocation per page.
- ZSTD: frames of every shape (every block kind, blocks gathered across pieces, several frames,
  skippable frames, no content size, a window above libzstd's default) whole and cut anywhere;
  every byte corrupted; checksums; frames of another size than the page; a page moved between
  pieces; DuckDB's ZSTD pages against libzstd's one-shot decoder and the goldens; synthetic
  multi-page chunks with checksums through the simulated host; no allocation per page.
