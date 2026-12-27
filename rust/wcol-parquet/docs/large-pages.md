# Large pages: design

Status: proposed. Nothing is built yet. Code references are to the scanner,
`rust/wcol-parquet`. Since this was written, a scan that meets a page past its room asks its host
for more ([`Scanner::grow`](../src/scanner.rs)), so it fails only where the budget has none. What
streaming would still bring is less memory.

## Why

A batch needs rows from every column, so each column's current data page sits whole and
decompressed in the page arena until its last row is in a batch ([pages-and-codecs.md](pages-and-codecs.md)).
A scan therefore holds the sum of its columns' current pages. A page larger than the arena's
room fails the scan, unless its host gives it more (`Action::NeedRoom`).

Some writers make that sum large:

- **DuckDB writes one page per column chunk.** It starts a new page only when one would pass
  100 MiB uncompressed (`MAX_UNCOMPRESSED_PAGE_SIZE` in `primitive_column_writer.hpp`, read in
  DuckDB 1.4.3's source). A page is a whole row group's chunk.
- **The hits subsets were written by DuckDB** (their footers say "DuckDB version v1.3.2"). On
  `data/hits_subset_500k.parquet`, `Title`'s pages decompress to 27 MB from 5.3 MB of Snappy,
  `Referer`'s to 10 MB and `URL`'s to 9 MB. All 105 columns' pages at once take 59 MiB, against
  a scan limit of 60 MiB.
- **On that subset, every query except Q23 fits**, as measured when the scanner joined the engine.
  The footer sizes one-page chunks exactly. Q23 is over before its pages are counted.
- **Other DuckDB files fail.** Longer strings, or larger row groups (DuckDB's `ROW_GROUP_SIZE`),
  make pages larger than the room left after reads, strings and dictionaries. A string column
  can reach 100 MiB in one page, past any scan limit. Such a scan fails today,
  its host refusing it the room.
- **Pages are most of a DuckDB scan's memory.** Streaming frees that memory, so a scan could run
  under a lower limit.
- **Full hits does not have the problem.** It was written by Arrow C++ ("parquet-cpp version
  1.5.1-SNAPSHOT"), which starts a new page about every 1 MiB. Its largest data page is
  1.44 MiB.

## What makes the pages large

DuckDB keeps a chunk dictionary-encoded only while it has at most rows/5 distinct values (the
default `dictionary_size_limit`, `templated_column_writer.hpp`). Past that, the whole chunk is
PLAIN.

- **The large pages are PLAIN byte arrays.** `Title`'s 27 MB page of about 100,000 rows is
  270 bytes a row, so it can only be values: dictionary ids take a few bytes a row at most.
- **Numbers stay small.** They take at most 8 bytes a row: 1 MB for DuckDB's default row group
  of 122,880 rows.
- **Dictionary-encoded chunks stay small too.** Their data pages hold ids, and their dictionaries
  hold at most rows/5 entries.

Stage 0 confirms this chunk by chunk.

## Proposal: read a large page through a window

A streamed column decompresses its page into a fixed **window**, a piece at a time, rather than
into the arena. It decodes rows from the window as batches ask for them. When a batch needs bytes
past the window's end, the column slides the window and decompresses more. The page is never
whole in memory.

### 1. Which chunks stream

- **One pure rule, from the footer:** a chunk streams when all of these hold:
  - its encodings are PLAIN, with RLE or BIT_PACKED for levels;
  - it has no dictionary page;
  - its uncompressed size is larger than a streamed column's fixed cost (section 6).
- **One rule for both sides.** `footer_budgets` and the scanner both call it, so the plan and
  the scan agree, as `scan_combines` does for the planner.
- **A column gets a window** if any of its chunks in the scan streams. Each of its chunks then
  streams or loads whole by the same rule. Chunks that load whole are sized in the arena as
  today.
- **The decision is made at plan time, not at run time.** If a streamed chunk holds a page that
  is not PLAIN, the footer was wrong, and the scan fails as `Malformed`. It does not quietly
  load the page whole.

### 2. The window

- **What it holds:**
  - the codec's history: the last bytes decompressed, which later copies may refer back to;
  - then the bytes decompressed but not yet decoded.
- **How it slides.** Decompression fills the window to its end. When decoding reaches the end,
  the window keeps its last `history` bytes, or more if a fixed-width value or a byte array's
  4-byte length is cut. They move to
  the front, and decompression carries on after them. Decoders already hold offsets, not
  references, and are passed their bytes again on each call (`page.rs`, module doc). So a slide
  changes only the page offset where the window starts.
- **The cost of a slide:** at most `history` bytes copied for every `window − history` bytes
  decompressed:
  - Snappy, 64 KiB history in a 256 KiB window: a third more bytes copied;
  - gzip, 32 KiB in 256 KiB: a seventh.
- **History by codec:**

| Codec | History | Why it is safe |
| --- | --- | --- |
| Uncompressed | 0 | No copies. |
| gzip | 32 KiB | The format's limit. `miniz_oxide`'s core decoder, in the non-wrapping mode v2 already uses, rejects only a distance before the start of the buffer it is given (`inflate/core.rs:1837`, 0.8.9). So a slid window with 32 KiB kept in front works with today's flags. |
| Snappy | 64 KiB | The format allows copies up to 4 GiB back. But the C++ library (which DuckDB and Arrow use) and Rust's `snap` compress in independent 64 KiB blocks, so no copy reaches further back than 64 KiB. A copy reaching further fails as `Malformed`, never silently. Stage 0 measures this on every Snappy page we have. |

- **One decompressor per streamed column.** Today one `Decompressor` serves the scan, because
  one page loads at a time ([scanner.md](scanner.md) §1). Streamed columns are all partway
  through their pages at once, so each keeps its own: a few bytes of state for Snappy, and
  10.5 KB of tables with gzip. Whole pages keep sharing the scan's.

### 3. Levels

- **Why levels need a buffer of their own.**
  - In a V1 page, the definition levels come first in the decompressed bytes, then the values.
    A batch needs both for the same rows.
  - A V2 page stores its levels uncompressed before its values (`Header::raw`).
- **So a streamed page copies its levels, as they arrive, into a level buffer.** `Hybrid` reads
  them there unchanged; only the slice it is passed differs. Re-reading levels after a byte array
  stops short (`DataPage::read`) works on the buffer as it does on the page.
- **Size:** at most 2 bytes a row, plus V1's 4-byte length. The worst case is a run of one
  level: a 1-byte header and a 1-byte value. The footer gives the most rows in a row group:
  195 KiB for 100,000 rows. A level section larger than its bound fails as `Malformed`.

### 4. Values

- **The PLAIN decoders take the bytes at hand.** Today `Values::Plain` and `Values::PlainBools`
  decode from a whole page. They gain one outcome: stopped for bytes, with the rows decoded so
  far.
  - On a whole page it never happens, because the bytes at hand are the whole page.
  - So there is one decoder, not a streaming copy of it.
- **A byte array cut by the window's end** is copied into the column's string region in pieces,
  with the bytes left kept, as Snappy keeps `Literal { left }`.
  - The window never has to hold a whole value. The value must still fit the string region,
    as today (`ValueTooLong`).
- **A column whose window runs out in a batch goes on the load queue,** as a column whose page
  runs out does today ([scanner.md](scanner.md) §2). The batch resumes when the column has
  decompressed more. `ChunkReader::fill` returns that as a new `Fill` case.

### 5. Reads

- **Today:**
  - Read buffers are shared (`window × read_bytes`).
  - Reads coalesce adjacent chunks.
  - A buffer is freed as soon as its bytes are decompressed into the arena.
  - The scanner drops and re-reads a buffer when the head of the queue would otherwise
    deadlock.
- **Why streamed chunks can't share those buffers.** A streamed column decompresses only as far
  as its window allows, so its compressed bytes wait in a buffer until decoding reaches them.
  Several streamed columns holding shared buffers would starve the head of the queue, and
  dropping would re-read the same bytes over and over.
- **Proposal: each streamed column owns two read buffers** of `stream_read_bytes`, outside the
  shared window. One is being decompressed while the next read is in flight.
  - A streamed chunk is read only into its column's buffers.
  - It is never coalesced: a shared read stops at a streamed chunk's start.
  - Its buffers are never dropped.
  - A streamed column never waits on a permit another column holds (AGENTS.md §6).
- **`schedule.rs` stays pure.** It gains streamed chunks: each one's next read is from its
  cursor, up to `stream_read_bytes`, when one of its buffers is free. The rules for shared
  buffers, the head and reading ahead do not change.
- **The read size trades requests for memory.** Streaming itself adds no requests.
  - A streamed chunk takes its compressed size ÷ `STREAM_READ_BYTES` requests, and holds
    2 × `STREAM_READ_BYTES` while it streams.
  - At today's 2 MiB reads, `Title`'s 5.3 MB chunk takes 3 requests, as it does now. It holds
    4 MiB of read buffers instead of a 27 MB page.
  - Smaller reads hold less, for more requests: at 128 KiB, it holds 256 KiB but takes about 41.
  - At any size, the only requests added are where a shared read would have run into a streamed
    chunk: at most one per streamed chunk.
- **A streamed chunk is not read ahead** into the next row group past its two buffers.
- Stage 4 measures request counts and scan time.

### 6. Sizing

- **A streamed column's fixed cost:**
  - its window;
  - two read buffers;
  - its level buffer;
  - its decompressor.

  For example, with a 256 KiB window at 100,000 rows:
  - with today's 2 MiB reads, about 4.4 MiB, so `Title` goes from 27 MB to that;
  - with 128 KiB reads, about 0.7 MiB.
- **Streaming every column would not pay.** Even at 0.7 MiB, 105 columns would take 73 MiB,
  more than their 59 MiB of whole pages. That is why the rule in section 1 streams only chunks larger than
  their fixed cost.
- **New sizes, as constants** chosen in stage 1, like `STRING_BYTES` and `HEADER_BYTES`:
  - `WINDOW_BYTES`;
  - `STREAM_READ_BYTES`.

  The level buffer is derived from the footer.
- **`footer_budgets`** leaves streamed chunks out of `page_bytes`, and adds streamed columns'
  fixed costs as their own budget. The engine's `size_scan` (`program/scan_v2.rs`) takes the
  fixed costs off the limit with reads and strings, before it shares the rest between pages and
  dictionaries (c457047). `bytes_for` stays exact, and everything is still allocated when the
  scanner is built.

### What does not change

- **Whole pages:** the arena and its compaction, and how whole-page chunks are sized.
- **Dictionaries.**
- **Batches:** they never cross row groups, and the batch rule for strings is unchanged.
- **Lending.** Batches lend their output buffers, never the page or the window.

## Decisions for review

1. **Scope: PLAIN data pages only** (numbers, booleans and byte arrays), V1 and V2, under
   Uncompressed, Snappy and gzip.
   - Dictionary pages, ids pages and the delta encodings stay whole.
   - One too large still needs room (`Shortage`).
2. **Which chunks stream is a plan decision**, made by one pure rule on the footer that budgets
   and the scanner share. It is not a runtime switch.
3. **Snappy streams with a 64 KiB history,** and a copy reaching further back is an error.
   - If stage 0 finds such a copy in any file we have, this decision is reopened before
     stage 1.
4. **Levels are copied raw into a level buffer** of 2 bytes a row, and read by the unchanged
   `Hybrid`.
5. **Each streamed column owns two read buffers,** outside the shared window: never coalesced,
   never dropped.
   - They start at today's `read_bytes`, so a streamed chunk takes as many requests as it does
     now.
   - Smaller reads are chosen only if stage 4 shows the memory is worth the requests.
6. **One PLAIN decoder,** which may stop for bytes. A whole page is a window that holds all of
   it.

## Stages

0. **Measure, without changing the scanner.** Extend `examples/pages.rs` to report:
   - **for each chunk** of the subsets and the test fixtures: its encodings, its page sizes, and
     whether the rule would stream it;
   - **for each Snappy page:** the largest copy distance;
   - **for each ClickBench query on the 500k subset:** page memory today against with streaming,
     from sizing alone;
   - **the same for a DuckDB file with larger pages:** the 1 GB `data/hits_subset.parquet` if
     its pages are larger, or the subset rewritten with a larger `ROW_GROUP_SIZE`. That file is
     the one stage 4 runs on.
1. **Codecs** (`codec.rs`, `codec/gzip.rs`):
   - Snappy and gzip decompress into a window that slides.
   - Choose `WINDOW_BYTES`.
2. **Levels and values** (`page.rs`, `encoding.rs`):
   - the level buffer;
   - PLAIN decoders that stop for bytes;
   - byte arrays copied across the window's edge.
3. **Columns and scanner** (`column.rs`, `schedule.rs`, `lib.rs`):
   - a streamed phase in `ChunkReader`, with its window and read buffers;
   - streamed chunks in `schedule.rs`;
   - `footer_budgets` and `bytes_for`;
   - `STREAM_READ_BYTES`, starting at today's `read_bytes`.
4. **Engine and measurement:**
   - the planner sizes streamed columns;
   - native and Miniflare runs on stage 0's large-page file: queries that fail for
     want of room today must run;
   - results against DuckDB, and request counts and scan time against whole pages.

## Tests

- **Differential:** for every test page, decode it whole and through windows of every size
  from the smallest allowed, with input pieces of every size. Batches must be byte-identical.
- **Scans:** for every fixture, force every PLAIN chunk to stream and compare with whole pages.
- **No deadlock:** random layouts, window sizes, read sizes and batch sizes, with every
  scan finishing.
- **Bounded memory:** `bytes_for` is exact, and `step` never allocates, as today.
- **Deliberate breaks** each of these tests must catch:
  - a slide that keeps one byte too little history;
  - a byte array cut at the window's edge copied twice, or with a byte missing;
  - a level buffer one byte short;
  - a streamed chunk coalesced into a shared read;
  - a gzip window kept at under 32 KiB;
  - a Snappy copy past the history accepted.

## Not in scope

- **Streaming dictionary pages.** They are PLAIN values decoded into `Dictionaries`, so they
  could stream into it later, saving their brief room in the arena.
- **Streaming ids pages, the delta encodings and BYTE_STREAM_SPLIT.**
  - DELTA_LENGTH_BYTE_ARRAY and DELTA_BYTE_ARRAY put every length before the bytes, so they
    would need a length buffer.
  - v2 does not decode BYTE_STREAM_SPLIT at all.
- **zstd.** It decodes since this was written (`codec/zstd.rs`), into a whole page, using the page
  as its window; a slid window would need libzstd's own window buffer, as large as a frame's
  window, which may be the whole page.
- **What a scan needs before its pages:** reads, strings and dictionaries. Q23 needs 63.0 MiB of
  that on the 500k subset, so streaming alone does not make it fit.
- **Full hits,** whose pages already fit.
