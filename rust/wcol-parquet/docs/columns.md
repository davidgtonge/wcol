# Columns: design

Status: approved 2026-12-04, all four decisions as recommended. It settles how `column.rs` decodes a column chunk across pages into exact
batches, and what it needs from the scanner (phase 4) around it.

## What the data shows

- **No test file has a chunk with more than one data page**, nor one that falls back from
  dictionary to PLAIN pages part-way (checked page by page on all 7 fixtures and the hits
  subset). Every chunk is at most a dictionary page and one data page. Real files from other
  writers (parquet-mr, arrow-rs with a page size limit) have many pages per chunk, and fall back
  when a dictionary grows too large. So the files cannot test what `column.rs` is for.
- The engine reads byte-array chunks with a dictionary as ids, and resolves numbers from their
  dictionaries to values. On a fallback, it resolves the ids already in the batch to strings and
  reads the rest of the chunk as strings.

## Proposal

### 1. A column takes whole pages, contiguous

A column's state is where it is in its chunk: its next page's offset, rows read, and the
current page. To go on, it is given the chunk's bytes from its next page's offset, as one
slice. If the slice holds the whole next page, header and body, the column takes it and says
how many bytes it used; if not, it says how many it needs (the header's length, then the page's).

How those bytes arrive, and what happens when a page straddles two reads, is phase 4's
scheduler's question. This keeps `column.rs` free of read buffers.

*Superseded in phase 4 (`scanner.md` §1 and §5):* pages now stream in. `ChunkReader::load` takes
whatever of its next page the bytes at hand hold, gathering a cut header in the scan's header
buffer and decompressing the body as it arrives, and `ChunkReader::fill` reads rows from the loaded
page. `column.rs` is still free of read buffers.

### 2. A page arena of its own: `arena.rs`

The approved arena (`pages-and-codecs.md`) gets its own small file, before `column.rs`. It holds
one page per column slot and places pages by offset. When there is no room at the end, it moves
the live pages to the front. Columns ask for their page by slot, never by offset, so a move
changes nothing in them: decoder state already holds offsets within the page. A page that does
not fit after compaction is an error with its size and the arena's.

### 3. Dictionaries: bytes, plus their ends

One dictionary budget for the scan, filled during a row group and emptied at its end
(batches never cross row groups), so it needs no compaction.

- **Numbers** are kept as their decompressed dictionary page: PLAIN values are already the
  values, little-endian. Reads gather from them by id.
- **Byte arrays** are kept as values back to back, plus each value's end. Safe Rust cannot view
  one byte buffer as `u32` ends, so the ends need a `u32` buffer of their own, of
  `dictionary_bytes / 4` entries. (As built, each dictionary takes the larger of its page and 4
  bytes an entry, so the ends cannot run out first: see below.)

The budget is then `dictionary_bytes` twice: 3 MiB for the hits subset's 1.5 MiB of
dictionaries. The alternatives are a cast crate (`bytemuck`) over one aligned buffer, or ends
stored as bytes behind an accessor. Both save that memory but add a dependency or an awkward
dictionary type. Recommended: the two buffers.

### 4. Output, and the fallback

A column fills a batch's rows into:

- **its present flags;**
- **values** of its type: booleans, `i32`, `i64`, `f32` and `f64`, numbers from a dictionary
  resolved (widened to `i64` and `f64` from lending step 1, at their width again since
  physical widths, 2026-12-10);
- **or byte arrays**, as ends and data (since lending step 1, `rows + 1` offsets from 0);
- **or, for byte arrays with a dictionary, ids** plus the lent dictionary.

A batch of a byte-array column is in id mode when it starts on a dictionary-encoded page. On a
fallback, the read stops at the first PLAIN page, as it stops at a value that does not fit, and
the batch ends there, shorter, by the batch rule already decided. The next batch
starts on the PLAIN page in value mode, and a dictionary-encoded page met in value mode is
resolved to strings.

This differs from the engine, which converts the batch's ids to strings. It costs one short
batch per fallback, and needs no conversion code and no second string budget. Values are the
same, row for row.

### 5. The batch rule, here

`column.rs` gives three operations; the scanner (phase 4) chains them across columns:

- read up to `rows`;
- report how many rows were reached;
- keep the rows past the batch's end, moved to the front of the column's buffers for the next
  batch.

Fixed-width columns always reach `rows`. A single value larger than the string buffer is an
error.

### 6. Errors name the column, row group and page

`ColumnError { column, row_group, page, problem }`, `page` being where the page starts in the file.
The problem is one of:

- a `Malformed` page;
- a page larger than the arena;
- dictionaries larger than the budget;
- a value larger than the string buffer;
- a chunk whose pages hold more or fewer rows than its row group;
- bytes left after the last page.

## Settled while building it

- **The fallback rule is symmetric.** A byte-array batch's read stops at any page whose kind
  differs from the page the batch started on: PLAIN after dictionary ids, and a dictionary page
  after values. So nothing is ever resolved to strings, and a writer that alternates costs one
  short batch per switch. This is simpler than resolving a dictionary page met in value mode,
  which the proposal above described.
- **Numbers as dictionary ids (phase 6).** A batch of numbers that starts on a dictionary page
  is now given as ids too, for the engine's grouping, filters and exchange. Numbers are never
  cut short: at a page of values, the ids already read are resolved in place and the batch goes
  on in values; a page of ids in a batch of values is resolved as it is read. See
  `scanner.md`, "Changed for integration".
- **A DELTA_BYTE_ARRAY page takes twice its size in the arena:** the page, then room for the
  value before the next, which `DeltaBytes` needs between reads and which is at most the page's
  size. It moves and is freed with the page, so only those pages pay. A buffer per column
  would have been the per-column cap the plan rules out. The planner must allow for it when it
  sizes the arena for byte-array columns.
- **A chunk must end where its last row does.** A finished page frees its arena room at once;
  when the pages have covered the row group's rows, any bytes left in the chunk are an error.
  A row group of 0 rows is not read at all, so its chunk's bytes are never looked at.
- **A column is given bytes with their file offset**, not the bytes from its next page on. It
  takes its next page from them if they hold all of it, and otherwise asks for it. So the same
  bytes may be given again, or bytes that start before its page, and no row is lost or read
  twice; phase 4's read buffers can be handed over as they are.
- **Each dictionary takes the larger of its decompressed page and 4 bytes an entry** from the
  budget: room for its values, and, at the same offset over 4, for a byte array's ends. A
  PLAIN byte-array page already takes 4 bytes an entry, but a FIXED_LEN_BYTE_ARRAY of 1 to 3
  bytes, or booleans, do not; charging by the page alone let the ends run out before the bytes.
  Booleans are kept one byte an entry, which that room always holds.

## Tests

- **A generator of synthetic chunks:**
  - random types, NULLs and page sizes;
  - V1 and V2 pages, PLAIN, dictionary and delta encodings, Snappy and uncompressed;
  - a fallback part-way.

  Checked row by row against the generator's values (and, until the engine's scanner was
  deleted, against it on the same bytes).
- Every fixture and hits subset column through `column.rs`, in random batch sizes and small
  string buffers, against the engine (now against the goldens in `tests/oracle`).
- The arena: pages placed, consumed and compacted in every order, with decoders resuming after
  a move.
- Truncation and corruption: errors, never panics. Decoding allocates nothing.

## Decisions for review

1. **Whole contiguous pages as input** to a column. Straddling reads are left to phase 4.
2. **`arena.rs` as its own file**, before `column.rs`.
3. **Dictionaries as bytes plus a `u32` ends buffer**, `dictionary_bytes` each (recommended),
   rather than a cast crate.
4. **A fallback ends the batch at the first PLAIN page** (recommended), rather than converting
   the batch's ids to strings as the engine does.
