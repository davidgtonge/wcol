# Scanner: design

Status: approved 2026-12-04, all six decisions as recommended; decision 2 amended (§2) and
approved the same day. It settles how `schedule.rs` and `lib.rs` (phase 4) turn a
footer and the row groups a scan is given into reads and batches. It changes how pages reach
the page arena: they stream in, rather than arriving whole.

## What the data shows

**Layout.** I read the footers and page headers of the 8 test files and 7 larger local files
(`flights-1m`, `so`, `crates_versions`, `version_downloads_daily`, `hits_subset`,
`hits-advengine-zero`, `CY08MSP_TCH_QQQ`):

- **Every chunk has 1 to 3 pages**, and most chunks are a single data page as large as the
  chunk: up to 5.6 MB stored in the hits 500k subset, and 11.7 MB in `hits_subset` (`Title`).
- **A row group's chunks are contiguous, in column order,** in every file.
- **Page headers are small:** at most 70 bytes in all of these files.

**The engine today** (read from the code):

- **Fetch plan.**
  - It reads in pieces of at most 2 MiB, bridging gaps of at most 128 KiB.
  - Up to 8 reads are in flight, within 16 MiB of fetch buffers, "because the 128 MB isolate is
    shared".
- **Latency.** A ranged R2 GET measured about 170 ms, and scans are latency-bound.
- **Copies.** Every decode read is copied twice: into a fetch slice, then into the column's
  compressed window.
- **The host hands over its own bytes.** `readAt` returns a `Uint8Array`, which the host copies
  into a buffer it asks Wasm to allocate.

**What that rules out.** Decompressing a page needs all its stored bytes, and the codecs as
built take them as one slice. Holding whole stored pages in read buffers costs the largest
page per buffer: 11.7 MB each, or 94 MB for 8 reads in flight. A single pool of whole chunks
does better on paper, but it deadlocks whenever a row group's chunks do not all fit in it at
once:

1. A column whose chunk still has pages to come holds its bytes in the pool.
2. A later column's first page cannot be read until those bytes are released.
3. They are released only as batches advance, and batches need that later page.

## Proposal

### 1. Pages stream into the arena

- **A page decompresses as its bytes arrive,** straight into its place in the page arena. No
  compressed page is ever held whole.
  - Snappy keeps what it needs between pieces: at most a 5-byte element header, and how much
    of a literal is left.
  - gzip inflates with `miniz_oxide`'s core decoder, which takes input in pieces. A small state
    machine reads the gzip header and trailer, and the CRC-32 is checked over the finished page.
  - Uncompressed pages, and a V2 page's raw levels, are copied.

  Each codec's state is a few bytes, beside the gzip tables `Decompressor` already holds.
- **One page loads at a time,** so one `Decompressor` serves the scan, as it does now.
- **A page header that straddles two reads** is copied into a header buffer of `header_bytes`
  and parsed there. A header larger than that is an error.
- **Read buffers are released as soon as they are used.** A buffer is freed once each of its
  bytes has been decompressed into a page, or belongs to no page the scan reads, such as a gap.
  Read memory is `window × read_bytes`, for example 8 × 1 MiB, whatever the page sizes.

### 2. A load queue sets the order

- **Columns that need a page wait in a queue,** in the order they came to need it: each
  column the batch rule reaches without a page, or whose page runs out in a batch. None is
  queued when a row group starts, so a column the filters leave no row to read never loads a
  page (see "Filters first" below).

  The page at the queue's head loads first. A batch waiting on a column's page resumes when
  that page has loaded.
- **Reads follow the queue.**
  - Each column has a read cursor: how far into its chunk its bytes have been read or asked
    for.
  - The next read starts at the cursor of the first queued column with bytes unread, and runs
    for up to `read_bytes`.
  - It runs on into the next queued columns' chunks while they are adjacent and the gaps are at
    most `gap_bytes`. This is the engine's coalescing, so small chunks still share a request.
  - Up to `window` reads are in flight.
- **Reading ahead is bounded below the window.** Once the queue's bytes are all read or in
  flight, the scanner reads ahead: first the pages after each column's current one, then the
  next row group's chunks, in file order. Such bytes wait in their buffers until their page
  loads. A read other than one for the head of the queue is issued only while fewer than
  `ahead` buffers hold no byte the head needs, with `ahead < window`.
- **That alone does not prevent deadlock** (found while designing `schedule.rs`; amended and
  approved). A read runs for up to `read_bytes`, so a read for the head often holds
  more than the head's page: the column's next pages, or the next columns' chunks. Those bytes
  wait too, and no count of reads bounds them. For example, with `window` 2 and `read_bytes`
  1 MiB, take three adjacent columns A, B and C, each with two pages of 600 KB:
  1. The first read holds A's first page and 400 KB of its second. The second holds the rest
     of A's second page, B's first page, and 200 KB of B's second.
  2. A and B load their first pages. Both buffers still hold their second pages' bytes.
  3. C needs its first page, but no buffer is free, and A and B do not need their second pages
     until the batch, which waits on C, moves on.
- **So the scanner may drop a buffer.** When the head needs bytes that no buffer holds or
  awaits, no buffer is free, and no read is in flight, the scanner drops the most recently
  issued buffer. Its bytes are read again when they are needed.
  - Each chunk is read in order, so that buffer holds the last bytes read of every chunk it
    covers. Each of their cursors moves back to where the buffer starts, or to how far the
    column has taken its bytes, if that is further. No chunk is left with a hole.
  - The head then always gets a buffer, so the scan cannot deadlock, whatever the window and
    the layout.
  - The `ahead` bound keeps drops rare: reading ahead never takes the head's buffers, so drops
    happen only when pages and reads fall badly. The scanner counts them, so they can be
    measured.
- **`schedule.rs` is pure.** It takes the queue, the cursors, and each buffer's range and
  state, and says which read to issue next and which buffers are free. It is tested without a
  host.

### 3. Row groups, as they are claimed

- **Claims stay outside the scanner.** It keeps a queue of up to `queued_row_groups` row groups
  it was given.
- **It asks for more** with `Action::NeedRowGroups { room }` when it has nothing left to read
  ahead and room in its queue, even with rows left to decode, so that reads go on while it
  decodes. It asks once until answered. The host answers in any later step
  with `Event::RowGroups(&[usize])`, at least one and at most `room`, or
  `Event::NoMoreRowGroups`.
  None, more than the room, ones not in the file, or any after `NoMoreRowGroups` are an error.
- **One rule replaces the engine's three heuristics:** ask when reading ahead could use more. A
  scan without claims answers each ask with the next row groups in order, and
  `NoMoreRowGroups` once they are all given.

### 4. The state machine

`step(&mut Scanner, Event) -> Action<'_>`, as in reducer v2.

- **Events:**
  - `Poll`;
  - `Done(Op)`: the read's buffer is filled;
  - `RowGroups(&[usize])`;
  - `NoMoreRowGroups`.
- **Actions:**
  - `Read { op, offset, buf: &mut [u8] }`: the host writes into the buffer it is lent, one copy
    at the FFI, in place of today's allocate-and-copy;
  - `Batch(Batch<'_>)`;
  - `NeedRowGroups`;
  - `NeedRoom(NeedRoom)`: a page or a dictionary is larger than its room. The host grows it
    (`Scanner::grow`) and steps on, or ends the scan;
  - `Wait`: reads are in flight and nothing can be loaded or decoded;
  - `Done`;
  - `Failed(Error)`.
- **Completions.** Op ids only increase, and a completion for an op not in flight (stale, or a
  duplicate) is ignored. A read that fails is the host's to report: it ends the task with the
  read's own error, and the scanner is told nothing.
- **What a step does first:** keep the window full; then load what has arrived; then decode;
  then ask for row groups; then wait.
- **Batches** follow the batch rule, as `tests/support/batch.rs` drives it now. That driver
  moves into `lib.rs`, and the tests drive the scanner instead. A batch is lent until the next
  step, which first moves its kept rows to the front. Until then `Scanner::lent` gives it
  again, so a host that cannot take a batch in one step (the scan task, its combiner full
  mid-batch) takes the rest without copying it.

### 5. What changes in signed-off files

- **`codec.rs` and `page.rs`:** decompression resumes across pieces of input, as in §1. The
  whole-slice path goes, since there is one way in.
- **`column.rs`:** loading a page and reading rows become separate.
  - `load(input, input_at, cx)` takes whatever of its page is in `input`, and says how far it
    got.
  - `fill(rows, out, cx)` reads rows from the loaded page, and says when the page has run out.
  - A column's lifecycle becomes an enum: between pages, loading a page (its header or its
    body), reading a page, done. This is the form the crate's `AGENTS.md` asks for.
  - Its tests keep their checks. They hand over bytes in pieces of every size, which now also
    split pages and headers.

### 6. Footer, `Config` and `bytes_for`

- **The scanner is built from a `Footer` and a `Config`.** The caller reads the footer, as the
  planner does today. Unsupported columns and codecs fail at `new`, naming the column and row
  group. The file's leading `PAR1` is not read: nothing needs it.
- **`Config`:**
  - `columns`: the planned columns, ascending by index in the file, each with its
    `string_bytes` (decision 5);
  - `batch_rows`;
  - `page_bytes` and `dictionary_bytes`;
  - `window`, `ahead`, `read_bytes`, `gap_bytes` and `header_bytes`;
  - `queued_row_groups`.
- **`bytes_for(&Footer, &Config)` is their exact sum,** with each column's output (since
  phase 6 with room for dictionary ids where the footer allows them), and the bookkeeping sized from `columns`, `window` and `queued_row_groups`. `new`
  allocates exactly that, fallibly. `step` never allocates. (As built, it takes the footer too:
  an output's size depends on its column's physical type, which only the footer gives.)

**The rest of the budget.** The page arena still holds each column's decompressed page. That
is up to 59 MiB for all 105 hits columns of the 500k subset, as approved in
`pages-and-codecs.md`, and far less for the few columns most queries read. This design does
not change it.

## Tests

- **Codecs:** every page of every test file, split into pieces at random and at every byte of
  small pages, decompresses to exactly what it does whole. Truncation and corruption are still
  errors.
- **`schedule.rs` unit tests:**
  - queue order, cursors and coalescing;
  - every planned byte read exactly once;
  - never more than `window` reads, and reads other than the head's only within `ahead`;
  - a drop moves cursors back to the dropped buffer's start, leaving no chunk with a hole;
  - model runs over random layouts and windows, including the example above, where every
    column's every byte is taken in order, and the scan always finishes.
- **`tests/sim.rs`, a simulated host:**
  - It completes reads out of order, late, twice, and stale.
  - It hands out row groups in random units, sometimes late.
  - Over the fixtures and the hits subset, every column matches the engine (now its goldens in
    `tests/oracle`). Over synthetic files
    of many pages, every column matches what was written.
  - It uses small `read_bytes`, so pages and headers straddle reads, and checks every bound at
    every step.
  - A footer giving a row group a row more or fewer than its pages hold ends in an error naming
    the row group, never a wait on nothing.
- **Allocation:** `new` holds exactly `bytes_for`, never more on the way, with its read window
  asked for zeroed, and `step` allocates nothing. (As built, natively: the integration tests
  cannot build for Wasm, so the Wasm memory check is phase 5's.)
- **Truncation:** test files cut short end in rows or an error, never a panic or a hang. (As
  built, the large files are cut at each chunk and at 200 random points, not at every byte.)

## Decisions for review

1. **Pages stream into the arena, decompressed as their bytes arrive** (recommended). Read
   memory is then `window × read_bytes` (8 MiB for 8 × 1 MiB), not the largest page per
   buffer. The cost is codecs that resume across pieces, and reworking signed-off `codec.rs`,
   `page.rs` and `column.rs`.

   The cheaper alternative stages each stored page in the arena beside its decompressed room,
   then decompresses it whole. That keeps the codecs as they are, but costs another copy of
   every compressed byte, and arena room for the largest stored page (11.7 MB in
   `hits_subset`).
2. **A load queue, and read-ahead bounded to `ahead < window` buffers** (recommended). This is
   what keeps the scan from deadlocking.

   *Amended and approved:* the bound alone does not, because reads for the head also
   leave bytes waiting. The scanner also drops the most recently issued buffer when the head
   would otherwise wait forever, and reads those bytes again later (recommended). The
   alternative is to forbid reads from running past the head's page. That costs a request for
   every page, which is about 170 ms each on R2, and a tiny page can still leave bytes behind.
3. **The scanner plans its own reads from the footer** (recommended), with the planner's
   `read_bytes` and `gap_bytes` as its `Config`. This changes the plan, where the planner's
   fetch list stayed the scanner's input. The planner keeps counting requests for placing work.
4. **Ask for row groups when there is nothing left to read ahead and room in the queue**
   (recommended), in place of the engine's three claim heuristics.
5. **`string_bytes` per byte-array column**, as `column.rs` has it, set per column by the
   planner (recommended for now). The alternative is one string arena shared by a batch's
   columns. That is less memory, but it needs `Output` reworked for kept rows.

   **Amended after measuring (phase 5), approved 2026-12-04, and built:** one string buffer for
   the scan, split into fixed regions per row group.

   - **Why.** Scanning every hits column, 28 buffers of 4 MiB took 112 MiB of 194; the 25
     columns read as dictionary ids never used theirs.
   - **One `string_bytes` in `Config`.** `Planned` goes; `columns` is the planned columns'
     indexes.
   - **Regions, fixed for a row group.** When a row group begins, the buffer is split among its
     byte-array columns whose data pages may hold values rather than dictionary ids, in
     proportion to their chunks' uncompressed sizes, so that they fill about the same rows. A
     chunk no larger than an equal part of the buffer first gets all of its size: no value is
     longer than its chunk, so a short column beside a long one always holds its values. Split
     by size alone, a 1,000-byte value beside two 3 MiB ones got about 690 bytes, and a valid
     file failed with `ValueTooLong` (found in review, 2026-12-06). Larger chunks get no floor:
     an equal floor for every column cut the hits subset's URL region from 2.4 to 1.4 MiB, 81
     batches where 49 had done.
     Which pages may: the footer's `encoding_stats` where it has them, which name the data
     pages' encodings; else the chunk's `encodings`, which some writers fill with the
     dictionary page's PLAIN too, so that every byte-array column gets a region (safe, but no
     saving). The hits subset's writer lists only data pages' encodings: 3 columns share the
     buffer, 25 get none. `string_share` says which columns claim a region and how large a
     share, so that a planner can give a scan in which none do no buffer at all.
   - **Kept rows as now.** A column's kept rows move to the front of its region, which does not
     move within the row group; batches never cross row groups, so a new split starts with none
     kept. A column filling a shared buffer in turn, with no fixed region, could be left too
     little room by another's kept rows to read even one row; fixed regions cannot.
   - **Errors stay explicit.** A value longer than its column's region is `ValueTooLong`, as a
     value longer than its buffer was. So is a value that is not empty in a column the footer
     gave no region (a footer that lists too little), naming the column and row group; NULLs
     and empty values need no room.
   - **The batch API** gives each byte-array column's values from the shared buffer:
     `Batch::column(k)` returns the output and `Strings::Values`, the bytes its ends index, or
     `Strings::Dictionary`, the dictionary its ids index. (Phase 6 renames it `Lookup`, for
     numbers' dictionaries too: see below.)
6. **zstd after phase 4, before integration** (recommended). Neither the test files nor hits
   use it, and it would be written to resume across pieces from the start.

## Changed for integration (phase 6, step 1)

What joining the engine asked of the crate, built
2026-12-05:

- **Reads land in place.** `Action::Read { op, offset, len }` lends nothing; the host fills
  `Scanner::read_buffer(op)` whenever the bytes arrive, then says `Event::Done(op)`. A buffer is
  reused only once its read is done.
- **`Footer::new(columns, row_groups, chunks)`** builds a footer from its parts, checking what
  `footer::read` checks of them, so that the engine can build one from its plan.
- **`footer_budgets(footer, columns)`** sizes the page arena and the dictionary budget from the
  footer alone, as a planner must, and says whether any column claims the string buffer. The
  examples' footer sizing is now this function.
- **gzip is the `gzip` feature, and ZSTD the `zstd` feature,** on by default so the crate's own
  tests cover them. Without one, its chunks are `Unsupported::NotBuilt(codec)`, an error when a
  scan opens; the tests that read gzip or ZSTD files need both, and `tests/codec_feature.rs`
  checks every build.
- **Numbers as dictionary ids** (the plan's decision 2). An output's mode, values or ids, is
  the output's, not only byte arrays': a batch starts in the mode of its first page. Byte
  arrays stop short at a page of the other kind, as before. Numbers never do: a batch of ids
  that reaches a page of values resolves the ids read so far in place and goes on in values,
  and a page of ids in a batch of values is resolved as it is read. Each output has room for
  a batch of ids (`IdRoom::Rows`) only if the footer says its column's pages may hold them in
  a row group of some rows, byte arrays included; a page of ids in a column it gave none asks
  the host for that room (`Shortage::Ids`, `Scanner::hold_ids`), as Parquet.Net's files need. The scan-wide ids buffer numbers were
  resolved through is gone. `Output::data()` gives the rows as `Data::Values` or `Data::Ids`,
  so that neither is read in the other's mode. `Batch::column(k)` returns the output and a
  `Lookup`: `Strings`, the bytes a byte-array output's ends index, or `Dictionary(Entries)`,
  the dictionary its ids index, typed by the column's type: `Entries::Bytes` for byte arrays,
  and for numbers their little-endian bytes as their PLAIN page holds them (`Entries::Int32`
  and so on; booleans a byte each). Measured with `wasm_memory`,
  every hits column at once, footer-sized: 228.4 MiB, against 219.0 MiB before. That is room
  for 32,768 ids in each of the 76 numeric columns (9.5 MiB), less the scan-wide buffer of
  128 KiB that is gone. Every hits column's footer allows dictionary pages, so no byte-array
  column loses its room for ids there.

Throughput after step 1, recorded 2026-12-05 as in `docs/baseline.md` (phase 5): on AC power
with Low Power Mode off, fat LTO, one codegen unit, three runs of `examples/scan.rs` agreeing
to within 2%; the second is shown, with phase 5's v2 column beside it.

```text
type and encoding         cols  engine ms  v2 scan ms  v2/eng  phase 5 v2 ms  phase 5 v2/eng
byte_array dictionary       28      204.8       133.2    0.65          132.3            0.61
int32 dictionary            68      495.5        45.4    0.09           60.0            0.11
int64 dictionary             8       35.6        19.1    0.54           19.1            0.51
int64 plain                  1        2.2         0.3    0.14            0.3            0.16
all, column by column      105      738.1       197.9    0.27          211.7            0.27
```

- **No column is slower.** Reads in place and the per-output mode cost nothing measurable;
  `byte_array dictionary`'s ratio rose only because the engine ran about 5% faster this time.
- **Dictionary-encoded int32 columns are 24% faster** (60.0 to 45.4 ms) because they now come
  out as ids and the scan no longer gathers their values. That work is not gone but moved to
  whoever reads the rows; the reducer can group by the ids without it.
- **Every column in one scan** takes 209 to 211 ms, against 227 to 242 ms, still in 49 batches.

## Changed for lending (2026-12-05)

Built and signed off 2026-12-05, so that the engine can read a batch where the scanner decoded it. The
`Output::data()`, `Data` and `Lookup` of step 1 above are gone.

- **`Batch::column(k)` returned a `Column`** (since one view, a `WcolColumn`: below), whose kinds are the engine's: `Int64`, `Double`,
  `Bytes` and `Ids`, each slice of exactly the batch's rows and their present flags. `Ids` carries
  the dictionary's `Entries`, still at their PLAIN width. `Output::view` builds it, for the
  batch and for the tests that fill a column alone, and panics if asked for more rows than
  the output holds. `Column::present()` gives any kind's present flags. The decoder that was
  `column::Column` is now `column::ChunkReader`, so that the name means one thing.
- **Numbers are widened as they are decoded:** booleans, INT32 and INT64 to `i64`, FLOAT and
  DOUBLE to `f64`, in each kernel (`plain`'s `from_le`, the delta decoder's truncation, the
  boolean decoders, now generic over their output, and the gather from a dictionary), with no
  second pass. A batch's values are one of three kinds instead of six.
- **Byte arrays have `rows + 1` offsets,** the first 0: decoders write ends from index
  `filled + 1`, and `keep_from` moves `offsets[row..=rows]` to the front, less `offsets[row]`.
  `column/output.rs`'s unit tests carry numbers, ids and byte arrays over from a middle row, and
  replace the `kept` reach counter the simulation used to keep.
- **Not yet built:** values room only where the footer allows values, and `UndeclaredValues`.
  They wait for the check of the Common Crawl footers that the note asks for first; the hits
  subset's and the fixtures' footers pass it (no chunk uses an encoding its footer leaves out).

Measured 2026-12-05 as above (AC power, Low Power Mode off; the workspace's release profile,
which is fat LTO and one codegen unit):

- **Memory,** with `wasm_memory`, every hits column at once, footer-sized: 236.9 MiB, against
  228.4 MiB; still exactly `bytes_for` when built, and nothing as it runs. The 8.5 MiB is the
  68 INT32 columns' values at 8 bytes a row; values room will take back more than that.
- **Throughput,** three runs of `examples/scan.rs` agreeing to within 1%, the second shown:

```text
type and encoding         cols  engine ms  v2 scan ms  v2/eng  before (step 1)
byte_array dictionary       28      202.8       127.2    0.63            133.2
int32 dictionary            68      498.5        44.3    0.09             45.4
int64 dictionary             8       35.0        17.9    0.51             19.1
int64 plain                  1        2.2         0.3    0.15              0.3
all, column by column      105      738.6       189.8    0.26            197.9
```

  Every column in one scan takes 198 ms, against 209 to 211 ms. No column is slower, but the
  hits subset reads almost every number as dictionary ids, so it barely widens anything.
- **The kernels alone** (`examples/kernels.rs`, three runs): PLAIN INT32 decodes about 11.5
  billion values a second widened against about 19 billion narrow, which is about 3 µs a
  32,768-row batch against 1.7; PLAIN booleans are unchanged; RLE booleans are 10% slower.

## Filters (2026-12-08)

`Scanner::new` compiles its `Fusion`'s predicates once into a `ColumnPlan` per column:
whether its values are kept, and its compiled predicates, a conjunction. Compiling merges
predicates on one column (`> 100 AND < 300` is one range). Readers borrow their column's plan
through `Loading` and `Filling`; nothing is copied per row group.

Three rules keep a batch's selection right:

- **A page evaluates its column's whole predicate.** `PageKernel::select` picks a fused kernel
  only when it evaluates all of the plan's predicates: dictionary acceptance and PLAIN byte
  arrays evaluate every predicate, and the PLAIN integer kernel tests one range, so it is
  chosen when the predicates are one, as `=`, `<` and BETWEEN are and two comparisons merge
  into. The PLAIN kernels keep no values, so they are for columns only filtered. Any other page
  is read into values and evaluated there. There is no fallback after the batch: it once ran
  the column's predicates over values a filter-only column never stored.
- **A batch's selection is reset only when the batch begins** (`Scanner::fill`). A column can
  stop at a page boundary and go on when the page arrives; its rows read before then are
  already filtered.
- **Rows read past a batch keep their results.** A string column can read further than a later
  one reaches, and those rows begin the next batch. `Selection::end` keeps their bits, and
  `Selection::reset` puts them at the front of the next batch.

Rows a filter-only string column filters on PLAIN pages are not kept, but are rows of its
output: they get empty values, so every row has offsets for the packed pages, filters and
`keep_from` that come after.

`fused_predicates_keep_the_rows_that_pass_all_of_them` (`tests/sim.rs`) checks every rule on
random files: integer and string columns, merged and unmerged predicates, filter-only or kept,
beside a kept string column, with reads arriving late. Each rule was broken before these fixes,
and the test fails when any one of them is.

## Filters first (2026-12-10)

The batch rule fills the filtered columns first, then the rest, and those read only the rows
the filters keep:

- **The fill order** (`fill_rank`): filtered numbers, which reach every row; filtered byte
  arrays; the other byte arrays, which may cut the batch short; then the other numbers. A
  filtered column that reads past where a later byte array stops keeps those rows, and
  their bits, for the next batch, as before.
- **A column passes over rows the selection dropped.** It reads only the runs of rows the
  selection keeps (`Selection::run`): from a kept row to the last before `GAP_WORDS` (8) whole
  words of 32 dropped rows, through shorter gaps. A shorter gap is cheaper read: a gap of one
  word made dictionary-id columns slower on the hits subsets, when skipping a row still wrote
  a NULL in every form (see below). The rows between runs are added to its output unread
  (`Output::pass`), NULL, and counted for its pages to skip (`Unread::Skip`). (Until round
  two it read from the first kept row to the last.) A batch's mode is still chosen by its
  first read row, not by rows passed over.
- **A row passed over is NULL, and nothing else** (2026-12-19). `Output::pass` writes its
  `present` byte, and a packed byte array's offsets, each at `used`, as the view, the next
  row read and `keep_from` take them; its ids, numbers, lengths and lent starts keep what they
  held. No reader takes a dropped row's value: filters, computed columns, the combiner,
  top-k and row sinks read only kept rows, or mask what they read of the others. Zeroing
  every form cost an INT64 column with ids 13 bytes a row passed over; it now costs 1. Debug
  builds scribble over what `pass` leaves (`Output::scribble`), so a reader relying on it
  fails the tests. A column only filtered, switching from ids to values, no longer resolves
  the ids read so far: its kernel writes none, and nothing reads its values.
- **A scan may be given the only rows to keep** (`Fusion::rows`), by row group, as a late
  read's read-back is: each batch begins with every other row dropped
  (`Selection::keep_only`), so every column, filtered or not, reads only those rows' runs, and
  one whose row group keeps none decompresses nothing. The scan task turns a filter listing
  row ids into these rows; before, it ran on the batch after every column had read every
  row.
- **Skipped rows are not decoded.** In the page being read, `DataPage::skip` decodes only
  what locates the next row: levels, and values without fixed positions (dictionary ids and
  RLE booleans by their runs, deltas by their lengths, DELTA_BYTE_ARRAY values still built in
  `previous`). A page wholly within the rows passed over is taken unread when its header is
  parsed: never decompressed.
- **A page whose every row fails is taken unread too.** A dictionary-encoded page whose
  filter kernel is the dictionary's acceptance, when that accepts no entry (worked out once,
  as the dictionary loads), fails every row, NULLs included: its rows past those passed over
  are counted to drop (`Unread::Drop`), and as the column reaches them it clears their bits
  and passes over them. A column's outputs are ahead of its pages (rows to skip) or behind
  them (rows to drop), never both. Damage inside such a page, ids past the dictionary or a bad
  checksum, goes unreported, as in a page wholly within rows passed over. Full hits' UserID
  has a dictionary in 178 of its 226 row groups, so Q19 (`UserID = 435090932899640449`)
  leaves unread the ids pages of those that lack the value. So too an INT32 or INT64 page
  whose header's statistics (`min_value`, `max_value`; `page::Data::bounds`) lie where one of
  the column's predicates passes no value (`IntPred::excludes`, which the footer's row-group
  pruning uses too). All 369 of full hits' UserID pages carry them: 59 of its 92 PLAIN
  pages and 48 of its 277 pages of ids lie away from Q19's value. The smaller filtered
  columns have one page a row group, whose bounds the footer's already gave.
- **No column loads a page before the batch rule reaches it.** A column the filters leave no
  row to read never decompresses its dictionary or a page; its bytes are still read, as the
  read schedule reads ahead.
- **The read cursor moves past bytes taken unread,** after every load, so the head never waits
  on bytes no read will bring. A row group can end with its chunks' last bytes still being
  read, so the scan says `Done` only once no read is in flight.
- **A row group frees every page slot when it ends.** A column that passed over the row
  group's last rows may still hold its page, which would otherwise take room the next row
  group's pages were sized for (2M Q36 and Q38 failed for want of room before).
- **Rows kept past a batch never begin with a column's leading rows passed over.** A batch ends
  short only after a row its cutting byte-array column read, and every column filled before
  it began reading at that row's first kept predecessor or earlier (asserted in debug builds).
  Rows a column passed over between its runs may be among those kept: their bits are 0, and
  bits only clear, so no batch reads them.

Fused predicates still run on every row a filtered column reads; a later filter passes over
rows an earlier one dropped, which the AND would drop anyway. `Counters::rows_decoded` counts
the rows read into outputs, summed over columns, and leaves out rows passed over.

The hits subsets hold one data page per column chunk, so a page is skipped only when the
filters keep no row of a row group in a column's chunk; within a page, rows outside the kept
span are skipped, not decoded.

`columns_after_the_filters_read_only_the_rows_they_keep` (`tests/sim.rs`) checks every kept row
of every type and encoding beside a filter that keeps runs of rows, and that a filter keeping
nothing decodes and decompresses what a scan of the filtered column alone does.
`tests/page_check.rs` reads every fixture page again, passing over rows at random, and each
row read after a skip matches the row read straight through.

## One column view (2026-12-10)

`Batch::column(k, column, scope)` returns wcol-data's `WcolColumn`, the engine's one borrowed
column, under the host's catalog id for planned column `k`; the scanner's own `Column` is gone.
Ids are `DictId` over `DictRef::Lent`, the dictionary's `Entries` at their PLAIN width under
`scope`, which names the row group to the host. `Entries` moved to wcol-data with it. A host
that keeps rows past the next step copies the dictionary (`DictRef::keep`); one done with the
batch reads it in place.
