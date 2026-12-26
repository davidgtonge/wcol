# Scanner v2: plan

Status: approved 2026-12-04. Phases 1 to 5 are built and signed off; phase 5's measurements
are in `docs/baseline.md`. Zstd pages decode through libzstd since 2026-12-19, not a decoder of
v2's own (`pages-and-codecs.md`). Where the build departs from this plan,
`docs/scanner.md` says so.

Scanner v2 replaces the Parquet decode path in `wcol-engine/src/formats/parquet` (about 8,800
lines) and the decode half of `ops/parquet_source.rs`. It is built the way reducer v2 was: a
standalone, Sans-I/O crate (`rust/wcol-parquet`), file by file with sign-off, tested against
the current scanner as an oracle, then integrated behind the existing source operator, and the
superseded code deleted. The principles are the repository's `AGENTS.md` and reducer v2's
`rust/wcol-aggregate/AGENTS.md`.

## What is wrong with the current scanner

Measured or read from the code (file references are under `rust/wcol-engine/src/`):

- **Memory is bounded per column, not per scan.** `per_column_limits`
  (`formats/parquet/batch_decode.rs:80`) raises each column's compressed window to its whole
  chunk when the chunk fits the group cap, and gives every dictionary column the full group
  dictionary cap. A 105-column scan can hold 105 × 8 MiB of compressed data plus 105 × 8 MiB of
  dictionaries. `output_bytes` is never enforced, and the default limits are effectively
  unbounded (`ingest_memory.rs:22`, "Not yet enforced end-to-end").
- **Allocation in the hot path.**
  - Every page is inflated into a new `Vec` (`page_cursor.rs:1071,1076`).
  - Every DELTA_BYTE_ARRAY page zero-fills an 8 MiB `previous` buffer, and allocates a `Vec`
    per value (`page_cursor.rs:972`, `numeric_scan.rs:1003`).
  - `fill_batch` allocates fresh column vectors per batch, the dictionary is copied into an
    `Arc` per row group, and the fetch stage allocates a `Vec` per decode read.
- **Seven copies of each byte** between R2 and a batch: host → Wasm, fetch slice, compressed
  window, compaction, inflate, pending lanes, batch.
- **I/O mixed with decoding.** Read credit, reservations and tickets live inside `NumericScan`
  and `ParquetDecode`, and `ParquetSourceOp::poll` (~104 lines) interleaves fetch scheduling,
  unit claims and decode.
- **Duplication.**
  - Two value paths: bulk `step_runs` and a per-value event callback with three events per
    string.
  - The encoding support matrix is written out twice and the codec checks three times.
  - There are eight thin `NumericScan` constructors.
  - `page_compact.rs` has its own read and ticket machinery.
- **Dead paths.** Direct ReadAt without a fetch plan (tests only), the input-ring path,
  `host_read_hints`, `cancel_read` (no FFI export), `aggregate_column`, and the `Q3Restrictive`
  profile. A tracking global allocator, labelled temporary, is always installed on wasm32.
- **Errors without context.** Most errors are static strings, without the column, row group or
  offset.

## Principles, as they apply to a scanner

1. **Functional core, imperative shell.** Pure kernels decode bytes into caller-provided buffers.
   A pure scheduler decides which ranges to read next. A small state machine drives them and
   expresses I/O as actions.
2. **Sans-I/O.** `step(&mut Scanner, Event) -> Action<'_>`. The host performs reads into
   buffers the scanner lends it and reports completions by operation id. Stale and duplicate
   completions are ignored. A read that fails is the host's to report: it ends the task with
   the read's own error, and the scanner is told nothing.
3. **Bounded, exactly sized memory.**
   - One budget for the whole scan, not one per column.
   - `Scanner::bytes_for(&Config)` equals what `new` allocates, and allocation is fallible.
   - `step` never allocates.
   - A page or dictionary larger than the budget fails with an explicit error naming the column
     and row group. It never silently degrades.
4. **One implementation per concept.**
   - One level decoder (RLE/bit-packed hybrid), used for definition levels, booleans and
     dictionary ids.
   - One encoding table.
   - One page-decoding path. Bulk runs are the only path; there are no per-value callbacks.
5. **Explicit types.**
   - Encodings, codecs and physical types are enums.
   - A column's progress is a `Phase` enum: dictionary, data page, between pages, done.
   - Unsupported features are typed errors raised at open, not at the first page.
6. **Fewer copies.** The host reads into the scanner's read buffer (one copy, at the FFI). Pages
   decompress straight from the read buffer into a reused page buffer. Values decode straight
   into the output batch. That is three copies instead of seven, and two for uncompressed pages.

## Shape of the crate

| File | Kind | Responsibility |
|---|---|---|
| `footer.rs` | kernel | Footer → schema, row groups and column chunks (reusing `compact_parquet_thrift`); validates supported types once. |
| `levels.rs` | kernel | The RLE/bit-packed hybrid decoder, into caller buffers. |
| `encoding.rs` | kernel | PLAIN, dictionary ids, DELTA_BINARY_PACKED, DELTA_LENGTH_BYTE_ARRAY, DELTA_BYTE_ARRAY, boolean RLE: each `decode(input, n, out) -> Result<used, Error>`, resumable within a page and allocation-free. |
| `codec.rs` | kernel | Uncompressed, Snappy (the current hand-written decoder, ported with tests) and gzip (`miniz_oxide`'s core inflate), decompressing into the page without allocating. zstd follows the column phase, as a decoder of v2's own. |
| `page.rs` | kernel | Page header, levels, and dispatch to `encoding` for one page; V1 and V2. |
| `column.rs` | state | One column chunk: dictionary, then data pages. Fills exactly `n` rows of values and nulls (or ids) into an output column, across page boundaries. |
| `schedule.rs` | kernel | Which byte ranges to read next, for the planned columns and row groups, within the read window and memory budget. |
| `lib.rs`, `scanner.rs`, `budget.rs`, `alloc.rs` | state | `Config`, `Action`/`Event` and `Batch` (`lib.rs`); `Scanner` and `step`, which owns every buffer (`scanner.rs`); `bytes_for` and the budgets sized from the footer (`budget.rs`); the buffers' allocation (`alloc.rs`). |
| `tests/sim.rs` | test | Simulated host: fragmented, reordered and stale reads; differential checks. |

**Output.** A batch is columns in scanner-owned buffers: values, null flags, and dictionary ids
with a borrowed dictionary. They are lent to the caller until the next `step`. Every column
fills exactly the batch's rows, so there is no lockstep minimum and no one-value overshoot.
Integration wraps a batch as the engine's batch type at the boundary.

Only byte arrays can make a batch shorter: their decoded size is unknown until they are read
(DELTA_BYTE_ARRAY values can add up to far more than their page), and a read stops before a
value that does not fit the column's string buffer. So byte-array columns are read first, in
turn, each to at most the rows the one before it reached. The batch takes the rows the last
one reached, and fixed-width columns are then read to exactly those rows. A byte-array column
that read more keeps its extra rows decoded: they are moved to the front of its buffers and
start the next batch. That works for every encoding and decodes nothing twice. Restoring a
column's state and reading again would not: a DELTA_BYTE_ARRAY decoder's previous value lives
in a buffer that later values overwrite. The move happens only in batches cut short, and a
single value larger than its buffer is an explicit error. (Decided 2026-12-04.)

## Memory model

For `C` columns in the scan:

- **Reads:** `window` read buffers of `read_bytes` each, the only memory I/O touches.
- **Pages:** one page arena of `page_bytes`, holding each column's current decompressed page,
  compacted in place when its end is reached. Batches never cross row groups. Sized by the
  planner from the largest row group's uncompressed size (59 MiB for the hits subset, whose
  chunks are single pages), or from page sizes when the file has a page index. See
  `docs/pages-and-codecs.md` (approved 2026-12-03).
- **Dictionaries:** one dictionary arena for the scan, `dictionary_bytes` in all, shared by
  every column. A row group whose dictionaries don't fit is an explicit error. Spilling a
  dictionary is out of scope.
- **Output:** one batch, `batch_rows` × the columns' value widths, plus string arenas of
  `string_bytes`.

Every term is in `Config`, and `bytes_for` is their exact sum. The planner derives the terms
from its memory budget. This replaces the current per-column caps, which multiply.

## I/O

The scanner is latency-bound on R2, so unlike reducer v2 it has several reads in flight from
the start.

- `Action::Read { op, source, offset, buf }` can be returned while earlier reads are pending, up
  to `window`.
- Completions arrive in any order. Each read lands in its own buffer, and the scanner consumes
  buffers in range order.
- The scanner plans its own reads from the footer, in the order its pages are needed, with
  the planner's request size and gap as its `Config` (decided 2026-12-04, see
  `docs/scanner.md`). The planner keeps counting requests for placing
  work.
- Pages stream into the page arena, decompressed as their bytes arrive, so no compressed page
  is held whole and a read buffer is freed once its bytes are used. Reading ahead may hold at
  most `ahead` of the `window` buffers, which keeps the scan from deadlocking.
- The read window (bytes in flight) and the decode memory (pages, dictionaries, output) are
  separate limits, as the repository AGENTS.md asks.
- Unit claims stay outside the scanner, in the source operator: the scanner is given one unit
  at a time.

## Test oracle and benchmarks

- **Differential:** decode every fixture (`tests/fixtures/*.parquet` at the repository root) and
  `data/hits_subset_500k.parquet` with both scanners, under fragmentation, reordering, tiny
  windows and budgets, and compare values, nulls and dictionaries column by column.
- **Answers:** the existing ClickBench execution-group test on the 500k subset, with DuckDB
  answers cached. Never run DuckDB on the full hits file without asking first.
- **Malformed input:** port the current malformed-page tests. Add truncation at every byte of
  each fixture, which must give an error and no panic.
- **Allocation:** a counting allocator asserts that `step` never allocates and that `new`
  allocates exactly `bytes_for`, natively and as Wasm.
- **Benchmarks:**
  - In memory: decode throughput per column type, against the current scanner on the same
    bytes.
  - With simulated I/O: throughput against read latency and window size.
  - Peak memory against `bytes_for`.
  - The current scanner's numbers are recorded first, on AC power, as the baseline.

## Phases

1. **Ground rules:** the crate's AGENTS.md, the oracle harness (fixtures, engine scanner, cached
   DuckDB answers), and the baseline benchmarks of the current scanner.
2. **Kernels:** `levels`, `encoding`, `codec`, `page`, each with unit tests against the current
   scanner's output on the fixtures.
3. **Columns:** `footer` and `column`: a whole column chunk decoded to exact batch sizes, across
   pages, within the page and dictionary budgets.
4. **Scanner:** `schedule` and `lib`, with the read window, `bytes_for`, and the simulation.
5. **Measurement:** benchmarks against the baseline, and the Wasm memory check.
6. **Integration:** behind `ParquetSourceOp`. Then delete `numeric_scan.rs`, `page_cursor.rs`,
   `page_scratch.rs`, `batch_decode.rs`, the fetch-slice copy and the dead paths listed above,
   and run ClickBench locally.

Each phase ends with fmt, clippy, tests, deliberate breaks to show the tests catch them, and a
fresh review against both AGENTS.md files.

## Decisions for review

1. **A separate crate, like reducer v2** (recommended), rather than refactoring
   `formats/parquet` in place. It keeps the current scanner as an oracle until integration.
2. **Several reads in flight from phase 4**, within an explicit window, rather than reducer v2's
   one pending operation. The scanner is latency-bound; reducer v2 is not.
3. **One scan-wide memory budget, with explicit errors** for pages or dictionaries that exceed
   it, rather than per-column caps that can each hold a whole chunk.
4. **Parity first:** the current scanner's features, no more:
   - flat columns with at most one level of nulls, the current types and encodings;
   - Snappy and gzip; zstd once v2's own decoder is built.

   Predicate pushdown, page indexes, late materialisation, logical types, BYTE_STREAM_SPLIT and
   nested columns come after integration.
5. **zstd and gzip** (decided 2026-12-03, see `pages-and-codecs.md`): gzip through
   `miniz_oxide`'s allocation-free core decoder, with v2 parsing the gzip header and checking
   the CRC-32; zstd through an allocation-free decoder of v2's own, built after the column
   phase.

## Not in scope

The planner (`wcol-plan`) and its row-group pruning, the TypeScript host's R2 reads (only the
action interface changes), the Parquet writer (`encode.rs`, `partitioned.rs`), and the
operators downstream of the scan.
