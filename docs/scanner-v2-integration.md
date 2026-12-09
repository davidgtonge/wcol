# Scanner v2: integration plan (phase 6)

Status: approved 2026-12-05, with its four decisions. Step 1 built and signed off 2026-12-05
(see `rust/wcol-scanner-v2/docs/scanner.md`, "Changed for integration"). Step 2 built on branch
`scanner-v2-integration` and signed off 2026-12-05: the crate is a member of the `rust/` workspace, and
the workspace builds it and its direct dependencies at opt-level 1 in dev, so that its
differential tests finish inside their watchdog (sim: 26 s; at opt-level 0 it aborts).
Step 4 is to be built as `docs/scanner-v2-lending.md` describes (approved 2026-12-05): the
scanner lends each batch to the engine instead of copying it. That note's step 1, the scanner
writing the engine's column shapes, comes before step 3; it is built and signed off 2026-12-05,
but for values room and `UndeclaredValues`, which wait for the Common Crawl footer check. Its
step 2, lent items in the engine, is built and signed off 2026-12-05. Step 3 is built and
signed off 2026-12-05, and so are what was built after it: its page budget (option A), pages
and dictionaries sharing the room, and late rows sized by scanner v2 ("Step 3 as built"). Step 4
was built, then its GraphHost wiring was reverted on 2026-12-06: scanner v2 now runs only in
the v2 host's scan task (`docs/scan-task.md`). Its source, `ParquetScanV2`, stays ("Step 4 as
built"). Follows `docs/scanner-v2-plan.md`, whose phases
1 to 5 are built and signed off.

**Goal.** `ParquetSourceOp`'s work is done by scanner v2. ClickBench gives the same answers on
Miniflare with either reducer. Then the old decode path is deleted.

**Done means all eight steps below.** Phase 6 is not finished while both scanners are built in,
or while reads are copied before the scanner sees them: those are bring-up states, allowed only
until steps 7 and 8.

## What the engine does today

These facts shape the design.

- **The scan op never sees the footer.** `open_fragment_graph` (`exec/colocated_plan.rs`) gets
  the fragment's `IngestGroup`s and the catalog:
  - each group has its row group, its rows, and each chunk's offset, length and codec, plus
    `dict_encoded`;
  - each catalog column has its physical type, type length and levels.

  The planner reads footers (`formats/parquet/schema.rs`), and the program carries what the
  node needs.
- **Reads.**
  - `ParquetSourceOp` serves the decoder from the planner's fetch list through `FetchStage`,
    `fetch_depth` whole fetches at a time.
  - The stream pool exposes one ReadAt at a time. The host (`src/runtime/host/stream-pool.ts`)
    runs many at once.
  - Each completion is copied from JS into a `wcs_alloc` buffer that the pool takes over.
  - Any failed read fails the pool; nothing cancels a read and retries it.
- **Claims.** A claiming scan asks the coordinator for a unit through a 4-byte read from
  `CLAIM_SOURCE`. A unit is one or more row groups. Three heuristics decide when it asks:
  - at most 8 groups ahead;
  - at most 2 fetched but not decoded;
  - prefetch short.
- **Batches.** The op outputs an `OwnedWcolBatch`, whose columns are `I64`, `F64`, `DictId` or
  `Utf8`.
  - A dictionary chunk is emitted as `DictId`, for numbers too (`DictEntries::Int` and
    `Float`), until its first plain page. From there, the rest of the chunk is materialised.
  - Dictionary entries are an `Arc` built once per row group, the batch's scope.
  - A row-id column is added when the fragment asks for one.
- **Build.** gzip and zstd are optional engine features: gzip through `miniz_oxide`, zstd
  through `ruzstd`. The node Wasm has size ceilings in `scripts/build-split-wasm.mjs`. The
  default Snappy build had to stay under 1,360,000 bytes (495,000 gzipped) when this was
  planned; it measured 1,332,292. "Wasm sizes" below has the current ceilings.

## Design

### 1. Choosing the scanner

- A per-fragment `Scanner { Engine, V2 }` goes in the program, set from planner config, as
  `HashReducer` is.
- `CLICKBENCH_SCANNER=v2` in `scripts/cf-clickbench-miniflare.ts` selects it, alongside
  `CLICKBENCH_REDUCER`.
- The choice exists only so the two can be compared during bring-up. That comparison is its one
  use. It is removed with the old path in step 8, which is part of this phase, not later work.

### 2. The footer comes from the program

The scan needs a scanner v2 `Footer`.

- **What the planner adds.** Each `IngestGroupChunk` gets the chunk's uncompressed size and
  its data-page encodings. The engine's `schema::Chunk` keeps the new thrift fields to supply
  them.
- **What scanner v2 adds.** A public `footer::Footer::new(columns, row_groups, chunks)`, making
  the same checks `footer::read` makes.
- **What the footer holds.** Only the fragment's columns and row groups. The adapter maps the
  scanner's indexes back to file row groups and catalog ids.

**One rule for encodings.** The planner decides which chunks may hold DELTA_BYTE_ARRAY pages
or values with scanner v2's own rules (`Chunk::may_use`, `string_share`), applied to the footer
it builds. It does not restate them.

Alternatives:

- Ship the metadata bytes in the program. That makes programs larger: it repeats every chunk
  of every column, where the program needs only the fragment's.
- Read the footer on the node. That adds an R2 read, about 170 ms, to every scan.

### 3. Budgets come from the planner

- **One sizing rule.** The footer-only sizing rule now in `examples/support`
  (`Sizing::Footer`) moves into scanner v2 as a pure function. It takes a `Footer` and the
  columns, and returns the page, dictionary and string budgets. The planner calls it on the
  footer it builds by step 2; the examples call it too.
- **What the fragment carries.** The budgets, plus `window`, `read_bytes` (2 MiB) and
  `gap_bytes` (128 KiB). `queued_row_groups` is set to `window`.
- **A scan that cannot fit is a plan error,** with its `bytes_for` and the limit. It does not
  fall back to the old scanner. Every hits column at once (Q23 on the 500k subset) needs
  237.0 MiB footer-sized, its 16 MiB of reads included, against the 60 MiB limit (decision 1);
  scanner v2's own `wasm_memory` measures 236.9 MiB.

### 4. Reads

The scanner plans its own reads (decision 3). For v2 fragments, the fetch list, `FetchStage`
and `fetch_depth` go unused; the planner still counts requests to place work.

**API change: an async host fills the buffer on completion.** Today `Action::Read` lends the
buffer during the step.

- `Action::Read { op, offset, len }` no longer lends it.
- `Scanner::read_buffer(op) -> Option<&mut [u8]>` gives the buffer while the read is in flight.
- The adapter maps ops to tickets in a range of their own.

**Two steps:**
1. The adapter copies each completed `Vec` into the scanner's buffer and drops it. Until step
   7, this breaks two rules, and the phase does not end here:
   - while the copy is made, read memory sits outside `bytes_for`;
   - each read is copied once more than it needs to be.
2. Step 7 adds `wcs_sp_read_at_dest`. JS then writes R2 bytes straight into the scanner's
   buffer: no `wcs_alloc` and no copy, so read memory is all inside `bytes_for`.

   This changes the stream pool FFI that reducer v2 also uses, so it needs coordinating (see
   Coordination).

**Failure and recovery.** A failed read, or any scan error, fails the attempt, as it does today.
The existing replay runs the attempt again, and attempt fencing keeps a superseded attempt from
committing. Phase 6 adds no recovery path, retry or fallback.

### 5. Claims

- **Claiming scans.** `Action::NeedRowGroups { room }` is answered with row groups already
  claimed and not yet given, up to `room`; only when none are left does it become one
  `CLAIM_SOURCE` read.
  - A unit larger than `room` is given across asks. The scanner says its room only when it
    asks, so waiting until `room` held the largest unit left, as first planned, could not be
    done (changed in step 4, 2026-12-05). A scan holds at most one unit it has not passed on:
    its ids, not memory.
  - `NO_UNIT` becomes `Event::NoMoreRowGroups`.
- **Unclaimed scans.** They give their planned groups in order.
- **The engine's three claim heuristics go** (decision 4). The scanner asks once it has room
  and nothing left to read.

  Risk: a fast scan may claim units another scan would have taken. `queued_row_groups` bounds
  this; the engine's "2 fetched ahead" was there for fairness. Measure on Miniflare
  (decision 3).

### 6. Batches

The adapter, `ops/parquet_scan_v2.rs`, lends each `Batch` to the graph in the engine's column
shapes (`docs/scanner-v2-lending.md` §3):

| scanner v2 output | engine column |
|---|---|
| booleans, int32, int64, values | `I64`, widened |
| float, double, values | `F64` |
| numbers, ids | `DictId` over `DictEntries::Int` or `Float`, built once per row group |
| byte arrays, values | `Utf8` |
| byte arrays, ids | `DictId` over `DictEntries::Bytes`, built once per row group |
| — | the row-id column, from the batch's row group and row count |

**Numbers as ids.** Scanner v2 today resolves numbers from dictionary pages into values. The
engine's group-by, filters and exchange are faster on numeric `DictId`, so v2 is to give them as
ids, as the engine does (decision 2).

**Copies.** None for an aggregate fragment: the scan lends its outputs. What a row fragment
passes on past its route is copied, its selected rows only, since the scanner's next step
overwrites the rows it lent. Each row group's dictionaries are copied once into the engine's
`DictEntries`.

**Errors.** A scan error becomes the op's error, naming the column (catalog name) and the row
group.

### 7. Pure decisions

The adapter's decisions are pure functions over plain data. Each is tested directly, without
R2, SQLite or Durable Objects; the op only carries them out:

| decision | input | output |
|---|---|---|
| build the footer | the fragment's groups, chunks and catalog | a scanner v2 `Footer`, or a plan error |
| size the scan | footer, columns | the budgets, and `bytes_for` |
| claim | the scanner's room, the units left | ask for a unit, or wait |
| give row groups | a claimed unit, or the planned groups | the row groups for `Event::RowGroups` |
| convert a batch | a `Batch`, the row group's dictionaries | an `OwnedWcolBatch` |

### 8. Build

- `wcol-scanner-v2` joins the `rust/` workspace and `wcol-engine` depends on it.
- **Thrift crate.** `compact-parquet-thrift` 0.4.0, which has the encodings fields, was
  released 2026-12-05. `wcol`, `wcol-engine`, `wcol-plan` and scanner v2 all use it, since
  the differential tests pass its types between scanner v2 and the engine.
- **gzip** becomes an optional feature of scanner v2 (`miniz_oxide`). The engine's `gzip`
  feature turns it on, so the default build stays Snappy only.
- **zstd.**
  - v2 has no decoder yet. The planner refuses a v2 fragment with a zstd chunk, as an explicit
    unsupported-codec error, until v2's own decoder is built.
  - The hits data and the fixtures have no zstd.
- **Wasm size.** The ceilings rise while both scanners are built in, then fall in step 8.

### 9. Tests

- **Native equivalence.**
  - `ParquetSourceOp` and the v2 op produce the same rows over every fixture column and the
    hits subset. Dictionary entries are resolved before comparing, since the two may switch
    from ids to values at different rows.
  - The same, with claims given in random units.
- **Runtime tests.** The existing `wcol/tests/runtime` tests run with both scanners where they
  scan Parquet.
- **Miniflare.** ClickBench on the 500k sample, `CLICKBENCH_SCANNER=v2` against the engine
  scanner, each with both reducers. Answers are checked as today, and the script reports each
  task's peak Wasm memory.

## Steps

Each step ends with fmt, clippy, tests, deliberate breaks and sign-off.

1. **Scanner v2 API:**
   - `read_buffer` (the `Action::Read` change);
   - `Footer::new`;
   - the sizing function;
   - the `gzip` feature;
   - numeric dictionary ids (decision 2).
2. **Release and workspace:** the thrift crate released as 0.4.0 (done); the crate joins the
   workspace.
3. **Planner:**
   - the chunk fields;
   - the budgets and the plan error;
   - the scanner choice and its program wire;
   - the zstd refusal.

   Before any Miniflare run, list the `bytes_for` of every ClickBench query's scan, so the
   memory limit is chosen from real numbers. This uses the planner alone; no DuckDB.
4. **Engine adapter:** `ops/parquet_scan_v2.rs`, picked in `open_fragment_graph`.
5. **Native equivalence tests.**
6. **Miniflare runs:** both scanners × both reducers, and the measurements.
7. **Direct reads into the scanner's buffers** (`wcs_sp_read_at_dest`).
8. **Delete the old path:**
   - `numeric_scan.rs`, `page_cursor.rs`, `page_scratch.rs` and `batch_decode.rs`;
   - `FetchStage` and the fetch list on fragments, if nothing else uses them;
   - `IngestMemoryProfile`;
   - the scanner choice.

   Then lower the Wasm ceilings and run ClickBench again.

## Step 3 as built

Built and signed off 2026-12-05. Its page budgets, then the shared room and late rows under
scanner v2, were built after it and signed off the same day.

- **Scanner choice.** `PhysicalPlannerConfig::parquet_scanner` (`Engine` by default), set by a
  job's `"scanner": "engine" | "v2"`; anything else is an error, as for `"reducer"`
  (2026-12-09: both hints are gone, and planning refuses a job that names one). Each
  `NodeFragment` carries `scan: Scan`, `Engine` or `V2(ScanV2)`: the page, dictionary and
  string budgets, `window`, `read_bytes` and `gap_bytes`. Fragment wire version 8.
  (2026-12-09: node fragments are gone. `wcol-plan`'s `plan/scans.rs` builds each node's scan
  from the physical plan, and dispatch sizes it into the scan program's `ScanSource`.)
- **Chunk fields.** `LogicalRead` carries the chunk's `uncompressed` size, `encodings` and
  `dictionary_bytes` (its dictionary page on disk). A chunk's reads must agree on them and on
  the codec, or `ingest_groups` (now in `plan/scans.rs`) refuses the plan.
- **One footer builder,** `program::scan_v2::fragment_footer` (now `groups_footer`, over a
  scan's ingest groups): a scanner v2 `Footer` from a fragment and its catalog, its columns ascending, its row groups in decode order. The planner
  sizes with it, and the node will scan with it (step 4). The engine depends on
  `wcol-scanner-v2` for it.
- **Sizing at dispatch.** With `V2`, `dispatch_prepared` (2026-12-09: now `node_programs`)
  sizes each node's scan
  (`size_scan`): its string buffer from `footer_budgets`, reads within `fetch_depth`,
  `max_request_bytes` and `max_gap_bytes` (`fit_reads`: no buffer longer than a row group's
  longest run of adjacent chunks, and no more buffers than all its runs take reads, so a small
  scan does not hold 16 MiB of reads), and its pages and dictionaries in what
  `SCAN_BYTES_LIMIT` (60 MiB) leaves (below). A scan whose reads, strings and batch outputs
  reach the limit, or a chunk scanner v2 cannot decode (zstd), is a plan error naming the node.
  Nothing falls back to the engine's scanner.
- **Pages and dictionaries share the room.** The footer bounds a page only by its whole
  chunk (on full hits, URL's largest chunk is 145.8 MiB and its largest page 1.43 MiB), and a
  dictionary by what its page on disk could decompress to (below). So neither waits for its
  bound. Where both do not fit, the pages get at most half the room, the dictionaries the
  largest budget whose charge fits the rest (searched, as `bytes_for` charges it in steps),
  and the pages then what the dictionaries leave. A page or dictionary larger than its budget
  fails the scan when it comes (`Problem::PageTooLarge`, `Problem::DictionaryTooLarge`), as
  the engine's scanner fails a page over its 32 MiB codec scratch. Option A gave the pages all
  the room and charged the dictionaries their bound; that left Q31 and S9 over.
- **Late rows under scanner v2.** A wide row top-k is read late (`late_rows.rs`) when one
  pass does not fit scanner v2 whole (`query_dispatch::scans_whole`): when one node scanning
  every row group it reads would get less than the footer's page or dictionary bound. The
  engine's scanner still goes by `LateRowsConfig::wide_bytes`. Read-back scans run in batches
  of `READ_BACK_BATCH_ROWS` (4,096) under scanner v2: a read-back keeps at most 1,024 rows, so
  a larger batch only holds more of the rows it drops, in every column it reads.
- **Open: no least room.** A scan is refused only when its reads, strings and batch outputs
  reach the limit. One that falls just short plans with almost nothing for its pages and
  dictionaries, and fails when its first page comes. On the 500k subset, Q23 in one pass
  (`plan_query_job`, which does not read late) gets 0.4 MiB for pages and 0.2 MiB for
  dictionaries across 105 columns. Jobs read
  it late; a least room would refuse such a scan at planning.
- **Dictionary bound.** A chunk's dictionary is charged the smaller of its chunk's
  decompressed size and the most its dictionary page on disk can decompress to: the page
  itself uncompressed, 64/3 times it with Snappy (a 3-byte copy of 64 bytes), and no bound
  with gzip. A chunk with no dictionary offset is charged its chunk if its encodings allow a
  dictionary, else nothing. Scanner v2's `Chunk` keeps `dictionary`, the page's bytes on disk,
  and `Footer::new` refuses a dictionary page that fills its chunk.
- **Scanner changes.** The footer describes gzip chunks in every build; a scan without the
  `gzip` feature refuses them when it starts (`Error::Unsupported`, `Codec(2)`). `Budgets`
  gives `string_bytes`. `footer::layout`, `footer::chunk_start` and `footer::chunk_encodings`
  are public, so the engine's footer reader applies the same rules. (Later the planner read
  footers with scanner v2's `footer::read_each`, the engine's reader went, and these became
  private again.)
- **Chunk start, a fix to the engine's scanner.** Some writers give a chunk without a
  dictionary page a dictionary offset of 0, and the engine read such a chunk from the file's
  first byte. It now starts a chunk by scanner v2's rule: a dictionary offset counts only
  between the magic and the data page. `has_dictionary` and `dictionary_bytes` follow the same
  rule. A test writes such a file and sums its column
  (`a_dictionary_offset_of_zero_is_no_dictionary`).
- **Features.** The engine's `gzip` is its own scanner's gzip; `scanner-v2-gzip` is scanner
  v2's. `wcol` and `wcol-node-wasm` turn on both with `gzip`. They are separate because
  scanner v2's tests use the engine's scanner as their oracle with `gzip`, and still build
  scanner v2 without it. They merge when the engine's scanner is deleted (step 8). Done:
  the engine's `gzip` is now scanner v2's, and zstd, which only the engine's scanner decoded,
  is gone with it.
- **One node program decoder,** `decode_node_fragment_program`, which `resident_node_program`
  and the listing use.

### Wasm sizes

Built with `scripts/build-split-wasm.mjs` before (`6ecd607`), after step 3, after its page
budgets (`c1e04ee`), and with `reducer-v2` merged (`b18975a`), bytes / gzipped:

| Build | Before | Step 3 | With page budgets | Merged | Ceiling |
|---|---|---|---|---|---|
| coordinator | 2,063,800 / 763,665 | 2,090,174 / 773,210 | 2,090,368 / 773,506 | 2,104,822 / 778,412 | none |
| node | 1,356,202 / 492,151 | 1,359,220 / 493,524 | 1,360,097 / 493,754 | 1,374,696 / 498,981 | 1,380,000 / 501,000 |
| node gzip | 1,401,246 / 521,265 | 1,404,259 / 522,514 | 1,405,136 / 522,762 | 1,419,750 / 528,258 | 1,425,000 / 531,000 |
| node zstd | 1,459,050 / 521,317 | 1,462,125 / 522,633 | 1,463,002 / 522,861 | 1,477,601 / 528,138 | 1,480,000 / 530,000 |
| node gzip, zstd | 1,503,934 / 550,428 | 1,506,803 / 551,941 | 1,507,680 / 552,141 | 1,522,280 / 557,537 | 1,530,000 / 560,000 |

- **The coordinator grows 26 KB (9.5 KB gzipped):** scanner v2's footer and sizing code, which
  it runs to size scans. It has no ceiling. `docs/architecture.md` says it has no scan code;
  it still decodes no pages.
- **The node grows 3.9 KB in each build:** the wire's scan and chunk fields. That put the
  default build 97 bytes over its raw ceiling. Once `reducer-v2` was merged, the default and
  gzip ceilings were raised, with sign-off, to 1,380,000 / 501,000 and 1,425,000 / 531,000:
  about 5 KB / 2 KB over what they measure. The zstd builds stay under theirs. The other builds stay under theirs. Step 4 brings
  scanner v2's decoder to the node, so it raises them in any case.

### The ClickBench listing

`scan_v2_sizes` (a `wcol` bin, planner only, kept out of `execution_graph/tests.rs`, which
the `reducer-v2` merge touches) plans every query in `scripts/clickbench-queries.tsv` at the
hosted shape (32 slots, 32,768 batch rows) with scanner v2, as a JSON job plans it. A row
top-k over wide rows is read late: its scans are its pick's and its read-back's, the
read-back sized for a pick in every row group, the most any pick can make it read. It prints
the scan with least room: what it needs before its pages and dictionaries, and the budgets
dispatch gave them against the footer's bounds. A query *fits* when every scan has both
bounds, and is *limited* when one has less. It reads footers only: the 500k subset, and the
full hits footer (`data/hits.footer.bin`, read from the main checkout).

- **Floor.** Any scan holds 8 reads of 2 MiB: one INT column needs 16.5 MiB.
- **500k subset: 51 fit.** Q23 is read late there under scanner v2 (not under the engine's
  scanner, whose `wide_bytes` it is under). Two queries have no scan (Q0, Q6), and three do not
  plan (Q18, Q35, Q42).
- **Full hits: 25 fit, 26 limited, none over.** The tightest scan of each limited query gets
  18.3 to 19.8 MiB for pages and 9.4 to 10.7 MiB for dictionaries. Q23 is read late in 62 scans, its widest a
  read-back group of 46 columns.
- **Before.** With option A, full hits had 25 fit, 23 page-limited and 3 over: Q31 (60.3 MiB
  before its pages), S9 (91.8) and Q23 (69.0, its 46-column group at 32,768 rows). Before
  option A, 26 were over: URL alone needed 457.7 MiB, SearchPhrase 75.4.

**Measured pages.** Full hits is public (`datasets.clickhouse.com/hits_compatible/hits.parquet`,
14,779,976,446 bytes; its footer is byte-identical to `data/hits.footer.bin`). Its pages were
walked by HTTP range reads of their headers in row groups 0, 112 and 225: all 1,011 pages of
their 315 chunks, each chunk's pages ending where the footer says it ends.

| Measured | Largest |
|---|---|
| Data page, decompressed | 1.44 MiB (OriginalURL); URL 1.43, Title 1.18 |
| Dictionary page, decompressed | 1.31 MiB, 3.96 times its page on disk |
| Page header | 1,980 bytes |
| Every column's largest data page, one row group | 11.0 to 15.7 MiB |

Every limited scan has at least 3.4 times the page and dictionary room that its columns'
largest pages and dictionaries in those row groups need. The tightest are S9 (dictionaries
9.8 MiB against 2.87) and Q23's 46-column read-back group (10.5 MiB against 2.70; pages 20.9
against 5.23). Full hits is Snappy only and has no page index.

The bounds are far above what is measured: the Snappy bound on a dictionary is 64/3 times its
page, and measured dictionaries reach 3.96 times. That is why sharing the room, rather than
charging dictionaries their bound, brought Q31 and S9 in.

- **The 4 MiB string buffer** (`STRING_BYTES`) is the examples' constant, not a derived rule.
  It is in every scan of a string column above.

## Step 4 as built

Built as `docs/scanner-v2-lending.md` §3 (its step 3), 2026-12-05.

**Reverted 2026-12-06.** Scanner v2 runs only in the v2 host's scan task
(`docs/scan-task.md`), so the wiring into GraphHost went: `GraphSource`, the lending pump and
the scanner choice in `open_fragment_graph`. What stays:

- `ParquetScanV2`, now opened from a `ScanSource`, with its reads, dictionaries, row ids and
  unit tests. It has since moved to `wcol-engine-v2`'s `scan_task/source.rs`;
- `scan_bytes` and the sizing;
- the `Batch::column` lifetime.

`open_fragment_graph` now refuses a `Scan::V2` fragment with `SCANNER_V2_ON_OLD_HOST`. Before
step 4 it ran such a fragment on the engine's scanner without saying so. The eight tests that
ran v2 through GraphHost went with the wiring:

- v2 rows (the fixtures, Q23's late rows) and exports;
- the ClickBench aggregate equivalence;
- the source's reads in parts, out of order, and cancelled.

The scan task's steps 2 to 4 rebuild them. The Wasm sizes below were measured with the wiring
in and have not been measured since the revert.

The rest of this section describes what was built and reverted.

- **The source.** `LinearColocatedGraph`'s source is a `GraphSource`: `Operator`, the
  engine's scanner or a test's, or `V2(ParquetScanV2)`. `open_fragment_graph` picks it from
  `fragment.scan`. Before this step a fragment planned with `Scan::V2` ran on the engine's
  scanner.
- **Lending.** For a v2 scan, `pump` makes one scanner step (`ParquetScanV2::next`). On a
  batch it routes a `Lent` item through the stream operators, at most one item from each
  (`route`, over `poll_once`, which `drive_operator` now also uses), and copies what is
  passed on before the scanner steps again. A step returns a lent batch out of no loop, which
  the borrow checker requires, so internal steps (an ask for row groups, a read finished)
  are `GraphPump::Progress`.
- **Reads.** Each scanner op has a ticket in `0x6000_0000..0x8000_0000`, apart from claims.
  A host may give a read's bytes in parts, as the native host does through its 256 KiB input
  ring; they are copied into `Scanner::read_buffer`, and the read is done once it is full. A
  read the host gives up on fails the scan; a claim it gives up on is asked again.
- **Batches.** The pure mappings are `column_view` and `dictionary_entries` (numbers widened,
  byte arrays' ends given a leading 0). Dictionaries are built at a row group's first batch
  of ids, scoped by the row group in the file; row ids come from a buffer allocated at open.
  Errors name the catalog column and the row group in the file.
- **Scanner change.** `Batch::column` lends for the batch's lifetime, not the `Batch`
  value's, so a host can keep views of every column.
- **The limit counts the engine's copies.** `scan_bytes` is `bytes_for`, twice
  `dictionary_bytes`, and 9 bytes a batch row for a row-id column. The sizing searches with
  it, so dictionaries get about half the budget they had. The listing, again:
  - **500k subset:** 49 fit, 2 limited (S9: pages 36.3 MiB of a 36.7 bound; Q23 read late:
    pages 28.2 of 28.9).
  - **Full hits:** 24 fit, 27 limited, none over. The tightest limited scans get 18.3 to
    19.8 MiB for pages and 4.7 to 5.3 MiB for dictionaries (9.4 to 10.7 before): the
    measured dictionaries (see "Measured pages") have about 1.7 times their need where they
    had 3.4. Q32 is now limited by its dictionaries (8.1 MiB of an 8.9 bound).
- **Wasm.** Scanner v2's decoder is now linked into every build, beside the engine's
  scanner, bytes / gzipped:

  | Build | Merged (`b18975a`) | Step 4 | Growth | Ceiling |
  |---|---|---|---|---|
  | coordinator | 2,104,822 / 778,412 | 2,221,631 / 822,385 | 116,809 / 43,973 | none |
  | node | 1,374,696 / 498,981 | 1,506,843 / 548,069 | 132,147 / 49,088 | 1,380,000 / 501,000 |
  | node gzip | 1,419,750 / 528,258 | 1,554,506 / 578,873 | 134,756 / 50,615 | 1,425,000 / 531,000 |
  | node zstd | 1,477,601 / 528,138 | 1,613,932 / 577,456 | 136,331 / 49,318 | 1,480,000 / 530,000 |
  | node gzip, zstd | 1,522,280 / 557,537 | 1,661,401 / 608,405 | 139,121 / 50,868 | 1,530,000 / 560,000 |

  Every node build is over its ceiling; raising them is for sign-off. The coordinator grows
  because its stream session opens fragment graphs too (`graph_host/open.rs`). Step 8 removes
  the engine's scanner and lowers the ceilings.
- **S9 on the 500k subset fails at run time, one node.** Its SearchPhrase pages need
  38.3 MB of an arena of 38.1 MB (`PageTooLarge`): that subset's pages come close to the
  footer's bound, which the copies' charge now takes 0.4 MiB from. On three nodes it fits.
  This is the designed failure for a limited scan, and is for decision with "Open: no least
  room".

## Coordination

- **Shared files.** Phase 6 changes `wcol-engine` (ops, program wire, `colocated_plan.rs`),
  `wcol-plan` (config, fragments), `scripts/build-split-wasm.mjs` and
  `scripts/cf-clickbench-miniflare.ts`. All have uncommitted changes in this checkout from
  other work, including reducer v2's.
- **Branch (agreed 2026-12-05).** Phase 6 runs on its own branch, `scanner-v2-integration`,
  cut from `reducer-v2` at `fcce18d`.
- **Overlap (decided 2026-12-05, replacing "one session changing these files at a time").**
  Reducer v2's session commits its uncommitted work on `reducer-v2` in one commit, once its
  sparse-sketch stages 2 and 3 are signed off. Phase 6 does not wait for it: step 3 goes ahead,
  and `reducer-v2` is merged into this branch before step 6, so that its runs of both scanners
  with both reducers use the current reducer. The merge's conflicts are expected in
  `wcol-plan`:
  - `physical_plan/config.rs`, `hash_scan_combines`: with reducer v2 a scan always combines,
    and approx distinct is no longer left out of `v2_reduces`;
  - `execution_graph/tests.rs`, `clickbench_reducers_run_v2_where_it_can_when_a_job_asks`:
    A2 to A4 move to reducer v2, and none stays on the engine's reducer;
  - `physical_plan/tests/sizing.rs`: the test becomes
    `a_job_that_asks_for_v2_combines_a_near_unique_key`, and approx distinct combines.

  Reducer v2's engine changes (`exec/stream_pool.rs`, whose output frames now share a slot,
  and `exec/reducer_v2/`) matter to step 7 and the Miniflare runs, not to step 3.
- **Step 7** changes the stream pool FFI that reducer v2 drives, so it goes in after reducer
  v2's work there settles.

## Decisions

Answered 2026-12-05.

1. **A scan's memory limit is 60 MiB,** decoding and reads together (`bytes_for`). A scan over
   it is a plan error (section 3). Step 3 lists every ClickBench query's `bytes_for` against
   it before any Miniflare run.
2. **Numeric dictionary ids: scanner v2 gives them as ids, approved.** The engine uses integer ids in three
   places:
   - grouping caches each id's group slot, so it hashes once per entry, not per row
     (`ops/query/batch/groups.rs`, `consume.rs`);
   - filters test each entry once, then look rows up by id (`filter.rs`);
   - the hash exchange sends a small dictionary's rows as 4-byte ids, not 8-byte values
     (`OwnedWcolBatch::with_numeric_dicts_expanded`).

   How:
   - A numeric output has an ids mode, as byte arrays do; the first page of a batch sets it.
   - Unlike byte arrays, a numeric batch is never cut short. A values page in a batch begun in
     ids resolves the ids already read into values in place (the existing `resolve`), and the
     batch goes on in values mode. This is what the engine does at a fallback page.
   - The batch rule is unchanged: numeric columns still fill every row.
   - Memory: an id per row for each numeric column whose footer allows dictionary pages:
     128 KiB a column at 32,768 rows, about 9.5 MiB for all 76 of hits' numeric columns.
     (As built, byte-array columns follow the same rule; before, each had room for ids.)
   - The scanner then skips resolving dictionary ids, which saves work.
   - The adapter emits `DictId` over `DictEntries::Int` or `Float`, built once per row group,
     as it does for bytes.

   Materialising instead is simpler, but slows those three paths, by an amount not measured.
3. **Claim fairness: measure** in step 6, before adding any rule.
4. **Cut over once answers match;** zero-copy reads are step 7. The phase ends with steps 7
   and 8.

## Debt left after phase 6

Reported here so that it is not mistaken for done.

- **Two footer readers.** The planner reads footers through the engine's
  `formats/parquet/schema.rs`; scanner v2 has its own `footer.rs`.
  - The planner needs what scanner v2's footer does not keep: statistics, dictionary page
    sizes, page-index flags.
  - Merging them means scanner v2's footer keeping those fields, and the planner reading
    through it. That is its own piece of work after phase 6.
  - Until then, the planner applies scanner v2's rules to the footer it builds (section 2), so
    no rule is written twice.
- **Dictionary copies.** Each row group's dictionaries are copied into the engine's
  `DictEntries`, as a new `Arc`, because the kernels tell dictionaries apart by pointer. The
  copies count against the scan's limit (twice `dictionary_bytes`). Keying the kernels' caches
  on `(dict_scope, column)` would let them be lent too (`docs/scanner-v2-lending.md`, Not in
  scope).
