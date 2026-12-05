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
step 2, lent items in the engine, is built and signed off 2026-12-05. Follows `docs/scanner-v2-plan.md`, whose phases 1 to 5
are built and signed off.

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
  default Snappy build must stay under 1,360,000 bytes (495,000 gzipped); it measures
  1,332,292.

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
  fall back to the old scanner. Every hits column at once needs 203 MiB footer-sized, plus
  16 MiB of reads, against the 60 MiB limit (decision 1).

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

- **Claiming scans.** `Action::NeedRowGroups { room }` becomes one `CLAIM_SOURCE` read, made
  only when `room` holds the largest unit left.
  - The unit's row groups go to the scanner as one `Event::RowGroups`.
  - `NO_UNIT` becomes `Event::NoMoreRowGroups`.
- **Unclaimed scans.** They give their planned groups in order.
- **The engine's three claim heuristics go** (decision 4). The scanner asks once it has room
  and nothing left to read.

  Risk: a fast scan may claim units another scan would have taken. `queued_row_groups` bounds
  this; the engine's "2 fetched ahead" was there for fairness. Measure on Miniflare
  (decision 3).

### 6. Batches

An adapter op, in a new `ops/parquet_scan_v2.rs`, turns each `Batch` into an `OwnedWcolBatch`:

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

**Copies.** The adapter allocates each batch's vectors and copies the batch into them, as the
engine's `fill_batch` does today. `OwnedWcolBatch` is moved downstream each batch, so this is
the engine's existing contract, not a new cost. It is still against the rule to avoid copying
on streaming paths, and stays as debt (see Debt left after phase 6).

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
- **Per-batch allocation and copying** into `OwnedWcolBatch` (section 6). Removing it means
  the engine's batches borrowing the scanner's outputs, or a pool of batch buffers returned
  from downstream: a change to the engine's batch contract, not to the scanner.
