# Scanner v2: lending batches to the engine

Status: approved 2026-12-05, as amended the same day after review (the places that keep rows,
the dictionaries' share of the scan limit, a check of real footers before `UndeclaredValues`,
decision 5 reversed, widening measured before sign-off, and the order of steps). Step 1 is built
on branch `scanner-v2-integration` and signed off 2026-12-05, but for values room and
`UndeclaredValues`, which wait for the Common Crawl footer check (see
`rust/wcol-scanner-v2/docs/scanner.md`, "Changed for lending"). Step 2 is built on the same
branch and signed off 2026-12-05 (see "Step 2 as built" below). Step 3 is built on the same
branch (see the integration's "Step 4 as built"), awaiting sign-off. It changes step 4
of `docs/scanner-v2-integration.md` (the engine adapter) and adds two steps that go in before
it. The integration's other steps are unchanged.

**Goal.** A scan's rows reach the filter and the aggregate where scanner v2 decoded them: not
copied, and with one small allocation per batch at the boundary, the list of column views. Rows are copied only where they
must outlive the scanner's next step, and only once.

**Why.** Today, and in the adapter as approved (integration §6), each batch is allocated and
copied into an `OwnedWcolBatch`. That:

- copies every decoded value once more, on the hottest path;
- allocates several vectors per column per batch in the isolate's allocator;
- holds a second copy of the batch outside `bytes_for`, so the scan's 60 MiB limit (integration
  decision 1) does not bound its real peak.

## What the engine does today

Read from the code; paths are under `rust/wcol-engine/src/`.

- **One owned item type.** Operators pass `WcolStreamItem(OwnedWcolBatch)` through
  `OperatorIo` (`exec/operator.rs`).
- **The kernels already read borrowed views.**
  - `FilterOp` computes its mask from `batch.view_with(..)`, a `WcolBatch<'a>` of `WcolColumn<'a>`
    slices, and only stores the mask on the batch (`ops/filter.rs:31`).
  - `AggregateOp` consumes the same view and mask (`ops/aggregate/mod.rs:202`).

  The owned batch is only a container.
- **A batch lives for one route.** `LinearColocatedGraph::pump` takes one batch from the source
  and drives it through every stream operator before it returns (`route_owned_batch`,
  `exec/graph_scheduler.rs:595`). In an aggregate fragment (filter, then aggregate) nothing keeps
  it. Rows outlive the route in five places only:
  - `pending_rows`, a row fragment's output queue (`queue_row_item`, `:618`), which already
    copies the selected rows when a filter left a mask;
  - the sink queue of a fragment that writes Parquet (`enqueue_sink_batch`, `:368`);
  - `ProjectOp`, which copies the columns it keeps, every row, mask and all (`ops/project.rs:23`);
  - `TopKOp`, which clones its first batch as a template (`ops/topk.rs:90`);
  - `SortOp`, which buffers its input batches until the end (`buffered`, `ops/sort/mod.rs:25`).

  `LimitOp` takes the input item from its slot (`ops/limit.rs:76`) but keeps nothing: it copies
  the rows it passes into a new batch, so it reads a view of a lent item like the filter does.
  An operator is `Any`, so `'static`: it cannot hold a lent item, and the compiler finds any
  place that keeps one.
- **Column layout.** `WcolColumn` (`stream/batch/wcol_batch.rs:112`) has four kinds:
  - `I64`: booleans and integers, widened;
  - `F64`: floats, widened;
  - `DictId`: `u32` ids over a `DictionaryValues`;
  - `Utf8`: `rows + 1` offsets into a byte slice.

  Each has a byte per row, non-zero when present: the same as scanner v2's `present`.
- **Dictionaries are told apart by pointer.** The group-by and filter caches keep a clone of a
  dictionary's `Arc` and test `Arc::ptr_eq` (`ops/query/batch/consume.rs:6`,
  `ops/query/batch/filter.rs:429`). A new dictionary must be a new `Arc`. Reusing one in place
  would serve stale cache entries: a wrong answer.
- **Allocations per batch on an aggregate fragment:**

| where | what |
|---|---|
| `fill_batch` (`formats/parquet/batch_decode.rs:512`) | a list of payloads, then each column's values and nulls, or offsets and bytes |
| `route_owned_batch`, `drive_operator` | a `Vec` of items per route and per operator |
| `view_with`, in the filter and in the aggregate | the list of column views |
| the filter's kernel | the mask's words |
| the aggregate's kernels | row selections, and new groups' keys |

This note removes the first two, and makes the third one list per batch, built by the source
rather than by each reader. The last two are the kernels' own (see Not in scope).

## What scanner v2 gave before this note

Step 1 has since replaced the first point: `Batch::column(k)` returns a `Column` (§1).

- `Batch::column(k)` returned the column's `Output` and a `Lookup`:
  - numbers at their physical width: `i32`, `f32`, booleans a byte each;
  - byte arrays as `rows` ends, with no leading 0, into the column's string region;
  - or dictionary ids, with the dictionary's `Entries` as their PLAIN page holds them.
- Every numeric output has a values buffer, and every byte-array output a buffer of ends,
  whatever the footer says. Ids get room only where the footer allows dictionary pages
  (`IdRoom`, `lib.rs:294`), and strings only where it allows values (`string_share`,
  `lib.rs:387`).

Two mismatches stop a batch being lent as engine columns: string ends (`rows` of them) against
offsets (`rows + 1`), and narrow numbers against `I64` and `F64`.

## Design

### 1. Scanner v2 writes the engine's column shapes

- **Strings get `rows + 1` offsets,** the first always 0.
  - Decoders write ends from index `filled + 1`.
  - `keep_from` moves `offsets[row..=rows]` to the front, less `offsets[row]`.
  - It costs one more `u32` per byte-array column.
- **Numbers decode wide.**
  - Booleans, INT32 and INT64 decode into `i64`; FLOAT and DOUBLE into `f64`.
  - Each kernel reads its type's width as now and widens as it writes (`plain`'s `from_le`, the
    delta decoder's truncation, `gather`), so there is no second pass.
  - `Values` has three kinds, `Int64`, `Double` and `Bytes`, in place of six.
- **Values get room only where the footer allows them,** as ids and strings already do.
  - A numeric or byte-array output has a values buffer (or offsets) only if some row group read
    may use a values encoding: PLAIN, DELTA_BINARY_PACKED, DELTA_LENGTH_BYTE_ARRAY,
    DELTA_BYTE_ARRAY or RLE booleans. This is the `Chunk::may_use` rule `IdRoom` uses.
  - A values page in a column the footer gave no room is `UndeclaredValues`, naming the column and
    row group, as `UndeclaredIds` does.
- **`Batch::column(k)` returns one enum,** whose kinds are the engine's:

```rust
pub enum Column<'a> {
    /// Booleans, INT32 and INT64.
    Int64 { values: &'a [i64], present: &'a [u8] },
    /// FLOAT and DOUBLE.
    Double { values: &'a [f64], present: &'a [u8] },
    /// Byte arrays: row `r` is `bytes[offsets[r]..offsets[r + 1]]`.
    Bytes { offsets: &'a [u32], bytes: &'a [u8], present: &'a [u8] },
    Ids { ids: &'a [u32], present: &'a [u8], dictionary: Entries<'a> },
}
```

`Lookup` goes, and `Data` and the six-kind `Values` give way to a private three-kind `Values`.
`Output` stays public in the `column` module, which the crate's own tests drive, but the scan's
interface no longer hands it out. The crate still knows nothing of the engine's types.

**Memory.** An output's `bytes_for` at 32,768 rows:

| column | today | after |
|---|---|---|
| INT32, ids and values allowed | 288 KiB | 416 KiB |
| INT32, values only | 160 KiB | 288 KiB |
| INT32, ids only | 288 KiB | 160 KiB |
| INT64, ids only | 416 KiB | 160 KiB |
| byte array, ids only | 288 KiB | 160 KiB |
| byte array, ids and values | 288 KiB | 288 KiB, and 4 bytes |

The hits subset's footer lists only dictionary encodings for 65 of its 68 INT32 columns, 1 of its
9 INT64 columns and 25 of its 28 byte-array columns (read with DuckDB's `parquet_metadata`, footer
only). Scanning every column, `bytes_for` falls by about 11 MiB, after paying 0.4 MiB to widen
the other 3 INT32 columns. A scan of dictionary-only columns saves 128 KiB a column. Step 1
measures this with `wasm_memory`.

### 2. Lent rows in the operator stream

- **`WcolStreamItem` gains a lifetime and a lent kind:**

```rust
pub enum WcolStreamItem<'r> {
    /// Rows or a partial state the item owns, as today.
    Owned(OwnedWcolBatch),
    /// Rows the source lends until the route ends, and the filter's mask.
    Lent { rows: WcolBatch<'r>, selection: Option<SelectionMask> },
}
```

- **Readers read a view.** The filter, the aggregate and the rest take `item.view(..)` and
  `item.selection()`, as they do now through the owned batch. The filter sets the mask on either
  kind.
- **Keepers copy, once.** Each of the five places that keeps rows past the route calls
  `item.into_owned()`: free for `Owned`, a copy of the selected rows for `Lent`. So a row fragment
  never copies more than today, and copies once fewer when it is filtered or projected: the scan's
  copy goes, and the keeper's stays.
- **Partial states stay `Owned`.** Reducers, coordinators and the WCS input path change only by
  the lifetime parameter.

**Step 2 as built (signed off 2026-12-05).**

- `WcolStreamItem<'r>` has the two kinds above. `view`, `selection` and `set_selection` read and
  mask either kind; `into_owned` gives an owned item as it is, mask and all, and copies a lent
  one's selected rows; `owned` is for the two Parquet sinks, which only take owned batches and
  are fed from the sink queue, so they never see a lent item. `OperatorIo` carries `'r`.
- **One copy routine.** `OwnedWcolBatch::from_view(view, selection)` copies whole columns, or
  gathers the selected rows; dictionaries are shared, not copied, so the caches' `Arc::ptr_eq`
  still holds. `append_rows_from` gathers from a view, so the exchanges build one view per
  split instead of one per partition.
- **The keepers.** `pending_rows` and the sink queue call `into_owned`; `pending_rows` then
  compacts an owned item's mask, as before. `SortOp` buffers `into_owned`. `TopKOp` reads a
  view and copies the rows it keeps, and no longer clones its first batch: it keeps an empty
  batch of the output's columns instead. `LimitOp` reads a view.
- **`ProjectOp` reads a view rather than calling `into_owned`.** It copies its columns, every
  row, and the mask with them, as before: the partitioned Parquet sink reads its projected rows
  by their place in the input. For a lent item this is still the one copy.
- **Not changed:** the reducer's and finalizer's partial states, which a lent item never is
  (`try_partial_state` and `into_partial_state` refuse one).

### 3. The scan is the graph's source, not an operator

The scanner lends a batch until its next `step`. An `Operator`'s output must outlive `poll`, so a
lent batch cannot come out of one.

- **`LinearColocatedGraph` holds the v2 scan as a concrete `ScanV2`** (`ops/parquet_scan_v2.rs`,
  the integration's adapter), not a `Box<dyn Operator>`.
  - During bring-up the source is an enum of the two scanners; step 8 leaves only `ScanV2`.
  - The graph already treats its source apart: `pump` downcasts it for `host_reads_pending`.
- **`pump` lends.** It steps the scan; on a batch it builds the `Lent` item, routes it through the
  stream operators, and returns. The borrow checker ensures a batch is routed before the scanner
  steps again.
- **Routing borrows the graph's operators and queues, apart from its source,** so it is a
  function over those fields, not a `&mut self` method.
- **One item per route.** On a scan, each stream operator gives at most one item for each it
  takes: the filter and the projection pass one on; the aggregate and the top-k keep theirs until
  the end. So the route passes an `Option`, not a `Vec` per operator. `drive_operator` keeps its
  `Vec`s for the end of a fragment, once a scan.

**What `ScanV2` owns besides the scanner:**

- **The row group's dictionaries as engine `DictionaryValues`.**
  - Each is built from `Entries` at the first batch of the row group that holds that column's
    ids, as a new `Arc` (see "told apart by pointer"): a copy per row group, not per batch.
  - They take at most twice `dictionary_bytes`: an INT32 entry is 4 bytes in the scanner and 8 in
    `DictEntries::Int`.
- **A row-id column,** when the fragment asks for one: `batch_rows` ids and present bytes,
  allocated at open and filled per batch.
- **The list of column views.**
  - A batch's `&[WcolColumn]` must live while it is routed.
  - It is allocated once per batch: a few dozen bytes a column, against 32,768 rows. Keeping it
    from batch to batch would rest on how the standard library reuses an allocation in a
    `collect`, which it does not promise (decision 5).

**The scan's limit** (integration decision 1) then counts `bytes_for`, twice `dictionary_bytes`
and the row-id buffer: the scan's whole memory, where today the batch copy is counted nowhere.

- **This can exceed the limit on wide scans.** Footer-sized, every hits column at once has
  59.3 MiB of `dictionary_bytes`, so about 119 MiB of engine dictionaries, where the scanner
  itself needs 228 MiB in all. A ClickBench scan reads a few columns and should fit, but that
  is to be measured, not assumed.
- **So integration step 3's listing of every ClickBench scan's `bytes_for` adds this term,**
  and the limit is chosen with it. If scans the engine runs today would exceed the limit only
  because of it, the dictionaries are counted as built (each row group's actual dictionary
  pages, from their page headers) and checked there, an error naming the column, instead
  of at planning.

The mapping is a pure function, tested alone:

| scanner v2 `Column` | `WcolColumn` |
|---|---|
| `Int64` | `I64` |
| `Double` | `F64` |
| `Bytes` | `Utf8` |
| `Ids` | `DictId`, over the row group's `DictionaryValues` |
| none: the row id | `I64`, from `ScanV2`'s buffer |

### 4. What is left

On an aggregate fragment, nothing is copied between the scanner and the kernels. Per batch,
the boundary allocates only the list of column views; the kernels still allocate their own (see
Not in scope).
Per row group, each column read as ids has its dictionary copied once.

## Tests

- **Scanner (step 1):**
  - first, before any code: the footers of the Common Crawl URL-index files (gzip, through
    CC-MAIN-2025-33, and zstd, from CC-MAIN-2026-30) and of the test fixtures declare every
    encoding their pages use, read page by page with the current scanner. If a footer lists only
    dictionary encodings for a chunk that falls back to PLAIN, `UndeclaredValues` would reject a
    file the engine reads today, and decision 3 is revisited;
  - offsets survive batches cut short;
  - every physical type widens to the value `fill_batch` gives (the oracle);
  - the footer rules give values room exactly where `may_use` says, and a values page in a column
    without it is `UndeclaredValues`;
  - `new` allocates exactly `bytes_for` and `step` nothing (`tests/no_alloc.rs`), natively and as
    Wasm.
- **Engine (step 2):**
  - the existing operator and graph tests pass with every item `Owned`;
  - `into_owned` of a lent item equals the owned batch, compacted to its selected rows.
- **Native equivalence (integration step 5):** the v2 source gives the same rows as
  `ParquetSourceOp` through aggregate fragments and through row fragments, whose lent rows reach
  `pending_rows`, `ProjectOp`, `TopKOp`, `SortOp`, `LimitOp` and the sink.
- **Allocation:** a counting allocator over a v2 scan of the hits subset into a stream operator
  that only reads its views. After each row group's first batch, routing a batch allocates
  only the list of column views.
- **Deliberate breaks:**
  - reuse a dictionary's `Arc` across row groups: the equivalence test fails;
  - drop the leading offset: the mapping test fails;
  - allocate per column at the boundary: the allocation test fails.

## Measurements

Before and after, on the hits subset, natively (fat LTO, one codegen unit) and on Miniflare:

- allocations and bytes allocated per batch, from scanner to aggregate;
- each ClickBench scan's `bytes_for`, and its task's peak Wasm memory, which should come down to
  the scan's limit as counted above;
- scan wall time for a narrow and a wide ClickBench scan.

Step 1 is measured before its sign-off, with `examples/scan.rs` against the table recorded after
integration step 1 (`rust/wcol-scanner-v2/docs/scanner.md`). Widening doubles what an INT32 values
column writes and makes a boolean eight times wider, so it can be slower; the result decides
whether step 1 goes ahead as designed, not only how it is described.

## Steps

Each step ends with fmt, clippy, tests, deliberate breaks and sign-off.

1. **Scanner v2 output** (§1): first the footer check (see Tests), then offsets, wide numbers,
   values room, `Column`. Crate only, and measured before sign-off (see Measurements);
   `rust/wcol-scanner-v2/docs/scanner.md` and its `wasm_memory` numbers updated.
2. **Lent items** (§2): `WcolStreamItem<'r>`, `view`, `into_owned`, the five keepers, and
   `LimitOp` reading a view. Engine only, with behaviour unchanged: every item is still `Owned`.
   About 50 uses and 12 operators, most of it mechanical.
3. **`ScanV2` as the source** (§3). This is integration step 4, built this way rather than as a
   copying operator.
4. **The allocation test and the measurements.**

Step 1 goes in before integration step 3: it changes `bytes_for`, which the planner's budgets
and step 3's listing of ClickBench scans use. Step 2 is independent of the others. Integration
§6's "Copies" paragraph and its debt item "Per-batch allocation and copying" are replaced by this
note.

## Decisions for review

1. **Lend rows through the operator stream** (recommended): `WcolStreamItem` gets a lifetime,
   and keepers copy. Alternatives:
   - *Recycle owned batches:* the graph hands a routed batch's vectors back to the source for the
     next batch. No allocation in steady state and no lifetimes, but every value is still copied
     once, and a batch a keeper took must be replaced by allocating.
   - *Move the scanner's buffers into the batch and back:* no copy for numbers, but strings share
     one buffer, which cannot be moved out per column, and "no step while lent" becomes a run-time
     check instead of the borrow checker's.
2. **Widen numbers in the scanner, as they are decoded** (recommended). Alternatives: an `I32`
   kind in the engine, which touches every kernel; or the adapter widening into buffers of its
   own, a copy for those columns.
3. **Values room only where the footer allows values** (recommended), with `UndeclaredValues`:
   the rule ids and strings already follow. On the hits subset it more than pays for widening.
   Footers that leave out a fallback to PLAIN would make it reject files the engine reads today,
   so step 1 starts by checking real footers (see Tests); the saving is measured on hits only.
4. **`into_owned` copies only the selected rows** (recommended), as `queue_row_item` does now.
   Copying every row and the mask, as `ProjectOp` does now, keeps rows nothing will read.
5. **Allocate the view list once per batch** (recommended): a few dozen bytes a column. Keeping
   its allocation from batch to batch, by collecting the emptied list into one of the next
   batch's lifetime, rests on standard library behaviour it does not promise, and needs a test to
   notice when it changes, for one small allocation per 32,768 rows.
6. **Build the adapter this way, as integration step 4** (recommended), so the copying adapter is
   never built. The alternative is to build it as approved, then change it after phase 6 and
   measure the difference.

## Not in scope

- **The kernels' own allocations per batch:** the filter's mask words, the aggregate's row
  selections and new groups' keys. They come next; the allocation test then widens to the whole
  fragment.
- **Dictionary identity by pointer.** Keying the kernels' caches on `(dict_scope, column)` would
  let dictionaries be lent too, and drop the copy per row group.
- **Reducer v2's input copy,** from the stream pool's slot into `input_spare`: the same kind of fix
  as integration step 7.
- **The exchange's frames** (`ops/exchange/hash_partition.rs`): writing rows into WCS frames is a
  copy the transport needs.
- **The page arena's size,** the largest term of `bytes_for`.
