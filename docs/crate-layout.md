# Crate layout: what is left of the migration, and where each part goes

Status: approved 2026-12-09 with the adjustments below, measured against `534b7d5` on
`scanner-v2-integration`. This answers the review of the CTO update: the crates still reflect the
migration (`wcol-engine` beside `wcol-engine-v2`, three `-v2` suffixes), not the architecture.

The aim: WCOL is a set of small computational kernels, composed into stateful tasks, composed
into a distributed execution graph. Nothing more. A milestone, not a hard target, is about 37,000
production lines, counted correctly.

## Findings

- **`wcol-engine` is not a second engine any more, but it is not a library either.** Of its
  11,370 counted lines, 414 are a test module that `loc.py` counts as production, about 940 are
  dead, and the remaining 10,000 or so are live code that belongs to five different owners.
- **The dead code is the old host's operator contract and the row hash exchange.** Both were
  deleted in a copy of the tree; the workspace builds with every target and the tests pass (see
  [Checked](#checked)).
- **Seven concepts have two or three definitions** (table below). The worst are a second HLL, a
  second row-frame decoder in the planner, and two predicate vocabularies.
- **The tasks already share one structure.** Scan, reduce and finalise are each a step function
  from an event to an action over bounded ports. What differs is the input decoding and the
  kernel, as it should. The one inconsistency is output: Parquet is written by the task, JSON by
  the planner after decoding the finaliser's row frames a second time.
- **Every crate move is a move, not a rewrite.** The only code changes beyond deletions are the
  duplicate merges, and only those touch hot paths.
- **`loc.py` counts some test code as production**: 603 lines at `534b7d5`, such as
  `range_sort_order.rs` and the scan fixtures. Production Rust there is 39,316 lines, not 39,919.
  Step 5 replaced the counter with `npm run loc` and recounted ([baseline](baseline.md)).

## Target layout

| Crate | From | Owns |
|---|---|---|
| `wcol-data` | `wcol-engine` `stream/`, `exec/operators/`, `ir/`, `formats/parquet/stream_wcs.rs` | Canonical representations: the column view, batches, dictionaries, the selection mask's layout, the WCS1 envelope, row-frame and dictionary-frame codecs, the column catalog |
| `wcol-predicate` | as now, plus the plan's predicate types | Predicate vocabulary, compilation, SIMD kernels, and the operations that evaluate predicates into a selection mask |
| `wcol-parquet` | `wcol-scanner-v2`, plus `wcol-engine` `formats/parquet/` | Read, decode and write: footer, page decode, dictionaries, row-group claims, the Parquet encoder (plain and `partitionBy`), the footer plan the planner reads |
| `wcol-aggregate` | `wcol-reducer-v2`, plus count-distinct input hashing and the HLL estimate | Group table, aggregates, sketches, combiner, partial frames, spill and merge |
| `wcol-exec` | `wcol-engine-v2`, plus `wcol-engine` `program/`, `spill.rs`, row kernels, k-means, the JSON writer | Tasks (scan, reduce, finalise, page copy, and with the `kmeans` feature iterative), their state, events and backpressure; the kernels they call; task programs; transport; FFI. The finaliser chooses its output encoding: JSON and Parquet are siblings there |
| `wcol-plan` | as now, minus the native runner, the frame decoder and the JSON writer | SQL → logical → physical → task graph; the output it wants, not how to encode it |
| `wcol` | as now, plus `run_native` and `alloc_track` | Native entry point: bench and sizing binaries, the native single-thread host, integration tests; with the `arrow` feature, a query's answer as Arrow record batches ([arrow.md](arrow.md)) |
| `wcol-node-wasm`, `wcol-coordinator-wasm` | as now | Wasm entry points: which exports each build keeps |
| `wcol-reducer-server` | `wcol-reducer` | The container reducer: an HTTP server over `wcol`'s native host, which runs the reducer alone (`run_native::alone`) with its spill on local disk; the routes are its edges' transport. No reduction, scheduling or spill logic of its own |
| `wcol-server` | none | SQL over Iceberg tables in S3: the catalog client, the requests that `wcol-plan`'s metadata reader asks for, and what is kept between queries: metadata and footers in memory, blocks of data files on local disk under S3-FIFO. It answers over HTTP, a bounded number of queries at once, fewer of those that scan much, each over the table versions its background refresh last read. It reads files by `wcol-remote`; with an Athena beside it, it answers Athena's own API ([athena.md](athena.md)); and queries run on `wcol`'s native host, whose sources are then remote (`Source::Remote`). Nothing depends on it, and it alone turns on `wcol-plan`'s `trino` feature |
| `wcol-http` | none | A minimal HTTP/1.1 server, one thread per connection, for `wcol-reducer-server` and `wcol-server` |
| `wcol-remote` | none | Files in S3 and at URLs, read by ranges: the HTTP client (a bound on requests at once, retries, an answer far behind the others asked for again, redirects, the version a file is pinned to), signatures, the AWS settings, and a role's keys. Nothing of queries or Parquet. `wcol` depends on it with its `remote` feature, on by default, for its command and `wcol-server` |
| `wcol-nodejs` | none | The Node.js add-on of the `@wcol/node` npm package (`nodejs/`): `wcol::query`'s typed rows as JavaScript values, and the `wcol` command. All of its `unsafe` is in `napi.rs` |
| `wcol-python` | none | The extension module of the `wcol` Python package (`python/`): `wcol::arrow`'s record batches as Arrow's C stream, or as Python's values |

Dependencies, all one way:

```text
wcol-data        ─
wcol-aggregate   → wcol-data (the WCS1 envelope only)
wcol-predicate   → wcol-data
wcol-parquet     → wcol-data, wcol-predicate
wcol-exec        → wcol-data, wcol-predicate, wcol-parquet, wcol-aggregate
wcol-iceberg     → nothing of WCOL's
wcol-plan        → wcol-exec, wcol-parquet, wcol-aggregate, wcol-predicate, wcol-data, wcol-iceberg (with the `iceberg` feature)
entry points     → wcol-exec, and wcol-plan where they plan
wcol-http        → nothing of WCOL's
wcol-remote      → wcol-data (its errors)
wcol             → wcol-remote (with the `remote` feature)
wcol-reducer-server → wcol (the native host it runs its reducer on), wcol-http
wcol-server      → wcol (the native host), and wcol-plan, wcol-exec, wcol-parquet, wcol-data to plan over a table's files; wcol-remote; wcol-http
wcol-nodejs      → wcol (`query`), and wcol-exec, wcol-plan, wcol-data for the values it converts
wcol-python      → wcol (`query`, `arrow`), and wcol-data for its errors
```

`wcol-data` has to be its own crate because the Parquet writer reads batches and `wcol-exec`
depends on `wcol-parquet`. `wcol-aggregate` uses `wcol-data`'s WCS1 envelope and nothing else:
frame headers (`read_header`, `write_header`, `Header`, `HeaderError`), the carry for a frame
an input's end cuts (`Carry`), and their constants. The reducer's input streams and the row
stream's ingress read the same frames, and the table above puts the one envelope in
`wcol-data`, so both read it through one implementation (2026-12-10). Never its column views,
batches, dictionaries or catalog: `agg::Input` says what an aggregate kernel reads (every row,
presence, integers, floats, dictionary ids), not how the engine stores columns.

### Inside `wcol-exec`

`wcol-exec` takes the most code, so it must not become the old engine again. One rule:
**tasks call kernels; kernels never call tasks.** A kernel knows nothing of the stream pool, the
graph, transport or the host, and is tested without them.

`tests/architecture.test.ts` fails on a crate dependency not laid out here, and on a
`wcol-exec` module that uses one above it. The modules, highest first:

```text
wcol-exec/src/
  ffi/            the exports, which each Wasm build selects
  stream_pool/    one task's session with its host, and each kind of task's step
  tasks/          scan/ reduce/ finalise/ page_copy/ iterative/   state, events, actions
  transport/      ports, frames on edges, the spill protocol
  kernels/        project.rs sort.rs topk.rs range.rs kmeans.rs   borrowed in, caller-owned out
  program/        the task programs and their wire
```

The exact directories matter less than the rule. Output encoders follow it too: the JSON writer
is a finaliser output beside the Parquet encoder, and only the coordinator build links it.

### One column view

The scanner's `Column`, the engine's `WcolColumn` and the predicate crate's `ColView` become one
borrowed column view in `wcol-data` that passes from the scanner straight to the predicate and
computational kernels. It is not the narrowest of the three: it keeps physical encodings where
they are useful. No integer is widened to `i64`, no dictionary copied and no string packed just
to fit the common type. The selection mask's layout lives in `wcol-data`; evaluating predicates
into it lives in `wcol-predicate`.

### No pipeline trait

The tasks keep one shape, by how they are written and not through a shared trait:

| Stage | Scan | Reduce | Finalise |
|---|---|---|---|
| Open | Parquet page | Partial frame | Row or partial frame |
| Lend | Column views | Aggregate states | Rows |
| Compute | Filter, update | Merge, fold | Sort, rank, project |
| Encode | Partial or row frame | Partial frame | Result |
| Emit | Output port | Output port | Output port |

Each task owns the state it needs. Each computation reads borrowed inputs and writes to output
or retained state its caller owns.

## Inventory of `wcol-engine`

Production lines as `loc.py` counts them. "Users" are crates that use the module in production
code, from their `use` statements, `for_v2.rs` (the only door `wcol-engine-v2` has) and the
re-exports in `wcol` and `wcol-plan`.

| Module | Lines | Users | Goes to | Why |
|---|---:|---|---|---|
| `exec/operator.rs`, `exec/runtime/{stream_io,wcol_stream}` | 151 | `wcol` re-export, tests | delete | The old host's `Operator` trait, `WcolStreamItem` and its driver. No task uses them: `wcol-engine-v2` calls the kernels directly |
| `ops/filter.rs`, `ops/limit.rs`, `SortOp` | 212 | tests | delete | Old-host operators. Filtering is the predicate kernels in the scanner; limits are the finaliser's tail and top-k |
| `impl Operator` on project, top-k and both Parquet encoders, and their port helpers | 211 | tests | delete | The tasks use `push_rows`/`finish_file`/`take_output` and `from_columns`/`push_batch` |
| `ops/exchange/{hash_partition,partitioning,typed_hash}` | 329 | `wcol-plan` (a version constant) | delete | Row hash exchange is never built: `HashPartitionPlan` has no production constructor. Partials reach reducers through `wcol-reducer-v2`'s `partition_of`. The planner's `HashExchange.hash_version` field is only printed |
| `ops/exchange/range_sort_order.rs` | 414 | test | stays a test | Test-only (`#[cfg(test)]`), counted as production. It drives the encoder through `Operator`, so it is ported to direct calls, not deleted |
| `for_v2.rs` | 81 | `wcol-engine-v2` | delete | The boundary between the two hosts. It goes when the crate does |
| `ops/query/hll.rs` | 189 | `wcol-engine-v2` finaliser | delete | The second HLL: `wcol-reducer-v2/src/sketch.rs` already encodes and merges the same bytes. Only `estimate` is used; it moves to `sketch.rs` |
| `stream/batch/*`, `stream/core.rs`, `ir/` | 886 | all | `wcol-data` | Batches, column views, dictionaries, selection, WCS1 sizes, catalog |
| `stream/wcs.rs`, `stream/projection.rs`, `exec/operators/*`, `formats/parquet/stream_wcs.rs` | 2,006 | all | `wcol-data` | The row-frame wire: envelope, `WCOLpjv1` payload, dictionary frames, row egress and ingress |
| `formats/parquet/{encode,partitioned,schema,mod}.rs`, `ops/query/physical_type.rs` | 2,133 | `wcol-engine-v2`, `wcol-plan` | `wcol-parquet` | The writer and the footer plan belong with the reader |
| `program/*` | 1,370 | `wcol-plan`, `wcol-engine-v2` | `wcol-exec` | Task programs and their wire. Today they are split: scan and finaliser programs are already in `wcol-engine-v2`, the rest here |
| `program/types.rs` predicate part | ~70 | `wcol-plan`, `wcol-engine-v2` | `wcol-predicate` | `Predicate`, `Compare`, `CmpOp`, `Literal` duplicate the predicate crate's spec |
| `spill.rs` | 95 | `wcol-engine-v2`, `wcol-plan`, `wcol-reducer` | `wcol-exec` | The task↔host spill protocol, not aggregation: the runs themselves are `wcol-reducer-v2`'s |
| `ops/{project,sort,topk}.rs`, `ops/exchange/range_partition.rs` | 1,045 | `wcol-engine-v2` | `wcol-exec` | Row kernels the scan and finaliser run |
| `ops/iterative*`, k-means FFI in `exec/runtime/ffi.rs` | ~1,170 | `wcol-engine-v2`, coordinator Wasm | `wcol-exec` (`kmeans` module) | The resident sink and its coordinator exports. Kept, as agreed; since 2026-12-20 behind the optional `kmeans` feature, which only the Wasm builds turn on |
| `exec/runtime/ffi.rs` rest, `error.rs` | ~160 | Wasm crates | `wcol-exec` | Allocation and last-error exports, beside the stream pool's own FFI |
| `ops/query/mod.rs`, `ops/query/batch/` | 523 | `wcol-engine-v2` | `wcol-aggregate` (distinct hashing), `wcol-predicate` (filter adapter), `wcol-exec` (aggregate checks) | Count-distinct input hashing is shared by combiner and reducer config; the filter adapter shrinks to nothing once there is one predicate vocabulary |
| `formats/parquet/alloc_track.rs` | 158 | `wcol` bench, `wcol-plan` native runner | `wcol` | A native-only allocator probe |
| module glue (`lib.rs`, `mod.rs` files) | ~120 | — | rewritten | |

Also out of `wcol-plan`: `run_native/` (686 lines) is the native single-thread host, not
planning, and goes to `wcol`; `result.rs` keeps result column names, while its row-frame decoder
goes and its JSON writer becomes a finaliser output in `wcol-exec`.

## Duplicates

| Concept | Definitions | Keep |
|---|---|---|
| HLL sketch | `wcol-engine` `ops/query/hll.rs`, `wcol-reducer-v2` `sketch.rs` (same bytes) | `sketch.rs`, with `estimate` |
| Row-frame decoding | `RowBatchWcsIngress`; `for_each_batch` in `wcol-plan/src/plan/result.rs` (the same envelope, dictionary and projection steps) | `RowBatchWcsIngress` |
| Predicate vocabulary | `Predicate`/`Compare`/`CmpOp`/`Literal` in `program/types.rs`; `PredicateSpec`/`CmpOp`/`ScalarSpec` in `wcol-predicate`, joined by `to_spec` | one, in `wcol-predicate` |
| Column view | `wcol-scanner-v2` `Column`, `wcol-engine` `WcolColumn`, `wcol-predicate` `ColView`: the same borrowed slices with presence | one, in `wcol-data` |
| Selection mask | `wcol-predicate` `mask` (the layout), `wcol-scanner-v2` `Selection` and `wcol-engine` `SelectionMask` (both wrap `u32` words) | one layout in `wcol-data`; the predicate operations in `wcol-predicate`; the scanner's carry-over kept beside it |
| `ColumnKind` | `wcol-engine` `ir`, `wcol-predicate`, `wcol-scanner-v2` | one, in `wcol-data` |
| Task program codecs | `wcol-engine` `program/` and `wcol-engine-v2` (`scan_task/program.rs`, `finalise`, `reducer_v2/config.rs`) | all in `wcol-exec`, each beside its task |

Not duplicates, kept: `AggKind` (what SQL asked for) beside `Agg` (the state a reducer keeps);
`SortKey` (a plan target) beside `RowSortKey` (a resolved column); `agg::Input` beside the column
view.

## Representations between the stages

| Representation | Between | Copy | Why it exists |
|---|---|---|---|
| Parquet page bytes | R2 → scanner | read buffer | The input |
| Scanner columns, lent per step | scanner → scan task | none | Decoded once into the scanner's arena; the scan task borrows them until its next step |
| Column views and batches | scan task → filter, kernels | none | Today a relabelling of the scanner's columns (adds a column id and the dictionary). With one column view this step goes |
| Dictionaries | scanner → scan task | once per column chunk | Copied into an `Arc` so that a lent batch can name them after the scanner steps (`dictionary_copy_bytes` accounts for it) |
| Selection | filter → combiner, row kernels | none | Packed bits; the combiner walks set bits |
| `agg::Input` | scan task → combiner, reducer | none | What each aggregate reads |
| Canonical key bytes | combiner, reducer table | per group | One identity for a group across key types, so partitions agree |
| Partial frame (`V2PF`) in WCS1 `FRAME_PARTIAL` | scan → reducer → finaliser | encoded | The aggregate wire. `frame::open` checks a frame once; everything after reads it in place |
| Row frames: WCS1 `DATA_BATCH` (`WCOLpjv1`) and dictionary frames | scan or finaliser → finaliser or coordinator | encoded | The row wire |
| Owned batch | top-k, sort, finaliser row input, Parquet writer | copied | Where rows must outlive their source |
| Spill run | reducer ↔ R2 | encoded | Sorted runs for the merge |
| Task program | coordinator → nodes | encoded | One opcode stream; per-task codecs |
| Output | finaliser → client or R2 | encoded | Parquet from the task; JSON from the planner, after decoding row frames again. JSON becomes a finaliser output beside Parquet, coordinator build only |

## Order of work

Each step is one commit or a short run of them, and each passes the Rust and TypeScript suites,
the 33-query bench, the Wasm builds with their size checks, ClickBench on Miniflare, and clippy
with no new findings. The 12 tests are ported before the deletion, so every commit stays green.

1. **Delete the old operator contract and the unused exchange code** (about 940 lines), with the
   public items nothing references.
2. **Port the 12 tests that drive live encoders** through the old trait to the direct calls.
3. **Reconcile the uncommitted reducer work** in the main checkout (five files in
   `wcol-reducer-v2`) with this branch.
4. **All crate moves and renames, with no change in behaviour**: `wcol-data`; `wcol-scanner-v2`
   → `wcol-parquet` with the encoder and footer plan; `wcol-reducer-v2` → `wcol-aggregate`;
   `wcol-engine-v2` → `wcol-exec` with the rest of `wcol-engine`, which is deleted with
   `for_v2.rs`; `wcol-reducer` → `wcol-reducer-server`; `run_native` and `alloc_track` to `wcol`.
5. **A clean baseline**: the fixed line counter (and the original baseline recounted with it),
   correctness, bench, memory and Wasm sizes.
6. **Merge the duplicate representations, one at a time**, each measured against the baseline:
   the HLL, the row-frame decoder and JSON as a finaliser output, the predicate vocabulary, the
   column view and `ColumnKind`, the selection mask, the task program codecs. The HLL and the
   row decoder change behaviour, so they stay out of the moves.
7. **Review dictionary ownership and the remaining intermediate copies.**
8. **Remove migration terminology, compatibility facades and obsolete documentation**, including
   `docs/architecture.md` and `AGENTS.md`.

## Progress

- **Steps 1 and 2, 2026-12-09.** The 12 tests now call the encoder as the tasks do (the two
  port tests moved to `row_sink`, whose port write the tasks use); then the old operator
  contract, `FilterOp`, `LimitOp`, `SortOp`, the row hash exchange, the planner's
  `hash_version` and the unreferenced public items went. Production lines 39,919 → 38,849 as
  `loc.py` counts them (−1,070). Rust tests 804 → 778, all passing: the 26 removed tested only
  deleted code. Node Wasm 983,615 → 968,608 bytes, coordinator 1,650,934 → 1,636,044.
- **Step 3 deferred, 2026-12-09.** The reducer work in the main checkout is not committed and
  no longer applies to this branch. It stays there, and the moves went first.
- **Step 4, 2026-12-09: crate moves and renames** (`fd5c644`..`401d42e`, seven commits).
  - `wcol-data` takes batches, the catalog, the dictionary frame and the row wire. The
    last-error slot stays with the Wasm exports.
  - `wcol-scanner-v2` is `wcol-parquet`, with the encoder and the footer plan.
  - `wcol-reducer-v2` is `wcol-aggregate`, with the engine's HLL beside its sketches.
  - `wcol-engine-v2` is `wcol-exec`, laid out as `tasks/`, `kernels/`, `program/`, `transport/`
    and `ffi/`. The rest of `wcol-engine` moved into it, and the crate, with its `for_v2` door,
    is gone. Kernels import nothing from tasks, transport or ffi.
  - `run_native` and the allocator probe moved to `wcol`. `wcol-reducer` is
    `wcol-reducer-server`.
  - No crate re-exports another's items, so each type has one path.
  - Where this differs from the layout above:
    - The partitioned Parquet export (`partitionBy`) is in `wcol-exec`'s row sink, not
      `wcol-parquet`, because it calls the project kernel.
    - `export_sink_columns` sits beside `ExportColumn` in `program/coordinator.rs` (since step
      6, `tasks/finalise/coordinator.rs`).
    - Each Wasm build declares dlmalloc as its allocator. The engine's probe wrapped dlmalloc
      with live and peak counters that only native code reads. Dropping them from Wasm takes
      node from 968,608 to 884,715 bytes, node with gzip from 1,005,717 to 921,495, and the
      coordinator from 1,636,044 to 1,491,954. No code was lost: the exports are identical,
      and the new node build with the wrapper put back is 960,888 bytes.
    - The Cloudflare container keeps its deployed name, `wcol-reducer`.
  - Left for later steps:
    - Step 6: `wcol-aggregate/src/agg.rs` keeps private copies of `float_key` and
      `key_to_f64` from `wcol_predicate::float_key`.
    - Step 8:
      - 51 identifiers with a v2 suffix (`ScanV2`, `OP_SCAN_V2`, `FinaliseV2`, ...);
      - `scan_v2_sizes`;
      - the `engine_v2.txt` golden file;
      - `run-wcol-engine.ts`;
      - the crate docs.

      Wire-format versions and Parquet's own `DataPageV2` keep their names.
  - Measured against `731bb12`:
    - Rust tests: 778 → 774, all passing. The four removed tests guarded paths in the deleted
      crates; Cargo enforces those boundaries now.
    - Clippy: 27 findings before and after, the same count per crate.
    - `npm test`: 157 pass, 1 skipped.
    - Native bench: 33 of 33 matched, total time 479.8 → 478.7 ms, and no query changed by
      more than 10%.
    - ClickBench, query by query as before. JSON: 52 match, 3 unsupported, 1 too large to
      compare. Parquet: 51 exported, 3 unsupported, and Q0 and Q6 refused because a
      footer-only answer has no Parquet export.
    - Production lines: 38,849 → 38,755 at `731bb12` → 38,598 now. The −157 is mostly the
      deleted re-export files.
- **Step 5, 2026-12-09: a clean baseline**, at `ac48a34`, in [baseline.md](baseline.md) with
  the command for each measure.
  - `npm run loc` (`scripts/loc.ts`) replaces the scratchpad counter. It walks each crate's
    module tree, so test files need no hand-kept list.
  - Production lines are 39,316 at `534b7d5`, 38,182 at `731bb12` and 37,983 now. The old
    counter said 39,919, 38,755 and 38,598.
  - Correctness, bench, memory and Wasm are as recorded under step 4. Native peak memory is the
    same byte for byte before and after the moves, on every query.
- **Step 6, 2026-12-10: one definition per representation** (`a8038e5`..`3712572`, eight
  commits).
  - HLL: the finaliser estimates approx distinct from the sketch bytes (`sketch::estimate`). The
    engine's HLL is now only a reference model in `wcol-aggregate`'s tests.
  - Predicates: one vocabulary in `wcol-predicate` (`Predicate`, `CmpOp`, `Literal`,
    `ColumnMeta`). The program types, the filter adapter and codec tags 2 and 3 are gone.
  - `ColumnKind`: one, in `wcol-data`'s catalog.
  - Column view: the predicate kernels evaluate `wcol-data`'s `WcolColumn`; `ColView` is gone.
  - Selection mask: the layout and `SelectionMask` are in `wcol_data::mask`; the predicate
    operations on it stay in `wcol_predicate::mask`.
  - Task programs: each beside its task (`tasks/scan/program/`, `tasks/reduce/program.rs`,
    `tasks/page_copy/program.rs`, `tasks/finalise/coordinator.rs`). `program/` keeps only the
    shared wire, now including a partials' schema inputs. Its re-exports are gone.
  - Row frames and JSON: one decoder, `RowBatchWcsIngress`. The JSON writer and its export
    are in `wcol-exec` (`tasks/finalise/json.rs`, `ffi/json.rs`) behind the `coordinator`
    feature (was `coordinator-iterative-ffi`), which also gated the K-means exports until
    2026-12-20: k-means is now the `kmeans` feature, and the coordinator's k-means exports
    need both. The planner keeps result column names and the finaliser's steps.
  - Behaviour changes: the HLL estimate above, and row frames that do not end are refused
    where whatever whole frames arrived used to print.
  - Where this differs from the layout above:
    - The coordinator writes JSON from the root's row frames; the finaliser task does not. A
      multi-node graph's finaliser runs on its own node slot (`root_slot`), and node Wasm must
      not link the writer. So the rows are still encoded once more than Parquet needs. Ending
      that means a coordinator-slot JSON root, which is a planning change.
    - The scanner's `Column` is not yet the same view as `WcolColumn`. Merging them means the
      kernels read the scanner's physical dictionary entries, so it moves to step 7. Until
      then the scan task copies each dictionary (`dictionary_entries`), relabels columns
      (`column_view`) and copies the fused selection per batch. Step 7 did this.
    - `wcol-aggregate` keeps its private `float_key`, because it depends on nothing. A test
      holds it equal to `wcol_predicate::float_key`.
  - Measured against the [baseline](baseline.md):
    - Rust tests: 772 → 775, all passing. Added: coordinator steps' own codec test, refused
      cut-short row frames, and the float keys.
    - Clippy: 27 findings, the same per crate. `npm test`: 157 pass, 1 skipped.
    - Native bench: 33 of 33 matched, 477.7 → 456.5 ms. Peak memory 886,948,089 →
      886,947,223 bytes; no query moved by more than 160 bytes.
    - Wasm: node 884,715 → 876,463 bytes (gzipped 347,100 → 343,872), node with gzip pages
      921,495 → 913,186 (372,156 → 368,781), coordinator 1,491,954 → 1,480,777 (593,424 →
      589,343). The JSON move left node unchanged to the byte.
    - ClickBench as in the baseline. JSON: 52 match, Q18, Q35 and Q42 unsupported, S10 too
      large. Parquet: 51 exported, Q0 and Q6 refused.
    - Production lines: 37,983 → 37,310 (−673): `wcol-plan` −296, `wcol-exec` −185,
      `wcol-aggregate` −165, `wcol-predicate` −77, `wcol-data` +42.
- **Step 7, 2026-12-10: dictionary ownership and copies** (`cf08ac8`..`42f38ba`, three
  commits).
  - One dictionary type: `Entries`, moved from the scanner to `wcol-data`, holds entries as
    their page does, and `DictEntries` owns a copy. Nothing widens booleans, INT32 or FLOAT, or
    puts a 0 before byte arrays' ends. Dictionary frames send numbers at their width, booleans
    under a new tag. `wcol-aggregate` reads them in place (`IntEntries`, `FloatEntries`) and
    still depends on nothing.
  - One column view: the scanner lends `WcolColumn` (`Batch::column(k, column, scope)`). Its
    `Column`, and the scan task's `column_view` and `dictionary_entries`, are gone. A dictionary
    column carries a `DictRef`: `Lent`, the scanner's until its next step, or `Shared`.
  - The predicate's and the combiner's tables know a dictionary by `DictionaryId` (scope,
    column, entry count), not by an `Arc`'s address.
  - A combine scan reads dictionaries in place. A rows scan copies each row group's once, at
    their width, for the rows it keeps. Row outputs read the scanner's selection words instead
    of a copy.
  - Still copied or widened, by need or for later:
    - A rows scan's dictionaries, since kept rows outlive the scanner's arena.
    - Plain numbers, widened as the scanner decodes them into its own buffers: no second
      copy, but the layout's "no integer widened" holds for dictionaries only. (Since
      workstream C's physical widths, 2026-12-10, they stay at their width until row frames
      are encoded.)
    - Kept rows' strings, packed; row frames, decoded into a frame and then an owned batch;
      the egress's frame allocations (deferred).
    - `size_scan` still charges combine scans a dictionary copy they no longer make. That is
      safe, but their dictionaries could have the room.
  - Measured against step 6:
    - Rust tests: 775 → 778, all passing. Added: dictionary widths read in place, every width
      through dictionary frames, only rows scans reserving copies, rows selected by words.
      Removed: the view mapping's test, with the mapping.
    - Clippy: 27 findings. `npm test`: 157 pass, 1 skipped.
    - Native bench: 33 of 33 matched. Single runs drifted by about 2% over the session, so each
      commit ran against its parent's binary in four alternating rounds. Best of all rounds:
      458.9 vs 461.3, 460.6 vs 461.3, 454.7 vs 454.4 ms, all within noise.
    - Memory: peak sum 886,947,223 → 886,388,243 bytes (−559 KB). Dictionary copies, summed
      over the queries: peak 3.06 → 1.34 MB, reserved 11.03 → 3.27 MB, bytes copied 10.96 →
      5.05 MB.
    - Wasm: node 876,463 → 874,692 bytes (gzipped 343,872 → 344,529), node with gzip pages
      913,186 → 911,362 (368,781 → 369,325), coordinator 1,480,777 → 1,478,624 (589,343 →
      590,042). Smaller, but about 0.2% larger gzipped: entry reads dispatch on width.
    - ClickBench as in the baseline.
    - Production lines: 37,310 → 37,328 (+18): `wcol-data` +122 (`Entries`, `DictRef`,
      `DictionaryId`), `wcol-aggregate` +53 (its entry readers), `wcol-exec` −113,
      `wcol-parquet` −23, `wcol-predicate` −21.
- **Step 8, 2026-12-10: migration names, compatibility paths and obsolete docs**
  (`008ecf8`..`dba5ebd`, four commits).
  - Compatibility paths:
    - `wcol` builds no Wasm. Its cdylib, its dlmalloc, the FFI keep-alive statics and
      `alloc_track`'s Wasm half are gone.
    - The projection's legacy i64 layout and byte-null encoding are gone, with `I64Column`.
    - The planner's refusal of the `host`, `scanner` and `reducer` hints is gone. Such a job
      now plans as any job does, since hints are read leniently. Before, it was refused.
    - TypeScript: the old engine's opcodes 13, 15, 16 and 17, the job record's `hashReducer`
      and `planHashReducer` are gone, along with the I-13 guards against modules that no longer
      exist.
  - Names: no identifier, file or module carries the migration's v2 (the list step 4 left for
    this step). Examples: `OP_SCAN`, `OP_HASH_REDUCER`, `OP_FINALISE`, `PROGRAM_TAG`,
    `ReduceTask`, `FinaliseTask`, `ScannerSettings`, `Refusal` (`refusal.rs`), `scan_sizes`,
    the `task_outputs.txt` golden file, `runStreamPool` (`run-stream-pool.ts`),
    `COORDINATOR_EXPORTS`. The native bench report names its runs `wcol`. Comments say the
    scanner, the reducer and the finaliser. The following keep their names because they are
    format versions: Parquet's data page v2, the projection magics `pjv1`/`pjv2`, and the
    graph wire tags V1 to V3.
  - Docs:
    - Deleted: the migration's working records (`scanner-v2-integration.md`,
      `scanner-v2-lending.md`, `scan-task-tests/`, `loc-audit.md`, `wasm-size.md`).
    - `architecture.md` lists today's crates and has a glossary of the older notes' names.
    - README's crate table and codec paragraph are updated.
    - `AGENTS.md` section 8 names the stream pool and its programs.
    - The aggregate and Parquet crates' guidelines name their oracles and benchmarks as they
      are.
    - Design notes keep their history; their links and crate paths resolve.
  - Left:
    - Done afterwards (`e2efb4c`): the comments that cited the deleted engine as the reason for
      a rule now state the rule, or name what enforces it: the aggregate tests' oracle
      (`tests/common/partials.rs`) and HLL model (`tests/common/hll.rs`), or the goldens
      recorded from the old engine. About 25 tests are renamed to match. The Parquet tests'
      `oracle/engine.rs` is now `oracle/planned.rs`: it reads `footer_plan`'s plan, as the
      planner does. One comment was wrong rather than stale: no frame is compressed between
      Durable Objects. "The old engine" stays where it says where a golden or oracle came from,
      and in the opcode history. "The engine" meaning WCOL's Rust core, against its host,
      stays, as does `wcol-reducer-server`'s `engine.rs`. Rust tests 775, clippy 27.
    - Found in passing: every reducer writes a partial frame's label (LIMIT, OFFSET, ranked),
      but nothing outside `wcol-aggregate` reads it. The finaliser takes its LIMIT from its own
      program.
    - The explainer `05-one-graph-two-hosts.html` names two of the deleted notes.
  - Measured against step 7:
    - Rust tests: 778 → 775, all passing. Removed: the legacy-paths test and the two
      host-hint refusals. Clippy: 27 findings.
    - `npm test`: 157 → 153 pass, 1 skipped. Removed: the two I-13 guards, the export check
      and the reducer-choice test.
    - Native bench: 33 of 33 matched, peaks unchanged (sum 886,388,243 bytes). Compatibility
      removal against step 7's binary: 455.0 vs 453.9 ms. The rename was 3–4% slower in plain
      builds (473.9 vs 493.0 ms, Q23 +10 ms). With every function and block aligned
      (`-C llvm-args=-align-all-functions=6 -C llvm-args=-align-all-nofallthru-blocks=5`) it
      was 461.5 vs 460.5 ms, Q23 136.7 vs 136.4: the gap was code layout, not the change.
      Compare suspect commits with aligned builds.
    - Wasm: node 874,692 → 874,389 bytes (gzipped 344,529 → 344,354), node with gzip pages
      911,362 → 911,059 (369,325 → 369,172), coordinator 1,478,624 → 1,477,516 (590,042 →
      589,665).
    - ClickBench as in the baseline.
    - Production lines: 37,328 → 37,149 (−179): `wcol` −88, `wcol-data` −78, `wcol-plan` −12,
      `wcol-exec` −1. Docs: −2,925 lines.

## Definition of done

- Neither `wcol-engine` nor the old `wcol-reducer` exists.
- No implementation crate or module carries a migration `v2` suffix.
- Every data representation has one canonical definition.
- Kernels are independent of execution and transport.
- The planner does no runtime query processing.
- The execution layer has no unnecessary representations or copies.
- Production lines, memory and Wasm size are measured the same way each time.
- Every query supported today still returns the right answer.

## Checked

In a copy of `534b7d5` with step 1 applied (old trait, drivers, `FilterOp`, `LimitOp`, `SortOp`,
`impl Operator` blocks and row hash exchange removed; two test helpers ported; the tests of
deleted code removed):

- `cargo check --workspace --all-targets --features wcol/native` builds with no warnings outside
  `wcol-reducer-v2/examples`, which had them before;
- `wcol-engine`'s `#![deny(unused, dead_code)]` found no further dead private code;
- `cargo test --workspace --features wcol/native`: 765 pass, 3 ignored, none fail. The branch
  has 804: the 39 removed are 27 tests of deleted code (row hash exchange 20, the old driver 2,
  `FilterOp` 3, `SortOp`'s budget 1, a filter-then-project test 1) and 12 that drive live
  encoders through the old trait (`parquet_encode_sink` 10, `row_export` 1, `range_sort_order`
  1). Step 1 ports those 12 rather than dropping them;
- production lines: `wcol-engine` 11,370 → 10,017 (of the 1,353, 414 are the miscounted test
  module), `wcol-plan` −3.
