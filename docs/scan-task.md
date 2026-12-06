# The v2 host's scan task: design

Status: approved 2026-12-06. Step 1 built and signed off 2026-12-06. Stage 3 of
[v2-host.md](../rust/wcol-reducer-v2/docs/v2-host.md) (on `reducer-v2`), built by the scanner
v2 fork. It replaces the `GraphSource::V2` wiring built in integration step 4, which was
reverted on 2026-12-06 (see decision 6).

## What it does

One task kind, `Driver::ScanV2`, runs every scan of a v2 job:

```text
ParquetScanV2 ─► filter ─┬─ Combine: one-row states ─► Combiner ─► v2 frames, one port per partition
 (lent batch)  (selection)│
                          └─ Rows: project (one copy) ─┬─ top-k ─────────► row frames, port 0
                                                       ├─ range split ───► row frames, one port per range
                                                       └─ Parquet encode ► Parquet bytes, port 0
```

It covers what node fragments do today (`open_fragment_graph`): filter, partial aggregate,
project, top-k, hash partition of partials, range partition of rows, and the Parquet sink.
Hash partition of raw rows goes, because in a v2 job every scan combines. The resident
k-means graph is not covered (see open questions).

## What it is built from

Checked in `wcol-phase6`:

- **The source:** `ParquetScanV2` (step 4): claims, reads completed in parts, row-group
  dictionaries, row ids, and batches lent as `WcolBatch` views. Its decisions are pure
  functions (`answer`, `read_ticket`, `column_view`, `fill_row_ids`).
- **The filter:** `FilterOp::apply` sets a lent item's selection. No copy.
- **Rows:**
  - `ProjectOp::project` is "the one copy of a lent batch's rows".
  - `TopKOp` keeps a bounded heap. Its `push_batch` and `finish` are private and become
    `pub(crate)`.
  - `split_owned_batch` splits a batch by range.
  - `RowBatchWcsEgress` writes row frames, for one port or per partition (`push_batch`,
    `push_batch_partition`, `push_end`, `poll_write`).
  - `ParquetEncode` has direct methods (`push_rows`, `finish_file`, `take_output`).
    `PartitionedParquetEncode` has them privately, behind `Operator::poll`.
- **Combine:** v2's `Combiner` (stage 2: `bytes_for`, `new`, `pass`, `add`, `flush`,
  `next_frame`), with `put_key`, `agg::write` and `sketch::of_value` for one-row states.
- **The stream pool:** a driver is an opcode in `open_graph`, a `Driver` variant, and a step
  function. Reads use the `read_at` slot that `Driver::Graph` uses today. Claims are reads at
  `CLAIM_TICKETS`, so they need nothing new.

## Decisions to approve

1. **A Sans-I/O core with a thin driver.**
   - `wcol-engine-v2`'s `scan_task/` holds `ScanTask`, with no I/O.
   - It has `open(program, budget)` and `step(&mut task, Event) -> Action`, the same shape as
     `wcol_reducer_v2::step`.
     - Events: `Poll`, `ReadDone(ticket)`, `ReadFailed(ticket)`, `Sent(port)`.
     - Actions: `Read { ticket, source, offset, length }`, `Send { port, bytes }`, `Wait`,
       `Finished`, `Failed`.
   - Read bytes go in with `complete_read(ticket, &[u8])`, which copies them into the
     scanner's buffer as step 4 does.
   - `Driver::ScanV2` in `stream_pool.rs` only moves bytes between `Action`s and ports, as
     `step_reducer_v2_ports` does.
2. **Its own program and opcode,** `OP_SCAN_V2`. The program holds:
   - the footer and `ScanV2` (step 3's program);
   - the catalog, decode columns and row-id column;
   - the filter;
   - `ScanOutput`:

   ```rust
   enum ScanOutput {
       Combine { group_by, aggregates, partitions: u32, route: Route, table: TableSize },
       Rows { project: Vec<u32>, top_k: Option<(Vec<SortKey>, u64)>, send: RowSend },
   }
   enum RowSend { Coordinator, Ranges(RangePartitionPlan), Parquet { row_group_rows, partition_columns } }
   ```

   The combiner's schema comes from `reducer_v2::config::schema(group_by, aggregates,
   catalog)`, so the scan and the reducer derive it the same way.
   - A pure `scan_program(fragment, scan, table) -> Result<ScanProgram, PlanError>` translates
     today's node fragment. The stage 1 planner calls it. A shape it cannot run is a typed
     planning error, never a fallback.
3. **One pure step per batch,** for each output:
   - **Combine:**
     - `one_row_states(view, selection, from_row, scratch) -> rows_built` writes keys, states
       and sketches into scratch allocated at open.
     - `Combiner::add` takes them, and a short take means flush, drain, then add the rest.
     - `pass` counts the selected rows.
     - Scratch is bounded in bytes, not rows, because a string key can be up to
       `max_key_bytes`. So a batch can take several builds.
   - **Rows:**
     - project copies the selected rows once;
     - then top-k, a range split, or Parquet;
     - then the egress or the encoder.

     Rows the filter drops are never copied.
4. **One copy out.**
   - Combine frames go from the combiner's buffer straight into the port's slot.
   - This needs one addition to the combiner: `next_partition() -> Option<u32>`, the next
     frame's partition before it is staged. Then the task asks for a frame only when that port
     has room.
   - Today `next_frame` moves on at once, so a frame for a full port would need copying.
   - Open checks that a port slot holds the largest frame, and fails with a typed error if not.
5. **Memory is fixed at open on the scan side.**
   - **Allocated at open:** the scanner (`bytes_for`), the engine's dictionary copies and row
     ids (`scan_bytes`), and for Combine the combiner (`Combiner::bytes_for`) and the
     one-row-state scratch.
   - **Rows outputs** allocate as the old path does: the top-k heap, Parquet's held row group,
     and the egress queue. This change doesn't bound them further.
   - The planner sizes the task as `scan_bytes` plus the output's bytes.
6. **The step-4 wiring is reverted now (changed 2026-12-06).** The design kept it until the
   task's equivalence tests replaced it. Instead it is reverted at once, and v2 rows are
   untested against the old host until steps 2 to 4.
   - Removed: `GraphSource::V2`, `pump_v2`, `route` and `deliver` in `graph_scheduler.rs`,
     and the scanner choice in `colocated_plan.rs`.
   - `open_fragment_graph` refuses `Scan::V2` with `SCANNER_V2_ON_OLD_HOST`, and `job_plan`'s
     scanner v2 test checks it.
   - The removed tests (`scanner_v2_source.rs` and the v2 cases in `finalize_job.rs` and
     `plan_execution_equivalence.rs`, and the export test in `job_plan.rs`) are kept in
     [scan-task-tests/](scan-task-tests/README.md), to rebuild them on the scan task.

## Steps

Each step ends with fmt, clippy, tests, deliberate breaks, and a review against AGENTS.md.

1. **The program:** `ScanProgram`, `ScanOutput`, the wire, and `scan_program` from a node
   fragment.
   - Tests: round trips, every fragment shape translated or refused, and refusal of
     raw-row hash partitioning.
2. **The core with `Rows → Coordinator`** (project and top-k).
   - Tests, against the old host, rebuilt from the reverted step-4 harness: fixtures at 1 and 3 nodes; Q23's
     late rows, both passes; and reads out of order, in parts, cancelled, and failed.
3. **`Rows → Ranges` and `Rows → Parquet`.**
   - Make `PartitionedParquetEncode`'s methods direct.
   - Tests: exported files equal the old host's, both plain and partitioned, and a range sort
     at 3 nodes.
4. **`Combine`.** It needs stage 2 signed off and `next_partition`.
   - Tests: on every ClickBench aggregate, frames merged by a v2 reducer equal the old host's
     groups, with NULLs, strings, floats, pairs and sketches. `step` allocates nothing after
     open.
   - Then measure scan time and bytes on Q14, Q16, Q30–Q33 and S10 against the old host.
5. **`Driver::ScanV2`:** the opcode and the driver.
   - Tests: the task through `StreamPoolSession`, with ports and the `read_at` slot.

## Step 1 as built

- **`program/scan_task.rs`** (now `wcol-engine-v2`'s `scan_task/program.rs`):
  - `ScanProgram`, `ScanOutput`, `Combine`, `Rows`, `TopK`, `RowSend`, and their wire under
    `OP_SCAN_V2` (19), with its own version byte;
  - `scan_program(batch_rows, catalog, fragment, table_bytes)`, which refuses with
    `ScanProgramError`.
- **`ScanSource`** (now in `scan_task/program.rs`): what a scan reads (object, row groups as
  `IngestGroup`s, row id, sizing, claim units).
  - `ParquetScanV2::open` takes it instead of a node fragment.
  - Its footer and `fragment_footer` share one builder and one `chunk_columns`.
- **`Combine` has no route yet.** It gets v2's `Route` once the reducer session's stage 2 is
  merged in.
- **`Rows.columns` reproduces what the engine sent:**
  - the projection;
  - else, for Parquet, the first group's columns, as the engine's sink;
  - else every lent column (chunks ascending, then the row id).
- **Tests:** 8, covering:
  - the source against `fragment_footer`;
  - Combine with and without partitions;
  - filters joined;
  - each `Rows` column rule, top-k and ranges;
  - every refusal;
  - round trips of every output;
  - damaged programs (truncated, trailing outside and inside the body, version, zero
    partitions).
- **Breaks:** all 17 are caught by tests.
- **Signed off 2026-12-06,** with three choices the design left open:
  - `Combine` has no route until stage 2 is merged.
  - `Rows.columns` matches the engine. A scan with no projection may copy columns the
    coordinator doesn't need; trimming them is a later planner change.
  - The table size is a byte count (`table_bytes: u64`), not a `TableSize` type.
- It moved to `wcol-engine-v2` after the merge below, unchanged but for its header, which
  `plan_header(OP_SCAN_V2)` writes.

## Merged with reducer-v2 (`a56abb3`), 2026-12-06

- **`wcol-engine-v2` and `wcol_engine::for_v2`** now exist on this branch.
- **Two hints that choose v2:**
  - `"host"` chooses the host. A `"host": "v2"` job still fails planning with
    `V2Refusal::ScanTaskNotBuilt`, which `scan_program` replaces.
  - `"scanner"` chooses the scanner. `"scanner": "v2"` on the engine's host plans and sizes
    its scans, then fails at the node with `SCANNER_V2_ON_OLD_HOST`.

  When the refusal goes, the v2 host always scans with scanner v2. That makes the `"scanner"`
  hint redundant; it is for decision then.
- **`catalog_of`** in wcol-plan reads a scan program's catalog from its prefix, which the scan
  program shares. `the_graph_reads_a_scan_programs_catalog` pins it.

## Merged with reducer-v2 again (`fe4238e`), 2026-12-06

- **The v2 finaliser's program** (`OP_FINALISE_V2`, 20) is in `wcol-engine-v2`'s `finalise.rs`.
- **A v2 job's graph** now has v2 reducers and a v2 finaliser. Its scans are still the engine's
  until `scan_program` replaces the dispatch refusal.

## Moved to `wcol-engine-v2`, 2026-12-06

- **`scan_task/program.rs`**: the program, its wire and `ScanSource`.
- **`scan_task/source.rs`**: `ParquetScanV2`.
- **Kept in the engine,** because the planner sizes scans with them:
  - the sizing (`size_scan`, `scan_bytes`, `scan_config`);
  - the footer builder `groups_footer`, which `fragment_footer` and `ScanSource::footer`
    share;
  - `chunk_columns`;
  - the fragment wire's `encode_scan_v2` / `decode_scan_v2`.
- **What `for_v2` gained:**
  - a `scan` module: sizing and footer, claim tickets, row ids;
  - in `program`: the codec, the fragment types and `OP_SCAN_V2`;
  - in `stream`: the lent batch types;
  - `ir::Scalar`.
- **The tests' fragment and catalog** moved from `scan_v2/tests.rs` to `scan_v2/fixtures.rs`.
  The engine compiles them for its own tests, and for the v2 crate's tests through a
  `test-fixtures` feature that only its dev-dependency turns on.

## Open questions

- **The resident k-means graph** (`FragmentStep::Resident`) loads its rows through `GraphHost`'s
  scan side. Cut-over deletes that side, so before cut-over it needs either the `Rows` output
  feeding the resident graph, or a decision to keep it. That decision isn't needed for this
  stage.
- **Read cancellation:** the stream pool has no cancel export. A claim or read the host gives
  up on cannot reach the task, as is true for `Driver::Graph` today. `ReadFailed` is there for
  when it can.
- **Carried over from step 4:** the node Wasm is over its ceiling until cut-over, and S9 fails
  at run time on the 500k subset with one node.
- **Who builds the stage 1 planner** is open in v2-host.md. This design gives it
  `scan_program` to call.
