# The v2 host's scan task: design

Status: approved 2026-12-06. Step 1 built and signed off 2026-12-06. Step 2 built and signed off
2026-12-06. Step 5 built for rows to the coordinator, ahead of steps 3 and 4, so the native host
can run v2 row jobs first; committed 2026-12-06. Step 3 built and committed 2026-12-06, with the range-sort fix. Step 4 built
2026-12-06, uncommitted. Stage 3 of
[one-host.md](../rust/wcol-aggregate/docs/one-host.md) (on `reducer-v2`), built by the scanner
v2 fork. It replaces the `GraphSource::V2` wiring built in integration step 4, which was
reverted on 2026-12-06 (see decision 6).

## What it does

One task kind, `Driver::ScanV2`, runs every scan of a v2 job:

```text
ParquetScanV2 ─► filter ─┬─ Combine: keys, group ids, updates ─► Combiner ─► v2 frames, one port per partition
 (lent batch)  (selection)│
                          └─ Rows: project (one copy) ─┬─ top-k ─────────► row frames, port 0
                                                       ├─ range split ───► row frames, one port per range
                                                       └─ Parquet encode ► Parquet bytes, port 0
```

It covers what node fragments do today (`open_fragment_graph`): filter, partial aggregate,
project, top-k, hash partition of partials, range partition of rows, and the Parquet sink.
Hash partition of raw rows goes, because in a v2 job every scan combines. The resident
k-means graph is a row destination, `Resident` (see "The resident k-means as a row
destination"), in builds with the `kmeans` feature.

## What it is built from

Checked in `wcol-phase6`:

- **The source:** `ParquetScanV2` (step 4): claims, reads completed in parts, row-group
  dictionaries, row ids, and batches lent as `WcolBatch` views. Its decisions are pure
  functions (`answer`, `read_ticket`, `column_view`, `fill_row_ids`).
- **The filter:** the scanner evaluates the predicates it can fuse; `BatchFilter` evaluates the
  rest into the lent batch's selection. No copy. The scanner fuses no OR: `BatchFilter` runs a
  filter for each branch, each on the rows the branches before it left, and keeps their union.
  Nor a regular expression: `BatchFilter` runs it last, on each dictionary entry once.
- **Rows:**
  - `ProjectOp::project` is "the one copy of a lent batch's rows".
  - `TopKOp` keeps a bounded heap. Its `push_batch` and `finish` are private and become
    `pub(crate)`.
  - `split_owned_batch` splits a batch by range.
  - `RowBatchWcsEgress` writes row frames, for one port or a partition (`push_batch`,
    `push_end`, `poll_write`).
  - `ParquetEncode` has direct methods (`push_rows`, `finish_file`, `take_output`).
    `PartitionedParquetEncode` has them privately, behind `Operator::poll`.
- **Combine:** v2's `Combiner` (`bytes_for`, `new`, `pass`, `group_ids`, `update`, `flush`,
  `next_frame_into`), with `combine::build::write_keys` for the keys, a key part at a time,
  and `agg::Input` for each aggregate's values.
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
       Combine(Vec<Combine>),
       Rows { project: Vec<u32>, keep: Keep, send: RowSend },
   }
   enum Keep { All, Any(u64), Top(TopK) }
   struct Combine { group_by, aggregates, partitions: u32, table_bytes: u64 }
   enum RowSend { Coordinator, Ranges(RangePartitionPlan), Parquet { row_group_rows, columns, partition_columns }, Resident(KMeansConfig) }
   ```

   A scan of rows under a LIMIT keeps the first by its sort (`Top`) or, without one, any that
   many (`Any`), and ends once it has them.

   A scan may combine more than one computation on the same decoded, filtered batch.
   Each computation has its own combiner and `partitions` ports. Decode and filter do
   not know how many consume the result. Mid-batch backpressure keeps the batch and
   resumes the active computation without repeating the others. The planner decides
   which aggregates each computation populates; the scanner does not.

   The combiner's schema comes from `reducer_v2::config::schema(group_by, aggregates,
   catalog)`, so the scan and the reducer derive it the same way.
   - A pure `scan_program(fragment, scan, table) -> Result<ScanProgram, PlanError>` translates
     today's node fragment. The stage 1 planner calls it. A shape it cannot run is a typed
     planning error, never a fallback.
3. **One pure step per batch,** for each output:
   - **Combine:**
     - The kept rows' keys go to `Combining::group_ids`, and their raw values to the `update` of
       what it gives. A
       short take means flush, drain, then ask again for the rest.
     - `pass` counts the selected rows.
   - **Rows:**
     - project copies the selected rows once, under a LIMIT with no order only as many as it
       takes, and the scan then ends;
     - then top-k, a range split, or Parquet;
     - then the egress or the encoder.

     Rows the filter drops are never copied.
4. **One copy out.**
   - Combine frames go from the combiner's buffer straight into the port's slot.
   - This needs one addition to the combiner: `next_partition() -> Option<u32>`, the next
     frame's partition before it is staged. Then the task asks for a frame only when that port
     has room.
   - `next_frame_into` encodes the frame into the slot the host lends; the combiner has no
     frame buffer of its own (2026-12-08).
   - **Forwarded rows are written from the lent batch (2026-12-08).** Local aggregation goes
     Batch → Group table → Partition order → Frame; forwarding goes Batch → Partition order →
     Frame, through the same sort and drain. A forwarded drain reads each row's key and values
     where they lie, so the batch, and the keyed segment the drain sorted, stay lent until
     its rows are put in their frames: the task lends the batch again for each write.
   - **A partition's Raw frame fills across batches (2026-12-19).** At many ports a batch has
     few rows of each partition, and a frame of each cost its slot, its edge and its reducer's
     step for a handful of rows. The frame stays open in its port's slot, which goes nowhere
     until the frame closes (`Written::Held`): when it is full, when a batch's rows need a
     presence column it does not send, when the scan waits for work (`Next::Claiming`), and
     at the end. A scan waiting for a read keeps its frames open: the read completes whatever
     the reducers do, so no frame is held back for good. Its
     parts are laid out for as many rows as fit, keys sized by its first rows' average, and
     closing moves each part down to where a frame of what it holds has it, so the frame's
     format, and the reducers, are unchanged. No memory is added: the slot is the buffer.
   - **Frames are capped at the slot's size (changed 2026-12-06, the user's choice (b)).**
     - The task passes its output slot size to the combiner as a frame cap. On Workers that is
       `port_bytes(OUTPUT_SLOTS, outputs)`; natively, at stage 5, the edge's `EDGE_BYTES`.
     - The combiner never returns a frame longer than the cap. It sizes its buffers and
       `bytes_for` from the cap, and refuses at open a cap smaller than one group needs.
     - Open still checks that a slot holds the cap, and fails with a typed error if not.
5. **Memory is fixed at open on the scan side.**
   - **Allocated at open:** the scanner (`bytes_for`), the engine's dictionary copies and row
     ids (`scan_bytes`), and for Combine the combiner (`Combiner::bytes_for`) and the
     one-row-state scratch. (Changed 2026-12-21 for dictionaries, 2026-12-23 for pages:
     one past the room the scanner was sized with asks a grant for more, up to the footer's
     bound, and the scanner grows by it: `Scanner::grow`.)
   - **Rows outputs** allocate as the old path does: the top-k heap, Parquet's held row group,
     and the egress queue. This change doesn't bound them further. (Changed 2026-12-19: a
     batch's copied text, which PLAIN pages lend without a string buffer, asks a grant
     before it is copied, as a top-k's rows do: `docs/native-host.md` section 6.)
   - The planner sizes the task as `scan_bytes` plus the output's bytes.
6. **The step-4 wiring is reverted now (changed 2026-12-06).** The design kept it until the
   task's equivalence tests replaced it. Instead it is reverted at once, and v2 rows are
   untested against the old host until steps 2 to 4.
   - Removed: `GraphSource::V2`, `pump_v2`, `route` and `deliver` in `graph_scheduler.rs`,
     and the scanner choice in `colocated_plan.rs`.
   - `open_fragment_graph` refuses `Scan::V2` with `SCANNER_V2_ON_OLD_HOST`, and `job_plan`'s
     scanner v2 test checks it.
   - The removed tests (`scanner_v2_source.rs` and the v2 cases in `finalize_job.rs` and
     `plan_execution_equivalence.rs`, and the export test in `job_plan.rs`) were kept to be
     rebuilt on the scan task: step 2 of [the crate migration](diary/records/crate-layout-migration.md) ported them.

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
4. **`Combine`.** It needs stage 2 signed off, `next_partition`, and the combiner's frame cap.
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
    `ScanProgramError`. (2026-12-09: both are gone. The planner's `plan/scans.rs` builds each
    node's `ScanSource`, and `scan_output` reads the scan's filter and output off the physical
    plan, refusing with `V2Refusal::ScanShape`.)
- **`ScanSource`** (now in `scan_task/program.rs`): what a scan reads (object, row groups as
  `IngestGroup`s, row id, sizing, claim units).
  - `ParquetScanV2::open` takes it instead of a node fragment.
  - Its footer and `fragment_footer` share one builder and one `chunk_columns`.
- **`Combine` has no route yet.** It gets v2's `Route` once the reducer session's stage 2 is
  merged in.
- **`Rows.columns` reproduces what the engine sent:**
  - the projection;
  - else, for Parquet, the first group's columns, as the engine's sink (2026-12-09: now the
    lent columns, which are the same, since the row id is the largest column);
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

## Step 2 as built

- **`scan_task/task.rs`: `ScanTask`,** with no I/O.
  - `open(program)` refuses outputs of later steps with `ScanTaskError::NotBuilt`.
  - `step() -> Action`, where `Action` is `Read`, `Write { port }`, `Progress`, `Wait` or
    `Finished`.
  - `complete_read` and `write(port, slot)`.
  - A compile-time check that the task is `Send`.
- **Changed from decision 1:**
  - No `Event` enum: a read's bytes go in through `complete_read`, between steps, as the
    native host applies completions.
  - No `Send { port, bytes }` and `Sent(port)`: on `Write`, the host hands the task its slot
    and the egress copies in as much as fits, as `GraphHost` does today. Stage 5's in-place
    frames change that inside `write`.
  - No `budget` in `open`: `Rows` outputs allocate as the old path does (decision 5).
- **The rows:**
  - the filter's selection;
  - the program's columns as a view (`ProjectOp::select`, which `project` now uses too);
  - then either the top-k (`push_batch`, now public), or one copy of the selected rows
    (`OwnedWcolBatch::from_view`) into `RowBatchWcsEgress`.
  - Output waiting for the port goes before the next scanner step, so one batch's frames
    are held at most.
- **The old host's copies:** it copied a whole lent batch, then its selected rows. The task
  copies the selected rows once.
- **`TopKOp::finish`** returns `None` when no batch came. Its operator and `take` use that.
- **Tests:** `wcol/tests/runtime/scan_task.rs` runs each node fragment through the task and
  through `GraphHost`'s graph with the engine's scanner, and compares rows.
  - The six fixture queries, at 1 and 3 nodes.
  - Reads finished newest first, in parts of 7 bytes, and through a 100-byte slot.
  - A claim given up on.
  - A read given up on, which fails the task.
  - Row ids.
  - Frames going out as the scan goes.
  - Two unit tests: later outputs are refused, and so is a write to an unknown port.
- **Breaks:** 8, all caught. "Scan past unwritten frames" was missed at first, which added
  the frames test.
- **Moved to step 5, which needs the driver and a job:** Q23 read late, both passes; the
  6 fixture queries through a whole job.

## Merged with reducer-v2 (`a56abb3`), 2026-12-06

- **`wcol-engine-v2` and `wcol_engine::for_v2`** now exist on this branch.
- **Two hints that choose v2:**
  - `"host"` chooses the host. A `"host": "v2"` job still fails planning with
    `V2Refusal::ScanTaskNotBuilt`, which `scan_program` replaces.
  - `"scanner"` chooses the scanner. `"scanner": "v2"` on the engine's host plans and sizes
    its scans, then fails at the node with `SCANNER_V2_ON_OLD_HOST`.

  When the refusal goes, the v2 host always scans with scanner v2. That makes the `"scanner"`
  hint redundant; it is for decision then. (2026-12-06: the v2 host now derives scanner v2,
  see "Q23 read late". The hint still plans scanner v2 for the engine's host, which then
  fails at the node; removing it is still for decision.) (2026-12-09: v2 is the only host.
  Planning refuses a job that names `"host"`, `"scanner"` or `"reducer"`
  (`plan/host.rs`).)
- **`catalog_of`** in wcol-plan reads a scan program's catalog from its prefix, which the scan
  program shares. `the_graph_reads_a_scan_programs_catalog` pins it. (2026-12-09: gone. A
  task's program stays typed (`TaskProgram`) until the wire encodes it, so the graph builder
  reads a scan's catalog from its `ScanProgram`.)

## Merged with reducer-v2 again (`fe4238e`), 2026-12-06

- **The v2 finaliser's program** (`OP_FINALISE_V2`, 20) is in `wcol-engine-v2`'s `finalise.rs`.
- **A v2 job's graph** now has v2 reducers and a v2 finaliser. Its scans are still the engine's
  until `scan_program` replaces the dispatch refusal.

## Moved to `wcol-engine-v2`, 2026-12-06

- **`scan_task/program.rs`**: the program, its wire and `ScanSource`.
- **`scan_task/source.rs`**: `ParquetScanV2`.
- **Kept in the engine,** because the planner sizes scans with them:
  - the sizing (`size_scan`, `scan_bytes`, `scan_config`);
  - the footer builder `groups_footer`, which the planner's sizing and `ScanSource::footer`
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

## Step 5 (rows to the coordinator) as built, 2026-12-06

Built ahead of steps 3 and 4 so `run_native` can run v2 jobs as soon as it lands: a v2 row
job's root is the engine's coordinator program, so only its scans change.

- **`stream_pool.rs`: `Driver::ScanV2`,** opened by `open_graph` on `OP_SCAN_V2`.
  - Each `step(max_work)` steps the task until it offers a read, waits, finishes, or meets a
    full slot. An offered read stays in `read_at` until `take_read_at`; no step runs while
    it is there.
  - `Write` copies into port 0's slot; a slot partly filled is published at the end of the
    step, so frames go out as the scan goes.
  - `complete_read_at` gives the bytes to the task by ticket.
  - `STEP_PROGRESS` whenever the task did work.
  - `output(port)`: a safe view of a full slot, for the native host and tests, where the Wasm
    host uses `output_ptr`.
    `run_native`'s sink drain and edge copies read through it, so only the input side of an
    edge copy is still `unsafe`.
- **Planner (`query_dispatch.rs`):** on `"host":"v2"`, every node's program is
  `v2_scan_program`, and scans are always sized for scanner v2. (2026-12-09: every job's.)
  - `task::sent_rows` says whether the task can send a program's output yet; the planner asks
    before encoding, so an aggregate, export or range sort fails planning with
    `V2Refusal::ScanTask`, never runs on the engine's host instead.
  - `V2Refusal::ScanTaskNotBuilt` became `ScanProgram(..)` and `ScanTask(..)`.
- **Tests (`wcol/tests/runtime/job_plan.rs`):**
  - `a_v2_row_job_gives_the_engine_hosts_rows`: four row queries (all rows, a filter, top-k
    with offset, a limit) at 1 and 3 nodes. Scan tasks run in a `StreamPoolSession` that
    answers every read and claim; the root runs as before. Rows equal the engine host's.
  - `run_native_runs_v2_row_jobs_to_the_engine_hosts_rows`, after merging `run_native`
    (`ce3cd5a`): four row queries at 1 and 3 nodes, in all 21 of `run_native`'s orders, give
    the engine host's rows, in the same order when ordered. Unordered answers stay under the
    1000-row cap, which may keep any of their rows.
  - `a_v2_aggregate_job_is_refused_at_planning`.
  - The test helper `job` now passes the body as the hints, as `plan_job_wire` does; it
    passed `"{}"` before, which would have run a v2 test on the engine host.
- **Breaks:** 4, all caught: an offered read overwritten before it is taken; the last
  part-filled slot not published; v2 dispatch sending node fragment programs; a v2 aggregate
  falling back to the engine. After the merge, 3 more: an edge copying from its slot's start
  each piece and a scan read completed with half its bytes, both caught; `output` showing a
  slot not yet full, missed and unobservable today, since every driver publishes its slots
  before `step` returns. The guard stays so `output` agrees with `output_len`.
- **Not yet:** aggregates (step 4, after the combiner's frame cap and the finaliser driver).

## Q23 read late on the v2 host, 2026-12-06

The last piece of step 5. Q23 prints all 105 columns of ten rows; scanner v2 cannot hold
every column at once, so it picks rows from `URL` and `EventTime`, then reads the rest back.

- **Found:** the v2 host did not read Q23 late. The late-or-not decision, the read-back's
  batch size and scan sizing each read `parquet_scanner`, which `"host":"v2"` left at the
  engine's. Only the sizing knew the v2 host has no other scanner. So the v2 host planned Q23
  in one pass, which scanner v2 cannot hold.
- **Fixed with one source:** `PhysicalPlannerConfig::scanner()` is scanner v2 on the v2 host,
  else `parquet_scanner`. All three read it. `"host":"v2"` with `"scanner":"engine"` fails
  planning: a job never gets a scanner other than the one it names.
- **`plan_job_late_read(&PlanRequest, picked)`:** the read-back's plan from typed input, as
  `plan_job` is the pick graph's; `plan_late_read_wire` parses and calls it. `PlanRequest` is
  public for it. (Since subqueries, `plan_next(&PlanRequest, steps)` plans every graph after
  a job's first, the read-back among them, through `wcol_plan_job`.) Tests reach the read-back through the same config the Workers' wire does.
- **Test (`q23_reads_its_rows_late_on_the_v2_host`):** Q23 on `hits_subset_500k` at 4 nodes
  and 32,768-row batches, on the v2 host. The pick graph and the read-back both run scan
  tasks; every read-back scan reads `READ_BACK_BATCH_ROWS`. Its rows equal the engine host's
  one-pass rows, through `run_graph` and through `run_native` in tier order and one seed.
  About 13 s in a debug build.
- **Breaks:** 6, all caught: the scanner ignoring the host; the late decision, the read-back
  batches or the sizing keyed on `parquet_scanner`; a conflicting `"scanner"` hint taken;
  the read-back planned without the job's hints.

## Step 3 as built, 2026-12-06

- **`RowSink` in `task.rs`:** where `Rows` go. `RowOutput` holds the projection, the top-k and
  one sink, and the task reaches the sink through four calls: `push`, `end`, `pending_port`
  and `write`.
  - `Coordinator`: row frames on port 0, as before.
  - `Ranges`: one `RowBatchWcsEgress` per range, fed by `split_owned_batch`, with frames
    tagged by range. A range no row reaches sends nothing, not even its end, as the old
    host's fan-out does.
  - `Parquet`: `ParquetEncode`, or `PartitionedParquetEncode` with `partitionBy`. After each
    batch the encoder's bytes move to the sink, then to port 0, so the task holds one
    batch's bytes, not the file's. A 0-row node writes the same empty file as the old host.
- **The encoders are driven directly,** never through `Operator`: `ParquetEncode`'s
  `push_rows`, `finish_file` and `take_output` are public, and `PartitionedParquetEncode` has
  the same three (`push_rows`, `finish`, `take_output`). Its `Operator` wrapper calls them.
  Nothing held shares state through `Rc` or `RefCell`, and nothing is `Box<dyn Operator>`.
- **`sink_columns`** moved from `colocated_plan.rs` to `formats/parquet`, so both hosts build
  the sink schema with one function.
- **`ScanTask::ports()`**, and `open_graph` refuses a pool with fewer output ports than the
  task writes, as it does for hash fan-out.
- **`sent_rows`** now refuses only partial states, so the planner sends every row job to
  the v2 host.
- **Tests:**
  - `v2_exports_write_the_engine_hosts_files`: a whole-table export, a filtered one and a
    `partitionBy` export at 1 and 3 nodes, and two ordered exports on 1 node. Through
    `run_native` in tier order the bytes equal the engine host's; in all 21 orders the rows
    do.
  - `v2_range_scans_send_the_engine_hosts_rows`: at 3 nodes, three ordered exports' v2
    scans and the engine's scans, each in a stream pool with a port per range. Every port's
    bytes are equal, including a range no row reaches. A pool short of a port is refused.
  - `parquet_bytes_wait_on_the_port_as_rows_arrive` (unit): one file and partitioned files
    have bytes waiting on port 0 after a batch, before the end.
  - `row_outputs_write_their_ports` (unit).
- **Breaks:** 8, all caught after two test changes: per-port byte equality for ranges (an end
  sent to an empty range, and frames tagged with the wrong range, were missed while the test
  compared rows), and the unit test for bytes held to the end.
- **Fixed: range sorts with more than one scan did not run, on either host.**
  `build_range_sort_graph` encoded each range worker with one producer but gave it an edge per
  scan. The engine opens one WCS port per declared producer. `run_native` attaches one port
  per edge, and the Workers host runs range workers as reducer DOs with one port per scan
  (`inputs: expectedScans`), so the second scan's stream failed with "invalid WCS input port
  1". Range workers now declare `scan_count` producers, one port per scan, so each scan's
  stream stays its own. Range sorts at 2 and 3 scans now run through `run_native`, and their
  files match the engine host's byte for byte.
- **The Workers host finds range-sort writers by shape too.** `partitionParquetWriterTasks`
  (`src/runtime/coordinator/parquet-shard-graph.ts`) required a producer count of 1, so with
  `scan_count` producers a range sort would have fallen to the finaliser path. It now takes
  coordinator or finaliser tasks that receive hash partitions and send nothing on, and
  `rangeSortParquetExport` requires a Parquet root. `programProducerCount` had no other use
  and is gone. Not run end to end on the Workers host: its unit test covers detection, with 2
  scans, a writer that sends on, and a root of rows.
- **Shard writers are picked by graph shape.** `parquet_export_shard_task_ids` used to
  require a producer count of 1, which a range worker no longer has. It now takes every
  coordinator or finaliser task that writes Parquet and sends nothing on, the same rule
  `run_native` uses to find sinks. So a range sort's single-file export is concatenated from
  its range workers in task order. A gather finds one shard, its root, so it needs no
  concat; a hash reducer is never counted, because it sends on.
- **Found, not fixed: single-file hash exports are not concatenated.** A hash export's
  writers are its shard export tasks (`OP_SHARD_EXPORT`). The step decoder does not read that
  opcode, so the rule finds none and the job has no concat finaliser. That was already true
  under the old rule. Counting them is not enough: the Workers host runs the shard export
  inside the reducer DO and tags the uploaded part with the reducer's task id
  (`cloudflare/src/node/reducer.ts`). A concat over the shard export task ids would fail with
  "missing durable shard". Fixing it means tagging parts with the task that wrote them. That
  is a Workers-host change, so it is left for a decision. The shard test pins today's result
  (no shards, no finaliser).

## Step 4 as built, 2026-12-06

- **`Combine` is `scan_task/combine.rs`.** `CombineOutput` holds v2's `Combiner` and scratch
  for one build of one-row partials, all allocated at open.
  - **One-row partials** are the engine's per-row rules: COUNT(*) counts every row; the other
    aggregates skip a NULL input; COUNT and COUNT(DISTINCT) count a present value, the
    distinct value being the key's last part, a NULL value a key part of its own; SUM, AVG,
    MIN and MAX take the value plus the aggregate's offset (`SUM(c + 3)`); approx distinct
    sketches a number with `sketch::of_value`, a float by its order key (`float_key`). Values
    are read from every `WcolColumn` shape, dictionary ids included.
  - **Text COUNT(DISTINCT) with no GROUP BY** keys the value by the engine's `text_hash`, as
    the schema (`hashes_text_distinct`) says. `text_hash` and `float_key` are now in
    `for_v2::query`.
  - **A build** takes the kept rows from a row on until its rows or key bytes are full
    (`batch_rows` rows, and string bytes of the longest key a frame holds plus 64 KiB). A key
    longer than a frame holds is an error, as the combiner's `KeyTooLong` would be.
- **A full combiner mid-batch (the user's choice 1, the batch lent again).** `group_ids` or
  `update` taking fewer than the batch's rows records the batch row to go on from, and flushes.
  Once its frames have gone, the task takes the same batch again with
  `ParquetScanV2::lent`, which rebuilds the views over `Scanner::lent` without advancing row
  ids or dictionaries, re-runs the filter, and goes on from that row. Nothing is copied.
  Passed rows are counted once, on the batch's first take.
  - **`Scanner::lent`** (`wcol-parquet/src/lib.rs`, signed off again by the user
    2026-12-06): the batch the last step lent, until the next step; `None` after a step that lent
    none, or a failed scan. `step` and `lent` build the `Batch` with one function. The sim's
    host takes half its batches through `lent`, after filling a read's buffer early, and
    checks `lent` is `Some` exactly when the step lent a batch, and `None` once the scan
    fails. Three breaks are caught: a row short, lent after a failure, lent while filling.
- **Frames go straight from the combiner into the port's slot.** A frame is at most the slot,
  capped at `MAX_FRAME` (`frame_bytes = min(slot, MAX_FRAME)`). `write` stages a frame only
  into room for a whole one, and returns 0 otherwise; the pool's driver then publishes the
  slot and waits, as it does for reducer v2's output. A 0 into an empty slot is still an
  error. `ScanTask::open` takes the slot size: the pool's output slot, `port_bytes(OUTPUT_SLOTS,
  outputs)`.
- **Every port's stream ends with an End frame** once the last flush has gone, in port order.
  Reducer v2 needs one on a stream that had bytes (`MissingEnd`). Ports that had no frames
  are ended too, rather than tracking which had bytes: simpler, but on Workers it opens a
  stream per scan and partition that could have stayed absent.
- **Routing:** by the group's key when there is a GROUP BY, so each reducer holds whole
  groups and a pair goes with its group (what a stream finaliser or a shard export needs);
  by the whole key otherwise, so a lone COUNT(DISTINCT) spreads its values. (2026-12-11:
  `Combine.route` carries it, set by the planner from the hash exchange's keys. A grouped
  COUNT(DISTINCT) partitioned on (group, value), Q8 to Q11, routes each pair by the whole pair,
  so one large group's values spread over the reducers and the finaliser adds their counts;
  one partitioned on the group alone, Q13 or a shard export, routes it by its group.)
- **The planner.** `v2_scan_program` sizes the combiner at the engine combiner's budget
  (`COMBINER_FLUSH_BYTES`, 4 MiB) and asks `scan_task::task::check`, which builds the
  combiner's config on the slots the host will give (`port_bytes(OUTPUT_SLOTS, partitions)`),
  so a schema, budget or slot the task cannot run fails planning. `sent_rows` and
  `ScanTaskError::NotBuilt` are gone; a combine that cannot open is
  `ScanTaskError::Combine(Unsupported)`.
- **Tests:**
  - `clickbench_aggregates_on_the_v2_host_are_the_engine_hosts`: every query in
    `scripts/clickbench-queries.tsv` whose v2 scans combine, 46 of them (Q1–Q5, Q7–Q16, Q20,
    Q29–Q33, Q36–Q38, Q40, Q41, D1–D5, A1–A4, S1–S11), on the 500k hits subset at 2 nodes
    through `run_native`: the v2 host's rows are the engine host's, numbers within a relative
    1e-9 (float sums add in another order). None is refused. 9 s in release.
  - `run_native_runs_v2_aggregate_jobs_to_the_engine_hosts_rows`: on the NULL fixture, 7
    queries (NULL keys and inputs, offsets, pairs, approx distinct, filters, a ranked limit)
    at 1 and 3 nodes, with and without `hashReducers: 2`, in all 21 orders.
  - Unit (`combine/tests.rs`): values in every column shape; each aggregate's one-row state,
    NULLs and offsets included; text hashed only when the schema says; routing; frame caps
    and a slot too small refused; a build stopping when full and resuming; a key too long;
    and a combiner of a few groups flushing mid-batch, whose frames, decoded, hold every kept
    row once, each group on one partition, the passed rows adding up, then an End frame per
    port.
  - `a_combine_writes_a_port_per_partition_and_needs_a_slot_a_group_fits` (task) and
    `a_v2_aggregate_jobs_scans_combine_in_the_engine_combiners_budget` (planner) replace the
    refusal tests.
- **Breaks:** 13, all caught, with no test changes after the first run (three were rewritten so they
  compile under `deny(unused)`): an offset dropped; a NULL counted; the rest of a batch taken
  a row late, or dropped; passed rows counted on every take (unit only: no query's rows read
  them); text distinct not hashed; a float sketched by its value; no End frames; a frame
  written into a slot too short for it; the filter's selection ignored; the pool's driver
  failing on a part-full slot (end to end only); a re-lent batch a row short (end to end
  only); float states without their offset (unit only: no ClickBench query has one).
- **Not done:**
  - **`step` still allocates after open:** the views `Vec` each batch, the filter's
    selection mask, and the engine's dictionary copies per row group (all from step 2). The
    combine path itself allocates nothing after open. No allocation test was added.
  - **The step's measurement** (scan time and bytes on Q14, Q16, Q30–Q33 and S10 against the
    old host) waits for AC power: the machine was on battery in Low Power Mode.
  - **Workers:** untested there (deferred). `scan_task::check` assumes the Workers slot rule.

## Where scan time goes, and the keyless fold (2026-12-06)

- **The split.** `ScanTask::timings` (`scan_task/timings.rs`) counts nanoseconds in the
  source (decode), the filter, build, the combiner's merge, and write. The counters are
  native only (0 on wasm32). `rust/wcol/examples/scan_split.rs` runs each v2 scan of a
  ClickBench query alone, its reads answered from memory, and prints the split. On the 2m
  hits subset at 1 node (battery, so orientation only), in ms:

  | query | total | source | build | merge | what |
  |---|---|---|---|---|---|
  | Q29 | 1,815 → 10.9 | 4.6 | 1,143 → 4.5 | 666 → 0.7 | 90 offset SUMs, keyless |
  | Q2 | 83 → 15 | 6–7 | 44 → 7.4 | 32 → 0.1 | keyless |
  | Q3 | 50 → 12 | 7.5 | 22 → 3.5 | 20 → 0 | keyless |
  | Q9 | 156 | 20 | 78 | 48 | grouped, COUNT(DISTINCT) |
  | Q16 | 109 | 30 | 41 | 27 | grouped |
  | Q33 | 310 | 168 | 46 | 58 | grouped by URL |
  | A2–A4 | 151–269 | 13–19 | 33–70 | 103–199 | grouped approx distinct |
  | S1, S9, Q20 | 232–385 | 170–354 | ≤ 30 | ≤ 24 | decode-bound |

- **The keyless fold (`scan_task/combine/fold.rs`).** With no GROUP BY and no
  COUNT(DISTINCT), every kept row is in the one group. So a build folds the batch's kept
  rows into one partial instead of one per row, and the combiner merges one partial per
  batch.
  - Each distinct input is folded once, in a loop over its column. A fold is a present
    count, or for integers a count, sum, least and greatest; a float's fold is the same of
    each value plus its offset. Each aggregate's state is derived from its input's fold.
  - Integer offsets are derived exactly: `SUM(c + k)` is `Σc + k·n` and `MIN(c + k)` is
    `MIN(c) + k`. So Q29 reads its column once.
  - A float's offset is added per value, as a row's partial adds it. Its sum is added in row
    order, starting from the first value as the combiner does, and its least and greatest go
    by `float_key`. That matches the per-row rounding within a build only: across builds a
    build's sum joins the group's as one value, another valid order (ClickBench has no float
    SUM).
  - An empty state's words stay zero. Approx distinct keeps a partial per row (`Fold::of` is
    `None`): a sketch folds no cheaper than the combiner merges it.
  - `key_to_f64` is now in `for_v2::query`. The fold is boxed in `CombineOutput`, which
    keeps the task's `Output` variants within clippy's size rule. A fold's build scratch is
    one row.
- **Equality.** `clickbench_aggregates_on_the_v2_host_are_the_engine_hosts` now runs at 1, 2
  and 4 nodes. `same_answer` compares integers exactly and floats within 1e-9.
  - DuckDB (the review session's check): all 33 queries match at 1, 2 and 4 scans, on the
    500k and 2m subsets.
  - All 46 queries equal the engine host at every node count. A one-off run with zero float
    tolerance also passed: every number was bit-exact, AVG included.
  - The NULL fixture test gains a keyless query with COUNT(c), SUM with three offsets,
    MIN/MAX with offsets and AVG with an offset.
  - Unit tests check that a fold's partial is, word for word, the per-row partials merged
    by `agg::merge_row`, over whole, filtered, partial and all-NULL ranges. They also check
    that a filter keeping no rows adds nothing, and that only a keyless combine without
    sketches folds.
- **Breaks:** 8, all caught by the unit tests:
  - a SUM offset not multiplied by n (also caught end to end: Q29 at 1, 2 and 4 nodes, and
    the fixture);
  - a MIN offset dropped;
  - COUNT(*) ignoring the filter;
  - float offsets sharing one fold;
  - a keyed combine folding;
  - resuming from the batch start;
  - NULLs folded;
  - empty states written.
- **Grouped queries, proposed then (items 1–3).** The user approved items 1 and 3; item 2,
  sketch inserts in `wcol-reducer-v2::sketch`, waits for the reducer's option A, which is
  changing `sketch.rs`. Items 1 and 3 are below.

## Grouped builds column by column; decode measured (2026-12-06)

- **What build spent its time on.** `sample` on a symbolized `scan_split` (2m subset, Q16
  and D4) put build's time in four places, each paid per row and per aggregate: `value`,
  `state`, `agg::write`, and a zero-fill of each aggregate's words. `put_key` was the rest.
  Merge was `merge_row` and `upsert`.
- **The build now goes column by column (`combine.rs`).** `keys` takes rows one at a time,
  because each key decides whether its row fits by rows and key bytes. Then `states` fills
  one aggregate's states across all the built rows in a single loop. The words are zeroed
  once per build, so a frame's bytes depend only on its states.
  - The row build is gone. The fold (keyless) and this build are the two cases, and approx
    distinct still gets a partial per row in this one.
  - Before deleting the row build, a temporary differential test compared the two over
    grouped, pair and keyless-distinct schemas with sketches, NULLs, offsets and filters,
    across several builds of a batch. They had the same rows, keys, states and sketch bytes.
  - Matching each column's shape once per aggregate, for integer and dictionary columns,
    gained nothing beyond the noise, so every shape still reads through `value`.
  - Build drops about 10–30%. Q9 129 → 88–104 ms, D4 123–135 → 90–96, Q32 99–102 →
    75–87, A3 106–144 → 74–89. That's the 2m subset at 1 node, on AC power with Low Power
    Mode off, but the machine was busy (load about 6), so read these as relative.
  - What remains of build is mostly `put_key`, the reducer's row-at-a-time key encoder.
    (Since gone from the scan: keys are written a key part at a time,
    `combine::build::write_keys`, 2026-12-15.)
- **Equality.** All 46 equal the engine host at 1, 2 and 4 nodes, and a zero-tolerance run
  is bit-exact. Grouped partials are still one per row, so float sums merge in the same
  order as before.
- **Breaks:** 6. Five are caught by the unit tests: states read by build index instead of
  batch row, the offset ignored, the sketch slot not set, sketch bytes not advanced, and
  COUNT(*) read as a column's count. The sixth, words not zeroed, passes every test. That
  is by design: `agg::slot` and `read` ignore an empty state's other words. The fill stays
  only so frames are deterministic.
- **Decode (item 3), measured and not changed.** Decode-bound scans (S1, S9, Q33) spend
  80–85% of their samples in Snappy decompression: `codec.rs`'s element loop, plus one
  `memmove` call per element (`copy_from_slice` for literals, `copy_within` in
  `copy_back`). The crate's `codecs` example on the 2m subset (869 MiB raw, on AC power):
  v2 decodes at 0.86 GB/s, the engine's `inflate_page_body` at 0.83. So this is not a v2
  regression.
  - S1's `COUNT(URL)` cannot skip decompression: v1 pages compress the definition levels
    together with the values.
- **The Snappy fast path (approved after item 1; `codec.rs` awaits the user's file
  sign-off).**
  - Literals of up to 64 bytes, and copies from at least 16 bytes back, are moved in whole
    16-byte pieces (`PIECE`). That is a fixed-size copy the compiler inlines, where before
    there was one `memmove` call per element.
  - This applies only where every piece fits: in the piece's input for a literal, and before
    the page's end for both.
  - A piece may write past its element, into bytes no element has written yet. Later
    elements write those bytes, and nothing reads a page before it is whole.
  - Copies from closer back than 16 bytes, longer literals, and tails keep the general path.
    It is safe Rust: a copy is a `split_at_mut` of written bytes and the rest, so an overlap
    cannot be expressed.
  - **Tests:** every scanner suite passes in both builds (215 tests: codec_check, page_check,
    the oracle, no_alloc, sim). A new unit test checks that pieces never run past a page, at
    every page length up to 40.
  - **Breaks:** 9, all caught, eight before the new test:
    - each room check off by one (copy, literal input, literal page);
    - a copy overlapping its piece;
    - a copy a byte too early or too late;
    - one piece only, for a copy or for a literal;
    - a literal read from its tag.

    The literal page-room off-by-one passed every suite until the new test: valid pages
    rarely leave more input than output at their end.
  - **Measured on AC power, Low Power Mode off, load about 5, alternating.** The `codecs`
    example on the 2m subset goes from 0.99–1.00 GB/s to 1.65; the engine is at 0.97–0.99.
    `scan_split` source time, 1 node, in ms: S1 222–228 → 123–127, S9 461–467 → 279–280,
    Q20 222–226 → 125–127, Q33 221–230 → 127–129. Q20's LIKE filter is 106–110 ms of what
    remains.
  - `rust/wcol-parquet/docs/large-pages.md`'s streaming plan, a 64 KiB history window, would need the piece's
    overrun to stay within its window.
  - **`snap` was measured and not taken.**
    - The review session's harness ran `snap` 1.1.2's raw decoder on the same pages, at load
      about 4.7, with byte-identical output. It ran about 1.4× faster than the fast path:
      2.12–2.13 GB/s against 1.49–1.53 on the 2m subset, and 2.73 against 1.98 on 500k.
    - But it decodes only a page whose stored bytes arrive in one read. Temporary counters,
      now removed, measured how often that happens at the scan's 2 MiB reads. On the 2m
      subset, 96% of Snappy pages arrive whole but only 36% of their stored bytes do, and
      only 13–17% of the decode-bound queries' bytes (URL's and Title's pages average about
      3 MiB compressed).
    - The fast path works on any pieces.
- **Candidate, not started: a smaller open.** With the fold, Q2, Q3 and Q29 at one scan
  have no reducers, and the scan task's own open is 1.7–2.0 ms of 12–18 ms (peak about 42
  MiB): its buffers are zero-filled at open. Opening small and growing on use, as in the
  reducer's option A, would cut that. Ask before starting.

## Runs of equal keys fold into one partial (2026-12-06)

- **Why.** Q4 and Q15 group 2,001,312 rows by `UserID` into 280,076 groups, but in file order
  the rows fall into 282,679 runs of equal `UserID`. Every row still became a partial: a
  `put_key`, an `upsert` and a `merge_row` each, about 7 per group.
- **What changed (`combine.rs`, `combine/fold.rs`).** `Partials::of` chooses how a build
  makes partials. `Runs` is every combine without sketches; `Rows`, a partial per row, is
  left only for approx distinct.
  - `keys` compares each kept row's key values with the last row's. An equal row joins the
    last partial, whose run (`Built::from` to `Built::ends`) is the kept rows between, and it
    needs no room. A new key needs room as before.
  - Equal values make equal keys: `put_key` writes -0.0 as 0.0, and equal text hashes
    equally. A NaN equals nothing, so it starts a partial, which the combiner then merges.
  - `fold::states` folds each run, as the keyless fold folded a build. Each input is folded
    once per run and gives the states of the aggregates it feeds, whose spans are found at
    open. With no key, a build's kept rows are one run, and `keys` stops at its first kept
    row.
  - A build whose runs are each one row takes its states a row at a time instead: the same
    states, cheaper than folding runs of one. Unique keys such as Q32's `WatchID` went 162 →
    190 ms before this.
  - An empty state's words now stay zero in the per-row path too, as they do in a fold. So
    the two paths write the same words.
  - A run's float SUM joins its group as one value: the reordering the keyless fold already
    made. ClickBench has no float SUM.
  - The task's outputs are now both boxed, and the fold inside a combine is not. Its run ends
    took `Combine` past clippy's `large_enum_variant` limit beside `Rows` in the workspace
    build, and boxing `Combine` alone left `Rows` past it the other way.
- **Measured** on AC power, Low Power Mode off, load about 2.5–3: `scan_split`, 2m subset,
  1 scan, fastest of 3, two rounds alternating with `f305249`. In ms:

  | query | total | build | merge |
  |---|---|---|---|
  | Q4 | 59.9 → 29.9 | 27.4 → 15.9 | 23.4 → 4.9 |
  | Q15 | 57.0 → 25.8 | 23.8 → 11.6 | 23.8 → 5.0 |
  | Q9 | 127.5 → 67.3 | 59.2 → 37.5 | 46.8 → 8.7 |
  | Q8 | 74.7 → 40.3 | 36.3 → 21.6 | 24.8 → 5.2 |
  | Q5 | 75.0 → 41.7 | 41.2 → 23.1 | 19.7 → 4.7 |
  | Q16 | 90.7 → 60.7 | 38.2 → 25.4 | 26.7 → 9.8 |
  | D1 | 57.7 → 19.4 | 28.4 → 11.1 | 21.0 → 0.0 |
  | D5 | 85.4 → 47.5 | 50.2 → 29.4 | 21.1 → 4.1 |
  | Q32 | 161.6 → 167.3 | 50.1 → 53.4 | 49.1 → 50.9 |
  | A1 | 64.5 → 66.9 | 18.3 → 21.2 | 41.0 → 40.5 |

  Every query's scans together: 3,657 → 3,310. The rest are within about ±3%. Unique keys
  pay the key comparison; Q30 and A1, whose builds hold some short runs, pay folding them.
- **Tests.** New unit tests check:
  - exact run boundaries: NULL equals NULL, -0.0 equals 0.0, a NaN equals nothing, a run
    spans dropped rows, a row joining needs no room, and a run of single rows takes per-row
    states;
  - that on 2,000 rows with two key parts and every folded aggregate, the runs merge, group
    by group and word for word, to what the per-row partials merge to, whole and filtered;
  - the full-combiner flush test, now with keys in runs of two, folded and with a sketch.
- **Breaks:** 10, all caught by the unit tests:
  - comparing only the first key part;
  - a joining row not extending its run;
  - room checked before a row joins its run;
  - the last key not kept;
  - COUNT(*) counting dropped rows;
  - inputs folding dropped rows;
  - builds with runs taking per-row states;
  - runs of two taking per-row states;
  - per-row empty states written;
  - a run starting at its last row.

## Direct aggregation step 1, the scan's half (2026-12-07)

The reducer's half (`46f6fd2`) gave `Combiner` `group_ids` and `update`. The scan now keys
its rows and updates their groups from the batch's columns, with no partial per row or run.

- **Why.** A build was 760 ms of the 2m subset's scans: keys 488.5, folding runs 136.1,
  per-row states 78.5, zeroing 5.8. Its partials were merged again into the table (698 ms).
  The states and the fold are gone, and the merge becomes updates in place.
- **What changed (`combine.rs`; `combine/fold.rs` is deleted).**
  - `Keyed` keys the lent batch a segment at a time. Each distinct key is written once; each
    kept row points at its key (`refs`), a dropped row at none. A row whose values equal the
    kept row's before it points at the same key, as runs did: NULL equals NULL, -0.0 is 0.0,
    a NaN equals nothing. A segment ends when its key bytes are full, sized as the build
    was. A batch is about 1,024 rows, so a segment is usually the whole batch.
  - `Combiner::group_ids` gives the segment's keys their groups, once per key. Then
    `Combiner::update` applies every aggregate's input over the segment's rows, once per
    segment: `input` maps a column to `agg::Input` (COUNT reads presence, the others numbers,
    a dictionary's by id; text is refused). Dropped rows go as `NO_GROUP`.
  - **Dictionary slots.** With one dictionary column as the key, an entry is keyed once a
    segment, and once its key has a group, its later rows take that group with no key
    written (`GIVEN`), in later batches too, until a flush or another dictionary. A
    dictionary is told by its row group, column and entries' address: each row group's
    dictionary is a new `Arc`, as the engine's kernels expect. The slots are the one buffer
    not sized at open: they grow to the largest dictionary keyed.
  - **A full table** no longer rebuilds anything. `group_ids` gives as many keys as fit,
    `update` takes the rows before the first whose key has no group, then the combiner
    flushes. A sketch arena filling mid-update does the same. The task resumes from that row
    once the frames have gone (`CombineOutput::resume`), keying the rest again: groups die
    with a flush. The selection is copied at `take` (`Keyed::kept`), so the task no longer
    runs the filter again.
  - `build` time is now keying rows; `merge` is group ids and updates.
  - **Kept rows by their bits.** Keying and giving rows their groups walk the selection's
    set bits (`KeptRows`), so they cost what the kept rows do. A segment's dropped rows take
    `NO_GROUP` in one fill. Skipping whole dropped words would not do: Q12–Q14's filter
    drops about 87% of rows, scattered, so a 32-row word is all dropped about 1% of the
    time.
  - Measured on top of `c51932a9` (AC power, Low Power Mode off, load 2.7–3.5; two rounds
    alternating with `04c1096` and `c51932a9`): every query's scans 3,501 → 3,460 ms. The
    groups pass on Q12–Q14, S7, Q30 and Q31 went from about 2 ms to 0.4, and those queries
    are now below `04c1096` (Q12 30.5 → 29.8, Q13 36.9 → 35.8, S7 35.2 → 34.4). The
    keyless filtered queries (S3–S6, Q1, Q7, Q10, Q11, Q20) each got about 2 ms faster. Queries
    that keep every row pay about 1 ms more keying the bits (Q4 27.2 → 28.3, Q32 130.3 →
    133.5).
  - Of merge's 1,146 ms over every query, the combiner's `update` is 948, `group_ids` 187,
    the groups pass 42 and `inputs` 5 (scratch timers).
  - **No key.** With no key parts every kept row is in one group, so nothing is keyed but
    the empty key, once a segment if a row is kept, and `one_group` gives each row the
    group or `NO_GROUP` from its selection bit in one pass. Keying and the groups pass had
    cost 2.4 and 1.8 ms per 2M rows on Q2, Q3 and Q29, walking rows that all had key 0.
    (Not yet measured.)
- **Measured** on AC power, Low Power Mode off, load 1.8–2.0: `scan_split`, 2m subset, 1
  scan, fastest of 3, two rounds alternating with `04c1096` built the same way. Every
  query's scans: 3,270 → 3,493 ms. Build 736 → 464, merge 673 → 1,171. In ms:

  | query | total | build | merge |
  |---|---|---|---|
  | A3 | 183.8 → 139.2 | 48.1 → 8.6 | 121.4 → 116.1 |
  | A2 | 144.6 → 116.0 | 31.9 → 8.6 | 103.4 → 97.8 |
  | A1 | 67.6 → 44.0 | 21.2 → 2.1 | 41.3 → 36.7 |
  | D4 | 86.6 → 62.0 | 56.0 → 26.0 | 11.2 → 16.5 |
  | Q32 | 138.8 → 129.0 | 50.4 → 31.9 | 25.7 → 35.9 |
  | Q9 | 61.4 → 57.6 | 36.4 → 15.2 | 4.0 → 21.5 |
  | Q12 | 30.7 → 32.9 | 7.0 → 6.0 | 3.8 → 7.0 |
  | S7 | 35.2 → 37.7 | 8.4 → 7.4 | 3.8 → 7.3 |
  | Q15 | 23.8 → 27.2 | 11.4 → 9.9 | 3.0 → 8.0 |
  | Q2 | 12.8 → 18.6 | 7.2 → 2.1 | 0.0 → 11.0 |
  | Q29 | 8.8 → 366.1 | 4.1 → 2.1 | 0.7 → 359.7 |

  - **Where merge goes** (scratch timers): the combiner's `update` is most of it, a
    read-modify-write of a group's state per row per aggregate. Q29's 90 SUMs of one column
    take 359 ms there, where the keyless fold summed the column once. Keyless queries went
    from no merge to 1.7–11 ms. Over every scanned row, the groups pass takes about 1–2 ms
    a query and the kernels walk dropped rows too, which is what Q12–Q14 and S7 add.
  - `group_ids` is about 3.5 ms on Q12–Q14 and S7, as the old merge was: keys looked up
    are close to distinct keys. Q12 looks up 130k keys for 201k kept rows: SearchPhrase is
    mostly unique within a row group, and the slots give 26k rows their group. Q13, Q14
    and S7 have two key parts, so no slots. On a dictionary key with repeats the slots
    work: D1 gives 1,765k of 1,781k kept rows their group, merge 6.2 → 5.3.
- **Tests.** The partial and fold tests are replaced. New unit tests check:
  - each aggregate's `Input` for every column shape, and text refused;
  - keying: refs across dropped rows and after a batch that kept them, runs at one key,
    -0.0 and NaN, one key per dictionary entry a segment, a segment ending when its key
    bytes are full, and a key too long for a frame;
  - a dictionary entry's group going to its later rows and the next batch's, and not past
    a flush or to another dictionary;
  - end to end on 2,000 rows taken twice: every aggregate kind with offsets, keyless and
    keyed by `g`, plain and dictionary columns, with and without a sketch, in a table that
    holds every group and one that fills mid-batch. The frames, merged across flushes,
    equal the states computed row by row; each group goes to one partition and the passed
    rows add up;
  - a sketch arena filling before the table: every row once.
- **Breaks:** 14. 13 are caught by the unit tests:
  - resume counting a row twice;
  - resume skipping a row;
  - an entry's key from an earlier segment;
  - an entry's group kept across a flush;
  - an entry's group kept across dictionaries;
  - a NULL dictionary row keyed as its id's entry;
  - COUNT ignoring NULL presence;
  - a dropped row keeping a stale key;
  - a key the combiner did not give used;
  - a run of a given entry taking no group;
  - a run compared across dropped rows;
  - a full sketch arena ignored;
  - the selection not kept.

  The 14th changes nothing: an entry's group set for a key the combiner did not give is
  never read, since that key stops the update and the flush clears every entry's group.

## The update takes runs and the selection's bits (2026-12-20)

`Combiner::update` now takes the segment's runs (`agg::Runs`: each key's group and head row) and
the selection's bits, rather than a group id a row. The scan had the runs already (`heads`,
`ids`); writing each kept row's group and finding the runs again from them was most of a
COUNT(*)'s update. `Keyed::groups`, `groups_of` and `one_group` are gone, and so is a `u32` a
batch row of keying memory; a keyless batch is one run from its first kept row.

- The runs go 256 at a time. A chunk whose rows are all kept, as an unfiltered scan's are,
  drops its bits: its runs are counted by their lengths and read in order. Otherwise a run's
  COUNT(*) is a popcount of its kept bits, and an input only COUNTs read adds each run's count
  to theirs in one pass, with no fold between (`agg::count`).
- In a filtered chunk, a run of sixteen rows or more, all kept, reads them in order. Others
  walk their set bits (`agg::KeptRows`, which keying also walks), so they cost their kept rows:
  counting the bits of each run of a row or two cost more than walking them (Q32 +1.5% on the
  500k gate case, arm64 cachegrind), and more again on baseline x86-64, which has no popcount
  instruction.
- Held states and float folds walk each run's kept rows. A full arena still stops at a row, now
  within a run: the rows before it are taken.

## Few groups, short runs (2027-01-02)

TPC-H Q1 puts 29.6 million rows (scale 5) in 4 groups by two flags. Its runs are short: 2.8 rows
on average, half of them one row, about 11,700 in a batch of 32,768. Starting a fold costs more
than adding a row to one, so the folds were a third of the query.

- **Rows listed by group.** `Columns::update` already takes 256 runs at a time. Where their groups
  are all among the first 64, they average 8 rows or fewer, and the aggregates read two inputs or
  more, it first sorts the kept rows by group into a list on its stack (`agg::Listing`). Each group
  is then one run, which the same folds read through `Kept::Listed`, in the order the rows came, so
  float sums keep their bits. 8 rows a run is where listing stopped paying, measured on files of
  runs of 2 to 32 rows; with one input it never paid.
- **Few keys keyed once a batch.** Where every key part has a dictionary and the entries make 4,096
  keys or fewer, the ids number a run's key (`combine/few.rs`), so a segment writes, hashes and
  looks up each key once, not once a run. This maps ids to groups, as the next section asked for.
  It is not the cache of dictionary ids deleted on 2026-12-15 (`46b3a0174`), which cost more to
  probe than a key to write: a number needs no hash, and nothing is kept between segments.
- **No key a row.** Only a forwarded row's key is written (`Keyed::point_at_keys`), since the update
  takes runs.
- **Measured** (Apple M4, 4 threads, medians, builds taking turns): Q1 373 → 201 ms at scale 5 and
  72 → 39 ms at scale 1. The listing alone is 0.79 times as long at scale 5, both 0.54.
  `COUNT(*)` by Q1's keys 97 → 31 ms.

## Dictionary keys: measured and rejected (2026-12-06)

- **What was tried.** First, which key columns the 2m subset dictionary-encodes (footer
  only): MobilePhoneModel, MobilePhone, RegionID, OS, UserAgent, SearchEngineID, EventDate
  and TraficSourceID in all 17 row groups; SearchPhrase in 14 (row groups 11–13 are PLAIN);
  UserID and ClientIP only in the last. URL and WatchID never are, so no dictionary work can
  move Q33. The scanner lends a byte-array batch that starts on an ids page as ids, so
  SearchPhrase and MobilePhoneModel keys reach `combine.rs` as `WcolColumn::DictId`.
  - **(a)** The run test compared a dictionary column's id, as a `Value::Int`, instead of
    looking its entry up. The entry was read only when a row started a new partial.
  - **(b)** A hashed text key (`hashes_text_distinct`, Q5) took each entry's `text_hash`
    from a cache kept per dictionary.
- **Why.** `sample` on Q5 put 17% of its samples in `value` (the per-row entry lookup), 9%
  in SipHash (`text_hash`) and 7.5% in `memcmp` (the run test on text). On Q12 those were
  about 2%: its build is `put_key` and the combiner's hashing.
- **Measured** on AC power, Low Power Mode off, load 2.1–2.8: `scan_split`, 2m subset, 1
  scan, fastest of 3, three rounds alternating with `2520313` built the same way. In ms:
  - (a): Q5 41.2 → 37.3, Q16 59.7 → 56.7, D1 19.6 → 18.0, D5 47.1 → 45.0, Q9 64.5 → 62.6.
    Q4 29.1 → 30.3 and Q15 24.8 → 25.8, A2 145.3 → 148.0. Q10–Q14 within ±1%. Every
    query's scans: 3,303 → 3,300.
  - (b), on top of (a), added nothing measurable (Q5 38.1 → 37.4). Since run collapsing, text
    is hashed once per new run, not once per row. It would also have been memory the scan
    does not size at open.
  - An earlier form of (a) wrapped values in a token enum and called `value` twice for a new
    partial. It cost Q32 7% and Q4 8%.
- **Rejected:** flat overall. It gains on dictionary keys and loses about 1 ms on Q4 and
  Q15, whose keys are not dictionary-encoded. The user said to skip it. The patch is not
  kept in the tree.
- **What would move these queries.** Q10–Q14 spend 49–77% of their scan in source and
  filter. Of what build and merge spend, the key bytes `put_key` copies and the combiner's
  hash and compare are most. Only mapping dictionary ids straight to group slots removes
  those, as the old engine's batch GROUP BY does
  (`rust/wcol-engine/src/ops/query/batch/groups.rs`, an array from id to slot reset when the
  dictionary changes). That needs the combiner in `wcol-reducer-v2` to expose its slots, so
  it belongs with direct aggregation.

## Deferred while the native host comes first (2026-12-06)

The user is focusing on the native host, not Wasm or Workers, until the first v2 benchmark
against DuckDB. Until then, checks are Rust only: fmt, clippy, the scanner's tests in both
builds, the workspace tests and the `run_native` tests. Deferred:

- **The node Wasm budget.** The check fails since step 5 (1,553,055 / 560,520 gzipped at
  `dce3732`, against 1,380,000 / 501,000). No Wasm builds or size measurements until Workers
  is back in scope.
- **The Workers host's TS tests.** This worktree has no `node_modules`, and none will be
  installed. `parquet-shard-graph.ts`'s range-sort writer rule is unit-tested only, not run
  end to end on Workers.
- **Workers slot sizing,** including `port_bytes` slots smaller than a frame (decision 4).
- **Single-file hash exports' concat on Workers,** the "Concatenate single-file hash Parquet
  exports" session's work: part tags, `decode_finalize_steps` reading `OP_SHARD_EXPORT`, and
  the shard test's hash row.

## Scanner v2 review, deferred until after the first v2 benchmark (2026-12-06)

A review of the scanner (`rust/wcol-parquet`) scored it 7.4 of 10. Its one bug, footer-sized string
regions too small for a short column beside a long one, is being fixed now. The rest waits
until the v2 host's first benchmark against DuckDB, unless an item blocks that path or is a
one-line fix. Line numbers are as of the review.

2. `Footer`'s `pub columns` and `pub row_groups` (footer.rs:137-144) bypass the checks in
   `Footer::new`. After a mutation, `chunk()` can index out of range, and the comment at
   `rows()` stops being true. Make them private with accessors. Tests that mutate footers
   (sim.rs:510-517, lib.rs:1126-1127) should build them through `new` instead.
3. `as u32` string offsets (bytes.rs:44-45, page.rs:500) rely on `string_bytes` < 4 GiB, which
   `check` doesn't enforce. Add it to `check`.
4. Rules written more than once. DELTA_BYTE_ARRAY page doubling: column.rs:570-573,
   lib.rs:391-393 and examples/support/mod.rs:90. The physical type to output shape mapping:
   column.rs:269-278, :289-301 and lib.rs:340-345. Make each one function.
6. State: `Scanner`'s fields are flat (lib.rs:253-285).
   - The row-group-major chunk layout is relied on, but never stated or asserted.
   - `Progress::Idle` repeats `row_groups.is_empty()`.
   - The sizing policy and `Malformed` would move to a sizing module, leaving lib.rs to
     coordinate.
7. Errors that lump causes together: `Error::RowGroups` has no fields for four causes, and
   `Problem::Rows` covers three faults.
8. Stale docs, about eight places:
   - scanner.md: the step order; per-column `string_bytes`; `tests/support/batch.rs`; the
     `Strings::`/`Lookup` text; "next queued columns";
   - columns.md:93: a field name and the `Problem` list;
   - the `queued_row_groups` doc;
   - AGENTS.md's claim that `gzip_feature.rs` checks exact gzip decoding;
   - the codec-bounded dictionary sizing (`c1e04ee`), which is undocumented.
9. Coverage gaps:
   - no random corruption of page headers and bodies through `ChunkReader` or `Scanner`;
   - "before anything is allocated" isn't checked with the counting allocator;
   - a failed scan is re-checked for only one later step;
   - a NULL row's id being 0 isn't asserted.

## The resident k-means as a row destination, 2026-12-09

Since 2026-12-20 all of this is behind `wcol-exec`'s `kmeans` feature, which the Wasm builds
turn on and native builds leave off: without it `RowSend::Resident`, `RowSink::Resident`, the
pool's resident hooks (`stream_pool/resident.rs`) and their exports
(`ffi/pool/resident.rs`) are not compiled, a scan program with wire tag 3 is refused, and the
planner refuses `CREATE MODEL`.

`CREATE MODEL` loaded its rows through `GraphHost`'s scan side, which cut-over deletes. Under
the v2 host the model's scans keep their rows instead of sending them:

- **`RowSend::Resident(KMeansConfig)`**, wire tag 3, is set by the planner (`job_plan.rs`'s
  `resident_program`, now `keep_resident` on the typed scan program) on each scan of a row query with no top-k that sent to the coordinator.
  The engine's resident step (`FragmentStep::Resident`), the old host's way of saying the
  same thing, has since been deleted.
- **`RowSink::Resident`** holds the engine's `ResidentExec` (`ops/iterative/resident.rs`),
  which loads each batch's features and computes the moments when the rows end, exactly as
  `GraphHost` drives it. The sink writes no port: `ports()` is 0.
- **The pool's resident hooks** (`is_resident`, `resident_ready`, `resident_command`,
  `resident_response`, and so the FFI and TypeScript) reach a scan's resident as they reach
  `GraphHost`'s. The resident is ready once the scan has finished; each step after that runs
  the command the host queued, one unit of work, so an idle resident parks.
- **Checked:** `resident_graph_retains_rows_and_resumes_through_the_stream_pool` runs the
  model on both hosts and requires the same moments, sample and round partials, byte for byte.

## Computed columns (2026-12-15)

An expression a query selects, groups, aggregates, filters or orders by (`ClientIP - 1`, `1`,
`x % 10`, `DATE_TRUNC('minute', toDateTime(EventTime))`,
`extract(minute FROM toDateTime(EventTime))`, `strlen(URL)`) is a column the scan computes:
`ScanProgram::computed`, a list of `Computed { id, expr: ColumnExpr }`, numbered after the
table's columns and the row id, each read from columns before it. The planner makes one for
each distinct expression (`Columns::resolve` in `sql_parser/plan.rs`) and gives it statistics
from its input's (`ParquetMetadataCatalog::with_computed`), so it estimates groups and picks
exchanges as for any column. Scan wire version 3.

- The row id is one of them (`ColumnExpr::RowId`). The source still fills it, before the
  filter, which may read it: only the source knows where its rows are.
- The others are filled after the filter (`kernels/compute.rs`, `Computing`), a batch at a
  time into buffers opened once, and lent with the batch's columns as ordinary `WcolColumn`
  views. A scan that computes none checks one `is_empty` a batch and lends its batch as before.
- A `WHERE` predicate of a computed column runs after the scan's filter, on the batch with
  the columns it tests (`ScanTask`'s `late` filter, a `BatchFilter` as the first is), which are
  computed for the rows the first filter keeps. The other columns are computed after it, for the
  rows it keeps too (`Computing::staged`), so none fails for a row that `WHERE` drops. A join
  computes its columns the same way: what its residual tests, what its filter does, the rest.
- Arithmetic (`+`, `-`, `*`, `/`, `%`), `CAST` (or `::`) to INTEGER, BIGINT or DOUBLE,
  `FLOOR`, `ROUND(x, places)` of a float (half away from zero of the value it holds, as
  DuckDB's: 42.525, held as a little less, gives 42.52; of an integer it is the integer) and a
  comparison of two numbers as a value (1 or 0) are number columns
  (`kernels/compute/number.rs`): each operand is a column, a table's floats too, a literal
  a constant one, read as a slice of `i64` or `f64` (borrowed, or widened into a buffer the
  column opens with) and computed in one loop chosen outside it. `/` gives a float, as
  DuckDB's does, and so does any arithmetic with one; floats follow IEEE 754, as DuckDB's
  do, an infinity or NaN by zero too, and an integer remainder by zero is NULL. A float
  casts to an integer half to even, as DuckDB casts one. A comparison of two expressions, in
  `WHERE` or a `CASE` branch, is such a column tested for 1. The floor counts each column's
  rows and two operands' widened.
- Two texts compare byte by byte, as DuckDB's VARCHARs do, on the rows the filter keeps
  (`kernels/compute/compare.rs`), so `OriginalURL <> URL` and `TRIM(x) <> x` are columns of
  1 and 0 too. A text ordered with a literal, `x > 'a'`, is one as well, the literal a constant
  column, and skips no row group by its statistics. Two DATEs, TIMESTAMPs or DECIMALs of one
  type compare as the integers they are stored as, and a DATE beside a local TIMESTAMP as its
  midnight.
- Integer arithmetic, casts and a minute's start are checked on the rows the filter keeps,
  so an overflow DuckDB reports fails the scan, and rows the filter drops cannot fail it.
  It is computed at the wider operand's width, a literal's the narrowest that holds it, as
  DuckDB fits a literal to the other operand: an INT32 column plus 1 in INT32, plus 3e9 in
  INT64. The width is the physical one, and a computed integer's is INT64: DuckDB adds to a
  SMALLINT in SMALLINT, and `CAST(x AS INTEGER) * 2` in INTEGER, so past those DuckDB fails
  where the scan answers. A value in a `CASE` branch is computed, and checked, on every kept
  row, not only those the branch takes, so it can fail where DuckDB's lazier `CASE` does
  not.
- On a dictionary column an expression is applied once an entry, keeping the rows' ids; the
  derived entries may repeat, and the combiner groups by value, not by id. The floor counts
  each column's rows and a derived dictionary of at most twice the scanner's dictionary room.
- A rows output (no top-k) keeps its dictionaries past their row group: a derived
  dictionary is shared, as the scanner's are, so its rows keep it too. A row query's
  computed columns are named in its Parquet output by their result names.
- Arithmetic of a DECIMAL column is of the integers it is stored as, the planner keeping each
  result's scale (`sql_parser/plan/scaled.rs`): the kernels are the integers' own, in 64 bits.
- DuckDB computes a DECIMAL, which a number written with a point is, by its digits. Where no
  DECIMAL column is beside one, the scan computes it in a double. `ROUND`, `FLOOR`, `CEIL`, `SIGN`, `%` and a cast to an integer jump at a
  boundary, so of a DECIMAL no double holds, such as `x * 0.35`, they are refused, and the
  refusal says to write `CAST(x AS DOUBLE) * 0.35`, a DOUBLE in both
  (`sql_parser/plan/decimal.rs`). A comparison is not: `x * 0.35 = 1.05` is false here where `x`
  is 3. A step's table holds a float, so its reader is told what DuckDB computes each column as
  (`NumberKind`), and a subquery's value is a literal of its kind.
- `NULLIF(a, b)` and `COALESCE(a, b, ...)` are `CASE`s (`CASE WHEN a <> b THEN a END`,
  `CASE WHEN a IS NOT NULL THEN a ... ELSE z END`); over aggregates they are values the
  finaliser computes, as is `ROUND`.
- Functions that are other expressions are planned as them (`sql_parser/plan/function.rs`, one
  table by name), so they need no kernel: `ABS`, `SIGN`, `GREATEST` and `LEAST` are `CASE`s, in
  which the last two leave NULLs out; `CEIL` is `-FLOOR(-x)`; `IFNULL` is a `COALESCE` and `IF` a
  `CASE`;
  `CONCAT` and `CONCAT_WS` are `||` with a NULL as no text; `LEFT` is a `SUBSTRING`; `RIGHT` and a
  `SUBSTRING` from before the end, `REGEXP_REPLACE`s, up to about 30 characters; `STRPOS`,
  `INSTR` and `POSITION` of a text the query writes, the length before it; `YEAR(x)` and the like
  and `DATE_PART`, `EXTRACT`s; `DATE_DIFF` in days, months, quarters or years, a subtraction, and in shorter
  units the `DATE_SUB` of two `DATE_TRUNC`s. As
  predicates, `CONTAINS`, `STARTS_WITH`, `ENDS_WITH` and `LIKE ... ESCAPE` are patterns.
  `LIKE` of a pattern of each row's own is a column of its truth (`kernels/compute/compare.rs`),
  which the filter tests for 1, or for `NOT LIKE` 0. It matches by the steps a compiled pattern
  does, reading the pattern where it lies, so a row allocates nothing (`wcol-predicate`'s `like`).
  `DATE_SUB`, which counts whole units, is a kernel of its own (`kernels/compute/number.rs`).
- What the query's constants settle is settled as it is planned (`sql_parser/fold.rs`): two
  texts joined, the day a text cast to a DATE is, and a comparison of two literals, which is no
  predicate where it holds and one no row passes where it does not.
- What a grouped query computes over its keys and aggregates is the finaliser's where it can
  be: arithmetic, comparisons, `ROUND`, `NULLIF`, `COALESCE` and casts to DOUBLE of numbers.
  Anything else (a `CASE`, `||`, a text or date function) is a scan's expression over the
  groups: `sql_parser/over_groups.rs` nests the groups in a row query, whose `SELECT`,
  `ORDER BY` and, for such a `HAVING`, `WHERE` read them from the step's table. An `ORDER BY`
  of every key takes its `LIMIT` into the groups, so the step writes only those rows.
- `toDateTime` of integer seconds is those seconds, UTC; `DATE_TRUNC('minute', ...)` answers
  in seconds too, and `extract(minute FROM ...)` the minute of the hour, 0 to 59. The oracle
  reads them in DuckDB as `make_timestamp(seconds * 1e6)`.
- `EXTRACT(field FROM x)` and `DATE_TRUNC('field', x)` of a DATE or TIMESTAMP
  (`ColumnExpr::DatePart` and `DateTrunc`, a `DateField`) are number columns too, each a loop
  over the stored integers knowing how many make a day (`Ticks`): a time field by
  division, a date field by the civil calendar (`wcol_data::date`), before 1970 as after. A
  start is a TIMESTAMP of its input's unit, of a DATE in seconds, which the planner prints as
  one (`Columns::print`). `CAST(x AS DATE)` of a TIMESTAMP (`ColumnExpr::Day`) is the days
  before its day, which print as a DATE. Plain integers have a minute too, read as seconds:
  `DateTrunc` of seconds, or `MinuteOfHour`. `MOD(a, b)` is `a % b`.
- A DATE or TIMESTAMP moved by a constant INTERVAL (`ColumnExpr::AddInterval`) is one more
  such loop: months by the civil calendar, then a count of microseconds or nanoseconds, by
  `wcol_data::date::shift`, which also folds a literal one as it is planned. `STRFTIME`
  (`ColumnExpr::Strftime`, `kernels/compute/strftime.rs`) reads its one format once and writes
  each row's text after the one before it, in a buffer of the format's widest per row. A cast to
  `VARCHAR` (`ColumnExpr::Printed`) is the same column with the finaliser's own writer of a date
  or time (`kernels/print_time.rs`).
- A `GROUP BY` may name a `SELECT` alias that no column has (Q18's `m`).
- `strlen(text)` counts bytes and `length(text)` characters, as DuckDB's do: Unicode code
  points, the bytes that do not continue one, counted in a loop over the bytes without
  decoding. ClickBench's Q27 and Q28 write `strlen`, as DuckDB's own ClickBench queries do
  (ClickHouse's `length` counts bytes).
- A text column maps each value of a text column, one the scan reads or computes before it
  (`ColumnExpr::MapText`, `kernels/compute/text.rs`), as DuckDB's function of its name does.
  `LOWER` and `UPPER` case each code point to one: Rust's mapping where it gives one, ß to ẞ
  and a Greek letter with ypogegrammeni to its title case where it expands, and İ to i;
  checked against DuckDB 2.0.1 on every code point, they differ only on the 110 that Unicode
  16 added or paired, which DuckDB's tables do not case. ASCII runs are cased a byte at a
  time. `TRIM` takes Unicode's space separators (not tabs or line breaks) from both ends,
  `LTRIM` and `RTRIM` from one,
  `REPLACE(text, 'from', 'to')` each `from` left to right (an empty one none), and
  `SUBSTRING(text, start[, length])` code points from the `start`th: a start before the first,
  which DuckDB counts from the end, beside a length, and a negative length are refused when
  planned. Each map
  bounds what it writes ([`Growth`]): a case half again the bytes, two for three; a
  replacement its `to` for each `from`; the others no more than the value.
  `REGEXP_REPLACE(text, 'pattern', 'rewrite')` (Q28) replaces the first match, or with `'g'` each, as DuckDB's
  RE2 does (`\0` to `\9` the match and its groups, `\\` a backslash, no match the value
  itself), compiled once when the scan opens into `regex-automata`'s NFA (the engine crate
  of `regex`), searched by its bounded backtracker, or by its PikeVM for a value longer than
  the backtracker's 4 KiB visited set holds (a bit a state and byte: 818 bytes for Q28's 40
  states). A pattern of the byte plan's shapes (`kernels/compute/text/plan.rs`), built from
  its parsed form, is searched by the plan instead: anchored at the start, a sequence of
  literals, `(?:literal)?`, greedy `*` and `+` runs of a class and groups around them, with a
  `$` at the end or none (and, as for the backtracker, the trailing `.*$` left to run on to
  the end), where each run is followed by a literal its class cannot start or ends the
  pattern, and each class takes every non-ASCII code point or none. It matches with byte
  compares and `memchr`, never giving a run's bytes back, and finds the match and groups the
  PikeVM does, which a test holds it to on generated patterns (Q28's runs it at about a fifth
  of the backtracker's cost). Text is searched as bytes, as LIKE matches it: a value that is
  not UTF-8 is not refused (the other text maps refuse it). A byte that starts no code point
  ends the automata's match of a class, where the plan, and the trailing `.*$`, take it as
  one of a class that takes every byte past ASCII. `.` and a negated class match a codepoint
  and `(?i)` folds Unicode's simple case, as in RE2. `\w`, `\d`, `\s`, their negations and
  `\b` are written as ASCII's before the compiler reads them, as RE2 reads them. What
  `regex-syntax` parses and RE2 reads otherwise or not at all is refused, by the parsed pattern
  (`text/regex/re2.rs`): `\B`, which RE2 finds within a code point too, `\b{start}`, `\<` and
  `\>`; `\p`; sets within a class, as `[a&&b]` and `[a[b]]`, whose signs are characters to RE2;
  `\u`, the flags `x`, `u` and `R`, `(?<name>..)` and `a**`. It does not rest on what the crates
  are built without: a program that has `regex` too, as one with DataFusion has, builds them with
  Unicode's tables. So a
  pattern runs as RE2 does or is refused, never answered otherwise; `[[:word:]]`,
  `[[:digit:]]`, `[0-9]` and the like are ASCII in both. A pattern it cannot compile and a
  rewrite naming a group the pattern lacks are refused when planned, as is a pattern past
  16 KiB compiled (at most 1,024 states) or with more groups than a rewrite can name. So a
  pattern, its PikeVM's cache, the visited set and the backtracker's stack (a frame a bit of
  the set at most, counted three times as it grows) hold at most about 2 MiB, which the floor
  counts; `regex` itself sets a 256 KiB visited set, with which one 40 KB value took a 25 MB
  stack, and keeps a cache a thread, so the scan owns its two caches instead. Over a
  dictionary any map maps the entries once a dictionary and the rows keep their ids, so
  entries that become equal stay apart and grouping goes by value. Over plain rows only the
  rows the filter keeps are mapped; a replacement the automata run maps each value once a
  batch (a planned one and the other maps cost less than finding a value's first row): a row
  repeating a value copies
  what the value's first row wrote, found by hash in a table of twice the batch's rows that
  the floor counts (on full hits about a third of Q28's kept rows are a value's first in
  their batch, and matching was four fifths of its time). A batch's buffer is sized for the
  most the rewrite can write (the value's bytes outside the match and each group named, each
  at most the match, and the rewrite's own bytes once a row), and a larger batch frees the
  old buffer before it takes a new one.
- `a || b` joins text, and integers, whose decimal digits DuckDB writes for
  `CAST(x AS VARCHAR)`: constants around one text column are a map of it (`TextMap::Affix`),
  so a dictionary's entries are mapped once each; others are a `ColumnExpr::Concat` of their
  parts (`kernels/compute/concat.rs`), NULL where a part is, which writes plain rows in two
  passes, each row's length and then its bytes, into a buffer grown at most once a batch. Its
  floor counts each part's most, or an integer's 20 digits, whichever is more, since it does
  not know which columns the scan reads are integers. Text cast to text is itself.
- A constant is written once when the scan opens: an integer on every row, or text as a
  dictionary of one entry that every row's id picks, under each batch's scope.
- `CASE WHEN p1 THEN v1 WHEN p2 THEN v2 ... ELSE v END` (`kernels/compute/case.rs`, Q39 and
  the randomized queries) holds values of one type, each a column the scan reads or computes
  before it (a literal is a constant column): text, integers, floats (an integer among them is
  cast to DOUBLE, as DuckDB casts it), or dates, times, timestamps or decimals of one type,
  which it holds as the integers they are stored as and prints as its values do. A literal
  `NULL` is a value of any type: an `ELSE NULL` is no `ELSE`, and a branch's is a `CASE` of no
  branches, which is always NULL. Each branch's predicates, a
  conjunction as a `WHERE` has, test the table's columns or computed ones before it
  (`LOWER(URL) LIKE '%.html%'`), and run as the scan's filter does (`BatchFilter::select`) on the
  rows the filter keeps that no branch before took, into the branch's mask; the rows none
  took are the `ELSE`'s, NULL without one, and a row not selected is NULL. Each value then
  writes its rows in one loop over its mask, its column's type matched once outside it.
  Text whose values are all dictionaries is a dictionary: theirs back to back under the
  batch's scope, built once while they last, and each row's id moved by where its value's
  dictionary starts. Otherwise it writes plain rows in two passes, each row's length and then
  its bytes, into a buffer sized once a batch. Its floor counts the most each value's batch
  can hold (the scanner's page or string buffer, the larger, for a column; a constant's text
  on every row), which a batch past it fails rather than exceeds, the joined dictionary, the
  masks and the predicates' byte for each entry.

`MIN` and `MAX` of a text column (Q21, Q22, Q28) compare bytes, as DuckDB's default collation
does, and skip NULLs. The scan reads the column's text where it lies, plain rows or a
dictionary's entries (`Input::Text`, `Input::TextDict`), and the combiner keeps each group's
value in the arena that holds approx distinct's sketches (`wcol-aggregate/src/arena.rs`, whose
kinds are `Sketch` and `Text`): it compares the borrowed bytes and copies a value only when it
replaces the one held, into the held one's slot when it fits. A row's held states are updated
first, as sketches were, and a row whose values may not fit the arena's room is compared before
it is applied, so a full arena flushes and nothing is half applied. A value past the schema's
limit (`Schema::max_text`) fails the query rather than be cut. The limit is 16 KiB while a row
of values that long fits a frame, as with three texts; with more, what the row has left in a
64 KiB frame, header and all, is shared equally among the texts, and string keys take one
share: 16,338 bytes for four texts by an integer key, 8,158 for eight, 4,068 for sixteen
(13,069, 7,251 and 3,829 by a string key). A schema of more than 32 held states is refused
when planned (`Invalid::RowTooLarge`). Like sketches, text
states keep their scan on the combining path: Raw frames carry none. The reducer plans 128
bytes of arena a group for each, and the finaliser writes each value as text, NULL for a group
with none.

Not done: a key that is a function of another key (Q35's three sums of `ClientIP`, Q34's
constant) still widens the combiner's key; grouping by `ClientIP` alone and computing the
others after the limit would be cheaper, and is safe only where the footer's bounds show no
sum overflows.

## Open questions

- **Read cancellation:** the stream pool has no cancel export. A claim or read the host gives
  up on cannot reach the task, as is true for `Driver::Graph` today, and the task has no
  cancel call: such a host fails the job.
- **Carried over from step 4:** the node Wasm is over its ceiling until cut-over, and S9 fails
  at run time on the 500k subset with one node. Measured 2026-12-06 (default build):
  1,373,734 / 494,683 gzipped before step 5, then 1,540,638 / 557,152 once `8d14f02` linked
  scanner v2 and the scan task in. Step 3 adds 12,417 / 3,368. The ceilings are 1,380,000 /
  501,000, so `npm run build:node-wasm` fails until cut-over removes the engine's scan side or
  the user raises them.
- **Who builds the stage 1 planner** is open in one-host.md. This design gives it
  `scan_program` to call.
- **Waiting on the combiner's frame cap** (decision 4).
  - A slot can be smaller than `MAX_FRAME` today. On Workers a task with 65 to 128 output ports
    gets 64 KiB slots, against `MAX_FRAME`'s 65,568 bytes, so a scan into more than 64 reducers
    (Q32 at 32 × 128) could not send whole frames.
  - The user chose a frame cap in `CombinerConfig` (a field like `frame_bytes`, with
    `HEADER_BYTES` < cap ≤ `MAX_FRAME`) over shrinking `MAX_PAYLOAD`. The reducer session
    builds it in `wcol-reducer-v2`.
  - Step 4 (Combine) waits for it to land. Steps 2 and 3 don't need it.

- **A byte bound on `Rows` outputs, before native-host stage 3.** Decision 5 leaves the
  top-k heap, Parquet's held row group and the egress queue bounded only as the old path
  bounds them. Stage 3's budget check needs a number for every task's floor: cut a row group
  early at a byte cap, and cap the egress queue in bytes. Not built in step 3. (Asked by the
  native-host design session, 2026-12-06.)

## For the native host (`docs/native-host.md` in the main checkout, stages 0 to 3 approved)

- **The task stays `Send`.** No `Rc`, no `RefCell` shared between owners, no `Box<dyn …>`
  without `+ Send`, and never `unsafe impl Send`. The driver step adds a compile-time
  `assert_send`. `ParquetScanV2` and `ScanProgram` were checked as `Send` on 2026-12-06.
- **No thread-local state.** The counters the `Rows` output's WCS egress wrote
  (`dict_traffic.rs`, `mem_growth.rs`) were deleted with the engine host's telemetry; nothing
  adds more.
- **Reads are offered, not assumed taken.**
  - A `Read` stays offered across steps until the host takes it.
  - Completions arrive between steps.
  - Nothing assumes when a read completes. The scanner's window bounds reads in flight.
- **`STEP_PROGRESS` is reported whenever a step did work,** decoding without emitting
  included, so the host never parks a task that has work left.
- **Nothing assumes the egress owns its frame buffers.** Stage 5 builds row frames in place.
