# A v2-only host: design

Status: approved (all seven decisions). Replaces stage 2 of [native-frames.md](native-frames.md).
Stage 2 (v2's combiner) is signed off, with its additions for the scan task (re-signed
2026-12-06). Decision 7 amended on 2026-12-06: row queries, sorts and
exports run on the v2 host too, so cut-over deletes the engine's scan side and scanner. See
[Who builds what](#who-builds-what). The v2 host's engine code lives in its own crate,
`wcol-engine-v2` (2026-12-06, signed off; see [Crate layout](#crate-layout)).

Cut-over, under way on 2026-12-09: every job runs on the v2 host, and `GraphHost`, its graph,
fetch stage and stream session are deleted, with the stream pool's `Graph` driver. The engine's
aggregate path (`BatchQuery`, PWCL), its Parquet decoder and the node fragment wire go next.
Below, references to `GraphHost` and its files describe the code before cut-over.

## Why

Stage 2 of native frames tried to make one host carry both PWCL and v2 frames, and every awkward
part of its plan came from that:
- a scan cannot know which reducer reads it, because the reducer is chosen after scan programs
  are encoded, with a fallback to the engine's reducer;
- every partial edge needed a format tag;
- the finaliser needed two decoders and two merges, and the combiner two encoders;
- no PWCL code could go, because the engine's reducer still needs all of it.

A host in which every task is v2 avoids all of it: each edge carries v2 frames, and nothing
converts between formats. The old aggregate path keeps running unchanged until the v2 host
covers its queries, then goes in one deletion. This is a replacement, not a second
implementation: the two coexist only until cut-over.

## What exists to build on

Checked against the code on `reducer-v2` and the fork's worktree (`wcol-phase6`):

- **The stream pool hosts tasks by opcode.** TypeScript never picks a runtime: every task goes
  through `wcs_sp_open_graph`, and `StreamPoolSession::open_graph` (then `exec/stream_pool.rs:91`, now in `wcol-engine-v2`)
  sends `OP_HASH_REDUCER_V2` to `Driver::ReducerV2` and everything else to `GraphHost`. A new
  task kind is an opcode, a `Driver` variant and a step function. Spill goes through the same
  three host operations.
- **The transport is format-agnostic.** TypeScript treats edge bytes as opaque; only Rust frames
  and parses WCS. v2 frames already ride inside WCS frames.
- **Scanner v2** (`wcol-scanner-v2`) is Sans-I/O. It allocates once (`bytes_for`), never in
  `step`, and lends each batch's columns until the next step: integers, doubles, byte arrays,
  or dictionary ids with the row group's dictionary, with one presence byte per row. It does no
  filtering or pruning.
- **The fork's adapter** (`ParquetScanV2`, now `wcol-engine-v2`'s `scan_task/source.rs` on
  `scanner-v2-integration`, uncommitted as of 2026-12-06) lends scanner
  batches to the engine's graph as `WcolBatch` views. The engine's `BatchFilter` already runs on
  those views. The fork's `program/scan_v2.rs` sizes a scan (`SCAN_BYTES_LIMIT`, 60 MiB).
- **v2's table** takes canonical keys and state rows, and reports `Consumed::Stopped` without
  allocating. It is crate-private today. v2 cannot hash a value into a sketch: sketches arrive
  already built by the engine's `Hll` (xxh3 of the value as an `i64`).
- **The row tail** after finalisation (project, sort, limit, Parquet or rows) is built by
  `open_coordinator_graph` from coordinator steps and takes `OwnedWcolBatch` rows. It never
  sees partials. Its drain code is private to `GraphHostCore`.
- **TypeScript's job runner** assumes three tiers: scans, then reducers, then a finaliser on
  the coordinator. It recognises reducers by opcode (`hashReducerOf`: 16 and 18). Root outputs
  are rows or Parquet; the finaliser's input is capped at 1 MiB a reducer, 8 MiB at least.

## The host

```text
scan task                         reducer task              finaliser task
source → filter → combiner ═══► v2 reducer (as today) ═► v2 reducer → final values → row tail
         (engine view)  v2 frames, one port      v2 frames                   rows / Parquet
                        per partition
source → filter → project → top-k / limit ═══════════════════════════════════► row tail
                        row frames                                 (coordinator)
```

- **Scan task** (`Driver::ScanV2`): the fork's `ParquetScanV2` source (claims, reads, row-group
  dictionaries, row ids, batches lent as `WcolBatch` views), the engine's filter over the lent
  view, then one of two outputs, fixed by the scan program (`ScanOutput`):
  - **`Combine`**: a v2 combiner. It upserts each passing row's one-row states into a v2 table.
    When the table is full, and at the end, it routes every group to its partition and writes
    v2 frames to that partition's port, then clears the table. It never spills: a flush is how
    it makes room.
  - **`Rows`**: the passing rows copied into owned batches, then the engine's row operators
    called directly in a fixed order (`ProjectOp::project`, `TopKOp::take`, `LimitOp`), with no
    `Operator` poll chain. The scan task never sorts in full and never spills. The rows go to
    one of three places:
    - the coordinator's row tail (which does any full sort). Late rows are two such scans:
      pass 1 returns the winners' row ids, pass 2 reads their SELECT columns back;
    - Parquet parts written on the node, optionally partitioned by columns (`ParquetEncode`,
      `PartitionedParquetEncode`, a sink in `GraphHost` today);
    - range workers, for a sorted Parquet export over two or more nodes: the scan routes each
      row by sampled split points, one port per range, and each worker is the same row tail
      (sort, then a Parquet part).
- **Reducer task** (`Driver::ReducerV2`): unchanged.
- **Finaliser task** (`Driver::FinaliseV2`): a v2 reducer whose input schema is the reducers'
  output schema. It merges, which is needed because COUNT(DISTINCT) partitioned by
  (group, value) sends one group from several reducers. It also keeps the rank. v2 has no "spill
  off" mode: a full table spills, so the coordinator serves the finaliser's spill as a
  reducer's host does, and its table is sized to the planned group target as a reducer's is
  (stage 4, amended 2026-12-06). A shard export, one reducer's final groups, streams instead,
  with no table (stage 4). Its output frames go to a final-values step, which turns states into values
  (count; sum, min or max; AVG as sum over count; the sketch's estimate). Those values become
  `OwnedWcolBatch` rows for the row tail.
- **Gather plans** (few groups, or no GROUP BY) are the same pieces without the reducer tier:
  scans feed the finaliser directly.
- **Page copy** (`Driver::PageCopy`, 2026-12-08): the Parquet concat (`OP_PAGE_COMPACT`). It
  copies each shard's column chunks whole into one file, then writes a footer that places them,
  without decoding a page (`wcol-engine-v2/src/page_copy.rs`). The pool steps it with the scan
  task's loop: both read from the host and write to ports through the same `Action`s.

## Decisions to approve

1. **The v2 host is new stream-pool drivers beside `Driver::ReducerV2`**, not a new session type
   and not `GraphHost`. The FFI, the Wasm exports and TypeScript's session code stay as they
   are. TypeScript learns the new opcodes where it keys off them (`hashReducerOf`, the shard
   graph).
2. **A job runs entirely on one host.** The planner chooses once, before any program is encoded:
   the v2 host when v2 can run every task of the job, the old host otherwise. The choice is
   recorded in the job record, as `hashReducer` is today. A v2 job has its own graph builder
   beside `build_hash_graph`. Nothing falls back at run time: a v2 task that fails, fails the job.
3. **Every edge between v2 tasks carries v2 frames,** opened with the schema both ends derive
   from the same plan data through the one schema function
   (`reducer_v2::config::schema(group_by, aggregates, catalog)`). Only the root leaves v2: the
   finaliser hands rows to the existing row tail in-process. Its drain code gets factored out of
   `GraphHostCore` rather than copied.
4. **The combiner is v2's table, fed rows.**
   - v2 gains a public combiner API, Sans-I/O like the reducer: upsert a row's key parts and
     one-row states, and on `Full` take the groups as frames per partition.
   - Rows reach it through `put_key` and `agg::write`.
   - No engine accumulators, `partial_stat` or `PartialSnapshot`.
   - The one-row states are `rows-input.md`'s option A table, now in a host that sends nothing
     but frames.
5. **Groups are routed by a hash of their canonical key, a function v2 owns:** the group's
   segment, or the whole (group, value) key when the plan partitions COUNT(DISTINCT) by pairs.
   In a v2 job every scan combines, so a group only has to land where other scans send it, not
   where raw rows would. The engine's `CombinerRoute` and its source-column fingerprints are not
   used.
6. **v2 owns sketch insertion, with the engine's hash** (xxh3 of the value as little-endian
   `i64`, through `xxhash-rust`, v2's first dependency). Sketches then match the old host's
   bit for bit, and every other result exactly, except float sums, which depend on the order
   they add in. So the old host is the oracle until cut-over, as it is for v2's sims today.
7. **Cut-over deletes the old aggregate path and the old scan side,** as its own approved
   step, once the v2 host matches DuckDB on every ClickBench query on Miniflare. *(Amended
   2026-12-06: it said `GraphHost` keeps row queries, sorts and exports. That would have kept
   the engine's Parquet scanner for good, so two scanners would ship.)* That covers:
   - `OP_HASH_REDUCER`, the combiner flush and `table_partial_state`;
   - PWCL (`stream/partials.rs`, `stream/partial_wcs`);
   - the finaliser's PWCL merge and the gather partial path;
   - the metadata answer's PWCL encoding;
   - `graph_scheduler.rs`, `GraphHost`'s scan side and the `Operator` chain for scans;
   - then (the fork's integration step 8) the engine's Parquet scanner.

   This is also how the node Wasm gets back under its size ceiling: it is about 127 KB over
   (1,506,843 bytes against 1,380,000). Sorts need nothing new: no scan sorts or spills today,
   and the tail's full sort (`SortOp`, in memory, 64 MiB, then `SORT_TOO_LARGE`) carries over
   with its limit. The row hash exchange (`raw_rows`, for aggregates whose scans do not
   combine) has no v2 counterpart: in a v2 job every scan combines.

## What this changes elsewhere

- **native-frames.md:** stage 1 stands (signed off). Stage 2 is dropped; its pieces become this
  design. Stage 3, LZ4 on edges between DOs, applies to the v2 host's edges. The engine adapter
  (`wcol-engine-v2/src/reducer_v2/frames.rs`) stays a test oracle until cut-over, then goes.
- **The fork:** its adapter (`ParquetScanV2`), `scan_bytes` sizing and the scanner's
  `Batch::column` change carry over: the scan task reuses the adapter's pure step functions
  (`answer`, `read_ticket`, `column_view`, `fill_row_ids`) rather than driving the scanner a
  second way. Its `GraphSource::V2` wiring into `graph_scheduler.rs` and `colocated_plan.rs` is
  reverted, not committed. Its tests comparing v2 rows and exported files with the engine's
  move onto the scan task, with the old host as the reference.
- **Committing stage 1** refuses the `"reducer"` hint, and `"host": "v2"` jobs fail planning
  until the v2 host runs them. The hint is opt-in, so this affects only explicit v2 runs.

## Open questions

- **Text COUNT(DISTINCT) without GROUP BY:** the engine keys it by `DefaultHasher`, which is not
  stable across Rust versions. Proposed: the v2 host keys the bytes themselves, or xxh3 if the
  bytes are too long. This needs a measurement first.
- **Per-row cost:** the engine maps a dictionary id to its group slot once per row group; v2
  would pay `put_key` and a key hash per row. Measure in stage 3. A dictionary-id cache is a
  later optimisation, not part of this design.
- **Keys longer than `max_key_bytes` (about 64 KiB):** the v2 host fails the job with a typed
  error, where the engine would accept them. The footer cannot bound string lengths, so the
  planner cannot rule it out.

## Stages

1. **Planner and programs** (amended by [stage 1 detail](#stage-1-detail-planner-programs-and-runner)).
   - The host choice before encoding, read from the tasks' opcodes.
   - The shared graph builders, with each task's program chosen by the host.
   - Programs for the scan task (the fork's `scan_v2` program, the filter, and `ScanOutput`:
     `Combine` with schema inputs, partitions and the combiner's budget, or `Rows` with its
     row steps and destination: coordinator, node Parquet, or range workers) and for the finaliser (schema inputs, coordinator steps).
   - An in-process runner that wires stream-pool sessions together natively, for tests and
     benchmarks. Native `query_bench` cannot run v2 today.
   - Tests: host choice, program round trips, and graph shape.
2. **v2's combiner, sketch insertion and routing** (v2 crate, pure).
   - Tests: the combiner's groups equal the engine combiner's on every aggregate kind, with
     NULLs, strings, floats, pairs and sketches. Routing is deterministic, and a group lands on
     one partition whatever the flush points. `step` does not allocate.
   - Breaks: `passed_rows` on every frame; a NULL counted; routing by the whole key where the
     group's is planned.
3. **The scan task** (`Driver::ScanV2`, built by the fork): the source, the filter, and both
   outputs, `Combine` with one port per partition and `Rows` complete.
   - Tests: against the old host's scan on ClickBench queries, through the in-process runner;
     v2 rows and exported files against the old host's.
   - Then measure scan time and bytes on Q14, Q16, Q30–Q33 and S10.
4. **The finaliser task** (`Driver::FinaliseV2`): a v2 reducer, final values, and the row tail
   factored out of `GraphHostCore`.
   - Tests: every query's rows equal the old host's, natively.
5. **TypeScript and Miniflare:** the opcodes, the job runner, and LZ4 on edges between DOs.
   - Checks: ClickBench against DuckDB, Wasm size, and times against the old host.
6. **Cut-over:** decision 7, approved on its own: the old aggregate path, the old scan side,
   then the engine's scanner.

## Who builds what

- **This crate's session** (`rust/wcol-aggregate` and `rust/wcol-exec`): the combiner
  (stage 2, done), the finaliser's program, and the finaliser task (stage 4).
- **The scanner v2 fork** (`wcol-phase6`): the scan task (stage 3), both outputs, and the scan
  program with `ScanOutput`, in `wcol-engine-v2`. It codes against the combiner's API as built: `bytes_for`, `new`,
  `pass`, `add`, `is_empty`, `flush` and `next_frame` (see stage 2 detail). It does not touch
  `rust/wcol-aggregate`.
- The stage 1 planner emits both programs; who builds it is still to be decided.

## Crate layout

Everything the v2 host adds to the engine goes in `rust/wcol-exec`, so it can be read on
its own, and cut-over deletes the old host from `wcol-engine` without touching it.

- **`wcol-engine-v2` reaches the engine only through `wcol_engine::for_v2`** (`for_v2.rs`): one
  module that re-exports what v2 uses, grouped as `error`, `ffi`, `graph`, `ir`, `program`,
  `query`, `spill` and `stream`. A new need is a line there, so the coupling is one file to read.
  Nothing in `wcol-engine` depends on `wcol-engine-v2` or on `wcol-reducer-v2`.
- **Now:** the stream pool (`stream_pool.rs`, which hosts both hosts' drivers), its 32 `wcs_sp_*`
  exports (`ffi.rs`, kept in both Wasm modules by `STREAM_POOL_FFI`), `port_budget.rs`, and the
  reducer v2 glue (`reducer_v2/`: config, frames, spill).
- **Later:** the scan program, the scan task (stage 3) and the finaliser task (stage 4). The
  finaliser's program is in `finalise.rs`.
- **`wcol-plan` stays shared** and depends on both engine crates: the builders, the host choice
  and `run_native` read the execution graph, which lives there.

## Stage 1 detail: planner, programs and runner

Status: approved (all six), being built. Three of its decisions amend decision 2.

What the code shows (`reducer-v2`):
- **The graph builders are generic over programs.** `execution_plan_for` picks one of five shapes
  (gather, hash, rows, Parquet parts, range sort). Each places tasks on slots and wires edges;
  every program is bytes made elsewhere. Scans' programs all come from one call,
  `encode_node_fragment_program` in `dispatch_prepared`.
- **Reducer choice is per job but falls back.** `hash_reducer_for` gives a job that asks for
  v2 the engine's reducer when v2 cannot run it. Since native frames stage 1, v2 reducers on the
  old host cannot run anyway: its scans send PWCL.
- **The host is already derivable.** TypeScript's `planHashReducer` reads the reducer from the
  tasks' opcodes; nothing stores it separately.
- **No native runner drives the stream pool.** `run_hash_aggregate`, the runtime tests'
  `run_graph` and `query_bench` drive `GraphHost` through `open_wcol_plan`, so none can run
  `Driver::ReducerV2` or the new drivers. Only `examples/bench.rs` drives a
  `StreamPoolSession`, one reducer at a time.

Decisions:
1. **No new graph builder** (amends decision 2's "its own graph builder"). Both hosts use the
   same five builders, slots, edges and transports; the host decides each task's program:

   | Task | Old host | v2 host |
   | --- | --- | --- |
   | scan | `encode_node_fragment_program` | the fork's `scan_program` (`ScanOutput`) |
   | hash reducer | `OP_HASH_REDUCER` | `OP_HASH_REDUCER_V2` (as today) |
   | aggregate root, hash shard export | `encode_finalize_program`, `encode_shard_export_program` | `OP_FINALISE_V2` |
   | row coordinator, range worker | coordinator program | `OP_FINALISE_V2` (`Rows`, 2026-12-09) |
   | model scan (`CREATE MODEL`) | `resident_node_program` | `scan_program`, sent to `RowSend::Resident` (2026-12-09) |

2. **`enum Host { Engine, V2 }`, chosen once in `dispatch_prepared` from the job's `"host"`
   hint, before any program is encoded** (amends decision 2's automatic choice). The default
   stays `Engine` until cut-over. A job that asks for `V2` and that v2 cannot run fails
   planning with a typed error that says what v2 lacks; it never runs on the old host instead.
   An automatic choice would send real jobs to a host that is unfinished until stage 5, and
   would be a fallback. At cut-over there is one host and the choice goes.
   - `"host"` replaces the `"reducer"` hint. A body that still names `"reducer"` fails planning
     rather than being ignored, so no job silently changes reducer.
   - `HashReducer`, `hash_reducer_for` and `config.hash_aggregate.reducer` go: the old host
     always runs the engine's reducer.
3. **The host is not stored** (amends decision 2's "recorded in the job record"). It is a fact
   of the tasks' opcodes, read the way `planHashReducer` reads the reducer: one source of truth.
   TypeScript learns the new opcodes in stage 5.
4. **The finaliser's program,** `OP_FINALISE_V2`: the producer count, the schema inputs
   (catalog, group by, aggregates: the same encoding as `HashReducerProgram`'s), and the
   coordinator steps that make the row tail (sort, limit, project, Parquet). Stage 4 adds its
   input kind: a merge, with its spill target and partition, or a stream.
5. **One native runner for both hosts:** `run_native(exec, sources)` in `wcol-plan`, beside
   `hash_group.rs`. It drives every task through `StreamPoolSession`, the entry Workers use,
   tier by tier in edge order. Edges are buffered in memory by (task, partition), claims are
   answered from each task's `own_units`, and spill is served from memory. The stream pool hosts
   both hosts' drivers, so every equivalence test compares the v2 host with the old one through
   the same runner.
   - `run_hash_aggregate`, the runtime tests' `run_graph` and `query_bench`'s loop then
     duplicate it. They move onto it at cut-over, when their `GraphHost` paths go, not now.
6. **Order with the fork.** Stage 1 builds the host choice, the finaliser program, the
   builders' program choice and the runner. The v2 scan program comes from the fork's step 1
   (`scan_program`, on its branch). Until that is merged onto `reducer-v2` (your call),
   `Host::V2` fails planning with "the v2 scan task is not built yet", a typed error that the
   merge removes.

Built so far. The host choice, signed off and committed (`a56abb3`) on 2026-12-06:
- **`Host` and its hint.** `plan/host.rs` (new, `wcol-plan`): `Host`, `V2Refusal` and
  `host_from_hints`. The planner config holds `host`, set from the hint by
  `apply_planner_hints`. On the v2 host every hash scan combines (`hash_scan_combines`).
- **No fallback.** `hash_reducer_for` is gone. `hash_reducer(host, settings, scans_send_partials)`
  gives the engine's host its reducer as planned, and the v2 host reducer v2 or a
  `V2Refusal` (`Reducer(Unsupported)`, `ScansSendRows`). `hash_reducer_program` encodes each
  partition's program by host.
- **The refusal of decision 6.** `dispatch_prepared` refuses a v2 job with
  `V2Refusal::ScanTaskNotBuilt` where scan programs would be encoded; the late-rows pass goes
  through it too. A metadata aggregate, which runs no task, still answers.
- **One reducer wire.** `HashReducer` and `HashReducerSpec` are gone from the engine: its
  encoder takes a `HashReducerProgram`, and `encode_hash_reducer_body` writes the body both
  reducers share. `wcol_engine_v2::reducer_v2::encode_program` puts it under
  `OP_HASH_REDUCER_V2`, with `plan_header`.
- **Harness:** `CLICKBENCH_REDUCER` is renamed `CLICKBENCH_HOST`, and sends `host`.

The finaliser program, signed off 2026-12-06:
- **`wcol_engine_v2::finalise`** (new): `FinaliseProgram` and its wire under `OP_FINALISE_V2`
  (20, in the engine's opcode list beside reducer v2's): the producer count, the schema
  inputs, then the coordinator steps. The schema inputs are written by
  `encode_schema_inputs`, now shared with the hash reducer's body.
- **The schema inputs are what the finaliser's frames hold** (a detail decision 4 left open).
  A gather's finaliser reads the scans' partials, COUNT(DISTINCT) pairs and all, so it gets
  the plan's aggregates. A hash graph's reads the reducers' output, whose pairs are folded, so
  it gets `reducer_v2::folded(aggregates)`: each COUNT(DISTINCT) as a COUNT. With `schema`,
  these give exactly `Schema::output`, which a test checks. So one kind of input serves both
  shapes, with no flag.
- **The builders choose by host.** The v2 host's gather root, hash root and hash shard exports
  are v2 finalisers, with the engine's slots, edges and steps. A shard export is a finaliser
  of one reducer. `V2Refusal::Finaliser` refuses partials whose schema v2 cannot derive.
- **The JSON row cap** (`cap_fragment_fetch`) caps a v2 finaliser's limit as it does the
  engine's, through one `cap_steps`.
- Shard exports of either host stay outside `parquet_export_shard_task_ids`, so neither is
  concatenated.

The runner, signed off 2026-12-06. It amends decision 5 as `native-host.md`
decision 2 does (approved 2026-12-06): `run_native` is that design's single-thread executor,
with bounded edges, rather than a tier-by-tier loop over edges buffered without bound.
- **`plan/run_native/`** (new, `wcol-plan`): `run_native(exec, sources, order) ->
  Result<NativeRun, NativeError>`. `NativeRun` holds each sink's bytes (a task with no
  outgoing edge: the root, or each part of a scan export) and the bytes spilled. Errors are
  typed: `Graph`, `Open`, `Task`, `Stalled` and `Scheduler`.
- **A run that cannot go on fails, never hangs.** Suppose no task is runnable and no read,
  spill op or completion is outstanding, but tasks are unfinished. Then the run fails with
  `Stalled`, giving each unfinished task's `Wait`:
  - `Output`: a slot it filled, which no consumer takes;
  - `Input`: an edge that has not ended;
  - `Nothing`: its program waits on something the graph does not give it.
- **`run.rs`, the pure core:** `Run { Idle, Queued, Running, Notified, Finished }`, with
  `wake`, `start`, `park` and `finish`. A wrong transition is a `BadTransition`, not a panic.
  There is no `Failed`: a failed task ends the run here, and the threaded executor, which must
  cancel other workers' tasks, adds it.
- **`wiring.rs`, pure:** plan edges as ports, numbered as Workers numbers them. An edge leaves
  on its partition's port (0 for the whole stream) and enters on its place among the
  consumer's edges, in plan order. Each output port has exactly one edge; a task with none is a
  sink on port 0. A task's tier is its longest path from a scan. Port sizes are
  `Slots::for_ports`, as on Workers.
- **`claims.rs`, pure:** the coordinator's rule from `unit-claims.ts`. A claim takes the front
  of the fullest queue in the scan's group: its own on a tie, else the first in task order.
- **The executor** runs a task until blocked:
  1. apply its completions;
  2. move bytes on its edges, waking the other end;
  3. `step(100)`;
  4. take an offered read or spill op;
  5. move bytes again;
  6. repeat while any of that made progress.

  This is Workers' idle rule (`runAdvance` in `stream-pool.ts`): it never reads
  `STEP_RUNNABLE`, which says only that the task is not finished. A task finishes once its
  session has finished and every output port is done.
  - The move after the step hands a finished stream's end to its consumer.
  - If the consumer's slot is full, the consumer takes the end itself after reading the slot.
- **Edges copy through today's port API.** An edge copies the producer's output slot into the
  consumer's input slot in pieces the input slot holds, and releases the output slot once all
  of it is across. So the two ends need not be the same size until the buffer-moving calls
  (native-host stage 1). An edge that carried no bytes ends with `input_absent`, as an
  unopened stream is sealed on Workers; any other ends with `input_end`, after its last byte.
- **Order.** `Tiers` picks the runnable task of the earliest tier, then plan order.
  `Seeded(seed)` picks at random and delays each read and spill op by 0 to 8 task runs, on a
  virtual clock.
- **I/O.**
  - Claims are answered at once.
  - Reads are served from `sources`.
  - Spill ops (`RUN_PUT`, `RUN_COMMIT`, `RUN_READ`) are served from memory, per task, with the
    engine's own payload decoders.
  - Every completion is applied by the task's next run, never by the server.
- Workers' scratch (1 MiB) and budget share 1 for every task.
- **`ReducerV2` is checked `Send` at compile time** (`native-host.md` section 7), so v2's
  drivers stay movable between threads. The session is not `Send` yet: the engine's driver
  holds its spill bridge in an `Rc` until cut-over. The single-thread executor needs neither.
- `run_hash_aggregate` and `run_graph` stay, to move onto it at cut-over (decision 5).
  `query_bench` was deleted on 2026-12-08: it drove only the engine host, and `native_bench`
  benchmarks v2.

Tests:
- The `"host"` hint: `engine`, `v2`, absent, invalid, and `"reducer"` refused.
- `V2` on a job v2 cannot run is a typed planning error, never an engine plan.
- The finaliser program round-trips, and a truncated or wrong-opcode one is refused.
- Every shape on both hosts: the same slots, edges and transports, with the programs in the
  table above.
- The runner on the old host equals `run_hash_aggregate` and `run_graph` on the runtime
  fixtures: gather, hash (with spill), rows, Parquet parts and range sort. v2 reducers fed v2
  frames through it equal the engine adapter's merge.
  - As built: `run_graph` on 1 and 3 nodes, in tier order and 20 seeds. The cases are
    - JSON aggregates, COUNT(DISTINCT), a top-k and rows;
    - a scan export's parts, an ordered file and an aggregate file.

    An ordered answer has the same rows in order, and an unordered one the same rows. Bytes
    can differ, because frames are cut, and units claimed, in the order tasks run.
  - A hash job (scans, reducers, finaliser), with and without spill, gives its gather's rows
    in every order. `run_graph` cannot run three tiers, so the gather is the reference, not
    `run_hash_aggregate`, which stops before the finaliser.
  - Still to come: range sort, which needs its sample pass; and the v2 host, which needs the
    fork's scan task.
  - A hash job with one scan removed fails with `Stalled` in every order. Its reducers wait on
    `Nothing`, since their programs expect the missing stream, and the root waits on `Input`.
  - A generated file of 200,000 distinct values:
    - an ordered export over 1 MiB gives `run_graph`'s rows;
    - a hash job spilling 150 runs gives the known answer.
  - Two echo sessions: a 100,000-byte output slot crosses a 64 KiB input slot in two pieces,
    in order, and ends after its last byte. An edge that carried nothing ends absent.
  - 18 of 21 deliberate breaks are caught. Today's engine programs cannot reach the other 3:
    - a task finishing with output held: its ring never holds more than a slot at finish;
    - a stall's `Output` reason: the engine refuses a port its program does not read;
    - a spill read at the wrong offset: the engine reducer's runs (about 160 KB) are read
      whole.

    Reducer v2's merge reads in blocks, so its runs will exercise offsets.
  - The pure core: every sequence of 10 events checks that no task is queued twice, no
    wakeup is lost and no finished task runs. Claims and wiring are tested directly.

## Stage 2 detail: the combiner

As of 2026-12-08 a scan gives the combiner keys and raw values (`group_ids` and `update`;
since 2026-12-09 a keyless integer aggregate too, with no fold of its own) and takes each frame into the host's slot with `next_frame_into`.
`add`, `next_frame` and the combiner's own frame buffer are gone. The combiner tests' `add`
helper goes through `group_ids` and `update` too (2a09890). Since 2026-12-27 `group_ids` gives a
`KeyGroups`, which holds the combiner and which `update` takes. Apart from the first item, the notes
below are the stage as first built.

- **`combine.rs`** (new, v2 crate): `Combiner::new(CombinerConfig)` allocates everything;
  taking rows and the flush never allocate. The config holds the schema, the table's groups,
  key bytes and sketch bytes, the partition count, and `Route`.
  - `group_ids(key_offsets, keys, ids)` gives a batch's keys their groups, inserting new ones
    empty, and `update(ids, inputs)` folds each aggregate's raw column values into them
    (`agg::update`: a run of one group's rows folds in registers, and aggregates of one column
    fold it once). Each returns how many leading rows it took. Fewer than all means the table,
    or its held-state arena (sketches, text MIN and MAX), is full: the caller flushes, then
    gives the rest. `pass(rows)` counts rows that passed the filter; the first frame of each
    flush carries them.
  - `flush()` puts each group's partition in a counting sort, then `next_frame()` writes one
    frame at a time: `(partition, bytes)`, partitions in order. After the last frame the table
    is empty again.
- **`Route`**: `Key` hashes the whole canonical key; `Group` hashes only a pair's group segment,
  for COUNT(DISTINCT) partitioned by group. The partition is a multiply-shift of a hash that is
  independent of the table's own index hash, so a reducer's groups do not crowd its table's
  slots.
- **One staging step for frames.** The reducer's output in `spill.rs` copies a group's key, row
  and sketches into the frame being filled, after a `frame::fits` check. That becomes
  `frame::stage`, over borrowed buffers, used by the reducer's output and by the combiner. The
  engine's `frames_of` stays as it is: it is a test oracle and goes at cut-over.
  (2026-12-09: the combiner now fits whole frames with `frame::fitting`, which the pool's
  `project_frames` shares; `frame::stage` is the reducer's output only. 2026-12-22: `frame::stage`
  is gone: a reducer's output is read from its table too.)
- **`sketch::of_value`**: a one-row sketch from a value, the engine's way. The register is the top
  14 bits of xxh3 of the value's little-endian bytes, and the rank is 1 plus the leading zeros
  of the rest. It is a one-entry sparse sketch. Adding `xxhash-rust` (xxh3 only) is v2's first
  dependency.
- **One-row states** (`rows-input.md`, option A) are built by the scan task, not by the
  combiner. The combiner takes a `Batch`, as the table does.

## Stage 2 additions for the scan task

Asked for by the fork's scan-task design (`wcol-phase6/docs/scan-task.md`), signed off 2026-12-06:
- **`Combiner::next_partition()`**: the partition of the frame `next_frame` would write,
  without writing it, so the task asks for a frame only when that port has room and the frame
  goes from the combiner's buffer straight into the slot. The last frame now ends the flush (the
  table is empty and `add` works at once), so `next_partition()` is `Some` exactly while frames
  remain. A frame is at most `stream::MAX_FRAME` bytes, the bound for a port slot.
- **`wcol_engine_v2::reducer_v2::schema(group_by, aggregates, catalog)`**: public, the one schema function
  of decision 3. The reducer's `config` calls it.
- **`wcol_engine_v2::reducer_v2::combiner_config(schema, budget, partitions, route)`**: the most groups
  whose whole combiner (`Combiner::bytes_for`) fits `budget`, planned per group as the reducer's
  table is (one `table_size`). A budget below one group is `Unsupported::Budget(bytes)`. The scan
  program carries the one budget.
- Opcodes: `OP_SCAN_V2 = 19` (the fork), `OP_FINALISE_V2 = 20` (stage 1).

## Stage 2 results

- **Code.**
  - `combine.rs`: 270 lines, with 330 of tests.
  - `frame::stage`: the one staging step, now used by the reducer's output in `spill.rs` too.
  - `sketch::of_value`.
  - `Invalid::Partitions`.
  - `xxhash-rust` (xxh3 only) as v2's first dependency.
- **Tests.** v2's 90 unit tests and 27 sims pass. New tests:
  - frames merge to the rows whatever the flush points, from a table of one group to one of
    every group;
  - each group goes to one partition, the same one from every combiner, and partitions are
    even;
  - a flush sends partitions in order, in full frames;
  - passed rows go on each flush's first frame;
  - pairs route by their group or by the whole pair;
  - no `add` during a flush, and an empty table sends nothing;
  - bad configs are rejected;
  - a one-value sketch equals the engine's `insert_i64`, and so does their merge, dense;
  - the rank of a hash with nothing past its register;
  - (sim) `new` allocates exactly `bytes_for`, and adding and flushing allocate nothing.
- **Breaks.** All 16 are caught:
  - routing a pair by the whole key;
  - `passed_rows` on every frame, or never reset;
  - the counting sort not advancing;
  - frames mixing partitions;
  - the table not cleared;
  - `add` allowed during a flush;
  - the partitions or key-bytes check gone;
  - `bytes_for` missing the partition counts;
  - the frame's sketches not cleared;
  - `stage` checking `n` rows, or ignoring the frame's sketches;
  - the sketch's rank edge, byte order or register bits.
- **Speed.** One-row partials built ahead, then `add` and every flush timed: 500k rows, 8
  partitions, a table of about 4 MiB (the engine combiner's budget). Native, best of 5, AC
  power.

  | Shape | Time | Rows/s | Sent |
  | --- | ---: | ---: | ---: |
  | 2 int keys, near-unique (Q32-like) | 23.6 ms | 21 M | 37.8 MB, 606 frames |
  | 2 int keys, 1k groups | 8.3 ms | 60 M | 0.1 MB |
  | a URL key, 100k groups | 19.7 ms | 25 M | 21.3 MB |
  | a URL key, 1k groups | 5.6 ms | 89 M | 0.1 MB |

  Not a same-run comparison with the engine. For scale: the engine combiner's Q32 scan spent
  about 310 ms of 383 building and encoding PWCL (`rows-input.md`). The near-unique shape sends
  about 4× PWCL's bytes, fixed width, which is what LZ4 on edges between DOs (stage 5) is for.
  Building the one-row partials (`put_key`, `agg::write`, `of_value` per row) is the scan task's
  cost, measured in stage 3.

## Stage 4 detail: the finaliser task

Started 2026-12-06. The merge, the final values, the task and the row tail are built. A v2
aggregate job reaches the finaliser through `run_native` once the scan task sends partials
(scanner step 4, sync 2).

- **The row tail is direct calls, not the engine's graph** (amends decision 3's "factored out
  of `GraphHostCore`"). The coordinator graph (`LinearColocatedGraph`) holds its operators as
  `Box<dyn Operator>`. Requiring `Send` there fails at the node fragment's aggregate, whose
  spill store sits behind `Rc<RefCell<HostSpillBridge>>`, so a finaliser holding the graph
  could not be `Send` before cut-over. The tail (`finalise/tail.rs`) calls the same kernels in
  plan order: `ProjectOp::project`, `sort_rows` and a row range for the limit, then writes
  through `RowSink` (`row_sink.rs`), moved out of the scan task so that rows and Parquet are
  written in one place: row frames on port 0, or one Parquet file of the step's columns
  (`export_sink_columns`, which the engine's coordinator graph now uses too). Batches go
  through the steps as they are pushed: a limit counts its rows across them, and a sort holds
  every batch until the end, as the engine's `LimitOp` and `SortOp` do (amended 2026-12-09
  for rows, which arrive a slot at a time). A merge pushes every group as one batch. A stream
  holds no more than a frame, so it refuses a sort or limit (`StreamSortsOrLimits`), as the
  engine's shard export does. The planner streams only a Parquet export with neither. The engine's sort budget
  (`SORT_TOO_LARGE`, 64 MiB) is not applied: the merge's output is already in memory.
- **Three input kinds**, carried in the program (`FinaliseInput`), as the planner knows where
  the frames come from:
  - **`Merge { partition }`**: partials that may share groups, a gather's scans (a scan flushes
    when its table fills, so even one scan can send a group twice) or a hash root's reducers.
    A v2 `Reducer` of the program's schema (`finalise::config`) merges them, with no LIMIT or
    rank: the tail sorts and limits. Its table is sized as a reducer's
    (`reducer_v2::sized_config`, one function for both): the program carries the planner's
    group target (`SpillTarget::Bytes`, 16 MiB by default), shared by the host's
    `budget_share`. Past it the task spills as any v2 reducer does, to runs named by
    `partition` (`StreamPoolSession::spill_session`; the planner gives a hash root the
    partition after its reducers'), through the pool's same spill entry points, so the
    coordinator serves it as a reducer's host does. A host that cannot serve spill refuses the
    first operation, and the task fails with the reducer's typed `Io` error rather than
    waiting.

    The first cut sized the table from the job runner's 8 MiB input cap so that it never
    spilled: the most groups 8 MiB of frames could carry, and four times 8 MiB of sketches.
    That cost 19 to 71 MB whatever the query sent (amended 2026-12-06 to coordinator spill).
  - **`Stream`**: one producer, one reducer's output, every group once and final (a shard
    export). No table: each frame's final values go to the tail as the frame lands, so the
    input has no bound. COUNT(DISTINCT) pairs are refused (`StreamOfPairs`); only a merge
    folds them. The program refuses `Stream` with more than one producer.
  - **`Rows`** (2026-12-09): each producer's row frames, with no groups (the program refuses
    a schema): a row query's scans, a late read's, or one range's of a range sort, which ran
    the engine's coordinator program on `GraphHost` before. Each port has its own
    `RowBatchWcsIngress`, so its dictionaries stay its own, and a slot's rows go to the tail
    as it lands. Producers number dictionary scopes from their own row groups, so two objects'
    scans can send one scope with different dictionaries: each (port, scope) gets its own
    output scope (`OwnedWcolBatch::rescope`), as the engine's coordinator remaps them. A port
    that sends nothing has ended, as a range no row reaches does; one cut off before its end
    frame fails the task. A limit with no sort before it keeps reading after its last row,
    dropping the rest, where the engine's operator finishes early.
- **Final values** (`finalise::final_values`): the reducer's output frames to one
  `OwnedWcolBatch`, as the engine's `finalized_groups_batch` builds it. Rows are in the
  engine's key order. Counts are `i64`. Integer SUM, MIN and MAX use the engine's
  `push_wide_integer_column`. AVG and floats are `f64`. A column whose every group is empty
  is typed as an integer, and so is a key column that is all NULL. Approx distinct is the
  engine's `Hll` estimate, rounded. A query without GROUP BY gets its one row from the
  reducer.
- **The task** (`Driver::FinaliseV2`) merges or streams, then writes its rows to port 0
  through `RowBatchWcsEgress`. No groups send only End, as the engine's finaliser does. It is
  checked `Send` at compile time, reports `STEP_PROGRESS` when a step did work, and gives its
  floor as one sum, `finalise::task_bytes`: a merge's as a reducer's
  (`reducer_v2::task_bytes`), a stream's one frame plus its slots, or rows' frame and slot a
  producer.
- **Tests** (`finalise/task/tests.rs`) run both finalisers through the stream pool on the
  same scans and compare their row frames byte for byte:
  - grouped and ungrouped queries, a float key, COUNT(DISTINCT) pairs (grouped and not), and
    approx distinct;
  - scans that passed no rows;
  - a SUM past `i64`, all-NULL aggregate columns, and an all-NULL text key;
  - near-unique groups many times a 1 MiB target, spilling natively to an in-memory R2
    (`testutil::SpillHost`, shared with the reducer tests) under its partition's session,
    with the same rows;
  - the same input on a host that refuses spill, failing with `Io(Op(..))`, not hanging;
  - a stream of 800k unique groups, more frame bytes than the 16 MiB target, with the same
    rows as a multiset (frames split differently), and no groups, and pairs refused.

  The engine refuses producers that sent no partial at all; v2 gives the same rows as for
  partials of no rows. The shared test helpers moved to `testutil.rs`.
- **Breaks caught:** no sort; NULL keys last; the empty-column typing; an all-NULL key typed
  by the schema; the estimate truncated; AVG of integers as the sum; an empty row frame; a
  merge spilling to another partition's session.
- **Floors** (`task_bytes`; a merge of 4 inputs at the default 16 MiB target and a budget
  share of 1, a stream of 1 input; one output each):

  | Shape | Merge groups | Merge | Stream |
  | --- | ---: | ---: | ---: |
  | COUNT(*) by an int key | 350k | 28.7 MB | 0.26 MB |
  | GROUP BY URL, Region, six aggregates | 82k | 27.7 MB | 0.26 MB |
  | COUNT(DISTINCT) by an int key | 262k | 25.2 MB | refused |
  | approx distinct by an int key | 55k | 27.6 MB | 0.26 MB |

  A merge's floor is a reducer's at the same target: the table, plus about 9.6 MB of spill
  buffers (merge blocks and the run part buffer). A stream's is one frame.
- **Tail tests:** a projection, sort and limit (skip and fetch, past the end, fetch 0), and
  Parquet bytes with rows and without, against the engine's finaliser over the same scans,
  byte for byte; a streamed shard export against the engine's (`OP_SHARD_EXPORT`), byte for
  byte; a stream that sorts or limits refused. A tail that skips its sort, or limits a row
  short, fails them.
- **Deferred, Workers only** (after the native numbers): the items below, and the Workers
  frame and slot sizing for the finaliser's output.
- **Stage 5, TypeScript:** the coordinator serves a v2 finaliser's spill with the reducers'
  driver (`spill-r2-pool-driver.ts`), and the 8 MiB finaliser input guard
  (`FINALIZER_INPUT_BYTES`, `finalizerInputGuard`) no longer applies to v2 finalisers: their
  input is bounded by spill, not by a cap.
