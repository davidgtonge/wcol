# Hosting reducer v2 in the node Wasm: design

Status: approved. All four stages are done; results are under [Miniflare results](#miniflare-results).

Superseded in part by [one-host.md](one-host.md) stage 1 (2026-12-06): the `"reducer"` hint is
refused, and a job names its host instead (`"host": "v2"`, `CLICKBENCH_HOST=v2`). The v2 host
runs reducer v2 or fails planning; it never hands a job's reducers to the engine (decision 2
below no longer holds).

Names here are of their time. "v2" is this crate's `Reducer`: the crate was `wcol-reducer-v2`
and is now `wcol-aggregate`, and `wcol-engine` is now `wcol-exec` (`reducer_v2::config` is
`wcol-exec/src/tasks/reduce/config.rs`). The engine's own reducer (`AggregateOp`) has since been
removed, so every hash reducer is this one and decision 6 no longer holds: no other reducer is
left to keep. `groupSpill` is still a planner hint (`wcol-plan/src/plan/job.rs`); with it off
the planner refuses a plan that groups on reducers, each of which needs a spill target.

## Why

Nothing outside this crate runs v2. Every hash reducer runs the engine's `AggregateOp`
inside `GraphHost`, in the node Wasm, in a node Durable Object. To run ClickBench through
v2 on Miniflare (and later Cloudflare), the node Wasm must be able to run a reducer program
on v2 instead.

## What runs a reducer today

Checked in `wcol-engine`, `wcol-plan` and the TypeScript host:

- **The planner** encodes one program per reducer partition with
  `encode_hash_reducer_program(&HashReducerSpec)` (`wcol-plan/.../execution_graph/builders.rs:185`):
  `PLAN_V2`, one operator, `OP_HASH_REDUCER`, then the producer count, catalog, `group_by`,
  aggregates, `skip`, `fetch`, `rank`, the hard group budget, and, with spill on, the spill
  target and the partition. Planner hints come from the job body (`apply_planner_hints`), which
  the coordinator passes through unchanged.
- **The node DO** runs it with `runProgram` → `runStreamPool` on the engine's stream pool
  (`wcs_sp_open_graph`, `wcol-engine-v2/src/stream_pool.rs`). The pool owns fixed input slots (one per scan
  edge, 16–64 KiB) and output slots; its `Driver` is `Echo` or `Graph(GraphHost)`.
- **`GraphHost::open_hash_reducer`** (`exec/graph_host/hash.rs`) decodes the spec and builds an
  `AggregateOp`. Its spill budget is the planned target divided by `budget_share`, the number of
  tasks sharing the isolate.
- **Inputs**: a scan with a partial aggregate sends PWCL partials (`PartitionInput::Partials`);
  one without sends raw row batches (`PartitionInput::Rows`). The engine's reducer takes both.
  COUNT(DISTINCT) partials carry the counted value as an extra key part.
- **Spill**: the engine asks the host for one operation at a time through the pool, a `HostOp`
  that the Wasm hosts are told as a code and bytes (`wcol-exec/src/ffi/pool/op.rs`):
  `SPILL_OP_RUN_PUT` (a run part: object key, 1-based part number, `last`, bytes, record count),
  `SPILL_OP_RUN_COMMIT`, `SPILL_OP_RUN_READ` (key, run length, offset, length, filled into a
  slot the pool hands out). The TypeScript driver (`spill-r2-pool-driver.ts`) uploads parts in
  the background (a one-part run is a plain put, a longer one a multipart upload), and already
  reads each run's next chunk ahead. **R2 requires every part but the last to be the same size
  and at least 5 MiB** (`RUN_PART_BYTES`). There is no delete: every object under the task's
  `wcol-spill/` prefix is deleted when the task ends.
- **Records**: the record count a put carries is only R2 metadata; nothing reads it back.

## The change

One new driver in the stream pool, chosen by the program's opcode. The TypeScript host, the
Wasm exports and the Miniflare harness's plumbing are unchanged; the R2 spill driver's run
read-ahead learns to serve reads of varying length (decision 7).

1. **Program**: a new opcode, `OP_HASH_REDUCER_V2`, whose body is exactly `OP_HASH_REDUCER`'s.
   `HashReducerSpec` gains which reducer runs it; one decoder reads the body for both.
2. **Config** (engine, pure): `reducer_v2::config(&spec, budget_share) -> Result<Config, _>`.
   - Key: the `group_by` columns' catalog types give the part count, float mask and string mask.
   - Aggregates: each `AggExpr`'s kind and column, and its column's physical type, give the
     wire kind and v2's `Agg` (SUM of a DOUBLE is `SumFloat`, and so on). AVG is a SUM.
   - `Limit`: `skip`, `fetch`, `rank` as given (see decision 5).
   - Sizes: see decision 4.
   - Anything v2 cannot represent (an unsupported column type) is an error here. The planner
     never emits such a program (step 4). COUNT(DISTINCT) and approx distinct came later
     ([count-distinct.md](count-distinct.md), [approx-distinct.md](approx-distinct.md)).
3. **Driver** (engine): `Driver::ReducerV2` in `stream_pool.rs`, a translator between the pool's
   ports and v2's `Action`s and `Event`s, owning nothing v2 already owns:
   - A full input slot's buffer is lent to its stream (`input_lend`, then `Event::Poll`), which
     reads its frames in place; on `NeedInput` the driver reclaims it (`input_reclaim`), the
     start of a frame the slot's end cuts carried into the stream's carry, one frame allocated
     the first time a slot cuts one. Workers' slots, filled from RPC chunks, cut frames; native
     slots hold whole frames, so no carry is allocated. An ended port is
     `Event::InputEnded`. An absent port is `Event::InputAbsent`: a scan with no rows for a
     partition never opens that edge, and sealing the reducer marks its port absent. v2 takes
     such a stream as ended with nothing in it, and rejects one that had input
     (`StreamError::AbsentAfterInput`): only a stream that never existed may lack its End.
   - `Action::Output` is one frame of at most `Config::frame_bytes`, the slot's length, held as
     groups of v2's table: the driver encodes it straight into what is left of the output slot
     (`OutputFrame::write`), then `Event::Done`; a merging finaliser reads its groups in place
     instead (`OutputFrame::groups`). Frames share a slot, as the engine's do, and every slot
     holds whole frames: the slot is published when the next frame does not fit what is left,
     or when v2 waits on anything else, since each published slot is a round trip to the host.
   - `Write` bytes are appended to one 5 MiB part buffer, allocated at the first spill; a full part goes to the host as a
     non-last `RUN_PUT` only once more bytes arrive, so `Seal` always has a non-empty last part
     (or the whole run as one put). `Seal` then issues `RUN_COMMIT`.
   - `Read` issues `RUN_READ` with its segment's end, which bounds the read-ahead; the host
     bounds a read by the run's object. The host fills v2's own read buffer: `spill_run_read_slot` returns the buffer of the
     pending `Action::Read` (a `Poll` returns the pending action again), so there is no copy.
   - A host sees only the run bytes the reducer writes to it. The reducer keeps a run's first
     blocks in memory when `Config::block_memory` allows (0 in these programs), so a run's
     offsets start at the host's first byte, and a run kept whole in memory is never written,
     sealed or read.
   - `Failed(error)` becomes the pool's error; the run counters the host reports
     (`wcs_last_spill_runs`, …) are set from the driver's own counts.
   - Object keys follow the engine's scheme, `wcol-spill/{session:016x}/run-{id:06}.bin`, with
     the same session (partition + 1), shared as one function.
4. **Planner**: a job hint `"reducer": "v2"` sets `HashAggregateConfig::reducer`. A pure
   function decides per plan whether v2 can run its reducers: grouped, every scan sends
   partials, only supported key and value types (at most three approx distinct sketches), spill
   on. When it can, the reducers get `OP_HASH_REDUCER_V2`; the plan records which reducer ran
   (decision 2): the job record's `hashReducer`, read from the reducer programs' opcode, which
   is also how the coordinator tells a reducer task from a scan.

   v2 reads only partials, so a job that asks for v2 also makes its scans combine whenever v2
   could reduce the aggregate (`hash_scan_combines`), even a key the footer proves near-unique,
   for which the planner otherwise sends rows. The combiner's table is bounded, so this costs
   scan CPU, not unbounded memory.

   On the ClickBench catalog (the 500k sample's footer, 4 nodes) v2 ran 22 queries: Q7, Q12,
   Q14–Q16, Q30–Q33, Q36–Q38, Q40, Q41, D1, D3–D5, S3, S4, S7 and S10. With COUNT(DISTINCT)
   ([count-distinct.md](count-distinct.md)) it runs 30, and with approx distinct
   ([approx-distinct.md](approx-distinct.md)) all 33: none keeps the engine's reducer.
5. **Harness**: `CLICKBENCH_REDUCER=v2 npm run clickbench:local` sends the hint and prints
   which reducer each query used.

## Decisions (to approve)

1. **The driver lives in the stream pool, beside `GraphHost`, not inside it.** `GraphHost`
   is the engine's graph executor with its own ingress, spill bridge and phases; v2 already
   owns all of those. A third `Driver` is a translator of a few hundred lines with no second
   copy of orchestration. The FFI and the TypeScript host see the same session.
2. **`"reducer": "v2"` means v2 wherever it can run, the engine's reducer elsewhere, recorded
   in the plan.** This is plan data, decided once by a pure function and visible in the job
   record; it is not a runtime fallback (a v2 reducer that fails, fails the job). The
   alternative, failing a job whose reducers v2 cannot run, makes the ClickBench check useless
   until COUNT(DISTINCT) exists.
3. **Runs are swept at the end of the task.** The host has no delete; runs stay in R2 until the
   task's prefix is swept, as the engine's do, and the reducer discards none: a list of runs to
   discard would grow with its spills. The crate's invariant is "no run outlives the task", and
   the 1-day R2 expiry covers a host that dies. Adding a delete operation to the host is
   possible later, if R2 storage during long rebuilds matters.
4. **Sizing: the planned group target buys v2's table; everything else is fixed and counted.**
   The engine's target (16 MiB by default, divided by `budget_share`) is accounted group
   state, not its rings or merge reads. v2 gets the same: `groups`, `key_bytes` and
   `sketch_bytes` are the largest whose table fits the target (`key_bytes` = `groups` × (fixed
   key + 64) for string keys, at least one longest key; `sketch_bytes` = `groups` × sketches ×
   256 bytes, at least one longest row's sketches, measured on the 500k sample: see
   [sparse sketches](sparse-sketches.md)). The rest is fixed: `io_bytes` 256 KiB (the engine's
   smallest run read): a spill block and a read buffer, 512 KiB, and the driver's 5 MiB part
   buffer. (Until 2026-12-13, `fan_in` 16 and `max_runs` 64 bought 4.25 MiB of merge blocks:
   [partitioned spill](partitioned-spill.md) has no merge.) A stream holds
   nothing of its own until a slot cuts a frame; then one frame, at most 8 MiB with 128 inputs
   on Workers. Every task reports v2's `bytes_for`.
5. **A rank whose buffer is large is dropped by the planner.** As decision 3 of
   `limit-and-rank.md` says: when the rank's counts and keys (`Reducer::rank_bytes`) exceed
   1 MiB, the planner gives v2 no rank; the finalizer cuts the same rows from more groups.
6. **v2 needs spill on.** (No longer holds: see the note at the top.) With `groupSpill: false` the engine fails at its hard budget; v2
   would need a "never spill" mode. The default is spill on, so the planner simply keeps the
   engine's reducer when spill is off.
7. **The JavaScript host stays; its run read-ahead serves any read inside the chunk ahead.**
   The host holds edges, feeds slots, forwards output, serves spill requests, fences attempts,
   records progress and sweeps runs, none of which depends on the reducer: a second host would
   copy all of it. One change is needed. `createRunPrefetch` reads a run's next chunk only for
   a request of exactly the same offset and length, which the engine's equal chunks always make.
   v2 reads `block − keep` bytes, where `keep` is the partial record carried over
   (`run.rs:106`), so its lengths vary and nearly every chunk ahead would be wasted, a second
   GET of overlapping bytes. Instead the read-ahead serves any request that lies within the
   chunk fetched ahead (a slice of it), and fetches the next chunk from the end of the request
   at the largest length that run has asked for, so it covers the next request. For equal
   chunks this is what it does now. It gives v2 one chunk ahead per run, most of what phase 4's
   read-ahead would. The harness's `CLICKBENCH_REDUCER` is the only other JavaScript change: the
   hint already reaches the planner in the job body.

## Stages

Each stage is reviewed file by file, as before.

1. **Workspace and config.** v2 joins the `rust/` workspace and `wcol-engine` depends on it
   (v2's dev-dependency on the engine is a cycle Cargo allows). The shared spec decoder and
   `reducer_v2::config`, tested on every ClickBench reducer spec shape: the config's schema
   decodes the engine's own partials for that spec.
2. **Driver.** `Driver::ReducerV2` and the part buffer, and the read-ahead change in
   `spill-r2-pool-driver.ts` with its unit test (varying lengths hit; equal chunks behave as
   before). Tested natively by driving
   `StreamPoolSession` exactly as the TypeScript host does, with an in-memory spill host
   (the benchmark's `serve_spill`): output matches the engine's hash reducer on the same
   program, resident, spilled (several parts per run, one-part runs) and ranked; parts are
   equal and at least 5 MiB except the last; a failed spill or a corrupt run fails the pool.
3. **Planner.** The hint, the eligibility function, the opcode and the plan record. Tested on
   the ClickBench catalog: which queries get v2.
4. **Miniflare.** Build the node Wasm (size reported), then `clickbench:local` on the 500k
   sample with `CLICKBENCH_REDUCER=v2`: once as is, once with a small
   `CLICKBENCH_TARGET_GROUP_BYTES` so reducers spill to R2. DuckDB is the oracle (the 500k
   sample only).

## Miniflare results

`CLICKBENCH_REDUCER=v2 npm run clickbench:local` on the 500k sample (2 reducers, 2 scan
nodes), before scans combined for v2: every query matches DuckDB, and the 11 that got v2 (Q7, Q12, Q33, Q36–Q38, D1, D3, D4,
S3, S4) report `"reducer": "v2"`. S10 also gets v2; its answer is too large for JSON, which the
harness allows. With `CLICKBENCH_TARGET_GROUP_BYTES=65536` v2 spills to R2 and still
matches. The run found two things, both fixed:

- **Absent ports are normal.** A scan with no rows for a partition never opens that edge, so
  Q36–Q38, D1 and S3 failed on "input is absent". v2 now has `Event::InputAbsent` (step 3).
- **Spill runs were reported only when v2 finished**, after the last progress record, so
  every job showed 0 runs. The driver now reports them as each spill operation completes.

At the 64 KiB target, per reducer:

| Query | Reducer | Runs | Written | Read | Wall |
|---|---|---|---|---|---|
| Q12 | v2 | 1,463 | 8.7 MB | 9.4 MB | 2.5 s |
| Q12 | engine | 8,229 | 0.8 MB | 0.8 MB | 13.3 s |
| Q33 | v2 | 8,236 | 327 MB | 332 MB | 24.6 s |
| Q33 | engine | 46,326 | 6.3 MB | 6.3 MB | 103 s |

v2 makes a fifth as many R2 operations and finishes four to five times sooner, but wrote
about 50 times the bytes on Q33: 70 times its 4.6 MB of partials. Its table holds a few hundred
groups at this target, and at its run limit (64) it merged the oldest 16 runs. A merged run
went to the back of the queue and came round to the front a few passes later, to be rewritten
whole with a few new runs, so the bytes written grew with the square of the spills. v2 now
merges runs of like size (`spill::order_pass`): the same queries write

| Query | Written, oldest first | Written, like size | Wall, like size |
|---|---|---|---|
| Q12 | 8.7 MB | 2.1 MB | 2.4 s |
| Q33 | 327 MB | 22 MB | 15 s |

per reducer, and still match. At a 1 MiB target Q33 needs no merge before its last and writes
the same as before; Q32 writes 40 MB per reducer against 43.5, about twice what it flushes,
where the engine, which merges every run in one pass, writes 18. With runs swept at the task's
end (decision 3) every run stays in R2 until then. The engine writes tens of thousands of
runs of about 140 bytes. Neither spills at the default 16 MiB target on this sample.

### Scans that combine for v2

With the combiner rule (step 4), on the 500k sample, every query still matches DuckDB, and the
ten queries whose scans used to send rows (Q14–Q16, Q30–Q32, Q40, Q41, D5, S7) run on v2.

What the reducers receive, partials against the engine's rows: far less where keys repeat
(Q15 0.35 MB against 3.96, Q16 2.0 against 6.0, D5 0.04 against 2.2), about the same for Q14,
Q30 and S7, and more where the key is unique per row (Q31 1.2 against 0.9, Q32 9.6 against
7.0). There combining is pure cost: Q32's scans take 0.79 s against 0.10 s, peak at 46 MiB of
Wasm memory against 11.5, and run 100 ms steps against 5 ms, so the query takes 1.8 s against
0.96 s although v2's reducers step faster (0.12 s against 0.20).

At a 1 MiB group target, the same 22 queries:

| Query | v2 runs | v2 wall | Engine runs | Engine wall |
|---|---|---|---|---|
| Q12 | 7 | 0.2 s | 8,283 | 8.1 s |
| Q14 | 7 | 0.1 s | 91,344 | 92 s |
| Q16 | 21 | 0.2 s | — | timed out |
| Q33 | 49 | 0.5 s | 92,652 | 353 s |
| S7 | 7 | 0.2 s | 87,152 | 87 s |
| Q32 | 183 | 2.0 s | 367 | 1.8 s |

Every v2 query matches DuckDB. The engine's reducer writes tens of thousands of runs of about
100 bytes at small targets, which is its own sizing, not v2's. Q32, a unique key, is the one
query where v2 is no better: it writes 87 MB of runs against 36.5 (the merge rewrites above).

## Known properties

**A float SUM or AVG can differ in its last bits between runs of the same query.** v2 adds
`f64` sums in the order partials arrive (`agg::apply`), as the engine's reducer does
(`FAcc::merge` in `ops/query/batch/acc.rs`). Arrival order follows timing: `receive` takes
the next stream with a frame, and where spills fall depends on when the table fills. The
scans' own partial sums vary too, as scans claim row groups at run time (`unit-claims.ts`).
Counts, integer sums (`i128`), MIN and MAX (of floats too) and sketches are exact and
reproducible.

An exact sum was measured and not adopted: a fixed-point accumulator over the whole `f64`
range is correctly rounded and order-independent, but takes 36 row words where a float sum
takes 2 (about 6 times the table bytes for a group with one float sum), merges 8 to 10 times
slower, and needs the scans and the wire to carry it too.

## Not in scope

Containers (the native reducer binary), several spill operations in flight (phase 4), and
making v2 the default. COUNT(DISTINCT) and approx distinct came later
([count-distinct.md](count-distinct.md), [approx-distinct.md](approx-distinct.md)).
