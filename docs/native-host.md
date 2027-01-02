# A native multi-core host: design

Status (2026-12-10, local `main` after round two's B, D, F and G): the architecture stands, and
no design round is open. Stages 0 to 3 are built and tested. Stage 4 has measured its first
setting, workers. Stage 5's copies are out, but for Workers' scan reads. Native reads, spill
and sink output use local files (section 5). Stage 6 is built: a reducer's floor is its table
at its opening size, its spill block and read buffer, and each growth past it is granted from
the budget or done without. Stage 8's multiprocess
host was built and tested, then removed on 2026-12-22: nothing used it, and threads were
enough. Outstanding: stage 7, scheduler follow-ups only where measured. [Status](#status) says what is
implemented, tested and outstanding, by decision, section and stage, with today's code.

It turns the "native and distributed execution architecture" proposal (2026-12-06) into a plan
on top of the v2 host ([one-host.md](../rust/wcol-aggregate/docs/one-host.md)), and changes it
where the code already answers a question differently. Code references are to local `main` on
2026-12-10. The v2 crates have since become `wcol-exec` (tasks and the stream pool),
`wcol-aggregate` (combiner and reducer) and `wcol-parquet` (scanner); dated notes keep the names
of their day.

**CPU.** On x86-64 Linux the native host is built for x86-64-v3 (AVX2, BMI2, FMA and MOVBE:
Haswell, 2013, and later), set in `rust/.cargo/config.toml`, so its binaries do not run on older
CPUs. Build with `RUSTFLAGS='-C target-cpu=x86-64'` for one. arm64 and the Wasm builds are
unchanged.

## Status

**Implemented** means built and in `main`; **tested** names the tests that hold it;
**outstanding** is not built. Paths are under `rust/` unless they start with `src/` or `scripts/`.

| Decision | Status | Code and tests |
| --- | --- | --- |
| 1. Schedule tasks, not operators | Implemented, tested | `Task::run_until_blocked` steps one `StreamPoolSession` (`wcol-host/src/run_native/task.rs`); every job test runs whole tasks |
| 2. One runner, two executors | Implemented, tested | `run_native(exec, sources, Executor, budget, sink)`: `Executor::Single(Order)` (`single.rs`) and `Executor::Threads(Threads)` (`threads.rs`) drive the same `Task::run_until_blocked` through the `Host` trait; `executors()` in `wcol/tests/common/jobs.rs` |
| 3. Run until blocked, one mutex | Implemented, tested | `threads.rs`: one `Mutex<Guarded>` (`threads/state.rs`), changed only by the call that tells the waiting threads (`Signals::change`), a worker takes a `Task` out of its slot in the table (`table.rs`, `Table::start`); the park rule in `run_until_blocked`; `NativeError::Stalled` (`tests.rs`, `a_stalled_graph_fails_with_each_tasks_wait`). Fairness measured as idle and lock wait (stage 4); no reservation, affinity or slices |
| 4. Edges move two buffers | Implemented, tested | `edge.rs` (`edge`, `Out::moves`, `In::moves`, `Item`); pool calls `output_take`, `output_give`, `input_give`, `input_take` (`wcol-exec/src/stream_pool/mod.rs`); `edge/tests.rs` |
| 5. A transport of its own | Implemented, tested | `EdgeTransport::Thread`, `CrossSlot::Thread` from a job's `"host": "native"` (`wcol-plan/src/plan/job_plan.rs`, `apply_planner_hints`); `wiring::wire` refuses Durable Object transports; `cross_slot_edges_take_the_configs_transport`, `a_native_plan_moves_edges_between_slots_on_threads`, `graphs_the_ports_cannot_carry_are_refused` |
| 6. I/O threads | Implemented, tested | `pread` on the job's file (`Source::File`); `threads.rs` (`io`, `Host::submit`, `Threads::io_places`); reads land in the scan's own buffer (`read_lend`, `read_give_back`); claims inline (`claims.rs`, `Claims::next`); `thread_counts()` runs with read jitter and a one-place queue; `a_run_fails_with_reads_in_flight` |
| 7. Floors at open, each byte once | Implemented, tested | `run_native::check_budget`, `NativeError::OverBudget`; `run_native/memory.rs` reserves every floor before any task opens, but for scans of rows that take turns, and grants the rest (`floors_over_the_budget_open_nothing`, `a_growth_is_granted_whole_or_refused`); a reducer's floor is its opening table, its spill block and two merge blocks. Outstanding: process memory is not checked against the budget |
| 8. Placement | Implemented | `wcol-host/src/run_native/`, a crate of its own since 2026-12-26; the pool calls behind `wcol-exec`'s, so not in the node Wasm; `wcol::native_job` and the `wcol` command (`wcol/src/command.rs`) |
| 9. `Send` without `unsafe` | Implemented, checked at compile time | `assert_send` on `StreamPoolSession`, `ReduceTask`, `ScanTask` and `FinaliseTask` |
| 10. Copies before scheduler tuning | Implemented | stage 5's copies are out (but Workers' scan reads); no scheduler tuning was made |

| Section | Status |
| --- | --- |
| 1. One process, threads as CPUs | Implemented: every task of the plan opens in one process, on the thread that first runs it (`Unopened::session`) |
| 2. Run until blocked | Implemented, tested; each task's time in the ready queue is not measured yet |
| 3. Run states | Implemented, tested exhaustively: one task's slot (`run.rs`, `run/tests.rs`), and two and three tasks that share a pool (`table.rs`, `table/tests.rs`); no `Failed` state: a failure ends the run |
| 4. Edges | Implemented, tested, each buffer 64 KiB (`EDGE_BYTES`) |
| 5. I/O ownership | Implemented, tested: reads `pread` the file, spill goes to temporary files, sinks write to the caller's writer |
| 6. Memory | Implemented, tested: floors reserved at open, growths granted or spilled for (`run_native_grows_reducers_from_the_pool_and_spills_where_refused`), every aggregate finishing within its floor (`clickbench_aggregates_finish_within_their_floors`) |
| 7. Moving a session between threads | Implemented: cut-over removed the blocker |
| 8. One runner, two executors | Implemented, tested |

| Stage | Status |
| --- | --- |
| 0. Baseline | Done 2026-12-06 |
| 1. Core and single-thread executor | Implemented, tested: tier order and 20 seeds (not 50) on the fixture jobs; ClickBench queries in tier order |
| 2. Threaded executor | Implemented, tested |
| 3. Planning | Implemented, tested; floors overstate |
| 4. Measure | Workers measured at 1 to 10 threads on four files, and allocations per dispatch; the other settings outstanding |
| 5. Copies | Implemented, but for Workers' scan reads |
| 6. More memory on demand | Implemented, tested, but for a policy for small pools (early grants can leave later reducers short) |
| 7. Scheduler follow-ups | Outstanding; nothing measured needs one (lock wait under 1 per cent) |
| 8. Multiprocess host | Removed 2026-12-22; last in `dd7cd522` |

## Why

When this design began (2026-12-06), WCOL ran a query natively on one thread: `query_bench`
drove the old engine's `GraphHost`, and the v2 host's `run_native` was being built to step every
task in turn. Cut-over deleted the old engine on 2026-12-09, and `run_native` is now both
executors (section 8). The goal is the same plan, unchanged, on every core of one machine. It
should be as fast as DuckDB or faster on the queries WCOL supports, with bounded memory.

The v2 host makes that small:
- **Every task is a `StreamPoolSession`.** That is a scan task, a reducer task or a finaliser,
  each with fixed ports.
- **Every task is driven the same way:** `step(max_work)` returns status bits.
- **Workers already runs that loop as "run until blocked."** `run` in
  `src/runtime/host/stream-pool.ts` steps a session while it makes progress, serves its reads,
  spills and ports between steps, and goes idle until an event wakes it.

**The first native host is that loop on a fixed pool of threads.** It adds four things:
- a ready queue;
- a worker pool;
- buffers moved, not copied, between tasks;
- notice of finished I/O.

## What the proposal keeps, changes and defers

| Proposal | Here |
| --- | --- |
| §3 execution units: owned, resumable, Sans-I/O | **Kept.** The unit is the stream-pool task, not an operator (section 1). |
| §4 fixed worker pool, run until blocked, no time budget | **Kept** (sections 2 and 3). Affinity is deferred. |
| §5 task status, ready queue, safe notifications | **Kept,** as a pure core behind one mutex (section 3). |
| §6 scanner reservation | **Deferred:** stage 4 found idle time from uneven row groups, not starving scans. |
| §7 double-buffered edges, ownership moved, std channels | **Kept** (section 4), using the two slot buffers each edge already has. |
| §8 backpressure through bounded edges | **Kept.** It is how the ports already work. It does not by itself give fairness (section 2). |
| §9 frame, port and I/O sizes as separate settings | **Kept,** with port budgets for communication memory (section 4). |
| §10 fixed-width frames | **Done:** `native-frames.md` stage 1. |
| §11 no compression in process, LZ4 between DOs | **Done or approved:** `native-frames.md`, v2 host stage 5. |
| §12 memory redistribution | **First form planned:** a reducer asks for more before it spills (section 6, stage 6). The rest is deferred. |
| §13 cache locality | **Outstanding:** stage 4 settings, combiner table size and partitions per worker, not yet measured. |
| §14 one model, two runtimes | **Kept.** The same sessions, programs and plan. |
| §15 deterministic simulation | **Kept:** the single-thread executor with a seeded order (section 8). |
| §16 benchmark matrix | **Changed:** one setting at a time from a baseline, on larger data (stage 4). |
| §17 roadmap | **Changed:** builds on the v2 host, and removes copies before tuning the scheduler (Stages). |

## What it builds on

Checked on local `main`, 2026-12-10 (first written against `reducer-v2` on 2026-12-06):

- **`StreamPoolSession`** (`wcol-exec/src/stream_pool/`):
  - **Ports:** up to 128 input and 128 output (`MAX_STREAM_INPUT_PORTS`,
    `MAX_STREAM_OUTPUT_PORTS`). An input port's slot is `Empty`, `Free`, `Full` or `Lent`.
  - **Input on Workers:** `input_ptr`, `input_free`, `input_commit`, `input_end` and
    `input_absent`.
  - **Output on Workers:** `output_len`, `output_ptr`, `output_release` and `output_done`.
  - **Native only** (`native` feature): `output_take`, `output_give`, `input_give` and
    `input_take` (section 4), and `read_lend`, `read_give_back`, `spill_run_lend` and
    `spill_run_done` (section 5).
  - **Stepping:** `step(max_work)` returns `STEP_PROGRESS`, `STEP_RUNNABLE`, `STEP_FINISHED`,
    `STEP_FAILED`, `STEP_SPILL_EXEC` or `STEP_RESIDENT_READY`.
  - **Reads:** `read_at` and `take_read_at`. A scan's read lands in its own read buffer: lent
    natively (`read_lend`, `read_give_back`), written in place on Workers (`read_room`,
    `read_landed`). A claim's answer and a page copy's read go in with
    `complete_read_at(ticket, Vec<u8>)`. Claims are reads at `CLAIM_TICKETS`.
  - **Spill:** `host_op`, what the task waits on its host for, then `complete_spill`.
- **The Workers loop** (`src/runtime/host/stream-pool.ts`, `run`):
  - up to `STEPS_PER_RUN` (64) steps of `wcs_sp_step(handle, 100)`;
  - a read the session offers is taken, started, and stepping goes on;
  - a spill op is run;
  - on no progress, the session goes idle until `wake`, which an arriving input, a
    drained output, a finished read or a finished spill calls.
- **Every frame is cut to its slot,** so a slot holds whole frames and no frame is split across
  two (B, 2026-12-10). A frame is at most its slot and at most `MAX_FRAME`: 64 KiB of payload
  and a 32-byte header (`wcol-aggregate/src/stream.rs`). Each task encodes straight into its
  slot: the combiner (`Combiner::next_frame_into`), the reducer (`step_reduce_ports`, which
  refuses a frame larger than an empty slot) and the row egress
  (`RowBatchWcsEgress::poll_write`).
- **End of input cannot overtake data.** `input_end` refuses a slot that still holds bytes.
- **Port budgets** (`wcol-exec/src/transport/port_budget.rs`, for Workers' pools too):
  each kind of buffer has a fixed total per task, split across its ports as a power of two
  between a floor and a ceiling (`port_bytes`, `Slots::for_ports`):
  - inputs: 4 MiB, 16 to 64 KiB each;
  - outputs: 8 MiB, 32 to 128 KiB each.
- **Task memory** ([task-memory.md](../rust/wcol-aggregate/docs/task-memory.md)): one pure sum
  per task kind, each with its port slots: `reduce::task_bytes`
  (`wcol-exec/src/tasks/reduce/config.rs`: `Reducer::floor_bytes`, the spill part buffer on a
  host that takes runs in R2's equal parts, the slots), `finalise::task_bytes`, and the scan's `scan::task::task_bytes` (stage 3).
- **Scan sizing:** `scan_bytes` against `SCAN_BYTES_LIMIT` (60 MiB)
  (`wcol-exec/src/tasks/scan/program/scanner.rs`), and each combine's `Combiner::bytes_for`
  (`wcol-aggregate/src/combine.rs`).
- **The execution graph** (`wcol-plan/src/plan/execution_graph`):
  - tasks carry a `SlotId`;
  - edges carry a transport (`InProcess`, `DoRpcWcs`, `Colocated`, and
    `Thread` since stage 3) and a partition;
  - claiming scans carry `TaskWork { group, own_units }`.
  - In a hash graph, scans sit on worker slots, each reducer partition has its own slot, and
    the root has the slot after them.
- **The container reducer** (`wcol-reducer-server`) is this host with one task: its reducer
  runs alone on the threaded executor (`run_native::alone`), every edge crossing to a scan or
  to its Durable Object, and its HTTP routes are the transport that moves them.
- **Features:** `wcol-exec`, `wcol-plan` and `wcol` each have a `native` feature, which the
  Wasm builds leave off.

## The host

```text
                        ┌──────────── one process ───────────────────────────────┐
 execution plan ──────► │  tasks: one StreamPoolSession each (scan, reduce, final) │
 (same as Workers)      │                                                          │
                        │  [mutex: task slots + ready queue]                       │
                        │      │                                                   │
                        │      ▼                                                   │
                        │  worker 1..N: run a task until blocked                   │
                        │      │ moves buffers on its edges                        │
                        │      │ hands reads and spill to I/O threads              │
                        │      ▲ wake                                              │
                        │  edges (2 buffers each) · claim queues · I/O threads     │
                        └──────────────────────────────────────────────────────────┘
```

### 1. One process runs every slot; threads are its CPUs

- **The host runs a whole execution plan in one process.** It opens every task as the same
  `StreamPoolSession` Workers opens, from the same program bytes.
- **A task opens on the thread that first runs it,** outside the scheduler's lock, so tasks
  open in parallel and a worker starts on its first task as soon as that one is open. Every
  task's floor is reserved before any opens, so a graph over its budget opens nothing, but
  scans of rows alone that do not fit together take turns (section 6); edges
  are made before either of their tasks opens (section 4).
- **Slots stay plan data.** A slot is still where the plan puts a task, and on this host every
  slot is in this process. Threads are the host's CPUs, as machines are under Durable Objects. A
  task runs on whichever worker is free, so "every task executes on its planned slot" holds.
- **The unit of scheduling is the task, never an operator inside it.** A scan task fuses its
  source, filter and combiner on purpose: its rows are lent within one step and never cross a
  thread.
- **The host does not order the graph.** The plan's edges and each task's own state decide what
  can progress. The host only decides which runnable task gets a CPU. That keeps one graph
  scheduler (AGENTS.md §2) and adds no task scheduler of its own (§8).

### 2. Run until blocked

- **A worker runs a task with Workers' loop, without the yields:**
  - apply the completions waiting for the task (section 5);
  - move buffers on its edges (section 4);
  - `step(STEP_WORK)`;
  - hand any offered read or spill op to the I/O threads;
  - repeat until the park rule below holds.
- **Then it parks the task, and takes the next from the ready queue.**
- **When to park: Workers' idle rule, exactly** (`stream-pool.ts`, `run`). The status
  bits do not say it alone: `STEP_RUNNABLE` means only "not finished, failed or resident-ready",
  not "can progress". A task parks only when its last pass did none of these:
  - a step reported `STEP_PROGRESS`;
  - the session offered a read and it was taken;
  - the session offered a spill op and it was taken; while it is out, that alone keeps no task
    from parking, and its completion wakes the task;
  - a buffer moved;
  - a completion was applied.

  So a task is never parked while it could go on without another event.
- **A stall says what each task waits on** (`Wait`): an output, an input, room in the budget to
  open, or nothing the graph gives it. With no I/O out, none waits on a read, a spill op or room
  for one. Nothing is recorded as a task parks: `Task::wait` reads it from the task's ports and
  edge ends, and a scan's slot says whether it waits its turn to open.
- **A stalled graph is an error, not a hang.** If every unfinished task is idle, the ready queue
  is empty, and no I/O or completion is outstanding, nothing can wake anything. The host fails
  the job with a typed `Stalled` error naming each task's wait reason. Both executors check this.
- **`STEP_WORK` starts at Workers' 100** (`run_native/task.rs`, `STEP_WORK`).
- **Built** in `Task::run_until_blocked` (`wcol-host/src/run_native/task.rs`) for both executors:
  the wait reasons are `Wait`, and the stall check is `NativeError::Stalled`, tested by
  `a_stalled_graph_fails_with_each_tasks_wait` and `run_native_fails_a_graph_missing_a_producer`.
- **Fairness is measured, not assumed.** Bounded ports give backpressure, not fairness. A scan
  and a reducer on two threads can keep feeding each other, both runnable, while other tasks
  wait in the queue.
  - The first host has no time slices.
  - Stage 4 measures each task's time in the ready queue. **Outstanding:** stage 4 measured
    worker idle time and lock wait, not time per task in the queue.
  - If that shows starvation, the worker can put a task back on the queue after a number of
    steps. The `step` boundary already allows it, so the tasks themselves do not change.

### 3. Task states and wakeups: a pure core behind one mutex

Each task has one record of where it is in its life, its slot in the executor's table, separate
from its session. Each case holds what only it knows:

```rust
enum Life<U, T, E> {
    Unopened { task: U, queued: bool }, // not run yet: queued, or a scan that waits its turn
    Parked { task: T, queued: bool }, // no thread runs it: blocked, or on the ready queue once
    Running { woken: bool },         // a worker holds it; woken, it runs again before it parks
    Ending,                          // finished: its worker frees it
    Ended(E),                        // freed: what is kept of it
}
```

The transitions are pure functions on a slot: `wake`, `start`, `turned_away`, `try_again`, `passed`,
`failed` and `ended`.
What each makes of each state is one table, at the top of `wcol-host/src/run_native/run.rs`,
which `every_state_takes_the_events_the_table_allows_and_refuses_the_rest` checks whole. A pair
it leaves empty is a `BadTransition`, a scheduler bug reported as `NativeError::Scheduler`,
which fails the run and leaves the slot as it was.

**Built** as `wcol-host/src/run_native/run.rs`, with the table both executors own in
`table.rs`: the slots, the ready queue, each task's completions, the claim queues and the pool,
and what every executor does to them together (a wake, a start, a pass's end, a task's end, an
answer to the growths that waited). What is done as a task asks for it, a commit or a growth the
pool answers at once, goes straight back to its pass (`Host`) and never waits in the table. Any
other completion waits there for its task, and wakes it. A read that lands, or fails, for a task
that has finished is a case of its own: the table gives it back to its caller, which drops it
with no lock held, and one worker is told, as that read may be the last thing it waited for
(`a_read_that_lands_for_an_ended_task_lets_the_run_go_on`). Any other completion for one is a
`BadTransition` too. A scan that has the rows its limit takes ends with the reads it made ahead
still out, and no budget counts them: a run holds each ended scan's read window, at most 64
reads in all (`IO_PLACES`, about 128 MiB of 2 MiB reads), until they land
(`a_scan_with_its_rows_ends_while_reads_it_made_ahead_are_out`).

What a run does when no task is ready is one decision for both executors (`Table::idle`, which
counts the tasks that run from their slots): done when no task is left; wait while a task runs
or I/O is out; with neither, refuse the growths that wait, as no memory comes back for them;
and with none of those, stalled, unless a crossing end is held that may still wake a task.

There is no `Failed` state: a failed task ends the whole run. The threaded executor records the
first error (`State::failed`), sets `Signals::over` so that a running task stops after the
step it is in, and joins every thread, with the I/O in flight, before it returns. A stopped task
goes back in its slot whatever came for it as it ran, as its worker asks again, under the lock,
whether the run is over (`a_task_woken_as_it_ran_makes_no_pass_once_the_run_is_over`). A
task that fails, opening or running, goes back in its slot with its edge ends until then
(`failed`), so the first error is its own: a neighbour cannot fail first at an end gone
(`a_task_that_fails_to_open_fails_the_run_with_its_open_not_its_neighbours`).

A panic in a task, as it opens, steps or ends (its sink's flush included), is that task's error
(`threads.rs`, `caught`), and a thread the OS refuses, as a container's process limit does, is
`NativeError::Host` (`start_threads`, `start_io`). Either way the run fails and its other threads leave.

- **The transitions are pure,** and stay so whatever synchronises them.
- **One mutex guards all scheduling state together,** with a `Condvar` for idle workers:
  - every task's slot;
  - the ready queue;
  - the per-task completion queues;
  - the I/O submission queue's reservations, and the tasks waiting for room in it (section 5).

  A state change and its queue insertion happen under the same lock, so they cannot be seen
  apart. The lock is held only for these transitions, never while a task computes. Atomic run
  states, or a lock-free queue, come only if stage 4 measures contention on it.
- **A worker owns the session it runs.** Each task, its session and its edge ends, sits in the
  scheduler's table, in its slot (`table.rs`).
  - Dispatch takes it out under the lock (`start`: the slot is `Running`).
  - The end of its pass puts it back (`passed`: the slot is `Parked`), or runs it again if an
    event came meanwhile.
  - While it is out, no other thread can reach it, so no lock guards a session during a step.
- **Invariants**, from proposal §5:
  - a task never runs on two workers;
  - a task is never queued twice;
  - a wakeup is never lost;
  - a finished task never runs again.

  These are properties of the transitions and of the table, tested exhaustively on small state
  spaces: `run/tests.rs` checks every state against every event, and every sequence of up to ten
  events for one task; `table/tests.rs`
  (`no_sequence_of_events_breaks_the_table_of_two_tasks_or_three`) checks every state that two
  or three tasks sharing a pool can reach, with their growths, reads and turns to open.
- **Some scans wait for others to end.** Where a join's probe scans test for the keys that its build
  side sent (`ExecutionGraph::sent_keys`), they open once every scan of the build side has ended
  (`Waits`). Until then `start` turns them away, as it does a scan that the pool has no turn for, and
  each task that ends queues them again
  (`a_task_that_waits_for_others_opens_once_they_have_ended`). The join reads its whole build side
  before any probe row, so nothing waits for them that they wait for. What they test for is theirs
  as they open: their programs have a test for no key until then.
- **Spurious wakeups are allowed:** the task steps, makes no progress, and parks. So an event
  need not check whether the task can use it.
- **Wake sources:**
  - a buffer arriving on an input edge;
  - a buffer coming back on an output edge;
  - an end of input;
  - a read, claim or spill completion;
  - room freed in the I/O submission queue (section 5).

### 4. Edges: two buffers, moved, not copied

- **An edge is a plan edge:** a producer's output port (its partition) to a consumer's input
  port. It has exactly two buffers: the producer's output slot and the consumer's input slot,
  which the sessions already allocate.
- **Each buffer goes round one cycle:**

  ```text
  Free ──► Writing ──► Published ──► Reading ──► Free
           (in the     (in the edge's (in the
           producer's  full queue)    consumer's
           port)                      port)
  ```

  - **Each buffer starts in its own port:** the producer's output slot in its output port,
    the consumer's input slot in its input port. The consumer's first pass gives its slot to
    the edge's free queue, as it gives back each buffer it has read, and wakes the producer.
    So an edge is made before either task opens, and a producer may run, and publish its
    first buffer, before its consumer opens.
  - **Publishing:** a published buffer goes to the edge's full queue, and the producer's port
    takes a free one. Its port holds no buffer only while both are out.
  - **Reading:** the consumer's empty input port takes the next published buffer. Once it is
    consumed, the buffer goes back to the free queue.
  - **No buffer is ever in two places.** Its bytes are never copied by the host.
- **End of stream travels in order.** The full queue holds `Published(buffer, len)`, `End` and
  `Absent` items, first in, first out. `End` is queued only after the producer's last buffer,
  once `output_done` says the port is finished. The consumer applies it with `input_end` only
  when its port is empty, which `input_end` already insists on. So a reducer reads every byte
  before it sees the end.
- **The queues:** two per edge, as `sync_channel`s as in proposal §7. They are used only with
  `try_send` and `try_recv`, so a worker never blocks on one. Both executors use the same edges
  (`wcol-host/src/run_native/edge.rs`: `edge`, `Out::moves`, `In::moves`, `Item::{Published, End,
  Absent}`), tested in `edge/tests.rs`: a stream round both buffers, `End` never passing a
  published buffer, an empty stream ending `Absent`, a returned buffer waking the producer.
  - **Full queue: capacity 3.** Both data buffers can be published with `End` behind them.
  - **Free queue: capacity 2.**
  - Still only two data buffers per edge.
- **Four Rust-only stream pool calls**, under the `native` feature and not in the Wasm FFI:
  - take a published output buffer;
  - give an output port a free buffer;
  - give an empty input port a published buffer and its length;
  - take a consumed input buffer.

  Built (2026-12-10): the calls are not in the node Wasm, which is 870,385 bytes (341,890
  gzipped) after B's serialization work.
- **One buffer size for every edge.** Workers sizes a scan's output slots and a reducer's input
  slots separately, because it streams bytes between them. Moved buffers must be the same size,
  so every native edge's are 64 KiB (`port_budget::EDGE_BYTES`). Frames are cut to it, so
  whatever a producer writes fits, and all of a task's edges agree
  (`each_edges_two_ends_are_one_size`, `many_reducers_carry_their_widest_group`,
  `many_scans_carry_their_widest_group`).

  Until 2026-12-23 an edge was the smaller of its two ends' port-budget shares, or the
  producer's least frame if that was more. Past 64 scans this refused queries on full hits. A
  scan that fed reducers of 64 inputs and of 65, as a COUNT(DISTINCT) beside other aggregates
  has it do, had edges of 64 and 32 KiB. And ClickBench's Q22, whose two text minimums may take
  32 KiB, had no room left for its group key.
- **Memory grows with a task's edges:** 128 KiB an edge, its two buffers.
  - At the proposal's example (10 scans, 64 reducers) all edge buffers take 80 MiB, as before.
  - At 128 x 128, the most a plan has, they take 2 GiB, where the shares gave 1 GiB. Only a host
    of more than 64 threads plans so many scans.
- **Four sizes stay separate:**

  | Setting | Controls | Where it is set |
  | --- | --- | --- |
  | Frame size | encoding and decoding granularity | at most the edge's buffer, and at most `MAX_FRAME` |
  | Port buffer size | communication capacity, buffer moves per byte | `EDGE_BYTES`; a sink's, its port budget |
  | Batch size | cache locality, SIMD | the scan program's batch rows |
  | Read size | storage throughput | the scanner's `read_bytes` |

  - **A larger port buffer holds more frames.** It does not make frames larger: a 256 KiB
    buffer holds about four 64 KiB frames.
  - **Each step publishes what its slots hold,** so a larger buffer fills only when a task
    writes more than a buffer's worth in one step. Stage 4 measures port size separately from
    everything else, by counting buffer moves per frame. **Outstanding:** buffer moves are
    counted (`edge_moves`), but port size has not been varied yet.
- **Decided (2026-12-10), restating the rules above as the contract every host keeps:**
  - **Each edge has exactly two buffers.** The edge's queues and the two tasks' ports hold
    ownership of them, never copies.
  - **Capacity is 64 KiB** (changed 2026-12-23; before, the smaller of the two ends' budget
    shares, or the producer's widest indivisible frame if that was more).
  - **Four settings stay separate:** frame size (serialization granularity), buffer size
    (communication capacity), batch size (locality and SIMD) and read size (storage
    throughput). A buffer may hold several frames, but each whole frame fits in one buffer, so
    the frame cap follows the edge.
  - **A value whose size is not known at open fails typed when it cannot fit,** never cut or
    split: a group key one byte longer than its edge's frame fails the run with the combiner's
    or the reducer's `KeyTooLong`, and one that just fits arrives whole
    (`a_group_key_over_the_scans_edge_fails_and_one_that_fits_arrives_whole`,
    `a_group_key_over_a_reducers_edge_fails_and_one_that_fits_arrives_whole`). Sketch states
    have a bound known at open (`MAX_SKETCH` each), so they are sized then: a reducer's edge
    floor holds its widest group, and a slot too small for a combine's is refused at open
    (`Invalid(FrameBytes)`). A row longer than a slot's payload is refused by
    the row codec, which gives the row's bytes and the most a frame holds.
- **How each host implements an edge,** all with the Free → Writing → Published → Reading →
  Free cycle and the same pool contract:

  | Host | An edge is | Status |
  | --- | --- | --- |
  | Single-threaded (`Order`) | its two buffers, whose ownership moves between the ports and the edge's queues | Implemented, tested |
  | Threaded (`Threads`) | the same, through two bounded queues (`sync_channel`, `try_send` and `try_recv` only) | Implemented, tested |
  | Reducer server (`alone`) | each process keeps one of the two buffers; a scan's stream arrives over HTTP into the buffer the reducer's input port gave back | Implemented, tested |
  | Durable Objects | a bounded stream over RPC (`DoRpcWcs`), from the producer's output slot into the consumer's input slot | Implemented (Workers) |

  The reducer server runs its one task on the threaded executor, which takes its edges' events
  on one more thread and counts the ends that may still wake the task.

### 5. Reads, claims and spill: I/O ownership

- **Status:** built and tested, in `threads.rs` (`io`, the submission queue in
  `State::submitted`, `Threads::io` and `Threads::io_places`) and `Task::run_until_blocked`
  (`Host::submit`, which takes the read or spill op once it has a place). Spill puts and reads
  moved to the I/O threads on 2026-12-12 (workstream E, part one).
- **Workers never block on reads or spill.** Reads and spill puts and reads go to one small
  pool of I/O threads (`Threads::io`, at most sixteen by default since 2026-12-14, four before,
  `IO_THREADS`, which records the measurements; `native_bench --io`)
  each started when an op finds none idle (`IoThreads::grows`),
  through one bounded submission queue (`IO_PLACES`, 64). The task that offered the op waits
  on it, and the worker runs another ready task; the completion queues the task again.
- **A place in the queue is reserved before the request is taken.** Under the scheduler's
  lock, the worker reserves a place, then calls `take_read_at` (or takes the spill op), then
  fills the place. No other worker can take the place in between. All three are one call,
  `Host::submit`, given the taking as a closure, so no place is reserved and left unfilled.
- **A full submission queue does not block the worker.** If no place is free:
  - the worker does not take the request, so the session keeps offering it;
  - under the same lock, it records the task as waiting for room;
  - the task parks.

  A place freed later wakes every waiting task. If the place frees between the failed
  reservation and the park, the wake finds the task `Running` and marks it `woken`, so the end
  of its pass (`passed`) runs it again. No wakeup is lost.
- **Completions go to a per-task queue and wake the task.** The worker that next runs the task
  applies them before stepping: `complete_read_at`, `complete_spill`. An I/O thread never
  touches a session.
- **An I/O operation owns the memory it uses.** The buffer moves out of the session with the
  operation, and back with its completion, so nothing is copied and nothing is shared.
  - This is what lets reads land in a scan's own buffers, and spill go from and to a task's
    own blocks, without any part of the task being touched by another thread.
  - A failed or cancelled job still waits for its outstanding I/O before it returns.
- **Reads:** `pread` on the job's file (`Source::File`), on an I/O thread, or inline on the
  single-thread executor. The scanner's read window bounds how many are in flight, as on
  Workers.
  - A scan's read lands in its own read buffer: the session lends it with the read
    (`StreamPoolSession::read_lend`), the I/O thread fills it, and the completion gives it
    back (`read_give_back`), so the host copies nothing (copy 1). Only a page copy reads into
    no buffer of its own, and none runs as a native task (an export joins its files itself,
    below): a read with no buffer lent fails the run.
  - The bins open the file and read its footer once, from its tail. Nothing reads the whole
    file. `Source::Memory`, bytes already in memory, is a test fake, behind the feature `test-support`.
  - An I/O thread that panics fails the run as a failed read: its place comes back and its
    task wakes (`threads.rs`, `io`).
- **Files elsewhere** (2026-12-24): a file in S3 or at a URL is a `Source::Remote`, whose bytes a
  `RangeRead` gets, `wcol-remote`'s `RemoteFile` for the `wcol` command. Its reads are the ones a
  local file would have, on the same I/O threads and into the same buffers, so they count in the
  same floors. Two numbers differ, as such a read waits for a
  server and not for this machine:
  - up to `REMOTE_READS` (64) I/O threads, started when a read finds none idle, and no more than
    `IO_PLACES`;
  - up to four scans a worker, within what the memory holds (`native_job::remote_scans`): a scan
    has two reads of its window in flight, and more scans are how more are.

  Without a file elsewhere the command makes no client, reads no setting and starts no thread
  for them.

  A file is opened by its last 64 KiB, in one request. Where a whole column chunk lies in those, as
  all of a small file does, the command and the library keep them, and a read inside them asks for
  nothing. They count in the query's memory, and a query of over 64 files keeps none. The server
  keeps none either: its cache has a small file whole from the first read of it.

  Every request for a file's bytes asks for the version that its footer came from, and a file with
  neither a strong ETag nor a time is refused, as nothing could tell that it changed. Where it has
  both an ETag and a time, both must stay the same.

  Now and then one answer comes at a trickle, or stops in the middle, while the others come at full
  speed, and the query waits for it. The client drops such an answer and asks for the bytes that
  have not come, of the same version (`traffic.rs`). What counts as such:
  - At the mean pace of the other requests of the same host, over the time that it has been open,
    it would have over eight times what it has, and over 128 KiB. There are at least four others.
  - It has come for a second, and at its own pace the rest would take over a second more.

  So on a slow line, or from a slow server, nothing is asked for again. An answer's rest is asked
  for at most twice, and the last one is left to come however slow it is. The command says how
  often it did this, if it did. Any other failure in the middle of an answer also asks only for the
  rest.
- **Claims:** answered by the worker between steps, from one queue per claim group, seeded with
  each scan's `own_units` (`claims.rs`, `Claims::next`; built). A scan that runs out takes another scan's units in its group, as the
  coordinator's queue lets it. A group is the scans of one file, or here all of a table's: each then
  lists every row group of the table, so not where the list would be over 1 MiB a scan, nor where
  the scans have under 64 MiB each (`sharing` in `wcol-plan`'s `plan/scans.rs`). A claim needs no I/O, so it is not sent to an I/O thread.
- **Sinks:** a task with no outgoing edge writes the run's output on port 0 (the finaliser's
  rows, a row scan's rows, or a Parquet export's bytes) to a writer the caller gives
  `run_native` for it (`sink: impl FnMut(u32) -> W`, `W: Write + Send`).
  - Each published output buffer is written and released at once, so no sink grows a buffer of
    its own. The writer moves with its task, is flushed when the task ends, and comes back in
    `SinkOutput { task, out }`.
  - A writer that fails with a `WcolError` in its `io::Error` ends the run with that, whole
    (`NativeError::Sink`). Any other `io::Error` is storage that failed, which may be tried again.
  - It writes on the worker. `native_job` gives a `Vec`, since a JSON root is decoded whole.
- **Parquet files** (`wcol::export`, `wcol --output`): the last graph of a job whose output is
  `parquet`, planned as Workers plan it, each of its sinks writing to a file.
  - **Whole or not there.** Each task that writes has its own file, in a hidden folder beside
    the target (`.<name>.wcol-<pid>`, `Unfinished`). Only a whole export gets its target's name:
    a file by a hard link, which fails on a name taken, and a folder by a rename once nothing has
    the name. An empty folder, or on Windows a file, that takes it in the instant between is
    replaced. A failure removes the hidden folder, and so do `--timeout`, Ctrl-C, SIGTERM and
    SIGHUP in the command, but for one that it was started to ignore, as SIGHUP under `nohup`.
    SIGKILL and a power cut leave the folder. A
    later run with the same process id, as in a container, keeps it and adds a number to its own
    (`-1`), up to ten: past that the export is refused, so that they do not fill the disk unsaid.
    Nothing is synced, so a power cut soon after may still lose a finished export.
  - **A folder's files** are `part-00000.parquet` on, in the order of a sorted export's rows, or
    in a folder for each `partitionBy` value (`export/split.rs`). It has no manifest: once it has
    its name, every file in it is whole. A sorted export has a range worker, and so a file, for
    each thread, as far as its rows and the workers' sinks fit the budget, the sinks in a quarter
    of it (`range_sort::shared_partitions`). A key of few values has fewer: a value's rows are all
    one worker's. A number without footer bounds, as a `DOUBLE` of a file WCOL wrote, splits no
    rows. Sorted by an integer and then by one, the rows split by the integer, if the budget has
    room for them all in one worker beside the others' sinks, as one range may have nearly all of
    them, and the footer tells their bytes: not those of a computed text, nor of texts in a
    dictionary (`range_exchange_for`). Else one worker sorts them all.
  - **One file from several tasks** (`export/join.rs`): once all have ended, the workers copy the
    other tasks' pages after those of the first one's file, 1 MiB at a time and none decoded, and
    one footer places every row group, by the plan of a bucket export's concat
    (`concat_program`), made a part at a time, as a part's plan takes several times its footer. It
    keeps each chunk's statistics. Until it ends, the disk holds the other tasks' pages twice.
  - **Dictionaries** (`wcol-parquet/src/writer/dictionary.rs`): rows that gather in a row group go
    to a dictionary a column, a run of held rows at a time, for as long as it and its ids take
    less than half the plain values, and it no more than a quarter of the row group's bytes. The
    chunk then goes on in plain pages. A column that reaches the sink as ids keeps its own
    dictionary; where the next rows come with another, as each batch of a join's does, a row group
    of under 8,192 rows goes on with plain values, and a longer one ends.
  - **Memory:** a scan's sink holds at most a row group's encoded pages and dictionaries, 16 MiB,
    and a quarter as much of rows and a batch: less within a small budget (`export_format`), and in a partitioned
    export 16 MiB of rows. A task that writes a step's table holds a quarter as much of rows too
    (`table_format`), so at most 4 MiB, and starts a row group each time. So an unordered export needs no more memory for more rows, but for the
    file's footer, which grows with each row group's columns and is held until the end, uncounted.
    Its scans take turns where they do not fit together, and wait for room for a large page or
    long text, which a small budget may still refuse
    (section 6). A sort holds its rows, as it does for a JSON answer, and spills none.
- **Spill:** reducer v2's three spill ops (`HostOp::Put`, `Commit` and `Read`) go to files. The
  R2 pool driver is told the same ones, as codes, so v2 sees no difference. A file takes parts of any
  size, so the host opens each session with `RunParts::Any` (`wiring::Sizes`, which its floor
  is counted from too): each of the reducer's writes is a part, and there is no 5 MiB part
  buffer, which R2's equal parts need (`RunParts::Equal(RUN_PART_BYTES)`, which Workers pass). Tested
  by `run_native_runs_a_hash_job_to_its_gathers_rows`, `run_native_reads_long_spill_runs_back`
  and `a_spilling_reducer_on_a_file_host_puts_each_write_as_a_part`.
  - Each task that spills appends its runs to one temporary file under `TMPDIR`
    (`run_native/spill.rs`). A task writes one run at a time, so a run is one extent, read back
    by offset.
  - A put writes the task's part from where it lies in its spill block, and a read lands in the
    task's read block: no copy.
  - Both run on an I/O thread, as buffered `pwrite` and `pread` with no `fsync`
    (`spill::SpillIo`), or inline on the single-thread executor. The worker plans the op, its
    file and offset, under the task (`Spill::put`, `Spill::read`), and moves the block out of
    the session into it (`StreamPoolSession::spill_run_lend`, `RunBlock`). The completion gives
    the block back as the op is done (`spill_run_done`): until then the session steps nothing
    that uses it, and a task has one spill op out at a time. A commit needs no I/O, and
    completes on the worker.
  - Under a cgroup's memory limit each write to a file, a spill's or an export's, waits until the
    disk has that file's pages if the disk is far behind (`file_at::keep_pace`): if pages it has
    yet to take hold over an eighth of the limit. They count towards the limit and none can be
    dropped before the disk has it, so beside a budget of three quarters of the limit they could
    fill the rest, and Linux kills the process: v0.2.1 on Q32, within 512 MB and 1 GB, on a busy
    disk. To read the count, from `memory.stat`, also makes Linux sum it at once. Linux slows a
    fast writer by that sum, which can be seconds late.
  - A task's file is created by the first put that reaches an I/O thread, and has no name once
    it is open (`file_at::temp_file`): it goes when the task ends, and when the run fails or its
    process is killed. A task that never spills creates nothing.
  - The time each op is out, from its submission to its completion, is summed as the run's
    `spill_wait` (`native_bench`'s `spill_wait_ms`).

### 6. Memory: a floor reserved at open, more on demand, each byte counted once

- **Status:** the floor check is built: `run_native::check_budget(exec, executor, budget)` sums every
  task's floor before any task opens, and refuses a graph over the budget with
  `NativeError::OverBudget { floors, budget }` (`a_graph_over_the_budget_is_refused_with_its_floors`;
  `wcol --memory`). Grants are built, merge fan-in included (stage 6, below). Engine memory is measured as the
  allocator's peak above the run's start (`alloc_track`, `native_bench`'s `peak_bytes`), and a
  counted run checks every reservation against it (below). Process memory is reported apart
  from it (`native_bench`'s `counted.process`, below). Until stage 6 the floors were up to ten
  times what tasks opened with, on 500k at four workers (Q8: 521 MiB of floors, a 56 MiB peak),
  as a reducer's counted its group table at its planned target. It counts the table at its
  opening size now, as below.
- **The host has one budget,** given or detected. Before opening any task, it sums each task's
  floor once, as the task's own sum gives it, with its session's own structures, a constant
  and an amount a port (`run_native/floors.rs`: `floor`, `SESSION_BYTES`, `PORT_BYTES`):
  - a reducer: `reduce::task_bytes`, its buffers with its table at its opening size, its spill
    block and read buffer (`Reducer::floor_bytes`), 512 KiB at today's 256 KiB blocks, and its
    port slots; natively no part buffer (stage 5's `RunParts::Any`), which on R2 is 5 MiB a
    reducer, 640 MiB at 128. Each growth of its table past that is granted (below), up to
    `Reducer::bytes_for`;
  - a scan task: `scan::task::task_bytes`: its source, its program's row-group chunks and the
    footer it reads them by (`source_bytes`: 48 KiB for one column of full hits' 226 row
    groups, 76 KiB for two), `scan_bytes`, its combiner's `bytes_for` and keying workspace
    (`combine::keying_bytes`) or its row output's rows (`row_output_bytes`), and its output
    slots. A top-k's floor is its own structures and room for its rows with no strings
    (`top_k_room`); it copies each row it keeps out of its dictionaries, so the scanner lends
    them rather than copying them, and asks a grant when its rows' strings outgrow its room.
    Without a top-k, the floor holds a batch of rows with the scanner's string buffer for
    their text; a batch's text is bounded only by the pages that lend it, many batches'
    worth, so a batch whose text needs more asks a grant before it is copied
    (`OwnedWcolBatch::text_bytes`, `RowOutput::take`), counting a dictionary column's entries
    too, as the row stream may send them as plain values, and as many times over as its sink
    holds it (`RowSink::text_copies`);
  - the finaliser: `finalise::task_bytes`, a merging one's reducer floored as a reducer's, a
    rows one's slots, the rows of one slot decoded and copied once by a step
    (`rows_held_bytes`, at most `DECODED_PER_FRAME_BYTE`, nine, times the slot), and its
    sink, client JSON's text among it (two output slots). It reads a slot at a time and
    sends its rows on before the next. A rows finaliser's program carries neither its rows'
    width nor its producers' dictionaries, so the rows a sort or a late read's join holds past
    those, the two copies it makes of them and its order of them at the end, and twice the
    dictionaries its ports keep for rows to come (a table's room, `dictionary_bytes`), are
    granted as they arrive (`Rows::held`): it reads on only once they fit. A merging one that
    sorts under a limit cannot spill the groups it keeps, so its floor holds room for all the
    limit would keep (`values::sort_room`). The limit is often a cap on an answer's rows, which
    few answers fill, so a graph that only this room puts over the budget still runs, with what
    the budget has left as the room, and asks a grant for each group past it
    (`floors::reserve_to_run`, `SortRoom`). The groups' tables are left no share then, as they
    can spill. `check_budget`, which decides whether to plan fewer tasks, counts the whole room:
    a graph is cut only where no plan has room for all of it. A merge into Parquet is never cut,
    as its floor also holds a row group;
  Refused a grant, a window's rows spill (`RowSpill`): those held go to a run in 16 parts by a
  hash of the columns every one of its windows partitions by, and once its producers have ended,
  each part is read back, its windows computed and its rows sent before the next. A part refused
  room is split again by the hash's next digit. Those rows ask for room for all of their copy too
  (`Tail::copied`), though the task allocates one column of it at a time: gathered from thousands
  of small batches, they stay resident until the last column has gone and mimalloc gives its pages
  back. Uncounted, 7 million rows of a 1.5 GiB budget passed a 2 GiB cgroup, which stopped the
  run. Gathering a few batches at a time and giving pages back after each holds the rows once,
  but it takes both, and the engine does not know its host's allocator. A join task's rows spill the same way by its
  key's hash: refused room for its build rows or their table, it writes those, the build rows
  still to come and then all its probe rows to the same 16 parts, and joins a part at a time,
  build rows first. One that is granted its room spills nothing. Its blocks are in the task's
  floor, so it can spill whatever it is refused. As it spills only once refused, it would leave none of the pool
  to the scans that feed it, whose text has nowhere to spill: a growth for rows that may spill
  leaves them a quarter of their floors, or half the pool if that is less (`Pool::grant`). It
  leaves each other task that spills room for a run too, 4 MiB or an even part of a quarter of
  the pool (`Floor::run`). Before, most of 16 windows over a billion rows took 600 MiB each and
  one that asked late had 128 KiB: it spilled a slot's rows at a time until the list of its runs
  outgrew its floor, and failed the run
  (`a_task_that_spills_has_room_for_a_run_whatever_its_neighbours_took`). A sort's rows, a
  window's with no such columns, and a part whose rows (a join's build rows) all have one hash
  have nowhere to spill, so there a refused grant fails the task (`spill::Room`).
- **Edges are not counted again.** An edge's two buffers are its producer's output slot and its
  consumer's input slot, already in those tasks' sums. A host's spill part buffers, where it
  has them, are already in `task_bytes`.
- **The host reserves what no task owns,** with the floors (`Memory::host`, `host_bytes`):
  each task's program and scheduling state, and each edge's channels, about 0.3 MiB at 16 workers,
  its I/O submission queue's places, and the sets that scans test for, each once however many scans
  share it (`set_bytes`): a scan opens from its program as planned, not from a copy of its bytes.
  Its queues carry only tasks' buffers: a read lands in its scan's own, and a spill op goes from and
  to its reducer's own blocks.
- **A counted run checks every reservation.** Each task's heap is measured around its own
  calls (open, steps, completions), as edge buffers move between tasks in host code, and
  checked when it ends against what it held: its floor, its grants and the most temporary
  bytes it held at once (`Pool::ended`). Past it, the run fails with `NativeError::OverHeld`.
  `native_bench` fails a job whose engine peak passes what its graphs reserved, and reports
  each task's heap and holding (`task_heap_bytes`, `task_held_bytes`). Timed runs count
  nothing.
  `memory_fuzz` (`rust/wcol/examples/memory_fuzz.rs`) holds random queries over random files to
  the same checks, each at about the least budget that answers it, and to their answers with no
  budget: `cargo run --release -p wcol --example memory_fuzz --features
  native,alloc-track-native -- --seconds 60`, then `--seed N` to run a failure again.
- **A graph whose floors leave too little room is planned again with fewer tasks** (`fewer` in
  `rust/wcol/src/native_job.rs`). Before each of a job's graphs runs within a budget, `check_budget`
  sums its floors, unless no stage but its scans has a second task: such a graph cannot shrink.
  With two tasks a stage or more, they must leave an eighth of the budget for tasks to grow in
  (`room_to_grow`), the part scans take turns to leave. Without that rule, a join ran as one task
  within 156 MiB and as two within 160, whose floors left 4 for a page of long texts that needed 7:
  it was refused with more memory than answered it. Refused, a graph is planned with at most half
  as many joins, reducers and finalisers a stage as its widest had (`plan_next_within`), until one
  has room, one task is refused, or fewer made the sum no lower. More rows then go to each task,
  which spills what it has no memory for; a sorted export's range workers, or its root, spill
  nothing, and one of more rows than fit is refused as it runs. A graph with room is checked once
  and is the plan it always was. One that fits without it still runs where fewer tasks would need
  as much. Where none fits, the last is run: with less room for a sort under a limit if that is all
  it is over by (above), and else refused with its own sum. A count the job fixes (`hashReducers`)
  stays, and so does the count of scans.
  - **Steps that only save time are given up last:** the sets that joins imply, the small tables that
    scans look rows up in, groups made before a join, and the ids of the groups that a LIMIT keeps.
    They take memory, and may compute of rows that the query's joins drop, where a text may be no
    number. A job that has a step fail for either with them, or whose last graph has no room for its
    floors, runs again from its first graph (`run_steps`): without the step that finds a LIMIT's ids,
    if it had one, which alone may need more than the query does, and then with none of them. Which
    steps a job has depends on them, so the rows that steps gave with them fit no plan without. A last graph that runs out part-way is refused, as its rows may have been
    given out: within a few MiB of the least memory, a query may need more with them.
  - **The keys a join's build side sent** ([section 3](#3-task-states-and-wakeups-a-pure-core-behind-one-mutex))
    are given up before that, and plan nothing anew: where the floors fit only without them, the same
    graph runs, and its probe scans send every row
    (`a_join_without_room_for_the_keys_sent_runs_without_them`). They are counted twice, as the scans
    of the build side add to them and as the others test for them.
  - **So a plan depends on the memory,** and with it what the number of tasks may change: which rows an
    unordered `LIMIT` keeps, the last digits of a sum of floats, and how many files an export to a
    folder has. `GraphRun::most_tasks` and the `wcol` command's last line say when it happened.
  - **Only this host does so.** Workers and the browser plan a graph once.
  - **The eighth is no promise.** What cannot spill and needs more than is left when it asks can
    still be refused, by a budget larger than one that answered: a page larger than the eighth,
    the copy of a batch's texts an export makes (`RowOutput::offer_from`), or a sorted export's
    rows.
- **A join has tasks for the threads it runs on** (`join_task_count`). It needs one for each 8
  million rows of the side it probes with, and gets one for each 256K, up to the threads: past
  them, tasks only take turns. A budget that has no room for them takes fewer (above). **So a plan
  depends on the threads too:** what the number of tasks may change (above) may differ between two
  machines, or two `--threads`. The host says how many it has as it plans
  (`PlannerHints::threads`), and Workers and the browser say nothing.
- **A window has a task for each 2 million rows** (`window_task_count`), however many threads there
  are. A task under a rank's limit cuts the rows it holds as they come, and every scan soon waits on
  it, having two buffers for each task: of few large tasks one cuts at a time, the other threads
  idle ([diary](diary/experiments/window-task-count.md)).
- **The planner sizes a graph to the host's budget** when the job carries it (`memoryBytes`,
  which `native_bench` and `wcol --memory` set; `PhysicalPlannerConfig::within`): no more
  reducers than the budget holds tables of their 16 MiB target, no more partitions written as
  Parquet shards (a CTE's table, a grouped export) than the three eighths the scans leave hold
  the shards' sinks, about 85 MiB each (`max_shards`), and the scans' floors within five eighths
  of it, evenly between a graph's scans (`GraphMemory::scans`), or each of a read-back's scans
  within what its scans may take together (below). A scan whose
  floor at its scanner's own limit (60 MiB) passes its share gets the largest limit, in whole
  MiB, at which it fits, its read window shrinking with it (`fit_scan`). Natively the read
  window is two reads of 2 MiB (`ReadWindow::NATIVE`), not R2's eight: a `pread` of the local
  file needs no more ahead, and each read is 2 MiB of floor. Those bytes are split into a
  buffer for each column the scan reads and one more (its `ahead`, at most eight
  buffers): in two buffers, a scan of more columns dropped buffers it had read and read them
  again (Q22 read 8.6 GiB, 5.6 in five buffers). A read-back, which takes a few rows' pages of
  each chunk, keeps two. A scan reserves its dictionaries what they likely need (below), never
  their footer bound (`wanted`): Q18's bound reserved 21 MiB where it used 7. Together these
  took Q18's floors at 768 MiB on four threads from 425 to 327 MiB and its splits from 447 to 354. At a few GiB nothing changes: the 43
  ClickBench plans at 12 GiB are those planned without a budget. At 256 MiB on four threads
  every one plans within it (`full_hits_plans_within_256_mib`), Q28's floors at 196 MiB where
  they were 753. A page or a dictionary its scanner's room does not hold asks the host for the
  rest as a grant, up to the footer's bound, and the scan goes on from that page (`ScannerRoom`).
  The pages' room at least doubles, so a scan of many large pages moves them few times.
  DuckDB writes a chunk's texts in pages of up to 100 MiB, past any scan's floor. Refused, the
  scan fails, and says how much it lacked (`Shortage`); in a graph of
  rows alone it first waits (below). The footer bounds a page
  by its whole chunk and a dictionary by what its page could decompress to, five to a hundred
  times what ClickBench's file holds, so below the bounds a scan is sized for what its columns
  likely need: a page and a dictionary page each of at most 2 MiB, twice the writers' default
  (`size_scan`). It keeps as many read buffers as leave its pages and dictionaries that; its
  pages take at most half the room but leave the dictionaries theirs, and with less room
  than both the two share it in proportion. On full hits Q18 and Q22, whose user ids'
  dictionaries went short at 192 MiB with the room split in half, fit at 192. Below the bounds
  no plan can promise a page fits: the footer gives no page sizes.
- **Scans of rows take turns when they do not fit together** (`Pool::open`). A graph of scans
  and a finaliser of rows has no table: nothing in it spills, and its scans need not run at
  once. Where their floors would leave less than an eighth of the budget free beside those of its
  other tasks and the host's structures (`ROW_SCAN_EIGHTHS`), the host reserves the room and not
  the floors: a scan's floor is reserved when a worker first runs it, and a scan there is no
  room for is queued again when a task ends. The eighth holds the rows the root asks for. The
  other tasks' floors once came out of it: at 256 MiB two window queries over full hits, with
  100 and 117 MiB of those, had nothing free and failed at their first growth
  (`room_to_grow_is_kept_beside_large_roots`). Such a graph is refused only if its largest scan
  does not fit beside its root and every other scan's output slots. A row top-k's read-back is this graph, a scan or more for each of its column
  groups, so each is planned as if alone in the seven eighths (`GraphMemory::row_scan`), as is a scan that
  writes its own Parquet file. Sharing them
  out instead gave each scan less than its pages: Q23's nine groups on ten row groups of hits
  had 0.7 MB for WatchID's 1 MiB pages at a 128 MB budget, and it failed when one came. A scan that takes a turn first has mimalloc give back what ended tasks
  freed (`alloc_track::give_back_freed`), which it otherwise keeps for a second: at a 104 MB
  budget and two threads Q23's anonymous memory reached 162 to 183 MB, and 80 to 88 with it.
  A budget that holds every scan at once plans and runs as before.
- **Such a scan waits for room to grow** (`Pool::grow`). It has nowhere to spill, so a refusal
  fails the run, though the scans beside it may hold what it lacks only while they move a
  buffer. Its growth is answered once a task has grown or ended and it fits, and is refused only
  when no task runs that could give memory back. Where the eighth kept for growths lacks room,
  it may have what the scans' seven eighths have left (`Pool::lent`), and no other scan opens
  while it waits. Before, a larger budget could fail where a smaller one ran: 500k rows of
  ClickBench's hits, 105 columns, to Parquet on four threads ran at 512 MiB, one scan at a time,
  and failed at 1 GiB, where three scans of 258 MiB shared 128 MiB to grow in and each asked for
  59 at once (`a_larger_budget_refuses_no_export_that_ran`). And 2M rows with pages of 34 MiB,
  which DuckDB wrote, failed at 1 GiB with 119 MiB of the scans' room idle.
- **A scan of any graph waits so** (`ScanFloor`), beside reducers or joins too: only the room
  for turns is for graphs of rows alone. A FULL JOIN of 500k rows with four scans a side, each
  asking for up to 7.7 MB of text, was refused on four threads whenever every scan held its
  text at once: in most runs with 48 MiB past the floors, and in every run with 32. It now runs
  with 24, as the scan with no room waits for one that ends
  (`a_scan_beside_a_join_waits_for_the_text_another_scan_holds`). What a join or a window was
  granted stays with it, so scans that all wait are still refused.
- **A scan opens beside another only where one could still grow** (`Pool::left_by`). Scans that
  all wait for room are all refused, since none can end. So past the first, a scan opens only if
  what is left holds the most any scan has asked for past its floor, and no less than half a
  floor, as scans open before any has asked: 2M rows that DuckDB wrote asked for two fifths of
  one. Before, four scans of long text that each asked for 18 MiB ran at 40 to 112 MiB and from
  136, and failed at 120 and 128, where two opened with 15 MiB left. This is an estimate, not a
  promise: where scans ask for more than half a floor, or for more than those before them did,
  an export may still fail at a budget above one where it ran. Texts of 10 KiB, which ask for 60
  MiB past floors of 57, ran at 128 to 152 MiB and failed at 160 to 184.
- **A plan over budget is a typed error.** Nothing falls back, and the host shrinks nothing to
  fit.
- **Two measurements, reported apart:**
  - **engine memory:** floors plus grants, which the host checks and must never exceed;
  - **process memory:** engine memory plus thread stacks, allocator overhead, runtime metadata
    and everything else the process holds, as the OS reports it.

  They differ, and both are reported. Only engine memory is a budget. `native_bench`'s counted
  run samples the process every millisecond (`counted.process`). Process memory is the
  physical footprint: its peak, and the engine's bytes there, whose difference is the margin
  (the process before the run, allocator overhead and stacks, less engine memory not yet
  touched). Resident pages are reported beside it, with the reclaimable pages at their peak,
  resident less footprint: on macOS resident does not fall when the engine frees, because the
  allocator marks freed pages reclaimable and the OS takes them back only when it needs them.
- **The allocator is mimalloc.** `wcol` declares it, and the counting
  allocator (`alloc-track-native`) wraps it, so `native_bench` times and counts the allocator
  the binaries run. It keeps the pages it frees for its next allocations, where glibc's malloc
  unmaps a large block on free and faults fresh pages in for the next. Engine memory and every
  count of work are unchanged to the byte, so the budget's grants, refusals and spill are
  too; process memory is higher. On arm64 Linux, at four threads (2026-12-19, mimalloc 3.3):
  - on the 2M sample within 2 GiB, peak resident went from 76 to 208 MiB (geometric mean over
    the 43 queries);
  - on full hits within 4 GiB, by 14–54% on Q4, Q8, Q9, Q13 and Q16: Q4 from 1.16 to
    1.78 GiB, Q16 from 2.44 to 3.06 GiB, against engine peaks of 1.33 and 2.55 GiB.
- **Under a budget below 4 GiB the process takes no huge pages** (2026-12-20,
  `alloc_track::fit_pages`, once a native binary has read its arguments), so that
  what the OS charges it is its budget and a small fixed overhead. On Linux mimalloc's arenas
  take transparent huge pages: a span touched anywhere in a 2 MiB page faults in all of it,
  and memory freed inside one stays resident until the kernel splits it. No reservation counts
  those bytes. On full hits with four workers under a cgroup's 256 MiB `memory.max` and a
  192 MiB budget, they took anonymous memory 100 to 200 MiB past the live heap, and the cgroup
  stopped fifteen queries, eleven by the OOM killer at 250 to 255 MiB and four for thrashing
  with 1 to 7 MiB left for file pages (Hetzner AX41, `be427e7a`). Without them the fifteen
  pass in the same cgroup, their anonymous memory 142 to 212 MiB, and the page cache has the
  rest. On arm64 Linux, on the 2M sample at the same budget:
  - with huge pages, nine of the 43 queries' anonymous memory passed the budget itself, Q33
    at 276 MiB against an engine peak of 177, and up to 124 MiB past what the host reserved
    (Q36); its geometric mean over the 43 was 117 MiB;
  - without, no query's passes what the host reserved by more than 25 MiB (Q36), freed spans
    mimalloc keeps for a second before it purges them; the process before its run takes
    7 MiB (Q0, answered from the footer); the geometric mean is 47 MiB.

  They are worth keeping above that. On full hits, four workers and a 12 GiB budget (Hetzner,
  best of two rounds of five runs), the process without them took 3 to 8% longer on Q4, Q8,
  Q18, Q32 and Q33 and no longer on short queries, 1.035x over nine queries; at 4 GiB those
  bytes are a twentieth of the budget at most. Purging a freed span at once as well
  (`purge_delay` 0) saved another 10 to 20 MiB but cost 1.41x over those nine queries, 1.6 to
  1.8x on the short ones, which fault their pages in again every run; CI's bench, with both,
  went from 0.63 to 0.80 of DuckDB's time on arm64.
- **On a machine where stopping to make huge pages is wasted the process takes none, at any
  budget** (2026-12-26, `alloc_track::fit_pages`, which holds the rule above too). mimalloc asks
  the kernel for huge pages, and under the kernel's default `defrag` setting a fault in memory
  that asked takes a free huge page or, with none free, stops to make one: the kernel scans
  for pages to move aside (compaction). What that costs, and what the huge pages are worth,
  differ a hundredfold between two machines measured:
  - **The bench box**, bare metal, 56 days up. Since boot its faults had scanned 1.27 million
    pages for each huge page they made: 35 thousand a try, 97% of tries failing. On a bad
    hour, twelve threads and a 24 GiB budget, Q18 spent 43 s of CPU in the kernel against 24 s
    in the engine, 91% of the kernel's in page faults and 65% compacting, for 0.5 GiB of huge
    pages in the 6.3 GiB it held; with huge pages off the kernel took 7 s. On a good hour,
    with 4 to 6 GiB free in blocks the size of a huge page, going without them costs a little:
    on six threads nine queries took 6% longer from start to exit on three cores, and 13% on
    six. Twelve threads, over more rounds: five group-bys that do not stall took 1.12 times
    as long (1.09 to 1.18, the range that holds 90% of resampled rounds), and four smaller
    queries 1.13 times (1.09 to 1.18), which is 10 to 25 ms on the three that take about
    0.1 s. With 58 MiB free the same four took 0.43 of the time (0.30 to 0.53) for going
    without. A group-by pays mostly after its answer: it takes 0.1 to 0.5 s longer to exit,
    the kernel freeing its memory by the small page, and the time `wcol` prints leaves that
    out.
  - **CI's runners**, fresh virtual machines with 16 GB, 12 of it file cache. Early in a
    bench run eight to twenty-five tries failed for each that succeeded, but each after a few
    hundred scanned pages, and 96 in 100 huge-page faults were served all the same, the
    kernel dropping file cache to do it. Over a whole run their faults scanned 10 thousand
    pages a huge page made at most. And huge pages are worth far more there: without them
    Q16, Q18 and Q32 took 15 to 40% longer. (That is known because this rule first counted
    failed tries, eight a success, and so fired on these runners part-way through a run.)

  So a native binary that keeps huge pages by its budget reads the kernel's counts once
  (`/proc/vmstat`, 60 µs) and gives them up where faults have scanned more than 131,072 pages,
  512 MiB, for each huge page they made, which stands about ten times from either machine. A
  machine with no such record keeps them: on a fresh c7a.4xlarge they were worth 10 to 19% on
  five queries even with the page cache full, compaction costing 0.3 to 0.6 s a query (PR
  106's run).

  Four limits. The threshold rests on two machines. The counts are since boot, so a machine
  that fragmented once goes without huge pages until it restarts, and pays the cost above on
  its good hours to be spared the bad ones. A process that answers one query and exits pays
  the longer exit each time; one that stays up does not. And where the kernel hands out huge
  pages unasked (THP `always`), the process gives up those too, which it would have had
  without a stall while they lasted. Keeping them was tried and not adopted
  (`docs/diary/experiments/not-asking-for-huge-pages.md`). Telling mimalloc not to ask once
  the arguments are read is too late: it has asked for its first GiB before `main`, all that a
  small query uses, and on a bad hour four of them took 2.33 times as long as with huge pages
  off. Telling it before `main` took 0.9 of the time with pages free and lost nothing on a bad
  hour, but it rests on the order in which mimalloc starts, and nothing would show it broken.
- **An export under a budget below 256 MiB gives freed pages back at once** (2026-12-23,
  `alloc_track::free_at_once`). It frees batches and encoded pages all the time, so mimalloc's
  second of kept pages holds 50 to 130 MB of them however small the budget. Converting 105
  columns of CSV on six threads at a 72 MB budget took 145 MB of anonymous memory, and takes 43
  now; at 192 MB and up the budget covers them. In an arm64 container limited to 96 MiB, with
  four threads, the kernel stopped the conversion before and not after, but one CI machine
  [still stopped some](csv.md#how-little-memory). It costs an export 10 to 30% of its time (the
  same container), so larger budgets keep the pages. A query's tables stay until it ends, and
  `purge_delay` 0 cost short queries more, as above: they keep them at any budget.
- **Spill is on disk, not in engine memory.** It is reported as bytes spilled, apart from the
  budget. It goes under `TMPDIR`: where that is a tmpfs, as `/tmp` is on many Linux hosts,
  spill is memory after all, charged to a cgroup as shared memory, so such a host needs
  `TMPDIR` on a disk.
- **A step's table is in memory while it fits.** What a job's step writes for its later graphs, as
  each join of several does, stays in memory up to an eighth of the job's memory, shared evenly by
  the files of the step, and a file past its share goes under `TMPDIR` whole. The graphs after it
  run within what is left. A job of less than 1 GiB keeps none, as a graph may need all it has
  (`wcol/src/native_job/step_tables.rs`).
- **A task's memory goes when it ends.** Its session, edge ends and spill file are dropped, and
  only its measurements and its flushed sink writer stay. A buffer given back to an ended
  producer is freed.
#### More memory on demand; spill when refused

What a task opens with is its floor, not its ceiling. A reducer whose table fills asks the host
for more before it spills, and spills only if the host refuses. This is the first form of the
proposal's redistribution (§12). Reviewed on 2026-12-06: the approach is approved, with the
changes below folded in. **Built 2026-12-10** (stage 6), merge fan-in on 2026-12-11.

**Decided (2026-12-10), and built:** stage 6 keeps the three terms, floor, grant and budget, and
keeps permanent growth (`extra_bytes`) apart from the temporary peak while a table resizes
(`temporary_bytes`). A reducer asks for more memory before it spills, including memory that
finished scans have released.

- **Three terms:**
  - **floor:** what a task needs to make progress, spilling included. Reserved at open, never
    refused.
  - **grant:** memory beyond the floor, to go faster. It is asked for, and may be refused.
  - **budget:** the hard limit for the whole graph. Floors plus grants never exceed it.
- **Why growing beats spilling.**
  - A spill encodes every group in the table by partition, writes it, and reads each
    partition back to rebuild it in the table: every spilled group is written and read at
    least once more, and again each time its partition splits.
  - Growing keeps every group where it is, by id. It is cheaper, but not free (below).
- **The request:**

  ```rust
  Grow { op, extra_bytes, temporary_bytes }
  ```

  - `extra_bytes` stays with the task once the growth is done.
  - `temporary_bytes` is needed only while it grows, and goes back to the pool at once. For
    example, a table growing from 16 to 32 MiB with a peak of 40 MiB asks for 16 extra and 8
    temporary. The host reserves 24 and gets 8 back when the growth is done.
  - `wcol-aggregate` computes both from the table and what ran out (`growth`): extra is what
    the table and its group order hold at the new size beyond the old, and temporary is the
    largest old buffer the doubling moves.
  - It is one more reducer host op, `HostOp::Grow` (`transport/spill.rs`), beside a spill
    run's put, commit and read: no new channel, accessor or Wasm export. It holds the two
    sizes. The host completes it ok, granted, or not, refused, which reaches the
    reducer as `Event::Refused`. Permanent and temporary bytes stay separate throughout.
    A top-k scan and a rows finaliser send the same op, with no temporary bytes, for the rows
    they keep (`spill::Room`), and the host grants it as it grants a reducer's.
- **How it runs:**
  1. **Floors are reserved at open,** as above. A plan whose floors exceed the budget is a
     typed error. The rest of the budget is the pool.
  2. **A reducer whose table fills sends `Grow` before it spills,** beside `Write`, `Read` and
     `Seal`. A table at its planned size spills without asking, except before a receiving
     reducer's first spill and in a rebuild, when it asks to grow past that size into what its
     blocks kept in memory leave (`table_room` in `wcol-aggregate`). On the native host that
     size is the table's share of the pool, sized when the host opens the graph (built
     2026-12-12, step 2 of the reducer memory plan):
     - **Share** = (budget − floors − host − moves) ÷ tables, a pure function
       (`memory::share`) of the planned floors, the host's own bytes, room for moves and the
       count of tables, each reducer's and a merging finaliser's. A table's floor counts its
       4,096-group opening table, not its share, so the floors come first.
     - **Each reducer is sized to its share** (`reduce::share_target`, `memory::size_tables`):
       the largest spill target whose table's growth past the planned floor and blocks kept in
       memory fit the share, as `Reducer::bytes_for` counts them less the move's old buffer
       (`Reducer::growth_bytes`). A target buys a table of a quarter of it and blocks of the
       rest, at most three tables' worth (`reduce::config::split`, `TABLE_PART`; step 5 of the
       partitioned spill, 2026-12-14). The program's spill target is lowered to that target,
       and that program's floor is counted again (`run_native/floors.rs`, `reserve`). A share too small
       for the least target (64 KiB) gets the least target, deliberately: its growth past the
       share is granted only from what the pool has free, and a refused growth spills.
     - **A move is not in the share.** Its old buffer is held only from the `Grow` answer to the
       step that grows, within one run of the task on one worker, so at most one move a worker
       is held at once. The host keeps room for that many of the largest: it sizes every table
       at the share with no room for moves, takes the largest move, and sizes them again at
       the share past that room. A table's move only shrinks with its share, so the room holds
       the moves of the tables as sized. (A first build held each table's move inside its own
       share. With 128 reducers that left a quarter of the pool idle, and Q32 at 4 GiB, whose
       781K groups a reducer the planned 24 MiB held, spilled at 747K and took 12.1 s against
       5.9.)
     - So every table grown to its share, with a move on each worker, fits the pool: no growth
       within a share is refused, whatever order the reducers grow in
       (`every_reducer_grown_to_its_share_draws_no_refusal`,
       `tables_grown_to_their_shares_fit_the_pool_with_a_move_a_mover`,
       `run_native_grows_each_table_to_its_share_and_spills_past_it`).
     - The plan gives a native job's reducers no target of its own (`SpillTarget::HostShare`), unless the job fixes `targetGroupBytes`,
       which the host then only lowers to the share. A reducer or merging finaliser whose host
       did not size its table refuses to open (`Unsupported::Unsized`). On Workers a Durable Object reserves its planned size, the same target
       split the same way, and grants every growth within it.
     - Before step 2 the size was the planner's target or an even share of three quarters of
       the budget, whichever was more (`HOST_TABLE_QUARTERS`, removed), and before 2026-12-11,
       16 MiB at any budget.
  3. **The host answers under the scheduler's lock,** with a pure function of the pool
     (`run_native/memory.rs`). The answer is applied before the task's next step, as
     completions are.
  4. **Granted: the reducer grows during that step, outside the lock,** on the worker that owns
     its session (section 3). When the step returns, the worker gives `temporary_bytes` back to
     the pool under the lock (`Task::run_until_blocked`).
  5. **Refused: it spills exactly as it did before grants.** Floors are reserved, so a refusal
     never deadlocks.
  6. **On Workers every growth is granted,** because a Durable Object reserves its task's
     planned size at open: nothing grows past it. The stream pool answers it (`stream-pool.ts`,
     `grantGrowth`), so a pool with no spill bucket grows too. The code path is the same, so
     there is no second implementation.
- **The first policy is the simplest:**

  ```rust
  fn grant(pool: usize, request: usize) -> bool {
      request <= pool
  }
  ```

  - A fair share fixed by the number of reducers would defeat the point. With 64 reducers and
    1 GiB free, each could get 16 MiB, so one reducer holding most of the unique groups would
    be refused while the pool sat nearly unused.
  - Doubling already limits each request to about the reducer's current size. A reducer takes
    most of the pool only by having that many groups.
  - Stage 6 measures whether early grants leave later reducers short. Only if they do, a soft
    policy follows, based on grants already held and actual demand.
- **Grow only what ran out.** Each part of the table is a separate array, indexed by group id
  (`table.rs:28`), so each can grow on its own:

  | Ran out | Grows |
  | --- | --- |
  | Groups | key offsets and rows, and the hash index, whose size follows the group count |
  | Key bytes | the key arena only; offsets into it stay valid |
  | Sketch bytes | the held-state arena only (sketches, text MIN and MAX); slot offsets into it stay valid |

  - Only a group-count growth rebuilds the index, as `retain` already does (`table.rs:238`).
  - The arrays are contiguous (`Box<[T]>`), so a growing array is copied into a larger one.
    That copy is the cost, and the old array is the temporary peak. Arrays grow one at a time,
    so `temporary_bytes` is the largest old array moved, or the old index while it is rebuilt.
  - A full table says which of the three ran out (`Consumed::Full(rows, part)` in
    `table.rs`).
- **An allocation that fails after a grant fails the task,** with a typed out-of-memory error.
  v2's allocations are already fallible (`vec_with`, `try_reserve_exact`). The budget was
  supposed to fit the machine, so a failure inside it is a wrong budget, not something to work
  around. A failed task fails the run, so nothing is left reserved.
- **Merge fan-in.** **Built 2026-12-11; superseded 2026-12-13** by partitioned spill, which has
  no merge ([partitioned spill](../rust/wcol-aggregate/docs/partitioned-spill.md)). The record
  follows. A reducer can always spill and finish within its
  floor: it keeps the fewest blocks that guarantee progress, one to write and two to merge
  (`FLOOR_MERGE_BLOCKS`), and the rest of its fan-in comes by grant.
  - Before a merge pass, a reducer holding fewer merge blocks than the pass would take,
    `min(fan_in, runs)`, asks for the rest in one `Grow` (`Growth::Blocks`, no temporary
    bytes). Granted, the pass takes them; refused, it merges as many runs as its blocks take,
    two at least (`order_pass(runs, blocks)`), and asks again at the next pass. A refusal adds
    passes, counted in `SpillStats::blocks_refused`; it never fails a run, and never waits.
  - The passes that finish keep the table: its groups still resident when the streams end
    are merged from memory, as the final pass's newest input, not spilled (built 2026-12-12).
    So they ask for their blocks as passes while receiving do, at the run limit with the table
    full. Refused, the resident groups spill as before, and the table, empty for good, is
    released first (`table::release`): its bytes hold merge blocks without asking the pool.
  - Old blocks are freed before new ones are allocated, so a pass never holds both, and the
    per-task check holds (`clickbench_aggregates_finish_within_their_floors`, at a budget of
    the floors alone; `a_pass_refused_its_merge_blocks_merges_fewer_runs_in_more_passes`).
  - Grants stay first come, first served between reducers, beneath each table's share (step
    2, above). An equal cap per reducer on what
    it holds, (free + held) ÷ reducers asking, was built and measured, and not adopted (branch
    `claude/ws-g-fair-grants`): where the pool can fund only some doublings, an equal cap
    funds none and the memory sits idle. On full hits Q4 every one of its 128 refusals came
    from the cap, and it spilled 481 MiB where first come, first served spilled none.
  - With 64 runs, a fan-in of 16 needs a pass of intermediate runs and then a final merge. A
    fan-in of 64 is one final merge, about 16 MiB of blocks at today's 256 KiB reads. That
    would save a whole pass of reading and writing; `fan_in` stays 16 for now.
- **Where the pool comes from:**
  - **What no task reserved at open.** Reducers open small, at 4,096 groups (`START_GROUPS`),
    and the rest of the budget stays in the pool. A query with few groups then keeps a small
    table that stays in cache.
  - **Tasks that finish while others still run.** Claimed units balance the scans' work, but
    they do not finish together, so their memory can reach reducers before input ends.
  - **Each allocation is credited back only when it is freed:** a task's floor, grants and any
    temporary bytes when it ends and its session is dropped, but for its output slots. Its
    consumers may still hold those, and give them back to be freed only later, so they stay
    counted until the run ends. A read in flight is its scan's own buffer, in its floor. One
    that is still out when its scan ends early, with the rows its limit takes, is the exception:
    the floor is credited, and no budget counts that buffer until the read lands (section 3).
- **Limits:**
  - **A table much bigger than the CPU cache makes every lookup slower.** Growth is for
    avoiding a spill, not a goal of its own.
  - **When the hash spreads groups evenly, an even split at open does about as well.** Grants
    win when the group estimate is wrong or partitions are uneven.
- **Measured 2026-12-10,** on the 6M subset at four threads, with
  `{"hashReducers":4,"targetGroupBytes":16777216}` and every answer checked against DuckDB:
  - **At a 256 MiB budget, all 33 queries run and match,** where 10 were refused before: their
    floors summed 257 to 336 MiB. They now sum 149 to 232 MiB, and those queries' engine
    memory peaks at 148 to 250 MiB (Q33). No query's engine memory passed the budget. 703
    growths were granted and 74 refused, all in Q33, which spilled for them.
  - **Floors fall by a third, and peaks stay:** over the 23 queries that ran before, floors
    summed 3,089 → 2,044 MiB, the largest 244 → 191. Engine peaks summed 1,853 → 1,878 MiB, the
    largest 185 → 186, and they spilled the same 561 MiB.
  - **Q32, grant against spill,** with its reducers' tables planned at 256 MiB, so that the
    budget alone decides. At 2 GiB, 80 growths are granted (1,057 MiB) and nothing spills:
    429 to 520 ms, engine 1,111 MiB, resident 1,331 MiB. At 256 MiB, 20 of 80 are refused and
    it spills 480 MiB: 1,285 to 1,451 ms, engine 232 MiB, resident 473 MiB. Same answer.
    Planned at 16 MiB, it spills 481 MiB at either budget, in 0.9 to 1.1 s.
  - **Early grants leave later reducers short** where the pool is small, as in Q32 at 256 MiB
    and Q33: the first reducers to fill take the pool. Whether a soft policy pays is not
    measured yet.
  - **Full hits at 2 GiB** (WCOL only; answers checked against DuckDB's cached ones): 33/33
    run, 32 match and Q24 is a valid pick of its tie at the `LIMIT`, as before grants. Floors
    summed 9,215 → 7,053 MiB; engine peaks, the largest 501 MiB, and the 37.5 GiB spilled are
    unchanged. 764 growths granted, none refused. Query time 181 → 98 s, but the first run was
    on a machine loaded by other builds, so that is not grants' doing.
  - Still to measure: grants against an even split at open, on skewed group counts. Spill
    files may stay in the OS page cache, so a spill costs less natively than on Workers.
- **Still deferred:**
  - taking memory back from a running task;
  - lending I/O memory to tasks (section 5);
  - the same on Durable Objects, which cannot share heap. There the equivalent is placement and
    spill.

### 7. Moving a session between threads

- **A `StreamPoolSession` could not move between threads before cut-over, and a bound would not
  have fixed it.** `Driver::Graph` held the old host, and one variant that is not `Send` made the
  whole session not `Send`. The old host was not `Send` in several places:
  - its operators are `Box<dyn Operator>`, and `Operator: Any` has no `Send` bound
    (`wcol-engine/src/exec/operator.rs:114`, `exec/graph_scheduler.rs:65`);
  - `GraphHost` shares its spill bridge as `Rc<RefCell<HostSpillBridge>>`
    (`exec/graph_host/mod.rs:125`), and so does the R2 spill store (`spill/r2/mod.rs:32`);
  - spill stores are `Box<dyn SpillStore>` with no `Send` bound (`ops/aggregate/mod.rs:116`,
    `ops/query/batch/mod.rs:447`, `ops/query/batch/group_spill.rs:25`).

  Making all of that `Send` means reworking the old host's spill path, which cut-over deletes.
- **The v2 drivers look movable.** `wcol-engine-v2`, `wcol-reducer-v2` and `wcol-scanner-v2`
  hold no trait objects, `Rc`, `RefCell` or raw-pointer fields. The scan task's engine pieces
  (`ParquetScanV2`, filter, project, top-k, Parquet encode) must be checked when it is built.
- **Thread-local counters are an issue too.** `dict_traffic` and `mem_growth` keep counters in
  `thread_local!` cells. The WCS egress (`wcs_row_stream`), which the scan task's `Rows` output
  uses, writes to them. A task that moves between threads would scatter its counts. They must be
  kept per task before the threaded executor reports them. (Since deleted with the engine
  host's telemetry, 2026-12-09: no thread-local counters remain.)
- **Status: done.** The paths above are the old host's, deleted at cut-over (2026-12-09). No
  thread-local counters remain on a task's path; the Wasm FFI's handle tables
  (`wcol-exec/src/ffi`, `wcol-plan/src/plan/host_ffi.rs`) are thread-local, and native runs do
  not use them.
- **What to do** (decision 9):
  - **Stage 1 adds compile-time `assert_send` checks** for each v2 driver as it lands
    (`ReducerV2` now, then the finaliser and the scan task). They stay `Send` from the start,
    and the old driver is the only blocker left. **Done:** `assert_send` holds for
    `ReduceTask` (`wcol-exec/src/tasks/reduce/mod.rs`), `ScanTask` (`scan/task.rs`),
    `FinaliseTask` (`finalise/task.rs`) and `StreamPoolSession` (`stream_pool.rs`).
  - **The threaded executor waits for cut-over** (one-host.md stage 6), which deletes
    `Driver::Graph`. Cut-over adds `assert_send::<StreamPoolSession>()`, and stage 2 starts
    after it. **Done:** cut-over deleted `Driver::Graph` on 2026-12-09, and the session's
    `assert_send` holds (2026-12-10).
  - Never `unsafe impl Send`, and no second session type for threads.
  - The single-thread executor needs none of this, so stages 1 and 3 do not wait.

### 8. One runner, two executors

- **The pure core** (section 3, and the edges' buffer moves) has two executors:
  - **single-thread:** runs one runnable task at a time. Reads and spill complete in process,
    optionally after a seeded random delay. The order is a setting:
    - tier priority: among runnable tasks, the earliest tier first;
    - a seeded random choice. This is proposal §15's simulator.
  - **threaded:** workers and I/O threads (sections 2 and 5).
- **`run_native` becomes the single-thread executor,** rather than a second runner beside it.
  - one-host.md stage 1 planned it as a tier-by-tier loop over edges buffered without bound.
  - With bounded edges, a tier cannot run to its end before the next starts: a scan would stop
    on its full outputs. So "tier order" becomes the priority above.
  - The results are the same, so its tests keep passing, and its memory is bounded.
  - Approved for `run_native` on 2026-12-06, and sent to the reducer session.
- **Equivalence:** the same results on every executor, every seed and every worker count. Float
  sums are the exception: they depend on the order they add in (one-host.md decision 6).
- **Built:** `run_native(exec, sources, executor)` takes `Executor::Single(Order::Tiers)`,
  `Executor::Single(Order::Seeded(seed))` (reads and spill complete after a seeded delay of up
  to `MAX_IO_DELAY` steps), or `Executor::Threads(threads)`, whose `Threads` has
  `workers`, `io`, `io_places` and `io_jitter`.
- **Tested:** `executors()` (`wcol/tests/common/jobs.rs`) is tier order, 20 seeds, and the
  threaded executor at 1, 2, 4 and 8 workers, with read jitter, and with a one-place
  submission queue. Row, aggregate, hash, export and failure jobs run on all of them
  (`wcol/tests/runtime/job_plan.rs`). ClickBench queries are checked in tier order at 1, 2 and
  4 nodes (`clickbench_rows.rs`, `clickbench_aggregates_agree_on_one_two_and_four_nodes`), and
  all 33 against DuckDB at 1, 2, 4 and 8 threads by `npm run bench:scaling`, a benchmark rather
  than a test.

## Zero copy, hop by hop

**Decided (2026-12-10):** each hop moves data once, natively and on Workers. A task encodes
straight into the buffer it sends, the host moves the buffer (or, between isolates, streams its
bytes), and the next task reads it where it lies. What a task keeps (aggregate state, a
dictionary kept past its row group, spill runs) is storage, not transport: it is the task's
memory, counted in its floor, not a copy.

| Hop | Natively | On Workers | Code |
| --- | --- | --- | --- |
| Storage to scan | into the scan's own read buffer, lent to the I/O thread | copied once, from the JS heap into the scan's own read buffer in the Wasm heap (counted as `read_copy_bytes`) | `read_lend`, `read_give_back`; `landRead` in `stream-pool.ts`, `read_room`, `read_landed` |
| Combiner to its slot | encoded in place | the same | `Combiner::next_frame_into` |
| Reducer to its slot | encoded in place | the same | `step_reduce_ports`, `OutputFrame::write` |
| Row egress to its slot | encoded in place | the same | `RowSink::write`, `RowBatchWcsEgress::poll_write` |
| The edge | the buffer moves | the bytes cross the isolate on an RPC stream, copied out of the producer's slot and into the consumer's | `edge.rs`; `stream-pool.ts` |
| Slot to reducer or finaliser | the slot is lent, and frames are read in place | the same, once the host has written the slot | `InPort::lend`, `Slot::Lent` |
| Slot to row ingress | each frame decoded where it lies, into its batch | the same | `RowBatchWcsIngress::feed` |
| Finaliser merge | final groups read in place (D, copy 6) | the same | `wcol-exec/src/tasks/finalise` |
| JSON output | written once at the root on the coordinator's slot (D, copy 7) | the same | `finalise/json.rs` |

- **Measured natively** (stage 4): host read copies and edge input copies are 0 bytes on 500k
  and 2M at every thread count, while 409 to 411 MiB of frames cross 14,417 to 22,877 buffer
  moves on 2M.
- **Still copied:** Workers' scan reads (above), which a lent read would remove as natively;
  Workers' edges, which cross isolates and so are transport; a Parquet concat's page copy,
  which reads into a buffer it keeps.
- **Still wider than stored:** row frames widen INT32, FLOAT and boolean values to 64 bits at
  encoding (`wcol-data/src/projection.rs`). Outstanding.
- **A row graph with two scans** still places its root on a node, so its JSON is decoded
  again there. Outstanding.
- **How it got here:** the first host copied on both sides of every edge. The combiner wrote
  into its own frame buffer, and the reducer reassembled frames split across slots in its
  stream buffer. Cutting each frame to its edge's buffer removed both. The cap went into the
  combiner as a frame cap taken at open, chosen by the user on 2026-12-06 over shrinking
  `MAX_PAYLOAD`. B cut every frame kind on 2026-12-10. A reducer's group cannot be cut, so
  a task whose widest group is past its edge's frame is refused as it opens (section 4).
- **Natively these copies were a larger share of the time than on Workers, where RPC
  dominates.** So they came out (stage 5) before any scheduler work.

## Decisions (approved 2026-12-06)

Each decision's status and code are in [Status](#status). In short: 1 to 6, 8, 9 and 10 are
implemented and tested (6 without local files); 7 is the floor check without grants.

1. **Schedule stream-pool tasks, not operators.** Slots stay plan data, and threads are the
   host's CPUs.
2. **One runner:** a pure core with a single-thread executor and a threaded one. `run_native`
   becomes the single-thread executor. *(Approved for `run_native`, 2026-12-06.)*
3. **Run until blocked, with Workers' loop.**
   - One mutex guards the task slots, the ready queue, completions and I/O reservations.
   - A worker owns the session it steps; no lock guards a session.
   - A task parks only by Workers' idle rule. A stalled graph fails with `Stalled`.
   - Fairness is measured, not assumed.
   - No reservation, affinity, pinning or time slices until stage 4 measures a need.
4. **Edges move their two slot buffers** through four Rust-only pool calls.
   - The buffer cycle is Free → Writing → Published → Reading → Free, with both buffers
     starting with the producer.
   - End of stream travels behind the data: the full queue holds three items, two buffers
     and `End`.
   - One size per edge, from the port budgets.
5. **A transport of its own.** When planning for the native host, the planner gives cross-slot
   edges `EdgeTransport::Thread`, chosen by planner config. So "every edge uses
   its declared transport" stays checkable. Same-slot edges stay `InProcess`.
6. **I/O on a small pool of I/O threads.**
   - A place is reserved before a request is taken. A full submission queue parks the task;
     it never blocks the worker.
   - Completions are queued per task and applied between steps.
   - An operation owns the memory it uses, and gives it back with its completion.
   - Claims are answered inline from per-group queues.
7. **Each task's floor is reserved at open, and each byte is counted once.** Floors over
   budget are a typed error. Engine memory is the budget; process memory is reported beside
   it. Floor, grant and budget are separate terms (section 6). A reducer whose table fills
   asks for more before it spills (`Grow`, with extra and temporary bytes, stage 6). The
   first policy grants whatever the pool holds, and a refusal spills.
8. **Placement:**
   - The core and executors go beside `run_native`, in the `wcol-host` crate
     (`rust/wcol-host/src/run_native/`), behind its `native` feature.
   - The four pool calls go in `wcol-exec`, behind its `native` feature, which the Wasm builds
     leave off.
   - The CLI (`rust/wcol`) gets a command to run a job on it.
9. **Sessions must be `Send` without `unsafe`.** v2 drivers get `assert_send` checks in
   stage 1. The old host is not `Send` (`Rc<RefCell<…>>` spill bridge, `Box<dyn SpillStore>`),
   so the threaded executor waits for cut-over to delete it. **The wait is over:** cut-over
   deleted it on 2026-12-09, and `assert_send::<StreamPoolSession>()` holds.
10. **The task-side copies come out before any scheduler tuning** (stage 5).

## Stages

0. **Baseline, with no new host code.** **Done 2026-12-06;** what follows is its record, with
   the names of its day. Once `run_native` runs v2 jobs (one-host.md stages 3 and 4):
   - per-query time and peak memory on one thread, against DuckDB with `SET threads = 1` and a
     memory limit, on `hits_subset_500k`;
   - the per-task split: scan, combiner per row, frame encode and decode, reducer, finaliser;
   - time spent in the task-side copies.
   - DuckDB runs on subsets only. A first run on full hits needs the user's OK, a memory cap and
     cached answers.
   - **All on the v2 host,** as the user set on 2026-12-06: no baseline on the old engine.
   - **The path to it** (coordinated from the design session, 2026-12-06):
     1. **Sync 1.** The scanner commits step 3, the range-sort fix and the string-region fix.
        The reducer commits the finaliser's merge, coordinator spill, one-producer streaming
        and single frame reader, and the spill key-order check. `scanner-v2-integration` is
        merged into `reducer-v2`, which removes `ScanTaskNotBuilt`, and the fork
        fast-forwards to the result. **Done 2026-12-06:** the scanner's dce3732 (step 3 and
        range sorts) and d2af63c (string rule (a)), merged as 51e4600.
     2. **In parallel:**
        - the scanner's step 4, Combine with the frame cap;
        - the finaliser's tail as direct operator calls, sharing the scan task's row output;
        - the bench harness, built by the design session in its own worktree.
     3. **Sync 2.** Step 4 merged into `reducer-v2`. v2 aggregate jobs run end to end.
     4. **Correctness, then timing.** Every ClickBench query the v2 host plans must match the
        cached DuckDB answers before any time is reported. Queries it refuses are listed with
        their `V2Refusal`.
   - **The harness** (built 2026-12-06): `npm run bench:native -- <file>`.
     - `native_bench`, beside `query_bench`, plans each query on the v2 host, holds the
       file in memory, and runs `run_native` in tier order. It reports each run's time,
       spilled bytes, and the split: opening the sessions, the tasks' passes by kind, the
       host's copies on their edges included, and the rest. Peak engine memory (live heap above
       the run's start, by `alloc_track`) and allocations come from one run of the query before
       the timed ones; the timed runs count nothing, since counting costs each allocation about
       a microsecond on ten threads at once.
     - `scripts/native-bench.ts` checks each answer against DuckDB by the ladder's oracle rules
       (`clickbench-oracle.ts`), and times only answers that match. DuckDB (node API) runs the
       query with `SET threads = 1` and a `memory_limit`, reading the same file.
     - Refusals are listed with the v2 host's reason. Files over 1 GiB are refused: DuckDB on
       full hits needs the user's OK.
     - `HINTS` adds planner hints to each job's body, as a job request carries them: for
       example `{"hashReducers": 4, "targetGroupBytes": 268435456}`. The report records them.
     - Not yet split: the combiner per row, and frame encode and decode, inside a scan's steps.
   - **First numbers** (2026-12-06, 889dbb7, Apple M4, one thread each, fastest of 5, on
     battery with Low Power Mode off; reports in `data/native-bench/`):
     - **Correct:** all 33 supported ClickBench queries match DuckDB on both subsets, at 1, 2
       and 4 scans. None is refused.
     - **Time:** over the 31 that run tasks (Q0 and Q6 are footer answers), v2 takes 5.6×
       DuckDB's total on `hits_subset_2m` (6.8 s against 1.2 s; geometric mean 5.2×), and
       6.0× on 500k. Without Q29, 4.2×.
     - **Where v2's time goes (2m):** scans 64%, opening sessions 19%, reducers 8%, the rest
       of the host 8%, edge copies 0.5%, finalisers 0.2%. Nothing spilled.
     - **Q29** alone is 1.8 s against 9 ms: the scan evaluates its 90 `SUM(ResolutionWidth +
       k)` row by row.
     - **Hash jobs open 64 reducers at 2m on one scan** (66 tasks): 65–80 ms and 1.2–1.5 GiB
       before a row is read, 60% of Q10's time. Scan and finaliser jobs peak near 45 MiB.
     - **Ungrouped aggregates** (Q2, Q3) are 8–12×, all in the scan's steps; most likely the
       combine of one-row partials, since Q1, which combines only the rows its filter keeps,
       scans in 4 ms. Not yet measured apart. Row queries (Q19–Q26) are 1.5–2.2×, in the scan.
     - Edge copies are small at these sizes, so buffer moves (stage 1) wait.
   - **After the first speed-ups** (2026-12-06, 4c85b1e; same machine and method, on battery
     with Low Power Mode off, load about 2.3):
     - **What changed:**
       - the scan folds an ungrouped batch into one partial (1b788c5);
       - it builds grouped partials column by column (53c4a2d);
       - it copies Snappy's short elements in 16-byte pieces (0723f2b);
       - reducers open at 4,096 groups and grow only the part that runs out (a1f6236).
     - **Correct:** all 33 match DuckDB on both subsets, at 1, 2 and 4 scans. The workspace
       and native tests pass.
     - **Time:** v2 takes 2.2× DuckDB's total on `hits_subset_2m` (2.7 s against 1.2 s;
       geometric mean 2.1×) and 2.3× on 500k (0.63 s against 0.27 s), from 5.6× and 6.0×.
     - **Where v2's time went (2m):**
       - scans 4.4 s → 2.0 s;
       - opening sessions 1.3 s → 70 ms;
       - reducers 555 → 464 ms;
       - the rest of the host 577 → 127 ms.

       Peak memory fell from 1.5 GiB to 333 MiB. Nothing spilled.
     - **Q29:** 1.8 s → 8 ms, against DuckDB's 9 ms.
     - **Snappy:**
       - On the same pages, the fast path runs at about 0.7× the speed of `snap` 1.1.2's raw
         decoder.
       - `snap` is not taken: it decodes only a whole page. At 2 MiB reads, only 13–17% of
         the decode-bound queries' Snappy bytes arrive in one read.
       - A prototype that brings more of snap's techniques into the streaming decoder, in
         safe Rust, reaches about 0.95× snap on whole and split pages alike. It is applied
         in the second round.
     - **Largest gaps left (2m):**
       - **Q32:** 389 ms against 101, with reducers at 177 ms over about 2m groups.
       - **Q33:** 350 ms against 160, with reducers at 93 ms, partly rehashing long URL keys
         at each doubling.
       - **Q20 and Q23** (URL LIKE): 184 and 279 ms against 129 and 180, mostly the filter.
       - **Q9 and Q16:** in the grouped build, mostly encoding keys one row at a time.
       - **Q36–Q41 at 500k:** 3–14 ms against DuckDB's 1 ms. They filter on CounterID and a
         date range. Whether v2 skips row groups by their statistics is not yet checked.
   - **After the second round** (2026-12-06, 9aceaca; same method, on AC power with Low Power
     Mode off, load about 2.0):
     - **What changed:**
       - the Snappy decoder takes the prototype: a tag table, masked header loads, 16- and
         8-byte pieces, and pattern doubling for offsets under 8 (f305249). It decodes 500k's
         pages at 3.46 GB/s, from 2.75;
       - each group keeps its key's hash, so a reindex after growth reads stored hashes
         instead of rehashing keys, and a new group's row is copied once (4a1b891).
     - **Correct:** all 33 match DuckDB on both subsets, at 1, 2 and 4 scans. The workspace
       (915) and native (171) tests pass.
     - **Time:** 2.1× DuckDB's total on 2m (2.5 s against 1.2 s; geometric mean 1.9×) and
       2.2× on 500k (0.58 s against 0.27 s), from 2.2× and 2.3×.
     - **Where v2's time went (2m):**
       - scans 1,982 → 1,845 ms;
       - reducers 464 → 385 ms;
       - Q32 389 → 339 ms, its reducers 177 → 138 ms;
       - Q33 350 → 315 ms, its reducers 93 → 70 ms;
       - Q23 279 → 260 ms and Q20 184 → 177 ms, in the scan.
     - **Memory:** the stored hash costs 8 bytes a group, so Q4 peaks at 92.7 MiB, from
       83.5. The largest peak is unchanged at 332 MiB (Q32).
     - **Not explained:** opening sessions rose from 70 to 91 ms and the rest of the host
       from 127 to 153 ms, in code neither change touches. A run a minute earlier, at
       higher load, showed 95 and 185 ms.
     - **Largest gaps left:** on 2m, Q4 5.7×, Q8 4.9×, Q9 4.4×, Q15 3.8×, Q5 3.5× and Q32
       3.3×; on 500k, Q37 11× and Q36 and Q38 about 5×.
   - **Fewer reducers, each with more memory** (2026-12-06, ae86101; 2m, one scan, two
     alternating rounds, best of both, on AC power at load about 2.5):
     - Through `HINTS`: 64 reducers at the planned 16 MiB each, then 4 at 256 MiB, 2 at
       512 MiB and 1 (the gather plan). All match DuckDB, and nothing spills but the gather
       plan.
     - **The 15 hash queries:** 1,601 ms at 64 reducers, 1,517 at 4 and 1,537 at 2, against
       DuckDB's 620. All 31: 2,459, 2,363 and 2,380 ms (2.0×, 1.9×, 1.9×).
     - **Where it moved:** opening sessions, edge copies and the rest of the host fall from 194
       to 62 ms. But reducer time rises from 341 to 395 ms, as larger tables cost more per
       group (Q32's reducers 135 → 149 ms; Q9's 31 → 39), so the net gain is 84 ms. Scans are
       unchanged at 1,060 ms.
     - **Memory:** the largest peak falls from 332 to 294 MiB, and the small hash jobs' from
       about 110 to 30 MiB.
     - **The gather plan** is 4.7× DuckDB on the hash queries: with 2 million groups its
       finaliser spills 360 MiB and peaks at 1 GiB.
     - So the 64-way plan is under a tenth of the gap. The scan is most of it: 1,060 ms for
       those queries against DuckDB's 620 for the whole query. Four reducers per worker is the
       first native setting to try when stage 4 picks partitions per worker.
   - **Deferred past the first numbers:**
     - the reviews' structural findings (2026-12-06), unless one blocks the path;
     - TypeScript (v2-host stage 5);
     - buffer moves (stage 1 here);
     - **Workers and the node Wasm,** as the user set on 2026-12-06 ("focussing on native now,
       not wasm"). That means no Wasm builds, ceiling changes, Miniflare or Workers TS tests;
       checks are Rust only, plus a TS typecheck where TS changes. The node Wasm budget check
       fails meanwhile. **No longer in force:** CI builds both Wasm targets again.
1. **Core and single-thread executor.** **Implemented and tested 2026-12-10.** The
   single-thread executor has no mutex: it needs none, and the threaded one has it. Tests:
   `run/tests.rs` (every sequence of ten events), `edge/tests.rs`,
   `a_stalled_graph_fails_with_each_tasks_wait`, and every fixture job equal across tier order
   and 20 seeds, not 50. ClickBench queries run in tier order only.
   - the run states, `wake` and `park` behind one mutex;
   - the park rule and the `Stalled` error;
   - the buffer cycle, the four pool calls, and end of stream in order;
   - `assert_send` checks on the v2 drivers;
   - `run_native` moved onto it.
   - Tests:
     - exhaustive checks of the invariants on small state spaces;
     - every ClickBench query equal across tier priority and 50 seeds.
2. **Threaded executor, after cut-over** (decision 9). **Built 2026-12-10.** Local files came
   in round two (G, 53ddf03): reads `pread` the file into the scan's own read buffer, spill
   goes to temporary files, sinks write to a writer the caller gives, and a finished task's
   memory goes when it ends (section 5).
   - `assert_send::<StreamPoolSession>()` (done 2026-12-10);
   - per-task counters in place of the thread-local ones (done: none remain, and each task's
     counters are `TaskRun::pipeline`);
   - the worker pool, I/O threads, local reads, claim queues, spill to local files.
   - Tests, all in place (`thread_counts()` and `executors()` in `wcol/tests/common/jobs.rs`):
     - every query equal to the single-thread executor at 1, 2, 4 and N workers: the fixture
       jobs that loop over `executors()`, at 1, 2, 4 and 8 workers;
     - random I/O delays: `io_jitter` (feature `test-support`);
     - a full submission queue: one place, one I/O thread;
     - a job that spills: `run_native_runs_a_hash_job_to_its_gathers_rows`, on every
       executor;
     - a job that fails with reads in flight: `a_run_fails_with_reads_in_flight`.
3. **Planning for the native host.** **Built 2026-12-10.** A job body's `"host": "native"` sets
   the planner's `CrossSlot::Thread`; `run_native` refuses an edge planned to cross Durable
   Objects; `wcol::native_job` and the `wcol` command run a JSON job.
   `run_native::check_budget` sums each task's floor before any opens: a scan's new
   `scan::task::task_bytes` (scanner, combine tables, slots, a rows output's batch and
   top-k), a reducer's and a finaliser's `task_bytes`. The floors overstated
   what tasks open with, by up to 10 times on 500k at four workers (Q8: 521 MiB of floors, a
   56 MiB measured peak), so a budget set from them refused jobs that fit. **Settled in stage
   6:** a reducer's floor is its table at its opening size, what lets it spill, and its table
   grows past that only as the host grants.
   - `EdgeTransport::Thread`;
   - the edge size rule;
   - the budget check;
   - a CLI command.
   - Tests:
     - the plan round-trips: not needed natively, where the graph never leaves memory; each
       transport's wire byte is checked (`cross_slot_edges_take_the_configs_transport`);
     - an over-budget plan is refused with its sum: `a_graph_over_the_budget_is_refused_with_its_floors`;
     - edge sizes match on both ends: `each_edges_two_ends_are_one_size`, and the floor,
       `many_reducers_carry_their_widest_group`.
4. **Measure, one setting at a time from the baseline.** **Workers measured 2026-12-10,** on
   the merged tree (B's copies in), with `npm run bench:scaling` (`scripts/native-scaling.ts`):
   T workers and T scans against DuckDB with `SET threads = T`, fastest of 5, every answer
   checked against DuckDB's, load 1.35 at the start (an idle machine; the rise to 3 during
   T=4 and T=8 is the run itself). All 33 queries matched at every T on both files. Totals
   over the 33 queries, wall ms (speedup):

   | T | 500k WCOL | 500k DuckDB | 2M WCOL | 2M DuckDB | 2M WCOL CPU ms | 2M idle ms | 2M lock ms |
   | --- | --- | --- | --- | --- | --- | --- | --- |
   | 1 | 403 | 261 | 1,843 | 1,256 | 1,861 | 0.4 | 0.1 |
   | 2 | 326 (1.24) | 182 (1.43) | 1,189 (1.55) | 810 (1.55) | 2,058 | 99 | 0.6 |
   | 4 | 353 (1.14) | 123 (2.11) | 963 (1.92) | 569 (2.21) | 2,358 | 464 | 4.4 |
   | 8 | 408 (0.99) | 128 (2.03) | 1,076 (1.71) | 436 (2.88) | 2,986 | 2,151 | 25 |

   Q32 on 2M: 243, 139, 105, 92 ms against DuckDB's 108, 91, 47, 32; peak 306 to 504 MiB,
   no spill, 4,287 to 4,729 edge moves. Q33: 269, 154, 100, 95 against 172, 106, 64, 43; peak
   284 to 644 MiB. Both scale better than the total (2.6 and 2.8 times at T=8), since their
   time is in sixteen reducers; peak grows with scans, each holding its own combine tables.

   **Where scaling stops, and why:**
   - **On 500k, at two workers: too few row groups.** Scans claim whole row groups, and 500k
     has five (four of 122,880 rows), so no more than four scans do useful work, and queries
     of a few milliseconds are dominated by work that does not divide. Idle time is 54 per
     cent of worker time at T=8.
   - **On 2M, at four:**
     - *Slower kernels per row past four cores.* For the same work, summed over the 33
       queries from T=1 to T=8: scan steps 1,968 to 2,359 ms (+20%), the hash lookups and
       updates +48%, reducer steps 326 to 692 ms (2.1 times, upserts 182 to 388). The machine
       has four performance cores sharing a 16 MiB L2, then six efficiency cores sharing 4
       MiB: past four, workers run on slower cores with less cache, and the hash kernels are
       memory-bound.
     - *Uneven division.* 17 row groups over 8 scans: a query waits for the scan that takes a
       third. Idle is 25 per cent of worker time at T=8, 12 at T=4.
     - *Serial open.* Sessions open on one thread before the workers start: Q32's open goes
       from 2.7 to 11 ms, Q33's from 3.4 to 18, as scans are added.
   - **Not the scheduler or the data plane:** time waiting for the scheduler's lock is 25 ms
     against 2,742 ms of steps at T=8 (under 1 per cent), and frames cross edges without a
     copy (host read and edge input copies are 0 bytes).
   - **More row groups (2026-12-10).** `hits_subset_2m_rg32k` is `hits_subset_2m` rewritten by
     the same DuckDB with `ROW_GROUP_SIZE` 32,768: the same rows (equal row-hash sums), codec,
     encodings and types, in 62 row groups instead of 17. Both files in one run, 5 runs each,
     load 1.7 to 3.2, totals over the 33 queries (speedup over T=1):

     | T | WCOL, 17 groups | WCOL, 62 groups | DuckDB, 17 groups | DuckDB, 62 groups |
     | --- | --- | --- | --- | --- |
     | 1 | 1,815 | 1,827 | 1,197 | 1,360 |
     | 2 | 1,111 (1.63) | 1,094 (1.67) | 787 (1.52) | 913 (1.49) |
     | 4 | 921 (1.97) | 838 (2.18) | 514 (2.33) | 617 (2.20) |
     | 8 | 996 (1.82) | 870 (2.10) | 431 (2.78) | 525 (2.59) |

     Worker idle at T=8 falls from 2,255 to 814 ms, so uneven division was most of the idle
     time. Scaling still stops at four: from T=4 to T=8, CPU time grows from 2,340 to 3,427 ms
     for the same work, the slower cores above. DuckDB is slower on the smaller groups at every
     T, so part of WCOL's gain against it (2.31 to 1.66 times at T=8) is DuckDB's loss. Q32 is
     unchanged (its time is in reducers); Q33 at T=8 goes from 97 to 86 ms and its peak from
     644 to 548 MiB.
   - **Round two's baseline (2026-12-10).** Commit 7ffcd6e, with no round-two work merged:
     `npm run bench:scaling`, 5 runs, at 1, 2, 4, 8 and 10 threads. Ten is every core of this
     Apple M4: four performance cores and six efficiency cores. DuckDB runs under a 4 GB
     `memory_limit`. Each file started once the one-minute load was under 3, since other
     builds were running on the machine; a first pass at load 4 to 17 was discarded. All 33 queries matched
     at every T on every file. Totals over the 33 queries, wall ms (speedup over T=1):

     | T | 500k WCOL | 500k DuckDB | 2M WCOL | 2M DuckDB | 2M, 62 groups, WCOL | 2M, 62 groups, DuckDB | 6M WCOL | 6M DuckDB |
     | --- | --- | --- | --- | --- | --- | --- | --- | --- |
     | 1 | 420 | 274 | 1,864 | 1,239 | 1,843 | 1,350 | 6,368 | 4,199 |
     | 2 | 338 (1.24) | 189 (1.45) | 1,148 (1.62) | 809 (1.53) | 1,106 (1.67) | 929 (1.45) | 4,388 (1.45) | 2,791 (1.50) |
     | 4 | 356 (1.18) | 131 (2.09) | 973 (1.92) | 547 (2.27) | 870 (2.12) | 618 (2.19) | 2,642 (2.41) | 1,599 (2.63) |
     | 8 | 362 (1.16) | 134 (2.04) | 1,089 (1.71) | 473 (2.62) | 919 (2.01) | 531 (2.54) | 2,854 (2.23) | 1,238 (3.39) |
     | 10 | 387 (1.09) | 135 (2.03) | 1,254 (1.49) | 471 (2.63) | 948 (1.94) | 525 (2.57) | 2,770 (2.30) | 1,140 (3.68) |
     | Load | 2.7 to 2.9 | | 2.9 to 4.5 | | 2.8 to 3.6 | | 2.1 to 6.6 (3.4 to 6.6 at T=8 and 10) | |

     The row groups are 5, 17, 62 and 49. WCOL's worker idle time, scheduler lock wait and
     open time, summed over the 33 queries, ms (idle / lock / open):

     | T | 500k | 2M | 2M, 62 groups | 6M |
     | --- | --- | --- | --- | --- |
     | 1 | 1 / 0.1 / 22 | 0 / 0.1 / 71 | 0 / 0.1 / 52 | 0 / 0.1 / 104 |
     | 2 | 126 / 0.3 / 38 | 94 / 0.4 / 93 | 32 / 1.1 / 75 | 75 / 5.1 / 185 |
     | 4 | 478 / 1.2 / 64 | 576 / 3.7 / 177 | 245 / 4.6 / 119 | 714 / 11 / 232 |
     | 8 | 1,192 / 3.8 / 76 | 2,304 / 21 / 300 | 912 / 24 / 213 | 3,343 / 86 / 459 |
     | 10 | 1,931 / 4.9 / 75 | 3,381 / 38 / 382 | 1,372 / 49 / 255 | 4,518 / 114 / 528 |

   - **Where scaling stops, and why.** At four threads on every file except 500k, where it
     stops at two (five row groups). On 6M WCOL reaches 2.41 times at four and 2.30 at ten,
     while DuckDB goes on to 3.68. The evidence, from these runs and from a copy of the tree
     built with counters and with the system allocator (in the scratchpad, not committed), 6M
     unless said:
     - *Slower cores past four.* From T=4 to T=10, for the same rows, CPU time grows 66 per
       cent for WCOL (8,390 to 13,944 ms) and 43 per cent for DuckDB (5,582 to 7,963). Clamped
       to the efficiency cores (`taskpolicy -c background`), Q9, Q20, Q23, Q32 and Q33 take
       4.2 times as long at T=1. The clamp also lowers the clock, so this overstates the gap.
       Other work on the machine, a load of 2 to 3, also holds performance cores, which likely explains why
       T=2 already costs 27 to 29 per cent more CPU than T=1 for both engines.
     - *Serial open.* Sessions open one after another before the workers start, and each scan
       opens with its buffers: 26 MiB on average, 46 MiB for Q20, about 2 ms each. Open time
       goes from 104 ms at T=1 to 232 at T=4 and 528 at T=10, 19 per cent of the wall at
       T=10. On 2M it goes from 71 to 382 ms, 30 per cent. Q20 at T=10 spends 22 of its 70 ms
       opening ten scans. DuckDB opens nothing serially.
     - *Coarse units.* A scan claims whole row groups. On 2M (17 groups) the longest scan's
       steps, summed over the queries, stay at 518, 509 and 499 ms at T=4, 8 and 10, while
       step time per thread falls from 474 to 255: the longest scan decides the wall. On 6M
       (49 groups) the longest scan is close to the mean (1,093 against 1,058 ms at T=10), so
       6M loses to the slower cores and open, not to division. DuckDB divides row groups.
     - *The benchmark's counting allocator.* `native_bench` counts every allocation in three
       shared atomics (`alloc_track`). With it, one allocation and free of a four-slot `Vec`
       takes 26 ns on one thread and 1.1 µs on each of ten threads at once; with the system
       allocator, 22 to 39 ns. Q24 to Q26 (top-k rows) allocate 1 to 2 million times a run,
       at every T. With the system allocator, WCOL's 6M totals are 4 per cent lower at T=1
       and 13 to 18 per cent lower from T=4 (2,354 against 2,853 ms at T=4, 2,332 against
       2,830 at T=10, a speedup of 2.76 at T=10). Q26 alone goes from 224 to 59 ms at T=10. On
       2M the difference is 1 per cent. So the 6M WCOL numbers above understate its
       scaling. The per-row allocations are themselves a cost of the top-k path.
     - *Not the scheduler.* Lock wait is 114 ms against 13,568 ms of steps at T=10 (0.8 per
       cent).
   - **Allocations per task dispatch** (`run_native/threads.rs`), from counters in the copy,
     one run of the 33 queries on 6M with the counting allocator:

     | T | Dispatches | Per query | Passes | Dispatches allocating `wakes` | `wakes` allocations | Completion deques allocated |
     | --- | --- | --- | --- | --- | --- | --- |
     | 1 | 107,811 | 3,267 | 259,995 | 56,736 | 59,101 | 2,329 |
     | 4 | 71,201 | 2,158 | 136,280 | 31,145 | 33,247 | 1,815 |
     | 8 | 76,697 | 2,324 | 155,005 | 39,273 | 45,421 | 1,499 |
     | 10 | 80,061 | 2,426 | 162,608 | 43,484 | 50,958 | 1,300 |

     - **Where they come from.** A dispatch is one `Task::run_until_blocked`. Its `wakes` vector
       allocates on the first wake, in about half the dispatches, and again each time it
       grows past four. `Worker::completions` takes the task's deque with `mem::take`, so the
       next completion allocates a new one. Apart from errors, and the buffers that owned reads
       and spill runs hold, nothing else in the dispatch path allocates.
     - **What they cost.** Each allocation and free takes 22 to 39 ns with the system
       allocator, with 1 to 10 threads at once; pushing to and clearing a reused vector takes
       2 to 7 ns. At T=10 that is about 2 ms of CPU across ten workers in a 2.3 s run, under
       0.1 per cent. Under `native_bench`'s counting allocator each costs about 1.1 µs, about
       56 ms of CPU, 0.4 per cent of 13.9 s.
     - **So reusing the vector is not worth it for time.**
   - **Sessions open on the workers (2026-12-10).** A task's session opens on the thread that
     first runs it, outside the scheduler's lock (`Unopened::open`), so a worker starts on its
     first task as soon as that one is open while other workers open theirs. Every floor is
     still reserved before any task opens. Against its parent (fb4c56d), both built with the
     aligned layout and run in alternating rounds with `native_bench`'s counting allocator, 2
     rounds of 3 runs, the fastest of 6 per query, load 2.2 to 3.0. Totals over the 33
     queries, wall ms / open ms; open is the serial open before, and summed over the threads
     that opened after:

     | T | 6M before | 6M after | 2M before | 2M after |
     | --- | --- | --- | --- | --- |
     | 1 | 6,359 / 92 | 6,482 / 94 | 1,849 / 59 | 1,846 / 58 |
     | 4 | 2,471 / 208 | 2,506 / 351 | 862 / 155 | 785 / 233 |
     | 10 | 2,355 / 445 | 2,028 / 1,514 | 1,023 / 338 | 777 / 1,044 |

     At ten threads the wall falls 14 per cent on 6M and 24 on 2M, the speedup over T=1 from
     2.70 to 3.20 and from 1.81 to 2.38; at four, 9 per cent on 2M and within the noise on 6M;
     at one, within the noise. Every answer matched between the two, but for Q24 on 6M at T=4,
     whose rows 5 and 6 tie on `EventTime` and swap (its order of ties already differed between
     thread counts before). An open takes longer when ten run at once: summed open time is 3.4
     times the serial one at T=10 on 6M. That is not yet explained; it no longer holds back the
     workers that are not opening.
   - **A scan's buffers are sized for one row group, not its share.** A scan reserves pages
     and dictionaries for the row group of the file that needs the most (`footer_budgets` in
     `wcol-parquet`), since it may claim any row group at run time, and a read window of fixed
     size; so its reservation does not grow with the units it claims. On 6M at T=10 a scan
     opens with 35 MiB for Q5, 46 for Q20 and 54 for Q33. Of that, the read window is 16 MiB
     (11 to 15 used at its peak), and the pages are the read columns' uncompressed chunks in
     the largest row group, summed: 4.5 MiB for Q5, 25 for Q20 and Q33, which read `URL`. A
     page cannot be bounded tighter than its chunk from the footer alone. These are C's
     (`scan/`, `wcol-parquet`), and not changed here.
   - **After round two (2026-12-10).** Commit 46de12c: C's round two, D's floors, G's grants,
     sessions opened on the workers, and timed runs with counting off (memory from a separate
     counted run). `npm run bench:scaling`, 5 runs. T=1, 2 and 4 in one pass per file. In that
     pass the load rose to 4 and 5 at T=8 and 10, and DuckDB's own totals there were 8 to 44
     per cent over the baseline's, so T=8 and 10 were run again one block at a time, each
     started at load under 2.5: their DuckDB totals are within 6 per cent of the baseline's.
     All 33 queries matched at every T. Totals over the 33 queries, wall ms (speedup over
     T=1), beside the round's baseline above:

     | T | 2M, 62 groups, WCOL | baseline | 2M, 62 groups, DuckDB | 6M WCOL | baseline | 6M DuckDB |
     | --- | --- | --- | --- | --- | --- | --- |
     | 1 | 1,861 | 1,843 | 1,370 | 6,347 | 6,368 | 4,278 |
     | 2 | 1,026 (1.81) | 1,106 (1.67) | 937 (1.46) | 3,445 (1.84) | 4,388 (1.45) | 2,736 (1.56) |
     | 4 | 730 (2.55) | 870 (2.12) | 673 (2.04) | 2,375 (2.67) | 2,642 (2.41) | 1,712 (2.50) |
     | 8 | 605 (3.08) | 919 (2.01) | 499 (2.75) | 1,822 (3.48) | 2,854 (2.23) | 1,185 (3.61) |
     | 10 | 583 (3.19) | 948 (1.94) | 496 (2.76) | 1,708 (3.72) | 2,770 (2.30) | 1,148 (3.73) |
     | Load | 3.0 to 3.4; 2.4 to 3.5 at T=8 and 10 | | | 1.9 to 3.5; 2.4 to 4.4 at T=8 and 10 | | |

     - *Scaling no longer stops at four.* On 6M WCOL reaches 3.72 times at ten against
       DuckDB's 3.73, and its total is 1.49 times DuckDB's (2.43 in the baseline). On 2M, 62
       groups, 3.19 against 2.76, and 1.18 times DuckDB's (1.81).
     - *T=1 is unchanged* (within 1 per cent), so the gain is in what grows with T: the serial
       open and the counting allocator's shared counters. Q26 at T=10 on 6M takes 47 ms,
       against 224 under the counting allocator in the baseline and 59 with the system
       allocator in F's copy.
     - *What is left, at T=10* (idle / lock wait / open, summed, ms): 6M 3,377 / 199 / 1,422,
       against 4,518 / 114 / 528 in the baseline; 2M, 62 groups, 1,154 / 42 / 736, against
       1,372 / 49 / 255. Open time is now summed over threads opening at once. With counting
       off it is still 2.7 times the serial open on 6M, so the counting allocator is not why
       parallel opens are slower. From T=4 to T=10 WCOL's CPU time still grows 43 per cent
       for the same work (8,777 to 12,536 ms on 6M), DuckDB's 33: the slower cores remain.
   - **Reducer counts (round three, 2026-12-11).** Measurement only, no planner change.
     `scripts/native-partitions.ts` (removed 2026-12-22; last in `7a6a237d`) ran each of the 15
     aggregation queries that plan hash reducers (Q4, Q5, Q8 to Q16, Q30 to Q33) at the
     planner's default and at `{"hashReducers": N}` for N = 4, 8, 16, 32 and 64, at T=4 and a
     2 GiB budget: 3 runs on full hits, 5 on 6M. Every run was under the brief's `flock`, with
     the load checked inside the lock (1.9 to 3.0 at start), and every answer matched the
     default's. The default is 128 reducer tasks for all 15 queries. Q9 has two families, so N
     gives it 2N tasks, and its default is 2 × 64.
     Each count ran twice:
     - at the planner's table target of 16 MiB per reducer, so N reducers hold at most
       N × 16 MiB of groups before they spill;
     - with the budget split evenly (`targetGroupBytes` = 2 GiB / N).

     At 128 the two coincide, so the default ran in both passes: the same plan twice.
     Full hits, summed over the 15 queries (time, growth, spill, grants), or the range or
     largest over them (floors, peaks):

     | Reducers | Target | Time, s (median) | Fastest, s | Growth, s | Spill, GiB | Floors, MiB | Grants / refusals | Engine peak, MiB | Footprint, MiB | Resident, MiB |
     | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
     | default (128) | 16 MiB | 50.2 | 48.1 | 4.3 | 28.2 | 1,446–1,617 | 12,172 / 7,688 | 2,045 | 1,937 | 2,469 |
     | 4 | 16 MiB | 84.5 | 83.6 | 0.1 | 36.6 | 197–309 | 663 / 0 | 367 | 361 | 551 |
     | 8 | 16 MiB | 70.1 | 66.4 | 0.2 | 31.8 | 237–351 | 1,277 / 0 | 473 | 446 | 784 |
     | 16 | 16 MiB | 68.4 | 62.3 | 4.2 | 28.1 | 319–500 | 2,480 / 0 | 686 | 654 | 1,336 |
     | 32 | 16 MiB | 64.9 | 53.8 | 13.8 | 25.0 | 481–829 | 4,870 / 0 | 1,111 | 1,098 | 1,756 |
     | 64 | 16 MiB | 63.7 | 53.6 | 45.7 | 17.2 | 805–1,477 | 9,340 / 41 | 1,963 | 1,981 | 2,437 |
     | 4 | budget / N | 61.8 | 61.0 | 2.6 | 14.1 | 197–309 | 1,126 / 32 | 1,959 | 1,954 | 2,590 |
     | 8 | budget / N | 56.1 | 54.4 | 3.2 | 14.3 | 237–351 | 1,993 / 61 | 1,999 | 1,961 | 2,545 |
     | 16 | budget / N | 60.1 | 52.6 | 9.9 | 14.4 | 319–500 | 3,475 / 133 | 2,038 | 2,084 | 2,800 |
     | 32 | budget / N | 67.3 | 58.8 | 54.0 | 15.1 | 481–829 | 5,900 / 389 | 2,042 | 2,057 | 3,072 |
     | 64 | budget / N | 75.1 | 62.0 | 81.1 | 16.5 | 805–1,477 | 9,522 / 1,587 | 2,045 | 2,104 | 2,469 |

     Growth is time in table growth, summed over tasks. Footprint is `ri_phys_footprint`.
     Resident over 2 GiB is macOS keeping freed pages between runs in one process, not engine
     memory. The largest floors at 64 are Q9's 128 tasks.
     - *At 128, floors take most of the budget.* The default's reducers reserve 1.4 to 1.6 GiB
       of floors, about 9.25 MiB each in run and merge buffers used only when spilling (G).
       That leaves 0.4 to 0.6 GiB for tables. Every query with more groups than that spills
       and is refused grants: 7,688 refusals over the 15. At 4 to 16 reducers, floors are 0.2
       to 0.5 GiB.
     - *At the planned target, fewer reducers are slower.* Four reducers hold 64 MiB of groups,
       so they spill more (36.6 GiB against 28.2) and leave threads idle. At every count below
       128 the total is 1.27 to 1.68 times the default's.
     - *With the budget split, fewer reducers spill half as much* (14.1 GiB at 4 against 28.2).
       Five queries stop spilling altogether: Q12, Q14 and Q30 at every split count, and Q4 and
       Q15 at 4 to 16. Q33 falls to 0.66 of the default's time, Q12, Q14 and Q15 to 0.72 to
       0.76, and Q31 to 0.82.
     - *Less spill is not always faster.*
       - Q32 has 100 M groups. At any split count it spills 7.8 GiB against 13.1 at the
         default, yet takes 21.2 to 26.2 s against 16.7. With 4 to 16 reducers the last merges
         are few and large: idle time, summed, is 12.6 to 41.9 s against 0.4 to 0.6.
       - Q4 has no spill at 4 to 16 with the split, yet is slower than the default with its
         0.5 GiB of spill. Upserts take 1.7 to 2.1 s, summed, against 1.1 in the default's
         16 MiB tables.
     - *Table growth hits a slow path on macOS.* Growing tables of a few MiB on four threads at
       once sends the system allocator's `realloc` (its medium zone) through `vm_copy` and
       `madvise`.
       - It costs 15 to 50 ms per grow, and grows worse with each run in one process.
       - Growth summed is 45.7 s at 64 reducers with the planned target and 81.1 s with the
         split, against 4.3 s at the default.
       - It strikes unevenly. One plan, Q33's default, took 12.3 s in one pass and 20.0 s in
         the other: 3.5 against 13.8 s of growth.
       - So above 16 reducers the counts are not compared fairly.
       - It belongs to the native host's allocator (G) and `grow` in `table.rs` (H).
       - Workers' Wasm allocator does not take this path.
     - *Best count per query on full hits* (median ms; groups are the fewest new groups at any
       setting, exact where some setting did not spill):

       | Query | Groups, M | Default: ms, spill MiB, refusals | Best: N, target | ms | Spill, MiB | Refusals | Of default | DuckDB ms |
       | --- | ---: | --- | --- | ---: | ---: | ---: | ---: | ---: |
       | Q4 | 17.6 | 1,572, 502, 192 | default | 1,572 | 502 | 192 | 1.00 | 442 |
       | Q5 | 6.0 | 914, 0, 0 | default | 893 | 0 | 0 | 0.98 | 644 |
       | Q8 | 18.0 | 2,279, 745, 125 | 64, 16 MiB | 2,217 | 541 | 0 | 0.97 | 582 |
       | Q9 | 18.0 | 2,672, 735, 41 | default | 2,672 | 735 | 41 | 1.00 | 797 |
       | Q10 | 1.2 | 283, 48, 0 | default | 283 | 48 | 0 | 1.00 | 177 |
       | Q11 | 1.2 | 321, 50, 0 | 64, 16 MiB | 293 | 50 | 0 | 0.91 | 193 |
       | Q12 | 6.0 | 1,156, 533, 144 | 16, budget / N | 826 | 0 | 0 | 0.72 | 694 |
       | Q13 | 10.7 | 1,984, 954, 268 | default | 1,984 | 954 | 268 | 1.00 | 1,061 |
       | Q14 | 6.5 | 1,274, 593, 124 | 4, budget / N | 944 | 0 | 0 | 0.74 | 768 |
       | Q15 | 17.6 | 1,767, 502, 192 | 8, budget / N | 1,351 | 0 | 0 | 0.76 | 555 |
       | Q16 | 25.1 | 3,529, 1,379, 723 | default | 3,487 | 1,380 | 723 | 0.99 | 1,767 |
       | Q30 | 5.7 | 1,430, 500, 132 | 16, budget / N | 1,195 | 0 | 0 | 0.84 | 856 |
       | Q31 | 13.2 | 1,994, 1,055, 274 | 8, budget / N | 1,632 | 527 | 4 | 0.82 | 930 |
       | Q32 | 100.0 | 16,722, 13,463, 2,589 | default | 16,722 | 13,463 | 2,589 | 1.00 | 5,319 |
       | Q33 | 20.2 | 12,315, 7,776, 2,884 | 32, budget / N | 8,151 | 3,920 | 116 | 0.66 | 6,629 |
       | Sum | | 50,211 | | 44,224 | | | 0.88 | 21,414 |

       Where the best is the default but faster than the first column, it is the same plan's
       second pass.
     - *No one simple rule does better than the default, as measured.* Summed over the 15
       queries:
       - Reducers equal to threads (4): 1.68 of the default's time at the planned target, 1.23
         with the split.
       - Sized by groups (groups × 384 B / 16 MiB, rounded up to a power of two from 4 to 64):
         1.27 at the planned target, 1.50 with the split. On full hits it picks 64 for 13
         queries and 32 for Q10 and Q11.
       - The best fixed count is 8 with the split, at 1.12.
       - With growth taken out (fastest run minus growth / 4, an estimate that flatters the
         larger tables), 32 with the split would be 0.96 and sized by groups 0.89.
     - *Gap to DuckDB:* over these 15 queries WCOL's default takes 50.2 s and DuckDB 21.4 (the
       brief's runs at the same budget). Picking the best of the 11 settings for each query
       gives 44.2 s, closing 21 per cent of the gap (19 by fastest runs). That is a per-query
       choice of the fastest of 11 noisy samples, so it flatters a little. No fixed count
       closes any of the gap.
     - *6M* (5 runs): the default takes 1,905 ms over the 15 queries.
       - Four reducers with the split take 1,781 (0.93), and 8 take 1,785.
       - At the planned target every smaller count is slower: 2.6 to 5.3 s.
       - The best per query is 1,557 (0.82).
       - Q32 takes 334 ms at 4 with the split, against 489 to 536 at the default, with no
         spill against 315 MiB.
     - *Grants against table occupancy.* These samples come from a probe in a scratch copy,
       never committed: one sample per grant, refusal and spill put, with pool free, floors,
       grants held, and each table's `groups` and `capacity` (H's names), taken when a reducer
       asks to grow. It costs 36 to 239 ns a sample, at most 0.84 ms a query, so it does not
       move the timings. Full hits, Q4, Q13 and Q31 to Q33, one run per setting:
       - At the default, refusals start once floors plus grants reach the budget (2,044 to
         2,048 MiB reserved), after 154 to 389 ms. Q33 is the exception: 0.9 s in one pass and
         6.9 s in the other, since grants go first come, first served. By then 429 to 600 MiB of
         grants are held, and that stays flat for the rest of the run. The tables that had
         asked were 51 to 100 per cent full.
       - With 8 or 32 reducers and the budget split, grants reach 1.4 to 1.7 GiB before the
         first refusal. Refusals come once a doubling no longer fits (1,880 to 2,048 MiB
         reserved): 4 to 190 of them, against 192 to 5,694 at the default.
       - At the planned target, 8 or 32 reducers hold a flat N × 16 MiB (102 to 516 MiB) with
         no refusals: their tables reach the target and spill.
       - So grants against occupancy do not pick the count. What decides is the budget left
         once N floors are reserved, and the target each reducer may grow to. If a lasting
         counter is wanted, it is pool free and floors at each refusal, in G's files.
     - Every cell, the probe series and the probe's diff are in F's round-three notes,
       outside the repo; the reports were not committed.
   - **Next:**
     - why sessions opening at once each take about three times as long as one alone;
     - units smaller than a row group, for cores of unequal speed;
     - the per-row allocations of the top-k path (Q24 to Q26).
     - Full hits needs the user's OK for the DuckDB oracle.
   - **Data:**
     - `hits_subset_500k` for correctness and per-kernel profiles;
     - `hits_subset_2m`, `hits_subset_2m_rg32k` (62 row groups) and the 1 GB `hits_subset` for
       scaling;
     - synthetic data skewed on purpose: one heavy key, a few heavy partitions;
     - all under the same memory budgets.
     - Full hits only with the user's OK.
   - **Settings, varied in this order** (workers and partitions are measured; the rest are
     outstanding):
     - workers: 1, 2, 4, 8, and every core (all measured; every core is 10);
     - partitions per worker: 1 to 16, as reducer counts 4 to 64 at T=4 (measured in round
       three, above);
     - port buffer size: ceilings and totals ×1, ×4;
     - combiner table size, cache-sized against today's;
     - reducer table size: Q32 at 16 MiB, at 256 MiB and with no spill, to price a spill.
     - Only if the numbers show a need: scanner reservation, affinity, time slices.
   - **Each run against DuckDB** with the same threads and memory limit. Threads match; DuckDB
     runs under a 4 GB `memory_limit` (`ORACLE_MEMORY`), and WCOL under none, since its floors
     overstate (stage 3).
   - **Metrics** (measured: time, CPU time, peak memory, worker idle time, buffer moves and
     spill bytes; outstanding: cycles per row, memory bandwidth, time in the ready queue, cache
     misses and hardware counters):
     - time and CPU time;
     - CPU cycles per row;
     - memory bandwidth;
     - peak memory;
     - worker idle time;
     - each task's time in the ready queue;
     - buffer moves per frame;
     - spill bytes;
     - cache misses.
     - Hardware counters where the platform gives them (`perf` on Linux).
5. **Copies:** **done 2026-12-10** but for the scan's read on Workers.
   - frames encoded straight into output slots: **done** for combiner frames (2026-12-08) and
     reducer and row frames (B, copies 3 and 4);
   - the reducer decoding from its input slot: **done 2026-12-10,** with the streaming
     finaliser. The pool lends each a full input slot, and its stream reads frames where they
     lie. It copies only a frame a slot's end cuts, carried into its own buffer until the next
     slot completes it;
   - the native host reading straight into the scan's read buffer: **done 2026-12-10;**
   - the WCS egress building row frames in place, and its ingress decoding them in place:
     **done** (B, copies 4 and 5);
   - frames cut to each edge's buffer size, so every slot holds whole frames: **done** (B),
     with a reducer's output edge floored at one widest group (F).
   - Re-measure stage 4's baseline settings: done, the workers numbers above include B's
     copies.
6. **More memory on demand, after stage 4 has priced a spill** (section 6). **Outstanding,**
   but for the reducer half done on 2026-12-06 (below); Q32 is the case to measure:
   - in reducer v2: `Grow { op, extra_bytes, temporary_bytes }`, a full table that says
     which part ran out, and growing only that part, by doubling;
   - a larger merge fan-in through the same request;
   - in the host: the pool, `grant` as `request <= pool`, temporary bytes returned after the
     growing step, and each freed allocation credited back when it is freed;
   - reducers opened at the table size stage 4 picks.
   - **Done 2026-12-06 (a1f6236), without the pool or `Grow`:**
     - reducers open at 4,096 groups;
     - a full table says which part ran out, and that part doubles up to the planned size;
     - the old index is freed before the new one is built;
     - `bytes_for` counts the one old buffer a doubling holds;
     - spill points are unchanged.
   - **Built 2026-12-10:** `Grow` as one more reducer host op, the pool
     (`run_native/memory.rs`), temporary bytes returned after the growing step, and an ended
     task's floor and grants credited back once its session is dropped. A reducer's floor is
     now its table at 4,096 groups (`Reducer::floor_bytes`). Workers grants every growth.
   - **Built 2026-12-11:** merge fan-in through the same request; the floor keeps a spill
     block and two merge blocks (section 6).
   - Tests and measures, all **done** (section 6 has the numbers):
     - `grant` and the pool on small cases: refusals, temporary bytes returned, credits only
       on release (`run_native/memory.rs`);
     - each part of the table grown alone, with results equal to a table opened at that size;
     - an allocation failure after a grant fails the task, out of memory; the run fails with
       it, so nothing stays reserved;
     - every query equal with grants on and off: the reducer simulator with every growth
       granted, some, and none (`wcol-aggregate/tests/sim`), a native job at three budgets
       on every executor, and the 6M subset at 256 MiB against DuckDB;
     - engine memory never above the budget: counted in each simulated step, a reducer holds at
       most its floor, what it was granted, and, within the growing step, the temporary
       bytes; the 6M subset's engine peaks stay under 256 MiB;
     - Q32 spills less, or not at all, with the same budget: not at all at 2 GiB;
     - grants against an even split at open, on uniform and skewed group counts. Skewed
       means synthetic keys chosen so one partition gets most of the unique groups;
     - whether early grants leave later reducers short. They do where the pool is small (Q32
       at 256 MiB, Q33); a soft policy follows only if that costs more than it saves.
7. **Scheduler follow-ups, only where stage 4, 5 or 6 shows a need:** time slices,
   reservation, affinity, atomic run states. **Outstanding, and none needed yet:** the
   scheduler's lock is under 1 per cent of step time at eight workers.
8. **Multiprocess host,** after stage 4 (section 4's edge table). Built and tested 2026-12-10,
   **removed 2026-12-22:** nothing used it but its own command and tests, and one process's
   threads were enough. `dd7cd522` is the last commit that has it.

## Tests

Status as of 2026-12-10, after each item:

- **Core:** `wake` and `park` over every interleaving of two events and one park. **In place,**
  wider: every sequence of ten wakes, starts, parks and finishes (`run/tests.rs`).
- **Buffers:** no buffer is ever in two places, and `End` never passes a published buffer.
  **In place:** `edge/tests.rs`.
- **Equivalence:** every executor, seed and worker count gives the same rows. The single-thread
  executor also matches Miniflare (one-host.md stage 5), and DuckDB on subsets. **In place**
  for the fixture jobs on every executor and DuckDB's answers; ClickBench in tier order, and
  at 1 to 8 threads by `bench:scaling`. Miniflare is not compared here.
- **Bounds:** engine memory's measured peak is at most the budget: floors plus grants. No step
  allocates where it does not on Workers, except a granted `Grow`. Process memory is reported
  beside it, not checked. **Outstanding:** the floors overstate, so no test holds a peak to
  them; there are no grants.
- **Races at park:** room in the submission queue frees, a buffer arrives, or a completion
  lands just before a task parks. Each must leave the task Queued, never Idle. **In place** as
  the run-state model (a wake while `Running` marks it `woken`, and `passed` runs it again), and
  exercised by the threaded runs with a one-place queue and read jitter; no test forces each
  race's timing.
- **Stall:** a graph built to deadlock (a consumer waiting on an input no producer feeds)
  fails with `Stalled` and each task's wait reason, rather than hanging. **In place:**
  `a_stalled_graph_fails_with_each_tasks_wait`, `run_native_fails_a_graph_missing_a_producer`.
  A run whose edges cross to another process stalls only once their ends are released
  (`a_run_stalls_only_once_its_crossing_ends_are_released`).
- **Values whose size is not known at open:** a group key one byte over its edge's frame fails
  with `KeyTooLong`, and one that just fits arrives whole, on the scan's edge and on a
  reducer's (`a_group_key_over_the_scans_edge_fails_and_one_that_fits_arrives_whole`,
  `a_group_key_over_a_reducers_edge_fails_and_one_that_fits_arrives_whole`); a reducer's
  widest sketch group fits its floored edge (`many_reducers_carry_their_widest_group`). Unit
  tests hold the same limit: `KeyTooLong` in the combiner (`wcol-aggregate/src/combine/tests.rs`)
  and the reducer (`wcol-aggregate/tests/sim`).
- **Deliberate breaks** each of these tests must catch. **Not run as a set:** only the edge
  floor was broken on purpose (removing it makes 128 reducers fail with `Invalid(FrameBytes)`).
  The breaks that touch grants, credits and `Grow` wait for stage 6:
  - a lost `woken`, so a task parks with work waiting;
  - a task queued twice;
  - a run state changed outside the lock;
  - a completion applied while another worker steps the task;
  - `End` delivered before the last published buffer;
  - `End` dropped because the full queue held two buffers already;
  - a task parked after a step that reported `STEP_PROGRESS`, or with a read still offered;
  - a request taken before its submission place was reserved;
  - a stalled graph that hangs instead of failing;
  - a session touched by two workers at once;
  - a buffer returned to the wrong edge;
  - an edge whose two ends disagree on size;
  - a worker that blocks on a full submission queue;
  - a session dropped with a read in flight;
  - a port slot counted in both a task's sum and the edges';
  - a claim unit given to two scans;
  - a grant larger than the pool;
  - a grant that leaves out the temporary peak, or temporary bytes never returned;
  - memory credited back before it is freed, such as an edge's buffers before `End`;
  - the finaliser's floor granted to a reducer;
  - a reducer that grows without a grant, or spills after a grant;
  - a key-arena growth that rebuilds the index;
  - a failed allocation that leaks its task's reservation.

## Not in scope

- **Scanner reservation, affinity, pinning and time slices,** until stage 4 shows a need.
- **Taking memory back from a running task,** and memory on demand for anything but a
  reducer's table and merge (section 6).
- **LZ4 in process.** Compression stays on edges between Durable Objects (`native-frames.md`).
- **Larger frames.** `MAX_FRAME` stays the largest frame; stage 5 only cuts frames smaller to
  fit an edge. Port capacity is measured instead.
- **A native storage format.** The host scans Parquet with scanner v2.
- **The old host natively,** beyond what `run_native` already runs for equivalence tests.

## Coordination

Historical (2026-12-06): every item below is closed. Cut-over, the scan task and stages 1 to 3
have landed; stage 6's request to the reducer side is not sent yet.

- **v2 host, stage 1** (the reducer session): told on 2026-12-06 to build `run_native` as the
  single-thread executor (decision 2). Its reply: nothing conflicts, since `run_native` was not
  built yet.
  - It will build the pure core, tier-priority and seeded orders, per-task completion queues,
    and claim queues per group, with reads and spill in memory.
  - Edges copy through today's port API. The buffer-moving calls stay with this design's
    stage 1, so v2's stage 1 adds no pool calls.
  - The single-thread executor has no mutex. The threaded executor adds it.
  - It waits for the user to confirm in its own session before building.
  - Since the second review (2026-12-06), three things belong in what it builds: the park rule
    and the `Stalled` error (section 2), and `assert_send::<ReducerV2>()` (section 7). Sent on
    2026-12-06.
- **Scan task, stage 3** (the scanner session): no change to what it builds. Two notes for when
  it lands:
  - its engine pieces must be `Send` (section 7);
  - the copy-free target (stage 5) changes how its combiner output reaches the slot.
  - Sent on 2026-12-06, with the read-offer and park rules (sections 2 and 5), the
    thread-local counters, and a request for `assert_send` on the scan driver.
- **More memory on demand** (stage 6): `Grow`, the full table naming what ran out, and
  growing one part at a time are reducer v2's API. Built with the host's half, in one change,
  on 2026-12-10.
- **Order:** stage 0 needs one-host.md stages 3 and 4. Stages 1 and 3 do not need cut-over.
  Stage 2 starts after cut-over (decision 9). Benchmarks are of v2 jobs only.
