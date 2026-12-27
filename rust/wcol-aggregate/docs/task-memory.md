# A reducer task's memory: design

Status: proposed. Option A of the review (one sum, owned by the engine's v2 adapter), as the
user chose.

## Why

`Reducer::bytes_for` is exact for what the crate allocates, but a v2 reducer task holds more,
and nothing plans or reports the whole:

| Term | Size | Owner today | Counted |
| --- | --- | --- | --- |
| v2's table, spill block and read buffer, workspace (and a carry of one frame a stream whose slot cuts a frame, on Workers) | `Reducer::bytes_for` (the carries on top) | `wcol-reducer-v2` | yes: reported as the task's spill peak live bytes |
| Spill part buffer | `RUN_PART_BYTES`, 5 MiB, reserved at the first spill, on a host whose runs take R2's equal parts; none on one that takes any size (below) | `wcol-engine-v2/src/reducer_v2/spill.rs` (constant in `spill/r2/codec.rs`) | no |
| Pool input slots | one per scan: 4 MiB split over the inputs, a power of two from 16 to 64 KiB | `INPUT_SLOTS` (`port_budget.rs`); allocated by `stream_pool.rs` | no |
| Pool output slot | 128 KiB (one output) | `OUTPUT_SLOTS` (`port_budget.rs`); allocated by `stream_pool.rs` | no |
| Edge read-ahead (JS) | one per scan: 4 MiB split, 16 to 64 KiB each | `EDGE_READ_AHEAD` | no |
| Run read-ahead (JS) | one chunk ahead, within the segment being read: at most the longest read | `createRunPrefetch` | at run time only (`hostBytes`, `spillPrefetch`) |

The first four are in the task's Wasm memory; the last two are the host's. The planner sees
none of them: it gives a group target and asks `reducer_v2::config(program, 1)` only whether v2
can reduce.

## The change

### One pure sum in the adapter

```rust
/// Everything a v2 reducer task holds in Wasm memory, before it runs.
pub fn task_bytes(config: &Config, slots: Slots) -> Result<usize, ConfigError>
// = Reducer::bytes_for(config) + RUN_PART_BYTES
//   + config.inputs * slots.input + slots.output
```

in `wcol-engine-v2/src/reducer_v2/config.rs`, beside `config`. Each term keeps one owner: the crate's
`bytes_for`, the codec's part size, and the slot sizes (below). The part buffer is counted
whether or not the task spills: it is a bound, and v2 always runs with spill on.

### Slot sizes become plan data

**Built 2026-12-22, with less:** the graph carries no slot sizes. `Slots::for_ports` gives them
from the port counts, to the planner's sums and to `wcs_sp_open_graph` alike, so the host sizes
no slot. What was planned:

The host picked slot sizes from the port count (`portKiB`) and passed them to
`wcs_sp_open_graph`; Rust only received them. For the planner to sum them they must be known in
Rust before the task runs. The planner then owns them: the execution graph carries each task's
input and output slot KiB, from one Rust function of the port count, and the host opens the
pool with what the plan says instead of computing them. `port-budget.ts`'s `INPUT_RINGS` and
`OUTPUT_SLOTS` go; `EDGE_READ_AHEAD` stays the host's.

### Planned and reported

- **The planner** computes `task_bytes` for each v2 reducer task where it already calls
  `config`, at a budget share of 1 (the largest table the task can have), and records it in the
  execution graph and the job's plan report.
- **The task** computes it again at open with its real budget share, and reports it beside its
  Wasm memory high-water mark (`task_profile`), so planned and actual can be compared.
- **The host's memory** is bounded, not summed into Wasm: edge read-ahead at most 4 MiB a task
  (`EDGE_READ_AHEAD`), run read-ahead at most the longest read. The design records
  the bound; `hostBytes` keeps reporting what is used.

Nothing is rejected on this number yet: there is no isolate ceiling to check against, and
`budget_share` already shrinks a task's table when isolates are shared.

### Per module

- `wcol-engine-v2/src/reducer_v2/config.rs`: `Slots`, `task_bytes`.
- `wcol-engine-v2` (stream pool sizing): `slot_kib(ports)`, the rule `port-budget.ts` has today.
- `wcol-plan` execution graph: each reducer task's slot KiB and planned bytes; the
  builder computes them where it calls `config`.
- `cloudflare/src/node/program.ts`, `src/runtime/host/run-stream-pool.ts`: open the pool with
  the plan's slot sizes; report planned bytes in `task_profile`.
- `src/runtime/host/port-budget.ts`: input and output slot rules removed.

## Decisions to approve

1. **`task_bytes` in the adapter** sums `bytes_for`, the part buffer and the pool's slots; the
   part buffer counts whether or not the task spills.
2. **Slot sizes are plan data**, decided by one Rust function and carried in the execution
   graph; the host stops computing them. The alternative, a Rust copy of the TypeScript rule,
   is two implementations of one rule.
3. **Planned at budget share 1, reported at the real share.**
4. **Host memory is bounded, not added**: Wasm memory and JS memory are different limits.
5. **Report only for now**: no task is rejected or resized on the sum.

## Spill buffers by host

Since built (round three). A reducer's spill holds a part buffer only where its host needs one,
which the host says when it opens the session (`RunParts`, `wcol-exec/src/transport/spill.rs`):

- **R2** takes a run's multipart parts equal and at least 5 MiB but the last
  (`RunParts::Equal(RUN_PART_BYTES)`): writes collect in a 5 MiB part buffer, in the floor.
  Workers' FFI and the reducer server pass it.
- **A file** takes parts of any size (`RunParts::Any`): each of the reducer's writes is a part,
  put from where it lies in its spill block (`Reducer::pending_write`), so there is no part
  buffer and no copy. The native host passes it, and its floors drop 5 MiB a reducer: 640 MiB
  at 128 reducers.

The sum is now `Reducer::floor_bytes(config) + parts.buffer_bytes() + slots`
(`reduce::task_bytes(config, slots, parts)`), the table at its opening size and its growths
granted.

## Merge blocks by grant

Superseded 2026-12-13: partitioned spill has no merge, and a reducer holds one spill block and
one read buffer ([partitioned spill](partitioned-spill.md)). What follows is the record.

Since built (round three). `Reducer::floor_bytes` keeps the fewest spill blocks that let a
reducer finish: one to write and two to merge (`FLOOR_MERGE_BLOCKS`), three of `io_bytes`,
768 KiB at 256 KiB, where it kept `fan_in + 1`, 4.25 MiB. The block size is fixed; only their
count varies. At 128 reducers that is 96 MiB of floors where it was 544.

- A merge pass wants `min(fan_in, runs)` blocks. It counts the blocks it may hold: the floor's
  two, those granted before, and, once the table is empty for good, the table's bytes: it is
  released first (`table::release`). It asks the host for the rest in one `Grow`
  (`Growth::Blocks`, `extra` = missing × `io_bytes`, no temporary bytes).
- Refused, the pass merges as many runs as the blocks it holds take, two at least
  (`order_pass(runs, blocks)`), and asks again at the next pass: more passes, never a failure
  (`SpillStats::blocks_refused`). Passes while receiving, at the run limit with the table full,
  have only the floor's blocks and grants.
- The groups still resident when the streams end are not spilled (built 2026-12-12): the final
  pass sorts them and merges them from the table, as its newest input. So the passes that
  finish keep the table and ask for their blocks as a pass while receiving does. Refused, the
  resident groups spill as before, and the table's bytes then hold the blocks: kept beside the
  floor's two, they would cost a pass for every two runs.
- A pass frees its old blocks before it allocates more, so it never holds both, and the
  per-task check, floor plus grants, holds. `Reducer::bytes_for` is unchanged: a pass at the
  run limit holds the full table, the spill block and `fan_in` merge blocks at once.
- Grants stay first come, first served between reducers. An equal cap per reducer was
  measured and not adopted: where the pool funds only some doublings, it funds none, and the
  memory sits idle.

## Columns that widen by grant

Built 2026-12-12 (`columns.rs`). A group's states are columns of one width each, opened at the
narrowest: a count at one byte, an integer SUM, MIN or MAX at one, float states and sketches at
two words. A table's bytes are what its columns hold, so the same bytes hold more groups.

- A merge stops at the first row a column cannot take, every column holding exactly the rows
  before it (`Merged::Stopped`). The table forgets the groups that row's batch made from there,
  and the reducer asks the host for the wider column (`Growth::Widen`, `extra` = the table's
  added bytes, `temporary` = the old column while it is copied). Granted, it widens and
  resumes at that row; refused, it spills and resumes there. No row is applied twice.
- Growth is capped by bytes, not groups: the most a reducer holds is its table at full size
  and narrowest widths, or the floor's table at its widest, whichever is more.
- The floor holds the opening table with every column at its widest (an `i128` sum included),
  so a table emptied by a spill can always take the row that stopped it. An empty table widens
  without temporary bytes: its old column is freed first.
- A table opened at full size can widen in place where a grown one has reached its byte cap,
  so the two no longer spill alike once columns widen (`tests/sim/host.rs`, `run_grown`).
- Segments hold each column at the width of the table that spilled them, recorded once in the
  segment's header (`run.rs`, `columns/segment.rs`). A run's first block holds its header and
  a longest record (`Config::min_io_bytes`).

## Duplication this leaves

Since done: the slot is lent to v2's stream, which reads frames where they lie, and copies
only a frame a slot's end cuts, into a carry of `MAX_FRAME` it allocates then. Native slots
hold whole frames and never cut one.

## Stages

1. **The sum.** `Slots`, `slot_kib`, `task_bytes`, tested against `bytes_for` and the slot
   rule's current outputs (16 to 64 KiB inputs, 128 KiB output).
2. **Plan data.** The execution graph carries slot sizes and planned bytes; the host opens pools
   with them; `port-budget.ts`'s slot rules go. Every job's slot sizes stay what they are today.
3. **Reports.** `task_profile` gains the task's own `task_bytes`; Miniflare shows planned
   against measured Wasm memory for A2 to A4 and a few string and distinct queries.

## Tests

- `task_bytes` equals `bytes_for` plus 5 MiB plus the slots, for 1, 2, 64 and 300 inputs.
  Since: `floor_bytes`, plus 5 MiB on R2 and nothing on a host that takes any part size, plus
  the slots. Merge blocks: a pass refused them gives the same output in more passes (the
  reducer simulator), and every ClickBench aggregate on the hits subset finishes within the
  sum of its floors (`clickbench_aggregates_finish_within_their_floors`).
- `slot_kib` gives what `portKiB` gives today for 1 to 512 ports (a table test against the
  current TypeScript values).
- The execution graph round-trips slot sizes; a plan without them is rejected, not defaulted.
- Miniflare: each reducer's measured Wasm memory is at most its planned bytes plus the
  allocator's and the engine's fixed overhead, which the report shows.

## Not in scope

Scan tasks' memory, an isolate ceiling and rejecting plans against it, and lending pool slots
to v2.
