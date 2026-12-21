# Hybrid aggregation spill and a shared partition store: kill test and design note

Status: **unfinished**. Kill test run; nothing built. This is the last change of the spill-policy
series, stacked on "raise reducers' memory as scans end". (The series' LZ4-under-pressure change was
measured and killed.) Spill review rec R3, and step 4 of the
hash-join plan (decision 3).

## Kill test

**Rule (spill review R3).** Kill the change if, at 2–8 GiB, under 30% of the bytes spilled
belong to partitions that would have stayed resident under "spill partitions already spilled
first, then the largest, until a quarter of the table is free".

**Method.**
- A lab branch (`lab-hybrid-kill-test`, not for merge) logs every top-level spill of every
  reducer: its kind (filling or end of input) and the bytes of each of its 16 partitions.
- An offline simulation replays each reducer's fillings under the hybrid rule. Its capacity is
  the reducer's first filling, the whole target, as the receiving table now holds before its
  first spill.
- It counts the logged bytes of the partitions the hybrid never spills.
- The build is the receiving-room change plus the LZ4-under-pressure change, which was later
  killed, and without the raise (6 threads, full hits, Q18/Q32/Q33/Q34, counted and timed runs
  both logged). Raw kept blocks change which spills reach the host, not how groups fall into
  partitions, so the shares should carry over.
- **Bias.** The simulation adds each filling's groups to a resident partition as if all were
  new. A resident table would fold repeats, so resident partitions look larger than they are,
  and the share below is a lower bound.

**Result.**

| Budget | Q18 | Q32 | Q33 | Q34 | All four, by bytes | Bytes the hybrid would still spill |
|---|---|---|---|---|---|---|
| 2 GiB | 15.6% | 24.6% | 17.4% | 17.4% | 18.6% | −16% |
| 3 GiB | 28.7% | 36.8% | 31.1% | 31.6% | 32.0% | −28% |
| 4 GiB | 39.3% | 49.3% | 43.3% | 43.3% | 43.7% | −40% |
| 6 GiB | — | — | — | — | nothing spills | — |
| 8 GiB | — | — | — | — | nothing spills | — |

- **Verdict: passes, narrowly.** Over 2–4 GiB, 31.6% of spilled bytes would have stayed resident.
- 2 GiB alone would fail.
- 6–8 GiB is moot: with the whole-target first fill nothing spills there.
- At small memory the raise PR already cuts splits and read-back hard (Q18 at 768 MiB on 4
  threads: 480 → 32 splits). That leaves less for the hybrid to win.

## Why this stops here

The hash-join plan's step 4 estimates about 900 net lines for the store, the aggregation's hybrid
and the join's grace spill. The aggregation half alone is a large change to the most subtle code
in the reducer: the bounded index, the run-suffix invariant, ranked output by partition, the
recursion and its folds. It also needs calls the plan does not settle:

1. **The table/blocks split after the first spill.**
   - Today the first spill gives back what the table held past its quarter, and later fillings
     spill a quarter table into the blocks.
   - A hybrid table keeps its residents, so it cannot drop to a quarter without spilling them.
   - **Option (a):** keep the whole target for the table. Spilled partitions' blocks then go to
     the host at once. That is the 3 GiB cost #109 already shows (Q32 +0.43 GB on host).
   - **Option (b):** shrink to a half or quarter and keep only what fits.
   - **Option (c):** let the residents' bytes and the kept blocks share the target dynamically,
     spilling a partition to memory blocks while the blocks hold under their share. This is the
     join plan's "memory blocks first" sentence, and the most code.
   - Recommendation: (c), since it is what the join needs too. Not settled.
2. **Later rows of a spilled partition.**
   - The join sends them straight to that partition's run.
   - For the aggregation the simplest is to keep inserting them in the table and spill them at
     the next trigger ("already spilled first"). That folds repeats before they spill, but holds
     table room.
   - Routing them to the run skips the fold, which hurts big group-bys with repeating keys (the
     pre-aggregation is the point).
   - Recommendation: through the table. Not settled.
3. **Where the store lives.**
   - The join task is in `wcol-exec`; the store's natural home is `wcol-aggregate` (exported as
     a module) or a new crate.
   - The plan says the block head (placed check and encoding byte, about 60 lines of `run.rs`)
     moves to `wcol-data`, which brings `lz4_flex` into `wcol-data`.
   - Whether the segment chain, placement, grant ledger and read cursor go to `wcol-data` too, or
     stay in `wcol-aggregate` behind a `pub mod store`, is open.
4. **End of input.**
   - Output resident partitions directly as one table output before the spilled ones rebuild.
     The finaliser re-cuts ranked output, so a ranked query's per-partition cut still holds.
   - That changes output order and the speed gate's counters. Confirm it is acceptable.

## Sketch, for when 1–4 are settled

- **Spill trigger** (`spill::start_spill` / `order_by_partition`). Counting per partition is
  already done there (`ws.bounds`). Pick a set: partitions with segments first, then by
  descending bytes, until the bytes they hold free a quarter of the room.
  - Write only their ids (a contiguous slice per partition, since `order` is grouped by
    partition).
  - Then `table::retain_ids` on the rest. It exists, and rebuilds the index.
  - The bounded index is unchanged: the same 16 level-1 partitions, just fewer with segments.
- **End** (`lib.rs` `finish`): spill only partitions with segments, output the table, clear it,
  then rebuild as today.
- **Store extraction.** Move these from `spill.rs` into `store.rs`, with the payload (columnar
  groups and states) left in `spill.rs`/`run.rs`:
  - `Blocks`, `Kept`, `place`, `keep`, `take_block`, `blocks_bytes`, `unused_grant`;
  - `Segment`, `put_header`, `read_segment`;
  - the digit/level/rehash (`Split`, `By`, `partition_of`, `rehashed`).
- **Estimate.**
  - Hybrid: about 250–350 lines non-test in `spill.rs`/`lib.rs`, and 200–300 of sim tests
    (partitions resident at end; spilled-first ordering; ranked output).
  - Extraction: about 400 lines moved, about +80 net.
  - Block head to `wcol-data`: about 80 moved.
  - With the join's own use, this passes the 900-line bound the brief set.

## Measures to run when built
- 6 threads at 1.5, 2, 3 and 4 GiB on Q18/Q32/Q33/Q34: spilled, on-host and splits against the
  stack below.
- The same at 768 MiB on 1 thread. Plan step 4's done-when says 1–2 GiB must not regress by more
  than 5%.
- All 43 answers at 192 MiB on 1 thread and 6 GiB on 6 threads.
- Confirm on the c7a.4xlarge at 2–4 GiB limits, 4/8/16 cores.
