# Sparse sketches: design

Status: approved; built ([stage 1](#stage-1-results),
[stages 2 and 3](#stages-2-and-3-results), [stage 4](#stage-4-results)). Replaces decision 1 of
[approx distinct](approx-distinct.md) (a sketch is 16 KiB of registers in every row).

## Why

Stage 4 of approx distinct measured option A, a sketch as a fixed 16 KiB of registers in the
row, against the engine's reducer ([Stage 4 results](approx-distinct.md#stage-4-results)).
It wins when sketches are dense and loses badly when they are small:

- **Merging a small partial costs a whole row.** Decoding zeroes 16 KiB and sets a few
  registers; merging reads and writes 16 KiB of the group's row, which a table of 16 KiB rows
  keeps out of cache. `merge_row` is 70% of the native time and the decode's memset 15%. With
  partials of 1 to 8 values v2 is about 3 times slower than the engine; with dense ones about
  5 times faster.
- **Memory holds few groups, so v2 spills where the engine does not.** A reducer's share of
  the target holds a few hundred 16 KiB groups. On the 500k sample, whose sketches take a few
  hundred bytes, A2's and A3's v2 reducers spill 7.5 to 9 MB each to R2 at the default target,
  and are 2 to 3 times slower than the engine, whose reducers stay resident. v2's own steps
  take 4 to 13 ms a reducer.
- **Spill runs carry 16 KiB a sketch.** At the 64 KiB floor v2 writes 410 runs where the
  engine writes 7.

The engine keeps a sparse sketch as a list of set registers that grows, densifies past 5,461
entries (now the reference model in `tests/common/hll.rs`), and counts each sketch's resident bytes against its spill
target (`group_table.rs`). Its cost follows the data. v2's should too, without giving up what
v2 is built on: no allocation in `step`, `bytes_for` exact, the table, runs and sinks
unchanged in what they do.

## What a sketch is

On the wire a sketch is the engine's encoding: sparse (tag 0, a `u32` count, sorted 3-byte
`(register u16, rank u8)` entries, at most 5,461 of them, 16,388 bytes at most) or dense
(tag 1, 16,384 register bytes). Merging two is the engine's `Hll::merge`: a register-wise
maximum, densifying when a sparse list would pass 5,461 entries. A sketch is dense exactly
when more than 5,461 registers are set, whichever way it was built.

## Options

**A. Today: 16 KiB of registers in the row.** Fixed rows, nothing else changes; every cost
above.

**S1. A few entries inline, the rest in 16 KiB blocks.** The row holds up to `K` sparse
entries and a block handle; a sketch with more takes a dense block from a pool. Rows stay
fixed size, but every holder of rows (decoded slice, held and folded groups, output buffer,
run records) must hold blocks too, so it changes as many places as S2. And it does not fix
the sample: its sketches hold tens to a hundred entries, so `K` would have to be about 128
(384 bytes in every row) or they all take 16 KiB blocks again. Groups between `K` and 5,461
entries still cost 16 KiB.

**S2. A sketch is its engine encoding, in an arena beside the rows.** The row holds the
sketch's count and where its bytes are; the bytes are the engine's encoding, sparse or dense,
in a bump-allocated arena owned by the row's holder, as the key arena holds string keys
([string keys](string-keys.md)). A group costs its encoding, less than quadrupled by growth
(below).

**C** (approx distinct's rejected option: variable rows) stays rejected: rows stay fixed
size in S2; only sketch bytes vary, as key bytes already do.

**Recommendation: S2.** Memory, merges and spill runs all follow the sketch's size; the
encoding is the engine's, so output is the stored bytes and the engine stays the oracle byte
for byte.

## The change (S2)

### The row

`Agg::Sketch` takes 2 words instead of 1 + 2,048: its count, as for every aggregate (0 means
empty), and its place: a `u32` offset and a `u32` capacity in its holder's bytes. `State`
stays `Copy` and holds the count. The registers never pass through a row.

### Merging

`merge_sketch(dst, src) -> dst'` follows `Hll::merge` exactly, on encodings:

| dst \ src | sparse | dense |
| --- | --- | --- |
| sparse | merge the sorted lists; past 5,461 entries, densify | copy `src`, raise it by `dst`'s entries |
| dense | raise `dst`'s registers by `src`'s entries, in place | byte-wise maximum, eight at a time (stage 1's SWAR) |

Costs: a sparse merge walks the shorter list and gallops through the longer (steps doubling,
then a bisection), copying the longer one's runs between the shorter one's entries whole. So
a small partial into a small group is a merge of two short lists, a small partial into a long
sparse list (up to 5,461 entries) costs its entries' searches and one move of the tail, at
most 16 KiB, a sparse partial into a dense group touches only its entries, and two dense
sketches cost what they cost today. Walking the long list entry by entry instead made the
small-into-long case 25 times slower than today's 16 KiB maximum (stage 1).

`merge_row` keeps its contract: either every aggregate merges or, on error, `dst` is
unchanged. It now takes each side's sketch bytes, and the destination's arena, and fails with
`Full` when a sketch must grow and the arena has no room. It checks before it writes: a merged
sketch needs at most `min(a + b entries, dense)` bytes, so the check needs no trial merge.

### Arenas and growth

A writable holder owns an arena: bytes, a used length, and bump allocation. A sketch that no
longer fits its slot moves to a new slot of the next capacity, entries doubling, up to dense;
the old slot is abandoned. Abandoned slots are reclaimed only when the holder is cleared (a
spill, the end of a group). A sparse slot holds fewer than twice its sketch's entries, and the
entries of a sketch's abandoned slots sum to less than its current slot's, so an arena holds
less than four times its live sketches' bytes plus each abandoned slot's 5-byte head: at most
50 bytes a sketch (`SLACK`; the worst measured is 11). A dense sketch's worst case is 3.5
times: the last sparse step, 4,096 to 5,461 entries, is not a doubling. Doubling is the best
factor for this scheme: a factor `f` gives `f² / (f - 1)`. No free lists, no compaction.

The holders:

- **The table.** `Config` gains `sketch_bytes`, the table's arena. A row that needs more
  arena than is left is `Consumed::Stopped`, exactly as for keys: the reducer spills and the
  emptied table takes the row. An empty table must take any row, so `sketch_bytes` is at
  least `sketches × 16,388`, as `key_bytes` is at least one longest key. `retain` (the rank
  cut) moves no sketch: it runs only before output, when nothing grows.
- **A decoded slice needs none.** A sketch is validated where it lies in the pending frame,
  and the row points at it: the frame stays where it lies, in its lent slot or its stream's
  carry, until every row is applied.
  Decoding stops zeroing and copying registers.
- **A run record needs none.** Its sketches follow its row (below) and are read where they lie
  in the merge block, which holds a whole record while it is taken.
- **The held group and the folded group** each own two arenas of twice `sketches × 16,388`
  bytes. When a merge finds its arena full, the group's live sketches move to the other, which
  then holds only them, the two swap, and the merge runs again: each arena holds the group's
  longest sketches and the most a merge adds, so the second merge fits.
- **The output sink's buffer** owns `MAX_PAYLOAD` bytes: `fits_frame` already counts the
  buffered groups' encoded sketches against the payload, so they always fit.

`bytes_for` adds `sketch_bytes`, each group's two arenas, and the sink's payload: exact, as
now. The 1 MiB `FRAME_ROW_BYTES` bound goes, as rows are small again.

### Decode and encode

Decoding keeps every check it makes today (sorted, in range, counts, dense ranks at most 51)
and records each sketch's offset in the payload instead of expanding it. Encoding copies each
group's stored bytes into the trailer: they are already the engine's bytes, so the rule
"sparse while at most 5,461 are set" holds by construction, and `row_sketch_bytes` is a
length.

### Spill runs

A record becomes: key length, key, row words, then each sketch's encoding in aggregate order,
then the check. A sketch's length follows from its first five bytes, so the record needs no
new framing; `record_len` takes the sketches' bytes, and the longest record (`min_io_bytes`)
counts `sketches × 16,388` as today. `next` and `refill` still find whole records. A spilled
group writes its encoding, so runs follow the data: decision 5 of approx distinct, resolved.

### The engine's config

`table_size` splits the target between groups and the sketch arena with a constant expected
size per sketch, as it already does for string keys (`STRING_KEY_BYTES = 64`). Too small and
the arena fills first; too large and groups run out first; either way the table spills
correctly. Stage 4 measured it: [256 bytes](#stage-4-results), about 80 entries.

### What does not change

The index, keys, sorting, the merge heap, passes, sinks, ranking, limits, folding (it calls
`merge_row`), frame packing (its running sketch bytes become the sink arena's used length),
and the wire.

### Per module

- `agg.rs`: `Agg::Sketch` is 2 words; `merge_sketch` on encodings; `merge_row` takes each
  side's sketches and the destination arena, and can fail with `Full`.
- A new `sketch.rs`: the arena (bump, grow by doubling, clear) and the encoding's accessors
  (length, count, entries, registers).
- `pwcl.rs`: decode records sketch offsets in the payload; encode copies stored bytes;
  `FRAME_ROW_BYTES` goes.
- `table.rs`: the sketch arena; `Full` for want of it; `bytes_for` counts it.
- `run.rs`: records carry their sketches.
- `lib.rs`, `spill.rs`, `fold.rs`: the held, folded and sink arenas; rows copied with their
  sketches where they are copied today.
- `wcol-engine`: `exec/reducer_v2/config.rs` sizes the arena.

## Decisions to approve

1. **S2**: a sketch is stored as its engine encoding, in an arena beside fixed rows.
2. **In memory, a sketch densifies exactly where the engine's does** (past 5,461 entries), so
   stored bytes are output bytes. Densifying earlier would bound the worst-case merge into a
   long sparse list, but would make memory and wire forms differ; measure before considering.
3. **Growth by abandonment**: slots double and old ones are freed only when their holder is
   cleared, using less than four times the live bytes plus 50 bytes a sketch in the worst
   case, with no allocator.
4. **A separate sketch arena** sized by an expected bytes per sketch in the engine's config,
   as string keys are. One arena for keys and sketches would need no constant but would break
   the contiguous key layout that batches rely on.
5. **Zero-copy sources**: decoded rows and run records point into the frame and the merge
   block; only holders that merge own arenas.
6. **Run records carry encodings**, replacing approx distinct's decision 5.

## Stages

1. **The sketch.** `sketch.rs` and `merge_sketch`, against the engine's `Hll::merge`: every
   pairing of sparse and dense, the 5,461 and 5,462 boundary, growth across capacities, and
   `Full` leaving the destination unchanged. Measure each merge against today's.
2. **Rows and the table.** `Agg::Sketch` becomes 2 words; decode, encode, the table's arena;
   the simulation's approx shapes match the engine byte for byte resident; `bytes_for` exact
   natively and in Wasm.
3. **Runs and passes.** Records with sketches; held, folded and sink arenas; the simulation's
   spilled cases, several passes and blocks cutting records; corrupt sketches in runs fail.
4. **Sizing and measurement.** The engine's config and its constant; the native bench (small,
   dense, spilled); Miniflare A2 to A4 with 2 and 8 reducers, resident and at the floor,
   against the engine on the same build.

## Stage 1 results

`src/sketch.rs`: the arena (bump, doubling slots, clear), the encoding's accessors, and
`merge`, with `growth` and `room` for a caller that must check several sketches before
merging any. It is not yet used by rows (stage 2).

**Tests** (17, natively and as 32-bit Wasm), each against the engine's `Hll::merge` byte for
byte: every pairing of sparse and dense across sizes from 0 to dense; a sketch grown one
partial at a time, checked at every step; the 5,461 and 5,462 boundary; merges in place; a
full arena fails and changes nothing, and stale bytes after a clear do not leak into a
merge; the arena bound (above); an arena past `u32` is refused. Breaking densify-late,
equal-takes-source, the dense maximum, the zero fill, the bump, the union count, the forward
maximum, and each galloping search's bounds (seek past equals, move equals, gallop too far,
skip the first) each fail tests. Bisecting one probe short of the gallop's step passes them,
rightly: the last probe was at least the register sought, so the code now does that.

**Timings** (µs a merge, release, M-series on AC; Wasm is wasmtime with `+simd128`, as the
Workers build). Today's merge also pays the partial's decode, a 16 KiB zero and set, 0.2 µs:

| Merge | Today (`merge_row`) | New, native | New, Wasm |
| --- | --- | --- | --- |
| 8 registers into 100 | 0.75 | 0.25 | 0.31 |
| 8 present registers into 5,000 sparse | 0.77 | 0.67 | |
| 8 new registers into 5,000 sparse (tail moves) | 0.77 | 0.92 | |
| 8 registers into dense | 0.75 | 0.013 | 0.016 |
| dense into dense | 0.78 | 0.37 | 0.36 |
| 8 at a time into a sketch growing from empty to about 4,800 | 0.77 | 0.67 | 0.77 |

Two changes came from measuring:

- **Galloping.** Walking both lists entry by entry made 8 into 5,000 take 15.8 µs, 25 times
  today, and a growing sketch 7.7 µs a merge. Galloping through the longer list and moving
  its runs whole brought them to 0.67 µs and 0.67 µs.
- **A byte loop for the dense maximum.** Eight registers at a time in a `u64` (as `agg.rs`
  does today) took 0.79 µs natively and 0.95 µs in Wasm; a plain `max` per byte vectorises
  and takes 0.37 and 0.36.

No merge is slower than today's merge plus its decode (0.95 µs), and the small and dense
cases are 3 to 60 times faster. The table-level effect (fewer spills, cache) is stage 4's to
measure.

## Stages 2 and 3 results

Built together, as one change: the resident output path already takes rows through the held
group and the sink, so rows could not carry slots without those holders owning arenas.

- **Rows** (`agg.rs`): a sketch state is 2 words, its count and a slot (`at`, `capacity`)
  relative to the bytes of the row's holder. `merge_row` takes the source row's bytes and the
  destination's arena; it checks every aggregate and sums the sketches' `growth` against the
  arena's `room` before changing anything, so `Full` leaves the row and the arena as they
  were. A state of count 0 has a stale slot that nothing reads (`held_in`).
- **Decode** (`pwcl.rs`) checks each sketch where it lies in the frame and points the row at
  it; a count of 0 with registers set is an error, as before. A dense sketch's check is one
  fold for its highest rank: two searches that stop early (`any`) do not vectorise, and cost
  a dense partial more than its merge. **Encode** copies the stored
  bytes. `FRAME_ROW_BYTES` is gone: a frame holds as many rows as fit its payload at 5 bytes a
  sketch, 1,086 rows of one 29-byte sketch where stage 4 of approx distinct allowed 63.
- **The table** (`table.rs`) owns `Config.sketch_bytes`, at least one row's longest sketches
  (`Invalid::SketchBytes`). A row whose sketches do not fit is `Consumed::Stopped`, as a key is;
  a new group's key is committed only after its row merged.
- **Run records** (`run.rs`) carry their sketches' encodings after the row words. `next`
  frames a record from the sketches' heads (`framed_len`), so a head that frames no valid
  sketch is `Corrupt`, and a record's check covers the rest. Read back, a row's slots are
  re-pointed at the merge block (`locate_held`).
- **The held and folded groups** (`lib.rs`, `spill.rs`) own two arenas each (above); the
  **sink** owns `MAX_PAYLOAD` bytes, cleared when a frame is sent.
- **The engine** (`exec/reducer_v2/config.rs`) sized `sketch_bytes` at 1 KiB a sketch a
  group, at least one row's longest sketches: a first guess, which stage 4 set to 256 bytes.

**Tests**: 92 unit tests and 26 simulation tests; the unit tests also as 32-bit Wasm (89, and
2 long ones ignored); the engine's 20 `reducer_v2` and 3 `stream_pool` tests. New: merges of rows
with sketches beside other aggregates; a full arena leaves the row unchanged; a held group
taking two sketches from empty to dense moves them to its spare as its arena fills; a table stops at
the first row whose sketches do not fit; records carry sketches and read whole through blocks
that cut them; corrupt and partial sketch heads in runs. The simulation's approx shapes gain a
case with the least arena, so the arena fills before the groups and the table spills, and
still match the engine byte for byte; output frames pack sketches by their encoded size.
`bytes_for` equals what `new` allocates, natively and in Wasm (`wasm_mem`): at 20,000 groups
A2 is 39.0 MiB, A3 40.1 MiB and A4 58.9 MiB.

**Deliberate breaks**, each failing tests: no growth pre-check in `merge_row`; the table's
`clear` keeping its sketch arena; a new group's row not zeroed; a record dropping its last
sketch; slots not re-pointed at a run record's sketches, or pointed one byte off; a held group
keeping its old arena, or clearing it instead of moving its sketches to the spare (caught
only by the new unit test: the simulation's groups never fill theirs); a count of 0 with
registers set accepted; `framed_len` accepting any tag; the sink's frame check ignoring
sketch bytes; the sink not cleared after a frame.

**Native bench** (`examples/bench.rs`, scale 1, ms, on AC). Other builds were running, so
the ranges are wide and only figures from the same runs compare; to be taken again on a quiet
machine for stage 4. Two runs each, with the engine's 1 KiB a sketch and with a whole longest
sketch a group (16,400 bytes), the table holding every group:

| Shape | Engine | v2, 1 KiB a sketch | v2, 16,400 bytes a sketch |
| --- | --- | --- | --- |
| A2, 2,000 groups | 43–53 | 50–63, 5.5 MB spilled | 44–51, no spill |
| Same, 25% resident | 48–60 | 72–92 | 68–90 |
| A3, 2,000 groups | 71–103 | 53–65 | 55–65 |
| A4, 2,000 groups | 96–204 | 88–110 | 77–199 |
| A2, 200 groups, every partial dense | 54–124 | 83–113, 166 MB spilled | 47–77, no spill |

With 1 KiB a sketch the arena fills before the groups do (A2's merged sketches average about
2.4 KiB), so the shapes that should be resident spill; with room for them, v2 matches or beats
the engine. The constant is stage 4's to set. Before this change (stage 4 of approx distinct,
a faster run), A2 took 113 ms against the engine's 38, and 534 ms with 2.1 GB spilled at 25%.

The dense check: the same build with the old check (two `any`) and the new fold, four runs
each, alternating, dense partials resident: 102–162 ms against 28–47 ms (the engine 145–222
in the same runs). v2 is again about 5 times faster than the engine on dense partials, as
before this change.

## Stage 4 results

**The constant.** On the 500k sample a group's sketch is small. These are encoded bytes,
from DuckDB's distinct counts and the engine's sparse rule:

| Query | Groups | Mean | Median | 90th percentile | Largest |
| --- | --- | --- | --- | --- | --- |
| A2, A3: `UserID` by `RegionID` | 755 | 107 | 14 | 127 | 16,385 |
| A4: `ClientIP` by `OS` | 48 | 979 | 43 | 1,063 | 16,385 |
| A4: `RegionID` by `OS` | 48 | 127 | 19 | 155 | 1,736 |

A sketch takes up to about twice its encoding in the arena while it grows. The two errors
cost differently:

- **Too small a constant** makes the arena fill before the groups, after about the target in
  sketch bytes: where the engine's reducer spills too, as it counts each sketch at its size.
  What is lost is the unused group slots, about 50 bytes a group: at 256 bytes, at most a
  sixth of the target.
- **Too large a constant** reserves arena that small sketches never use, so the table holds
  fewer groups than the engine's at the same target. At 1 KiB and the 64 KiB floor, v2 holds
  about 60 groups of A2 where the engine holds about 300.

`SKETCH_BYTES` is therefore 256, about 80 entries. On Miniflare (the 500k sample, 2 scans,
2 reducers, the same build for both, 1 KiB built separately), at the 64 KiB floor:

| Constant | A2 runs | A3 runs | A4 runs | Spill puts |
| --- | --- | --- | --- | --- |
| Engine | 7 | 13 | 3 | 23 |
| v2, 1 KiB | 20 | 21 | 2 | 43 |
| v2, 256 bytes | 6 | 8 | 2 | 16 |

At the default target neither constant spills.

**Miniflare**, 256 bytes, two rounds, engine and v2 alternating; every result matches
DuckDB. Times in ms; other builds were running throughout:

| | A2 | A3 | A4 |
| --- | --- | --- | --- |
| 2 reducers, engine | 438, 336 | 154, 162 | 118, 124 |
| 2 reducers, v2 | 432, 348 | 167, 158 | 135, 124 |
| At the floor, engine | 487, 378 | 208, 193 | 136, 128 |
| At the floor, v2 | 392, 376 | 166, 168 | 123, 127 |
| 8 reducers, engine | 391 | 207 | 168 |
| 8 reducers, v2 | 390 | 199 | 182 |

v2 now runs A2 to A4 as fast as the engine's reducer, and at the floor writes fewer runs.
Before sparse sketches (stage 4 of approx distinct), v2 took 522, 328 and 82 ms against
218, 105 and 79, and at the floor 1,009, 1,478 and 384 against 357, 171 and 130, writing
410 runs. A reducer's Wasm memory is 10 to 11 MiB (was 15 to 17) against the engine's 3 to
4: v2 reserves its streams, merge blocks and table up front.

**Native bench** (scale 1, ms, two runs; load average about 8). A resident shape now gives
v2 room for every group's sketches, as the engine's reducer has with spill off; a spilling
shape plans sketches as the engine's config does:

| Shape | Engine | v2 |
| --- | --- | --- |
| A2, 2,000 groups | 62, 72 | 67, 76 |
| A3, 2,000 groups | 101, 97 | 73, 66 |
| A4, 2,000 groups | 155, 178 | 122, 137 |
| A2, 200 groups, every partial dense | 196, 194 | 23, 26 |
| A2, 25% resident | 71, 68 (no spill) | 103, 104 (18 MB spilled) |
| Dense, 25% resident | 208, 272 (no spill) | 131, 141 (328 MB spilled) |

On shapes without sketches v2 is 1.2 to 6 times faster than the engine. In the spilling
approx shapes the engine's target is all of v2's `bytes_for`, streams and merge blocks
included, so it holds every group; v2's table has 500 groups (50 dense) and a quarter of a
KiB a sketch. With the target in bytes, as the engine's config gives it, the floor above is
the like-for-like comparison.

**The node Wasm** grew by 11,849 bytes with stages 1 to 3 (1,350,507 to 1,362,356; gzipped
494,852), past the default build's ceiling of 1,360,000 in `scripts/build-split-wasm.mjs`, which is
now 1,365,000. The gzipped size (ceiling 495,000) and the codec builds' ceilings still hold.
Removing the engine's reducer and the old scanner will give the room back.

## Tests

- **Merge**: random sparse and dense sketches merged with `merge_sketch` equal `Hll::merge`
  byte for byte; growth crosses every capacity; a full arena fails and changes nothing.
- **Arena bound**: a sketch grown one register at a time, the most moves it can make, uses
  less than four times its bytes plus `SLACK`, and more than four times alone.
- **Simulation**: as today, every approx shape against the engine's merge, resident, spilled
  and fragmented; tables whose arena fills before their groups, and the reverse.
- **Sizing**: `bytes_for` exact in Wasm with the new holders; the smallest arena still takes
  any row.
- **Deliberate breaks**: densify one entry late, skip the pre-check, reclaim a slot early,
  drop a record's sketch, size the sink arena below a payload.

## Expected effect

On the 500k sample a group's sketch takes a few hundred bytes instead of 16 KiB (up to four
times that with growth), so the default target holds at least about 15 times more groups and A2 and A3 should stop spilling; merges of
small partials cost their entries. Dense data costs what it does today. Stage 4 checks both.

## Not in scope

- Changing the sketch or its encoding: v2 must match the engine's bytes.
- Compressing spill runs beyond the encoding.
- Reclaiming abandoned slots without a clear.

## Held states: text MIN and MAX (2026-12-16)

The arena now holds two kinds of state, an explicit `arena::Kind`: `Sketch`, as above, and
`Text`, a text MIN or MAX's value (`text.rs`: tag 2, the length as a `u32`, the bytes). One
arena, one slot word and one trailer serve both; nothing else became a second arena. Both
kinds take 2 words in a row, and `Agg::held` names an aggregate's kind, so frames, runs,
merges and spills move held states without knowing which they are. Where bytes are checked,
a frame's (`frame::open`) or a run's (`run::Shape::texts`), each state is checked as its
aggregate's kind, so a sketch never reads as text or the reverse.

A value is compared where it lies, borrowed from the scan's column or a frame, and copied
only when it replaces the held one: into its slot when it fits, else into a new slot, the old
one abandoned until the arena clears. A value past `Schema::max_text` is
`AggError::TooLong`, never cut, and `Schema::max_sketch_bytes` counts each text at that
length. It is `text::MAX_TEXT` (16 KiB) while a row of such values fits a frame, and otherwise
an equal share of what the row has left, so that a row of up to 32 held states fits. The combiner's update (`Columns::update_held`) applies a row's
held states all or none: a text value counts its own length against the arena's room, and is
compared first only when that much may not fit.
