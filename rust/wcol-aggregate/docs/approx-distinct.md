# Approx distinct: design

Status: approved. Stages 1 to 4 are built; see [Stage 1 results](#stage-1-results),
[Stage 2 results](#stage-2-results), [Stage 3 results](#stage-3-results) and
[Stage 4 results](#stage-4-results). Stage 4 measured decisions 4 and 5. Frames now pack by
their sketches' encoded size ([Packing frames](#packing-frames)); spill runs are still
uncompressed, and on the 500k sample 16 KiB rows make v2 spill where the engine does not.

## Why

Three ClickBench queries still run on the engine's reducer, because v2 cannot reduce
`approx_count_distinct`:

| Query | Shape |
| --- | --- |
| A2 | `GROUP BY RegionID`, `approx_count_distinct(UserID) AS u ORDER BY u DESC LIMIT 10` |
| A3 | `GROUP BY RegionID`, `SUM`, `COUNT(*)`, `AVG` and `approx_count_distinct(UserID)` |
| A4 | `GROUP BY OS`, `approx_count_distinct(ClientIP)`, `approx_count_distinct(RegionID)` |

A1 (ungrouped) has no hash edges, so no reducer. Once these three move, every planner-supported
ClickBench query runs on v2, and the engine's hash reducer can be removed (see
[What this unlocks](#what-this-unlocks)).

## What arrives

Checked in `wcol-engine` and `wcol-plan`:

- **An approx distinct (wire kind 6) is a count plus a sketch.** The stat's count is the
  number of non-NULL rows; the sketch is a HyperLogLog (`ops/query/hll.rs`) with precision 14:
  16,384 registers, each the highest rank seen, at most 51.
- **A sketch is encoded sparse or dense.** Sparse: tag 0, a `u32` entry count, then 3-byte
  `(register u16, rank u8)` entries, sorted by register, at most 5,461 of them (16,388 bytes
  at most). Dense: tag 1, then 16,384 register bytes. The engine only ever densifies, when a
  sparse list would pass 5,461 entries, so **a sketch is dense exactly when more than 5,461
  registers are set**.
- **A PWCL frame carries sketches in their own section** after the stat columns
  (`partial_wcs`): per approx aggregate, its index, `rows + 1` offsets and the encoded bytes.
- **Merging two sketches is a register-wise maximum.** Nothing is hashed at a reducer: the
  scans hash values. Reducers forward sketches; the finalizer turns each into its rounded
  estimate.
- **The exchange partitions on the group** for these queries (`exchange.rs`: a sketch merges
  per group), and the planner already charges each group a dense sketch (16 KiB) when it sizes
  reducers. The planner never ranks an approx distinct on a reducer (`rank_count_aggregate`
  ranks counts only), so A2's `LIMIT` is the finalizer's.
- **A frame's payload is at most 64 KiB.** A row with four sketches cannot fit one in the
  worst case.

## Options

**A. A sketch is a fixed-size state: its 16,384 registers in the row.** An approx aggregate
takes 1 + 2,048 words: its count, then the registers packed 8 to a word. Every row stays fixed
size, so the table, the canonical key, spill runs, the sort, the merge passes and the sinks are
unchanged. Merging is a byte-wise maximum over 2,048 words. A group costs 16 KiB per sketch
whether its sketch is sparse or not, which is what the planner already assumes.

**B. A sketch is (group, register) pairs with a MAX rank**, folded at output like
COUNT(DISTINCT). Fine-grained and spills naturally, but a dense sketch becomes 16,384 table
entries of key + register + state + slot, about 25 times A's 16 KiB, and merging one input
sketch is up to 16,384 probes instead of one pass over 16 KiB. A3's other aggregates and A4's
second sketch also need a key part saying which sketch a register belongs to. Better only
for groups with fewer than about 500 set registers.

**C. A variable-size state** (sparse until it grows, in a second arena). Smallest for small
groups, but rows stop being fixed size: a second allocator, fragmentation, and variable
records everywhere rows are copied. It breaks the design v2 is built on.

**Recommendation: A.** It adds one aggregate state and one wire section, and reuses
everything else. Its cost, 16 KiB per group per sketch, is the cost the planner already plans
for.

## The change (option A)

1. **`agg.rs`: `Agg::Sketch`**, `words() = 1 + 2048`. Its first word is the count, as for
   every aggregate, and a count of zero means empty. `merge_row` merges it: counts add (checked
   as now) and registers take the byte-wise maximum. Ranks are at most 51, so no byte's top
   bit is set, and the maximum is branch-free on whole words:
   `ge = ((a | H) - b) & H` (with `H = 0x8080…80`) marks each byte where `a >= b`, and
   `(ge >> 7) * 0xFF` selects it. Merging into an empty state copies, as for every aggregate
   (its stale words are ignored). The engine's `Hll` is the oracle in the unit tests.
2. **`State` stays `Copy`.** For a sketch it holds the count; the registers move between the
   frame and the row's words directly in `pwcl.rs`, never through `State`.
3. **`pwcl.rs` decodes the sketch section** into each decoded row's register words: a dense
   sketch is copied (2,048 little-endian words); a sparse sketch zeroes the words and sets its
   entries. Decoding rejects whatever `Hll::decode` rejects (truncated, unknown tag, too many
   entries, unsorted, register or rank out of range), and a count of zero with registers set,
   as `Error::Decode`. Rank at most 51 is what makes the word-wise maximum exact.
4. **`pwcl.rs` encodes the section** with the engine's rule: sparse when at most 5,461
   registers are set, else dense. The output is then byte-for-byte what the engine's reducer
   writes for the same groups, so the finalizer's estimate is the same. An empty state writes
   the empty sparse sketch, as the engine does for a group with none.
5. **Frames are sized for the worst case.** `frame_bytes` counts 4 + 16,388 bytes per sketch
   per row, so `max_frame_rows` is 3 for one sketch and 1 for three. `Schema::new` already
   rejects a schema whose single row cannot fit a frame, so four sketches are rejected there
   and the planner keeps the engine for them. A decoded slice is `frame_rows` rows, so its
   buffer stays about 50 KiB. (Stage 4 replaced this; see [Packing frames](#packing-frames).)
6. **Spill runs hold rows as they are**, 16 KiB per sketch. A run record is already a key and a
   fixed row; nothing changes in `run.rs` or `spill.rs`.
7. **The engine's host** maps `AggKind::ApproxDistinct` to `Agg::Sketch` in
   `exec/reducer_v2/config.rs`. Its table sizing already counts `row_words`, so a small target
   simply holds few groups.
8. **The planner** lets the scans combine for approx distinct under v2 (`v2_reduces` in
   `hash_scan_combines` becomes every aggregate), so `hash_reducer_for` gives A2 to A4 to v2.
   The ClickBench lists move them.

COUNT(DISTINCT) beside an approx distinct: neither the planner nor the engine rejects that
shape, so a pair's row carries the sketch and the fold merges it with `merge_row`, as it
merges the pair's other aggregates. Stage 2's simulation includes it. The engine's own reducer
gets this shape wrong (see [Stage 2 results](#stage-2-results)), so its oracle is the engine's
final answer instead.

### Per module

- `agg.rs`: `Agg::Sketch`, its words, its merge (count and byte-wise maximum).
- `pwcl.rs`: the sketch section's decode, encode and worst-case size; `Schema::new`'s checks.
- `lib.rs`, `table.rs`, `spill.rs`, `run.rs`, `fold.rs`, `rank.rs`: unchanged. (Packing
  frames, in stage 4, adds the output sink's running sketch bytes to `lib.rs` and `spill.rs`.)
- `wcol-engine`: `exec/reducer_v2/config.rs`; in stage 4, the pool's output slot
  (`exec/stream_pool.rs`).
- `wcol-plan`: `hash_scan_combines`, the ClickBench lists.

## Decisions to approve

1. **Option A**: dense registers in a fixed row, 16 KiB per group per sketch, even for a
   sketch with few registers set.
2. **The byte-wise maximum on whole words**, relying on ranks of at most 51, which decoding
   enforces. A byte loop is the alternative and is simpler. Stage 1 measures both, and keeps
   the word-wise one only if it is measurably faster: the merge is the only per-row work for
   these queries.
3. **Output encoding follows the engine's rule** (sparse at 5,461 set registers or fewer), so
   output bytes match the engine's exactly and the tests compare bytes, not estimates.
4. **Frames and slices are sized for the worst case**, as for every other column: output
   frames carry at most 3 groups with one sketch. Packing frames by actual size would cut A2's
   output frames but adds a second sizing rule; measure in stage 4 before considering it.
   Measured, and replaced: see [Packing frames](#packing-frames).
5. **Spill runs are not compressed.** Writing sparse sketches into runs would cut spilled bytes
   for small groups, but makes run records variable. Measure in stage 4 first.

## Stage 1 results

- `Agg::Sketch` is 1 + 2,048 words: the count, then the registers, register `i` in byte
  `i % 8` of word `1 + i / 8`, so a dense sketch's wire bytes are its words. `State` holds its
  count; `write` empties its registers for the wire to set.
- Merging matches the engine's `Hll::merge` register for register: empty, sparse and dense
  sketches, the 5,461 and 5,462 sparse boundary, and ranks up to 51. An empty state takes the
  other whole, whatever its stale registers hold, and counts overflow as for every aggregate.
- The word-wise maximum against a byte loop over the same words, per 16 KiB merge: natively
  about 0.7 against 4.4 µs, in Wasm (wasmtime) about 1.5 against 5.7 µs. It stays.
- Until stage 2, `Schema::new` still rejects wire kind 6, so no schema holds a sketch; the
  simulation, the bench and the engine's pool tests mark where they gain sketches.

## Stage 2 results

- **The wire.** `Schema::new` accepts wire kind 6 as `Agg::Sketch` (`pwcl::APPROX_DISTINCT`).
  `open` places each sketch entry, after checking it is the next approx aggregate's and its
  offsets run from 0 to its length. `decode_rows` reads each row's sketch into the registers
  `write` emptied. It rejects, as `DecodeError::Sketch`, whatever `Hll::decode` rejects, and
  also:
  - bytes after a sketch;
  - a sparse rank of 0;
  - any rank above 51, dense ones included, which the engine does not check;
  - registers set with a count of zero.

  A missing, extra or misplaced entry is `DecodeError::Schema`. The engine's string and
  sketch entries share one reader (`read_spans`, `ordered`).
- **Encoding** counts set registers on whole words (ranks of at most 51 make `+0x7f` a
  nonzero-byte test). A sketch is sparse while at most 5,461 registers are set, else dense. An
  empty state writes the empty sparse sketch, whatever its stale registers.
- **Matches the engine.** Engine-built sketches decode to their registers and re-encode to the
  engine's bytes. This holds for:
  - empty sketches, single registers and the last register at rank 51;
  - exactly 5,461 and 5,462 set registers;
  - every register set;
  - 200,000 inserted values.

  Merged at 5,460 + 1 and 5,461 + 1 set registers, v2 stays sparse or densifies exactly where
  the engine's `Hll::merge` does.
- **Frame sizing.** A sketch costs a row its count and flags, a 4-byte offset and the longest
  sketch, a full sparse one (16,388 bytes, three more than a dense one; a const assertion
  holds that). Output frames hold 3 groups with one sketch and 1 with three; four are
  `RowTooLarge`.
- **The simulation** runs A2, A3, A4, and a COUNT(DISTINCT) beside an approx distinct. Each
  runs resident (whole and fragmented), spilled into one final pass, and spilled into several
  with records cut at every block, and both encodings appear in the output. A2 to A4 match the
  engine's merge with sketches compared byte for byte.
- **The engine's reducer is wrong for the mixed shape.** Its fold (`distinct_counts_snapshot`)
  calls `finalize_groups`, which replaces an approx stat with `count_stat(estimate)` and drops
  its sketch. The finalizer then estimates an empty sketch. A throwaway test confirmed it: 50
  distinct users gave approx 0. v2's fold merges the sketches, so the mixed shape is compared
  through the engine's `finalize_groups`, applied to the engine's merged pairs and to v2's
  output. Stage 4 moves the shape to v2, which fixes it.
- **A rank cannot name an approx distinct** (`Invalid::Rank`): its count is rows, not the
  estimate.
- **Sizing.** `bytes_for` equals what `new` allocates natively and in Wasm, for A2 to A4.
  `wasm_mem`'s `distinct` mode is now `schemas` and holds 2,000 groups for the sketch shapes,
  which take 50 to 81 MiB. 100,000 groups of A4 would be 3.2 GiB, which `bytes_for` reports
  as `TooLarge`.
- **Speed**, per sketch, native (Wasm on wasmtime):

  | Sketch | Decode | Encode |
  | --- | --- | --- |
  | 40 registers, sparse | 0.3 µs (0.6) | 1.7 µs (2.1) |
  | 5,461 registers, sparse | 5.9 µs (7.9) | 6.1 µs (8.8) |
  | Dense | 0.8 µs (1.2) | 1.2 µs (3.2) |

  For comparison, a merge takes 0.7 µs. The dense decode first checked ranks with a byte loop
  and then copied (4.5 µs native, 3.9 µs Wasm). It now checks each word as it copies it.
- **Tests.**
  - 78 unit tests, 25 simulation tests and 19 engine `reducer_v2` tests pass natively; 76
    unit tests pass as 32-bit Wasm.
  - Thirteen deliberate breaks are all caught. Two were missed at first and then got tests: a
    frame cost that assumed a dense sketch was the longest, and dense ranks of 128 or more.

## Stage 3 results

- **The engine's config** (`exec/reducer_v2/config.rs`) maps `AggKind::ApproxDistinct` to
  `Agg::Sketch` through the same number check as SUM. The scans sketch only numbers (they
  reject approx_count_distinct on text), so approx of a text column is
  `Unsupported::NotANumber`. `Unsupported::Aggregate`, which existed only to reject approx
  distinct, is removed. Four sketches are `Unsupported::Config(RowTooLarge)`, so the planner
  must keep them on the engine (stage 4).
- **Config tests.** The engine's scan partials for these shapes decode with the config's schema:
  - A2;
  - A3;
  - A4, as one integer and one float column;
  - approx distinct beside COUNT(DISTINCT).

  The table sizing test gains two sketches, and still finds the largest table under the target.
- **Pool tests.** The stream pool runs v2 as the TypeScript host drives it, against the
  engine's reducer on the same scan partials, resident and at the smallest spill target, with
  sketches compared byte for byte. The queries are A2, A3 and A4 by region, whose sketches are
  dense except the NULL region's, and A2 by URL, whose sketches are sparse. Both encodings
  appear. The engine's reducer is wrong for the COUNT(DISTINCT) mix (stage 2), so the pool does
  not run that shape; the simulation does.
- **At the 64 KiB floor** a table holds three groups of one sketch and one of two, so the
  smallest target spills nearly every group. The planner sizes real targets at 16 KiB a sketch
  per group.
- **Tests.**
  - 20 engine `reducer_v2` tests pass; clippy is clean.
  - Three deliberate breaks are caught: accepting approx of text, keeping approx as a count,
    and a sketch merge that takes the other side.
  - A fourth, densifying one register early, needs a sketch of exactly 5,461 registers, which
    the stage 2 unit tests catch and the pool's data does not have.

## Stage 4 results

- **The planner** lets the scans combine whenever the job asks for v2
  (`hash_scan_combines`), so A2 to A4 run on v2; four sketches still fail v2's config and keep
  the engine's reducer. The sizing test asserts approx distinct combines under v2, and the
  ClickBench list leaves nothing on the engine. Restoring the old gate fails the sizing test.
- **Miniflare, the 500k sample, 2 scans and 2 reducers.** A2, A3 and A4 run on v2 and match
  DuckDB, resident and at `CLICKBENCH_TARGET_GROUP_BYTES=65536`. The sample's sketches are
  small, a few hundred bytes a group. Before packing frames, against the engine's reducer on
  the same build:

  | | A2 | A3 | A4 |
  | --- | --- | --- | --- |
  | Default target, engine | 533 ms | 241 ms | 187 ms |
  | Default target, v2 | 910 ms | 575 ms | 163 ms |
  | Spilled, engine (runs) | 585 ms (7) | 287 ms (13) | 206 ms (3) |
  | Spilled, v2 (runs) | 1,867 ms (410) | 1,474 ms (410) | 448 ms (88) |

  What it showed:
  - **Output frames (decision 4).** Sized for the worst case, a frame carried at most 3
    groups with a sketch: about 250 frames a reducer where the engine sends a few, and 1.5 to
    2 times the engine's output bytes. Fixed; see [Packing frames](#packing-frames).
  - **Spill runs (decision 5).** v2 writes every sketch as 16 KiB, so at the floor it writes
    410 runs where the engine writes 7, with a peak of 4.8 MB of live spill bytes against
    87 KB. The engine sizes a sketch by its encoding, so it spills far less.
  - **The default target spills too.** With 2 reducers, A2's and A3's v2 reducers each spill
    7.5 to 9 MB to R2 (3 puts, 32 to 37 reads) at the default target: a reducer's share holds
    a few hundred 16 KiB groups. The engine's stay resident. This, not v2's steps (4 to 13 ms
    a reducer), is most of the gap that remains.
  - **Memory.** A reducer's Wasm memory is 15 to 17 MiB against the engine's 4 MiB: 16 KiB a
    sketch per group, as the planner plans for.
- **Native bench**, before packing frames (`examples/bench.rs`, 8 inputs; sketch shapes
  compared byte for byte):

  | Shape | Engine | v2 |
  | --- | --- | --- |
  | A2, 2,000 groups, partials of 1 to 8 values | 75 ms | 204 ms |
  | Same, 25% resident | 90 ms, no spill | 1,089 ms, 2.1 GB spilled |
  | A4, 2,000 groups | 186 ms | 398 ms |
  | Same, 25% resident | 206 ms, no spill | 3,089 ms, 4.0 GB spilled |
  | A2, 200 groups, every partial dense | 105 ms | 34 ms |
  | Same, 25% resident | 113 ms, no spill | 65 ms, 85 MB spilled |

  With dense partials v2 is about 3 times faster. With small ones, every row decodes into
  16 KiB of zeroed registers and merges all 2,048 words into a table row: `merge_row` is
  70% of the time and the decode's memset 15%. Skipping each 8 words of the partial that set
  no register cut small partials by 10 to 20% but slowed dense ones by about 15%, so it is not
  kept. Below the target, the engine counts sparse sketches at their size and never spills;
  v2 spills 280 times its input.

## Packing frames

Stage 4 replaced decision 4's worst-case frames:

- **A frame counts each sketch at its encoded size**, as it counts string values: the trailer
  costs 4 bytes a row, and the sketches' bytes are added like string bytes. A row's worst
  case (`Schema::new`, `max_key_bytes`) still counts a longest sparse sketch.
- **The rows a frame buffers are bounded** by `FRAME_ROW_BYTES` (1 MiB decoded): rows are
  fixed size, so a frame of empty sketches would otherwise need a workspace of about 24 MiB.
  `max_frame_rows` is 63 groups with one sketch and 21 with three; rows without sketches
  never reach the bound, so other schemas are unchanged (the bench's reservations and outputs
  are the same).
  [Sparse sketches](sparse-sketches.md) later removed the bound: a row holds a 2-word slot,
  and a frame holds as many rows as fit its payload at 5 bytes a sketch.
- **The output sink keeps the buffered groups' sketch bytes** beside its cut, so `put` asks
  `fits_frame` with one more group's sketches, which `row_sketch_bytes` counts.
- **The pool packs frames into its output slot**, as the engine's driver does: it publishes the
  slot when the next frame does not fit or v2 waits on anything else
  (`exec/stream_pool.rs`). Each published slot is a round trip to the host.
- `bytes_for` stays exact in Wasm: A2 reserves 50.4 MiB at 2,000 groups (was 49.5 MiB).
- **Tests.**
  - pwcl's `sketch_frames_pack_by_encoded_size`: 130 small sketches pack 63, 63 and 4 to a
    frame; 3,005-byte sketches pack 21, exactly where the payload ends.
  - The simulation's `small_sketches_fill_output_frames`: about 300 groups of small sketches
    come out in `ceil(groups / 63)` frames, resident and from a merge, and match the engine.
  - The engine's pool test asserts no two neighbouring output slots would have fit one.
  - Five deliberate breaks are caught:
    - no row bound (the pwcl test and the simulation);
    - pricing every sketch at its worst case again (the pwcl test);
    - never resetting the sink's sketch bytes, and leaving the new group's sketch out of them
      (the simulation);
    - one frame a slot (the pool test).
- **Native bench**, one run (`hash` is the engine's reducer):

  | Shape | Engine | v2 |
  | --- | --- | --- |
  | A2, 2,000 groups, partials of 1 to 8 values | 38 ms | 113 ms |
  | Same, 25% resident | 48 ms, no spill | 534 ms, 2.1 GB spilled |
  | A4, 2,000 groups | 92 ms | 224 ms |
  | A2, 200 groups, every partial dense | 88 ms | 17 ms |

  The machine ran about twice as fast as for the table above, so only the ratios compare.
  v2's output is now the engine's size (4.9 MB for A2, was 5.0 MB).
- **Miniflare** (same build for both; ms):

  | | A2 | A3 | A4 |
  | --- | --- | --- | --- |
  | 2 reducers, engine | 218 | 105 | 79 |
  | 2 reducers, v2 | 522 | 328 | 82 |
  | 2 reducers, at the floor, engine | 357 | 171 | 130 |
  | 2 reducers, at the floor, v2 | 1,009 | 1,478 | 384 |
  | 8 reducers, engine | 245 | 117 | 93 |
  | 8 reducers, v2 | 507 | 160 | 94 |

  v2's output bytes now match the engine's (A2's reducers: 30.5 and 59.1 KB against 29.6 and
  58.4 KB). With 2 reducers, A2 and A3 still spill to R2 at the default target, so they stay
  slower. With 8, A3 and A4 nearly reach the engine. A2 still does not: one reducer spilled,
  and Miniflare runs every isolate in one process, so 8 reducers each zeroing about 15 MiB
  slow the scans (200 ms against 132 ms).
- **What remains** is decision 1's cost on small sketches: 16 KiB a group in memory, in spill
  runs and per merged row. Fixing it needs sparse sketches in rows or runs, a change to
  option A.

## Stages

1. **The state.** `Agg::Sketch` and its merge, against the engine's `Hll`; whether
   COUNT(DISTINCT) and approx distinct can share a query.
2. **The wire.** Decoding and encoding the sketch section; frame sizing; the simulation gains
   sketch schemas (A2, A3, A4 shapes), resident and spilled, compared byte for byte with the
   engine's merge (`merge_partial_snapshots`).
3. **Hosting.** The engine's config; pool tests against the engine's reducer on the same
   partials.
4. **Planner and Miniflare.** The scans combine, so A2 to A4 run on v2; the 500k sample,
   resident and at the smallest spill target; the native bench gains sketch shapes. Done; see
   [Stage 4 results](#stage-4-results).

## Tests

- **The merge**: random sketches, sparse and dense, merged with `merge_row`, equal the
  engine's `Hll::merge` register for register; an empty state takes the other side whole;
  counts overflow as today.
- **Decoding**: every rejection `Hll::decode` makes, plus a count of zero with registers set,
  fails with `Error::Decode`; a round trip of sparse and dense sketches is exact, including
  the 5,461 and 5,462 boundary.
- **The simulation**: the engine's merge is the oracle as now; output frames must equal its
  encoding byte for byte, under fragmentation, tiny tables and several spill passes.
- **Sizing**: `bytes_for` stays exact natively and in Wasm (`wasm_mem` gains the A2 to A4
  schemas); four sketches are rejected by `Schema::new`; the worst-case frame fits.
- **Planner**: A2 to A4 move to v2; nothing is left on the engine's list.
- **Miniflare**: A2 to A4 match DuckDB within the oracle's approximate tolerance, resident
  and spilled.

## What this unlocks

With A2 to A4 on v2, every hash reducer can be v2. Removing the engine's hash reducer path
(its group table's reducer use, `DistinctFold`, `FoldedTopCounts`, the `reducer` hint and the
duplicated fold rule noted in `count-distinct.md`) is a separate change, after this lands.

## Not in scope

- **A1**, the ungrouped approx distinct: it has no reducer.
- **Changing the sketch** (precision, hash, encoding): v2 must match the engine's bytes.
