# Native partial frames: design

Status: approved (all five decisions); stage 1 signed off ([results](#stage-1-results)). Stage 2
is replaced by [one-host.md](one-host.md); its plan below is kept as the reason why. Replaces PWCL with a fixed-width frame, with LZ4 only on edges between Durable
Objects. Greenfield: nothing has to keep reading PWCL.

## Why

PWCL sends each aggregate as 11 stat columns, each with one of five encodings, and each frame
repeats its schema. Encoding it means turning v2's rows into stat fields, and decoding means
turning them back. That is about 4,700 lines: v2's `pwcl/` and its tests, and the engine's
`stream/partial_wcs` and `stream/partials.rs`. It also needs a cost model (`pwcl/size.rs`, `Cost`
in the schema) just to know how many rows fit a frame. In process, where a scan and its reducer
share an isolate, saving bytes is pointless: the frame is copied and never leaves memory.

## Measured

These are v2's encoder in the engine's combiner (the prototype from `rows-input.md`). It ran on
every ClickBench query it can combine (COUNT(DISTINCT) excluded) on `hits_subset_500k`, with one
plan node and four reducers. The byte columns are relative to PWCL; the times are native, summed
over each query's frames.

| Query | Rows | PWCL bytes | Fixed width | + LZ4 | Columns of v2 words* |
| --- | ---: | ---: | ---: | ---: | ---: |
| Q12 (strings) | 15,844 | 1.03 MB | 1.21× | 0.61× | 0.94× |
| Q33 (strings) | 95,046 | 9.41 MB | 1.14× | 0.51× | 0.96× |
| S10 (strings) | 77,069 | 20.0 MB | 1.05× | 0.51× | 0.99× |
| Q15 (one int) | 34,566 | 0.31 MB | 2.64× | 1.81× | 0.99× |
| Q30 (ints, 5 aggs) | 19,014 | 0.20 MB | 7.49× | 2.28× | 1.14× |
| Q31 | 63,537 | 1.05 MB | 4.83× | 1.62× | 0.97× |
| Q32 | 500,000 | 8.26 MB | 4.84× | 1.40× | 0.97× |
| D5 | 4,049 | 0.03 MB | 7.07× | 2.49× | 0.97× |
| A2 (sketches) | 755 | 0.09 MB | 1.20× | 1.02× | 1.04× |
| **All 20** | | **44.7 MB** | **1.93×** | **0.74×** | **0.97×** |

\* The middle ground: one column per key part and per v2 row word, each CONSTANT, VARINT or raw.
It matches PWCL's size without the stat fields.

Time, all 20 queries: PWCL encode 34 ms. LZ4 compress 99 ms (S10 alone 41 ms, Q33 15 ms) and
decompress 27 ms. Storing row words column-major before LZ4 shrinks Q32 from 1.40× to 1.19× and
D4 from 2.13× to 1.51×, but the total only from 0.74× to 0.70×, so rows stay row-major.

What this says:
- **In process,** fixed width costs nothing to encode and decodes as a copy.
- **Between DOs, with LZ4,** total bytes are 26% below PWCL. String-heavy queries, which carry
  most bytes, halve, because PWCL never compresses string bytes. Numeric-key queries grow 1.4× to
  2.5×, but they are small: the largest, Q32, is 8.3 MB of PWCL against 11.6 MB.
- **LZ4 costs CPU only where bytes cross DOs:** about 3× PWCL's encode time natively, more in
  Wasm (not measured yet).

## The frame

A frame is of one of two kinds. A States frame is v2's `Batch` written out: a table's groups,
as a combiner flushes them, a reducer outputs them, or a spill run's are staged. A Raw frame is
a forwarding scan's rows: each row's key and hash, and the values its aggregates read, a column
at a time as the scan's columns hold them (`src/raw.rs`).

As built (`src/frame.rs`), little-endian throughout:

```text
header     48 bytes: "V2PF", version 5, flags (bit 0: ranked, bit 1: raw), 2 zero bytes,
           schema fingerprint u64, limit u32, offset u32, passed_rows u64,
           rows u32, key_bytes u32, sketch_bytes u32 (Raw: input bytes), 4 zero bytes
rows       States only: rows × row_words u64, as `agg` lays them out
hashes     rows × u64, each key's hash (`schema::key_hash`)
key_offs   (rows + 1) × u32, from 0, only when a key part is a string
keys       keys as the schema's tables store them: packed with no string part (`pack.rs`),
           else canonical (`key.rs`)
sketches   States: the non-empty sketches end to end, in row order; each row's slot word
           points into them, and an empty sketch state's slot is 0
inputs     Raw: slots u8; per aggregate its slot (u8, 255 for COUNT(*)) and its constant (i8);
           a kind byte a slot (presence only, i64, i32, bool, f64 or f32; bit 7 when presence
           is sent); then per slot a presence byte a row when sent, and a value a row at its
           kind's width unless it is presence only
```

- **A Raw frame is what forwarding sends.** When combining would not reduce, a scan used to
  build each kept row's one-row partial: its states, eight bytes a word. Q32's row was 8 + 12 +
  56 bytes of hash, key and seven state words, plus 4 of offset: 80 bytes. A Raw row is the key and hash and the
  values as the scan read them: Q32's is 8 + 12 + 8 = 28, its COUNT(*) reading nothing and its two
  SUMs four bytes each. A column several aggregates read (`SUM(c)`, `SUM(c + 1)`) travels once;
  a column's presence travels only when one of the batch's rows is NULL. The scan lays out a
  batch's frames once (`raw::Shape::fill`), so writing each frame is copying its rows'
  values.
- **A reducer merges a Raw frame's inputs where they lie.** Its table groups the frame's keys,
  and its columns' merge reads each aggregate's input with the kernels that merge a States
  frame's words (`columns::Partials`): a row's value plus its constant, counted once, NULL
  nothing, and COUNT(*) every row, at the width the reducer's column has, stopping to widen as
  a States frame's values do. Which source and width a column reads is decided once a column a
  merge, never a row. Each row so merges as the states a one-row partial would have carried,
  which nothing builds. The reducer first decoded each row to those states and merged them;
  the scan's `Columns::update` was not reused, as it writes only the widest columns and a
  reducer's are as narrow as their values allow.
- **Packed keys carry no offsets.** Every packed key is its packing's length, so the offsets
  said nothing; they cost Q32 4 bytes a row in both kinds.
- **A Raw frame refuses a sketch.** APPROX_COUNT_DISTINCT has no raw input, so a schema with one
  never forwards.

- **`open` checks the whole frame once:** the header, the fingerprint, the exact length, the
  offsets, a Raw frame's inputs (every slot one its aggregate can read, every slot read, the
  columns exactly its bytes), every key canonical (what `put_key` would write) and within `max_key_bytes`, or
  packed, each its packing's length and the packing of a canonical key, every
  count within `MAX_COUNT`, float MIN and MAX keys canonical, and the sketches valid and tiling
  their bytes exactly. After that nothing in decoding can fail or panic. Hashes are not checked:
  that would cost the hashing they save, and a wrong one only splits its key's group.
- **Each key's hash travels with it.** The scan hashes a key once, when it builds it, folding
  its values a word at a time (`key::Fold`), so a canonical key, a packed one and a scan's
  columns hash alike. It routes by the hash's high half. The reducer's table indexes by the low
  bits and tags by the high half's lowest seven, so no reducer hashes a key again, and its keys,
  which share the bits that chose it, still spread over its slots. A frame a reducer stages from
  a spill run hashes its keys again, as runs keep no hash.
- **Frames are read where they lie.** A reducer merges a States frame's row words from the
  payload, each read little-endian, and copies only a slice's key offsets and hashes
  (`decode_keys`); a reader of a frame's groups, such as the finaliser, reads a row into a row
  of words when it asks for it (`frame::Groups`). This differs from decision 4 as written: words
  are read, not cast, so frame alignment does not matter and no `unsafe` is needed, which was
  the decision's reason. Keys and sketches are bytes, so the table reads them from the frame in
  place, as it read them from PWCL's payload.
- **Rows per frame** is arithmetic (`frame::bytes`, `fits`, `max_rows`, `raw_bytes`): header +
  8·row_words + 8 per row for States, 8 plus the inputs' row bytes for Raw, 4 more per row when
  keys carry offsets, plus each key's and its non-empty sketches' bytes. A schema's limits
  (`one_row_bytes`) take the larger of the two kinds' one-row frames.
- **Every frame carries keys as the schema's tables store them.** With no string key part,
  tables keep each key part at the width the plan proved (`pack.rs`), and a reducer of the same
  schema stores keys the same way, so a combiner's table, its forwarded rows and a reducer's
  output all send them packed, and neither end packs or unpacks them. A key that breaks a proof
  is caught where it is first packed, in the scan. A part carries no NULL mask when its column
  is REQUIRED, or when every row group's statistics in every file count no NULL in it
  (`CatalogColumn::null_free`): Q32's key is 12 bytes, not 13, on files that say so. A NULL in
  such a part is caught where it is packed, as a value too wide is. Readers other than a table
  (the finaliser) unpack a key when they read its values.
- **The schema** is not repeated in each frame. The plan gives both ends the schema, and the
  frame carries a fingerprint of it (FNV-1a over the key layout and each aggregate's kind,
  column and `Agg`), so a mismatch is an error, not a misread. A frame of packed keys adds the
  proofs that packed them (each key part's width and which may be NULL) to its fingerprint.

## LZ4 on DO edges only

The physical graph already declares each edge's transport. An edge between DOs compresses each
frame as an LZ4 block, prefixed by its raw length. An in-process edge passes the frame as is.
This lives in the engine's stream edge (Rust, so the same code runs natively and in Wasm), not in
the frame module and not in the TypeScript host. `lz4_flex` is pure Rust, has no `unsafe` with its
safe features, and is already in the cargo cache. Spill runs to R2 could use the same block
codec later; that is out of scope here.

## What goes

- v2: `pwcl/` (encode, decode, size, tests), `Cost` and `frame_cost` in `schema.rs`, and the
  stat-field constants. In their place, one `frame.rs`: the header, `encode` (copies), `open`
  (checks), `decode_rows` (copies), and `bytes`, `fits` and `max_rows`.
- Engine: the combiner's wide encoder and `table_partial_state`. Stage 2 of the v2-encoder plan
  removes these already; the combiner then builds v2 rows (`put_key`, `agg::write`), and the
  frame is a copy of them.
- Engine: `stream/partial_wcs` and the PWCL half of `stream/partials.rs`, once nothing reads PWCL
  (decision 5).

## Decisions to approve

1. **Fixed width, row-major:** the frame is v2's `Batch` plus a header. There are no per-column
   encodings.
2. **LZ4 block per frame, only on edges between DOs,** decided by the edge's declared transport.
   In process, nothing is compressed.
3. **A schema fingerprint in place of the schema** in every frame.
4. **Decode copies;** it does not borrow from the frame.
5. **PWCL goes entirely,** which needs an answer to this: what reads partials besides v2?
   - The engine's reducer (`OP_HASH_REDUCER`) and the finaliser decode PWCL today.
   - Proposed: the finaliser reads v2 frames through v2's decoder.
   - Proposed: under the rows-input decisions, the engine's reducer takes rows, not partials, so
     it stops reading PWCL.
   - If the engine's reducer must stay a partial reader for some aggregates, those keep PWCL
     until it goes.

## Stages

1. **v2's frame.** Add `frame.rs`, switch v2's input and output to it, and delete `pwcl/`. The
   tests: round trips of every row shape (strings, floats, NULLs, pairs, sketches), and every
   truncation and bad length rejected. The 26 sim tests and the bench run unchanged against the
   engine's reducer, which goes through a v2-frame adapter in the test only. Decode speed is
   measured against today's.
2. **The engine writes v2 frames:** the combiner (stage 2 of the v2-encoder plan, now copying
   rows instead of encoding) and the finaliser reading them. The engine's PWCL code goes.
3. **LZ4 on DO edges:** the edge codec, tested with incompressible and empty frames. Miniflare
   bytes and timings come from the same queries as above, with Wasm timings for LZ4.
4. **Checks:** Wasm size, Miniflare against DuckDB, and scan and reduce timings against today.

## Not in scope

Compressing spill runs, dictionary-encoding string keys, and column-major rows (measured above:
not worth it yet).

## Stage 1 results

- **Code.** `frame.rs` is 324 lines and its tests 474, against PWCL's 3,092 (`pwcl.rs` with its
  tests). `Cost`, `frame_cost` and the stat-field constants are gone from `schema.rs`. The
  engine's adapter (`exec/reducer_v2/frames.rs`, 261 lines and 219 of tests) converts its partial
  snapshots to frames and back, for tests and the bench until stage 2.
- **Tests.** v2's 81 unit tests, 26 sims and the engine's 25 `reducer_v2` tests pass. Thirty
  deliberate breaks of `open`'s checks, the key and float checks, the fingerprint and the adapter
  each fail a test. Seven did not at first: offsets running backwards, bytes after the last key,
  a gap between sketches, bytes after the last sketch, the fingerprint ignoring string keys or
  `Agg`, and a numeric key shorter than its fixed part. That last one made `open` panic, so the
  check was needed. Each now has a test.
- **Speed.** The bench (scale 1, AC power, two runs of each build, best of each). It compares v2's
  time over the engine reducer's time in the same run, PWCL at HEAD against frames:

  | Shapes | v2 time, frames ÷ PWCL |
  | --- | ---: |
  | Numeric and string keys, resident | 0.54–0.69 |
  | Spilling or ranked | 0.78–0.89 |
  | COUNT(DISTINCT) | 0.82–0.94 |
  | Approx distinct, sparse | 0.89–1.02 |
  | Approx distinct, dense partials | 0.48 resident, 0.66 spilling |
  | **Geometric mean, 26 shapes** | **0.80** |

- **Memory.** `Reducer::bytes_for` is unchanged. The bench's peak grows only by the output the
  host collects, because fixed-width output is larger: "many groups" 2.0 → 9.9 MiB, "wide: 24
  aggregates" 1.9 → 25.1 MiB (13×; its constant stat columns suit PWCL best), "string keys"
  4.3 → 12.0 MiB. Inputs grow the same way: "wide" 3.2 → 124 MiB. The bench's synthetic shapes
  are worse than ClickBench's 1.93× (measured above); stage 3's LZ4 is what keeps DO edges small.
- **Production between stages 1 and 2.** The engine's scans still send PWCL to
  `OP_HASH_REDUCER_V2`, and its finaliser still reads PWCL from it, so a v2 job fails with
  `DecodeError::Header` until stage 2 lands. Stages 1 and 2 should be committed together.

## Stage 2 plan

### What the engine does today

- **The combiner doesn't know its consumer.** Scan programs are encoded first
  (`query_dispatch.rs`). The reducer is chosen later, in `build_hash_graph`, by `hash_reducer_for`,
  which falls back to the engine's reducer when v2 cannot run the program. That fallback then
  reads the same partials. So a scan cannot write v2 frames unless the choice comes first.
- **The finaliser and shard export carry no schema.** Their programs hold only steps, so they
  cannot open a v2 frame.
- **PWCL has three other users,** and these stay PWCL in stage 2:
  - the engine's reducer, both what it reads and what it sends the finaliser;
  - a gather plan's scans, which send their partial straight to the finaliser;
  - the metadata answer.
- **Every hash graph has one level:** scans → reducers → finaliser or shard export. Nothing
  reduces a reducer's output.

### Decisions to approve

1. **The reducer is chosen once, before fragments, and recorded in the physical plan.**
   - `query_dispatch` runs `hash_reducer_for` (unchanged) on the program built by one function,
     which `build_hash_graph` also uses. It writes the result into the `HashExchange` op.
   - Fragments and `build_hash_graph` read the choice from there; nothing decides it twice.
2. **Each end of a partial edge says its format, as plan data:** `enum PartialFrames { Pwcl, V2 }`.
   - `PartitionInput::Partials` gains it. The scan derives the v2 schema from its own catalog,
     group by and aggregates, so `V2` needs no other data there.
   - The finaliser and shard-export programs gain it too, as `V2 { catalog, group_by,
     aggregates }`, and open frames with that schema's `output()`.
   - Both ends call the one schema function, `reducer_v2::config::schema(group_by, aggregates,
     catalog)`, as `rows-input.md` decision 2 planned.
3. **One frame writer.** `exec/reducer_v2/frames.rs` becomes a writer: push a group's key parts
   and stats, take full frames. The combiner and `frames_of` both use it.
   - `flush_routed` keeps its one routing loop, and hands each partition's slots to either
     encoder: `table_partial_state` for PWCL, the writer for v2.
   - States go through `partial_stat`, as `rows-input.md` decision 4 planned.
4. **The finaliser keeps one merge.** It turns a v2 frame into the engine's partial state
   (`snapshot_of`, then `partial_state_from_snapshot`) and pushes it through `ReduceOp`, as it
   does PWCL. The merge is needed: COUNT(DISTINCT) partitioned by (group, value) sends one group
   from several reducers. The conversion's cost gets measured; if it shows, a direct path comes
   later.
5. **PWCL stays, narrowed to the engine's reducer and gather plans.** This is a change to
   decision 5. Stage 2 removes PWCL from every v2 job's edges, but deletes no PWCL code: the
   engine's reducer still needs all of it. It goes when the engine's reducer and gather plans
   move to v2 frames, or are removed. That is a separate decision, and needs its own plan.

### Order and tests

1. **Planner and programs:** the recorded choice, `PartialFrames` in the fragment and the
   finaliser programs, and their encodings.
   - Tests: the reducer the plan records is the one the graph runs, including the fallback.
     Programs round trip.
2. **The combiner writes v2 frames.**
   - Tests: on every aggregate kind, with NULLs, strings, floats, pairs and sketches, and frames
     split mid-partition, the groups of the combiner's frames (`snapshot_of`) equal the old
     path's PWCL.
   - Breaks to catch: `passed_rows` on every frame; a sketch slot off by one; the input schema
     used in place of the output schema.
3. **The finaliser and shard export read v2 frames.**
   - Tests: the `reducer_v2` graph tests through the finaliser, against the engine reducer's
     results.
4. **Checks:**
   - all engine, plan and v2 suites, and clippy;
   - Q32, Q33 and S10 scan and finalise times against stage 1;
   - Miniflare and Wasm stay in stage 4.

The native driver (`query_bench`'s `open_wcol_plan`) cannot run v2 today; that stays out of
scope.
