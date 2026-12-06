# Rows into reducer v2: design

Status: option B is on hold, because stage 1 disproved its premise
([Stage 1 results](#stage-1-results)). In its place the combiner encodes with v2's encoder:
its five decisions are approved ([below](#the-combiner-encodes-with-v2s-encoder-chosen)).
PWCL has since gone ([native-frames.md](native-frames.md)): read `pwcl::encode` and
`pwcl::fits_frame` below as `frame::encode` and `frame::fits`, and `pwcl::put_key` as
`schema::put_key`. The combiner's stage is now stage 2 there.

## Why

v2 reads only partials. A job that asks for v2 therefore makes its scans combine even when the
footer proves a key near-unique ([hosting.md](hosting.md), step 4). In that case the planner
would otherwise send raw rows (`PartitionInput::Rows`). For such keys, combining is pure cost.
On the 500k sample, Q32 compares as follows:

| Measure | Scans combine (v2) | Scans send rows (engine's reducer) |
| --- | --- | --- |
| Scan time | 0.79 s | 0.10 s |
| Scan peak Wasm memory | 46 MiB | 11.5 MiB |
| Scan steps | 100 ms | 5 ms |
| Query time | 1.8 s | 0.96 s |
| Bytes reducers receive | 9.6 MB | 7.0 MB |

Q31 shows the same pattern (1.2 MB against 0.9). On that sample the planner would send rows
for ten queries: Q14–Q16, Q30–Q32, Q40, Q41, D5 and S7.

The design assumed the cost was the combiner's hash table, not the partial format. Stage 1
found the opposite: most of the cost is building and encoding the partial format.

## What rows look like today

The engine's row path (`RowBatchWcsEgress`, `exec/operators/wcs_row_stream`) sends three
nested layers. No `docs/` file describes them.

- **DATA_BATCH frames**: a 13-byte prefix, then a projection body (`WCOLpjv1`/`pjv2`).
  - Columns: i64 at the narrowest width that fits, f64, utf8 with offsets, or dictionary ids.
  - NULLs: a validity bitmap.
  - The scan projects to `reducer_columns`: the GROUP BY columns, then each aggregate's
    input column, each once.
- **DICTIONARY frames**: the entries of a scan dictionary that a partition's rows use.
  - Renumbered per partition, in order of first use.
  - Sent before the rows that use them.
  - Numbering restarts at every new Parquet row group.
  - String columns always arrive as ids. Numeric dictionaries are expanded to values unless
    they are smaller than the batch.
- **Per-stream reducer state**: the reducer holds each stream's dictionaries for its current row
  group. Nothing bounds that, and the engine does not count it against the group budget.
  Earlier forms held about 100 MB per reducer (`exec/wcs_port.rs:80`).

## Options

### A. v2 decodes projection rows

A new decoder in v2 (`rows.rs`, beside `pwcl.rs`) turns each row into a one-row partial in the
decode workspace: `ws.key_offsets`, `ws.keys`, `ws.rows`. From there, `apply_slice`, the table,
spills, merges and output stay as they are.

The rule for turning a row into a partial:

| Aggregate | One-row state |
| --- | --- |
| COUNT(*) | 1 |
| COUNT, COUNT(DISTINCT) | 1 if the value is not NULL, else 0 |
| SUM, AVG, MIN, MAX | count 1 and the value; empty if NULL |
| approx distinct | count 1 and a one-entry sparse sketch; empty if NULL |

Under A, v2 has to take on four things:

1. **A second decoder** for the projection format, which `wcol-engine` already decodes. v2
   cannot use the engine's decoder, because the engine depends on v2.
2. **The engine's sketch hash.** That is xxh3 of the value as an `i64`, which is v2's first
   dependency, or a hash moved out of the engine.
3. **Somewhere to put row sketches.** Today a slice's sketches live in the frame. Rows need a
   workspace buffer of `frame_rows × sketches × 8` bytes.
4. **Dictionaries.** Each stream would need its current row group's dictionaries. Their size
   depends on the data, which breaks v2's rule that every buffer is sized when the reducer
   opens. Bounding them would mean failing a job, or making the scans send plain values. With
   plain values, v2 holds no state per stream, and each slice's strings lie within its frame as
   they do for partials. Since the planner sends rows only for near-unique keys, dictionaries
   save little there anyway.

So under A, v2 would also need plain rows from the scan side. A adds a format and a second
implementation of the row-to-partial rule.

### B. Scans send one-row partials (recommended)

When the footer says combining would not reduce, the scan skips the table. It turns each batch,
column by column, into PWCL partials of one row each, routes them by key exactly as the
combiner does (`CombinerRoute`), and encodes them with the engine's existing PWCL encoder.

- **v2 is unchanged.** It decodes PWCL as it does today.
- **The rule for turning a row into a partial** is the table above, written once, in the
  engine, next to the combiner's.
- **Sketches** use the engine's own `Hll` hash.
- **Strings** are taken from the batch's dictionaries as the combiner takes them, so no
  dictionary state crosses the wire.

Cost: PWCL costs a little more per row than projection rows:
- a count column per aggregate, constant (so free) when nothing is NULL;
- one NULL byte per row for each string key.

For Q32, that is an estimated 9.6 MB, against 7.0 MB as rows. That matches today's combined
partials, which found almost no repeats. The scan time this saves is the combiner's table: an
estimated 0.79 s down to near the 0.10 s that rows take. Stage 1 measures both before any
plan change.

## The change (option B)

### Per module

- **`wcol-plan` `physical_plan/config.rs`**: `hash_scan_combines` becomes a choice of what a
  scan sends: `ScanSends::{Rows, Partials(Combine | PassThrough)}`. The engine's reducer keeps
  Rows-or-Combine. v2 takes PassThrough wherever the engine's reducer would take Rows. It uses
  the same footer rule, `scan_combines`, so that rule exists once.
- **`wcol-plan` `node_fragment`**: the `PartialAggregate` step carries its mode.
  This takes a `FRAGMENT_WIRE_VERSION` bump. Scanner v2 (`scanner-v2-integration`, not yet
  committed) already takes 8 for its node-fragment `scan` field. Whichever change lands second
  shares one bump with the other, or takes 9.
- **`wcol-engine` `ops/aggregate`**:
  - `pass_through(view, selection, aggs, route)`: one-row partials per partition, per batch.
  - It reads the batch as `AggregateOp` does (`ops/aggregate/mod.rs:202`): a `WcolBatch<'a>`
    view and the filter's selection. That is `item.view(..)` and `item.selection()` of a
    `WcolStreamItem`, whether the rows are owned or lent by scanner v2
    (`docs/scanner-v2-lending.md` on that branch).
  - It encodes its partials at once and keeps no rows. So it needs no `into_owned()` and adds
    no copy under either scanner.
  - No table, no spill, and no flush budget: memory is one batch's partials.
  - It feeds the same outbox the combiner fills, so `exec/graph_host/hash.rs` sends both the
    same way.
- **`wcol-reducer-v2/docs/hosting.md`**: step 4 no longer combines near-unique keys.

Nothing in `wcol-reducer-v2/src` changes.

## Decisions to approve

1. **Rows reach v2 as one-row partials (B), not projection rows (A).** v2 keeps one input
   format, and the row-to-partial rule lives once, in the engine.
2. **The planner picks combine or pass-through with the engine's footer rule**, unchanged.
   Fixing its misses is not in scope. On the sample it sends rows for Q15, whose partials are
   ten times smaller.
3. **Pass-through is a plan decision, not a runtime switch.** A combiner does not quietly
   start passing rows through when it finds no repeats.
4. **Built in `ops/aggregate`, beside the combiner.** It is downstream of the source, and
   scanner v2 replaces only the source (`ScanV2` in `LinearColocatedGraph`). So B works
   unchanged with either scanner.
5. **Measure before planning.** Stage 1 is the encoder and a native measurement. The planner
   changes only if pass-through beats combining for Q31 and Q32 and does not lose elsewhere.

## Stages

1. **Encoder and measurement.**
   - Build `pass_through` with unit tests.
   - Native measurement on the 500k sample, for Q14, Q30–Q32, Q40, Q41 and S7, per scan:
     bytes sent, scan time and peak memory, comparing pass-through, combining and rows.
     - Also v2's reducer time for pass-through against combined input.
2. **Plan and wire.**
   - `ScanSends` and the fragment step mode.
   - Miniflare, with every query on v2: results match DuckDB, and timings compare against
     today's v2 and against the engine's reducer with rows.
3. **Docs.**
   - hosting.md step 4.
   - Re-measure what Q32's merges write (the unique-key merge work that follows) with
     pass-through input.

## Tests

- **Differential**: random batches with NULLs, string, float and pair keys, and approx
  distinct. Three paths must give byte-identical results:
  - rows → `pass_through` → v2;
  - rows → combiner → v2;
  - the engine's reducer on rows.
- **One row per state**: each partial's `rows` equals its batch's rows for that partition, and
  `passed_rows` sums to the batch's passed rows, once.
- **Planner**: a near-unique key gives PassThrough under v2 and Rows under the engine's
  reducer. A repeating key gives Combine under both. Encoding the plan and decoding it gives
  back the same mode.
- **Deliberate breaks** each of these tests must catch:
  - a NULL value counted as 1;
  - a float sketch hashed from its bits instead of its float key;
  - `passed_rows` counted on every partition;
  - a pair's value left out of its key.

## Not in scope

- The planner's footer rule itself.
- Projection rows into v2 (option A).
- Lending pool slots.
- Merges that rewrite unique keys (Q32), which follow and are measured with this input.

## Stage 1 results

**Setup.**
- Native run, one scan over the 500k sample, 4 reducers, 32,768-row batches, on AC power.
- Built from a scratch worktree, with timing added to `run_hash_aggregate`.
- Best of 3 runs.
- The in-process driver cannot run v2 reducers or serve run-time row-group claims for several
  scans, so this measures the scan side only.

| Query | Rows | Combine (4 MiB flush) | Combine (256 KiB) | Flush every batch |
| --- | --- | --- | --- | --- |
| Q14 | 43 ms, 1.30 MB | 33 ms, 1.11 MB | 30 ms, 1.27 MB | 35 ms, 1.27 MB |
| Q15 | 45 ms, 3.95 MB | 41 ms, 0.35 MB | 37 ms, 0.36 MB | 45 ms, 0.36 MB |
| Q16 | 118 ms, 6.05 MB | 69 ms, 2.03 MB | 61 ms, 2.04 MB | 61 ms, 2.04 MB |
| Q30 | 50 ms, 0.47 MB | 49 ms, 0.50 MB | 47 ms, 0.54 MB | 46 ms, 0.54 MB |
| Q31 | 50 ms, 0.92 MB | 79 ms, 1.22 MB | 56 ms, 1.24 MB | 57 ms, 1.24 MB |
| Q32 | 104 ms, 7.04 MB | 383 ms, 9.61 MB | 330 ms, 9.59 MB | 338 ms, 9.59 MB |
| D5 | 102 ms, 2.05 MB | 34 ms, 0.03 MB | 39 ms, 0.07 MB | 38 ms, 0.10 MB |
| S7 | 42 ms, 1.28 MB | 36 ms, 1.14 MB | 33 ms, 1.32 MB | 33 ms, 1.32 MB |

Q40 and Q41 filter down to almost nothing: about 9 ms whatever the variant.

**Combining is as fast as rows, or faster, for 8 of the 10 queries.** Only the near-unique
keys lose: Q31 (79 ms against 50) and, far more, Q32 (383 ms against 104). A smaller flush
does not rescue Q32.

**Where Q32's combining scan spends its time** (macOS `sample`, inclusive):

| Part | Share | Code |
| --- | --- | --- |
| Encoding partials into frames | 51% | `partial_state_payloads`, `partial_state_to_wcs_payload`, `partial_state_row_slice` |
| Building the partial's columns from the table | 30% | `flush_routed`, `table_partial_state`, `extend_stats` |
| The hash table | 10% | `consume_groups` |
| Parquet decode and the rest | 9% | |

**Why it is slow.**
- The engine's PWCL encoder writes 11 stat columns per aggregate. For Q32 that is 33 columns
  plus the 2 key columns.
- It first materialises each of those as a `Vec<i64>`.
- It then makes about five passes over each: a check against earlier columns for a repeat,
  varint size, whole-f64 size, constant, then the write.
- Most of those columns are constant zero. v2's own encoder (`pwcl::encode`) writes only
  count, flags and the kind's own field, and emits the rest as constants.

I also tried splitting an oversized partial in one pass instead of halving it recursively. It
changed nothing, so re-encoding at each halving is not the cost.

**What this means for option B.** One-row partials would pay the same building and encoding
cost per row. The table it skips is only 10%. So B, as approved, cannot bring Q32's scans near
rows.

**The cost scales with the partial's column count.** The same key with COUNT(*) only:

| Columns in the partial | Combine | Rows |
| --- | --- | --- |
| 13 (2 key columns, 1 aggregate) | 199 ms, 6.5 MB | 66 ms, 6.0 MB |
| 35 (2 key columns, 3 aggregates) | 390 ms, 9.6 MB | 120 ms, 7.0 MB |

That is about 8.6 ms per stat column per 500k groups.

**What stays as it is for now.** No `ScanSends` and no pass-through step. Under reducer v2 a
scan still always combines, which is how scanner v2's integration resolves its
`physical_plan/config.rs` conflict.

## The combiner encodes with v2's encoder (chosen)

The user chose this over making the engine's own encoder lean: one encoder, and the wide one can
go once nothing else needs it.

### Prototype

The prototype ran in the scratch worktree, behind an environment switch.
- The combiner's flush writes each group in v2's canonical form: its key, through a new
  `pwcl::put_key`, and its states, through `agg::write`. Approx distinct sketches go in as the
  engine's `Hll` bytes.
- It packs groups into frames with `pwcl::fits_frame`, and encodes each frame with
  `pwcl::encode`.
- COUNT(DISTINCT) pairs kept the old path, because `encode` writes groups only.

**Same results.** All 28 ClickBench queries whose scans combine under v2 decode, through the
engine's decoder, to the same groups as before. The comparison covers count, the int-or-float
flag, the kind's own field and the sketch bytes. Those are the fields finalisation reads. The
engine also fills the unused stat fields, but no reader looks at them.

**Scan time and bytes sent.** Native run, one scan, 500k sample, best of 3. The "Engine plan"
column is the plan without v2: rows where the footer rule picks rows.

| Query | Wide encoder | v2's encoder | Engine plan |
| --- | --- | --- | --- |
| Q14 | 27 ms, 1.11 MB | 25 ms, 1.10 MB | 32 ms, 1.30 MB |
| Q16 | 47 ms, 2.03 MB | 38 ms, 1.98 MB | 55 ms, 6.05 MB |
| Q30 | 28 ms, 0.50 MB | 25 ms, 0.20 MB | 29 ms, 0.47 MB |
| Q31 | 45 ms, 1.22 MB | 34 ms, 1.06 MB | 28 ms, 0.92 MB |
| Q32 | 212 ms, 9.61 MB | 111 ms, 8.28 MB | 60 ms, 7.04 MB |
| Q33 | 113 ms, 9.52 MB | 95 ms, 9.42 MB | 110 ms, 9.52 MB |
| S7 | 20 ms, 1.14 MB | 18 ms, 1.12 MB | 25 ms, 1.28 MB |
| S10 | 197 ms, 20.1 MB | 178 ms, 20.0 MB | 189 ms, 20.1 MB |

- The other 20 queries are within ±2 ms.
- These numbers come from a quieter machine than stage 1's, so compare within this table only.
- Q32 goes from 3.5× rows' time to 1.8×.
- What is left in Q32's scan:
  - the hash table: 20%;
  - `pwcl::encode`: 20%;
  - the engine's accumulators converted through `partial_stat`: 10%;
  - Parquet decode: 12%;
  - `fits_frame` recomputing the frame cost for every row: about 6%.

### The change

- **`wcol-reducer-v2` `pwcl.rs`**:
  - `Part` and `put_key`: the canonical key from one value per part, floats canonicalised.
    v2 stays the one owner of the key form.
  - `encode` takes pair schemas as well as group schemas, so COUNT(DISTINCT) scans use it too.
    It writes each segment's parts as decoding reads them.
  - `fits_frame` gets the frame cost once, not once per row.
- **`wcol-engine` `exec/reducer_v2/config.rs`**: `schema(program)` becomes
  `schema(group_by, aggregates, catalog)`. The reducer's open and the combiner's setup
  (`exec/colocated_plan.rs`) both call it, so scans encode the schema reducers decode.
- **`wcol-engine` `ops/aggregate`, `ops/query/batch/spill.rs`**:
  - `set_combiner` takes the v2 schema.
  - `flush_routed` writes v2 frames, with one frame's buffers kept in the combiner between
    flushes.
  - `table_partial_state`, the old flush's only consumer of the wide builder, is removed.
- **`wcol-plan` `physical_plan/config.rs`**: a scan combines only where v2's schema accepts the
  aggregate. Elsewhere it sends rows to the engine's reducer. Today no ClickBench query falls
  there. An example that would: four approx distincts, whose dense sketches cannot share one
  frame.

The wide encoder stays where partials are not combined: a gather plan's partial output
(`exec/graph_host/output.rs`) and `wcs_row_stream`. Both go when those paths move to v2's
encoder or are removed with the old reducer.

### Decisions to approve

1. **v2 owns the key form.** The engine writes keys through `pwcl::put_key` and never builds
   canonical bytes itself.
2. **One schema function.** The combiner encodes with `reducer_v2::config::schema`, the
   function the reducers decode with.
3. **No fallback encoder in the combiner.** Where v2 cannot express an aggregate, scans send
   rows, a planner decision.
4. **States go through the engine's `partial_stat`**, its one accumulator-to-state mapping.
   That costs 10% of Q32's scan; mapping accumulators straight to v2 states would be a second
   mapping.
5. **`encode` learns pairs** instead of COUNT(DISTINCT) scans keeping the wide encoder.

### Stages

1. **`pwcl.rs`.**
   - `put_key`, pairs in `encode`, and `fits_frame` computing the cost once.
   - Tests: `put_key` agrees with what `decode_rows` produces from a frame; pair frames round
     trip through v2 and the engine.
   - Breaks to catch: a float not canonicalised; a pair value's NULL put in the group's mask.
   - Needs your sign-off on `pwcl.rs` again.

   **Built.** `Schema` holds its frame cost, computed in `Schema::new`. The encoder finds each
   key part through `part_at` and `segment`, so a pair's value part is read from the value's
   own canonical key. `put_key` returns `KeyError` when the parts don't match the schema:
   the wrong count (`Parts`), the wrong type for a part (`Type`), or a key longer than
   `max_key_bytes` (`TooLong`).

   Three new tests:
   - `put_key_writes_the_keys_engine_frames_decode_to`: string groups, float groups (NULLs,
     ±0, NaN), string pairs and float pairs.
   - `put_key_rejects_parts_that_do_not_fit_the_schema`.
   - `pair_frames_round_trip_through_v2_and_the_engine`: the float pairs span several frames.

   Seven deliberate breaks, each caught:
   - a float not canonicalised;
   - a pair value's NULL read from the group's mask;
   - a pair value's word read from the group's key;
   - a pair value's string read from the group's key;
   - the cost computed without string parts;
   - the length check off by one;
   - no type check.

   v2's suite passes (95 + 26), and clippy and rustfmt are clean.
2. **Engine.**
   - The schema function, the combiner flush, and removal of `table_partial_state`.
   - Test: combined partials equal the old path's on every aggregate kind, with NULLs, string,
     float and pair keys, sketches, and frames split mid-partition.
   - Breaks to catch: `passed_rows` on every frame; a sketch slot off by one frame.
3. **Planner.** The combine rule, and a sizing test for an aggregate v2 rejects.
4. **Checks.**
   - Wasm size against the ceilings.
   - Miniflare: every query matches DuckDB.
   - Scan and query times against today's.
