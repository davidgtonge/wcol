# LOC audit: what can be deleted, merged or simplified

Measured 2026-12-08 at `8e6fb9a` (branch `scanner-v2-integration`). No code was changed for this
note. Line counts are production code lines (no blanks, comments, inline `#[cfg(test)]` modules,
`tests/` or `examples/`), from a script in the scratchpad; module-level `#[cfg(test)]` files are
reclassified by hand (see "Counting").

## Summary

1. **Production Rust is about 64k lines, and half of it is the engine host.** `wcol-engine` is
   31.0k, of which about **20k is reachable only from the engine host** (`Host::Engine`,
   `GraphHost`, `BatchQuery`, the engine's Parquet decoder, its operators and spill). The v2 path
   (scanner v2, engine-v2, reducer-v2, predicate) is about 20k. Removing the engine host is the one
   change that makes WCOL substantially smaller; everything else below is in the hundreds.
2. **Four features still need the engine host, even for `"host":"v2"` jobs**, and `Host::Engine`
   is still the default (`wcol-plan/src/plan/host.rs:60`). Each must be ported or dropped before
   the 20k can go: row-query roots, footer-only answers, Parquet concat, and CREATE MODEL (see
   "Legacy engine").
3. **About 3k lines are dead or test-only today** and can be deleted without porting anything.
4. **The scanner and the reducer already share their machinery.** The scan-side `Combiner`
   lives in `wcol-reducer-v2` and runs on the reducer's `GroupTable`, `hash_key`, aggregate row
   layout, `frame::encode`/`open` and `Schema`. Real duplication left is 150–250 lines. What is not
   shared (key preparation from raw columns on one side, spill/merge on the other) has no
   counterpart to share with.
5. **The same fact is held in several places in the scan path, and one case is a live
   wrong-result bug.** A filter-only column with two predicates loses rows (below). It is the
   clearest example of the hypothesis that inconsistent duplicated state causes the bugs.

## Progress

Production Rust is **39,919** lines after step 6 and its follow-up (2026-12-09): 40,258 after
step 6's own commits, 40,386 after step 5, 41,894 after step 4, 61,751 after step 3, and 61,662 after steps 1 and 2 (2026-12-08), down from 64,243. The count uses the same script and
reclassifications as "Counting" below.

**Step 1** (`c672fd6`, −197): this commit fixed the fused-predicate bug and deleted the fallback.

**Step 2** (`085cf73`…`f9195ac`, −2,384) deleted:

| Area | What | Lines |
|---|---|---:|
| `wcol-plan` | General page compaction (concat now builds its program straight from the footers), `logical_wire.rs`, the `wcol_columns_for_sql` export, the attempt log and `verify_*` helpers | −811 |
| `wcol` bins | `query_bench`, `page_compact_plan` | −599 |
| `wcol-reducer-v2` | `upsert_bench.rs` and the table code only it used. Also the combiner's own frame buffer and `next_frame`, since the slot is always lent and an empty one is backpressure. `add` moved into the tests. | −805 |
| scan path | Fusion and word-level-mask switches (and the arms only they reached), dense retain kernels, `WCOL_COMBINE_MODE`, fusion benches and examples, dead accessors, the `group_probes` counter | −169 |

Kept from the "Dead today" list, and why:

- **Scanner `footer::read`** (~200). It is not dead, but it is a second Thrift footer reader
  beside `wcol-engine`'s `plan_footer`:
  - each walks the schema;
  - the engine already borrows the scanner's `chunk_start` and `chunk_encodings`.

  Moving it into test support would hide the duplicate, not remove it. Fold the two into one
  reader in step 5.
- **`bind.rs`** (221). The engine host's `batch_parity` tests still use it, so it goes with them
  in step 4.
- **`frames_of`/`snapshot_of`** (~220) and **`OP_WCS_PARTIAL_REDUCE`**. They are oracles against
  the engine host's `PartialSnapshot`, so they go in step 4.
- **The stream-pool echo driver.** The TypeScript stream-pool tests use it as their fixture.
- **`CopyStats`, `page_arena_peak` and the scanner's `clock.rs`.** They wait for step 6's
  instrumentation de-duplication.
- **The concat wire's per-file sizes.** TypeScript still sends them and Rust now skips them. The
  wire change belongs with step 5.

**Step 3** (`1f10617`…`6ba7ad2`, +89) ported the four features that still needed the engine
host, so a `"host":"v2"` job no longer reaches `GraphHost`. A port adds v2 code, and the engine
code it replaces goes in step 4. The exception is concat, whose engine-side compaction had no
other user and went in the same commit.

| Commit | What | Lines |
|---|---|---:|
| `1f10617` | Parquet concat as a stream-pool page copy (`Driver::PageCopy`), copying column chunks whole without decoding them. The engine's `page_compact.rs`, its scheduler arm and the `FOOTER_VERBATIM` decode branch went with it. | −221 |
| `f78988b` | Footer-only aggregates answered as one row of row frames (`QueryDispatch::Footer`), not as an engine partial | +10 |
| `c112d7e` | Row-query roots, late reads and range-sort workers on the v2 finaliser's new `Rows` input. Its row tail's sort and limit now hold state across batches. | +176 |
| `6ba7ad2` | CREATE MODEL: a v2 model's scans keep their rows in a `RowSend::Resident` sink. The sink holds the engine's `ResidentExec`, which the pool's existing resident hooks drive. | +124 |

Each port's tests compare the v2 host with the engine host byte for byte: the row tails and their
Parquet bytes, and the resident's moments and round partials. At `6ba7ad2`, all of these pass:
- the Rust suite (1,085 tests);
- the TypeScript suite, apart from the full-hits footer test, which needs `HITS_URL`;
- clippy on the changed files, with only warnings that predate step 3;
- `RUNS=3 npm run bench:native`: 33 of 33 matched.

Left for step 4:

- **Validate the v2 host on Workers** (Miniflare), then flip `Host`'s default.
- **The node Wasm is over its budget:** 1,798,997 bytes against 1,380,000, and 654,640 gzipped
  against 501,000. It was already over before step 3, at 1,797,778 bytes. Deleting the engine
  host is what brings it down.
- **Delete the engine-only resident path:** `FragmentStep::Resident`, `resident_node_program`
  and `graph_host/resident.rs` go with the engine host. `ResidentExec` and the k-means kernel
  stay.

**Step 4** (`4344ed1`…`20e4cb5` and the commit with this note, −19,857) validated the v2 host on
Workers, made it the only host, and deleted the engine host:

| Commit | What | Lines |
|---|---|---:|
| `4344ed1` | v2 the only host in the planner; jobs tested against DuckDB, natively and on Miniflare | −455 |
| `d013b1e` | The engine host (`GraphHost`, `wcol_session`, the graph scheduler, fetch stage, colocated plan, `wcs_port`) and the stream pool's graph driver | −5,287 |
| `f7356a4` | `BatchQuery`, PWCL partial state, the engine's aggregate operators and spill; rusqlite | −9,248 |
| `c42108f` | The engine's Parquet decoder, with flate2, ruzstd and the `zstd` feature. Scanner v2's tests check DuckDB answers and recorded per-row digests instead of the engine | −3,848 |
| `20e4cb5` | The node-fragment wire, `FragmentStep::Resident`, and the telemetry exports (`wcs_last_*`, dictionary traffic, memory growth, spill boundaries) | −1,018 |
| this note | The stream pool's unused scratch-size argument; the host counts each spill operation once | −1 |

| Crate | Step 3 | Step 4 |
|---|---:|---:|
| wcol-engine | 30,526 | 11,846 |
| wcol-plan | 10,243 | 9,594 |
| wcol-engine-v2 | 7,185 | 6,702 |
| wcol-scanner-v2 | 5,514 | 5,514 |
| wcol-reducer-v2 | 5,049 | 5,043 |
| wcol-predicate | 1,754 | 1,754 |
| wcol-reducer | 808 | 798 |
| wcol, Wasm crates | 672 | 643 |
| **Total** | **61,751** | **41,894** |

TypeScript (lines with blanks): `src/runtime` 5,426 → 5,197, `cloudflare/src` 6,794 → 6,743,
tests 8,244 → 7,019. The node Wasm is 987,719 bytes, 366,021 gzipped (1,023,312 / 389,940 with
gzip pages), inside its 1,380,000 / 501,000 ceilings.

At the last commit, all of these pass:
- the Rust suite (818 tests: the engine host's own tests went with it);
- the TypeScript suite, apart from the full-hits footer test, which needs `HITS_URL`;
- clippy on the changed crates, with only findings that predate step 4;
- `RUNS=3 npm run bench:native`: 33 of 33 matched;
- `npm run clickbench:local` (Miniflare, `hits_subset_500k`): 52 queries ran, none failed, and 3
  are unsupported. S10's answer is over the script's JSON row cap, as it was at `4344ed1`.

The v2 gap left from step 4 is closed (2026-12-09). Q23 exported to Parquet
(`CLICKBENCH_OUTPUT=parquet npm run clickbench:local`) failed with `PageTooLarge`: one pass held
Title's and URL's whole-chunk pages (27.6 MB and 9.8 MB) at once. A Parquet export now reads its
rows late whenever a JSON answer would. Both use one join: the read-back's root puts the column
groups' rows back together by row id in the pick's order (`CoordinatorStep::RowsById`), then
prints them or writes the export's one file. The host's `rows_by_id_json` is gone. A pick of no
rows still plans a read-back: its root runs alone and writes an empty answer. In Parquet mode only
Q0 and Q6 still fail: a footer-only answer has no Parquet export.

Left for step 5: `Scan::Engine` is now only the "not yet sized" state between `node_fragments`
and `size_scans`, and `NodeFragment` has one consumer, the v2 scan task's `ScanProgram`.

**Step 5** (`759d11d`…`548dfc9`, −1,508) collapsed the planner's representations. A query now
goes from the SQL AST to one flat `WcolLogicalPlan`, then a `WcolPhysicalPlan`, then typed task
programs (`ScanProgram`, `HashReducerProgram`, `FinaliseProgram`) in an `ExecutionPlan`, which
is encoded once for the host. `QueryPlan`, `NodeFragment`, `QueryDispatch` and the translations
between them are gone. Expressions are held once (`program::types`), and footers are read once,
by scanner v2's reader.

| Commit | What | Lines |
|---|---|---:|
| `759d11d` | The kernels take the plan's `Predicate`, `Literal`, `AggExpr` and `SortKey`. `ir` keeps only the catalog, and `to_ir` and the scalar codec go. Range splits compare floats in one order. | −265 |
| `a14d5c0` | The planner's footer `Plan` is built from scanner v2's checked footer. The engine's schema walk and chunk reader go. | −198 |
| `b3f8541`, `568be74` | The late read for Parquet exports, merged in (above) | +32 |
| `933261d` | `plan_query` builds the flat logical plan itself. `QueryPlan`, the parser's own expression types, the `LogicalOp` tree and the shape re-flattening go. | −550 |
| `e7d9229` | Scan programs built straight from the physical plan (`plan/scans.rs`). `NodeFragment` and its steps go, with engine-v2's `scan_program` translation. | −327 |
| `548dfc9` | Task programs stay typed (`TaskProgram`) until the wire, so nothing decodes what it just encoded. `QueryDispatch` goes, and one function picks the graph's shape. | −200 |

| Crate | Step 4 | Step 5 |
|---|---:|---:|
| wcol-engine | 11,846 | 11,370 |
| wcol-plan | 9,594 | 8,734 |
| wcol-engine-v2 | 6,702 | 6,536 |
| wcol-scanner-v2 | 5,514 | 5,540 |
| wcol-reducer-v2 | 5,043 | 5,043 |
| wcol-predicate | 1,754 | 1,754 |
| wcol-reducer | 798 | 798 |
| wcol, Wasm crates | 643 | 611 |
| **Total** | **41,894** | **40,386** |

The node Wasm is 1,001,281 bytes, 371,415 gzipped (1,036,860 / 395,970 with gzip pages), still
inside its ceilings. The coordinator Wasm is 1,667,940 bytes, 628,299 gzipped.

`e7d9229` and `548dfc9` each kept every ClickBench job's encoded plan byte-identical: JSON
and Parquet jobs at several node counts, late read-backs, and CREATE MODEL. Two refusals went
with the code that held them:
- a hash exchange key that is not grouped, since the scan discards keys;
- a late read-back that is not a row query, which `read_back` never builds.

At `548dfc9`, all of these pass:
- the Rust suite (813 tests);
- the TypeScript suite, apart from the full-hits footer test, which needs `HITS_URL`;
- clippy, with only findings that predate step 5;
- `RUNS=1 npm run bench:native`: 33 of 33 matched;
- `npm run clickbench:local`: 52 queries ran, none failed, and 3 are unsupported;
- in Parquet mode, 51 exported, and only Q0 and Q6 fail, as before.

**Step 6** (`88aea50`…`075d77f`, −300, after +172 merged in) simplified the scanner and reducer
pipelines. It first merged reducer-v2's committed work through `2a09890`, so that the combiner
items would not be done twice.

| Commit | What | Lines |
|---|---|---:|
| `88aea50` | reducer-v2 merged through `2a09890`: the combiner takes group ids and raw values from a scan, and folds each run of a group's rows in registers. | +172 |
| `52ffa67` | A dictionary's entries are tested once per predicate, in one typed pass. `fill_dict_accept`, `entry_pass` and `fixed` go. | −66 |
| `e0e1279` | Every page read begins and ends the same way (`levels`, `read_off`, `plain_values`), so the V2 page's NULL-count check is held once. | −45 |
| `2e7d728` | Each scan measurement counted once. `CopyStats` goes; the pool's stats hold the scanner's `Counters`; `ScanMemory` holds only what the engine reserves; engine-v2 uses the scanner's clock. | −75 |
| `c1d9709` | `Combines.holding` and the combiner's `forwarding` are read from the state they restated. | −4 |
| `406e8b7` | One frame splitter (`stream::split`) for six hand-written WCS1 header walks, two of them in production. One fit loop (`frame::fitting`) for the combiner and `project_frames`, which also decodes with its file's `decode`. One `FrameStats` for the combiner's frames sent and the reducer's frames taken. | −60 |
| `075d77f` | One find-or-insert, `table::group`, for the reducer's upsert and the combiner: it takes a new group's first row, so the reducer still copies a partial once. One `schema::key_len`. | −50 |

| Crate | Step 5 | Step 6 |
|---|---:|---:|
| wcol-engine | 11,370 | 11,370 |
| wcol-plan | 8,734 | 8,734 |
| wcol-engine-v2 | 6,536 | 6,404 |
| wcol-scanner-v2 | 5,540 | 5,429 |
| wcol-reducer-v2 | 5,043 | 5,152 |
| wcol-predicate | 1,754 | 1,754 |
| wcol-reducer | 798 | 798 |
| wcol, Wasm crates | 611 | 617 |
| **Total** | **40,386** | **40,258** |

The node Wasm is 999,099 bytes, 372,476 gzipped (1,036,214 / 397,700 with gzip pages). The
coordinator Wasm is 1,665,754 bytes, 629,608 gzipped.

Left as they were, and why:
- **`int_plan` and `int_fold`**, at first: without them Q1, a filtered `COUNT(*)`, was 0.5 ms
  (12%) slower on the 2M subset. The follow-up below deleted them.
- **The reducer's drain onto the combiner's.** Encoding output takes at most 0.1 ms in any bench
  query, and the reducer's finalize time is the rank cut: almost every query has a `LIMIT`. A
  table drain would be a second output path beside the pass that pairs need, for no measurable
  gain.
- **The fused consumes' Eq and Gt arms in `dispatch.rs`.** One generic per integer width made the
  file longer (284 to 319 lines), so only the page side was merged.
- **`Combiner::partition`.** Only engine-v2's routing test uses it. Moving that test beside the
  private `partition_of` means rewriting it in reducer-v2's tests, to save a 4-line accessor.
- **`rows_left`, `Selection.rows` and `keys_hashed`.** The first two are read now
  (`column.rs:588`, `selection.rs:51`). `keys_hashed`'s twin, `group_probes`, went in step 2.
- **The page header copy** reduces copying rather than duplication.
- **reducer-v2's `tests/sim.rs`** keeps its own two frame walks while that file has uncommitted
  edits in the reducer-v2 checkout.

At `075d77f`, all of these pass:
- the Rust suite (815 tests, one fewer: `CopyStats`' own);
- the TypeScript suite: 157 pass, 1 skipped;
- clippy, with no new findings;
- `RUNS=3 npm run bench:native`: 33 of 33 matched, 471 ms in all against 482 ms at the merge;
- `npm run clickbench:local`: 52 queries ran, none failed, and 3 are unsupported;
- in Parquet mode, 51 exported, and only Q0 and Q6 fail, as before.

**Step 6 follow-up** (the commit with this note, −339) deleted `int_plan` and `int_fold`, the
keyless integer fold beside `agg::update`, with `Combiner::merge_group` and `count_inputs`: 695
lines with their tests. Two changes to `agg::update` let it do the fold's work as fast:
- a run that needs only its count counts its kept rows without a branch;
- a batch whose kept rows are all one group's, as a keyless batch's are, is found to be one run
  sixteen rows at a time (`sole_run`).

Before, a branch per row searched a keyless batch for its run's end. That search, not a walk of
one-row runs as the note above guessed, is what made Q1 slower. Searching every run's end sixteen
rows at a time made grouped queries slower instead (Q32's updates, 3.5 to 14 ms). So the check is
made once per batch, and it stops at the first sixteen rows that hold a second group.

On the 2M subset, with and without the fold, alternating, 10 runs each:

| Query | With the fold | Without | Update time |
|---|---:|---:|---:|
| Q1 | 4.11–4.25 ms | 4.12–4.19 ms | 1.06–1.09 → 1.04–1.05 ms |
| Q2 | 11 ms | 8.8–9.1 ms | 5.8–5.9 → 4.0 ms |
| Q3 | 7.9 ms | 6.3–6.5 ms | 3.5 → 2.0 ms |
| Q7 | 4.3–4.4 ms | 4.1–4.2 ms | 0.96–0.97 → 0.82–0.83 ms |

Grouped queries are unchanged. In alternating full bench runs against `075d77f`'s `agg.rs`,
Q33's update takes 1.72 ms before and 1.73 ms after, and Q32's 3.7–4.0 ms and 3.8–3.9 ms. The
bench's summed update time is 26.9 ms before and 26.5 ms after.

| Crate | Step 6 | Follow-up |
|---|---:|---:|
| wcol-engine-v2 | 6,404 | 6,144 |
| wcol-reducer-v2 | 5,152 | 5,073 |
| **Total** | **40,258** | **39,919** |

The node Wasm is 983,615 bytes, 366,754 gzipped (1,020,700 / 391,563 with gzip pages). The
coordinator Wasm is 1,650,934 bytes, 624,026 gzipped.

All of these pass:
- the Rust suite (804 tests: the deleted files' 12 went, and one tests runs across the sixteen-row
  chunks);
- the TypeScript suite: 157 pass, 1 skipped;
- clippy, with one finding fewer (engine-v2's eight-argument `update`);
- `RUNS=3 npm run bench:native`: 33 of 33 matched. The machine was busy (load average 3.5 to 6),
  and totals of identical runs differed by up to 15%, so the times above come from alternating
  runs;
- `npm run clickbench:local`: 52 queries ran, none failed, and 3 are unsupported;
- in Parquet mode, 51 exported, and only Q0 and Q6 fail, as before.

## A wrong-result bug found by this audit

A column used only for filtering (`ColumnRole::FilterMask`) with two predicates the scanner fuses
returns too few rows. On `hits_subset_500k.parquet`, v2 host, natively:

| Query | v2 | DuckDB |
|---|---|---|
| `SELECT COUNT(*) FROM hits WHERE RegionID > 100 AND RegionID < 300` | 135,280 | 276,425 |
| `SELECT COUNT(*) FROM hits WHERE ResolutionWidth > 1000 AND ResolutionWidth < 1400` | 34,692 | 134,666 |
| `SELECT SUM(RegionID) FROM hits WHERE RegionID > 100 AND RegionID < 300` | 61,544,163 | 61,544,163 |

The third query is correct because `RegionID` is also an output, so its values are stored.

The column's predicates are held four ways: `Fusion.specs` (the uncompiled specs),
`Scanner.fallback` (compiled, and `wcol_predicate::compile` merges `> 100 AND < 300` into one
range), `ChunkReader.spec` (the *first* spec only) and `ChunkReader.preds` (compiled, merged):

- The page kernel is chosen from `spec`, so a PLAIN page evaluates `> 100` only
  (`wcol-scanner-v2/src/column.rs:586-590, 845-851`).
- Whether values are stored is decided from `preds.len() > 1`, which is false after merging, so
  nothing is stored (`column.rs:963-964`, `state.rs:51-62`). Dictionary ids are not written
  either for a filter-only column (`column.rs:969-973`).
- `apply_fallback` counts `specs` (2), decides the kernel evaluated only one, and runs the merged
  range over the batch's unwritten values or ids (`lib.rs:918-937, 1262-1343`).

ClickBench does not catch it: its two-sided ranges are on columns where every row passes or on
predicates the scanner does not fuse. No test has two specs on one `FilterMask` column.

**Fixed** in the commit after this note: each column now holds one compiled predicate (a
`ColumnPlan`), each page's kernel is chosen from it, and the fallback is deleted. The randomized
test written for the fix found three more ways the selection could be wrong, all fixed with it:
a batch's selection was reset when its first column resumed after waiting for a page; rows a
filter-only string column filtered on PLAIN pages had no offsets, so a packed page after them
read a stale start (a panic); and rows read past a batch lost their filter results in the next.
`rust/wcol-scanner-v2/docs/scanner.md` ("Filters") states the rules.

## Counting

| Crate | Production | Tests |
|---|---:|---:|
| wcol-engine | 30,982 | 5,647 |
| wcol-plan | 11,014 | 4,681 |
| wcol-engine-v2 | 6,769 | 4,808 |
| wcol-reducer-v2 | 5,854 | 5,361 |
| wcol-scanner-v2 | 5,792 | 6,457 |
| wcol-predicate | 1,754 | 486 |
| wcol (bins) | 1,242 | 11,763 |
| wcol-reducer | 808 | 0 |
| **Total** | **64,243** | |

Reclassified as tests because their `mod` is `#[cfg(test)]`: `wcol-engine-v2` `testutil.rs` (273)
and `scan_task/split_combine.rs` (125), `wcol-reducer-v2` `testutil.rs`, `wcol-scanner-v2`
`testing.rs`, `wcol-engine` `ops/query/batch/retain_capacity.rs` (384), `wcol-plan`
`batch_parity/`. Still counted as production but test-only:
`wcol-engine/src/ops/exchange/range_sort_order.rs` (414, a `#[path]` test module).

TypeScript: `src/runtime` about 5.4k lines, `cloudflare/` about 8.0k (with blank lines).

## Legacy engine (`wcol-engine`, 31.0k)

As measured before step 4, which deleted the engine host (see "Progress"). `wcol-engine` is now
11.8k: the Parquet sink, schema, program codec and the other "Shared, stays" items below.

| Bucket | Lines | What |
|---|---:|---|
| Engine host only | ~20.0k | `exec/graph_host` 2.25k, `graph_scheduler` 685, `fetch_stage` 374, `colocated_plan`, `wcs_port`, runtime; the engine Parquet decoder (`formats/parquet` minus schema/sink) 3.8k; `BatchQuery` (`ops/query/batch` minus `BatchFilter`) ~4.2k; PWCL snapshot/merge/finalize ~550; engine spill ~2.1k; PWCL wire (`stream/partials.rs`, `partial_wcs`) 1.2k; engine ops ~1.6k; node-fragment wire and `IngestMemoryProfile` ~610; `page_compact.rs` 506; k-means ~1.2k |
| Shared, stays | ~10.3k | Parquet sink 2.0k; `stream/batch`, `projection`, `stream_wcs`; row egress/ingress; program codec, types, `to_ir`, `scan_v2`; sort rows, top-k, project, range split, hll; `BatchFilter`; `schema.rs` (the planner's footer reader) |

v2 also reaches into engine-host files for a few small items that must move first:
`plan_operator` (`exec/wcol_session.rs`), `shared_spill_budget` (`graph_host/hash.rs:75`), the
`CLAIM_*` constants (`ops/parquet_source.rs`), `text_hash` (`group_table.rs`),
`COMBINER_FLUSH_BYTES` and `ESTIMATED_GROUP_BYTES` (`ops/aggregate`).

**What still needs the engine host under `"host":"v2"`:**

1. **Row-query roots.** v2 plans still emit `OP_COORDINATOR_FRAGMENT`, which runs on `GraphHost`:
   every row query (`query_dispatch.rs:336-346`; ClickBench Q19, Q23–Q26), late reads
   (`late_rows.rs:400`) and range-sort workers for ordered Parquet exports (`builders.rs:607`).
   Port: a finaliser input for row frames that reuses `finalise/tail.rs`, which already sorts,
   limits, projects and writes Parquet. Unblocks the `GraphHost` framework (~4.1k), `SortOp`,
   `LimitOp`.
2. **Footer-only answers (Q0, Q6).** `query_dispatch.rs:229-243` builds an engine `AggregateOp`
   and a PWCL payload that TypeScript renders through `partial_json` (`result.rs:448`). Port: emit
   rows. Unblocks ~1.9k of PWCL, `AggregateOp` and finalize code.
3. **Single-file Parquet concat.** `OP_PAGE_COMPACT` (`parquet_concat.rs:43`) runs
   `page_compact.rs` in `LinearColocatedGraph`. Port: a v2 page-copy driver, or do the concat in
   TypeScript. Unblocks ~525.
4. **CREATE MODEL (k-means).** Requires `OP_NODE_FRAGMENT` (`fragment.rs:269-286`,
   `job_plan.rs:147-160`), so it fails under v2. Port it or drop the feature: ~1.2k Rust, ~650
   TypeScript (`iterative-*`, `kmeans.ts`, `resident-graph.ts`) and the resident-pool protocol.

Then run v2 on Miniflare (it is untested on Workers, `docs/scan-task.md:491`), make it the
default, and delete. `docs/wasm-size.md` measured the Wasm effect: −846 KB (−303 KB gzipped).

## Planner (`wcol-plan`, 11.0k)

- **Nine plan representations:** SQL AST, `QueryPlan`, `WcolLogicalPlan`, `WcolPhysicalPlan`,
  `NodeFragment` (own wire and opcode), task programs (`ScanProgram` re-derived from
  `NodeFragment`, `HashReducerProgram`, `FinaliseProgram`, coordinator steps, page-compact wire),
  `ExecutionPlan`, `JobPlan`, and at run time `LinearColocatedGraph`. Expressions exist three times
  (parser `plan.rs`, `program::types`, `ir`, bridged by `to_ir`) and column descriptors three
  times (`schema::Leaf`, `CatalogColumn`, the scanner's `Column`). After the engine host goes, the
  `NodeFragment` wire, the coordinator opcodes and `LinearColocatedGraph` go, and `ScanProgram`
  can be built directly.
- **One decision, many places:**
  - The host choice is branched on in 11 places (`query_dispatch.rs:286-291`; `builders.rs:64,
    143, 236, 264, 408, 447`; `exchange.rs:145-152`; `config.rs:111-116, 284`;
    `job_plan.rs:670-683`), and TypeScript re-derives it from opcodes (`execution-graph.ts:21-41`).
  - Combine eligibility is decided or recovered five times (`config.rs:278-285`,
    `exchange.rs:145-152`, engine-v2 `scan_program`, `builders.rs:137-170`, `builders.rs:219`).
  - Decode-what-was-just-encoded: `catalog_of` (`builders.rs:119`) and `cap_fragment_fetch`
    (`job_plan.rs:423-448`). (Both gone in step 5: task programs stay typed until the wire.)
- **Read coalescing exists twice:** `physical_plan/fetch.rs` (253, feeds only the engine's
  `FetchStage`) and scanner v2's `fit_reads`.
- **Two sources of truth for the same number:** the port budget (`port-budget.ts` and
  `port_budget.rs`; the planner sizes slots with one, TypeScript opens pools with the other), the
  `STEP_*` bits and 128-port caps (`stream-pool.ts:6-14`, `stream_pool.rs:69-78`), and
  `NODE_REDUCER_MEMORY_BYTES` (`reducer-choice.ts:16`) beside Rust's 16 MiB × 128.
- **Two footer readers:** the engine's `formats/parquet/schema.rs` (377) for the planner, and
  scanner v2's `footer.rs` (344). The scanner's thrift reader (~150 of the 344) is used only by
  tests: production builds its `Footer` from the program. Merging means scanner v2's reader keeping
  statistics, dictionary page sizes and page-index flags, and the planner reading through it.
  It saves 150–250 lines; the gain is one set of footer rules.

## Scan path (scanner v2, `ParquetScanV2`, `ScanTask`)

**The hypothesis is half right.**

- **Right:** the scan task holds derivable copies.
  - `Combines.holding` always equals `items[active].resuming()` (`task.rs:538-546`).
  - The Combiner's `forwarding` equals `table.is_none()`.
  - `keys_hashed` always equals `group_probes`.
  - `Selection.rows` is never read.
  - The selection mask is copied per computation (`Keyed.kept`) and once more for the rows path.
- **Wrong:** "Drain" is not a phase after "Consume". A forwarding combiner drains *while* the
  batch is still lent (`Combiner::needs_rows`), so Consume and Drain alternate per segment, across
  several computations, on one lent batch. The combiner already owns its partition cursor; the
  scan task holds none, only `CombineOutput.ending` for End frames. A truer model is
  `Lent { active, row } | Draining { needs_batch } | Ending { port } | Done`, with `(active, row)`
  held once in `Combines`, which removes `holding` and each item's `resume`.
- **Wrong:** the scanner's state is mostly real. Bytes arrive in arbitrary pieces, so each column
  needs a resumable page phase. Columns of one batch can end at different rows (a string batch is
  cut short), so per-column rows and `keep_from` are needed. Pinned pages, the read window and the
  row-group queue are needed too. In `ParquetScanV2`, partially filled reads and claims are real
  I/O state.

**Repeated per-value decisions** that preparation could make once:

- `keep_decoded_values` reads an environment variable on every page read (`state.rs:46-66`).
- `with_fusion` re-clones specs and compiled predicates (including hash sets and LIKE matchers)
  every row group (`column.rs:576-596`), and `fill_dict_accept` clones them again per dictionary.
- `entry_pass` matches (predicate, type) for every dictionary entry (`column.rs:1206-1272`),
  although `wcol_predicate::evaluate_dictionary` already picks a typed loop once.
- Combine key building matches the column type per kept row × key part (`combine.rs:1103, 1128,
  1435-1466`), then `put_key` re-matches each part.

**Copies:**

- Each page header copies up to 64 KiB into the header buffer, even when a 70-byte header lies
  whole in the input (`column.rs:742-746`, `HEADER_BYTES` at `lib.rs:470`). Parsing in place, and
  copying only a header split across reads, would avoid it.
- Whole reads are copied from the host into the scanner's read buffer (`source.rs:396`), which is
  phase 6 step 7.

**Deletable, about 450 lines:**

- The scanner fallback (~150, the bug fix).
- Environment switches in production (~60): `WCOL_SCAN_KEEP_FILTER_VALUES`,
  `WCOL_SCAN_FUSION_WORDS`, `WCOL_SCAN_FUSION` with its unfused `filter()` path, and
  `WCOL_COMBINE_MODE`.
- Dead code (~70): unreachable `Materialize` arms (`dispatch.rs:86-91, 153-158`), bench-only
  predicates (`predicate.rs:18-72`), `ParquetScanV2::selection` and `host_reads_pending`,
  `rows_left`, `Selection.rows`.
- The bench driver `take_keyless_offset_sums` with `CombineOutput::take` (~55).
- Duplicate counters (~70): `CopyStats` (every field restates another counter),
  `PipelineStats.page_arena_peak` (duplicates `scan_memory.page_peak`), the scanner's own
  `clock.rs` beside `timings.rs`, and one of `keys_hashed`/`group_probes`.
- A second decode path, `consume_plain_*`/`consume_dict` (`page.rs:398-631`) beside
  `read`/`decode` (~150 net if merged; this one is a merge, not a deletion).
- (Step 6 merged the page side, held the counters once and derived the scan task's copies; see
  "Progress".)

## Combiner and reducer

| Step | Scan side | Reducer | Verdict |
|---|---|---|---|
| Key preparation | `Keyed` + `DictCache` from raw columns | keys arrive canonical | different; key format shared |
| Hash | `table::hash_key` | same | shared |
| Find-or-insert | `table::group` via `Combiner::group_ids` | `apply_hashed` | shared core, two wrappers |
| State layout | `agg::spans`/`words` | same | shared |
| Update / merge | `agg::update` | `agg::merge_row` | different by design |
| Partition | `sort_by_partition`, `partition_of` | — | combiner only |
| Drain | encodes from the table into the host's slot | `take_resident` → `hold` → `stage` → `encode_output` → host copy | one concept, two implementations |
| Spill | — (flushes) | `spill.rs`, `run.rs` | reducer only |
| Frame fit | `frame_len` | `frame::stage`, `project_frames` | three loops |
| Encode / decode | `frame::encode` | same, `open`, `decode_rows` | shared |

**The overlap is smaller than hoped, because it is already shared.** Deduplicating what remains
saves 150–250 lines:

- one frame-fit loop instead of three (~40);
- one public WCS1 header parser instead of two hand-written ones (`finalise/task.rs:186-199`,
  `reducer_v2/frames.rs:350-360`) (~20);
- `key_len` shared by `put_key` and `Keyed` (~45);
- the frame statistics code once (~20);
- `group` and `apply_hashed` through one find-or-insert (~20);
- three raw-value-to-state paths beside `agg::update`: `encode_one`, `int_fold`, `int_plan`.

(Step 6 did all but the last: one frame splitter and fit loop, `schema::key_len`, one
`FrameStats`, and `table::group` for both. Its follow-up deleted `int_fold` and `int_plan`;
`encode_one` is the forwarding path's encoder. See "Progress".)

The structural win is the drain. A reducer that never spilled copies each group three times before
the host copies it (`spill.rs:394-405`, `frame.rs:145-170`, `frame.rs:197`); the combiner copies
once. Giving the reducer the combiner's table drain removes those copies. Its risks: the
copy-the-row fast path for new groups (`push_new_row`, `table.rs:569`) and the undo when a sketch
merge does not fit (`forget_last`, `table.rs:336`). Benchmark it before committing to it.

**Test and bench code in production files, about 1.1k lines:**

- `wcol-reducer-v2/src/upsert_bench.rs` (624, a `pub mod` used only by `examples/upsert.rs`),
  plus the table code only it uses: `upsert_wave`, `upsert_pipeline`, `ProbeScratch`,
  `prepare_home`, `find_n` (~130), and their tests.
- `wcol-engine-v2/src/reducer_v2/frames.rs` `frames_of`/`snapshot_of` and helpers (~220), used
  only by tests and `examples/bench.rs` (the doc already says they go at cut-over).
- The test-only `Combiner` API: `add`, `partition`, `next_frame` and the fallback `frame` buffer.
  Production always lends a slot, yet `bytes_for` budgets that buffer (up to 64 KiB per
  combiner).
- Stale docs:
  - `v2-host.md:421-437` and `docs/scan-task.md:91-95, 429` describe `Combiner::add` and
    `frame::stage` as the combiner's path. Production uses `group_ids` + `update` and its own fit.

## Dead today

| What | Lines |
|---|---:|
| `wcol-plan` `bind.rs` and the `wcol_columns_for_sql` export (no caller in TypeScript; retires ~1.6k of `batch_parity` tests) | 221 |
| general `plan_page_compaction` and the `page_compact_plan` bin (production never calls it) | ~420 |
| `job.rs` `AttemptLog`, `distributed.rs` `verify_*` helpers (tests only) | ~180 |
| `logical_wire.rs` (tests only) | 163 |
| `upsert_bench.rs` and the table code only it uses | ~750 |
| `frames_of`/`snapshot_of` | ~220 |
| scanner thrift footer reader (tests only) | ~150 |
| stream-pool echo driver, `OP_WCS_PARTIAL_REDUCE` (tests only) | ~130 |
| scan path: env switches, dead arms, bench helpers, duplicate counters | ~250 |
| `query_bench` bin (engine host only; `native_bench` covers v2) | 420 |
| **About** | **3,000** |

Test helpers can move behind `#[cfg(test)]` or a feature instead of being deleted outright, where
tests still need them.

## Suggested order

1. **Fix the fused-predicate bug by deleting the fallback** and holding one compiled predicate per
   column, with a test that has two specs on one filter-only column, PLAIN and dictionary.
2. **Delete what is dead today** (~3k). Each item is independent and needs no design.
3. **Remove the engine host** (~20k Rust, ~1k TypeScript, −846 KB Wasm): port the row-query root
   to the finaliser, emit footer-only answers as rows, move concat, decide CREATE MODEL; validate
   v2 on Miniflare; flip the default; delete. This is phase 6 step 8, widened to the features that
   still route through `GraphHost`.
4. **Then simplify what is left:** the scan task's state to one `(active, row)`, the reducer's
   drain onto the combiner's, one frame-fit loop, and planner representations collapsed once
   `NodeFragment` has no consumer.
