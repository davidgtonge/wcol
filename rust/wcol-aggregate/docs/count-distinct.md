# COUNT(DISTINCT): design

Status: approved. All four stages are built and signed off: ranking came with the fold, as the rank passes take folded groups. Stage 4's results are under [Miniflare results](#miniflare-results). Approx distinct is not part of this design (see [Not in scope](#not-in-scope)).

Superseded in part 2026-12-13: partitioned spill has no merge pass and no intermediate runs
([partitioned spill](partitioned-spill.md)). A spilled reducer rebuilds each partition's pairs
into its table, and they take the resident path: sorted by `sort_groups`, folded, and when
ranked offered to a round (`rank::offer`). Where what follows says "the final merge pass",
"the final runs" or `Sink::Run`, it is the record of the design before.

Superseded in part 2026-12-21: pairs fold in the table, in place, by hash, not sorted
(decision 4). Where what follows says `sort_pairs`, `fold_run`, a pass's `Source` or `Sink`, or
a rank's rounds over folded pairs (`rank::offer`), it is the record of the design before.

Superseded in part 2026-12-18: a pair counts once in each COUNT(DISTINCT) of its group when its
value is present, whatever its count. The count is never read, so a scan's combiner whose every
aggregate is a COUNT(DISTINCT) updates no state, and sends its pairs' counts empty; the fold of
those pairs counts the run's present values. Where what follows says a pair counts when "the
count is above 0", it is the record of the design before.

## Why

11 ClickBench queries still run on the engine's reducer, because v2 cannot reduce
COUNT(DISTINCT) or approx distinct. These 8 use COUNT(DISTINCT):

| Query | Shape | Exchange partitions on |
| --- | --- | --- |
| Q4 | `COUNT(DISTINCT UserID)` | the value |
| Q5, S2 | `COUNT(DISTINCT SearchPhrase)`, `COUNT(DISTINCT URL)` | the value's 64-bit hash |
| Q8, Q10, Q11 | `GROUP BY` a few keys, `COUNT(DISTINCT UserID) AS u ORDER BY u DESC LIMIT 10` | (group, value) |
| Q9 | Q8 with `SUM`, `COUNT(*)`, `AVG` beside the distinct | (group, value) |
| Q13 | `GROUP BY SearchPhrase, COUNT(DISTINCT UserID) AS u ORDER BY u DESC LIMIT 10` | the group alone, ranked |

The other three (A2 to A4) use approx distinct.

## What arrives

Checked in `wcol-engine` and `wcol-plan`:

- **A distinct partial is keyed by (group parts, value).** The counted column is a hidden last
  key part: each row of a partial is one (group, value) pair. The header's key count includes
  it, and its float and string bits describe it. The grouped flag says whether there are group
  parts: Q4's partials have one key part and are ungrouped.
- **The distinct aggregate (wire kind 7) is a count nothing reads.** A pair counts once when
  its value is present, so a combiner of COUNT(DISTINCT)s alone leaves it 0. The pair's other
  aggregates are ordinary partial stats. Every kind 7 aggregate counts the same column
  (`distinct_column`).
- **A global distinct of a text column hashes it.** When there are no group parts, every
  aggregate is COUNT(DISTINCT) and the column is text, the scan's partial keys the 64-bit hash
  as an integer (`text_distinct` in `ops/query/batch/mod.rs`). So Q5 and S2 arrive with integer
  keys.
- **The scans combine** whenever v2 reduces (option b in `hosting.md`), so v2 only receives
  partials. The combiners route pair partials by the exchange's keys: each scan's `Combine`
  carries its `Route`, the whole pair or its group, which the planner sets from them.

## What the engine does

- **It folds pairs into groups once, at output** (`distinct_counts_snapshot`,
  `finalize_groups`). For each group, the distinct count is the number of its pairs whose
  value is not NULL and whose count is above 0. The group's other aggregates merge across its
  pairs. The output partial drops the value: one key part fewer, and kind 7 becomes COUNT
  (kind 1). Its header has no limit, offset 0 and bit 1 as the reducer's.
- **The fold is exact for each reducer's own pairs.** The exchange sends every pair to one
  reducer, so a reducer never counts a value another reducer also counts for that group. When
  the exchange partitioned on (group, value), a group's values are spread across reducers, and
  the finalizer sums their counts.
- **It ranks folded counts only when the exchange partitioned on the group alone**
  (`DistinctFold::Rank`). Only then is each group complete on one reducer. The planner sets
  the rank only in that case (Q13): partitioning on the group alone is chosen when the groups
  are many (`GROUP_ONLY_DISTINCT_MIN_GROUPS`), so the work still spreads.
- A spilled engine reducer folds merged chunks and must carry a group open across chunks
  (`FoldedTopCounts`), and coalesces folded counts into chunks of 4096 groups.

## The change

v2 reduces (group, value) pairs exactly as it reduces groups today, with a wider key. When it
writes its output, it turns each run of adjacent pairs of one group into that group. Nothing
here is a new mechanism: the change reuses the canonical key, `merge_row`, the spill sort and
the final sinks.

1. **The schema says which kind of key it has**, as a type: `Keys::Groups(layout)`, or
   `Keys::Pairs { value, output }`, the value's layout and the schema of the groups the pairs
   fold into. `Schema::new` decides it once, from the
   specs: a kind 7 aggregate means the last key part is the counted value, as the wire format
   says. Every kind 7 spec must count that part. The state for kind 7 is `Agg::Count`.
   `grouped()` is whether `group` has parts, so Q4's ungrouped header checks out.
   `Schema::output()` is the output schema: the group parts, with kind 7 as kind 1.
2. **A pair's key is two canonical keys, one after the other**: the group's, then the value's
   as a one-part key. Both are written by today's code. A canonical key is self-delimiting, so
   byte order keeps every pair of a group together, and the group's key is a prefix of each.
   An ungrouped pair's key is exactly today's one-part key; a grouped pair's costs a 4-byte
   mask more than one more part would. Schemas without a distinct are unchanged.
3. **One fold, in two steps**: `contribute` in `fold.rs` (pure), and the hold in `spill.rs`:
   - `contribution(specs, pair row, value is NULL)`: the pair's row, with each distinct count
     set to 1 when the value is present, else 0.
   - Adjacent contributions with the same group key merge with `merge_row`, which already sums
     counts and merges the rest. This holds one group (its key and row) in buffers `new`
     allocates, so `step` still does not allocate. When every aggregate is a distinct count
     (`counts_only`), the fold counts the run's present values instead, reading no state.
4. **One output path for pairs.** Complete pairs come from the table, resident or a partition
   rebuilt from its spill, each group's adjacent, walked in `ws.order` as `sort_pairs` sorts it
   by the groups' hashes. Each step
   `fold_run` folds the run of one group's pairs and feeds the existing `Sink::Counts` and
   `Sink::Frames`.
   A group is finished when a pair of another group arrives, or the pairs end, so a group never
   spans two frames and nothing needs coalescing. Intermediate passes (`Sink::Run`) write pairs
   unfolded. Resident groups take the same final pass over the table, in table order, cut
   first by `rank::cut_table` when ranked: `spill::output_table` matches on the schema's keys
   to choose.
5. **Ranking** (Q13) reuses the rank: over the final runs it offers folded groups and outputs
   the records it keeps; over `ws.order`, `rank::cut_table` cuts them first. The rank aggregate is checked against
   the output schema. Ties at the cutoff are cut by the group's canonical key, as for every
   ranked query.
6. **The output header** is the engine's folded partial: the output schema, no limit, offset 0
   and bit 1 as now. With no input, the output is what the engine sends for none.
7. **The engine's host** builds the schema from the reducer program: the group parts, then the
   distinct column, typed by the rule the scans use. That rule (hash a global text distinct)
   moves into one function that `BatchQuery` and the v2 config both call.
8. **The planner** lets v2 reduce COUNT(DISTINCT): `hash_reducer_for` accepts it, and
   `hash_scan_combines` forces the combiners for it as for the rest. It already sets a rank on a
   distinct only when the exchange partitioned on the group alone; a planner test pins that,
   because v2 cannot check it from its inputs.

### Per module

- `pwcl.rs`: `Keys`, `grouped()`, `output()`, `pair_value_at()`; building a pair's key from a
  frame's columns, a segment (canonical key) at a time; `null_key` for an ungrouped aggregate
  over no rows, whose pair has a NULL value.
- `key.rs`: `Layout::len_of`, the length of a canonical key read from its bytes, which is where
  a pair's value starts.
- `fold.rs` (new): `contribute`.
- `lib.rs`, `spill.rs`: a pass's `Source` (the table sorted, or a rank's kept groups); the fold
  of a run of pairs into the sinks, `fold_run`; the folded group's buffers in `Workspace` and
  `bytes_for`.
- `rank.rs`: unchanged; it sees folded counts.
- `wcol-engine`: `exec/reducer_v2` (the schema) and `ops/query/batch` (the shared text rule).
- `wcol-plan`: `hash_reducer_for`, `hash_scan_combines`, and the ClickBench lists.

## Decisions to approve

1. **A pair's key is the group's canonical key followed by the value's**, rather than the
   value as one more part inside today's layout. Inside it, a numeric value would sort before
   string group parts and its NULL bit would sit in the group's mask, so a group's pairs would
   not be adjacent. Concatenating reuses the key code as it is, and costs 4 bytes per grouped
   pair (none for Q4, Q5 and S2).
2. **`Keys` is an explicit type, derived once from the specs.** The wire format already marks
   a distinct with kind 7; a separate schema field could disagree with it, and checking kind 7
   all over the reducer would hide the split.
3. **The fold is a contribution and `merge_row`**, not a second set of merge rules. It folds
   only at the final output: before the last pass, a pair can still be in two runs, and its two
   contributions would count its value twice.
4. **Pairs fold in the table, in place, by their groups' hashes** (replaced 2026-12-21; it
   was: resident pairs are sorted, and go through the spilled path's sinks). A table of whole
   pairs, resident or a partition rebuilt, re-indexes its pairs by group part
   (`table::group_pairs`), which names each pair's group; the pairs' contributions merge into
   each group's first pair's row (`table::fold_pairs`), and its key becomes its group part,
   as the output stores it. The table then holds its groups, and they go out as any table's
   groups do: HAVING, the owed cut and `rank::cut_table`, then frames read where they lie. A
   pair spilled into two runs still counts once: the fold happens only once a partition's
   rebuild has met every copy of a key, as before. One group's pairs split by key over several
   partitions (`Fold::Continues`) fold into `ws.folded` and go back into the table at the last.

   What this needs is known before folding: a count or sum column as wide as all its pairs'
   values add up to, a COUNT(DISTINCT)'s count as wide as the pairs, and arena room for the
   held states the merges copy (`table::fold_widen`, `table::fold_room`). The reducer asks the
   host for them as a merge that stops would, and spills when refused, so no memory goes
   unbudgeted. The sort, the record arena of a rank's rounds over folded pairs, and the rounds
   go, about 260 production lines fewer net. A rank's bytes are now `keep` counts.

   Why: the sort was most of the fold. On full hits at 6 GiB and 6 threads, medians of 3 runs
   interleaved with main on one shared Mac, finalize ms main → this: Q13 1687 → 536, Q9
   422 → 232, Q8 333 → 260, Q10 38 → 20, Q11 38 → 19; Q4 and Q5, one group each, 60 → 52 and
   17 → 18. Q13's wall 689 → 494 ms and CPU 4101 → 2898 ms (−29%).
   Answers byte-identical, no spill, peaks unchanged or lower. At 256 MiB and 1 thread,
   spilling: Q13 finalize 1234 → 715 ms, CPU 5905 → 5229 ms; Q8 and Q9 spill 2% more bytes
   (395 → 403 MiB, 601 → 612 MiB; not traced); answers byte-identical.
5. **Approx distinct gets its own design.** Its sketch is up to 16 KiB per group and varies in
   size, and v2's rows are a fixed number of words. Once this design is done, A2 to A4 are the
   only ClickBench queries left on the engine's reducer.

### Duplication this leaves

- **v2 and the engine both implement the fold's rule**: v2's `contribution`, and the engine's
  `finalize_groups`, which the finalizer also uses. v2 is a separate crate with no allocation in
  `step`, so it cannot call the engine's version. The simulation and the pool tests check one
  against the other.
- **The engine's distinct reducer path** (`DistinctFold`, `FoldedTopCounts`, the
  4096-group coalescing) stays while the `reducer` hint can still pick the engine. It can be
  removed once approx distinct is in v2 and v2 is the only hash reducer.

## Stages

1. **The fold.** `Keys`, pair keys, the fold, its two sources, the folded output header,
   unranked. Tested in the simulation.
2. **Ranking** folded counts, for Q13. Built with stage 1: the simulation ranks every grouped
   shape, resident and spilled.
3. **Hosting.** The engine's config, the shared text rule (`hashes_text_distinct`), pool tests
   against the engine's reducer. Built. The planner's only test of v2 is that its config
   accepts the program, so Q5 and S2, whose scans already combine, moved to v2 here.
4. **Planner and Miniflare.** The scans combine for COUNT(DISTINCT), so v2 takes the other six
   (Q4, Q8 to Q11, Q13); the 500k sample, resident and spilled.

## Tests

- **Keys**: for random pairs, including NULL groups, NULL values and string parts, sorting the
  pair keys keeps each group's pairs contiguous, and a pair's key begins with its group's
  canonical key.
- **The fold alone**: NULL values, pairs with count 0, a pair that two runs both hold, and
  other aggregates merged, against the engine's rule written out in test code.
- **The simulation** gains distinct schemas: the oracle merges pairs as now, then folds them in
  test code. Cases: ungrouped (Q4) and grouped, string and numeric groups and values, Q9's
  mixed aggregates, resident and spilled with several passes and a small `fan_in`, ranked with
  ties at the cutoff (Q13), and no input.
- **Pool tests in `wcol-engine`**: v2 and the engine's reducer on the same distinct partials,
  including the hashed text distinct, give the same groups after `finalize_groups`.
- **Planner**: the ClickBench lists move Q4, Q5, Q8 to Q11, Q13 and S2 to v2, leaving A2 to A4
  on the engine.
- **Miniflare**: the 8 queries on the 500k sample match the cached DuckDB answers, resident and
  at a small spill target.

## Miniflare results

Every planner-supported ClickBench query on the 500k sample, `CLICKBENCH_REDUCER=v2`, 2 scans
and 2 reducers, resident and at the smallest spill target (64 KiB). The 8 COUNT(DISTINCT)
queries all run on v2 and match DuckDB; so does every other query that matched before (Q18,
Q35, Q42 are unsupported by the planner and S10's answer is too large to print, as before).

| Query | Resident ms | Spilled ms | Spill runs | Peak Wasm MiB |
| --- | --- | --- | --- | --- |
| Q4 | 145 | 189 | 26 | 11 |
| Q5 | 100 | 125 | 13 | 11 |
| Q8 | 121 | 218 | 37 | 11 |
| Q9 | 240 | 436 | 70 | 11 |
| Q10 | 74 | 273 | 136 | 11 |
| Q11 | 75 | 249 | 116 | 11 |
| Q13 | 160 | 7094 | 4499 | 11 |
| S2 | 274 | 423 | 56 | 11 |

The laptop was in Low Power Mode, which roughly halves speed, so the times are not comparable
with earlier runs: at the same target, Q12 and Q33 wrote the same runs as before and took
about 1.8 times as long, nearly all of it Miniflare's local R2. Q13 spills the most: each of
its pairs carries a search phrase, so a 64 KiB table holds few of them.

The native benchmark (`examples/bench.rs`, scale 4, about 1M pairs) against the engine's
reducer on the same partials:

| Shape | Engine ms | v2 ms |
| --- | --- | --- |
| Q4, resident | 98 | 63 |
| Q4, 25% resident | 567 | 120 |
| Q8, resident | 276 | 65 |
| Q8, 25% resident | 631 | 119 |
| Q9, 25% resident | 913 | 160 |
| Q13 ranked, resident | 476 | 121 |
| Q13 ranked, 25% resident | 686 | 206 |

## Not in scope

- **Approx distinct** (A2 to A4): decision 5.
- **COUNT(DISTINCT) on more than one column**: one schema's are of one column. A query's of
  several are a scan computation and a reducer each (`scan_computations` in `wcol-exec`),
  padded to one schema for the finaliser ([`Emit`](../src/lib.rs)) (2026-12-21).
- **Ranking under (group, value) partitioning**: the finalizer ranks those, as with the engine.
