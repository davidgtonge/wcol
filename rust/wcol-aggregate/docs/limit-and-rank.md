# LIMIT, OFFSET and ranking: design

Status: approved, with the four decisions below. Built in two stages: first the labels (stage 1),
then the top-k cut (stage 2). Decisions 1 and 4 were revised on 2026-12-10, when a LIMIT gained
its tiebreak: ties at the cut now go in the query's order, and pass A holds keys
([Revision: ties in the query's order](#revision-ties-in-the-querys-order)). Decision 4 was
revised again on 2026-12-11: a spilled rank holds its kept groups' records, so its runs are read
once.

Superseded in part 2026-12-13: partitioned spill has no merge, no final runs and no run records
([partitioned spill](partitioned-spill.md)). A spilled reducer rebuilds each partition into its
table and ranks it as it ranks resident groups (`rank::cut_table`). Rounds over an arena of
records remain only for a COUNT(DISTINCT)'s groups, folded one at a time by a pass over the
pair table (`rank::offer`, `spill::end_pass`). Where what follows says "the final merge", "the
runs" or "run records", it is the record of the design before.

Superseded again 2026-12-21: a COUNT(DISTINCT)'s pairs fold into their groups in the table
([count-distinct](count-distinct.md), decision 4), which `rank::cut_table` cuts as any table's
groups. No rounds and no arena of records remain, and the rank holds `keep` counts alone.

Extended 2026-12-18: a LIMIT with no ORDER BY cuts too ([any groups](#any-groups-under-an-unordered-limit)).
Extended 2026-12-19: a LIMIT ordered by group keys alone cuts to the least groups by them
([the least groups](#the-least-groups-under-a-limit-by-key)).

## Why

v2 rejects every partial whose header has a limit, an offset or flag bit 1. Every grouped
ClickBench query with ORDER BY sets them (19 of the 19 supported grouped queries), so today
v2 cannot reduce any of them. 13 of those also ask the reducer to keep only the top groups.

## What the engine does

Checked in `wcol-engine` and `wcol-plan`:

- **Producers only label their partials.** A producer's header copies the coordinator's
  `LIMIT` (limit and offset) and sets bit 1 when the coordinator sorts a grouped query, whatever
  the sort keys. In a multi-node plan producers never truncate.
- **The engine's reducer ignores those labels.** `consume_partial` checks aggregates and key
  count only (`ops/query/batch/consume.rs:204`).
- **The reducer's program decides.** `HashReducerSpec` carries `skip`, `fetch` and `rank` (the
  aggregate whose count ranks). The planner sets `rank` only for `ORDER BY count DESC LIMIT n`
  on one COUNT. The reducer stamps its output header `limit = fetch` (or `u32::MAX`),
  `offset = skip`, bit 1 = `rank.is_some()` (`exec/graph_host/hash.rs:122`).
- **With a rank and a limit, it keeps the top `offset + limit` groups**: highest count first, then
  the smaller key (NULL first, integers signed, floats by bits, strings by bytes). It keeps
  everything when the limit is unset, when `offset + limit` is 0, or when it covers every group
  (`ops/query/batch/finish.rs:88`). It never drops the offset rows: the finalizer does.
- **The finalizer re-sorts and limits.** It needs every reducer's header identical, but not the
  rows ordered or cut: the reducer's cut only reduces volume, and is exact because each group
  lives on one reducer partition.

## The change

1. **Inputs**: accept any limit, offset and bit 1 as opaque labels, as the engine does. Unknown
   flag bits are still rejected.
2. **Config** gains the reducer spec's `skip`, `fetch` and `rank`. The output header is stamped
   from them exactly as the engine stamps it, including the empty partial `close` sends.
3. **Ranking**: when `rank` and `fetch` are set, `keep = offset + limit` (only for a limit
   below `u32::MAX`; the header's label clamps each to `u32`) and `keep > 0`, output only
   the top `keep` groups by (count of the ranked aggregate, highest first; then canonical key,
   smallest first).

### Bounded top-k in two passes

The top groups are known only once every group is complete, and keys can be up to 64 KiB, so
holding `keep` candidate keys has no useful bound. Counts are 8 bytes, so v2 keeps only those:

- **Pass A** sees every complete group's count once and keeps the `keep` highest in a min-heap.
  If fewer than `keep` groups exist, nothing is cut. Otherwise the heap's minimum is the
  threshold `T`, and `above` is how many kept counts exceed it.
- **Pass B** sees the same groups in canonical key order and emits a group when its count is
  above `T`, or equal to `T` while fewer than `keep - above` ties have been emitted. Ties are
  therefore cut by canonical key order, with no keys held.

Both passes are one pure kernel (`rank.rs`): `observe(count)`, `cut() -> Cut`,
`admit(&mut Cut, count) -> bool`. Its only buffer is `keep` counts, sized by `bytes_for`.
`Cut::All` means nothing is cut: no more groups than `keep`.

Where the two passes come from:

- **Spilled**: the final merge already streams complete groups in canonical order. Pass A is that
  merge with a sink that only observes counts. Pass B merges the same runs again into frames,
  admitting groups through the cut. The runs are discarded after pass B, as now. The cost is
  reading the final runs twice.
- **Resident** (no runs): pass A scans the table. Pass B selects, among the groups tied at the
  threshold only, the last tie kept in key order, then compacts the table (`table::retain`) to
  the groups above the threshold and the ties up to that key. The table is never sorted, and
  emitting is unchanged.

## Revision: ties in the query's order

A LIMIT now orders the rows tied on its ORDER BY keys by every result column in select order,
ascending, NULLs last (`sql_parser::break_ties_at_limit`), as DuckDB does with those keys
spelled out. The finalizer sorts by them, so a reducer that cut its ties by canonical bytes
could drop a group the query outputs: canonical bytes put negative integers after positive
ones, shorter strings first, and a NULL in the first key part before a NULL in the second.

- **`Limit::ties`** names the key parts that order a count's ties, in the tiebreak's order. The
  planner ranks only when the keys after the count are group keys, ascending, NULLs last, until
  every group key is ordered (`rank_count_aggregate`). `rank::Ties` compares those parts as the
  finalizer does (integers signed, floats in DuckDB's order, strings by bytes, NULLs last), then
  the canonical bytes.
- **Resident**, nothing changes but the comparator: `cut_table` already chose its ties with a
  bounded heap of table ids.
- **Spilled**, the final pass keeps the `keep` first groups by (count, ties) in a bounded
  max-heap whose run records live in an arena of `keep` records with keys of planned length
  (64 bytes a string part) plus two with longest keys. Once every group has passed, the kept
  records are output as they are. Keys longer than planned leave room for fewer: a round then
  keeps the first groups that fit, outputs them, and another goes again from the last of them,
  until `keep` are output. A round's room holds a longest record, so each round keeps at least
  one group. With keys of planned length the runs are read once, as without a rank (revised
  2026-12-11; until then a second pass re-read them to output the groups up to the cut).
- **Memory**: the rank holds `keep × (8 + 24)` bytes of counts and heap entries and the arena,
  whose records also hold each kept group's row and sketches;
  `Reducer::rank_bytes` gives it, `bytes_for` and the floor count it, and the planner drops the
  rank past 1 MiB, as decision 3 says. A LIMIT 10 by a string key holds about 130 KiB (two
  longest keys); ClickBench's largest ranks, Q38 (URL, OFFSET 1000) and Q41 (two integers,
  OFFSET 10000), 252 and 681 KB (236 and 521 KB when they held only keys), so every ranked
  ClickBench query still ranks.

## Decisions (approved)

1. **Ties at the cutoff are broken by canonical key bytes, not the engine's key order.**
   *Revised: they go in the query's order (above).*
   Matching the engine's order would mean holding candidate keys (unbounded) or changing the
   canonical key format. The difference shows only when groups tie on count exactly at the
   cutoff. SQL leaves that choice open, and the engine's own final order among ties depends on
   which partition's rows arrive first. The differential tests apply the same cut to the oracle.
2. **Opaque input labels**, as the engine treats them, rather than requiring every frame of a job
   to carry the same label. The reducer spec has no way to know the producers' label (it
   reflects whether the coordinator sorts, which the reducer is not told).
3. **A large `keep` is a config error.** `bytes_for` counts `keep × 8` bytes; past the memory
   budget, `new` fails with `TooLarge`, and the planner omits the rank instead. The alternative,
   v2 silently skipping the cut, would be a fallback.
4. **Two passes over the final runs**, rather than holding candidate keys. It costs one extra
   read of the final runs, only when a ranked query spills. *Revised: pass A holds `keep`
   candidate keys of planned length, and takes more rounds only for longer keys (above).
   Revised again (2026-12-11): it holds their whole records, and there is no second pass.
   Q32 spilled 8.4 GB of runs on full hits and read them twice.*

## Stages

1. **Labels.** Inputs accept the labels; `Config` takes the spec's `skip`, `fetch` and `rank`;
   every output partial is stamped as the engine stamps it. Results are already correct without
   the cut, because the finalizer sorts and limits: ranked queries just send it more groups.
2. **The cut.** `rank.rs` and the two passes, measured against stage 1. Built. The benchmark's
   ranked shapes (`bench -- 1 ranked`, on battery) agree with the engine's hash reducer modulo
   ties. Resident, the cut is faster than none (34 against 47 ms: 10 groups encoded instead of
   100,000). Spilled, pass A re-reads the final runs (124 reads against 62) for about 7% more
   time with in-memory runs; the output drops from 2 MiB to 10 groups.

## Tests

- The differential simulation gains ranked configs: the oracle merges with the engine, then
  cuts by (count desc, canonical key asc) in test code. Cases: resident and spilled, OFFSET,
  `keep` of 0, `keep` at least the group count, a limit unset with a rank set (header only), many
  groups tying at the cutoff, and string keys.
- Output headers match the engine's stamping in every case, including the empty partial.
- Inputs carrying limits, offsets and bit 1 are accepted; unknown flag bits are not.
- The rank kernel alone: threshold and ties against a sort-based reference over random counts.
- The benchmark gains ranked shapes, compared with the engine's hash reducer modulo ties.

## Any groups under an unordered LIMIT

`Limit::cut` is `None`, `Any`, `Least` or `Rank(aggregate)`. A query with a LIMIT and no ORDER
BY may return any `skip + fetch` groups. A reducer whose groups are whole outputs
the first `skip + fetch` it reaches and no more (`spill::cut_groups`): `Common::owed` counts
down across partitions, and once it is 0 the reducer closes, leaving its other spilled partitions
unread. Without it, Q17 sent the finaliser every group: 1.48 GB on full hits, which it spilled
again. `Any` is refused for pairs, which fold only as they are output, and for an ungrouped
query; the planner gives it only to a reducer of whole groups with nothing after the final
aggregate that orders or drops them.

## The least groups under a LIMIT by key

`Cut::Least` keeps the first `skip + fetch` groups in the tie order alone, which the planner
sets to the ORDER BY's group keys, each ascending with NULLs last: a rank whose every count is
equal. `rank::cut_table` then takes its equal-counts pass, one heap of `keep` table ids in tie
order, and a reducer that spilled cuts each partition so, as a rank does. It holds what a rank
holds and is planned under the same budget (`rank_bytes`). Like `Any`, it is refused for pairs
and for an ungrouped query; the planner gives it only to a reducer of whole groups when nothing
after the final aggregate drops them but a count's or a sum's HAVING, which the reducer runs
first.

The planner orders an unordered LIMIT of at most 1024 groups whose first key is an integer by
its group keys, and its scans then drop rows past the least first keys (ClickBench's Q17).
Without this cut every reducer sent the finaliser every group it held.

## Not in scope

COUNT(DISTINCT) ranking (the engine's `FoldedTopCounts`), which needed COUNT(DISTINCT) first. It
is now built with it: see [count-distinct.md](count-distinct.md).
