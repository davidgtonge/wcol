# Partitioned spill

Status: built 2026-12-13 (round six, step 2 of the CTO's order). It replaces sorted runs and
their multiway merge. `src/spill.rs` holds the mechanism and its module docs; this records the
decisions, the invariants the tests hold, and what is left.

## What a spill is

- A spill writes the table's groups as one run. It orders them by a 4-bit digit of each group's
  hash, counting them into 16 partitions; it never sorts by key. Each partition's groups are one
  segment of the run: a header, then blocks. Each block carries its groups' 8-byte hashes, so a
  rebuild never hashes a key again.
- Each partition keeps its segments, `(run, offset, bytes)`, and what pairs they hold
  (`Shared`: none, one group's, or many groups').
- Once the streams end, the resident groups spill too. Each partition is then rebuilt in the
  emptied table, one at a time. Its segments are read a block at a time through one read
  buffer, and their groups are upserted with the hashes they carry. The table is then output as
  one that never spilled is.
- A partition that fills the table splits, as a receiving table spills: 16 children by the next
  4 bits. Its children are rebuilt before the partitions after it, depth first.

## Termination

- Levels 1 to 8 take the low 32 bits of the carried hash; the high bits pick the reducer.
  Levels 9 to 16 take a second hash of the key (`key::rehash`, xxh3 with another seed).
- Past level 16, more groups than the table holds share 64 bits of hash. The reducer fails
  (`Error::Internal`) rather than loop.
- Splitting parts groups; it cannot give one group more room. So nothing that one group
  needs may end in a split:
  - A column too narrow for a sum (two parts of a count that each fit a byte) widens in the
    table the spill empties, before any row applies again (`refit`, from `sealed`). Left
    narrow, the parts would spill each time they meet, and their partition would split to
    the last level. Q13 and Q33 on full hits did exactly that before this was built. Each such
    split widens a column for good, and a column has a few widths, so such splits end.
  - A table of one group whose held-state arena is full repacks that group in place instead of
    spilling. A one-group table cannot split, so `sketch_bytes` is at least twice the longest
  row's held states (sketches and text MIN or MAX values).
- Tests: every key carrying one hash, numeric and 3,000-byte string keys, splits on the second
  hash and matches the oracle (`keys_of_one_hash_split_on_their_second_hash_and_match_the_oracle`);
  a group's parts summing past their width
  (`a_group_whose_parts_sum_past_their_width_is_rebuilt`).

## Pairs: ownership of a group is decided once

Group-hash partitioning separates independent groups. Pair-hash partitioning separates one
group's values, whose states must come back together before the group is output. So pair-hash
partitioning never changes which partition outputs a group.

- `(group, value)` pairs partition by their group's hash (`By::Group`). A partition holds every
  pair of its groups and outputs those groups.
- A partition splits by the pairs' own hash (`By::Key`) only when every one of its segments
  records pairs of one and the same group. That is known from the whole partition's segments,
  as they were written. What the table holds when it fills says nothing about segments not yet
  read.
- Each partition records how it was split (`Split.by`) and whether its folded group ends in it
  or continues into a later one (`Fold`). Its children carry one folded group between them. The
  last child rebuilt that holds any segment ends it (`settle_folds`); every other child
  continues it. An empty child is never rebuilt, so it cannot end the group.
- Under a rank, a partition is output in two passes: one over its table, which folds and
  counts, and one over the groups the rank kept. Only the table's pass hands the carried group
  on. A partition that carries a group holds that group alone, which a rank keeps in one round,
  so no round folds a carried group twice.
- A child holding a group other than the carried one fails the reducer. That check catches a
  broken invariant; the invariant itself comes from the segment record above.
- Pairs with no group parts (an ungrouped COUNT(DISTINCT)) are one group from the start, and
  split by their own hash at the first spill.
- Tests. For exact counts (numeric and string groups) and an exact count beside an
  approx_count_distinct (`every_group_of_pairs_is_output_once_however_its_pairs_split`, and the
  ungrouped `an_ungrouped_distinct_count_is_output_once_from_partitions_mostly_empty`), they
  cover:
  - a heavy group arriving first, last, and spread over three streams;
  - tables of 3, 8 and 40 pairs, the last with arenas at their least and room for every spill
    in memory: the receiving table spills, and nothing reaches the host;
  - real hashes, and one hash for every key;
  - medium groups whose pairs leave most children empty;
  - unranked, and ranked by the distinct count.

  Each test fails with the earlier bugs put back: a pair split chosen from the table, the fold
  ended by the first child, and a rank's kept pass dropping the carried group.
- Groups are compared across segments by their 64-bit hash. Two groups whose hashes collide in
  one partition's segments would split by pair. The check above then fails the reducer; it
  gives no wrong answer.

## Corruption

A segment's blocks are not in key order, so nothing ordered can catch a block copied or moved
within a segment. Each block's check is therefore bound to its offset in the segment
(`run::placed`). A block read at another place is corrupt
(`a_block_read_at_another_place_in_its_segment_is_corrupt`, `a_corrupt_run_fails_the_reducer`).

## Hosts

- `Action::Read` names `until`, its segment's end. The Workers read-ahead (`createRunPrefetch`)
  reads no further, since the reducer reads another run's segment next. So at most one chunk is
  ahead, where a merge held one per run.
- Runs stay with the host until the task ends, which sweeps them (hosting decision 3). The
  reducer lists none.

## Blocks in memory or on the host (step 4)

- A block is one format wherever it lies. A spill keeps a block in memory, copied into a
  buffer of its own length, while the bytes the host granted for kept blocks hold a whole spill
  block more. Short of them it asks for twice what it was granted (`Growth::Blocks`), up to
  `Config::block_memory`. Past that, or refused, the block goes to the host as before.
- Nothing a spill does frees a kept block, and a refusal holds for the rest of the run. So once
  a block goes to the host, the rest of its run does: the host holds a suffix of each run from
  its offset 0, and a segment records its run's bytes in memory to translate a read.
- A rebuild takes a kept block as its read buffer, where a host read would fill it, and frees
  the buffer it replaces. Blocks are whole, so nothing of the last block is left unread. Each
  block is read once and freed then, so memory frees partition by partition and a split's
  spills can keep their blocks again.
- A run kept whole in memory is never sealed at the host.
- Kept blocks, and the list of where each lies, count in `bytes_for` (`Config::block_memory`)
  and in the grants: a block stays in memory only while the bytes granted hold it and the
  list's room for it, the list's old buffer beside its new one while it grows.
- A kept block is a copy of the bytes written, sized to them: a partition's last block of a
  spill is usually short, and with a small table (step 5) most blocks are. Taking the spill
  block itself would hold 256 KiB for each, and need a new spill block, zeroed, as often.
- Alone, step 4 kept nothing in memory: a table sized to the reducer's whole share (step 2's
  sizing) left the pool nothing to grant, as Q16 showed (reserved peak 2.13 GB of a 2 GiB
  budget). Step 5 gives the blocks most of that share.
- Tests: `spilled_blocks_in_memory_or_on_the_host_rebuild_alike` (numeric and string keys, none
  to all blocks kept, every growth granted or most refused), and the pairs test keeping none, a
  few or all of its blocks.

## The table apart from the budget (step 5)

- A reducer's spill target buys a table of a quarter of it, and blocks kept in memory of the
  rest, at most three tables' worth (`wcol-exec`'s `reduce::config::split`, `TABLE_PART`). A
  native host sizes the target to the reducer's share; a Durable Object reserves the planned
  target. A reducer holds what it did, in a smaller table and its spills.
- The spill lab found a quarter-size table with its partitions in memory 2–3× faster than one
  table taking the whole target and spilling to files. A tenth was faster still on Q32 (153
  against 189 ms), slower on Q33 (99 against 92) and level on Q16.
  A quarter keeps a level-1 partition of the big ClickBench group-bys within the table, so a
  rebuild seldom splits; a smaller table would split most partitions once more.
- The rebuild table was the receiving table, capped alike: kept blocks freed as partitions
  were rebuilt, but the table did not grow into them. Round seven lets it (below).

## Bypass (step 6)

- Replaced in round eight (below). A receiving table's filling measured what finding groups by
  key saved (`bypass.rs`), and one saving under 1% had the next 8 fillings append each row as
  a group of its own (`table::Find::Append`). The reducer's half of `bypass.rs` is gone; the
  scan's combiner keeps its own.

## Rebuild and rank cost (step 7)

- The native host runs reads and spill ops on sixteen I/O threads, not four (`IO_THREADS`):
  a rebuild has one read out at a time, and four threads were the limit for Q33.
- A rebuild decodes a block's states a column at a time, each loop compiled for the column's
  width (`columns::Layout::get_column`), not a group at a time through a buffer.
- A table's cut reads a count column once (`Columns::each_count`) and places most tied groups
  by a lead, their first tie part as an ordered word (`rank::Ties::lead`), against the last
  kept; equal leads go to the full tie order.
- A received key packs a field at a time as a word, its fit checked by a shift
  (`pack::Fixed::pack`).
- Measured on full hits at 2 GiB, interleaved with the I/O-thread commit, medians: Q32
  5,703 -> 4,681 ms, reducers' summed time 11,477 -> 8,477 ms (decode 2,431 -> 449, cut and
  output 2,182 -> 1,399, upsert 4,843 -> 4,545); Q16 1,969 -> 1,884; Q33 and Q13 unchanged.
- Tried and dropped: copying a packed key into the table with a short copy after a `resize`
  (the zero fill cost more than the library copy it replaced).

## Ranked output

A ranked reducer cuts each partition's table as a table that never spilled is cut, so it
outputs up to the rank's groups per partition. The finaliser cuts them again.

## Removed

Sorted runs, the spill's permutation sort and its 8-byte key prefixes, the merge heap and its
workspace, merge passes and their ordering (`order_pass`), merge blocks by grant
(`FLOOR_MERGE_BLOCKS` and the growth that granted them), the run limit and fan-in
(`Config::max_runs`, `Config::fan_in`), and the record merge (`columns::record::merged`).

## A bounded index (round seven)

- Round six kept every segment of every partition in a list, and every run for its discard:
  about 50 bytes a segment, 16 segments a spill, outside `bytes_for`. A reducer that spilled
  thousands of times held more than its grants (the speed gate's Q13 at a 64 KiB target, by
  about 100 KB).
- A segment's header now links the partition's previous segment: its run, offset, length, and
  the run's bytes kept in memory (32 bytes; all 0 for none), under the header's check. A
  partition is one descriptor: its newest segment, what its pairs share, its split and its
  fold. Blocks in memory and on the host are linked alike, by run and offset.
- A rebuild starts at the newest segment and follows the links, so it reads a partition's
  segments newest first and never holds their list. Groups fold the same in any order, and a
  rank's ties go in key order, so the output is unchanged.
- The list of descriptors is allocated whole at the first spill, at its most: 16, and 15 more
  for each split down to the deepest level a hash parts (241 descriptors; 481 for pairs split
  by their group, which may split again by their own hash). A split comes while the table is
  full, so it must not allocate. `Reducer::spill_bytes` counts it with the spill block and the
  read buffer, and the floor counts those.
- The list of kept blocks counts within the blocks' grants (above).
- Runs are no longer discarded one by one: no host deleted one, and the list of them grew with
  every spill. `Action::Discard` is gone, and so is the exec host's list of sealed runs.
- Tests: the sim checks every step against `bytes_for`, the floor and the grants with no slack
  for an index; `thousands_of_spills_hold_within_the_floor_and_what_was_granted` spills
  thousands of times through a table of two groups, plain groups and one heavy distinct group
  whose pairs split by their own hash.

## A table past the config's size (round seven)

- Round seven let a rebuild's table grow past the config's size into what kept blocks leave,
  when the partition was projected to fit (`spill::projected`), and a receiving table grow
  before its first spill into half of what it and the blocks share (`receiving_room`), giving
  the blocks what it held past the config's size at that spill (`give_back`). Round eight
  removes both: no table grows past the config's size, and a partition that fills the table
  splits.

## Staged receiving (round eight)

Lab #68 found the reducer's lookups the cost to cut: a row's lookup in a table of millions of
groups misses the cache, and growing that table rebuilds its index again and again. Appending
every row and rebuilding each partition in a table sized for its rows was 3–11% faster on
ClickBench's big group-bys, and slower where groups are few.

- A receiving table finds rows' groups by key until it holds 4,096 groups (`PROBED`, the size a
  host opens it at). Fewer groups than that never leave it: such a table costs what it did,
  and is output as it is.
- Past `PROBED` groups it appends every row as a group of its own (`Find::Append`): no probe.
  It spills at its stage (`Config::stage`): 64k rows (`wcol-exec`'s `STAGE`, the lab's best
  of 16k and 64k), or the config's groups when fewer, so a reducer partitions its rows as
  they arrive, a stage at a time, while they are in cache. Each spill empties the table,
  which finds groups by key again until it holds `PROBED`.
- A host that stores no spill runs (`RunParts::Absent`: the in-process host given no spill
  storage, as the browser's) opens reducers with no stage, so they find every row's group by
  key: appending, they spilled rows whose groups fit, and failed for want of storage
  (`tests/reducer-unattached-ports.test.ts`, 50k groups of 32 rows each a reducer).
- Each partition's rebuild first asks for a table of the records its segments hold, up to the
  config's size (`presize`, `Growth::Presize`), so its index is built once, not doubled as it
  fills. Records repeat keys, so this is the most the partition needs; a host that refuses
  leaves the table to grow as it fills.
- A table that appended and never spilled is rebuilt where it lies (`spill::rebuild_resident`).
  Its rows are ordered by partition, as a spill orders them, without moving them. One table is
  sized from the largest partition's rows and key bytes, and the sketch bytes their share
  holds, so it never grows; it is asked of the host in one growth. Each partition's rows are
  gathered a slice at a time from the resident table into the workspace and upserted, then the
  partition is output, cut and ranked as a spilled partition is. One partition holds every row
  when its table is at most 1 MiB (`ONE_PARTITION`), which stays in cache; otherwise the 16 a
  spill would write are each one.
- Nothing is encoded or decoded: the partitions are ranges of the order a spill writes from.
- Memory: the choice counts the resident table at the config's size, so one that grew and one
  opened at full size rebuild alike, and the host is asked only for the rebuild's table, which
  takes what the blocks would have held (`block_memory`), with `rebuild_room` past it when the blocks
  hold less than an eighth of the config's table, which only a config of more than `PROBED`
  groups needs. `bytes_for` counts it; `wcol-exec`'s configs, whose blocks hold three tables'
  worth, never do. A host that refuses the rebuild's table has the rows spill and rebuilt from
  the spill.
- A ranked reducer that rebuilt partitions outputs up to the rank's groups a partition, which
  the finaliser cuts again.
- Cost where rows repeat: the table holds rows, not groups, past `PROBED` groups, so a table of
  repeating rows spills every stage, where one finding them by key held them.
- Tests: `a_table_that_appended_and_never_spilled_is_rebuilt_where_it_lies` (packed keys,
  string keys and sketches; one partition and sixteen; nothing written, no growth failed; a host
  refusing the last growth spills), `having_drops_groups_before_the_rank_resident_or_spilled`
  (a bound no group meets leaves every partition empty), and
  `a_receiving_table_appends_past_4096_groups_and_spills_at_its_stage`.

## Left for later steps

- Each rebuilt partition flushes its own last output frame, about one part-full frame more a
  partition.
- A receiving reducer does not split a hot partition while receiving; only a rebuild splits.
- A rebuild reads one segment at a time. Read-ahead across segments (the next segment's first
  chunk) is not built; sixteen I/O threads took most of Q33's wait instead.
