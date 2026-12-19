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
  - tables of 3, 8 and 40 pairs, the last with arenas at their least and blocks of twice the
    bytes a table of every pair holds: the receiving table spills, and no rebuild splits but
    the string pairs' whose heavy group comes last, weighed by a first segment that holds few
    of its pairs (`spill::projected`);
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

- A receiving table's filling, from empty to spilled, counts the bytes its rows brought and
  those of the rows that found a group already in it, which its spill so did not write
  (`bypass.rs`). A key's bytes count, not rows: a repeated URL saves more than a repeated
  number. One saving under 1% has the next 8 fillings append each row as a group of its own
  (`table::Find::Append`): no probe, nothing indexed. Then a filling finds groups by key again,
  and measures. One forwarding path: the appended rows take the table's columns, its spill and
  its partitions as found rows do, and the rebuild combines a key's groups.
- A filling's rows meet only its groups, so it measures what finding groups saves at the
  table's size. A key repeating across the input but not within a filling saves nothing there
  either: its repeats meet only in the rebuild, appended or not.
- An appending table holds a key in several groups, so it must never output. Only a reducer
  that has spilled appends, and such a reducer spills every receiving table at the end. A
  rebuild always finds by key: the mode is set as each spill empties the table.
- The table is the one find-or-insert (`table::group`); appending skips its probe and index
  put. The index stays empty while a table appends, so a growth does not rebuild it.
- Tests: `bypass::tests` (the policy and the byte count), and
  `rows_that_hardly_repeat_bypass_the_lookup_and_rebuild_alike` (unique keys bypass; keys
  repeating within a filling do not; unique turning to repeating is found by key again; every
  group checked against the oracle).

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

## A rebuild's table grows into the blocks' budget (round seven)

At 1 GiB a quarter table cannot hold a level-1 partition of Q33 or Q32, so every partition
split, and was written and read twice. Recursive partitioning should be a fallback for a lack of
memory, not for a table past its preferred size. The config's table size is now the working set
a reducer prefers, near the cache; its target, which `bytes_for` counts, is the hard limit.

- While receiving, the table grows to the config's size and spills there (but see the next
  section, for before its first spill).
- In a rebuild, a part at the config's size asks to grow past it, to double, or to
  the largest size that fits, into what the kept blocks leave of `block_memory`
  (`table_room`). The other parts count at least at their config's size, so a part grows only
  into room past the whole preferred table, never into room the others have yet to take: a
  table that grew and one opened at full size grow alike.
- It grows only when that room is likely to hold the partition: the table as it is, scaled by
  the partition's bytes over those its rebuild has read (`spill::projected`), more than it
  needs when later segments repeat keys. Each partition's descriptor sums its segments' bytes
  for this. A growth that holds less than the partition only takes what kept blocks free, and
  the split then writes its blocks to the host instead. Measured at 1 GiB, splits and bytes
  written to the host:

  | Rule past the config's size | Q16 | Q32 | Q33 |
  |---|---|---|---|
  | none (round six) | 2,048, 1,085 MiB | 2,048, 2,261 MiB | 2,051, 4,955 MiB |
  | the largest size that fits | 0, 961 MiB | 145, 2,014 MiB | 1,238, 5,319 MiB |
  | doubling, or nothing | 1, 962 MiB | 1,024, 2,287 MiB | 897, 4,826 MiB |
  | doubling when projected to fit | 0, 962 MiB | 266, 2,105 MiB | 929, 4,849 MiB |

  Q33 still splits its first partitions in each reducer: the kept blocks fill the budget when
  the rebuild starts, and a partition frees its blocks only as it reads them, oldest last.
- A growth's old buffer past `growth_bytes` comes out of that room too, so the table, its move
  and the kept blocks stay within `bytes_for`. `bytes_for` and the floor are unchanged.
- The table takes the bytes the host granted for blocks and they no longer hold first, those
  of blocks a rebuild read, and asks the host only for the rest, through the same
  `Action::Grow`. What the host granted so stays within `bytes_for` however often a rebuild
  grows. Kept blocks then take only what the table leaves of `block_memory` (`place`).
- When the room is too small, or the host refuses, the partition splits as before. No host
  changes: a native pool refuses what it does not have, and a Durable Object grants within the
  target it reserved.
- Tests: `a_rebuild_grows_its_table_into_the_blocks_budget_before_it_splits` (no budget
  splits, room for a partition never splits though a partition holds more groups than the
  config's table, a refusing host splits); the sim checks every step against `bytes_for`, the
  floor and the grants.

## A receiving table grows into the blocks' budget until its first spill

On full hits at 12 GiB the big GROUP BYs inserted groups about twice as often as there were
groups. Each reducer's table, a quarter of its target, filled, spilled into blocks kept in
memory, and the end of input spilled the rest, so the rebuild inserted every group again:
Q32's reducers each held some 781K groups in a table of 734K, Q18's 2.2 tables' worth, Q33's
and Q34's 1.6 (CI counters, arm64).

- Before its first spill, a receiving table grows past the config's size, doubling, into half
  of what it and the blocks share (`receiving_room`): with `TABLE_PART` 4, half the target.
  Groups that fit never spill.
- Groups that do not fit spill once from there. A spill writes fewer bytes than the table holds
  (no index or slack: Q32 about 24 bytes a group spilled, 31 in the table), so the blocks keep
  that spill. The spill gives the blocks what the table held past the config's size, and the
  table reopens at that size (`give_back`): later fillings spill as before, and the blocks hold
  the first spill and those after it. `bytes_for`, the floor and the host's grants are
  unchanged; the grant moves from the table to the blocks.
- The cost: when the groups do not fit, the rows of the larger first filling are found by key
  where, after a spill at the config's size, they would have been appended (`bypass`), and are
  inserted again in the rebuild.
- Also tried: a room sized so the first spill's estimated bytes just fit the blocks, rather
  than half. It grew the table further, for the same counters at 12 GiB and more memory.
- Tests: `a_receiving_table_grows_into_the_blocks_budget_until_its_first_spill`, for packed
  keys, string keys and sketches, their arenas at their least (no budget spills; a budget that
  the groups' blocks fit but the table does not spills, its table past a quarter of the one
  that holds every group, with nothing on the host; room for every group never spills). It
  fails without the growth, and without the give-back, whose blocks then reach the host; a
  give-back that moves the grant but keeps the grown table fails the sim's check of
  `bytes_for`. Unit tests reopen a table whose widest columns leave the config's arenas too
  little at its opening size (`give_back`'s last case), and grow a key arena that cannot double
  to the largest a table indexes rather than fail.

## A rebuild's table opens at its opening size

A reducer that spilled reached the rebuild with the table of its last filling, at the config's
size: on CI at 12 GiB, before the previous section, 734K groups a reducer for Q32, an index of
about 1M slots, for partitions of about 49K groups. Each partition's inserts probed that whole
index, and each partition's output cleared all of its tags.

- When the input's last groups have spilled (`finish`, or the spill it starts), the empty table
  opens again at its opening size, `start_groups`, if it holds more (`reopen_for_rebuild`). A
  splitting partition's spill does not reopen it: the table is already a partition's size.
- The rebuild grows it through the usual steps (`ask_to_grow`), on the first partitions,
  within the bytes the reducer already holds: the host grants such a growth its old buffer and
  nothing more. A partition is about a sixteenth of the input's groups, so the table stays near
  a partition's size, and nearer the cache.
- Nothing else changes: the same spills, splits, partitions and output as before, as
  `bytes_for`, the floor and the grants. The rebuild's growths are counted as grants.
- Tests: `a_rebuild_opens_its_table_again_at_its_opening_size` (a table of 1,024 groups
  rebuilds partitions of about 150 in a table a quarter its size, spilling and outputting as
  one opened at full size). It fails without the reopen.

## A receiving table stays at a window when its rows hardly repeat

A table that grows to hold all of a high-cardinality reducer's groups leaves the cache: with the
previous sections, Q32's reducers at 12 GiB insert every row into a table growing to some 781K
groups, Q16's to 188K, each probe a likely miss. The radix lab measured the same groups
aggregated two to five times faster partitioned first, then each partition in a table of
4K–16K rows. The spill already partitions; what it lacked was a reason to start early.

- **The window.** `Config::window_bytes` is the receiving table's (and `ws.order`'s) size past
  which it grows only if its rows repeat: 1 MiB (`WINDOW_BYTES` in the exec's reduce config),
  about a core's L2 on CI's runners. Bytes, not groups, so long keys stay in it too.
- **The decision.** Every growth past the window decides again, by the keys the table saw since
  the last (`bypass::Seen`): a direct-mapped table of 16-bit prints of their hashes, one key in
  eight sampled by hash bits, 64K slots in 128 KiB. While under one in eight (`WINDOW`) of the
  keys sampled since the last decision repeat one whose print the slot holds, the table stays
  at the window: with uniform keys, an input of more than about four windows of groups. From
  the first decision that sees more, the table grows as before, for good. The prints reach
  some 512K rows back, across windows, so keys that come again further apart than a window
  stop the window, where the filling's own repeats would not: on a stand-in whose keys each
  come four times far apart, a replay re-emitted 0.18 groups a group rather than 3.8. A print
  that matches another key's, or one overwritten before its key came again, only moves where
  the table spills; the rebuild combines whatever it spilled. A reducer whose room never
  reaches past its window keeps no prints and never decides (`windowed`): low-cardinality
  reducers are unchanged.
- **At the window.** Each full window spills into the 16 partitions (`at_window` counts these
  spills), and the bypass then appends or finds by key at the window's size, as after any spill.
  The rebuild combines a partition at a time in a table opened at its opening size (previous
  section), so both the window and the rebuild's table stay near the cache.
- **Memory.** The prints, 128 KiB, count in the floor and `bytes_for` of a reducer that keeps
  them (`windowed`), and are allocated once with it: nothing a row. Otherwise the table holds
  less, and the blocks the rest, within the same grants. A window spills every row rather than
  every group,
  which pays only while the blocks stay in memory: the table stays at its window only while the
  blocks kept in memory hold its next spill, by `place`'s rule, counted at twice the bytes the
  table holds (`spill::window_fits`; a window's records take about two thirds). Once they do
  not, the table grows to the config's size as before. So no window's spill goes to the host.
  The spills after it may: a reducer that has spilled spills its last table too, so a host that
  keeps no spill (a test's in-process host) can be asked to keep one where, without the window,
  the groups would have fit the table.
- **Known cost.** Blocks filled by windows' rows leave less room for the spills after them, so
  a reducer whose groups outgrow its blocks writes more to the host. Against main: on the 2M
  sample at 256 MiB with 4 reducers, Q33 2% and Q34 11% more (20% and 33% before a window's
  spill had to fit the blocks); on full hits at 4 GiB, 4 nodes and 4 threads, Q33 13% and Q18
  7% more. Elsewhere the counters show no more. And a reducer whose rows hardly repeat inserts
  each group twice, in a window and in the rebuild: Q16 took 10.6% more instructions on the 2M
  sample with 4 reducers.
- **Not for held states.** A reducer whose groups hold sketches or text values never stays at
  a window: every filling's spill would copy them again.
- Tests: `bypass::tests` (each decision on the keys since the last, at an eighth; a missed
  repeat; distinct keys' false repeats under 1 in 4096);
  `keys_that_repeat_far_apart_stop_the_window_once_they_repeat` (exact output, the window
  stopped in the second pass);
  `rows_that_hardly_repeat_stay_at_the_window_and_rebuild_alike` (numeric and string keys,
  fragmented, and pairs: every group checked against the oracle, nothing on the host); and
  `rows_that_repeat_sketches_and_blocks_on_the_host_grow_past_the_window` (repeating rows,
  blocks with no room or room for a few windows, and sketches). Each fails with its piece
  removed.

## Left for later steps

- Each rebuilt partition flushes its own last output frame, about one part-full frame more a
  partition.
- A receiving reducer does not split a hot partition while receiving; only a rebuild splits.
- A rebuild reads one segment at a time. Read-ahead across segments (the next segment's first
  chunk) is not built; sixteen I/O threads took most of Q33's wait instead.
