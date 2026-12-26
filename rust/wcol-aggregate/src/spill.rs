//! Spilling and partition rebuilds, as reducer phases.
//!
//! A spill writes the table's groups as one run, partition by partition. A group's partition is
//! a 4-bit digit of the hash its key carries ([`Split`]), so a spill splits groups 16 ways, and
//! it orders them by partition alone, counting them, never by key. Each partition's groups are
//! a [`run`] segment, a header then blocks, whose header links it to its partition's previous
//! segment: a partition holds only its newest ([`Partition`]), and its rebuild follows the
//! links. Every spill of a receiving reducer writes the same partitions, which the first one
//! creates.
//!
//! Once the streams end, the resident groups spill too, and each partition is rebuilt in the
//! emptied table, one at a time: its segments read back a block at a time through one buffer,
//! their groups upserted as an input frame's are, with the hashes they carry, and the table
//! output as one that never spilled is ([`output::output_table`]). Every group of a partition is
//! complete, its every spill being in that partition, so each group is output once. A table
//! that appended rows ([`crate::bypass`]) holds a key in several groups, which spill to the
//! same partition and so combine in its rebuild, which always finds groups by key.
//!
//! A partition may hold more groups than the table. Its rebuild then fills the table, which
//! grows as a receiving table does and then past the config's size, into what the kept blocks
//! leave of their budget (`table_room`), and when it can grow no more, spills: the partition splits
//! 16 ways by the next digit. Its rebuild goes on, each later spill splitting it the same way;
//! once its segments are read, the resident groups spill too, and its 16 children are rebuilt in
//! turn, before the partitions after it. Each level takes the next 4 bits: 8 levels take the low
//! half of the hash, whose high half picks the reducer, and 8 more a second hash of the key
//! ([`key::rehash`]). Groups split apart unless 64 bits of their hashes collide, which fails the
//! reducer rather than loop.
//!
//! (group, value) pairs partition by their group's hash ([`By::Group`]): a partition holds every
//! pair of its groups, which fold as an unspilled table's do, and outputs those groups. Only
//! that partitioning decides which partition outputs a group. When a rebuild splits its
//! partition, the pairs of one group, the heaviest then ([`Target::heavy`]), go instead to 16
//! partitions of their own by the pairs' own hash ([`By::Key`]), which parts one group's values,
//! not its ownership: kept with other groups, they would be written again at every split. A
//! receiving reducer's spills part none: what they write may never split. Those partitions carry one
//! folded group, which the last of them rebuilt that holds a segment ends ([`Fold`],
//! `settle_folds`). A group other than the carried one in such a partition fails the reducer.
//! Pairs of no group parts are all of one group from the start. See `docs/partitioned-spill.md`.
//!
//! A segment counts only once the host has sealed its run. Until then, what it holds is still
//! held in the table, which is cleared only after the seal completes. Runs stay with the host
//! until the task ends, which sweeps them (`docs/hosting.md`, decision 3).
//!
//! What the reducer holds of its spills is bounded whatever it spills: a partition is one
//! descriptor, and the list of them is allocated whole at the first spill, for the deepest
//! split a hash allows ([`most_partitions`]), so that a split, which comes while the table is
//! full, allocates nothing. The floor counts it ([`crate::Reducer::floor_bytes`]).
//!
//! A block lies in memory or on the host, in one format ([`Blocks`]). A run's blocks stay in
//! memory while the bytes the host grants for them hold one more, up to
//! [`Config::block_memory`](crate::Config::block_memory), and the rest of the run goes to the
//! host, which so holds a suffix of it from its offset 0. A rebuild takes a block in memory as
//! its read buffer, as the host would fill it, and frees it: each block is read once. A run the
//! host holds nothing of is not sealed there. The list of kept blocks counts within the bytes
//! the host grants for them.
//!
//! A ranked output is cut a partition at a time, as a table that never spilled is
//! ([`crate::rank`]): a reducer outputs up to the rank's groups a partition, which the finaliser
//! cuts again.
//!
//! A block [`run::next`] calls corrupt (one longer than the buffer holds, a check that does not
//! match, key or sketch bytes not framed as a segment's, or a segment that ends partway through
//! a block) fails the job before any of its groups is used.

use crate::agg::{self, Agg};
use crate::bypass;
use crate::columns::Widen;
use crate::grow::{give_back, refit};
use crate::key;
use crate::machine::issue;
use crate::pack::MAX_FIXED;
use crate::run::{self, Segment, Shape};
use crate::schema::{group_hash, Keys, Schema};
use crate::table::{clear, upsert, Batch, Consumed, Find, GroupTable, Part};
use crate::{
    filled, oom, Charge, Config, Error, Growth, Io, Phase, Reducer, Resident, Run, Then, Workspace,
};

mod blocks;
mod output;
mod rebuild;
mod stats;

pub(crate) use blocks::{block_budget, blocks_bytes, unused_grant, Blocks};
use blocks::{keep, place, Place};
use output::hold;
pub(crate) use output::{fold, send};
pub(crate) use rebuild::{end_intake, projected, read_done, rebuild};
pub use stats::{SpillStats, Volume};

/// Partitions a hash's digit splits groups into: one a value of it.
const FAN: usize = 1 << BITS;
/// The most partitions a spill writes: those of the groups' digit, and of the values' of the
/// heaviest group ([`Target::heavy`]).
pub(crate) const PARTS: usize = 2 * FAN;
/// Bits of a digit.
const BITS: u32 = 4;
/// Levels a 32-bit half of a hash gives digits for.
const HALF: u8 = 32 / BITS as u8;
/// The deepest level: two halves, the key hash's low one and a second hash's.
const MAX_LEVEL: u8 = 2 * HALF;

/// How a spill splits groups: by the digit at `level` of a hash, the first level's digit the top
/// 4 bits of its low half.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Split {
    pub by: By,
    pub level: u8,
}

/// Which key's hash splits groups.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum By {
    /// The key's own, which it carries: each group's, and for pairs each pair's.
    Key,
    /// A pair's group part's.
    Group,
}

/// Whether a partition's last folded group is put once it is output, or goes on folding into
/// the next partition's: the partitions of one group's pairs, all but the last rebuilt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Fold {
    Ends,
    Continues,
}

/// The table has no room in `part` for its next row, and gets none: spill it, and go on as
/// `then`. One group out of sketch room drops its dead sketch bytes instead: spilled, its
/// contributions would meet again in one partition, which no split parts. `sketch_bytes` holds
/// a row's longest sketches twice, so the group then takes any row.
pub(crate) fn no_room(r: &mut Reducer, part: Part, then: Then) -> Result<(), Error> {
    let (table, aggs) = (&mut r.resident.table, r.setup.config.schema.aggs());
    match (part, table.len()) {
        (Part::Sketches, 1) if repack(table, &mut r.ws, aggs)? => Ok(()),
        _ => start_spill(r, then, None),
    }
}

/// Put `table`'s one group, of `aggs`, in again, its sketches end to end from the arena's
/// start: whether that freed any bytes.
fn repack(table: &mut GroupTable, ws: &mut Workspace, aggs: &[Agg]) -> Result<bool, Error> {
    let (used, key, hash) = (table.sketches().len(), table.key(0), table.hash(0));
    let len = key.len();
    ws.held.key[..len].copy_from_slice(key);
    table.row(0, &mut ws.record);
    hold(aggs, &mut ws.held, hash, &ws.record, table.sketches())?;
    clear(table);
    let batch = Batch {
        key_offsets: &[0, len as u32],
        keys: &ws.held.key[..len],
        hashes: &[hash],
        rows: &ws.held.row,
        sketches: ws.held.sketches.bytes(),
    };
    match upsert(table, batch, &mut ws.ids) {
        Ok(Consumed::All) => Ok(table.sketches().len() < used),
        _ => Err(Error::Internal("a group does not fit its own table again")),
    }
}

/// The most partitions spilled and not yet output, which the list of them is allocated at: the
/// receiving reducer's, and for each split on the way to the deepest partition, its children less
/// the one being rebuilt. The receiving split is level 1, and rebuilds split up to
/// [`MAX_LEVEL`]; a heaviest group's pairs, whose level 1 the last split by group writes, may
/// then split as many levels more by their own hash.
pub(crate) fn most_partitions(s: &Schema) -> usize {
    let rebuilds = usize::from(MAX_LEVEL) - 1;
    let by_key = (FAN - 1) * rebuilds;
    match receiving(s).by {
        By::Group => FAN + (PARTS - 1) * rebuilds + by_key,
        By::Key => FAN + by_key,
    }
}

/// What a reducer has spilled and not yet read back.
#[derive(Default)]
pub(crate) struct Spills {
    /// Spilled blocks kept in memory.
    pub blocks: Blocks,
    /// Partitions spilled and not yet output, the next to rebuild last: allocated at its most
    /// at the first spill ([`most_partitions`]).
    partitions: Vec<Partition>,
    /// Runs begun, the next one's id.
    runs: u64,
    writing: Segments,
}

/// The segments of the run being written, one a partition: where each partition's groups start
/// in the resident groups' order, and where its segment starts in the run. Filled as a spill
/// starts, and read until its run is sealed.
struct Segments {
    bounds: [usize; PARTS + 1],
    starts: [u64; PARTS],
}

impl Default for Segments {
    fn default() -> Self {
        Self {
            bounds: [0; PARTS + 1],
            starts: [0; PARTS],
        }
    }
}

/// Groups spilled and not yet output, all of one partition: its newest segment, whose header
/// links the one before; how a spill while it is rebuilt splits it; and how its folded group
/// ends.
pub(crate) struct Partition {
    newest: Option<Segment>,
    /// Bytes of its segments, summed: how much its rebuild reads.
    bytes: u64,
    split: Split,
    fold: Fold,
}

/// The partitions the spills of the receiving reducer, or of a partition's rebuild, write: from
/// `first` in [`Reducer::partitions`], the 16 by the digit of `split`, then, with a `heavy`
/// group, 16 more of its pairs alone, by the first digit of their own hash. Which group is heavy
/// is settled as the partitions are created, so that every spill puts its pairs in the same
/// ones: whichever it is, each group's pairs meet, and it decides only what is spilled again.
#[derive(Clone, Copy)]
pub(crate) struct Target {
    first: usize,
    split: Split,
    /// The hash of its group part.
    heavy: Option<u64>,
}

impl Target {
    fn partitions(&self) -> usize {
        match self.heavy {
            Some(_) => PARTS,
            None => FAN,
        }
    }

    /// Those of them, by place, that part one group's values: all, or the heavy group's.
    fn of_one_group(&self) -> core::ops::Range<usize> {
        match self.split.by {
            By::Key => 0..FAN,
            By::Group => FAN..self.partitions(),
        }
    }
}

/// The partition being rebuilt: how its spills split it, and the place of its reader: in `segment`, whose header gives its groups' shape and the segment
/// before it, `previous`, once read. Of the block the cursor is at, groups `decoded` are in the
/// workspace, from `next` not yet applied.
pub(crate) struct Rebuild {
    split: Split,
    /// Bytes of the partition's segments, and those read so far.
    bytes: u64,
    read: u64,
    segment: Segment,
    previous: Option<Segment>,
    shape: Option<Shape>,
    cursor: run::Cursor,
    decoded: (usize, usize),
    next: usize,
}

/// The split of a receiving reducer's spills: pairs by their group, unless they have no group
/// parts.
fn receiving(s: &Schema) -> Split {
    let by = match s.keys() {
        Keys::Pairs { .. } if s.group_layout().fixed() > 0 => By::Group,
        _ => By::Key,
    };
    Split { by, level: 1 }
}

/// Start a spill of the resident groups, which then goes on as `then`, once the emptied table
/// widens the column `widen`, when the spill is for it. The first spill of the receiving
/// reducer, or of a partition's rebuild, first creates the partitions it writes.
pub(crate) fn start_spill(r: &mut Reducer, then: Then, widen: Option<Widen>) -> Result<(), Error> {
    // The first spill allocates the spill block, the LZ4 buffers and the list of partitions:
    // a reducer that never spills never holds them.
    if r.ws.spill.is_empty() {
        let room = room(&r.setup.config);
        r.ws.spill = filled(r.setup.config.io_bytes, 0).map_err(oom)?;
        r.ws.encoded = filled(run::zip_bytes(room), 0).map_err(oom)?;
        r.ws.decoded = filled(room, 0).map_err(oom)?;
        let most = most_partitions(&r.setup.config.schema);
        r.spills.partitions.try_reserve_exact(most).map_err(oom)?;
    }
    r.meter.charge(Charge::Finalize);
    let target = match r.target {
        Some(target) => target,
        None => open_partitions(r)?,
    };
    let schema = &r.setup.config.schema;
    r.spills.writing = order_by_partition(&mut r.resident, schema, target);
    let columns = schema.columns().columns();
    let widths = &mut r.ws.widths[WRITE * columns..][..columns];
    r.resident.table.states().widths(widths);
    r.meter.stats.spill.spilled.runs += 1;
    r.phase = Phase::Spilling {
        run: new_run(&mut r.spills),
        written: 0,
        then,
        widen,
    };
    Ok(())
}

/// Create the partitions the spills of the receiving reducer, or of the partition being rebuilt,
/// write, after those still to rebuild.
fn open_partitions(r: &mut Reducer) -> Result<Target, Error> {
    let s = &r.setup.config.schema;
    let split = r.rebuild.as_ref().map_or(receiving(s), |b| b.split);
    let heavy = match split.by {
        By::Group if r.rebuild.is_some() => heaviest(&r.resident.table, s, split),
        _ => None,
    };
    // The pairs of one group, which no hash of their group splits, are the heavy group's.
    if split.level > MAX_LEVEL && heavy.is_none() {
        return Err(Error::Internal(
            "more groups than the table holds share 64 bits of hash",
        ));
    }
    r.meter.stats.spill.split += u64::from(r.rebuild.is_some());
    let target = Target {
        first: r.spills.partitions.len(),
        split,
        heavy,
    };
    // Allocated at its most: a push past it would grow it while the table is full.
    if target.first + target.partitions() > r.spills.partitions.capacity() {
        return Err(Error::Internal("more partitions than a hash parts"));
    }
    // Pairs split by their own hash leave one group's pairs in several partitions: which of
    // them ends its fold is settled once they are written ([`settle_folds`]).
    let one_group = match s.pairs() {
        true => target.of_one_group(),
        false => 0..0,
    };
    for place in 0..target.partitions() {
        let (by, level) = match place < FAN {
            true => (split.by, split.level + 1),
            false => (By::Key, 2),
        };
        r.spills.partitions.push(Partition {
            newest: None,
            bytes: 0,
            split: Split { by, level },
            fold: match one_group.contains(&place) {
                true => Fold::Continues,
                false => Fold::Ends,
            },
        });
    }
    r.target = Some(target);
    Ok(target)
}

/// The group whose pairs a rebuild whose table `t` opens a split by group parts by their own
/// hash, by the hash of its group part: one that has a sixteenth of the pairs more than the
/// other groups of its digit do, the most so of any, if there is one. Kept whole, its pairs
/// would be spilled again at each split until no other group were beside them.
fn heaviest(t: &GroupTable, s: &Schema, split: Split) -> Option<u64> {
    // Each digit's majority vote: a group with more pairs than all others wins by at least what
    // it has more.
    let mut votes = [(0, 0); FAN];
    for id in 0..t.len() {
        let group = group_hash(s, t.key(id));
        let (leader, lead) = &mut votes[digit(level_hash(t, s, id, split, group), split.level)];
        match (*leader == group, *lead) {
            (true, _) => *lead += 1,
            (false, 0) => (*leader, *lead) = (group, 1),
            (false, _) => *lead -= 1,
        }
    }
    let (group, lead) = votes.into_iter().max_by_key(|&(_, lead)| lead)?;
    (lead * FAN >= t.len()).then_some(group)
}

/// The group part of the pair `stored`, unpacked into `out` when packed.
fn group_of<'a>(s: &Schema, stored: &'a [u8], out: &'a mut [u8; MAX_FIXED]) -> &'a [u8] {
    let pair = s.packing().unpack(stored, out);
    &pair[..s.group_layout().len_of(pair)]
}

/// Put the resident group ids in their order by partition of `target`, each partition's in table
/// order: where each partition's start in it. Each id's partition is held after them meanwhile.
fn order_by_partition(resident: &mut Resident, s: &Schema, target: Target) -> Segments {
    let (t, n) = (&resident.table, resident.table.len());
    let (ids, places) = resident.order[..2 * n].split_at_mut(n);
    let mut bounds = [0; PARTS + 1];
    for (id, place) in places.iter_mut().enumerate() {
        let p = partition_of(t, s, id, target);
        (*place, bounds[p + 1]) = (p as u32, bounds[p + 1] + 1);
    }
    for p in 0..PARTS {
        bounds[p + 1] += bounds[p];
    }
    let mut at = bounds;
    for (id, &place) in places.iter().enumerate() {
        ids[at[place as usize]] = id as u32;
        at[place as usize] += 1;
    }
    Segments {
        bounds,
        starts: [0; PARTS],
    }
}

/// Group `id`'s partition of `target`, by its place among them.
#[inline]
fn partition_of(t: &GroupTable, s: &Schema, id: usize, target: Target) -> usize {
    let split = target.split;
    let carried = match split.by {
        By::Key => t.hash(id),
        By::Group => group_hash(s, t.key(id)),
    };
    match target.heavy == Some(carried) {
        true => FAN + digit(t.hash(id), 1),
        false => digit(level_hash(t, s, id, split, carried), split.level),
    }
}

/// The hash `split`'s level takes its digit of, for group `id`: `carried`, that of its key or
/// group part, or past the first half's levels a second one.
#[inline]
fn level_hash(t: &GroupTable, s: &Schema, id: usize, split: Split, carried: u64) -> u64 {
    match split.level {
        ..=HALF => carried,
        _ => rehashed(s, t.key(id), split.by),
    }
}

/// The digit of `hash` at `level`.
#[inline]
fn digit(hash: u64, level: u8) -> usize {
    let level = u32::from((level - 1) % HALF + 1);
    ((hash as u32) >> (32 - BITS * level)) as usize % FAN
}

/// Past the first half's levels, a second hash of the key `stored`, or of its group part when it
/// splits by group. Out of line: the first half's levels, which most groups take, unpack
/// nothing, so they never clear a key-sized buffer.
#[inline(never)]
fn rehashed(s: &Schema, stored: &[u8], by: By) -> u64 {
    let mut unpacked = [0; MAX_FIXED];
    match by {
        By::Key => key::rehash(s.packing().unpack(stored, &mut unpacked)),
        By::Group => key::rehash(group_of(s, stored, &mut unpacked)),
    }
}

/// The partition of the group at `written` in the resident groups' order.
fn partition_at(bounds: &[usize; PARTS + 1], written: usize) -> usize {
    bounds.partition_point(|&start| start <= written) - 1
}

/// Write the next block of resident groups, by partition, each partition's first block after its
/// segment's header; or seal the run once all are written.
pub(crate) fn spill(
    r: &mut Reducer,
    run: Run,
    written: usize,
    then: Then,
    widen: Option<Widen>,
) -> Result<(), Error> {
    let len = r.resident.table.len();
    if written == len {
        // A run the host holds nothing of has nothing to seal.
        match run.memory == run.bytes {
            true => sealed(r, run, then, widen)?,
            false => r.phase = Phase::Sealing { run, then, widen },
        }
        return Ok(());
    }
    let goes = place(&r.setup, r.resident.held, &r.spills.blocks);
    if let Place::Ask(extra) = goes {
        let growth = Growth::Blocks;
        issue(
            r,
            Io::Grow {
                growth,
                extra,
                from_blocks: 0,
                temporary: 0,
            },
        );
        return Ok(());
    }
    let p = partition_at(&r.spills.writing.bounds, written);
    let at = match written == r.spills.writing.bounds[p] {
        true => {
            r.spills.writing.starts[p] = run.bytes;
            let target = r.target.ok_or(NO_TARGET)?;
            let previous = r.spills.partitions[target.first + p].newest;
            put_header(&r.setup.config.schema, &mut r.ws, previous)
        }
        false => 0,
    };
    let (room, columns) = (
        room(&r.setup.config),
        r.setup.config.schema.columns().columns(),
    );
    let (s, ws, table) = (&r.setup.config.schema, &mut r.ws, &r.resident.table);
    let widths = &ws.widths[WRITE * columns..][..columns];
    let shape = s.run_shape(widths);
    let ids = &r.resident.order[written..r.spills.writing.bounds[p + 1]];
    let (groups, key_bytes) = fitting(table, s, shape, room, ids, &mut ws.record);
    // A block holds a longest group, so every write takes at least one.
    if groups == 0 {
        return Err(Error::Internal("a group does not fit an empty block"));
    }
    let (ids, block) = (&ids[..groups], &mut ws.spill[at..at + room]);
    let mut fill = run::Fill::new(groups, key_bytes);
    let keys = run::keys_mut(block, shape, fill);
    let key_len = table.put_keys(ids.iter().copied(), keys.ends, keys.bytes, keys.hashes);
    debug_assert_eq!(key_len, keys.bytes.len());
    if shape.sketches > 0 {
        for &id in ids {
            table.row(id as usize, &mut ws.record);
            let held = agg::row_held(s.aggs(), &ws.record, table.sketches());
            run::put_sketches(block, shape, &mut fill, held);
        }
    }
    for c in 0..widths.len() {
        let region = run::column_mut(block, shape, widths, groups, c);
        table.states().gather(c, ids, region);
    }
    let place = run.bytes + at as u64 - r.spills.writing.starts[p];
    let filled = at + run::finish(block, place, shape, fill, &mut ws.encoded);
    let spilled = &mut r.meter.stats.spill.spilled;
    spilled.records += groups as u64;
    spilled.bytes += filled as u64;
    match goes {
        Place::Memory => {
            let written = written + groups;
            let run = keep(&mut r.spills.blocks, run, &r.ws.spill[..filled])?;
            r.meter.stats.spill.in_memory += filled as u64;
            r.phase = Phase::Spilling {
                run,
                written,
                then,
                widen,
            };
        }
        _ => issue(
            r,
            Io::Write {
                run: run.id,
                len: filled,
                groups,
            },
        ),
    }
    Ok(())
}

const NO_TARGET: Error = Error::Internal("a spill with no partitions");

/// `run` is sealed: make each partition's segment of it the partition's newest, release the
/// groups it holds, and go on.
pub(crate) fn sealed(
    r: &mut Reducer,
    run: Run,
    then: Then,
    widen: Option<Widen>,
) -> Result<(), Error> {
    r.meter.stats.spill.peak_run_bytes += run.bytes - run.memory;
    let target = r.target.ok_or(NO_TARGET)?;
    let (bounds, mut end) = (r.spills.writing.bounds, run.bytes);
    for p in (0..target.partitions())
        .rev()
        .filter(|&p| bounds[p] < bounds[p + 1])
    {
        let offset = r.spills.writing.starts[p];
        let partition = &mut r.spills.partitions[target.first + p];
        partition.newest = Some(Segment {
            run: run.id,
            offset,
            bytes: end - offset,
            memory: run.memory,
        });
        partition.bytes += end - offset;
        end = offset;
    }
    clear(&mut r.resident.table);
    // Only the receiving reducer's first spill gives anything back: from it on, a receiving
    // table grows no further than `most_held` (`receiving_room`).
    if let Then::Receive = then {
        give_back(&r.setup, &mut r.resident, &mut r.spills.blocks)?;
    }
    if let Some(w) = widen {
        refit(&r.setup, &mut r.resident, &mut r.meter, w)?;
    }
    let find = match then {
        Then::Receive => {
            r.intake = bypass::next(r.intake, bypass::RECEIVING);
            r.intake.find()
        }
        Then::Rebuild | Then::Finish => Find::ByKey,
    };
    r.resident.table.set_find(find);
    match then {
        Then::Receive => r.phase = Phase::Receiving,
        Then::Rebuild => r.phase = Phase::Rebuilding,
        Then::Finish => next_partition(r),
    }
    Ok(())
}

/// Rebuild the next partition that holds segments, the last created first, so that a split
/// partition's children come before the partitions after it, from its newest segment; once
/// none is left, close.
fn next_partition(r: &mut Reducer) {
    if let Some(target) = r.target.take() {
        settle_folds(
            &mut r.spills.partitions[target.first..][target.of_one_group()],
            r.fold,
        );
    }
    r.rebuild = None;
    while let Some(p) = r.spills.partitions.pop() {
        let Some(segment) = p.newest else {
            continue;
        };
        r.meter.stats.spill.rebuilt += 1;
        r.fold = p.fold;
        r.rebuild = Some(Rebuild {
            split: p.split,
            bytes: p.bytes,
            read: 0,
            segment,
            previous: None,
            shape: None,
            cursor: run::Cursor::default(),
            decoded: (0, 0),
            next: 0,
        });
        r.phase = Phase::Rebuilding;
        return;
    }
    r.phase = Phase::Closing;
}

/// The partitions `parts` a spill split pairs into by their own hash, all written, fold one
/// group: the last of them rebuilt, the first that holds any segment, ends it as the partition
/// they split would have, with `fold`. An empty one is never rebuilt, so it cannot.
fn settle_folds(parts: &mut [Partition], fold: Fold) {
    let last = parts.iter_mut().find(|p| p.newest.is_some());
    if let Some(p) = last.filter(|p| p.fold == Fold::Continues) {
        p.fold = fold;
    }
}

/// Where `ws.widths` holds the widths of the segment being read, and of the run being written:
/// a column's width a byte, each set [`crate::columns::Layout::columns`] long.
pub(crate) const READ: usize = 0;
pub(crate) const WRITE: usize = 1;

/// Write a segment's header, linking its partition's `previous` segment, at the widths of the
/// run being written, at the start of the spill block; its length.
fn put_header(s: &Schema, ws: &mut Workspace, previous: Option<Segment>) -> usize {
    let columns = s.columns().columns();
    let widths = &ws.widths[WRITE * columns..][..columns];
    // `state` holds a row's words, and a column takes at least one.
    let description = &mut ws.state[..2 * columns];
    s.columns().describe(widths, description);
    run::put_header(&mut ws.spill, s.run_key(), previous, description)
}

/// The most bytes a block takes: the read buffer, less a segment's header, which the first read
/// also holds.
pub(crate) fn room(config: &Config) -> usize {
    let header = run::header_len(config.schema.columns().columns());
    config.io_bytes.saturating_sub(header)
}

/// How many of the resident groups `ids`, from the first, a block of `room` bytes holds, and
/// their varying keys' bytes; `row` takes each one's states, to find its sketches.
fn fitting(
    table: &GroupTable,
    s: &Schema,
    shape: Shape,
    room: usize,
    ids: &[u32],
    row: &mut [u64],
) -> (usize, usize) {
    let (fixed, mut used, mut key_bytes) = (shape.fixed(), run::HEAD, 0);
    if !shape.varies() {
        return (ids.len().min((room - used) / fixed), 0);
    }
    for (n, &id) in ids.iter().enumerate() {
        let id = id as usize;
        let sketch_bytes = match shape.sketches {
            0 => 0,
            _ => {
                table.row(id, row);
                agg::row_held(s.aggs(), row, table.sketches())
                    .map(<[u8]>::len)
                    .sum()
            }
        };
        let key = shape.key_bytes(table.key(id).len());
        used += fixed + key + sketch_bytes;
        if used > room {
            return (n, key_bytes);
        }
        key_bytes += key;
    }
    (ids.len(), key_bytes)
}

fn new_run(spills: &mut Spills) -> Run {
    let id = spills.runs;
    spills.runs += 1;
    spills.blocks.refused = false;
    Run {
        id,
        bytes: 0,
        memory: 0,
    }
}

/// Words of the resident groups' order a group: while spilling, its id and its partition; while
/// folding pairs, a pair's group and a group's pairs.
pub(crate) const ORDER_WORDS: usize = 2;
