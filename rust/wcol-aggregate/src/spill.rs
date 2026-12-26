//! Spilling and partition rebuilds, as reducer phases.
//!
//! A spill writes the table's groups as one run, partition by partition. A group's partition is
//! a 4-bit digit of the hash its key carries ([`Split`]), so a spill splits groups 16 ways, and
//! it orders them by partition alone, counting them, never by key. Each partition's groups are
//! a [`run`] segment, a header then blocks, whose header links it to its partition's previous
//! segment: a partition holds only its newest ([`Partition`]), and its rebuild follows the
//! links. Every spill of a receiving reducer writes the same 16 partitions, which the first one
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
//! that partitioning decides which partition outputs a group. A partition whose every segment
//! holds pairs of one and the same group ([`Shared`], recorded as each is written; never what
//! the table holds) splits by the pairs' own hash instead ([`By::Key`]), which parts one
//! group's values, not its ownership. Its children carry one folded group, which the last of
//! them rebuilt that holds a segment ends ([`Fold`], `settle_folds`). A group other than the
//! carried one in such a child fails the reducer. Pairs of no group parts are all of one group
//! from the start. See `docs/partitioned-spill.md`.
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
use crate::pack::MAX_FIXED;
use crate::run::{self, Segment, Shape};
use crate::schema::{group_hash, Keys, Schema};
use crate::table::{clear, upsert, Batch, Consumed, Find, GroupTable, Part};
use crate::{
    filled, oom, Charge, Config, Error, Meter, Phase, Reducer, Resident, Run, Setup, Source, Spill,
    SpillIo, Then, Work, Workspace,
};

mod blocks;
mod output;
mod rebuild;
mod stats;

pub(crate) use blocks::{block_budget, blocks_bytes, unused_grant, Blocks};
use blocks::{keep, place, Place};
use output::hold;
pub(crate) use output::{fold, output_done, send};
pub(crate) use rebuild::{end_fill, projected, rebuild, Read};
pub use stats::{SpillStats, Volume};

/// Partitions a spill splits groups into: one a value of a digit.
pub(crate) const FAN: usize = 1 << BITS;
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

/// The group the pairs of a segment that split by their group share: none yet, one (the hash
/// of its group part), or more than one; or `Many` for any other segment.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Shared {
    #[default]
    Empty,
    One(u64),
    Many,
}

impl Shared {
    /// What a segment holding these and a pair of `group` shares.
    fn with(self, group: Option<u64>) -> Shared {
        match (self, group) {
            (Shared::Empty, Some(h)) => Shared::One(h),
            (Shared::One(was), Some(h)) if was == h => self,
            _ => Shared::Many,
        }
    }

    /// What a partition whose segments share `self` shares once it takes one sharing `other`.
    fn and(self, other: Shared) -> Shared {
        match (self, other) {
            (Shared::Empty, _) => other,
            _ if self == other => self,
            _ => Shared::Many,
        }
    }
}

/// The table has no room in `part` for the next row of `work`, and gets none: spill it. One group
/// out of sketch room drops its dead sketch bytes instead: spilled, its contributions would meet
/// again in one partition, which no split parts. `sketch_bytes` holds a row's longest sketches
/// twice, so the group then takes any row.
pub(crate) fn no_room(r: &mut Reducer, work: Work, part: Part) -> Result<Phase, Error> {
    let (table, aggs) = (&mut r.resident.table, r.setup.config.schema.aggs());
    match (part, table.len()) {
        (Part::Sketches, 1) if repack(table, &mut r.ws, aggs)? => Ok(work.phase(None)),
        _ => spill_for(r, work, None),
    }
}

/// Spill for want of room for `work`: a fold's pairs all go to the partitions it writes, each of
/// which folds fewer.
pub(crate) fn spill_for(r: &mut Reducer, work: Work, widen: Option<Widen>) -> Result<Phase, Error> {
    match work {
        Work::Fill { target } => start_spill(r, target, Then::Fill, widen),
        Work::Fold => start_spill(r, None, Then::Finish, widen),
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
/// receiving reducer's 16, and for each split on the way to the deepest partition, 16 children
/// less the one being rebuilt. The receiving split is level 1, and rebuilds split up to
/// [`MAX_LEVEL`]; pairs split by their group may then split [`MAX_LEVEL`] levels more by their
/// own hash ([`open_partitions`]).
pub(crate) fn most_partitions(s: &Schema) -> usize {
    let levels = match receiving(s).by {
        By::Group => 2 * MAX_LEVEL,
        By::Key => MAX_LEVEL,
    };
    FAN + (FAN - 1) * usize::from(levels - 1)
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
/// in the resident groups' order, where its segment starts in the run, and the group its pairs
/// share. Filled as a spill starts, and read until its run is sealed.
#[derive(Default)]
struct Segments {
    bounds: [usize; FAN + 1],
    starts: [u64; FAN],
    shared: [Shared; FAN],
}

/// Groups spilled and not yet output, all of one partition: its newest segment, whose header
/// links the one before; what group its segments' pairs share; how a spill while it is rebuilt
/// splits it; and how its folded group ends.
pub(crate) struct Partition {
    newest: Option<Segment>,
    /// Bytes of its segments, summed: how much its rebuild reads.
    bytes: u64,
    shared: Shared,
    split: Split,
    fold: Fold,
}

/// The 16 partitions the spills of the receiving reducer, or of a partition's rebuild, write:
/// from `first` in [`Spills::partitions`], by digit, split by `split`.
#[derive(Clone, Copy)]
pub(crate) struct Target {
    first: usize,
    split: Split,
}

/// The partition being rebuilt: what its segments' pairs share, how its spills split it, how its
/// folded group ends, and the place of its reader: in `segment`, `open` once its header is read.
/// Of the block the cursor is at, groups `decoded` are in the workspace, from `next` not yet
/// applied.
pub(crate) struct Rebuild {
    shared: Shared,
    split: Split,
    fold: Fold,
    /// Bytes of the partition's segments, and those read so far.
    bytes: u64,
    read: u64,
    segment: Segment,
    open: Option<Open>,
    cursor: run::Cursor,
    decoded: (usize, usize),
    next: usize,
}

/// What a segment's header says: its groups' shape, and the partition's segment before it.
#[derive(Clone, Copy)]
struct Open {
    shape: Shape,
    previous: Option<Segment>,
}

/// How the folded group of the table being output ends: a table that never spilled holds every
/// pair of its groups.
fn ends(source: &Source) -> Fold {
    match source {
        Source::Streams(_) => Fold::Ends,
        Source::Partition(b) => b.fold,
    }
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

/// Start a spill of the resident groups to the partitions of `target`, which then goes on as
/// `then`, once the emptied table widens the column `widen`, when the spill is for it. The first
/// spill of the source creates the partitions it writes.
fn start_spill(
    r: &mut Reducer,
    target: Option<Target>,
    then: Then,
    widen: Option<Widen>,
) -> Result<Phase, Error> {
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
    let schema = &r.setup.config.schema;
    let target = match target {
        Some(target) => target,
        None => {
            r.meter.stats.spill.split += u64::from(matches!(r.source, Source::Partition(_)));
            open_partitions(schema, &r.source, &mut r.spills.partitions)?
        }
    };
    r.spills.writing = order_by_partition(&mut r.resident, schema, target.split);
    let columns = schema.columns().columns();
    let widths = &mut r.ws.widths[WRITE * columns..][..columns];
    r.resident.table.states().widths(widths);
    r.meter.stats.spill.spilled.runs += 1;
    let spill = Spill {
        run: new_run(&mut r.spills),
        written: 0,
        target,
        then,
        widen,
    };
    Ok(Phase::Spilling { spill, io: None })
}

/// Create the 16 partitions the spills of `source` write, after those still to rebuild: they
/// split as the streams' do, or as the partition being rebuilt says, which for one group's pairs
/// is by their own hash. The one of digit 0, rebuilt last, ends as the partition being rebuilt
/// does.
fn open_partitions(
    schema: &Schema,
    source: &Source,
    partitions: &mut Vec<Partition>,
) -> Result<Target, Error> {
    // Pairs all of one group, which no hash of their group splits. Groups are told apart by
    // their hashes: two sharing 64 bits in one partition would fold as one, which the output
    // refuses ([`fold`]).
    let split = match source {
        Source::Streams(_) => receiving(schema),
        Source::Partition(b) if b.split.by == By::Group && matches!(b.shared, Shared::One(_)) => {
            Split {
                by: By::Key,
                level: 1,
            }
        }
        Source::Partition(b) => b.split,
    };
    if split.level > MAX_LEVEL {
        return Err(Error::Internal(
            "more groups than the table holds share 64 bits of hash",
        ));
    }
    // Pairs split by their own hash leave one group's pairs in several partitions: which of
    // them ends its fold is settled once they are written ([`settle_folds`]).
    let fold = match schema.pairs() && split.by == By::Key {
        true => Fold::Continues,
        false => Fold::Ends,
    };
    let first = partitions.len();
    // Allocated at its most: a push past it would grow it while the table is full.
    if first + FAN > partitions.capacity() {
        return Err(Error::Internal("more partitions than a hash parts"));
    }
    for _ in 0..FAN {
        partitions.push(Partition {
            newest: None,
            bytes: 0,
            shared: Shared::Empty,
            split: Split {
                level: split.level + 1,
                ..split
            },
            fold,
        });
    }
    Ok(Target { first, split })
}

/// The group part of the pair `stored`, unpacked into `out` when packed.
fn group_of<'a>(s: &Schema, stored: &'a [u8], out: &'a mut [u8; MAX_FIXED]) -> &'a [u8] {
    let pair = s.packing().unpack(stored, out);
    &pair[..s.group_layout().len_of(pair)]
}

/// Put the resident group ids in their order by partition, each partition's in table order: where
/// each partition's start in it, and what its pairs share. Each id's digit is held after them
/// meanwhile.
fn order_by_partition(resident: &mut Resident, s: &Schema, split: Split) -> Segments {
    let (t, n) = (&resident.table, resident.table.len());
    let (ids, digits) = resident.order[..2 * n].split_at_mut(n);
    let (mut bounds, mut shared) = ([0; FAN + 1], [Shared::Empty; FAN]);
    for (id, digit) in digits.iter_mut().enumerate() {
        let (d, group) = partition_of(t, s, id, split);
        (*digit, bounds[d + 1]) = (d as u32, bounds[d + 1] + 1);
        shared[d] = shared[d].with(group);
    }
    for p in 0..FAN {
        bounds[p + 1] += bounds[p];
    }
    let mut at = bounds;
    for (id, &digit) in digits.iter().enumerate() {
        ids[at[digit as usize]] = id as u32;
        at[digit as usize] += 1;
    }
    Segments {
        bounds,
        starts: [0; FAN],
        shared,
    }
}

/// Group `id`'s digit at `split`, and when it splits by group, the hash of its group part: from
/// the hash it carries, or for a group part or past the first half's levels from its unpacked
/// key.
#[inline]
fn partition_of(t: &GroupTable, s: &Schema, id: usize, split: Split) -> (usize, Option<u64>) {
    let (hash, group) = match (split.by, split.level) {
        (By::Key, ..=HALF) => (t.hash(id), None),
        (By::Group, ..=HALF) => {
            let hash = group_hash(s, t.key(id));
            (hash, Some(hash))
        }
        _ => rehashed(s, t.key(id), split.by),
    };
    let level = u32::from((split.level - 1) % HALF + 1);
    (((hash as u32) >> (32 - BITS * level)) as usize % FAN, group)
}

/// Past the first half's levels, a second hash of the key `stored`, or of its group part when it
/// splits by group, and the group part's hash. Out of line: the first half's levels, which most
/// groups take, unpack nothing, so they never clear a key-sized buffer.
#[inline(never)]
fn rehashed(s: &Schema, stored: &[u8], by: By) -> (u64, Option<u64>) {
    let mut unpacked = [0; MAX_FIXED];
    match by {
        By::Key => (key::rehash(s.packing().unpack(stored, &mut unpacked)), None),
        By::Group => (
            key::rehash(group_of(s, stored, &mut unpacked)),
            Some(group_hash(s, stored)),
        ),
    }
}

/// The partition of the group at `written` in the resident groups' order.
fn partition_at(bounds: &[usize; FAN + 1], written: usize) -> usize {
    bounds.partition_point(|&start| start <= written) - 1
}

/// Keep blocks of `spill` in memory until its next step is the host's, and say what: to write a
/// block, to grant room to keep one, or to seal the run once all are written. None when the host
/// holds nothing of the run, so has nothing to seal.
pub(crate) fn spill(
    setup: &Setup,
    resident: &Resident,
    spills: &mut Spills,
    spill: &mut Spill,
    ws: &mut Workspace,
    meter: &mut Meter,
) -> Result<Option<SpillIo>, Error> {
    while spill.written < resident.table.len() {
        let goes = place(setup, resident.held, &spills.blocks, spill.run);
        if let Place::Ask(extra) = goes {
            return Ok(Some(SpillIo::KeepBlocks { extra }));
        }
        let (len, groups) = put_block(setup, resident, spills, spill, ws)?;
        let spilled = &mut meter.stats.spill;
        spilled.spilled.records += groups as u64;
        spilled.spilled.bytes += len as u64;
        if let Place::Host = goes {
            return Ok(Some(SpillIo::Write { len, groups }));
        }
        spill.run = keep(&mut spills.blocks, spill.run, &ws.spill[..len])?;
        spill.written += groups;
        spilled.in_memory += len as u64;
    }
    Ok((spill.run.memory < spill.run.bytes).then_some(SpillIo::Seal))
}

/// Put the next block of resident groups, by partition, each partition's first block after its
/// segment's header, in the spill buffer: its bytes, and its groups.
// Out of the step machine, as [`run::next`] is.
#[inline(never)]
fn put_block(
    setup: &Setup,
    resident: &Resident,
    spills: &mut Spills,
    spill: &Spill,
    ws: &mut Workspace,
) -> Result<(usize, usize), Error> {
    let (s, table) = (&setup.config.schema, &resident.table);
    let Spill { run, written, .. } = *spill;
    let p = partition_at(&spills.writing.bounds, written);
    let at = match written == spills.writing.bounds[p] {
        true => {
            spills.writing.starts[p] = run.bytes;
            put_header(s, ws, spills.partitions[spill.target.first + p].newest)
        }
        false => 0,
    };
    let (room, columns) = (room(&setup.config), s.columns().columns());
    let widths = &ws.widths[WRITE * columns..][..columns];
    let shape = s.run_shape(widths);
    let ids = &resident.order[written..spills.writing.bounds[p + 1]];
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
    let place = run.bytes + at as u64 - spills.writing.starts[p];
    let len = at + run::finish(block, place, shape, fill, &mut ws.encoded);
    Ok((len, groups))
}

/// `spill`'s run is sealed: make each partition's segment of it the partition's newest, release
/// the groups it holds, and go on.
pub(crate) fn sealed(r: &mut Reducer, spill: Spill) -> Result<Phase, Error> {
    let Spill { run, target, .. } = spill;
    r.meter.stats.spill.peak_run_bytes += run.bytes - run.memory;
    let writing = &r.spills.writing;
    let (bounds, mut end) = (&writing.bounds, run.bytes);
    for p in (0..FAN).rev().filter(|&p| bounds[p] < bounds[p + 1]) {
        let offset = writing.starts[p];
        let partition = &mut r.spills.partitions[target.first + p];
        partition.newest = Some(Segment {
            run: run.id,
            offset,
            bytes: end - offset,
            memory: run.memory,
        });
        partition.bytes += end - offset;
        partition.shared = partition.shared.and(writing.shared[p]);
        end = offset;
    }
    clear(&mut r.resident.table);
    // Only the receiving reducer's first spill gives anything back: from it on, a receiving
    // table grows no further than `most_held` (`receiving_room`).
    if let (Source::Streams(_), Then::Fill) = (&r.source, spill.then) {
        give_back(&r.setup, &mut r.resident, &mut r.spills.blocks)?;
    }
    if let Some(w) = spill.widen {
        refit(&r.setup, &mut r.resident, &mut r.meter, w)?;
    }
    let find = match (&mut r.source, spill.then) {
        (Source::Streams(from), Then::Fill) => {
            from.intake = bypass::next(from.intake, bypass::RECEIVING);
            from.intake.find()
        }
        _ => Find::ByKey,
    };
    r.resident.table.set_find(find);
    Ok(match spill.then {
        Then::Fill => Phase::Filling {
            target: Some(target),
            io: None,
        },
        Then::Finish => rebuild_split(r, target),
    })
}

/// The source's groups are all in the partitions of `target`: rebuild them.
fn rebuild_split(r: &mut Reducer, target: Target) -> Phase {
    let written = &mut r.spills.partitions[target.first..][..FAN];
    settle_folds(written, ends(&r.source));
    next_partition(r)
}

/// Rebuild the next partition that holds segments, the last created first, so that a split
/// partition's children come before the partitions after it, from its newest segment; once
/// none is left, close.
fn next_partition(r: &mut Reducer) -> Phase {
    while let Some(p) = r.spills.partitions.pop() {
        let Some(segment) = p.newest else {
            continue;
        };
        r.meter.stats.spill.rebuilt += 1;
        r.source = Source::Partition(Rebuild {
            shared: p.shared,
            split: p.split,
            fold: p.fold,
            bytes: p.bytes,
            read: 0,
            segment,
            open: None,
            cursor: run::Cursor::default(),
            decoded: (0, 0),
            next: 0,
        });
        return Phase::Filling {
            target: None,
            io: None,
        };
    }
    Phase::Closing(None)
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
    Run {
        id,
        bytes: 0,
        memory: 0,
        refused: false,
    }
}

/// Words of the resident groups' order a group: while spilling, its id and its partition; while
/// folding pairs, a pair's group and a group's pairs.
pub(crate) const ORDER_WORDS: usize = 2;
