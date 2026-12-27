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
//! output as one that never spilled is ([`crate::machine`]). Every group of a partition is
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
//! (group, value) pairs partition by their group's hash ([`Split::Groups`]): a partition holds
//! every pair of its groups, which fold as an unspilled table's do, and outputs those groups.
//! Only that partitioning decides which partition outputs a group. When a rebuild splits its
//! partition, the pairs of one group, the heaviest then ([`Target::Groups`]), go instead to 16
//! partitions of their own by the pairs' own hash ([`Split::Keys`]), which parts one group's
//! values, not its ownership: kept with other groups, they would be written again at every
//! split. A receiving reducer's spills part none: what they write may never split. Those
//! partitions carry one folded group, which the last of them rebuilt that holds a segment ends
//! ([`Fold`], `settle_folds`). A group other than the carried one in such a partition fails the
//! reducer. Pairs of no group parts are all of one group from the start. See
//! `docs/partitioned-spill.md`.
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

use core::ops::Range;

use crate::agg::{self, Agg};
use crate::key;
use crate::pack::MAX_FIXED;
use crate::run::{self, Segment, Shape};
use crate::schema::{group_hash, Keys, Schema};
use crate::table::{clear, upsert, Batch, Consumed, GroupTable, Part};
use crate::{
    filled, oom, Charge, Common, Config, ConfigError, Error, Resident, Run, Scratch, Spill,
    SpillWait,
};

pub(crate) mod blocks;
mod output;
mod rebuild;
mod stats;

pub(crate) use blocks::{block_budget, blocks_bytes, unused_grant, Blocks};
use blocks::{keep, place, Place};
use output::hold;
pub(crate) use output::{cut_groups, fold, fold_one, output_done, send};
pub(crate) use rebuild::{projected, read_done, rebuild, Read, Rebuilt};
pub use stats::{SpillStats, Volume};

/// Partitions a hash's digit splits groups into: one a value of it.
const FAN: usize = 1 << BITS;
/// The most partitions a spill writes: those of the groups' digit, and of the values' of the
/// heaviest group ([`Target::Groups`]).
const PARTS: usize = 2 * FAN;
/// Bits of a digit.
const BITS: u32 = 4;
/// Levels a 32-bit half of a hash gives digits for.
const HALF: u8 = 32 / BITS as u8;
/// The deepest level: two halves, the key hash's low one and a second hash's.
const MAX_LEVEL: u8 = 2 * HALF;

/// How a spill splits groups: by the digit at `level` of a hash, the first level's digit the top
/// 4 bits of its low half.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Split {
    /// Pairs, by the hash of their group part.
    Groups { level: u8 },
    /// By the hash each key carries: groups, or pairs of one group, whose fold ends so.
    Keys { level: u8, fold: Fold },
}

impl Split {
    fn level(self) -> u8 {
        match self {
            Split::Groups { level } | Split::Keys { level, .. } => level,
        }
    }
}

/// Whether a partition's last folded group is put once it is output, or goes on folding into
/// the next partition's: the partitions of one group's pairs, all but the last rebuilt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Fold {
    Ends,
    Continues,
}

/// The table has no room in `part`, and gets none: whether it made some without a spill. One
/// group out of sketch room drops its dead sketch bytes: spilled, its contributions would meet
/// again in one partition, which no split parts. `sketch_bytes` holds a row's longest sketches
/// twice, so the group then takes any row.
pub(crate) fn repacked(r: &mut Common, part: Part) -> Result<bool, Error> {
    let (table, aggs) = (&mut r.resident.table, r.setup.config.schema.aggs());
    match (part, table.len()) {
        (Part::Sketches, 1) => repack(table, &mut r.scratch, aggs),
        _ => Ok(false),
    }
}

/// Put `table`'s one group, of `aggs`, in again, its sketches end to end from the arena's
/// start: whether that freed any bytes.
fn repack(table: &mut GroupTable, scratch: &mut Scratch, aggs: &[Agg]) -> Result<bool, Error> {
    let (used, key, hash) = (table.sketches().len(), table.key(0), table.hash(0));
    let Scratch {
        ids, held, record, ..
    } = scratch;
    let len = key.len();
    held.key[..len].copy_from_slice(key);
    table.row(0, record);
    hold(aggs, held, hash, record, table.sketches())?;
    clear(table);
    let batch = Batch {
        key_offsets: &[0, len as u32],
        keys: &held.key[..len],
        hashes: &[hash],
        rows: &held.row,
        sketches: held.sketches.bytes(),
    };
    match upsert(table, batch, ids) {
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
    match receiving(s) {
        Split::Groups { .. } => FAN + (PARTS - 1) * rebuilds + by_key,
        Split::Keys { .. } => FAN + by_key,
    }
}

/// What a reducer has spilled and not yet read back, and the buffers it writes and reads it by.
pub(crate) struct Spills {
    /// Spilled blocks kept in memory.
    pub blocks: Blocks,
    pub writing: Writing,
    pub reading: Reading,
    /// Partitions spilled and not yet output, the next to rebuild last: allocated at its most
    /// at the first spill ([`most_partitions`]).
    partitions: Vec<Partition>,
    /// Runs begun, the next one's id.
    runs: u64,
    segments: Segments,
}

/// The block a spill writes, which stays until the host has it.
pub(crate) struct Writing {
    /// A block, after its segment's header for a segment's first. Empty until the first spill.
    pub bytes: Box<[u8]>,
    /// The widths of the run's columns, a byte each ([`crate::columns::Columns::gather`]), from
    /// its first block to its last.
    pub widths: Box<[u8]>,
}

/// The block a rebuild reads, at its [`run::Cursor`], which stays until every group of it is in
/// the table, through any growth or spill that takes.
pub(crate) struct Reading {
    /// The read buffer, holding a segment's header and a longest block. Empty until the first
    /// rebuild.
    pub bytes: Box<[u8]>,
    /// An LZ4 block, decoded: a longest block. Empty until the first spill.
    pub unzipped: Box<[u8]>,
    /// The widths of the segment's columns, a byte each, as its header describes them.
    pub widths: Box<[u8]>,
}

impl Spills {
    pub(crate) fn new(s: &Schema) -> Result<Self, ConfigError> {
        let columns = s.columns().columns();
        Ok(Self {
            blocks: Blocks::default(),
            writing: Writing {
                bytes: Box::default(),
                widths: filled(columns, 0)?,
            },
            reading: Reading {
                bytes: Box::default(),
                unzipped: Box::default(),
                widths: filled(columns, 0)?,
            },
            partitions: Vec::new(),
            runs: 0,
            segments: Segments::default(),
        })
    }

    /// Whether any run was begun: whether the streams' groups have spilled.
    pub(crate) fn spilled(&self) -> bool {
        self.runs > 0
    }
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
/// links the one before.
pub(crate) struct Partition {
    newest: Option<Segment>,
    /// Bytes of its segments, summed: how much its rebuild reads.
    bytes: u64,
    holds: Holds,
}

/// What a partition holds, and the level a spill while it is rebuilt splits it at.
#[derive(Clone, Copy)]
enum Holds {
    /// Every pair of its groups.
    Groups { level: u8 },
    /// Groups, or pairs of one group, whose fold ends so.
    Keys { level: u8, fold: Fold },
}

/// Where a source's spills put its groups: in partitions its first creates, parting them by the
/// split, and the rest write too.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Parts {
    Unwritten(Split),
    Written(Target),
}

/// The partitions the spills of the receiving reducer, or of a partition's rebuild, write: from
/// `first` in [`Spills::partitions`], 16 by the digit at `level`.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Target {
    /// As [`Split::Groups`] says; then, with a `heavy` group, 16 more of its pairs alone, by the
    /// first digit of their own hash. The group, by the hash of its group part, is settled as the
    /// partitions are created, so that every spill puts its pairs in the same ones: whichever it
    /// is, each group's pairs meet, and it decides only what is spilled again.
    Groups {
        first: usize,
        level: u8,
        heavy: Option<u64>,
    },
    /// As [`Split::Keys`] says.
    Keys { first: usize, level: u8, fold: Fold },
}

impl Target {
    /// The partitions from `first` that `split` parts groups by, `heavy` beside them.
    fn of(split: Split, first: usize, heavy: impl FnOnce(u8) -> Option<u64>) -> Self {
        match split {
            Split::Groups { level } => Target::Groups {
                first,
                level,
                heavy: heavy(level),
            },
            Split::Keys { level, fold } => Target::Keys { first, level, fold },
        }
    }

    fn first(self) -> usize {
        match self {
            Target::Groups { first, .. } | Target::Keys { first, .. } => first,
        }
    }

    fn partitions(self) -> usize {
        match self {
            Target::Groups { heavy: Some(_), .. } => PARTS,
            Target::Groups { heavy: None, .. } | Target::Keys { .. } => FAN,
        }
    }

    /// How the source's own pairs fold: one of whole groups ends each.
    fn fold(self) -> Fold {
        match self {
            Target::Groups { .. } => Fold::Ends,
            Target::Keys { fold, .. } => fold,
        }
    }

    /// Those of them, by place, that part one group's values when they part pairs: all, or the
    /// heavy group's.
    fn of_one_group(self) -> Range<usize> {
        match self {
            Target::Groups { .. } => FAN..self.partitions(),
            Target::Keys { .. } => 0..FAN,
        }
    }
}

/// The partition being rebuilt, and the place of its reader: in `segment`, `open` once its header
/// is read. The groups of the block the cursor is at go through [`Common::decoded`].
#[derive(Clone, Copy)]
pub(crate) struct Rebuild {
    /// Bytes of the partition's segments, and those read so far.
    pub bytes: u64,
    pub read: u64,
    segment: Segment,
    open: Option<Open>,
    cursor: run::Cursor,
}

/// What a segment's header says: its groups' shape, and the partition's segment before it.
#[derive(Clone, Copy)]
struct Open {
    shape: Shape,
    previous: Option<Segment>,
}

/// The split of a receiving reducer's spills: pairs by their group, unless they have no group
/// parts.
fn receiving(s: &Schema) -> Split {
    match s.keys() {
        Keys::Pairs { .. } if s.group_layout().fixed() > 0 => Split::Groups { level: 1 },
        _ => Split::Keys {
            level: 1,
            fold: Fold::Ends,
        },
    }
}

/// Where the streams' groups spill: in the first partitions there are, once any did.
pub(crate) fn of_streams(r: &Common) -> Parts {
    let split = receiving(&r.setup.config.schema);
    match r.spills.spilled() {
        false => Parts::Unwritten(split),
        true => Parts::Written(Target::of(split, 0, |_| None)),
    }
}

/// Start a spill of the resident groups, creating the partitions it writes when it is its
/// source's first.
pub(crate) fn start(r: &mut Common, parts: Parts) -> Result<Spill, Error> {
    // The first spill allocates the spill block, the LZ4 buffers and the list of partitions:
    // a reducer that never spills never holds them.
    if r.spills.writing.bytes.is_empty() {
        let room = room(&r.setup.config);
        r.spills.writing.bytes = filled(r.setup.config.io_bytes, 0).map_err(oom)?;
        r.scratch.zipped = filled(run::zip_bytes(room), 0).map_err(oom)?;
        r.spills.reading.unzipped = filled(room, 0).map_err(oom)?;
        let most = most_partitions(&r.setup.config.schema);
        r.spills.partitions.try_reserve_exact(most).map_err(oom)?;
    }
    r.meter.charge(Charge::Finalize);
    let schema = &r.setup.config.schema;
    let target = match parts {
        Parts::Written(target) => target,
        Parts::Unwritten(split) => {
            // Every source but the streams, which spill first, is a partition split again.
            r.meter.stats.spill.split += u64::from(r.spills.spilled());
            open_partitions(schema, split, &r.resident.table, &mut r.spills)?
        }
    };
    r.spills.segments = order_by_partition(&mut r.resident, schema, target);
    let widths = &mut r.spills.writing.widths;
    r.resident.table.states().widths(widths);
    r.meter.stats.spill.spilled.runs += 1;
    Ok(Spill {
        run: new_run(&mut r.spills),
        written: 0,
        target,
    })
}

/// Create the partitions of a source's groups, by `split`, after those still to rebuild; `t` holds
/// the first of the groups to spill.
fn open_partitions(
    s: &Schema,
    split: Split,
    t: &GroupTable,
    spills: &mut Spills,
) -> Result<Target, Error> {
    let first = spills.partitions.len();
    let target = Target::of(split, first, |level| match spills.spilled() {
        true => heaviest(t, s, level),
        false => None,
    });
    // The pairs of one group, which no hash of their group splits, are the heavy group's.
    if split.level() > MAX_LEVEL && target.partitions() == FAN {
        return Err(Error::Internal(
            "more groups than the table holds share 64 bits of hash",
        ));
    }
    // Allocated at its most: a push past it would grow it while the table is full.
    if first + target.partitions() > spills.partitions.capacity() {
        return Err(Error::Internal("more partitions than a hash parts"));
    }
    // Pairs split by their own hash leave one group's pairs in several partitions: which of
    // them ends its fold is settled once they are written ([`settle_folds`]).
    let fold = match s.pairs() {
        true => Fold::Continues,
        false => Fold::Ends,
    };
    for place in 0..target.partitions() {
        let holds = match target {
            Target::Groups { level, .. } if place < FAN => Holds::Groups { level: level + 1 },
            Target::Groups { .. } => Holds::Keys { level: 2, fold },
            Target::Keys { level, .. } => Holds::Keys {
                level: level + 1,
                fold,
            },
        };
        spills.partitions.push(Partition {
            newest: None,
            bytes: 0,
            holds,
        });
    }
    Ok(target)
}

/// The group whose pairs a rebuild whose table `t` opens a split by group at `level` parts by
/// their own hash, by the hash of its group part: one that has a sixteenth of the pairs more than
/// the other groups of its digit do, the most so of any, if there is one. Kept whole, its pairs
/// would be spilled again at each split until no other group were beside them.
fn heaviest(t: &GroupTable, s: &Schema, level: u8) -> Option<u64> {
    // Each digit's majority vote: a group with more pairs than all others wins by at least what
    // it has more.
    let mut votes = [(0, 0); FAN];
    for id in 0..t.len() {
        let group = group_hash(s, t.key(id));
        let hash = level_hash(t, s, id, Split::Groups { level }, group);
        let (leader, lead) = &mut votes[digit(hash, level)];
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
    match target {
        Target::Keys { level, fold, .. } => {
            let hash = level_hash(t, s, id, Split::Keys { level, fold }, t.hash(id));
            digit(hash, level)
        }
        Target::Groups { level, heavy, .. } => {
            let group = group_hash(s, t.key(id));
            match heavy == Some(group) {
                true => FAN + digit(t.hash(id), 1),
                false => {
                    let hash = level_hash(t, s, id, Split::Groups { level }, group);
                    digit(hash, level)
                }
            }
        }
    }
}

/// The hash `split`'s level takes its digit of, for group `id`: `carried`, that of its key or
/// group part, or past the first half's levels a second one.
#[inline]
fn level_hash(t: &GroupTable, s: &Schema, id: usize, split: Split, carried: u64) -> u64 {
    match split.level() {
        ..=HALF => carried,
        _ => rehashed(s, t.key(id), split),
    }
}

/// The digit of `hash` at `level`.
#[inline]
fn digit(hash: u64, level: u8) -> usize {
    let level = u32::from((level - 1) % HALF + 1);
    ((hash as u32) >> (32 - BITS * level)) as usize % FAN
}

/// Past the first half's levels, a second hash of the key `stored`, or of its group part when
/// `split` is by group. Out of line: the first half's levels, which most groups take, unpack
/// nothing, so they never clear a key-sized buffer.
#[inline(never)]
fn rehashed(s: &Schema, stored: &[u8], split: Split) -> u64 {
    let mut unpacked = [0; MAX_FIXED];
    match split {
        Split::Keys { .. } => key::rehash(s.packing().unpack(stored, &mut unpacked)),
        Split::Groups { .. } => key::rehash(group_of(s, stored, &mut unpacked)),
    }
}

/// The partition of the group at `written` in the resident groups' order.
fn partition_at(bounds: &[usize; PARTS + 1], written: usize) -> usize {
    bounds.partition_point(|&start| start <= written) - 1
}

/// Keep blocks of `spill` in memory until its next step is the host's, and say what: to write a
/// block, to grant room to keep one, or to seal the run once all are written. None when the host
/// holds nothing of the run, so has nothing to seal.
pub(crate) fn spill(r: &mut Common, spill: &mut Spill) -> Result<Option<SpillWait>, Error> {
    r.meter.charge(Charge::Other);
    while spill.written < r.resident.table.len() {
        let goes = place(&r.setup, r.resident.held, &r.spills.blocks, spill.run);
        if let Place::Ask(extra) = goes {
            return Ok(Some(SpillWait::KeepBlocks { extra }));
        }
        let (len, groups) = put_block(r, spill)?;
        let spilled = &mut r.meter.stats.spill;
        spilled.spilled.records += groups as u64;
        spilled.spilled.bytes += len as u64;
        if let Place::Host = goes {
            return Ok(Some(SpillWait::Write { len, groups }));
        }
        spill.run = keep(
            &mut r.spills.blocks,
            spill.run,
            &r.spills.writing.bytes[..len],
        )?;
        spill.written += groups;
        spilled.in_memory += len as u64;
    }
    Ok((spill.run.memory < spill.run.bytes).then_some(SpillWait::Seal))
}

/// Put the next block of resident groups, by partition, each partition's first block after its
/// segment's header, in the spill buffer: its bytes, and its groups.
fn put_block(r: &mut Common, spill: &Spill) -> Result<(usize, usize), Error> {
    let (s, table) = (&r.setup.config.schema, &r.resident.table);
    let (spills, scratch) = (&mut r.spills, &mut r.scratch);
    let Spill { run, written, .. } = *spill;
    let p = partition_at(&spills.segments.bounds, written);
    let at = match written == spills.segments.bounds[p] {
        true => {
            spills.segments.starts[p] = run.bytes;
            let previous = spills.partitions[spill.target.first() + p].newest;
            put_header(s, &mut spills.writing, previous, &mut scratch.state)
        }
        false => 0,
    };
    let room = room(&r.setup.config);
    let widths = &spills.writing.widths;
    let shape = s.run_shape(widths);
    let ids = &r.resident.order[written..spills.segments.bounds[p + 1]];
    let (groups, key_bytes) = fitting(table, s, shape, room, ids, &mut scratch.record);
    // A block holds a longest group, so every write takes at least one.
    if groups == 0 {
        return Err(Error::Internal("a group does not fit an empty block"));
    }
    let (ids, block) = (&ids[..groups], &mut spills.writing.bytes[at..at + room]);
    let mut fill = run::Fill::new(groups, key_bytes);
    let keys = run::keys_mut(block, shape, fill);
    let key_len = table.put_keys(ids.iter().copied(), keys.ends, keys.bytes, keys.hashes);
    debug_assert_eq!(key_len, keys.bytes.len());
    if shape.sketches > 0 {
        for &id in ids {
            table.row(id as usize, &mut scratch.record);
            let held = agg::row_held(s.aggs(), &scratch.record, table.sketches());
            run::put_sketches(block, shape, &mut fill, held);
        }
    }
    for c in 0..widths.len() {
        let region = run::column_mut(block, shape, widths, groups, c);
        table.states().gather(c, ids, region);
    }
    let place = run.bytes + at as u64 - spills.segments.starts[p];
    let len = at + run::finish(block, place, shape, fill, &mut scratch.zipped);
    Ok((len, groups))
}

/// `spill`'s run is sealed: make each partition's segment of it the partition's newest, and
/// release the groups it holds.
pub(crate) fn commit(r: &mut Common, spill: &Spill) {
    let (run, target) = (spill.run, spill.target);
    r.meter.stats.spill.peak_run_bytes += run.bytes - run.memory;
    let segments = &r.spills.segments;
    let (bounds, mut end) = (&segments.bounds, run.bytes);
    for p in (0..target.partitions())
        .rev()
        .filter(|&p| bounds[p] < bounds[p + 1])
    {
        let offset = segments.starts[p];
        let partition = &mut r.spills.partitions[target.first() + p];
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
}

/// The source's groups are all in the partitions of `target`. Those that part one group's pairs
/// by their own hash fold one group: the last of them rebuilt, the first that holds any segment,
/// ends it as the source does. An empty one is never rebuilt, so it cannot.
pub(crate) fn settle_folds(spills: &mut Spills, target: Target) {
    let parts = &mut spills.partitions[target.first()..][target.of_one_group()];
    let last = parts.iter_mut().find(|p| p.newest.is_some());
    if let Some(Holds::Keys { fold, .. }) = last.map(|p| &mut p.holds) {
        if *fold == Fold::Continues {
            *fold = target.fold();
        }
    }
}

/// The next partition to rebuild that holds segments, from its newest, and where its own spills
/// go. The last created comes first, so that a split partition's children come before the
/// partitions after it. A group [`Common::folded`] still holds goes on in the partitions of its
/// own pairs alone.
pub(crate) fn next_partition(r: &mut Common) -> Result<Option<(Rebuild, Parts)>, Error> {
    while let Some(p) = r.spills.partitions.pop() {
        let Some(segment) = p.newest else {
            continue;
        };
        r.meter.stats.spill.rebuilt += 1;
        let split = match p.holds {
            Holds::Groups { .. } if r.folded.key_len.is_some() => {
                return Err(Error::Internal("a group folds on into whole ones"))
            }
            Holds::Groups { level } => Split::Groups { level },
            Holds::Keys { level, fold } => Split::Keys { level, fold },
        };
        let rebuild = Rebuild {
            bytes: p.bytes,
            read: 0,
            segment,
            open: None,
            cursor: run::Cursor::default(),
        };
        return Ok(Some((rebuild, Parts::Unwritten(split))));
    }
    Ok(None)
}

/// Write a segment's header, linking its partition's `previous` segment, at the widths of the
/// run being written, at the start of the spill block; its length. `state` holds the columns'
/// description meanwhile.
fn put_header(
    s: &Schema,
    writing: &mut Writing,
    previous: Option<Segment>,
    state: &mut [u8],
) -> usize {
    // `state` holds a row's words, and a column takes at least one.
    let description = &mut state[..2 * s.columns().columns()];
    s.columns().describe(&writing.widths, description);
    run::put_header(&mut writing.bytes, s.run_key(), previous, description)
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

/// Whether a partition's groups are still to rebuild.
#[cfg(debug_assertions)]
pub(crate) fn unread(spills: &Spills) -> bool {
    spills.partitions.iter().any(|p| p.newest.is_some())
}

/// The partitions a source's spills write are the last created, and there are none before its
/// first.
#[cfg(debug_assertions)]
pub(crate) fn check_parts(spills: &Spills, parts: Parts) {
    if let Parts::Written(target) = parts {
        let end = target.first() + target.partitions();
        assert_eq!(end, spills.partitions.len(), "not the last");
    }
}
