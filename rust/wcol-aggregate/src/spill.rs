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
//! A grouped reducer's receiving table, once it holds a few thousand groups, appends each row as
//! a group of its own, looking no key up ([`Find::Append`]): it holds a key in as many groups as
//! rows brought it, which spill to the same partition and so combine in its rebuild, which
//! always finds groups by key. It spills them at a stage of 64k rows ([`crate::STAGE`]), so the
//! receiving reducer partitions its rows as they arrive, and each partition's rebuild first
//! sizes the table for the records it holds.
//!
//! Once the streams end, a receiving table that appended and never spilled is rebuilt where it
//! lies ([`rebuild_resident`]): its rows are ordered by partition as a spill orders them, and
//! each partition's are upserted, a slice at a time, into a table sized for that partition's
//! rows beside it, then output. One partition holds them all when that table is small enough to
//! stay in cache. One that never appended is output as it is. Otherwise the resident groups
//! spill too, and each partition is rebuilt in the emptied table, one at a time: its segments
//! read back a block at a time through one buffer, their groups upserted as an input frame's
//! are, with the hashes they carry, and the table output as one that never spilled is
//! ([`output_table`]). Every group of a partition is complete, its every spill being in that
//! partition, so each group is output once.
//!
//! A partition may hold more groups than the table. Its rebuild then fills the table, which
//! grows as a receiving table does, up to the config's size, and when it can grow no more,
//! spills: the partition splits 16 ways by the next digit. Its rebuild goes on, each later
//! spill splitting it the same way; once its segments are read, the resident groups spill too,
//! and its 16 children are rebuilt in turn, before the partitions after it. Each level takes
//! the next 4 bits: 8 levels take the low half of the hash, whose high half picks the reducer,
//! and 8 more a second hash of the key ([`key::rehash`]). Groups split apart unless 64 bits of
//! their hashes collide, which fails the reducer rather than loop.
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
//! A ranked output is cut a partition at a time, as a table that never spilled is ([`rank`]): a
//! reducer outputs up to the rank's groups a partition, which the finaliser cuts again.
//!
//! A block [`run::next`] calls corrupt (one longer than the buffer holds, a check that does not
//! match, key or sketch bytes not framed as a segment's, or a segment that ends partway through
//! a block) fails the job before any of its groups is used.

use crate::agg::{self, merge_row, Agg, AggError};
use crate::bytes::copy_short;
use crate::columns::Widen;
use crate::fold;
use crate::frame;
use crate::key;
use crate::pack::{Packing, MAX_FIXED};
use crate::rank;
use crate::run::{self, Next, Segment, Shape};
use crate::schema::{folded_key_hash, group_hash, Keys, Schema};
use crate::stream::HEADER_BYTES;
use crate::table::{
    clear, retain_counts, retain_ids, upsert, Batch, Consumed, Find, GroupTable, Part,
};
use crate::{
    filled, held, issue, make_room, output, refit, table_rows, upserted, vec_with, Charge, Error,
    Group, Growth, Io, Pass, Phase, Reducer, Run, Sink, Source, Stage, Then,
};
use core::{mem, ops::Range};

/// What a reducer's spill moved, counted as each write and read is issued: a failed one fails
/// the job, so nothing counted is undone.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SpillStats {
    /// Runs spilled from the table: the groups written to them and their bytes.
    pub spilled: Volume,
    /// Segments rebuilds read (as `runs`): the groups taken from them and the bytes read.
    pub read: Volume,
    /// Spills started because the host refused to grow the table.
    pub refused: Triggers,
    /// Spills started because the table was already at its planned size. The rest of
    /// `spilled.runs` are the groups resident once the streams end, or once a partition that
    /// split is read.
    pub at_size: Triggers,
    /// Bytes of spilled blocks kept in memory rather than written to the host, within
    /// `spilled.bytes`.
    pub in_memory: u64,
    /// Partitions rebuilt.
    pub rebuilt: u64,
    /// Partitions that filled the table while rebuilt, and split.
    pub split: u64,
    /// The bytes this reducer's sealed runs hold on the host, which keeps them until the task
    /// ends. Summed across reducers, what they held at once.
    pub peak_run_bytes: u64,
}

/// Spills, by what the full table needed: room for more groups, key bytes or sketch bytes, or a
/// wider state column.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Triggers {
    pub groups: u64,
    pub keys: u64,
    pub sketches: u64,
    pub widen: u64,
}

impl Triggers {
    pub fn total(&self) -> u64 {
        self.groups + self.keys + self.sketches + self.widen
    }

    /// The spills for want of the table's `part`.
    pub(crate) fn of(&mut self, part: Part) -> &mut u64 {
        match part {
            Part::Groups => &mut self.groups,
            Part::Keys => &mut self.keys,
            Part::Sketches => &mut self.sketches,
        }
    }

    fn absorb(&mut self, other: Self) {
        self.groups += other.groups;
        self.keys += other.keys;
        self.sketches += other.sketches;
        self.widen += other.widen;
    }
}

/// Runs, groups (`records`) and bytes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Volume {
    pub runs: u64,
    pub records: u64,
    pub bytes: u64,
}

impl SpillStats {
    pub fn absorb(&mut self, other: Self) {
        self.spilled.absorb(other.spilled);
        self.read.absorb(other.read);
        self.refused.absorb(other.refused);
        self.at_size.absorb(other.at_size);
        self.in_memory += other.in_memory;
        self.rebuilt += other.rebuilt;
        self.split += other.split;
        self.peak_run_bytes += other.peak_run_bytes;
    }
}

impl Volume {
    fn absorb(&mut self, other: Self) {
        self.runs += other.runs;
        self.records += other.records;
        self.bytes += other.bytes;
    }
}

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

/// Spilled blocks kept in memory, in the order written, so by run and offset, each its own
/// length; the bytes they hold, and those the host granted to keep them and their list, which
/// stay with the reducer.
#[derive(Default)]
pub(crate) struct Blocks {
    kept: Vec<Kept>,
    held: usize,
    pub(crate) granted: usize,
    /// The host refused bytes for the run being written: the rest of it goes to the host.
    pub(crate) refused: bool,
}

/// A block kept in memory, and where it lies in its run.
type Kept = ((u64, u64), Box<[u8]>);

/// Where a run's next block goes.
#[derive(Clone, Copy)]
enum Place {
    Memory,
    Host,
    /// Memory once the host grants these bytes more.
    Ask(usize),
}

/// [`Config::block_memory`] is shared by the blocks kept in memory and the tables past the
/// config's size (`most_held`), the table and a resident one, so that they stay within
/// [`Reducer::bytes_for`] together: what it leaves the blocks when the tables hold `held`.
///
/// [`Config::block_memory`]: crate::Config::block_memory
fn block_budget(r: &Reducer, held: usize) -> usize {
    let past = held.saturating_sub(r.dims.most_held);
    r.config.block_memory.saturating_sub(past)
}

/// The bytes a resident table and its order hold: none unless the receiving table never
/// spilled and is being rebuilt where it lies.
pub(crate) fn resident_held(r: &Reducer) -> usize {
    r.resident.as_ref().map_or(0, |resident| resident.held)
}

/// Where a run's next block goes: memory, while the bytes granted hold a spill block more and
/// the list's room for it ([`list_bytes`]); short of them, ask the host for twice what it
/// granted, as the table grows, up to what [`block_budget`] leaves past the table;
/// past that, or refused, the host. Nothing a spill does frees a kept block, and a refusal
/// holds for the rest of the run, so once a block goes to the host the rest of its run does:
/// the host holds a suffix of each run.
fn place(r: &Reducer) -> Place {
    let most = block_budget(r, r.held + resident_held(r));
    let (io, b) = (r.config.io_bytes, &r.blocks);
    let need = b
        .held
        .saturating_add(io)
        .saturating_add(list_bytes(&b.kept));
    if b.refused || need > most {
        return Place::Host;
    }
    match need <= b.granted {
        true => Place::Memory,
        false => Place::Ask(b.granted.max(io).min(most - b.granted)),
    }
}

/// The bytes the kept blocks and their list hold.
pub(crate) fn blocks_bytes(b: &Blocks) -> usize {
    b.held + b.kept.capacity() * size_of::<Kept>()
}

/// The bytes the host granted for blocks that the kept blocks and their list no longer hold:
/// those a rebuild read.
pub(crate) fn unused_grant(b: &Blocks) -> usize {
    b.granted.saturating_sub(blocks_bytes(b))
}

/// The bytes the list of kept blocks holds while it takes one more: its buffer, and when that
/// is full, the one it grows to ([`more_kept`]) beside it.
fn list_bytes(kept: &Vec<Kept>) -> usize {
    let (len, capacity) = (kept.len(), kept.capacity());
    let grown = match len < capacity {
        true => 0,
        false => capacity + more_kept(capacity),
    };
    (capacity + grown) * size_of::<Kept>()
}

/// Entries a full list of kept blocks of `capacity` grows by: it doubles, from 4.
fn more_kept(capacity: usize) -> usize {
    capacity.max(4)
}

/// The group the pairs of a segment that split by their group share: none yet, one (the hash
/// of its group part), or more than one; or `Many` for any other segment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Shared {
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

/// The table has no room in `part` for its next row, and gets none: spill it, and go on as
/// `then`. One group out of sketch room drops its dead sketch bytes instead: spilled, its
/// contributions would meet again in one partition, which no split parts. `sketch_bytes` holds
/// a row's longest sketches twice, so the group then takes any row.
pub(crate) fn no_room(r: &mut Reducer, part: Part, then: Then) -> Result<(), Error> {
    match (part, r.table.len()) {
        (Part::Sketches, 1) if repack(r)? => Ok(()),
        _ => start_spill(r, then, None),
    }
}

/// Put the table's one group in again, its sketches end to end from the arena's start: whether
/// that freed any bytes.
fn repack(r: &mut Reducer) -> Result<bool, Error> {
    let (ws, table, aggs) = (&mut r.ws, &mut r.table, r.config.schema.aggs());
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

/// Groups spilled and not yet output, all of one partition: its newest segment, whose header
/// links the one before, or its rows in a resident table, a range of its order; what its
/// segments hold; what group its segments' or rows' pairs share; how a spill while it is
/// rebuilt splits it; and how its folded group ends.
pub(crate) struct Partition {
    newest: Option<Segment>,
    resident: Range<usize>,
    need: Need,
    shared: Shared,
    split: Split,
    fold: Fold,
}

impl Partition {
    fn holds_groups(&self) -> bool {
        self.newest.is_some() || !self.resident.is_empty()
    }
}

/// The records a partition's segments hold, and their key bytes: the most groups and key
/// bytes its rebuild's table holds, as many as its records' keys are distinct.
#[derive(Clone, Copy, Default)]
pub(crate) struct Need {
    pub(crate) records: usize,
    pub(crate) keys: usize,
}

/// The receiving table, which never spilled, while its partitions are rebuilt where its rows
/// lie ([`rebuild_resident`]): its row ids by partition, and the bytes it and they hold, which
/// stay with the reducer.
pub(crate) struct Resident {
    pub(crate) table: GroupTable,
    order: Box<[u32]>,
    held: usize,
}

/// The 16 partitions the spills of the receiving reducer, or of a partition's rebuild, write:
/// from `first` in [`Reducer::partitions`], by digit, split by `split`.
#[derive(Clone, Copy)]
pub(crate) struct Target {
    first: usize,
    split: Split,
}

/// The partition being rebuilt: what its segments' pairs share, how its spills split it, its
/// rows in a resident table not yet applied, and the place of its reader: in `segment`, whose
/// header gives its groups' shape and the segment before it, `previous`, once read. Of the
/// block the cursor is at, groups `decoded` are in the workspace, from `next` not yet applied.
pub(crate) struct Rebuild {
    shared: Shared,
    split: Split,
    resident: Range<usize>,
    pub(crate) need: Need,
    sized: bool,
    segment: Option<Segment>,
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
    // The first spill allocates the spill block and the list of partitions: a reducer that
    // never spills never holds them.
    if r.ws.spill.is_empty() {
        r.ws.spill = filled(r.config.io_bytes, 0).map_err(|_| Error::OutOfMemory)?;
        let most = most_partitions(&r.config.schema);
        r.partitions
            .try_reserve_exact(most)
            .map_err(|_| Error::OutOfMemory)?;
    }
    r.charge(Charge::Finalize);
    let split = match r.target {
        Some(target) => target.split,
        None => open_partitions(r)?,
    };
    order_by_partition(r, split);
    let (columns, ws) = (r.config.schema.columns().columns(), &mut r.ws);
    r.table
        .states()
        .widths(&mut ws.widths[WRITE * columns..][..columns]);
    r.stats.spill.spilled.runs += 1;
    r.phase = Phase::Spilling {
        run: new_run(r),
        written: 0,
        then,
        widen,
    };
    Ok(())
}

/// Create the 16 partitions the spills of the receiving reducer, or of the partition being
/// rebuilt, write, after those still to rebuild, and return their split: the receiving
/// reducer's, or the partition's own, which for one group's pairs is by their own hash. The
/// one of digit 0, rebuilt last, ends as the partition being rebuilt does.
fn open_partitions(r: &mut Reducer) -> Result<Split, Error> {
    // Pairs all of one group, which no hash of their group splits. Groups are told apart by
    // their hashes: two sharing 64 bits in one partition would fold as one, which the output
    // refuses (`fold_run`).
    let split = match &r.rebuild {
        None => receiving(&r.config.schema),
        Some(b) if b.split.by == By::Group && matches!(b.shared, Shared::One(_)) => Split {
            by: By::Key,
            level: 1,
        },
        Some(b) => b.split,
    };
    if split.level > MAX_LEVEL {
        return Err(Error::Internal(
            "more groups than the table holds share 64 bits of hash",
        ));
    }
    r.stats.spill.split += u64::from(r.rebuild.is_some());
    // Pairs split by their own hash leave one group's pairs in several partitions: which of
    // them ends its fold is settled once they are written ([`settle_folds`]).
    let fold = match r.config.schema.pairs() && split.by == By::Key {
        true => Fold::Continues,
        false => Fold::Ends,
    };
    let first = r.partitions.len();
    // Allocated at its most: a push past it would grow it while the table is full.
    if first + FAN > r.partitions.capacity() {
        return Err(Error::Internal("more partitions than a hash parts"));
    }
    for _ in 0..FAN {
        r.partitions.push(Partition {
            newest: None,
            resident: 0..0,
            need: Need::default(),
            shared: Shared::Empty,
            split: Split {
                level: split.level + 1,
                ..split
            },
            fold,
        });
    }
    r.target = Some(Target { first, split });
    Ok(split)
}

/// The group part of the pair `stored`, unpacked into `out` when packed.
fn group_of<'a>(s: &Schema, stored: &'a [u8], out: &'a mut [u8; MAX_FIXED]) -> &'a [u8] {
    let pair = s.packing().unpack(stored, out);
    &pair[..s.group_layout().len_of(pair)]
}

/// Put the resident group ids in `ws.order` by partition, each partition's in table order, and
/// where each partition's start in `ws.bounds`, and what its pairs share in `ws.shared`; each
/// id's digit is held after them meanwhile.
fn order_by_partition(r: &mut Reducer, split: Split) {
    let (t, s, ws) = (&r.table, &r.config.schema, &mut r.ws);
    let n = t.len();
    let (ids, digits) = ws.order[..2 * n].split_at_mut(n);
    let (mut bounds, mut shared) = ([0; FAN + 1], [Shared::Empty; FAN]);
    for (id, digit) in digits.iter_mut().enumerate() {
        let (d, group) = partition_of(t, s, id, split);
        (*digit, bounds[d + 1]) = (d as u32, bounds[d + 1] + 1);
        shared[d] = shared[d].with(group);
    }
    ws.shared = shared;
    for p in 0..FAN {
        bounds[p + 1] += bounds[p];
    }
    let mut at = bounds;
    for (id, &digit) in digits.iter().enumerate() {
        ids[at[digit as usize]] = id as u32;
        at[digit as usize] += 1;
    }
    ws.bounds = bounds;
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

/// The partition of the group at `written` in `ws.order`.
fn partition_at(bounds: &[usize; FAN + 1], written: usize) -> usize {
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
    let len = r.table.len();
    if written == len {
        // A run the host holds nothing of has nothing to seal.
        match run.memory == run.bytes {
            true => sealed(r, run, then, widen)?,
            false => r.phase = Phase::Sealing { run, then, widen },
        }
        return Ok(());
    }
    let goes = place(r);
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
    let p = partition_at(&r.ws.bounds, written);
    let at = match written == r.ws.bounds[p] {
        true => {
            r.ws.starts[p] = run.bytes;
            let target = r.target.ok_or(NO_TARGET)?;
            put_header(r, r.partitions[target.first + p].newest)
        }
        false => 0,
    };
    let (room, columns) = (room(r), r.config.schema.columns().columns());
    let (s, ws, table) = (&r.config.schema, &mut r.ws, &r.table);
    let widths = &ws.widths[WRITE * columns..][..columns];
    let shape = s.run_shape(widths);
    let ids = &ws.order[written..ws.bounds[p + 1]];
    let (groups, key_bytes) = fitting(table, s, shape, room, ids, &mut ws.record);
    // A block holds a longest group, so every write takes at least one.
    if groups == 0 {
        return Err(Error::Internal("a group does not fit an empty block"));
    }
    let (ids, block) = (&ids[..groups], &mut ws.spill[at..at + room]);
    let mut fill = run::Fill::new(groups, key_bytes);
    let keys = run::keys_mut(block, shape, fill);
    let each = ids.iter().map(|&id| id as usize);
    let key_len = table.put_keys(each, keys.ends, keys.bytes, keys.hashes);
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
    let place = run.bytes + at as u64 - ws.starts[p];
    let filled = at + run::finish(block, place, shape, fill);
    let target = r.target.ok_or(NO_TARGET)?;
    let need = &mut r.partitions[target.first + p].need;
    (need.records, need.keys) = (need.records + groups, need.keys + key_bytes);
    let spilled = &mut r.stats.spill.spilled;
    spilled.records += groups as u64;
    spilled.bytes += filled as u64;
    match goes {
        Place::Memory => {
            let written = written + groups;
            let run = keep(r, run, filled)?;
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
    r.stats.spill.peak_run_bytes += run.bytes - run.memory;
    let target = r.target.ok_or(NO_TARGET)?;
    let (bounds, mut end) = (r.ws.bounds, run.bytes);
    for p in (0..FAN).rev().filter(|&p| bounds[p] < bounds[p + 1]) {
        let offset = r.ws.starts[p];
        let partition = &mut r.partitions[target.first + p];
        partition.newest = Some(Segment {
            run: run.id,
            offset,
            bytes: end - offset,
            memory: run.memory,
        });
        partition.shared = partition.shared.and(r.ws.shared[p]);
        end = offset;
    }
    clear(&mut r.table);
    if let Some(w) = widen {
        refit(r, w)?;
    }
    r.table.set_find(Find::ByKey);
    match then {
        Then::Receive => r.phase = Phase::Receiving,
        Then::Rebuild => r.phase = Phase::Rebuilding,
        Then::Finish => next_partition(r),
    }
    Ok(())
}

/// Rebuild the next partition that holds groups, the last created first, so that a split
/// partition's children come before the partitions after it, from its resident rows and then
/// its newest segment; once none is left, close.
pub(crate) fn next_partition(r: &mut Reducer) {
    if let Some(target) = r.target.take() {
        settle_folds(r, target);
    }
    r.rebuild = None;
    while let Some(p) = r.partitions.pop() {
        if !p.holds_groups() {
            continue;
        }
        r.stats.spill.rebuilt += 1;
        r.fold = p.fold;
        r.rebuild = Some(Rebuild {
            shared: p.shared,
            split: p.split,
            resident: p.resident,
            need: p.need,
            sized: false,
            segment: p.newest,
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

/// The partitions a spill split pairs into by their own hash, all written, fold one group: the
/// last of them rebuilt, the first that holds any segment, ends it as the partition they split
/// would have. An empty one is never rebuilt, so it cannot.
fn settle_folds(r: &mut Reducer, target: Target) {
    let parts = &mut r.partitions[target.first..][..FAN];
    let last = parts.iter_mut().find(|p| p.holds_groups());
    if let Some(p) = last.filter(|p| p.fold == Fold::Continues) {
        p.fold = r.fold;
    }
}

/// One move of the rebuild: first, ask for a table that holds all its groups ([`Need`]); then
/// apply its next resident rows; or apply the decoded groups of the block at hand, decode its
/// next ones, or find the next block, reading the segment's next bytes as it needs and taking
/// the segment its header links once it is exhausted.
pub(crate) fn rebuild(r: &mut Reducer) -> Result<(), Error> {
    if !mem::replace(&mut rebuilding_mut(r)?.sized, true) && crate::presize(r)? {
        return Ok(());
    }
    let b = rebuilding(r)?;
    if !b.resident.is_empty() {
        r.charge(Charge::Upsert);
        return apply_resident(r);
    }
    let Some(segment) = b.segment else {
        return end_rebuild(r);
    };
    let (block, decoded, next) = (b.cursor.block, b.decoded.1, b.next);
    let (fetched, shape) = (b.cursor.fetched, b.shape);
    if block.n > 0 {
        if next < decoded {
            r.charge(Charge::Upsert);
            return apply_block(r);
        }
        if decoded < block.n {
            r.charge(Charge::Decode);
            return decode_block(r);
        }
        let b = rebuilding_mut(r)?;
        b.cursor.pos += block.len;
        (b.cursor.block, b.decoded, b.next) = (run::Block::default(), (0, 0), 0);
        return Ok(());
    }
    if fetched == 0 {
        return read_segment(r, segment);
    }
    let shape = match shape {
        Some(shape) => shape,
        None => open_segment(r, segment)?,
    };
    let room = room(r);
    let b = r.rebuild.as_mut().ok_or(NO_REBUILD)?;
    let unread = &r.ws.read[b.cursor.pos..b.cursor.end];
    let place = run::place(b.cursor);
    match run::next(unread, place, b.cursor.fetched < segment.bytes, shape, room) {
        Next::Block(block) => b.cursor.block = block,
        Next::Refill => read_segment(r, segment)?,
        Next::Exhausted => {
            r.stats.spill.read.runs += 1;
            match b.previous.take() {
                Some(previous) => {
                    (b.segment, b.shape) = (Some(previous), None);
                    b.cursor = run::Cursor::default();
                }
                None => end_rebuild(r)?,
            }
        }
        Next::Corrupt => return Err(Error::CorruptRun(segment.run)),
    }
    Ok(())
}

const NO_REBUILD: Error = Error::Internal("no partition to rebuild");

fn rebuilding(r: &Reducer) -> Result<&Rebuild, Error> {
    r.rebuild.as_ref().ok_or(NO_REBUILD)
}

fn rebuilding_mut(r: &mut Reducer) -> Result<&mut Rebuild, Error> {
    r.rebuild.as_mut().ok_or(NO_REBUILD)
}

/// The read the rebuild issued has filled `len` bytes after the `keep` left unread.
pub(crate) fn read_done(b: &mut Rebuild, keep: usize, len: usize) {
    b.cursor = run::after_read(b.cursor, keep, len);
}

/// Every resident row and segment of the partition is read: output its groups, or, when it
/// split, spill the rest of them to its children too.
fn end_rebuild(r: &mut Reducer) -> Result<(), Error> {
    match (r.target, r.table.is_empty()) {
        (Some(_), false) => start_spill(r, Then::Finish, None),
        (Some(_), true) => {
            next_partition(r);
            Ok(())
        }
        (None, _) => {
            output_table(r);
            Ok(())
        }
    }
}

/// Read the segment's next bytes into the read buffer, after those still unread: take the
/// block kept in memory there, or have the host fill the buffer. The first read from the host
/// allocates the buffer, as the first spill the spill block.
fn read_segment(r: &mut Reducer, segment: Segment) -> Result<(), Error> {
    let b = r.rebuild.as_ref().ok_or(NO_REBUILD)?;
    let at = segment.offset + b.cursor.fetched;
    if at < segment.memory {
        return take_block(r, segment.run, at);
    }
    // A kept block taken as the buffer holds its own length: the host fills a whole one.
    if r.ws.read.len() < r.config.io_bytes {
        r.ws.read = Box::default();
        r.ws.read = filled(r.config.io_bytes, 0).map_err(|_| Error::OutOfMemory)?;
    }
    let b = r.rebuild.as_ref().ok_or(NO_REBUILD)?;
    let (keep, len) = run::refill(&mut r.ws.read, b.cursor, segment.bytes);
    r.stats.spill.read.bytes += len as u64;
    issue(
        r,
        Io::Read {
            run: segment.run,
            offset: at - segment.memory,
            until: segment.offset + segment.bytes - segment.memory,
            keep,
            len,
        },
    );
    Ok(())
}

/// Keep the block just written to `run`, `len` bytes of the spill block, in memory, in a buffer
/// of its length: a partition's last block of a spill is mostly short. `run` as the write
/// leaves it.
fn keep(r: &mut Reducer, run: Run, len: usize) -> Result<Run, Error> {
    let mut block = vec_with(len).map_err(|_| Error::OutOfMemory)?;
    block.extend_from_slice(&r.ws.spill[..len]);
    // The list grows as [`place`] counted it.
    let kept = &mut r.blocks.kept;
    if kept.len() == kept.capacity() {
        let more = more_kept(kept.capacity());
        kept.try_reserve_exact(more)
            .map_err(|_| Error::OutOfMemory)?;
    }
    kept.push(((run.id, run.bytes), block.into_boxed_slice()));
    r.blocks.held += len;
    r.stats.spill.in_memory += len as u64;
    let len = len as u64;
    Ok(Run {
        bytes: run.bytes + len,
        memory: run.memory + len,
        ..run
    })
}

/// Read the block kept in memory at `at` of `run`: it becomes the read buffer, as a read the
/// host fills, and is freed with the buffer it replaces. A block is whole, so nothing is left
/// unread of the one before.
fn take_block(r: &mut Reducer, run: u64, at: u64) -> Result<(), Error> {
    let kept = &mut r.blocks.kept;
    let missing = Error::Internal("a block kept in memory is missing");
    let i = kept.binary_search_by_key(&(run, at), |k| k.0);
    let (_, block) = kept.remove(i.map_err(|_| missing)?);
    let len = block.len();
    r.blocks.held -= len;
    let b = r.rebuild.as_mut().ok_or(NO_REBUILD)?;
    if b.cursor.pos != b.cursor.end {
        return Err(Error::Internal("a block in memory follows part of another"));
    }
    r.ws.read = block;
    read_done(b, 0, len);
    r.stats.spill.read.bytes += len as u64;
    Ok(())
}

/// The segment's first read is in: take its widths and the segment before it from its header,
/// and its blocks from after it. A header that does not describe these columns at widths they
/// take is a corrupt run.
fn open_segment(r: &mut Reducer, segment: Segment) -> Result<Shape, Error> {
    let (s, corrupt) = (&r.config.schema, Error::CorruptRun(segment.run));
    let b = r.rebuild.as_mut().ok_or(NO_REBUILD)?;
    let columns = s.columns().columns();
    let bytes = &r.ws.read[b.cursor.pos..b.cursor.end];
    let (previous, description) = run::header(bytes, s.run_key(), columns).ok_or(corrupt)?;
    let widths = &mut r.ws.widths[READ * columns..][..columns];
    if !s.columns().described(description, widths) {
        return Err(corrupt);
    }
    let shape = s.run_shape(widths);
    b.cursor.pos += run::header_len(columns);
    (b.shape, b.previous) = (Some(shape), previous);
    Ok(shape)
}

/// Decode the block's next groups into the workspace, as many as a frame's slice holds: each
/// key's start in the block's keys, its hash, and its row, its sketches located in the block's
/// sketch bytes.
fn decode_block(r: &mut Reducer) -> Result<(), Error> {
    let (s, rw, columns) = (
        &r.config.schema,
        r.dims.row_words,
        r.config.schema.columns(),
    );
    let b = r.rebuild.as_mut().ok_or(NO_REBUILD)?;
    let shape = b.shape.ok_or(Error::Internal("a block of no segment"))?;
    let (cursor, from) = (b.cursor, b.decoded.1);
    let n = cursor.block.n;
    let to = (from + r.dims.frame_rows).min(n);
    let ws = &mut r.ws;
    let block = &ws.read[cursor.pos..cursor.pos + cursor.block.len];
    let widths = &ws.widths[READ * columns.columns()..][..columns.columns()];
    let sketches = &block[run::sketch_bytes(block, shape, n)];
    for (j, i) in (from..to).enumerate() {
        ws.key_offsets[j] = run::key_in(block, shape, n, i).start as u32;
        ws.hashes[j] = run::hash(block, shape, n, i);
    }
    let rows = &mut ws.rows[..(to - from) * rw];
    for (c, &w) in widths.iter().enumerate() {
        let w = usize::from(w);
        let values = &run::column(block, shape, widths, n, c)[from * w..to * w];
        columns.get_column(c, w, values, rows, rw);
    }
    if shape.sketches > 0 {
        for (j, i) in (from..to).enumerate() {
            let at = run::sketches_in(block, shape, n, i).start;
            agg::locate_held(s.aggs(), &mut rows[j * rw..][..rw], sketches, at);
        }
    }
    ws.key_offsets[to - from] = run::key_in(block, shape, n, to - 1).end as u32;
    r.stats.spill.read.records += (to - from) as u64;
    (b.decoded, b.next) = ((from, to), from);
    Ok(())
}

/// Apply the decoded groups not yet applied, growing the table or spilling when it fills, as an
/// input frame's rows are.
fn apply_block(r: &mut Reducer) -> Result<(), Error> {
    let rw = r.dims.row_words;
    let b = rebuilding(r)?;
    let shape = b.shape.ok_or(Error::Internal("a block of no segment"))?;
    let (cursor, (start, end)) = (b.cursor, b.decoded);
    let (from, to, n) = (b.next - start, end - start, cursor.block.n);
    let ws = &mut r.ws;
    let block = &ws.read[cursor.pos..cursor.pos + cursor.block.len];
    let batch = Batch {
        key_offsets: &ws.key_offsets[from..=to],
        keys: &block[run::keys(block, shape, n)],
        hashes: &ws.hashes[from..to],
        rows: &ws.rows[from * rw..to * rw],
        sketches: &block[run::sketch_bytes(block, shape, n)],
    };
    let before = r.table.len();
    let consumed = upsert(&mut r.table, batch, &mut ws.ids);
    let consumed = consumed.map_err(Error::Aggregate)?;
    let applied = upserted(r, consumed, before, to - from)?;
    rebuilding_mut(r)?.next += applied;
    make_room(r, consumed)
}

/// The most bytes of a table that one partition of a resident table's rows is rebuilt in, all of
/// them: 1 MiB, the second-level cache of a core WCOL runs on, which then holds the table as it
/// finds keys, as a table of a sixteenth of a larger one's rows does; and one partition's output
/// takes the fewest frames.
const ONE_PARTITION: usize = 1 << 20;

/// The table the partitions of a resident table are rebuilt in, one at a time: room for the
/// most rows one partition holds and for their key bytes, and for its share of the sketch
/// bytes; the bytes it and its order hold; and the partitions, one or [`FAN`].
#[derive(Clone, Copy)]
pub(crate) struct Rebuilt {
    groups: usize,
    keys: usize,
    sketches: usize,
    bytes: usize,
    partitions: usize,
}

/// Every stream has ended and the receiving table, which appended, never spilled: rebuild its
/// partitions where its rows lie, beside it, in a table of the rows and key bytes the largest
/// holds, which so never grows. One partition holds every row when that table is within
/// [`ONE_PARTITION`]; otherwise each of the 16 a spill would write is one. Short of room for
/// that table beside the receiving one, the rows spill, and are rebuilt from the spill.
///
/// The choice counts the receiving table as holding the config's size, so one that grew and one
/// opened at full size rebuild alike, though the host is asked only for the new table.
pub(crate) fn rebuild_resident(r: &mut Reducer) -> Result<(), Error> {
    r.charge(Charge::Finalize);
    order_by_partition(r, receiving(&r.config.schema));
    let (t, ws, n) = (&r.table, &r.ws, r.table.len());
    let keys = |p: usize| key_bytes(t, &ws.order[ws.bounds[p]..ws.bounds[p + 1]]);
    let (mut each, mut all) = ((0, 0), (n, 0));
    for p in 0..FAN {
        let (groups, keys) = (ws.bounds[p + 1] - ws.bounds[p], keys(p));
        each = (each.0.max(groups), each.1.max(keys));
        all.1 += keys;
    }
    let size = |part| t.capacity(part).max(crate::most(&r.config, part));
    let sizes = (size(Part::Groups), size(Part::Keys), size(Part::Sketches));
    let used = held(&r.config, sizes, t.states().group_bytes());
    let used = used.map_err(|_| Error::Internal("a resident table's size"))?;
    let room = crate::shared(r).saturating_sub(used);
    let rebuilt = match (rebuilt(r, all, 1)?, rebuilt(r, each, FAN)?) {
        (one, _) if one.bytes <= room.min(ONE_PARTITION) => one,
        (_, each) if each.bytes <= room => each,
        _ => return start_spill(r, Then::Finish, None),
    };
    issue(
        r,
        Io::Grow {
            growth: Growth::Resident(rebuilt),
            extra: rebuilt.bytes,
            from_blocks: 0,
            temporary: 0,
        },
    );
    Ok(())
}

/// The table `partitions` partitions of the resident table are rebuilt in, the largest holding
/// `groups` rows of `keys` key bytes, its bytes and its order's, its copy of the states' layout
/// included.
fn rebuilt(
    r: &Reducer,
    (groups, keys): (usize, usize),
    partitions: usize,
) -> Result<Rebuilt, Error> {
    let (s, t) = (&r.config.schema, &r.table);
    let share = t.sketches().len() * groups / t.len().max(1);
    let (groups, keys) = (groups.max(1), keys.max(s.max_key_bytes()));
    let sketches = share.max(crate::Config::min_sketch_bytes(s));
    let bytes = held(
        &r.config,
        (groups, keys, sketches),
        t.states().group_bytes(),
    )
    .map_err(|_| Error::Internal("a rebuild's size"))?;
    Ok(Rebuilt {
        groups,
        keys,
        sketches,
        bytes: bytes + s.columns().heap_bytes(),
        partitions,
    })
}

/// The bytes of the keys of `ids`.
fn key_bytes(t: &GroupTable, ids: &[u32]) -> usize {
    ids.iter().map(|&id| t.key(id as usize).len()).sum()
}

/// The host granted the bytes for the table `rebuilt` sizes: the receiving table, its rows
/// ordered by partition, becomes the resident table, keeping the rest of what it held, and its
/// partitions are rebuilt in the new table, the last first.
pub(crate) fn open_resident(r: &mut Reducer, rebuilt: Rebuilt) -> Result<(), Error> {
    let oom = |_| Error::OutOfMemory;
    let sizes = (rebuilt.groups, rebuilt.keys, rebuilt.sketches);
    let table = r.table.sized_like(sizes).map_err(oom)?;
    let order = filled(rebuilt.groups * ORDER_WORDS, 0).map_err(oom)?;
    let most = most_partitions(&r.config.schema);
    let list = r.partitions.try_reserve_exact(most);
    list.map_err(|_| Error::OutOfMemory)?;
    let rows = r.table.len();
    r.resident = Some(Resident {
        table: mem::replace(&mut r.table, table),
        order: mem::replace(&mut r.ws.order, order),
        held: r.held - rebuilt.bytes,
    });
    r.held = rebuilt.bytes;
    let (bounds, shared) = (r.ws.bounds, r.ws.shared);
    match rebuilt.partitions {
        1 => r.partitions.push(Partition {
            newest: None,
            resident: 0..rows,
            need: Need::default(),
            shared: shared.into_iter().fold(Shared::Empty, Shared::and),
            split: receiving(&r.config.schema),
            fold: Fold::Ends,
        }),
        _ => {
            open_partitions(r)?;
            let first = r.partitions.len() - FAN;
            for (p, partition) in r.partitions[first..].iter_mut().enumerate() {
                (partition.resident, partition.shared) = (bounds[p]..bounds[p + 1], shared[p]);
            }
        }
    }
    next_partition(r);
    Ok(())
}

const NO_RESIDENT: Error = Error::Internal("a resident partition of no resident table");

/// Apply the partition's next rows of the resident table, as many as a decoded slice holds,
/// growing the table or spilling when it fills, as an input frame's rows are: gathered into the
/// workspace, their keys end to end in `ws.keys`, and their sketches where they lie.
fn apply_resident(r: &mut Reducer) -> Result<(), Error> {
    let (rw, rows) = (r.dims.row_words, rebuilding(r)?.resident.clone());
    let resident = r.resident.as_ref().ok_or(NO_RESIDENT)?;
    let (t, ws, ids) = (&resident.table, &mut r.ws, &resident.order[rows]);
    let (mut n, mut end) = (0, 0);
    for &id in ids.iter().take(r.dims.frame_rows) {
        let key = t.key(id as usize);
        let Some(to) = ws.keys.get_mut(end..end + key.len()) else {
            break;
        };
        copy_short(to, key);
        (ws.hashes[n], end) = (t.hash(id as usize), end + key.len());
        n += 1;
        // Within the slice's keys, whose length fits a `u32`.
        ws.key_offsets[n] = end as u32;
    }
    // A slice holds a longest key.
    if n == 0 {
        return Err(Error::Internal("a resident key longer than a slice"));
    }
    ws.key_offsets[0] = 0;
    t.states().put_rows(&ids[..n], rw, &mut ws.rows[..n * rw]);
    let batch = Batch {
        key_offsets: &ws.key_offsets[..=n],
        keys: &ws.keys[..end],
        hashes: &ws.hashes[..n],
        rows: &ws.rows[..n * rw],
        sketches: t.sketches(),
    };
    let before = r.table.len();
    let consumed = upsert(&mut r.table, batch, &mut ws.ids).map_err(Error::Aggregate)?;
    let applied = upserted(r, consumed, before, n)?;
    rebuilding_mut(r)?.resident.start += applied;
    make_room(r, consumed)
}

/// Where `ws.widths` holds the widths of the segment being read, and of the run being written:
/// a column's width a byte, each set [`crate::columns::Layout::columns`] long.
pub(crate) const READ: usize = 0;
pub(crate) const WRITE: usize = 1;

/// Write a segment's header, linking its partition's `previous` segment, at the widths of the
/// run being written, at the start of the spill block; its length.
fn put_header(r: &mut Reducer, previous: Option<Segment>) -> usize {
    let (s, columns) = (&r.config.schema, r.config.schema.columns().columns());
    let ws = &mut r.ws;
    let widths = &ws.widths[WRITE * columns..][..columns];
    // `state` holds a row's words, and a column takes at least one.
    let description = &mut ws.state[..2 * columns];
    s.columns().describe(widths, description);
    run::put_header(&mut ws.spill, s.run_key(), previous, description)
}

/// The most bytes a block takes: the read buffer, less a segment's header, which the first read
/// also holds.
fn room(r: &Reducer) -> usize {
    r.config.io_bytes - run::header_len(r.config.schema.columns().columns())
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

/// Output the table's groups, which are whole: those that never spilled, or a rebuilt
/// partition's. Groups go in table order, straight from the table, those a HAVING drops gone
/// and a rank having cut them first without sorting them all, or a cut to any to the first it
/// still owes. Pairs go in their groups' hash order, so that each group's pairs are adjacent
/// and fold, unless the pairs have no group parts: then they are all of the one group, and fold
/// in table order.
pub(crate) fn output_table(r: &mut Reducer) {
    r.charge(Charge::Finalize);
    let ws = &mut r.ws;
    if let Keys::Groups(_) = r.config.schema.keys() {
        if let Some(having) = r.config.limit.having {
            let word = agg::row_words(&r.config.schema.aggs()[..having.aggregate]);
            retain_counts(&mut r.table, word, having.min..=having.max, &mut ws.order);
        }
        if let Some(owed) = r.owed {
            let kept = r.table.len().min(owed);
            if kept < r.table.len() {
                let first = &mut ws.order[..kept];
                for (id, slot) in first.iter_mut().enumerate() {
                    *slot = id as u32;
                }
                retain_ids(&mut r.table, first);
            }
            r.owed = Some(owed - kept);
        }
        if let Some(rank) = r.dims.rank {
            rank::cut_table(
                &mut r.table,
                rank.word,
                r.config.ties(),
                &mut ws.top,
                &mut ws.order,
                &mut ws.held.key,
            );
        }
        r.phase = Phase::Sending { next: 0 };
        return;
    }
    if r.config.schema.group_layout().fixed() == 0 {
        table_order(&mut ws.order[..r.table.len()]);
    } else {
        sort_pairs(&r.table, &r.config.schema, &mut ws.order);
    }
    let stage = match r.dims.rank {
        Some(_) => Stage::Counts {
            round: rank::Round::default(),
        },
        None => Stage::Frames,
    };
    r.phase = pass(r, Source::Table { next: 0 }, stage);
}

/// Send the table's groups from `next` as one frame, as many as fit it, read where they lie;
/// or, every group sent, empty the table for the next partition.
pub(crate) fn send(r: &mut Reducer, next: usize) -> Result<(), Error> {
    let end = r.table.len();
    if next == end {
        output_done(r);
        return Ok(());
    }
    let mut rows = table_rows(&r.table, &mut r.ws, r.emit_from.as_deref(), next..end);
    let (groups, bytes) = frame::fitting(r.config.written(), r.dims.payload, &mut rows);
    // An empty frame takes a group's row and sketches at their largest: only a key longer than a
    // frame holds does not fit it.
    if groups == 0 {
        return Err(Error::KeyTooLong);
    }
    r.charge(Charge::Output);
    issue(
        r,
        Io::Output {
            groups,
            bytes: HEADER_BYTES + bytes,
        },
    );
    Ok(())
}

/// A pass over `source` from its start into `stage`: a pass over the table goes on folding the
/// group the last partition's left.
fn pass(r: &mut Reducer, source: Source, stage: Stage) -> Phase {
    let folded = match source {
        Source::Table { .. } => r.carried.take(),
        Source::Kept { .. } => None,
    };
    Phase::Outputting(Pass {
        source,
        sink: Sink { stage, folded },
        held: None,
        buffered: 0,
    })
}

/// One step of an output pass: fold the table's next run of one group's pairs, or put the next
/// kept group, sending the buffer first when the group does not fit.
pub(crate) fn output_step(r: &mut Reducer, mut m: Pass) -> Result<(), Error> {
    match m.source {
        Source::Table { next } if next == r.table.len() => return drain(r, m),
        Source::Table { next } => {
            let folded = fold_run(r, &mut m, next)?;
            m.source = Source::Table {
                next: next + folded,
            };
        }
        Source::Kept { next, round } if next == round.kept() => return drain(r, m),
        Source::Kept { next, round } => {
            let held = match m.held {
                Some(held) => held,
                None => hold_kept(r, next)?,
            };
            m.held = Some(held);
            if put(r, &mut m, Held::Group(held))? {
                m.held = None;
                m.source = Source::Kept {
                    next: next + 1,
                    round,
                };
            }
        }
    }
    r.phase = Phase::Outputting(m);
    Ok(())
}

/// The source is exhausted: put the folded group unless it goes on into the next partition,
/// send the buffer, then end the pass.
fn drain(r: &mut Reducer, mut m: Pass) -> Result<(), Error> {
    match (m.sink.folded, r.fold) {
        (Some(folded), Fold::Ends) => {
            if put(r, &mut m, Held::Folded(folded))? {
                m.sink.folded = None;
            }
        }
        _ if m.buffered > 0 => flush(r, &m)?,
        _ => {
            // Only a pass over the table folds: a pass over a rank's kept groups leaves the
            // group the table's pass carries into the next partition. A partition that carries
            // one holds that group alone, which a rank keeps in one round.
            if let Source::Table { .. } = m.source {
                r.carried = m.sink.folded;
            }
            return end_pass(r, m);
        }
    }
    r.phase = Phase::Outputting(m);
    Ok(())
}

/// A pass is done: output the groups a rank's round kept, or take another round when long keys
/// left room for fewer than the rank keeps; or, every group output, take the next partition.
fn end_pass(r: &mut Reducer, m: Pass) -> Result<(), Error> {
    match (m.source, m.sink.stage) {
        (_, Stage::Counts { round }) => {
            r.phase = pass(r, Source::Kept { next: 0, round }, Stage::Frames);
        }
        (Source::Kept { mut round, .. }, Stage::Frames) => {
            let ws = &mut r.ws;
            let mut top = rank::Top {
                kept: &mut ws.kept,
                arena: &mut ws.arena,
                ties: r.config.ties(),
            };
            match rank::end_round(&mut top, &mut round) {
                true => output_done(r),
                false => r.phase = pass(r, Source::Table { next: 0 }, Stage::Counts { round }),
            }
        }
        (Source::Table { .. }, Stage::Frames) => output_done(r),
    }
    Ok(())
}

/// The table's groups are output: empty it for the next partition.
fn output_done(r: &mut Reducer) {
    clear(&mut r.table);
    match r.owed {
        // A cut to any has output every group it keeps: the partitions left go unread.
        Some(0) => r.phase = Phase::Closing,
        _ => next_partition(r),
    }
}

/// Fold the pairs from `next` in `ws.order` that are of one group into the folded group, and
/// return how many: the run of the folded group's pairs, or, when the pair at `next` is of
/// another group, none, having put the folded group in the sink's buffer, or sent the buffer
/// when it does not fit ([`put`]). With no group folded, the pair at `next` starts one, empty.
/// A pair's contribution merges into it ([`fold::contribute`]); when every aggregate is a
/// COUNT(DISTINCT), that is counting the run's present values, reading no state.
///
/// A pair folds by its key as stored: its group part is its group's key as the output holds it
/// ([`Schema::pair_group`]), so a packed pair is never unpacked.
fn fold_run(r: &mut Reducer, m: &mut Pass, next: usize) -> Result<usize, Error> {
    let (schema, table) = (&r.config.schema, &r.table);
    let pair = table.key(r.ws.order[next] as usize);
    let (group, _) = schema.pair_group(pair).ok_or(Error::Internal(
        "a pass over the table holds groups, not pairs",
    ))?;
    let folding = m.sink.folded;
    if folding != Some(group) || !same_group(&r.ws.folded.key[..group], &pair[..group]) {
        if let Some(folded) = folding {
            if r.fold == Fold::Continues {
                return Err(Error::Internal("pairs split by their hash hold two groups"));
            }
            // The folded group goes first, which takes the whole reducer.
            if put(r, m, Held::Folded(folded))? {
                m.sink.folded = None;
            }
            return Ok(0);
        }
        let g = &mut r.ws.folded;
        g.key[..group].copy_from_slice(&pair[..group]);
        g.hash = group_hash(schema, pair);
        g.row.fill(0);
        g.sketches.clear();
        m.sink.folded = Some(group);
    }
    let (ws, aggs, counts_only) = (&mut r.ws, schema.aggs(), schema.counts_only());
    // Each pair is matched to the run's first, whose group part is the folded group's.
    let first = &pair[..group];
    let (mut folded, mut values) = (0, 0);
    for &id in &ws.order[next..table.len()] {
        let (id, pair) = (id as usize, table.key(id as usize));
        let present = match schema.pair_group(pair) {
            Some((g, present)) if g == group && same_group(&pair[..g], first) => present,
            _ => break,
        };
        if counts_only {
            values += u64::from(present);
        } else {
            table.row(id, &mut ws.record);
            fold::contribute(schema, present, &mut ws.record);
            merge_into(aggs, &mut ws.folded, &ws.record, table.sketches())?;
        }
        folded += 1;
    }
    // Each word, a COUNT(DISTINCT), counts the run's present values.
    if counts_only {
        ws.folded.row.iter_mut().for_each(|count| *count += values);
    }
    Ok(folded)
}

/// Whether `a` and `b`, the group parts of pairs, are one group's. Empty parts, those of
/// ungrouped pairs, are not compared: the folded group's key then has no bytes and its pointer
/// dangles, and glibc's AVX-512 memcmp loads from its pointers even for no bytes, which faults,
/// suppressed but slowly; and a run's pairs skip a call each.
fn same_group(a: &[u8], b: &[u8]) -> bool {
    a.is_empty() && b.is_empty() || a == b
}

/// Start `g` afresh on `row`, whose sketches are in `sketches`, its key's hash `hash`; the
/// caller sets its key.
fn hold(aggs: &[Agg], g: &mut Group, hash: u64, row: &[u64], sketches: &[u8]) -> Result<(), Error> {
    g.hash = hash;
    g.row.copy_from_slice(row);
    g.sketches.clear();
    agg::copy_held(aggs, &mut g.row, sketches, &mut g.sketches)
        .map_err(|_| Error::Internal("a row's sketches do not fit an empty group"))
}

/// Merge `row`, whose sketches are in `sketches`, into `g`, moving `g`'s sketches to its spare
/// arena first when its own is full.
fn merge_into(aggs: &[Agg], g: &mut Group, row: &[u64], sketches: &[u8]) -> Result<(), Error> {
    match merge_row(aggs, &mut g.row, &mut g.sketches, row, sketches) {
        Err(AggError::Full) => {}
        result => return result.map_err(Error::Aggregate),
    }
    g.spare.clear();
    agg::copy_held(aggs, &mut g.row, g.sketches.bytes(), &mut g.spare)
        .map_err(|_| Error::Internal("a group's sketches do not fit its spare arena"))?;
    core::mem::swap(&mut g.sketches, &mut g.spare);
    merge_row(aggs, &mut g.row, &mut g.sketches, row, sketches).map_err(|error| match error {
        AggError::Full => Error::Internal("a group's moved sketches leave no room to merge"),
        error => Error::Aggregate(error),
    })
}

/// Hold group `i` of those a rank's round kept, from its record; its key is this many bytes.
/// A record keeps no hash: its key, a group folded from pairs as the output holds it
/// ([`Schema::output_packing`]), is hashed here, once a kept group.
fn hold_kept(r: &mut Reducer, i: usize) -> Result<usize, Error> {
    let (ws, schema) = (&mut r.ws, &r.config.schema);
    let record = ws.kept[i].record(&ws.arena);
    let (key, (state, sketches)) = (
        rank::record_key(record),
        rank::record_parts(record, r.dims.row_words),
    );
    rank::get_words(state, &mut ws.record);
    agg::locate_held(schema.aggs(), &mut ws.record, sketches, 0);
    ws.held.key[..key.len()].copy_from_slice(key);
    let hash = folded_key_hash(schema, key);
    hold(schema.aggs(), &mut ws.held, hash, &ws.record, sketches)?;
    Ok(key.len())
}

/// Which held group to put, and its key's length: the pass's, or the group pairs fold into.
#[derive(Clone, Copy)]
enum Held {
    Group(usize),
    Folded(usize),
}

/// Put a held group in the sink's buffer, or, when it does not fit, send the buffer instead.
/// True when the group was put, which includes a rank's round offering it; the caller then lets
/// go of it.
fn put(r: &mut Reducer, m: &mut Pass, which: Held) -> Result<bool, Error> {
    let (d, n, s) = (r.dims, m.buffered, &r.config.schema);
    let ws = &mut r.ws;
    let (key, group) = match which {
        Held::Group(len) => (&ws.held.key[..len], &ws.held),
        Held::Folded(len) => (&ws.folded.key[..len], &ws.folded),
    };
    let hash = group.hash;
    let (row, sketches, aggs) = (&group.row[..], group.sketches.bytes(), s.aggs());
    let put = match &mut m.sink.stage {
        Stage::Counts { round } => {
            // A rank's round runs only under a rank.
            let count = d
                .rank
                .and_then(|rank| rank.word)
                .map_or(0, |word| row[word]);
            let mut top = rank::Top {
                kept: &mut ws.kept,
                arena: &mut ws.arena,
                ties: r.config.ties(),
            };
            let (state, sketches) = (
                &mut ws.state[..8 * row.len()],
                agg::row_held(aggs, row, sketches),
            );
            rank::put_words(row, state);
            rank::offer(&mut top, round, count, key, state, sketches);
            return Ok(true);
        }
        Stage::Frames => {
            let row = match &r.emit_from {
                Some(from) => {
                    pad(from, row, &mut ws.padded);
                    &ws.padded[..]
                }
                None => row,
            };
            // The workspace holds a frame's groups: at most `frame_rows` of them, their string
            // values and sketches within a payload.
            let mut frame = frame::Staged {
                key_offsets: &mut ws.key_offsets,
                keys: &mut ws.keys,
                hashes: &mut ws.hashes,
                rows: &mut ws.rows,
                sketches: &mut ws.sink,
                packing: r.config.schema.output_packing(),
            };
            frame::stage(
                r.config.written(),
                d.payload,
                &mut frame,
                n,
                (key, hash),
                row,
                sketches,
            )
            .map_err(|_| Error::Internal("a frame's sketches do not fit its sink"))?
        }
    };
    if put {
        m.buffered += 1;
    } else if n == 0 {
        // An empty frame takes a group's row and sketches at their largest: only a key longer
        // than a frame holds does not fit it.
        return Err(Error::KeyTooLong);
    } else {
        flush(r, m)?;
    }
    Ok(put)
}

/// `row`, an output row, padded to [`crate::Config::emit`] in `out`, as `from` maps its words.
pub(crate) fn pad(from: &[Option<u32>], row: &[u64], out: &mut [u64]) {
    for (word, from) in out.iter_mut().zip(from) {
        *word = from.map_or(0, |at| row[at as usize]);
    }
}

fn flush(r: &mut Reducer, m: &Pass) -> Result<(), Error> {
    match m.sink.stage {
        Stage::Frames => output(r, m.buffered),
        Stage::Counts { .. } => return Err(Error::Internal("a rank's round buffers no groups")),
    }
    Ok(())
}

fn new_run(r: &mut Reducer) -> Run {
    let id = r.next_run;
    r.next_run += 1;
    r.blocks.refused = false;
    Run {
        id,
        bytes: 0,
        memory: 0,
    }
}

/// Words of `ws.order` a group: while sorting, each group's sort word as two, or while spilling
/// its id and its partition; after, its id.
pub(crate) const ORDER_WORDS: usize = 2;

/// Put the table's pair ids at the start of `order`, which holds [`ORDER_WORDS`] a pair, so
/// that each group's pairs are adjacent, as folding them needs ([`fold_run`]). Each pair sorts
/// as one word with its id in the low bits the ids need, so sorting reads no key: on a table
/// larger than the cache, reading a key is a miss. The word is the bytes of the key's group
/// part where they pack into the bytes above the ids, which so name the group; else its group's
/// hash ([`group_hash`]), whose ties are one group's pairs but where hashes collide there
/// ([`part_collisions`]). Only the groups need be apart, so the words sort by the bits above
/// the ids alone ([`radix_sort`]), a group's pairs in no order.
fn sort_pairs(t: &GroupTable, s: &Schema, order: &mut [u32]) {
    let n = t.len();
    let ids = u64::MAX >> (u64::BITS - (usize::BITS - (n.max(2) - 1).leading_zeros()));
    // The bytes of a packed pair's group part, when they lie above the ids.
    let named = match s.packing() {
        Packing::Fixed(fixed) => Some(fixed.start(fixed.mask_field(1)))
            .filter(|&group| group <= (ids.leading_zeros() / 8) as usize),
        Packing::Canonical => None,
    };
    let (words, _) = order[..ORDER_WORDS * n].as_chunks_mut::<ORDER_WORDS>();
    for (id, word) in words.iter_mut().enumerate() {
        let key = t.key(id);
        let w = match named {
            Some(group) => prefix(&key[..group]),
            None => group_hash(s, key),
        };
        let w = (w & !ids) | id as u64;
        *word = [(w >> 32) as u32, w as u32];
    }
    radix_sort(words, !ids);
    if named.is_none() {
        part_collisions(t, s, words, ids);
    }
    // Id `i` lands in word `i / 2`, which step `i / 2` has already read.
    for i in 0..n {
        order[i] = order[ORDER_WORDS * i + 1] & ids as u32;
    }
}

/// A key's first 8 bytes as a big-endian word, zero-padded.
fn prefix(key: &[u8]) -> u64 {
    let (mut word, n) = ([0; 8], key.len().min(8));
    copy_short(&mut word[..n], &key[..n]);
    u64::from_be_bytes(word)
}

fn sort_word(w: &[u32; ORDER_WORDS]) -> u64 {
    (u64::from(w[0]) << 32) | u64::from(w[1])
}

/// Buckets of at most this many words are sorted by comparison, not split by their next byte:
/// a split walks its 256 buckets three times, which costs more than sorting so few.
const RADIX_SMALL: usize = 256;

/// Sort `words` by their bits in `keep`, ties in no order, in place: by each byte from the
/// highest where two words differ to the lowest, a bucket of words that tie on the bytes before
/// put in order by the next byte, its words swapped along cycles, then each of its buckets by
/// the byte after (an in-place MSD radix sort). A pair table's words take a few bytes to tell
/// its groups apart, where a comparison sort reads every word at each of `log n` levels.
fn radix_sort(words: &mut [[u32; ORDER_WORDS]], keep: u64) {
    let Some(first) = words.first().map(|w| sort_word(w) & keep) else {
        return;
    };
    let differ = words
        .iter()
        .fold(0, |differ, w| differ | ((sort_word(w) & keep) ^ first));
    if differ != 0 {
        let (high, low) = (63 - differ.leading_zeros(), differ.trailing_zeros());
        sort_bytes(words, keep, high / 8 * 8, low / 8 * 8);
    }
}

/// [`radix_sort`] of `words`, which tie on their bytes above `shift`, by their byte at `shift`
/// and then each lower one to `last`.
fn sort_bytes(words: &mut [[u32; ORDER_WORDS]], keep: u64, shift: u32, last: u32) {
    if words.len() <= RADIX_SMALL {
        words.sort_unstable_by_key(|w| sort_word(w) & keep);
        return;
    }
    let digit = |w: &[u32; ORDER_WORDS]| ((sort_word(w) & keep) >> shift) as u8 as usize;
    // Each bucket's end, then its start; the words fit `u32` ids.
    let mut ends = [0u32; 256];
    for w in words.iter() {
        ends[digit(w)] += 1;
    }
    let mut starts = [0u32; 256];
    let mut at = 0;
    for (start, end) in starts.iter_mut().zip(&mut ends) {
        (*start, at) = (at, at + *end);
        *end = at;
    }
    // Each bucket's next word out of place: the word there goes to its own bucket's next, and
    // the word that was there on along the cycle, until one is of this bucket.
    let mut next = starts;
    for b in 0..256 {
        while next[b] < ends[b] {
            let mut w = words[next[b] as usize];
            let mut d = digit(&w);
            while d != b {
                core::mem::swap(&mut w, &mut words[next[d] as usize]);
                next[d] += 1;
                d = digit(&w);
            }
            words[next[b] as usize] = w;
            next[b] += 1;
        }
    }
    if shift > last {
        for (&start, &end) in starts.iter().zip(&ends) {
            if end - start > 1 {
                sort_bytes(
                    &mut words[start as usize..end as usize],
                    keep,
                    shift - 8,
                    last,
                );
            }
        }
    }
}

/// Of `words`, sorted, those that tie above the `ids` bits and hold pairs of more than one
/// group, sorted by key: a group part is no other's prefix, so key order has each group's
/// pairs adjacent too. The rest stay as they lie.
fn part_collisions(t: &GroupTable, s: &Schema, words: &mut [[u32; ORDER_WORDS]], ids: u64) {
    let id = |w: &[u32; ORDER_WORDS]| (sort_word(w) & ids) as usize;
    let group = |id: usize| {
        let pair = t.key(id);
        &pair[..s.pair_group(pair).map_or(pair.len(), |(at, _)| at)]
    };
    for tied in words.chunk_by_mut(|a, b| (sort_word(a) ^ sort_word(b)) & !ids == 0) {
        let first = group(id(&tied[0]));
        if tied[1..].iter().any(|w| group(id(w)) != first) {
            tied.sort_unstable_by(|a, b| key::cmp(t.key(id(a)), t.key(id(b))));
        }
    }
}

fn table_order(order: &mut [u32]) {
    for (id, slot) in order.iter_mut().enumerate() {
        *slot = id as u32;
    }
}

#[cfg(test)]
mod tests {
    use crate::testutil::hll::Hll;

    use super::*;
    use crate::arena::Slot;
    use crate::testutil::{open, upsert, Groups, Rng};

    /// The pairs of `keys`, canonical keys of `s`'s pairs, each group's adjacent once sorted,
    /// whatever their words; and once sorted by key, where every word ties as if all hashes
    /// collided.
    fn assert_groups_adjacent(s: &Schema, keys: &[Vec<u8>]) {
        let n = keys.len();
        let mut rows = Groups::new(1);
        for key in keys {
            rows.push(key, &[1]);
        }
        let mut t = open(n, n * 64 + 64, 0, &[Agg::Count], s.packing()).unwrap();
        upsert(&mut t, rows.stored(s.packing()).all()).unwrap();
        let adjacent = |ids: &mut dyn Iterator<Item = u32>| {
            let mut seen: Vec<&[u8]> = Vec::new();
            let mut all: Vec<u32> = Vec::new();
            for id in ids {
                let key = t.key(id as usize);
                let group = &key[..s.pair_group(key).unwrap().0];
                if seen.last() != Some(&group) {
                    assert!(!seen.contains(&group), "{n} pairs: a group's pairs apart");
                    seen.push(group);
                }
                all.push(id);
            }
            all.sort_unstable();
            assert_eq!(all, (0..n as u32).collect::<Vec<_>>(), "every pair once");
        };
        let mut order = vec![0; ORDER_WORDS * n];
        sort_pairs(&t, s, &mut order);
        adjacent(&mut order[..n].iter().copied());
        let (words, _) = order.as_chunks_mut::<ORDER_WORDS>();
        for (id, word) in words.iter_mut().enumerate() {
            *word = [0, id as u32];
        }
        part_collisions(&t, s, words, u64::MAX);
        adjacent(&mut words.iter().map(|w| w[1]));
    }

    /// Pairs of string groups, sorted by their groups' hashes, and of integer groups packed
    /// so narrow that a key's first bytes name its group. Sizes about powers of two change the
    /// bits the ids take.
    #[test]
    fn a_groups_pairs_are_adjacent() {
        let specs = vec![crate::schema::AggSpec {
            kind: crate::schema::COUNT_DISTINCT,
            column: 1,
            agg: Agg::Count,
        }];
        let strings = Schema::new(2, 0, 0b01, specs.clone()).unwrap();
        let proofs = crate::schema::Proofs {
            key_widths: vec![2, 8],
            nullable_keys: 0,
            ..crate::schema::Proofs::none(2, &specs)
        };
        let packed = Schema::new(2, 0, 0, specs.clone()).unwrap();
        let packed = packed.with_proofs(proofs).unwrap();
        let text = |group: &[u8], value: u64| {
            let len = (group.len() as u32).to_be_bytes();
            [&[0; 4], &len, group, &[0; 4], &value.to_be_bytes()].concat()
        };
        let integer = |group: u64, value: u64| {
            [
                [0; 4].as_slice(),
                &group.to_be_bytes(),
                &[0; 4],
                &value.to_be_bytes(),
            ]
            .concat()
        };
        let mut rng = Rng::new(5);
        for n in [1, 2, 3, 255, 256, 257, 1000] {
            let (mut texts, mut integers): (Vec<Vec<u8>>, Vec<Vec<u8>>) = (Vec::new(), Vec::new());
            while texts.len() < n {
                let group: Vec<u8> = (0..rng.below(4))
                    .map(|_| b'a' + rng.below(3) as u8)
                    .collect();
                let key = text(&group, rng.below(40));
                if !texts.contains(&key) {
                    texts.push(key);
                }
            }
            while integers.len() < n {
                let key = integer(rng.below(40), rng.below(40));
                if !integers.contains(&key) {
                    integers.push(key);
                }
            }
            assert_groups_adjacent(&strings, &texts);
            assert_groups_adjacent(&packed, &integers);
        }
    }

    /// Words sort by their kept bits as a comparison sort orders them, ties in any order and
    /// every word kept: none, one, few kept values and many, and bytes that never differ.
    #[test]
    fn radix_sort_orders_words_by_their_kept_bits() {
        let mut rng = Rng::new(9);
        let sizes = [
            (0, 1),
            (1, 1),
            (257, 2),
            (1000, 3),
            (5000, 300),
            (100_000, 1 << 40),
        ];
        for (n, values) in sizes {
            for keep in [u64::MAX << 16, 0xff00_ff00_0000_0000] {
                let words: Vec<[u32; ORDER_WORDS]> = (0..n)
                    .map(|id| {
                        let value = rng.below(values).wrapping_mul(0x9e37_79b9_7f4a_7c15);
                        let w = (value & keep) | id;
                        [(w >> 32) as u32, w as u32]
                    })
                    .collect();
                let mut sorted = words.clone();
                radix_sort(&mut sorted, keep);
                let kept = |w: &[u32; ORDER_WORDS]| sort_word(w) & keep;
                let ordered = sorted.windows(2).all(|p| kept(&p[0]) <= kept(&p[1]));
                assert!(ordered, "{n} words of {values} values, kept {keep:x}");
                let (mut all, mut back) = (words, sorted);
                all.sort_unstable();
                back.sort_unstable();
                assert_eq!(all, back, "{n} words of {values} values: every word once");
            }
        }
    }

    /// A group taking two small sketches of new values at a time, each growing from empty to
    /// dense, abandons a slot at every doubling and fills its arena: the sketches move to the
    /// spare and the merge goes on. At every step they are the model's sketches of their values.
    #[test]
    fn a_group_whose_arena_fills_moves_its_sketches_to_the_spare_and_merges_on() {
        let spec = |column| crate::schema::AggSpec {
            kind: crate::schema::APPROX_DISTINCT,
            column,
            agg: Agg::Sketch,
        };
        let schema = crate::schema::Schema::new(1, 0, 0, vec![spec(1), spec(2)]).unwrap();
        let aggs = schema.aggs();
        let mut g = Group::new(Some(8), &schema).unwrap();
        let (mut all, mut moves) = ([Hll::new(), Hll::new()], 0);
        for i in 0..1_000 {
            let (mut row, mut sketches) = (Vec::new(), Vec::new());
            for (j, all) in all.iter_mut().enumerate() {
                let mut part = Hll::new();
                for v in 8 * i..8 * i + 8 {
                    let v = v + j as i64 * 1_000_000;
                    part.insert_i64(v);
                    all.insert_i64(v);
                }
                let sketch = encoded(&part);
                let at = sketches.len();
                row.extend([1, Slot::of(at..at + sketch.len()).word()]);
                sketches.extend(sketch);
            }
            let arena = g.sketches.bytes().as_ptr();
            match i {
                0 => hold(aggs, &mut g, 0, &row, &sketches),
                _ => merge_into(aggs, &mut g, &row, &sketches),
            }
            .unwrap();
            moves += usize::from(g.sketches.bytes().as_ptr() != arena);
            let got: Vec<_> = agg::row_held(aggs, &g.row, g.sketches.bytes()).collect();
            assert_eq!(got, all.each_ref().map(encoded), "after {i} merges");
        }
        assert_eq!(encoded(&all[0])[0], 1, "the sketches end dense");
        assert!(moves >= 2, "the arena filled {moves} times");
    }

    fn encoded(hll: &Hll) -> Vec<u8> {
        let mut bytes = Vec::new();
        hll.encode(&mut bytes);
        bytes
    }
}
