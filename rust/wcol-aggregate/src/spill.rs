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
//! output as one that never spilled is ([`output_table`]). Every group of a partition is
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

use crate::agg;
use crate::bypass;
use crate::columns::Widen;
use crate::grow::{give_back, refit};
use crate::key;
use crate::machine::issue;
use crate::pack::MAX_FIXED;
use crate::run::{self, Segment, Shape};
use crate::schema::{group_hash, Keys, Schema};
use crate::table::{clear, upsert, Batch, Consumed, Find, GroupTable, Part};
use crate::{filled, Charge, Config, Error, Growth, Io, Phase, Reducer, Run, Then};

mod blocks;
mod output;
mod rebuild;
mod stats;

pub(crate) use blocks::{block_budget, blocks_bytes, unused_grant, Blocks};
use blocks::{keep, place, Place};
use output::hold;
pub(crate) use output::{fold, output_table, send};
pub(crate) use rebuild::{projected, read_done, rebuild};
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
/// from `first` in [`Reducer::partitions`], by digit, split by `split`.
#[derive(Clone, Copy)]
pub(crate) struct Target {
    first: usize,
    split: Split,
}

/// The partition being rebuilt: what its segments' pairs share, how its spills split it, and
/// the place of its reader: in `segment`, whose header gives its groups' shape and the segment
/// before it, `previous`, once read. Of the block the cursor is at, groups `decoded` are in the
/// workspace, from `next` not yet applied.
pub(crate) struct Rebuild {
    shared: Shared,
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
        let room = room(&r.config);
        r.ws.spill = filled(r.config.io_bytes, 0).map_err(|_| Error::OutOfMemory)?;
        r.ws.encoded = filled(run::zip_bytes(room), 0).map_err(|_| Error::OutOfMemory)?;
        r.ws.decoded = filled(room, 0).map_err(|_| Error::OutOfMemory)?;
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
    // refuses ([`fold`]).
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
            bytes: 0,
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
    let (room, columns) = (room(&r.config), r.config.schema.columns().columns());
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
    let place = run.bytes + at as u64 - ws.starts[p];
    let filled = at + run::finish(block, place, shape, fill, &mut ws.encoded);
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
        partition.bytes += end - offset;
        partition.shared = partition.shared.and(r.ws.shared[p]);
        end = offset;
    }
    clear(&mut r.table);
    // Only the receiving reducer's first spill gives anything back: from it on, a receiving
    // table grows no further than `most_held` (`receiving_room`).
    if let Then::Receive = then {
        give_back(r)?;
    }
    if let Some(w) = widen {
        refit(r, w)?;
    }
    let find = match then {
        Then::Receive => {
            r.intake = bypass::next(r.intake, bypass::RECEIVING);
            r.intake.find()
        }
        Then::Rebuild | Then::Finish => Find::ByKey,
    };
    r.table.set_find(find);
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
pub(crate) fn next_partition(r: &mut Reducer) {
    if let Some(target) = r.target.take() {
        settle_folds(r, target);
    }
    r.rebuild = None;
    while let Some(p) = r.partitions.pop() {
        let Some(segment) = p.newest else {
            continue;
        };
        r.stats.spill.rebuilt += 1;
        r.fold = p.fold;
        r.rebuild = Some(Rebuild {
            shared: p.shared,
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

/// The partitions a spill split pairs into by their own hash, all written, fold one group: the
/// last of them rebuilt, the first that holds any segment, ends it as the partition they split
/// would have. An empty one is never rebuilt, so it cannot.
fn settle_folds(r: &mut Reducer, target: Target) {
    let parts = &mut r.partitions[target.first..][..FAN];
    let last = parts.iter_mut().find(|p| p.newest.is_some());
    if let Some(p) = last.filter(|p| p.fold == Fold::Continues) {
        p.fold = r.fold;
    }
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

/// Words of `ws.order` a group: while spilling, its id and its partition; while folding pairs,
/// a pair's group and a group's pairs.
pub(crate) const ORDER_WORDS: usize = 2;
