//! Resident groups: variable-length keys in one arena, their aggregate rows, and a hash index
//! over the keys.
//!
//! Group `id`'s key is `keys[key_offsets[id]..key_offsets[id + 1]]`, and its aggregate row is
//! `row_words` words at `id * row_words` in `rows` (laid out by [`crate::agg`]), its sketches
//! in the `sketches` arena. Ids are dense and assigned in insertion order; only ids below
//! [`GroupTable::len`] are readable. Keys are appended to the arena and dropped only all at
//! once, so its used length is `key_offsets[len]`; sketches likewise, with [`clear`].
//!
//! Keys are [`crate::key`]'s canonical bytes, built once by the decoder: the table, spill runs
//! and merges all agree on identity by comparing them, without re-encoding.
//!
//! The index is open addressing with linear probing, at most half full, so a probe always
//! reaches an empty slot. A slot holds the key hash's high 32 bits and the group id, so most
//! mismatches are rejected without reading the key. The index is derived state: [`clear`]
//! empties it with the groups.
//!
//! Key, row and hash storage is reserved capacity, initialized on first write: growing those
//! buffers does not zero unused slots. Hash-table buckets are initialized to empty, because
//! empty must be distinguishable from occupied. Stored hashes mean a growth rebuilds the index
//! without hashing keys again.
//!
//! [`group`] is the one find-or-insert: [`upsert`] merges partials into the groups it gives,
//! and the scan's combiner updates them with raw values. Neither allocates: each reports the
//! [`Part`] that ran out instead of growing, and its owner then [`grow`]s that part, spills or
//! flushes.

use crate::agg::{merge_row, row_words, spans, Agg, AggError};
use crate::bytes::le_u64;
use crate::sketch::Arena;
use crate::{vec_with, ConfigError, Invalid};

const EMPTY: u64 = u64::MAX;
const TAG: u64 = !0xffff_ffff;
/// Index slots per group before rounding up to a power of two: at most half full.
const INDEX_FACTOR: usize = 2;

pub(crate) struct GroupTable {
    row_words: usize,
    len: usize,
    /// Groups the table has room for; [`key_offsets`]/[`hashes`]/[`rows`] capacity.
    groups: usize,
    /// Key bytes the arena has room for.
    key_bytes: usize,
    /// `len + 1` offsets, first always 0. Capacity is `groups + 1`.
    key_offsets: Vec<u32>,
    keys: Vec<u8>,
    rows: Vec<u64>,
    /// Each group's key hash, so rebuilding the index reads no key.
    hashes: Vec<u64>,
    sketches: Arena,
    slots: Vec<u64>,
    /// What the table used when it held the most groups, recorded before [`clear`] or a retain
    /// drops them: what [`memory`] reports once it holds fewer.
    fullest: InUse,
}

/// Groups, and the key and sketch arena bytes they use.
#[derive(Clone, Copy, Debug, Default)]
struct InUse {
    groups: usize,
    keys: usize,
    sketches: usize,
}

/// Bytes a part of the table allocated, and those its groups used.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Bytes {
    pub allocated: u64,
    pub live: u64,
}

impl Bytes {
    fn absorb(&mut self, other: Self) {
        self.allocated += other.allocated;
        self.live += other.live;
    }
}

/// Live bytes of aggregate state rows, by kind: [`crate::agg::Agg::words`] words a group each.
/// AVG is a SUM, which carries its count.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct States {
    pub count: u64,
    pub sum_int: u64,
    pub sum_float: u64,
    pub min_max_int: u64,
    pub min_max_float: u64,
    /// A sketch's count and slot; its registers are in [`TableMemory::sketches`].
    pub sketch: u64,
}

/// A table's bytes when it held the most groups, by what holds them ([`memory`]). Live is what
/// those groups used; allocated less live is the index's headroom (it is at most half full)
/// and capacity grown for groups that never came.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TableMemory {
    /// Tables counted.
    pub tables: u64,
    /// Groups held, and the groups there was room for.
    pub groups: u64,
    pub capacity: u64,
    /// Index slots; live is one a group. `index_least` is the index of a table sized for
    /// exactly these groups, so `index_least - index.live` is what the load factor costs.
    pub index: Bytes,
    pub index_least: u64,
    /// Each group's key hash, and its key's end offset.
    pub hashes: Bytes,
    pub offsets: Bytes,
    /// The key arena; `key_fixed` of its live bytes are keys' NULL masks, numeric parts and
    /// string lengths, the rest string values.
    pub keys: Bytes,
    pub key_fixed: u64,
    /// Aggregate state rows, and their live bytes by kind.
    pub rows: Bytes,
    pub states: States,
    /// The sketch arena; live counts slots in use, those that sketches abandoned as they grew
    /// included (less than four times the live sketches' bytes, [`crate::sketch`]).
    pub sketches: Bytes,
    /// The owner's group ids, sorted to flush, spill or output: not the table's, but a
    /// group's all the same.
    pub order: Bytes,
}

impl TableMemory {
    pub fn absorb(&mut self, other: Self) {
        self.tables += other.tables;
        self.groups += other.groups;
        self.capacity += other.capacity;
        self.index.absorb(other.index);
        self.index_least += other.index_least;
        self.hashes.absorb(other.hashes);
        self.offsets.absorb(other.offsets);
        self.keys.absorb(other.keys);
        self.key_fixed += other.key_fixed;
        self.rows.absorb(other.rows);
        let (s, o) = (&mut self.states, other.states);
        s.count += o.count;
        s.sum_int += o.sum_int;
        s.sum_float += o.sum_float;
        s.min_max_int += o.min_max_int;
        s.min_max_float += o.min_max_float;
        s.sketch += o.sketch;
        self.sketches.absorb(other.sketches);
        self.order.absorb(other.order);
    }

    /// Every part's bytes.
    pub fn total(&self) -> Bytes {
        let mut total = Bytes::default();
        for part in [
            self.index,
            self.hashes,
            self.offsets,
            self.keys,
            self.rows,
            self.sketches,
            self.order,
        ] {
            total.absorb(part);
        }
        total
    }
}

/// Breakdown of [`grow`]: exclusive nanoseconds, hashes never recomputed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct GrowNs {
    pub reserve: u64,
    pub slots: u64,
    pub reindex: u64,
}

/// Rows and their keys: row `i`'s key is `keys[key_offsets[i]..key_offsets[i + 1]]`, and its
/// states are `row_words` words at `i * row_words` in `rows`, their sketches in `sketches`.
/// Offsets index `keys` as given, so a range of a larger batch is a batch without rebasing.
/// The decoder builds batches of the table's row width with non-decreasing offsets; [`upsert`]
/// relies on that and only checks the width in debug builds.
#[derive(Clone, Copy)]
pub struct Batch<'a> {
    pub key_offsets: &'a [u32],
    pub keys: &'a [u8],
    pub rows: &'a [u64],
    pub sketches: &'a [u8],
}

impl<'a> Batch<'a> {
    pub fn len(&self) -> usize {
        self.key_offsets.len() - 1
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn key(&self, i: usize) -> &'a [u8] {
        &self.keys[self.key_offsets[i] as usize..self.key_offsets[i + 1] as usize]
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Consumed {
    All,
    /// The table is full: this many leading rows were applied, and the next one needs a new
    /// group that does not fit, for want of the [`Part`], or its sketches need more arena than
    /// is left. Nothing from it or any later row was applied.
    Full(usize, Part),
}

/// What a full table ran out of. Each grows on its own ([`grow`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Part {
    /// Groups: their key offsets, rows, hashes and index.
    Groups,
    /// The key arena.
    Keys,
    /// The sketch arena.
    Sketches,
}

impl GroupTable {
    /// Fails as [`bytes_for`] does, or with `OutOfMemory`.
    pub fn new(
        groups: usize,
        key_bytes: usize,
        sketch_bytes: usize,
        row_words: usize,
    ) -> Result<Self, ConfigError> {
        bytes_for(groups, key_bytes, sketch_bytes, row_words)?;
        let mut key_offsets = vec_with(groups + 1)?;
        key_offsets.push(0);
        Ok(Self {
            row_words,
            len: 0,
            groups,
            key_bytes,
            key_offsets,
            keys: vec_with(key_bytes)?,
            rows: vec_with(groups.saturating_mul(row_words))?,
            hashes: vec_with(groups)?,
            sketches: Arena::new(sketch_bytes)?,
            slots: empty_slots(slot_count(groups, INDEX_FACTOR).ok_or(ConfigError::TooLarge)?)?,
            fullest: InUse::default(),
        })
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Groups, key bytes or sketch bytes the table has room for in all.
    pub(crate) fn capacity(&self, part: Part) -> usize {
        match part {
            Part::Groups => self.groups,
            Part::Keys => self.key_bytes,
            Part::Sketches => self.sketches.capacity(),
        }
    }

    pub fn key(&self, id: usize) -> &[u8] {
        let offsets = &self.key_offsets[..=self.len];
        &self.keys[offsets[id] as usize..offsets[id + 1] as usize]
    }

    pub fn row(&self, id: usize) -> &[u64] {
        &self.rows[..self.len * self.row_words][id * self.row_words..][..self.row_words]
    }

    /// Its rows, `row_words` each, and their sketches' arena: what updating a group's states
    /// changes. Only the rows of ids below [`GroupTable::len`] are groups'.
    pub(crate) fn states_mut(&mut self) -> (&mut [u64], &mut Arena) {
        (&mut self.rows, &mut self.sketches)
    }

    /// The bytes the rows' sketches are in.
    pub fn sketches(&self) -> &[u8] {
        self.sketches.bytes()
    }

    /// The groups in `ids`, as a [`Batch`].
    #[cfg(test)]
    pub fn groups(&self, ids: core::ops::Range<usize>) -> Batch<'_> {
        let rw = self.row_words;
        Batch {
            key_offsets: &self.key_offsets[..=self.len][ids.start..=ids.end],
            keys: &self.keys,
            rows: &self.rows[..self.len * rw][ids.start * rw..ids.end * rw],
            sketches: self.sketches.bytes(),
        }
    }
}

/// Bytes [`GroupTable::new`] allocates. [`Invalid::Groups`] when `groups` is outside
/// `1..u32::MAX` (ids must leave room for the empty slot marker), [`Invalid::KeyArena`] when
/// key offsets would not fit a `u32`, and `TooLarge` when sketch slots would not, or the size
/// overflows.
///
/// The caller makes `key_bytes` hold the longest key, and `sketch_bytes` a longest sketch of
/// each aggregate, so every row fits an empty table and a spill always makes progress.
pub fn bytes_for(
    groups: usize,
    key_bytes: usize,
    sketch_bytes: usize,
    row_words: usize,
) -> Result<usize, ConfigError> {
    if !(1..u32::MAX as usize).contains(&groups) {
        return Err(ConfigError::Invalid(Invalid::Groups));
    }
    if u32::try_from(key_bytes).is_err() {
        return Err(ConfigError::Invalid(Invalid::KeyArena));
    }
    if u32::try_from(sketch_bytes).is_err() {
        return Err(ConfigError::TooLarge);
    }
    let total = || {
        let offsets = groups.checked_add(1)?.checked_mul(4)?;
        // Rows, a hash a group, and the index.
        let words = groups
            .checked_mul(row_words)?
            .checked_add(groups)?
            .checked_add(slot_count(groups, INDEX_FACTOR)?)?;
        offsets
            .checked_add(key_bytes)?
            .checked_add(sketch_bytes)?
            .checked_add(words.checked_mul(8)?)
    };
    total().ok_or(ConfigError::TooLarge)
}

/// Index slots: at least `factor` times the capacity, rounded up to a power of two.
fn slot_count(groups: usize, factor: usize) -> Option<usize> {
    groups.checked_mul(factor)?.checked_next_power_of_two()
}

fn empty_slots(n: usize) -> Result<Vec<u64>, ConfigError> {
    let mut slots = vec_with(n)?;
    slots.resize(n, EMPTY);
    Ok(slots)
}

/// Capacity for exactly `cap` items, as `bytes_for` counts them. `try_reserve_exact` counts
/// from the length: a key arena that grows is rarely full, its next key not fitting.
fn reserve_vec<T>(v: &mut Vec<T>, cap: usize) -> Result<(), ConfigError> {
    v.try_reserve_exact(cap.saturating_sub(v.len()))
        .map_err(|_| ConfigError::OutOfMemory)
}

fn grow_tick() -> Option<std::time::Instant> {
    #[cfg(not(target_arch = "wasm32"))]
    {
        Some(std::time::Instant::now())
    }
    #[cfg(target_arch = "wasm32")]
    {
        None
    }
}

fn grow_elapsed(start: Option<std::time::Instant>) -> u64 {
    #[cfg(not(target_arch = "wasm32"))]
    {
        start
            .and_then(|t| u64::try_from(t.elapsed().as_nanos()).ok())
            .unwrap_or(0)
    }
    #[cfg(target_arch = "wasm32")]
    {
        let _ = start;
        0
    }
}

/// A key's group: one the table held, or one just inserted, whose row's words are stale until
/// its caller sets them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Group {
    Old(usize),
    New(usize),
}

/// `key`'s group, inserted when new: the one find-or-insert of the reducer's table and the
/// scan's combiner. `Err(part)`, the table unchanged, when the key is new and `part` has no room
/// for it. A new group's row is `first`, or empty words to update in place.
pub(crate) fn group(t: &mut GroupTable, key: &[u8], first: Option<&[u64]>) -> Result<Group, Part> {
    let hash = hash_key(key);
    let slot = match find(t, key, hash) {
        Ok(id) => return Ok(Group::Old(id)),
        Err(slot) => slot,
    };
    let id = t.len;
    if id == t.groups {
        return Err(Part::Groups);
    }
    let end = t.keys.len() + key.len();
    if end > t.key_bytes {
        return Err(Part::Keys);
    }
    t.keys.extend_from_slice(key);
    t.key_offsets.push(end as u32);
    t.hashes.push(hash);
    t.slots[slot] = (hash & TAG) | id as u64;
    t.len += 1;
    match first {
        Some(row) => t.rows.extend_from_slice(row),
        None => t.rows.resize(t.rows.len() + t.row_words, 0),
    }
    Ok(Group::New(id))
}

/// Take back the group [`group`] last inserted. No key inserted since probed past its slot, so
/// emptying the slot leaves every other key where a probe finds it.
fn forget_last(t: &mut GroupTable) {
    let id = t.len - 1;
    let (mask, entry) = (t.slots.len() - 1, (t.hashes[id] & TAG) | id as u64);
    let mut at = t.hashes[id] as usize & mask;
    while t.slots[at] != entry {
        at = (at + 1) & mask;
    }
    t.slots[at] = EMPTY;
    t.keys.truncate(t.key_offsets[id] as usize);
    t.key_offsets.pop();
    t.hashes.pop();
    t.rows.truncate(id * t.row_words);
    t.len = id;
}

/// Merge each row of `batch` into its key's group, inserting groups while the groups, the key
/// arena and the sketch arena have room. A row is checked against what it needs before anything
/// changes, so an existing group without sketches to grow still merges when they have run out.
///
/// An error is terminal. The failing row's group is unchanged, but the rows before it were
/// applied, so the table no longer corresponds to a prefix the caller tracks: the reducer must
/// fail rather than spill or resume.
pub(crate) fn upsert(t: &mut GroupTable, aggs: &[Agg], batch: Batch) -> Result<Consumed, AggError> {
    let rw = t.row_words;
    debug_assert_eq!(row_words(aggs), rw);
    debug_assert_eq!(batch.rows.len(), batch.len() * rw);
    let sketched = aggs.contains(&Agg::Sketch);
    for i in 0..batch.len() {
        let (key, row) = (batch.key(i), &batch.rows[i * rw..][..rw]);
        // Without sketches to place, a new group's row is the partial's, copied once.
        let group = match group(t, key, (!sketched).then_some(row)) {
            Ok(group) => group,
            Err(part) => return Ok(Consumed::Full(i, part)),
        };
        let (Group::Old(id) | Group::New(id)) = group;
        let (new, dst) = (group == Group::New(id), &mut t.rows[id * rw..][..rw]);
        if new && !sketched {
            clear_empty(aggs, dst);
            continue;
        }
        match merge_row(aggs, dst, &mut t.sketches, row, batch.sketches) {
            Ok(()) => {}
            Err(AggError::Full) => {
                if new {
                    forget_last(t);
                }
                return Ok(Consumed::Full(i, Part::Sketches));
            }
            Err(error) => return Err(error),
        }
    }
    Ok(Consumed::All)
}

/// Zero `row`'s empty aggregates' spans: a partial's row taken as a new group's.
fn clear_empty(aggs: &[Agg], row: &mut [u64]) {
    for (_, span) in spans(aggs) {
        if row[span.start] == 0 {
            row[span].fill(0);
        }
    }
}

fn in_use(t: &GroupTable) -> InUse {
    InUse {
        groups: t.len,
        keys: t.keys.len(),
        sketches: t.sketches.used(),
    }
}

/// Record what the table uses if it holds the most groups yet: called before groups are dropped.
fn note_fullest(t: &mut GroupTable) {
    if t.len > t.fullest.groups {
        t.fullest = in_use(t);
    }
}

/// The table's bytes: allocated as it is now, which no part shrinks, and live when it held the
/// most groups, its rows' states split by `aggs` and its keys' fixed part `key_fixed` bytes
/// each ([`crate::schema::Schema::key_fixed`]). The order is the owner's to fill.
pub(crate) fn memory(t: &GroupTable, aggs: &[Agg], key_fixed: usize) -> TableMemory {
    debug_assert_eq!(row_words(aggs), t.row_words);
    let now = in_use(t);
    let used = match now.groups >= t.fullest.groups {
        true => now,
        false => t.fullest,
    };
    let (n, words) = (used.groups as u64, |len: usize| 8 * len as u64);
    let mut states = States::default();
    for &agg in aggs {
        let kind = match agg {
            Agg::Count => &mut states.count,
            Agg::SumInt => &mut states.sum_int,
            Agg::SumFloat => &mut states.sum_float,
            Agg::MinInt | Agg::MaxInt => &mut states.min_max_int,
            Agg::MinFloat | Agg::MaxFloat => &mut states.min_max_float,
            Agg::Sketch => &mut states.sketch,
        };
        *kind += n * words(agg.words());
    }
    TableMemory {
        tables: 1,
        groups: n,
        capacity: t.groups as u64,
        index: Bytes {
            allocated: words(t.slots.len()),
            live: words(used.groups),
        },
        index_least: match used.groups {
            0 => 0,
            g => slot_count(g, INDEX_FACTOR).map_or(0, words),
        },
        hashes: Bytes {
            allocated: words(t.hashes.capacity()),
            live: words(used.groups),
        },
        offsets: Bytes {
            allocated: 4 * t.key_offsets.capacity() as u64,
            live: 4 * (n + 1),
        },
        keys: Bytes {
            allocated: t.keys.capacity() as u64,
            live: used.keys as u64,
        },
        key_fixed: n * key_fixed as u64,
        rows: Bytes {
            allocated: words(t.rows.capacity()),
            live: n * words(t.row_words),
        },
        states,
        sketches: Bytes {
            allocated: t.sketches.capacity() as u64,
            live: used.sketches as u64,
        },
        order: Bytes::default(),
    }
}

/// Drop every group, keeping the buffers. Arena bytes stay but are unreachable.
pub(crate) fn clear(t: &mut GroupTable) {
    note_fullest(t);
    t.slots.fill(EMPTY);
    t.sketches.clear();
    t.key_offsets.truncate(1);
    t.keys.clear();
    t.rows.clear();
    t.hashes.clear();
    t.len = 0;
}

/// Free every buffer of an empty table that nothing is put in again, and return the bytes it
/// held, as [`bytes_for`] counts them. The table then has room for nothing, and releasing it
/// again frees nothing.
pub(crate) fn release(t: &mut GroupTable) -> Result<usize, ConfigError> {
    debug_assert!(t.is_empty(), "released a table holding groups");
    if t.groups == 0 {
        return Ok(0);
    }
    let held = bytes_for(t.groups, t.key_bytes, t.sketches.capacity(), t.row_words)?;
    *t = GroupTable {
        row_words: t.row_words,
        len: 0,
        groups: 0,
        key_bytes: 0,
        key_offsets: Vec::new(),
        keys: Vec::new(),
        rows: Vec::new(),
        hashes: Vec::new(),
        sketches: Arena::new(0)?,
        slots: Vec::new(),
        fullest: t.fullest,
    };
    Ok(held)
}

/// Keep only the groups `keep` accepts, in id order, and rebuild the index over them. Sketches
/// stay where they are: their slots move with their rows.
#[cfg(test)]
pub(crate) fn retain(t: &mut GroupTable, keep: impl Fn(&[u8], &[u64]) -> bool) {
    let rw = t.row_words;
    let (mut kept, mut start) = (0, 0);
    for id in 0..t.len {
        // Kept groups move only towards the front, so group `id` is read before it is written
        // over.
        let end = t.key_offsets[id + 1] as usize;
        if keep(&t.keys[start..end], &t.rows[id * rw..][..rw]) {
            let at = t.key_offsets[kept] as usize;
            t.keys.copy_within(start..end, at);
            t.key_offsets[kept + 1] = (at + end - start) as u32;
            t.rows.copy_within(id * rw..(id + 1) * rw, kept * rw);
            t.hashes[kept] = t.hashes[id];
            kept += 1;
        }
        start = end;
    }
    compact_len(t, kept);
    reindex(t);
}

/// Keep only `ids`, in increasing id order, and rebuild the index. `ids` is sorted in place.
pub(crate) fn retain_ids(t: &mut GroupTable, ids: &mut [u32]) {
    ids.sort_unstable();
    let rw = t.row_words;
    let mut kept = 0;
    for &id in ids.iter() {
        let id = id as usize;
        let start = t.key_offsets[id] as usize;
        let end = t.key_offsets[id + 1] as usize;
        let at = t.key_offsets[kept] as usize;
        t.keys.copy_within(start..end, at);
        t.key_offsets[kept + 1] = (at + end - start) as u32;
        t.rows.copy_within(id * rw..(id + 1) * rw, kept * rw);
        t.hashes[kept] = t.hashes[id];
        kept += 1;
    }
    compact_len(t, kept);
    reindex(t);
}

/// Keep the first `kept` groups. The kept ones have moved to the front, but no length has
/// changed yet, so what the table used before is still read.
fn compact_len(t: &mut GroupTable, kept: usize) {
    note_fullest(t);
    t.len = kept;
    t.key_offsets.truncate(kept + 1);
    t.keys.truncate(t.key_offsets[kept] as usize);
    t.rows.truncate(kept * t.row_words);
    t.hashes.truncate(kept);
}

/// Grow `part` to hold `to` groups or bytes, at least what it holds. Key, row and hash buffers
/// reserve capacity without zeroing unused slots. Growing the groups rebuilds the index, whose
/// size follows them, from stored hashes. A refusal before the index leaves extra reserved
/// capacity, which is harmless.
pub(crate) fn grow(t: &mut GroupTable, part: Part, to: usize) -> Result<GrowNs, ConfigError> {
    let mut ns = GrowNs::default();
    match part {
        Part::Groups => {
            let slots = slot_count(to, INDEX_FACTOR).ok_or(ConfigError::TooLarge)?;
            let rows = to.checked_mul(t.row_words).ok_or(ConfigError::TooLarge)?;
            let t0 = grow_tick();
            reserve_vec(&mut t.rows, rows)?;
            reserve_vec(&mut t.hashes, to)?;
            reserve_vec(&mut t.key_offsets, to + 1)?;
            t.groups = to;
            ns.reserve = grow_elapsed(t0);
            if slots > t.slots.len() {
                // The old index is freed before the new one is allocated, so growing never
                // holds two. A refusal leaves the table with no index: it must not be read
                // again, which holds because `OutOfMemory` ends its reducer.
                let t0 = grow_tick();
                t.slots = Vec::new();
                t.slots = empty_slots(slots)?;
                ns.slots = grow_elapsed(t0);
                let t0 = grow_tick();
                reindex(t);
                ns.reindex = grow_elapsed(t0);
            }
            Ok(ns)
        }
        Part::Keys => {
            let t0 = grow_tick();
            reserve_vec(&mut t.keys, to)?;
            t.key_bytes = to;
            ns.reserve = grow_elapsed(t0);
            Ok(ns)
        }
        Part::Sketches => {
            let t0 = grow_tick();
            t.sketches.grow(to)?;
            ns.reserve = grow_elapsed(t0);
            Ok(ns)
        }
    }
}

/// Bytes of the largest buffer of `part` at a capacity of `n` groups or bytes that growing it
/// from there holds beside its new one. Not the index, which [`grow`] frees first.
pub(crate) fn largest_buffer(part: Part, n: usize, row_words: usize) -> Result<usize, ConfigError> {
    let largest = || match part {
        Part::Groups => {
            let offsets = n.checked_add(1)?.checked_mul(4)?;
            let hashes = n.checked_mul(8)?;
            Some(
                offsets
                    .max(hashes)
                    .max(n.checked_mul(row_words)?.checked_mul(8)?),
            )
        }
        Part::Keys | Part::Sketches => Some(n),
    };
    largest().ok_or(ConfigError::TooLarge)
}

/// Rebuild the index over the groups.
fn reindex(t: &mut GroupTable) {
    t.slots.fill(EMPTY);
    let mask = t.slots.len() - 1;
    for (id, &hash) in t.hashes[..t.len].iter().enumerate() {
        // Every key is distinct, so its group goes in the first empty slot from its hash.
        let mut at = hash as usize & mask;
        while t.slots[at] != EMPTY {
            at = (at + 1) & mask;
        }
        t.slots[at] = (hash & TAG) | id as u64;
    }
}

/// `Ok(id)` of `key`'s group, or `Err(slot)`: the empty slot where it belongs.
pub(crate) fn find(t: &GroupTable, key: &[u8], hash: u64) -> Result<usize, usize> {
    let mask = t.slots.len() - 1;
    let mut at = hash as usize & mask;
    loop {
        let slot = t.slots[at];
        if slot == EMPTY {
            return Err(at);
        }
        let id = (slot & !TAG) as usize;
        if slot & TAG == hash & TAG && t.key(id) == key {
            return Ok(id);
        }
        at = (at + 1) & mask;
    }
}

/// Hashes the key eight bytes at a time, the last eight overlapping the word before when the
/// length is not a multiple of eight, so there is no variable-length copy. The length, mixed in
/// first, keeps keys that share those words apart. Keys shorter than a word are rare: a grouped
/// canonical key has at least twelve bytes, and an ungrouped one none.
pub(crate) fn hash_key(key: &[u8]) -> u64 {
    let mix = |h: u64, w: u64| (h ^ w).wrapping_mul(0xbf58_476d_1ce4_e5b9).rotate_left(31);
    let mut h = 0x9e37_79b9_7f4a_7c15 ^ key.len() as u64;
    if key.len() < 8 {
        let mut word = [0; 8];
        word[..key.len()].copy_from_slice(key);
        h = mix(h, u64::from_le_bytes(word));
    } else {
        let mut at = 0;
        while at + 8 < key.len() {
            h = mix(h, le_u64(key, at));
            at += 8;
        }
        h = mix(h, le_u64(key, key.len() - 8));
    }
    h ^= h >> 33;
    h = h.wrapping_mul(0xff51_afd7_ed55_8ccd);
    h ^= h >> 33;
    h = h.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
    h ^ (h >> 33)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agg::{read_at, write_at, State};
    use crate::testutil::{Groups, Rng};
    use std::collections::HashMap;
    use std::mem::size_of;

    const AGGS: [Agg; 2] = [Agg::Count, Agg::SumInt];
    /// Count (1 word) and SumInt (3 words).
    const RW: usize = 4;

    /// A row counting `count` and summing `sum`.
    fn row(count: u64, sum: i128) -> [u64; RW] {
        let mut row = [0; RW];
        write_at(&AGGS, &mut row, 0, State::Count(count)).unwrap();
        let sum = State::Int { count, value: sum };
        write_at(&AGGS, &mut row, 1, sum).unwrap();
        row
    }

    /// Distinct values have distinct keys of 4 to 14 bytes.
    fn key(k: u64) -> Vec<u8> {
        let mut key = (k as u32).to_le_bytes().to_vec();
        key.resize(4 + (k % 11) as usize, 0xab);
        key
    }

    /// `n` rows with keys drawn from `distinct` values; each row counts 1 and sums `i`.
    fn input(seed: u64, n: usize, distinct: u64) -> Groups {
        let mut rng = Rng::new(seed);
        let mut rows = Groups::new(RW);
        for i in 0..n {
            rows.push(&key(rng.below(distinct)), &row(1, i as i128));
        }
        rows
    }

    type Summary = HashMap<Vec<u8>, Vec<State>>;

    fn reference(batch: Batch) -> Summary {
        let mut out: HashMap<Vec<u8>, Vec<u64>> = HashMap::new();
        for i in 0..batch.len() {
            let acc = out.entry(batch.key(i).to_vec()).or_insert(vec![0; RW]);
            let mut none = Arena::new(0).unwrap();
            merge_row(&AGGS, acc, &mut none, &batch.rows[i * RW..][..RW], &[]).unwrap();
        }
        out.into_iter()
            .map(|(k, r)| (k, (0..AGGS.len()).map(|i| read_at(&AGGS, &r, i)).collect()))
            .collect()
    }

    fn groups(t: &GroupTable) -> Summary {
        reference(t.groups(0..t.len()))
    }

    fn key_bytes_used(t: &GroupTable) -> usize {
        t.key_offsets[t.len] as usize
    }

    #[test]
    fn groups_match_a_reference_whatever_the_batch_size() {
        let rows = input(3, 2000, 300);
        let expect = reference(rows.all());
        for size in [1, 7, 64, 2000] {
            let mut t = GroupTable::new(300, 300 * 14, 0, RW).unwrap();
            for start in (0..2000).step_by(size) {
                let batch = rows.batch(start..(start + size).min(2000));
                assert_eq!(upsert(&mut t, &AGGS, batch), Ok(Consumed::All));
            }
            assert_eq!(groups(&t), expect, "batch size {size}");
            // Each distinct key is stored once.
            let stored: usize = expect.keys().map(Vec::len).sum();
            assert_eq!(key_bytes_used(&t), stored);
        }
    }

    /// Fill `t` from `rows`, then check that it stopped, out of `part`, at the first row whose
    /// new group does not fit, holding exactly the prefix, and that retrying that row changes
    /// nothing.
    fn fill_until_full(t: &mut GroupTable, rows: &Groups, part: Part) -> usize {
        let Ok(Consumed::Full(n, out_of)) = upsert(t, &AGGS, rows.all()) else {
            panic!("expected the table to fill")
        };
        assert_eq!(out_of, part);
        let prefix = reference(rows.batch(0..n));
        assert_eq!(groups(t), prefix);
        assert!(!prefix.contains_key(rows.all().key(n)));
        let (len, used) = (t.len(), key_bytes_used(t));
        assert_eq!(
            upsert(t, &AGGS, rows.batch(n..rows.len())),
            Ok(Consumed::Full(0, part))
        );
        assert_eq!((groups(t), t.len(), key_bytes_used(t)), (prefix, len, used));
        n
    }

    #[test]
    fn a_table_out_of_groups_stops_at_the_first_new_key() {
        let rows = input(5, 500, 100);
        let mut t = GroupTable::new(10, 10_000, 0, RW).unwrap();
        fill_until_full(&mut t, &rows, Part::Groups);
        assert_eq!(t.len(), 10);
    }

    #[test]
    fn a_table_out_of_arena_stops_at_the_first_key_that_does_not_fit() {
        let rows = input(7, 500, 100);
        let mut t = GroupTable::new(100, 60, 0, RW).unwrap();
        let n = fill_until_full(&mut t, &rows, Part::Keys);
        assert!(t.len() < 100);
        assert!(key_bytes_used(&t) + rows.all().key(n).len() > 60);
    }

    #[test]
    fn a_table_grown_whenever_it_fills_holds_what_one_large_enough_does() {
        let rows = input(11, 3000, 700);
        let mut t = GroupTable::new(1, 14, 0, RW).unwrap();
        let mut from = 0;
        while let Consumed::Full(n, part) = upsert(&mut t, &AGGS, rows.batch(from..3000)).unwrap() {
            let before = groups(&t);
            let to = 2 * t.capacity(part);
            grow(&mut t, part, to).unwrap();
            assert_eq!(groups(&t), before, "grown {part:?}");
            // Exactly what `bytes_for` counts, however full the part was.
            let held = (t.keys.capacity(), t.rows.capacity(), t.hashes.capacity());
            assert_eq!(
                held,
                (t.key_bytes, t.groups * RW, t.groups),
                "grown {part:?}"
            );
            assert_eq!(t.key_offsets.capacity(), t.groups + 1);
            from += n;
        }
        assert_eq!(groups(&t), reference(rows.all()));
        assert!(t.capacity(Part::Groups) >= 700 && t.capacity(Part::Keys) >= key_bytes_used(&t));
    }

    #[test]
    fn memory_counts_what_bytes_for_allocates_and_what_the_groups_use() {
        let mut t = GroupTable::new(300, 300 * 14, 0, RW).unwrap();
        upsert(&mut t, &AGGS, input(3, 2000, 300).all()).unwrap();
        let m = memory(&t, &AGGS, 4);
        let n = t.len() as u64;
        assert_eq!(
            m.total().allocated,
            bytes_for(300, 300 * 14, 0, RW).unwrap() as u64
        );
        assert_eq!((m.tables, m.groups, m.capacity), (1, n, 300));
        assert_eq!(
            (m.keys.live, m.key_fixed),
            (key_bytes_used(&t) as u64, 4 * n)
        );
        assert_eq!(
            (m.index.live, m.hashes.live, m.offsets.live),
            (8 * n, 8 * n, 4 * (n + 1))
        );
        assert_eq!(
            m.index_least,
            8 * slot_count(t.len(), INDEX_FACTOR).unwrap() as u64
        );
        // COUNT is a word and SUM three: the row.
        let states = States {
            count: 8 * n,
            sum_int: 24 * n,
            ..States::default()
        };
        assert_eq!((m.states, m.rows.live), (states, 32 * n));
    }

    #[test]
    fn memory_reports_the_fullest_table_once_it_holds_fewer() {
        let mut t = GroupTable::new(300, 300 * 14, 0, RW).unwrap();
        upsert(&mut t, &AGGS, input(3, 2000, 300).all()).unwrap();
        let full = memory(&t, &AGGS, 4);
        // Fewer groups after a clear, then after keeping two: still the fullest.
        clear(&mut t);
        upsert(&mut t, &AGGS, input(5, 100, 20).all()).unwrap();
        assert_eq!(memory(&t, &AGGS, 4), full);
        retain_ids(&mut t, &mut [3, 0]);
        assert_eq!(memory(&t, &AGGS, 4), full);
        // More groups than ever, in a table grown for them: those, and what it holds now.
        grow(&mut t, Part::Groups, 600).unwrap();
        grow(&mut t, Part::Keys, 600 * 14).unwrap();
        let more = input(7, 4000, 500);
        assert_eq!(upsert(&mut t, &AGGS, more.all()), Ok(Consumed::All));
        let m = memory(&t, &AGGS, 4);
        assert!(m.groups > full.groups);
        assert_eq!(
            (m.groups, m.keys.live),
            (t.len() as u64, key_bytes_used(&t) as u64)
        );
        assert_eq!(
            m.total().allocated,
            bytes_for(600, 600 * 14, 0, RW).unwrap() as u64
        );
    }

    #[test]
    fn a_refused_growth_leaves_the_table_as_it_was() {
        let rows = input(13, 500, 100);
        let mut t = GroupTable::new(10, 1000, 16, RW).unwrap();
        let n = fill_until_full(&mut t, &rows, Part::Groups);
        let before = groups(&t);
        // Rows of `isize::MAX` bytes and more, and a key arena of that, are always refused: the
        // groups' growth is refused at its rows, before it frees the index.
        let huge = isize::MAX as usize / 8;
        assert_eq!(
            grow(&mut t, Part::Groups, huge),
            Err(ConfigError::OutOfMemory)
        );
        assert_eq!(
            grow(&mut t, Part::Keys, isize::MAX as usize),
            Err(ConfigError::OutOfMemory)
        );
        assert_eq!(
            grow(&mut t, Part::Sketches, 1 << 32),
            Err(ConfigError::TooLarge)
        );
        assert_eq!((t.capacity(Part::Groups), groups(&t)), (10, before));
        assert_eq!(t.capacity(Part::Keys), 1000);
        // It is still full at the same row, and grows.
        let rest = rows.batch(n..rows.len());
        assert_eq!(
            upsert(&mut t, &AGGS, rest),
            Ok(Consumed::Full(0, Part::Groups))
        );
        grow(&mut t, Part::Groups, 200).unwrap();
        assert_eq!(upsert(&mut t, &AGGS, rest), Ok(Consumed::All));
        assert_eq!(groups(&t), reference(rows.all()));
    }

    #[test]
    fn existing_groups_still_merge_once_groups_or_arena_run_out() {
        let rows = input(9, 40, 4);
        let distinct = reference(rows.all());
        let exact_arena = distinct.keys().map(Vec::len).sum();
        for (groups_cap, key_bytes) in [(distinct.len(), 1000), (100, exact_arena)] {
            let mut t = GroupTable::new(groups_cap, key_bytes, 0, RW).unwrap();
            assert_eq!(upsert(&mut t, &AGGS, rows.all()), Ok(Consumed::All));
            assert_eq!(t.len(), distinct.len());
            assert_eq!(upsert(&mut t, &AGGS, rows.all()), Ok(Consumed::All));
            let mut twice = Groups::new(RW);
            for _ in 0..2 {
                for i in 0..rows.len() {
                    twice.push(rows.key(i), rows.row(i));
                }
            }
            assert_eq!(groups(&t), reference(twice.all()));
        }
    }

    /// A group of a count and a sketch, keyed `k`, its sketch the test model's of `values`.
    fn sketched(k: u64, values: core::ops::Range<i64>) -> (Vec<u8>, [u64; 3], Vec<u8>) {
        let mut hll = crate::testutil::hll::Hll::new();
        values.for_each(|v| hll.insert_i64(v));
        let mut sketch = Vec::new();
        hll.encode(&mut sketch);
        let slot = crate::sketch::Slot::of(0..sketch.len());
        (key(k), [1, 1, slot.word()], sketch)
    }

    #[test]
    fn a_table_out_of_sketch_arena_stops_at_the_first_row_whose_sketches_do_not_fit() {
        fn apply(
            t: &mut GroupTable,
            (key, row, sketch): (Vec<u8>, [u64; 3], Vec<u8>),
        ) -> Result<Consumed, AggError> {
            let mut g = Groups::new(3);
            g.push(&key, &row);
            let one = Batch {
                sketches: &sketch,
                ..g.all()
            };
            upsert(t, &[Agg::Count, Agg::Sketch], one)
        }
        let sketches = |t: &GroupTable, id: usize| {
            crate::agg::sketch_in(&t.row(id)[1..], t.sketches()).to_vec()
        };
        // Room for two small sketches' slots and no more.
        let mut t = GroupTable::new(10, 1000, 2 * 17, 3).unwrap();
        assert_eq!(apply(&mut t, sketched(1, 0..3)), Ok(Consumed::All));
        assert_eq!(apply(&mut t, sketched(2, 0..2)), Ok(Consumed::All));
        // A new group, and an existing one whose sketch must move, are both full, and change
        // nothing.
        let before = (t.len(), t.row(0).to_vec(), sketches(&t, 0));
        let full = Ok(Consumed::Full(0, Part::Sketches));
        assert_eq!(apply(&mut t, sketched(3, 0..1)), full);
        assert_eq!(apply(&mut t, sketched(1, 3..20)), full);
        assert_eq!((t.len(), t.row(0).to_vec(), sketches(&t, 0)), before);
        // One that grows in place still merges.
        assert_eq!(apply(&mut t, sketched(1, 0..4)), Ok(Consumed::All));
        assert_eq!(sketches(&t, 0), sketched(1, 0..4).2);
        // Clearing frees the arena.
        clear(&mut t);
        assert_eq!(apply(&mut t, sketched(3, 0..1)), Ok(Consumed::All));
        assert_eq!(apply(&mut t, sketched(4, 0..4)), Ok(Consumed::All));
        // Full again, then grown, the arena takes both rows, its slots where they were.
        assert_eq!(apply(&mut t, sketched(5, 0..1)), full);
        assert_eq!(apply(&mut t, sketched(4, 4..20)), full);
        let before = (t.len(), t.row(1).to_vec(), sketches(&t, 1));
        grow(&mut t, Part::Sketches, 1000).unwrap();
        assert_eq!((t.len(), t.row(1).to_vec(), sketches(&t, 1)), before);
        assert_eq!(apply(&mut t, sketched(5, 0..1)), Ok(Consumed::All));
        assert_eq!(apply(&mut t, sketched(4, 4..20)), Ok(Consumed::All));
        assert_eq!(sketches(&t, 1), sketched(4, 0..20).2);
        // The arena's bytes in use, abandoned slots included, and each group's count and slot.
        let m = memory(&t, &[Agg::Count, Agg::Sketch], 0);
        assert_eq!(
            m.sketches,
            Bytes {
                allocated: 1000,
                live: t.sketches.used() as u64
            }
        );
        assert_eq!((m.states.count, m.states.sketch), (8 * 3, 16 * 3));
    }

    #[test]
    fn a_cleared_table_behaves_like_a_new_one() {
        // Long keys first, so the arena holds stale bytes past the short keys that follow.
        let mut long = Groups::new(RW);
        for k in 0..64u64 {
            long.push(&[k as u8; 40], &row(1, 1));
        }
        let mut used = GroupTable::new(64, 64 * 40, 0, RW).unwrap();
        upsert(&mut used, &AGGS, long.all()).unwrap();
        clear(&mut used);
        let short = input(13, 50, 40);
        upsert(&mut used, &AGGS, short.all()).unwrap();
        clear(&mut used);
        upsert(&mut used, &AGGS, short.all()).unwrap();
        let mut fresh = GroupTable::new(64, 64 * 40, 0, RW).unwrap();
        upsert(&mut fresh, &AGGS, short.all()).unwrap();
        assert_eq!(groups(&used), groups(&fresh));
        assert_eq!(key_bytes_used(&used), key_bytes_used(&fresh));
        assert!(!groups(&used).contains_key(&[0; 40][..]));
    }

    #[test]
    fn retained_groups_keep_their_order_and_their_index() {
        let rows = input(17, 3000, 400);
        let mut t = GroupTable::new(400, 400 * 14, 0, RW).unwrap();
        upsert(&mut t, &AGGS, rows.all()).unwrap();
        // Keep every group with more than 7 rows: some runs of kept groups, some of dropped.
        let kept = |row: &[u64]| row[0] > 7;
        let expect: Vec<(Vec<u8>, Vec<u64>)> = (0..t.len())
            .filter(|&id| kept(t.row(id)))
            .map(|id| (t.key(id).to_vec(), t.row(id).to_vec()))
            .collect();
        assert!(!expect.is_empty() && expect.len() < t.len());
        retain(&mut t, |_, row| kept(row));
        let got: Vec<_> = (0..t.len())
            .map(|id| (t.key(id).to_vec(), t.row(id).to_vec()))
            .collect();
        assert_eq!(got, expect);
        assert_eq!(
            key_bytes_used(&t),
            expect.iter().map(|(k, _)| k.len()).sum()
        );
        // The index finds every kept group and no dropped one: the rows again merge into the
        // kept groups and recreate the dropped ones, as they would into the kept groups alone.
        let mut expect_table = GroupTable::new(400, 400 * 14, 0, RW).unwrap();
        let mut survivors = Groups::new(RW);
        for (key, row) in &expect {
            survivors.push(key, row);
        }
        upsert(&mut expect_table, &AGGS, survivors.all()).unwrap();
        upsert(&mut expect_table, &AGGS, rows.all()).unwrap();
        assert_eq!(upsert(&mut t, &AGGS, rows.all()), Ok(Consumed::All));
        assert_eq!(t.len(), expect_table.len());
        assert_eq!(groups(&t), groups(&expect_table));
    }

    #[test]
    fn keys_differing_only_in_length_or_trailing_zeros_are_separate_groups() {
        let keys: [&[u8]; 6] = [b"", b"\0", &[0; 8], &[0; 9], b"ab", b"ab\0"];
        let mut rows = Groups::new(RW);
        for (i, key) in keys.iter().enumerate() {
            rows.push(key, &row(1, i as i128));
            rows.push(key, &row(1, i as i128));
        }
        let mut t = GroupTable::new(8, 64, 0, RW).unwrap();
        assert_eq!(upsert(&mut t, &AGGS, rows.all()), Ok(Consumed::All));
        assert_eq!(t.len(), keys.len());
        assert_eq!(groups(&t), reference(rows.all()));
    }

    #[test]
    fn groups_read_back_as_a_batch() {
        let rows = input(15, 300, 120);
        let mut t = GroupTable::new(120, 120 * 14, 0, RW).unwrap();
        upsert(&mut t, &AGGS, rows.all()).unwrap();
        let mut copy = GroupTable::new(120, 120 * 14, 0, RW).unwrap();
        for start in (0..t.len()).step_by(17) {
            let batch = t.groups(start..(start + 17).min(t.len()));
            assert_eq!(upsert(&mut copy, &AGGS, batch), Ok(Consumed::All));
        }
        assert_eq!(groups(&copy), groups(&t));
        for id in 0..t.len() {
            assert_eq!((copy.key(id), copy.row(id)), (t.key(id), t.row(id)));
        }
    }

    #[test]
    fn an_empty_key_needs_no_arena_and_is_a_single_group() {
        let mut rows = Groups::new(RW);
        for _ in 0..100 {
            rows.push(&[], &row(1, 1));
        }
        let mut t = GroupTable::new(1, 0, 0, RW).unwrap();
        assert_eq!(upsert(&mut t, &AGGS, rows.all()), Ok(Consumed::All));
        assert_eq!(t.len(), 1);
        assert_eq!(read_at(&AGGS, t.row(0), 0), State::Count(100));
    }

    #[test]
    fn an_overflowing_row_fails_without_changing_its_group() {
        let mut rows = Groups::new(RW);
        rows.push(&[7], &row(1, i128::MAX));
        let mut t = GroupTable::new(4, 8, 0, RW).unwrap();
        upsert(&mut t, &AGGS, rows.all()).unwrap();
        let before = t.row(0).to_vec();
        assert_eq!(upsert(&mut t, &AGGS, rows.all()), Err(AggError::Overflow));
        assert_eq!(t.row(0), before);
    }

    #[test]
    fn keys_sharing_a_hash_tag_and_home_slot_stay_separate_groups() {
        // Capacity 4 has 8 slots: find two eight-byte keys whose hashes agree on the tag and
        // the low three bits, so the second probes the first's slot and compares keys.
        let mut seen = HashMap::new();
        let (a, b) = (0u64..)
            .find_map(|k| {
                let h = hash_key(&k.to_le_bytes());
                seen.insert((h & TAG) | (h & 7), k).map(|first| (first, k))
            })
            .unwrap();
        let mut rows = Groups::new(RW);
        for (key, n) in [(a, 1), (b, 2), (a, 10), (b, 20)] {
            rows.push(&key.to_le_bytes(), &row(n, 0));
        }
        let mut t = GroupTable::new(4, 32, 0, RW).unwrap();
        for i in 0..rows.len() {
            assert_eq!(
                upsert(&mut t, &AGGS, rows.batch(i..i + 1)),
                Ok(Consumed::All)
            );
        }
        assert_eq!(t.len(), 2);
        assert_eq!(
            (t.key(0), read_at(&AGGS, t.row(0), 0)),
            (&a.to_le_bytes()[..], State::Count(11))
        );
        assert_eq!(
            (t.key(1), read_at(&AGGS, t.row(1), 0)),
            (&b.to_le_bytes()[..], State::Count(22))
        );
    }

    #[test]
    fn capacity_arithmetic_is_checked() {
        let invalid = Err(ConfigError::Invalid(Invalid::Groups));
        assert_eq!(bytes_for(0, 1, 0, 1), invalid);
        assert_eq!(bytes_for(u32::MAX as usize, 1, 0, 1), invalid);
        assert!(GroupTable::new(0, 1, 0, 1).is_err());
        if let Ok(past) = usize::try_from(u64::from(u32::MAX) + 1) {
            assert_eq!(
                bytes_for(1, past, 0, 1),
                Err(ConfigError::Invalid(Invalid::KeyArena))
            );
            assert_eq!(bytes_for(1, 0, past, 1), Err(ConfigError::TooLarge));
        }
        assert_eq!(
            bytes_for(8, 0, 0, usize::MAX / 2),
            Err(ConfigError::TooLarge)
        );
        // 4 offsets, 10 key bytes, 5 sketch bytes, then 3 rows of 4 words, 3 hashes and 8 slots.
        assert_eq!(
            bytes_for(3, 10, 5, 4),
            Ok(4 * 4 + 10 + 5 + 8 * (3 * 4 + 3 + 8))
        );
    }

    #[test]
    fn largest_buffer_is_the_largest_that_growing_the_groups_keeps() {
        for rw in [0, 1, 4] {
            for n in [1, 2, 3, 100, 1000] {
                let t = GroupTable::new(n, 16, 0, rw).unwrap();
                // Reserved capacity of what `grow` holds beside the new buffer; the index is
                // freed first.
                let kept = [
                    t.rows.capacity() * size_of::<u64>(),
                    t.hashes.capacity() * size_of::<u64>(),
                    t.key_offsets.capacity() * size_of::<u32>(),
                ];
                assert_eq!(
                    largest_buffer(Part::Groups, n, rw),
                    Ok(kept.into_iter().max().unwrap()),
                    "{rw} row words, {n} groups"
                );
            }
        }
    }

    #[test]
    #[should_panic]
    fn inactive_groups_are_not_readable() {
        let t = GroupTable::new(4, 8, 0, RW).unwrap();
        t.key(0);
    }
}
