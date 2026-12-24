//! Resident groups: their keys, their aggregate rows, and a hash index over the keys.
//!
//! Keys are stored as the schema's [`Packing`] says ([`crate::pack`]). With no string part,
//! every key packs to one length: group `id`'s is the `len` bytes at `id * len`. With one,
//! keys are canonical bytes in an arena: group `id`'s is `keys[offsets[id]..offsets[id + 1]]`.
//! Either way each key's hash ([`crate::key::Fold`]) is kept beside it: it comes with the key,
//! is never computed here, and growing the index reads no key. Keys are appended, and dropped
//! only all at once or by a retain.
//!
//! Group `id`'s aggregate states are entry `id` of each of the table's [`Columns`], each column
//! at its own width, its sketches in the `sketches` arena, dropped with [`clear`]. They are read
//! out as the row [`crate::agg`] lays out ([`GroupTable::row`]). Ids are dense and assigned in
//! insertion order; only ids below [`GroupTable::len`] are readable.
//!
//! The table and its spill segments hold stored keys, packed or not: packing keeps canonical
//! equality and order. Keys arrive stored, from frames, the scan and segments alike, and a
//! frame takes them as they lie.
//!
//! The index is open addressing: a slot holds a tag (seven bits of the key's hash) and a group
//! id, and a probe reads the tags of eight slots at once, at triangular steps between groups of
//! eight. It is at most three quarters full, so a probe always reaches an empty slot; most
//! mismatches are rejected by their tag without reading the key. Three quarters keeps failed
//! lookups, which every new group starts with, short at every size: measured, each costs less
//! than today's half-full index of 8-byte slots did, for 5 bytes a slot. The index is derived
//! state: [`clear`] empties it with the groups.
//!
//! Key, row and hash storage is reserved capacity, initialized on first write: growing those
//! buffers does not zero unused slots. Index tags are initialized to empty, because empty must
//! be distinguishable from occupied.
//!
//! [`group`] is the one find-or-insert: [`upsert`] merges partials into the groups it gives,
//! and the scan's combiner updates them with raw values. Neither allocates: each reports the
//! [`Part`] that ran out, or the column that must widen, instead of growing, and its owner then
//! [`grow`]s that part or [`widen`]s that column, spills or flushes. A table may instead take
//! each key as a group of its own, never looked up or indexed ([`Find::Append`]): it then holds
//! a key in as many groups as it came, which only a spill reads, and a rebuild combines.
//!
//! A reducer's worker serves many tables, a frame of a few hundred rows at a time, so the frame
//! often finds its table's index, and the keys a probe compares, out of cache. [`group`]
//! therefore takes keys [`PROBE_AHEAD`] at a time, and while it looks up one run, fetches what
//! later runs will read: their first index slots and, natively, where a fetch is a prefetch,
//! the stored keys their tags point to. The misses overlap with each other and with the lookups
//! instead of following one another. An index a first-level cache holds is not fetched ahead
//! ([`warms`]).

use crate::agg::AggError;
use crate::arena::Arena;
use crate::bytes::{copy_short, le_u64};
use crate::columns::{Columns, Layout, Merged, Stop, Widen, Widths, Words};
use crate::frame::{self, put_keyed};
use crate::pack::{Fixed, Packing};
use crate::{regrow, vec_with, ConfigError, Invalid};

mod pairs;
mod resize;

pub(crate) use pairs::{fold_pairs, fold_room, fold_widen, group_pairs, store_as, FoldError};
#[cfg(test)]
pub(crate) use resize::retain;
pub(crate) use resize::{
    grow, largest_buffer, reindex, retain_counts, retain_ids, shrink_groups, widen,
};

pub(crate) struct GroupTable {
    len: usize,
    /// How [`group`] gives a key its group: set only while the table is empty, so its groups
    /// are all found one way.
    find: Find,
    /// Groups the table has room for: its keys', rows' and hashes' capacity.
    groups: usize,
    keys: Keys,
    states: Columns,
    sketches: Arena,
    index: Index,
    /// What the table used when it held the most groups, recorded before [`clear`] or a retain
    /// drops them: what [`memory`] reports once it holds fewer.
    fullest: InUse,
}

/// The groups' keys, as their schema's [`Packing`] stores them, and each key's hash, which
/// a packed key's bytes cannot give back.
struct Keys {
    hashes: Vec<u64>,
    store: Store,
}

enum Store {
    Fixed(Packed),
    Var(Canonical),
}

/// Packed keys, back to back.
struct Packed {
    packing: Fixed,
    bytes: Vec<u8>,
}

/// Canonical keys in an arena of `capacity` bytes: `len + 1` end offsets from 0, capacity
/// `groups + 1`.
struct Canonical {
    capacity: usize,
    offsets: Vec<u32>,
    bytes: Vec<u8>,
}

/// A store of keys as a batch finds and inserts them ([`group`]): each kind compiles into the
/// batch's loops of its own, so no key matches on its kind.
trait KeyStore {
    /// Key `id`.
    fn key(&self, id: usize) -> &[u8];

    /// The bytes its keys are in, end to end, and while a batch puts keys in, those it reserved
    /// past them.
    fn bytes(&mut self) -> &mut Vec<u8>;

    /// Bytes of keys it has room for past those it holds: for packed keys, room for every
    /// group's.
    fn room(&self) -> usize;

    /// Keys put in its bytes end at `ends`: an arena's offsets.
    fn ended(&mut self, ends: impl Iterator<Item = usize>);

    /// Reads after the index's that comparing a key waits on, each for the one before: one, the
    /// key's bytes, or two, its offset in the arena, then its bytes.
    const READS: usize;

    /// Prefetch read `read` of comparing key `id`, those before it already in cache.
    fn warm(&self, id: usize, read: usize);
}

impl KeyStore for Packed {
    fn key(&self, id: usize) -> &[u8] {
        let len = self.packing.key_len();
        &self.bytes[id * len..][..len]
    }

    fn bytes(&mut self) -> &mut Vec<u8> {
        &mut self.bytes
    }

    fn room(&self) -> usize {
        self.bytes.capacity() - self.bytes.len()
    }

    fn ended(&mut self, _: impl Iterator<Item = usize>) {}

    const READS: usize = 1;

    fn warm(&self, id: usize, _: usize) {
        prefetch(
            self.bytes
                .as_ptr()
                .wrapping_add(id * self.packing.key_len()),
        );
    }
}

impl KeyStore for Canonical {
    fn key(&self, id: usize) -> &[u8] {
        &self.bytes[self.offsets[id] as usize..self.offsets[id + 1] as usize]
    }

    fn bytes(&mut self) -> &mut Vec<u8> {
        &mut self.bytes
    }

    fn room(&self) -> usize {
        self.capacity - self.bytes.len()
    }

    fn ended(&mut self, ends: impl Iterator<Item = usize>) {
        // Within the arena, whose length fits a `u32`.
        self.offsets.extend(ends.map(|end| end as u32));
    }

    const READS: usize = 2;

    fn warm(&self, id: usize, read: usize) {
        match read {
            0 => prefetch(self.offsets.as_ptr().wrapping_add(id)),
            _ => prefetch(self.bytes.as_ptr().wrapping_add(self.offsets[id] as usize)),
        }
    }
}

impl Keys {
    fn new(groups: usize, key_bytes: usize, packing: &Packing) -> Result<Self, ConfigError> {
        let store = match packing {
            Packing::Fixed(fixed) => Store::Fixed(Packed {
                packing: fixed.clone(),
                bytes: vec_with(
                    groups
                        .checked_mul(fixed.key_len())
                        .ok_or(ConfigError::TooLarge)?,
                )?,
            }),
            Packing::Canonical => {
                let mut offsets = vec_with(groups + 1)?;
                offsets.push(0);
                Store::Var(Canonical {
                    capacity: key_bytes,
                    offsets,
                    bytes: vec_with(key_bytes)?,
                })
            }
        };
        Ok(Keys {
            hashes: vec_with(groups)?,
            store,
        })
    }

    fn key(&self, id: usize) -> &[u8] {
        match &self.store {
            Store::Fixed(s) => s.key(id),
            Store::Var(s) => s.key(id),
        }
    }

    fn hash(&self, id: usize) -> u64 {
        self.hashes[id]
    }

    /// Keep the first `groups` keys.
    fn truncate(&mut self, groups: usize) {
        self.hashes.truncate(groups);
        match &mut self.store {
            Store::Fixed(s) => s.bytes.truncate(groups * s.packing.key_len()),
            Store::Var(s) => {
                s.offsets.truncate(groups + 1);
                s.bytes.truncate(s.offsets[groups] as usize);
            }
        }
    }

    /// Move key `from` to `to`, below it, over keys already moved or dropped.
    fn move_key(&mut self, from: usize, to: usize) {
        self.hashes[to] = self.hashes[from];
        match &mut self.store {
            Store::Fixed(s) => {
                let len = s.packing.key_len();
                s.bytes.copy_within(from * len..(from + 1) * len, to * len);
            }
            Store::Var(s) => {
                let (start, end) = (s.offsets[from] as usize, s.offsets[from + 1] as usize);
                let at = s.offsets[to] as usize;
                s.bytes.copy_within(start..end, at);
                // Within the arena, whose length fits a `u32`.
                s.offsets[to + 1] = (at + end - start) as u32;
            }
        }
    }

    /// Room for `groups` groups' keys of an empty store, and no more: their hashes, and their
    /// offsets or for packed keys the keys, freed and then allocated again, so the two are
    /// never held at once. A key arena keeps its room.
    fn shrink_groups(&mut self, groups: usize) -> Result<(), ConfigError> {
        self.hashes = Vec::new();
        match &mut self.store {
            Store::Fixed(s) => s.bytes = Vec::new(),
            Store::Var(s) => s.offsets = Vec::new(),
        }
        self.grow_groups(groups)
    }

    /// Bytes the keys of `groups` groups use.
    fn used(&self) -> usize {
        match &self.store {
            Store::Fixed(Packed { bytes, .. }) | Store::Var(Canonical { bytes, .. }) => bytes.len(),
        }
    }

    /// Room for `groups` groups' keys: their hashes, and their offsets or for packed keys the
    /// keys.
    fn grow_groups(&mut self, groups: usize) -> Result<(), ConfigError> {
        regrow(&mut self.hashes, groups)?;
        match &mut self.store {
            Store::Fixed(s) => regrow(
                &mut s.bytes,
                groups
                    .checked_mul(s.packing.key_len())
                    .ok_or(ConfigError::TooLarge)?,
            ),
            Store::Var(s) => {
                regrow(&mut s.offsets, groups + 1)?;
                // Released, the offsets lost their leading 0 with their buffer.
                if s.offsets.is_empty() {
                    s.offsets.push(0);
                }
                Ok(())
            }
        }
    }

    /// An empty store of this kind with room for nothing.
    fn released(&self) -> Self {
        let store = match &self.store {
            Store::Fixed(s) => Store::Fixed(Packed {
                packing: s.packing.clone(),
                bytes: Vec::new(),
            }),
            Store::Var(_) => Store::Var(Canonical {
                capacity: 0,
                offsets: Vec::new(),
                bytes: Vec::new(),
            }),
        };
        Keys {
            hashes: Vec::new(),
            store,
        }
    }
}

/// Slots of a tag and a group id each, in groups of eight. An empty slot's tag is [`EMPTY`].
struct Index {
    tags: Vec<u8>,
    ids: Vec<u32>,
}

const EMPTY: u8 = 0x80;
const LANES: u64 = 0x0101_0101_0101_0101;
const HIGH: u64 = 0x8080_8080_8080_8080;

/// How [`group`] gives each key its group.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Find {
    /// The table's group of the key, or one inserted for it: a key is in one group.
    ByKey,
    /// One inserted for it, unindexed, the index left empty: the probe a new key starts with,
    /// which a nearly unique key gains nothing from, is skipped.
    Append,
}

/// Seven bits of a key's hash that choose neither its reducer nor its slot ([`crate::key::Fold`]):
/// the lowest of the high half, which a reducer's keys still spread over.
pub(crate) fn tag_of(hash: u64) -> u8 {
    (hash >> 32) as u8 & 0x7f
}

/// The bytes of `word` equal to `tag`, as their high bits, and maybe some after a true one.
fn matching(word: u64, tag: u8) -> u64 {
    let x = word ^ LANES.wrapping_mul(u64::from(tag));
    x.wrapping_sub(LANES) & !x & HIGH
}

impl Index {
    fn new(slots: usize) -> Result<Self, ConfigError> {
        let (mut tags, mut ids) = (vec_with(slots)?, vec_with(slots)?);
        tags.resize(slots, EMPTY);
        ids.resize(slots, 0);
        Ok(Self { tags, ids })
    }

    /// Its slots to look up and write: as slices, which keep their bounds in registers while a
    /// batch writes slots.
    fn slots(&mut self) -> Slots<'_> {
        Slots {
            tags: &mut self.tags,
            ids: &mut self.ids,
        }
    }

    /// Put groups `0..len` back by their hashes into an emptied index. Every key is distinct,
    /// so each goes in the first empty slot of its probe.
    fn rebuild(&mut self, len: usize, hash: impl Fn(usize) -> u64) {
        self.tags.fill(EMPTY);
        let mut slots = self.slots();
        for id in 0..len {
            let hash = hash(id);
            let slot = slots.find(hash, |_| false).expect_err("distinct keys");
            slots.put(slot, hash, id);
        }
    }

    fn bytes(&self) -> usize {
        self.tags.len() + 4 * self.ids.len()
    }
}

/// An [`Index`]'s slots, borrowed.
struct Slots<'a> {
    tags: &'a mut [u8],
    ids: &'a mut [u32],
}

impl Slots<'_> {
    /// `Ok(slot)` of the group `same` accepts among those whose tag is `hash`'s, or `Err(slot)`:
    /// the empty slot where its group goes.
    fn find(&self, hash: u64, same: impl Fn(usize) -> bool) -> Result<usize, usize> {
        let mask = self.tags.len() / 8 - 1;
        let tag = tag_of(hash);
        let (mut group, mut step) = (hash as usize & mask, 0);
        loop {
            let at = group * 8;
            let word = le_u64(self.tags, at);
            let mut found = matching(word, tag);
            while found != 0 {
                let slot = at + found.trailing_zeros() as usize / 8;
                if self.tags[slot] == tag && same(self.ids[slot] as usize) {
                    return Ok(slot);
                }
                found &= found - 1;
            }
            let empty = word & HIGH;
            if empty != 0 {
                return Err(at + empty.trailing_zeros() as usize / 8);
            }
            step += 1;
            group = (group + step) & mask;
        }
    }

    /// Fetch the slots where each hash's probe starts, tags and ids: [`Slots::find`] then finds
    /// them in cache, and the fetches' misses overlap. Natively each is a [`prefetch`], which
    /// also takes the group's last id: a group's ids may end in the next cache line, where a new
    /// key's slot mostly is once the index fills. wasm32 reads them instead, waiting for each
    /// line, and keeps what it read from the optimizer, which would otherwise drop the reads.
    fn warm(&self, hashes: &[u64]) {
        let mask = self.tags.len() / 8 - 1;
        let mut read = 0;
        for &hash in hashes {
            let at = (hash as usize & mask) * 8;
            if PREFETCHES {
                let ids = self.ids.as_ptr().wrapping_add(at);
                prefetch(self.tags.as_ptr().wrapping_add(at));
                prefetch(ids);
                prefetch(ids.wrapping_add(7));
            } else {
                read ^= le_u64(self.tags, at) ^ u64::from(self.ids[at]);
            }
        }
        std::hint::black_box(read);
    }

    /// The group of the first slot of `hash`'s first group of eight whose tag is `hash`'s: the
    /// key [`Slots::find`] compares first, mostly the one it finds.
    fn candidate(&self, hash: u64) -> Option<usize> {
        let groups = self.tags.as_chunks::<8>().0;
        let group = hash as usize & (groups.len() - 1);
        let found = matching(u64::from_le_bytes(groups[group]), tag_of(hash));
        (found != 0).then(|| self.ids[group * 8 + found.trailing_zeros() as usize / 8] as usize)
    }

    fn put(&mut self, slot: usize, hash: u64, id: usize) {
        self.tags[slot] = tag_of(hash);
        // Ids are below `u32::MAX` ([`bytes_for`]).
        self.ids[slot] = id as u32;
    }
}

/// Whether the target has a [`prefetch`]: natively. wasm32 has none.
const PREFETCHES: bool = cfg!(any(target_arch = "x86_64", target_arch = "aarch64"));

/// Start bringing the cache line at `p` into the cache, and return at once: a hint, which reads
/// nothing the program sees. A target without one ([`PREFETCHES`]) does nothing.
#[allow(unsafe_code)]
#[inline(always)]
fn prefetch<T>(p: *const T) {
    // SAFETY: a prefetch never faults, whatever its address, and changes no state the program
    // can read.
    #[cfg(target_arch = "x86_64")]
    unsafe {
        use core::arch::x86_64::{_mm_prefetch, _MM_HINT_T0};
        _mm_prefetch::<_MM_HINT_T0>(p.cast())
    };
    // SAFETY: as on x86-64; the instruction reads only its address's register, and writes no
    // register, memory or flag.
    #[cfg(target_arch = "aarch64")]
    unsafe {
        core::arch::asm!(
            "prfm pldl1keep, [{0}]",
            in(reg) p,
            options(nostack, readonly, preserves_flags),
        )
    };
    #[cfg(not(any(target_arch = "x86_64", target_arch = "aarch64")))]
    let _ = p;
}

/// Whether [`group`] fetches a batch's index slots ahead ([`Slots::warm`]): only from an index of
/// [`WARM_FROM`] bytes, whose slots a core's first-level cache cannot hold. A smaller one's are
/// mostly there, and fetching them is only instructions.
fn warms(slots: usize) -> bool {
    slots * SLOT_BYTES >= WARM_FROM
}

/// The index bytes from which [`group`] fetches ahead: 32 KiB, the smallest first-level data
/// cache of the cores WCOL runs on.
const WARM_FROM: usize = 32 << 10;

/// The most groups an index of `slots` holds: three quarters of them, so that a probe soon
/// meets an empty slot.
fn holds(slots: usize) -> usize {
    slots / 4 * 3
}

/// Index slots for `groups`: the fewest that hold them ([`holds`]), a power of two, at least
/// eight. `None` past `usize`.
pub(crate) fn slot_count(groups: usize) -> Option<usize> {
    let mut slots: usize = 8;
    while holds(slots) < groups {
        slots = slots.checked_mul(2)?;
    }
    Some(slots)
}

/// The fewest groups, at least `n`, that fill an index: the most the slots [`slot_count`] gives
/// `n` groups hold. `None` past `usize`.
pub(crate) fn index_full(n: usize) -> Option<usize> {
    slot_count(n).map(holds)
}

/// Bytes of an index slot: its tag and its id.
const SLOT_BYTES: usize = 5;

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
    /// A text MIN or MAX's count and slot; its value is in [`TableMemory::sketches`].
    pub min_max_text: u64,
}

/// A table's bytes when it held the most groups, by what holds them ([`memory`]). Live is what
/// those groups used; allocated less live is the index's headroom (it is at most three quarters full)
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
        s.min_max_text += o.min_max_text;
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
    /// Each key's hash ([`crate::key::Fold`]).
    pub hashes: &'a [u64],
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

    pub(crate) fn keys(&self) -> KeyBatch<'a> {
        KeyBatch {
            offsets: self.key_offsets,
            bytes: self.keys,
            hashes: self.hashes,
        }
    }
}

/// A batch's keys as the table stores them, each with its hash: key `i` is
/// `bytes[offsets[i]..offsets[i + 1]]`, as in a [`Batch`], whose offsets do not decrease.
#[derive(Clone, Copy)]
pub(crate) struct KeyBatch<'a> {
    pub offsets: &'a [u32],
    pub bytes: &'a [u8],
    pub hashes: &'a [u64],
}

impl<'a> KeyBatch<'a> {
    /// The bytes of the first `n` keys, end to end.
    fn span(&self, n: usize) -> &'a [u8] {
        &self.bytes[self.offsets[0] as usize..self.offsets[n] as usize]
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Consumed {
    All,
    /// The table is full: this many leading rows were applied, and the next one needs a new
    /// group that does not fit, for want of the [`Part`], or its sketches need more arena than
    /// is left. Nothing from it or any later row was applied.
    Full(usize, Part),
    /// This many leading rows were applied, and the next one needs a column wider than it is
    /// ([`widen`]). Nothing from it or any later row was applied.
    Narrow(usize, Widen),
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
    /// Its states' columns open at `widths`.
    pub fn new(
        size: TableSize,
        (layout, widths): (&Layout, Widths),
        packing: &Packing,
    ) -> Result<Self, ConfigError> {
        bytes_for(size, layout.group_bytes(widths), packing)?;
        let TableSize {
            groups,
            key_bytes,
            sketch_bytes,
        } = size;
        Ok(Self {
            len: 0,
            find: Find::ByKey,
            groups,
            keys: Keys::new(groups, key_bytes, packing)?,
            states: Columns::new(layout, groups, widths)?,
            sketches: Arena::new(sketch_bytes)?,
            index: Index::new(slot_count(groups).ok_or(ConfigError::TooLarge)?)?,
            fullest: InUse::default(),
        })
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Groups, key bytes or sketch bytes the table has room for in all. Packed keys have room
    /// for every group's.
    pub(crate) fn capacity(&self, part: Part) -> usize {
        match (part, &self.keys.store) {
            (Part::Groups, _) => self.groups,
            (Part::Keys, Store::Fixed(s)) => self.groups * s.packing.key_len(),
            (Part::Keys, Store::Var(s)) => s.capacity,
            (Part::Sketches, _) => self.sketches.capacity(),
        }
    }

    /// Group `id`'s key as stored ([`crate::schema::Schema::packing`]). Its store holds only its
    /// groups' keys, so a key past them is out of its bounds without a check of its own, which
    /// ranks reading keys one at a time would pay for each.
    pub fn key(&self, id: usize) -> &[u8] {
        debug_assert!(id < self.len, "group {id} of {}", self.len);
        self.keys.key(id)
    }

    /// Group `id`'s key's hash ([`crate::key::Fold`]).
    pub(crate) fn hash(&self, id: usize) -> u64 {
        self.keys.hash(id)
    }

    /// Group `id`'s states into `out`, a row as [`crate::agg::spans`] lays it out.
    pub fn row(&self, id: usize, out: &mut [u64]) {
        assert!(id < self.len, "group {id} of {}", self.len);
        self.states.row(id, out);
    }

    /// Groups `ids`' states into `out`, laid out as `row` says ([`Columns::put_rows`]).
    fn put_rows<W: Words + ?Sized>(
        &self,
        ids: impl Iterator<Item = u32> + Clone,
        row: (&[usize], usize),
        out: &mut W,
    ) {
        let len = self.len;
        assert!(
            ids.clone().all(|id| (id as usize) < len),
            "a group of {len}"
        );
        self.states.put_rows(ids, row, out);
    }

    /// Groups `ids`' keys as stored and their hashes, as [`crate::frame::put_keyed`] lays them
    /// out: read a store at a time, so that a packed key's read is inlined. Returns the key
    /// bytes.
    pub(crate) fn put_keys(
        &self,
        ids: impl Iterator<Item = u32>,
        ends: &mut [u8],
        bytes: &mut [u8],
        hashes: &mut [u8],
    ) -> usize {
        let (ids, of) = (ids.map(|id| id as usize), &self.keys.hashes);
        match &self.keys.store {
            Store::Fixed(s) => put_keyed(ids.map(|id| (s.key(id), of[id])), ends, bytes, 0, hashes),
            Store::Var(s) => put_keyed(ids.map(|id| (s.key(id), of[id])), ends, bytes, 0, hashes),
        }
    }

    /// Each group's count in the state whose words start at `word` in a row, with its id, in
    /// id order.
    pub(crate) fn each_count(&self, word: usize, f: impl FnMut(usize, u64)) {
        self.states.each_count(word, self.len, f);
    }

    pub(crate) fn states(&self) -> &Columns {
        &self.states
    }

    /// Its states and their sketches' arena: what updating a group's states changes. Only the
    /// states of ids below [`GroupTable::len`] are groups'.
    pub(crate) fn states_mut(&mut self) -> (&mut Columns, &mut Arena) {
        (&mut self.states, &mut self.sketches)
    }

    /// Give every group up to [`GroupTable::len`] that [`group`] inserted empty states.
    pub(crate) fn fill_states(&mut self) {
        self.states.extend(self.len);
    }

    /// The bytes the rows' sketches are in.
    pub fn sketches(&self) -> &[u8] {
        self.sketches.bytes()
    }

    /// Have the empty table find its groups as `find` says.
    pub(crate) fn set_find(&mut self, find: Find) {
        assert!(
            self.is_empty(),
            "a table holding groups changed how it finds them"
        );
        self.find = find;
    }
}

/// Groups `ids` of a table, read where they lie: what a frame is written from, a partition of
/// a combiner's flush or a reducer's output.
pub(crate) struct TableRows<'a, I> {
    pub(crate) table: &'a GroupTable,
    pub(crate) ids: I,
    /// Each of the table's aggregates' first word in a row of the frame: where the table's own
    /// rows have it ([`Columns::starts`]), or padded ([`crate::Config::emit`]).
    pub(crate) at: &'a [usize],
    /// Room for one row of the frame. Its words of no aggregate of the table are zeros.
    pub(crate) row: &'a mut [u64],
}

impl<I: Iterator<Item = u32> + Clone> TableRows<'_, I> {
    fn id(&self, i: usize) -> u32 {
        self.ids.clone().nth(i).expect("a group of the frame")
    }
}

impl<I: ExactSizeIterator<Item = u32> + Clone> frame::Rows for TableRows<'_, I> {
    fn count(&self) -> usize {
        self.ids.len()
    }

    fn key(&self, i: usize) -> &[u8] {
        self.table.key(self.id(i) as usize)
    }

    fn hash(&self, i: usize) -> u64 {
        self.table.hash(self.id(i) as usize)
    }

    fn row(&mut self, i: usize, words: usize) -> (&[u64], &[u8]) {
        let id = core::iter::once(self.id(i));
        self.table.put_rows(id, (self.at, words), self.row);
        // Held states' slots still point into the table's.
        (self.row, self.table.sketches())
    }

    fn put_rows(&mut self, words: usize, out: &mut [u8]) {
        if words > self.table.states.row_words() {
            out.fill(0);
        }
        self.table.put_rows(self.ids.clone(), (self.at, words), out);
    }

    fn put_keys(&self, ends: &mut [u8], bytes: &mut [u8], hashes: &mut [u8]) -> usize {
        self.table.put_keys(self.ids.clone(), ends, bytes, hashes)
    }
}

/// A table's size: its groups, and the bytes of its key and sketch arenas.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TableSize {
    pub groups: usize,
    pub key_bytes: usize,
    pub sketch_bytes: usize,
}

impl TableSize {
    /// This size's count or bytes of `part`.
    pub(crate) fn of(self, part: Part) -> usize {
        match part {
            Part::Groups => self.groups,
            Part::Keys => self.key_bytes,
            Part::Sketches => self.sketch_bytes,
        }
    }
}

/// Bytes [`GroupTable::new`] allocates. [`Invalid::Groups`] when `groups` is outside
/// `1..u32::MAX` (ids must fit the index's `u32`s), [`Invalid::KeyArena`] when canonical keys'
/// offsets would not fit a `u32`, and `TooLarge` when sketch slots would not, or the size
/// overflows. Packed keys take their length a group, whatever `key_bytes` says.
///
/// The caller makes `key_bytes` hold the longest key, and `sketch_bytes` a longest sketch of
/// each aggregate, so every row fits an empty table and a spill always makes progress.
pub fn bytes_for(
    size: TableSize,
    state_bytes: usize,
    packing: &Packing,
) -> Result<usize, ConfigError> {
    let TableSize {
        groups,
        key_bytes,
        sketch_bytes,
    } = size;
    if !(1..u32::MAX as usize).contains(&groups) {
        return Err(ConfigError::Invalid(Invalid::Groups));
    }
    if u32::try_from(key_bytes).is_err() && *packing == Packing::Canonical {
        return Err(ConfigError::Invalid(Invalid::KeyArena));
    }
    if u32::try_from(sketch_bytes).is_err() {
        return Err(ConfigError::TooLarge);
    }
    let total = || {
        let (keys, hashes) = key_buffers(groups, packing)?;
        let arena = match packing {
            Packing::Fixed(_) => 0,
            Packing::Canonical => key_bytes,
        };
        let states = groups.checked_mul(state_bytes)?;
        let index = slot_count(groups)?.checked_mul(SLOT_BYTES)?;
        keys.checked_add(arena)?
            .checked_add(hashes)?
            .checked_add(states)?
            .checked_add(index)?
            .checked_add(sketch_bytes)
    };
    total().ok_or(ConfigError::TooLarge)
}

/// Bytes of a table's key buffers for `groups`, but a canonical key arena: its packed keys, or
/// its canonical keys' end offsets, and its hashes. `None` past `usize`.
fn key_buffers(groups: usize, packing: &Packing) -> Option<(usize, usize)> {
    let keys = match packing {
        Packing::Fixed(fixed) => groups.checked_mul(fixed.key_len())?,
        Packing::Canonical => groups.checked_add(1)?.checked_mul(4)?,
    };
    Some((keys, groups.checked_mul(8)?))
}

pub(crate) fn grow_tick() -> Option<std::time::Instant> {
    #[cfg(not(target_arch = "wasm32"))]
    {
        Some(std::time::Instant::now())
    }
    #[cfg(target_arch = "wasm32")]
    {
        None
    }
}

pub(crate) fn grow_elapsed(start: Option<std::time::Instant>) -> u64 {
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

/// Keys [`group`] looks up in a run, and fetches the index slots of a run ahead.
const PROBE_AHEAD: usize = 16;

/// The group of each of the first `ids.len()` of `keys`, as the table stores keys, into
/// `ids[i]`, the table's or one inserted for it, whose states are not there until its caller
/// fills them ([`GroupTable::fill_states`]): the one find-or-insert of the reducer's table and
/// the scan's combiner. Returns how many leading keys have groups and, when that is not all,
/// the [`Part`] with no room for the next, which is new. That key and every later one leave
/// the table unchanged.
///
/// The batch's keys go in together: the store's kind and how the table finds groups are matched
/// once, and the keys and hashes new groups take are copied at once.
pub(crate) fn group(t: &mut GroupTable, keys: KeyBatch, ids: &mut [u32]) -> (usize, Option<Part>) {
    if ids.is_empty() {
        return (0, None);
    }
    let groups = Groups {
        hashes: &mut t.keys.hashes,
        index: &mut t.index,
        held: t.len,
        room: t.groups - t.len,
    };
    let (grouped, new, part) = match (&mut t.keys.store, t.find) {
        (Store::Fixed(s), Find::ByKey) => resolve(s, groups, keys, ids),
        (Store::Var(s), Find::ByKey) => resolve(s, groups, keys, ids),
        (Store::Fixed(s), Find::Append) => append(s, groups, keys, ids),
        (Store::Var(s), Find::Append) => append(s, groups, keys, ids),
    };
    t.len += new;
    (grouped, part)
}

/// What a batch inserts into besides the key store: the groups' hashes and their index, and
/// the groups held and the room for more.
struct Groups<'t> {
    hashes: &'t mut Vec<u64>,
    index: &'t mut Index,
    held: usize,
    room: usize,
}

/// [`group`] by key: each key's group, found by its hash, or inserted for it while the groups
/// and the store have room. Returns the keys grouped, the groups inserted, and the [`Part`]
/// that had no room for the next key.
///
/// Before any key is looked up, the batch's keys and hashes are copied to where the table's
/// end, as many as it has room for; after, what new groups did not take is given back. While every
/// key so far is new, a new group's key and hash are already where they go; after a key finds
/// its group, a new one's are copied there, its key short ([`copy_short`]). Neither needs a
/// library call or a check of a vector's capacity.
fn resolve<S: KeyStore>(
    s: &mut S,
    g: Groups,
    keys: KeyBatch,
    ids: &mut [u32],
) -> (usize, usize, Option<Part>) {
    let (used, span) = (s.bytes().len(), keys.span(ids.len()));
    let limit = used + span.len().min(s.room());
    s.bytes().extend_from_slice(&span[..limit - used]);
    g.hashes
        .extend_from_slice(&keys.hashes[..ids.len().min(g.room)]);
    let (hashes, mut slots) = (&mut g.hashes[g.held..], g.index.slots());
    let (mut new, mut end) = (0, used);
    // While a run of keys is found, what later runs read is fetched, one read a run, so that
    // each fetch finds the read before it in cache: the run `lead` ahead, its index slots; and
    // natively, where a fetch does not wait, each run between, the next read of the stored key
    // its tag points to, from a candidate ([`Slots::candidate`]) found once and kept in
    // `behind` for its second read. Candidates are found only after a run that found a key
    // held: in a run of new keys, as in a GROUP BY of distinct keys, they only cost
    // instructions.
    let (warm, n, mut held) = (warms(slots.tags.len()), ids.len(), true);
    let lead = if PREFETCHES { S::READS + 1 } else { 1 };
    let run = |r: usize| &keys.hashes[(r * PROBE_AHEAD).min(n)..((r + 1) * PROBE_AHEAD).min(n)];
    if warm {
        (0..lead).for_each(|r| slots.warm(run(r)));
    }
    let mut behind = [None; PROBE_AHEAD];
    let (grouped, part) = 'rows: {
        for (c, chunk) in keys.hashes[..n].chunks(PROBE_AHEAD).enumerate() {
            let at = c * PROBE_AHEAD;
            if warm {
                slots.warm(run(c + lead));
            }
            if warm && PREFETCHES {
                if S::READS == 2 {
                    behind.iter().flatten().for_each(|&id| s.warm(id, 1));
                    behind.fill(None);
                }
                let candidates = if held { run(c + S::READS) } else { &[] };
                for (id, &hash) in behind.iter_mut().zip(candidates) {
                    *id = slots.candidate(hash);
                    if let Some(id) = *id {
                        s.warm(id, 0);
                    }
                }
            }
            let (rows, before) = (keys.offsets[at..].windows(2).zip(chunk), new);
            for (j, (ends, &hash)) in rows.enumerate() {
                let key = &keys.bytes[ends[0] as usize..ends[1] as usize];
                let slot = match slots.find(hash, |id| s.key(id) == key) {
                    Ok(slot) => {
                        ids[at + j] = slots.ids[slot];
                        continue;
                    }
                    Err(slot) => slot,
                };
                if new == g.room {
                    break 'rows (at + j, Some(Part::Groups));
                }
                if end + key.len() > limit {
                    break 'rows (at + j, Some(Part::Keys));
                }
                if new < at + j {
                    copy_short(&mut s.bytes()[end..end + key.len()], key);
                    hashes[new] = hash;
                }
                end += key.len();
                s.ended(std::iter::once(end));
                let id = g.held + new;
                slots.put(slot, hash, id);
                // Ids are below `u32::MAX` ([`bytes_for`]).
                ids[at + j] = id as u32;
                new += 1;
            }
            held = new - before < chunk.len();
        }
        (ids.len(), None)
    };
    s.bytes().truncate(end);
    g.hashes.truncate(g.held + new);
    (grouped, new, part)
}

/// [`group`] appending: each key a group of its own, unindexed, as many leading keys as the
/// groups and the store have room for, copied at once. Returns the keys grouped, which are the
/// groups inserted, and the [`Part`] that had no room for the next key.
fn append<S: KeyStore>(
    s: &mut S,
    g: Groups,
    keys: KeyBatch,
    ids: &mut [u32],
) -> (usize, usize, Option<Part>) {
    let rows = ids.len().min(g.room);
    // The keys that fit the store: offsets do not decrease.
    let (first, room) = (keys.offsets[0], s.room());
    let n = keys.offsets[1..=rows].partition_point(|&end| ((end - first) as usize) <= room);
    let used = s.bytes().len();
    s.bytes().extend_from_slice(keys.span(n));
    s.ended(
        keys.offsets[1..=n]
            .iter()
            .map(|&end| used + (end - first) as usize),
    );
    g.hashes.extend_from_slice(&keys.hashes[..n]);
    for (id, at) in (g.held..).zip(&mut ids[..n]) {
        // Ids are below `u32::MAX` ([`bytes_for`]).
        *at = id as u32;
    }
    let part = match n {
        _ if n == ids.len() => None,
        _ if n == g.room => Some(Part::Groups),
        _ => Some(Part::Keys),
    };
    (n, n, part)
}

/// Take back the groups from `from` on, the last first: no key inserted since one of them
/// probed past its slot, so emptying the slot leaves every other key where a probe finds it.
fn forget_from(t: &mut GroupTable, from: usize) {
    let indexed = match t.find {
        Find::ByKey => t.len,
        Find::Append => from,
    };
    let slots = t.index.slots();
    for id in (from..indexed).rev() {
        let slot = slots.find(t.keys.hash(id), |other| other == id);
        slots.tags[slot.expect("a group is indexed")] = EMPTY;
    }
    t.keys.truncate(from);
    t.states.truncate(from);
    t.len = from;
}

/// Merge each row of `batch`, its keys as the table stores them, into its key's group,
/// inserting groups while the groups and the key arena have room, `ids` holding each row's group. The batch's states merge a column at a
/// time ([`Columns::merge`]) up to the first row a column cannot take at its width
/// ([`Consumed::Narrow`]) or whose sketches do not fit the arena: every column then holds
/// exactly the rows before it, and the groups those rows did not reach are taken back, so the
/// caller resumes at that row.
///
/// An error is terminal. The rows before it were applied, so the table no longer corresponds
/// to a prefix the caller tracks: the reducer must fail rather than spill or resume.
pub(crate) fn upsert(
    t: &mut GroupTable,
    batch: Batch,
    ids: &mut [u32],
) -> Result<Consumed, AggError> {
    let (n, before, rw) = (batch.len(), t.len, t.states.row_words());
    let (m, full) = group(t, batch.keys(), &mut ids[..n]);
    t.states.extend(t.len);
    let (ids, rows) = (&ids[..m], &batch.rows[..m * rw]);
    // Groups are inserted in row order: when each row inserted one, row `i`'s is `before + i`,
    // and every row starts its group. Finding where a mixed batch's leading such rows end
    // would cost about what setting them saves.
    let (fresh, states) = (if t.len - before == m { m } else { 0 }, &mut t.states);
    match states.merge(ids, fresh, rows, &mut t.sketches, batch.sketches)? {
        Merged::All => Ok(match full {
            Some(part) => Consumed::Full(m, part),
            None => Consumed::All,
        }),
        Merged::Stopped(k, stop) => {
            // Groups are inserted in row order, so those first met at row `k` or later follow
            // every group met before it.
            let made = ids[..k]
                .iter()
                .map(|&id| id as usize + 1)
                .filter(|&end| end > before);
            forget_from(t, made.max().unwrap_or(before));
            Ok(match stop {
                Stop::Sketches => Consumed::Full(k, Part::Sketches),
                Stop::Widen(widen) => Consumed::Narrow(k, widen),
            })
        }
    }
}

fn in_use(t: &GroupTable) -> InUse {
    InUse {
        groups: t.len,
        keys: t.keys.used(),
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
/// most groups, its states split by kind at their columns' widths now. A canonical key's fixed
/// part is `key_fixed` bytes ([`crate::schema::Schema::key_fixed`]), and a packed key is all
/// fixed. The order is the owner's to fill.
pub(crate) fn memory(t: &GroupTable, key_fixed: usize) -> TableMemory {
    let now = in_use(t);
    let used = match now.groups >= t.fullest.groups {
        true => now,
        false => t.fullest,
    };
    let (n, words) = (used.groups as u64, |len: usize| 8 * len as u64);
    let states = t.states.kinds(n);
    let hashes = Bytes {
        allocated: words(t.keys.hashes.capacity()),
        live: words(used.groups),
    };
    let (keys, key_fixed, offsets) = match &t.keys.store {
        Store::Fixed(s) => (s.bytes.capacity(), s.packing.key_len(), Bytes::default()),
        Store::Var(s) => (
            s.bytes.capacity(),
            key_fixed,
            Bytes {
                allocated: 4 * s.offsets.capacity() as u64,
                live: 4 * (n + 1),
            },
        ),
    };
    let slot = SLOT_BYTES as u64;
    TableMemory {
        tables: 1,
        groups: n,
        capacity: t.groups as u64,
        index: Bytes {
            allocated: t.index.bytes() as u64,
            live: slot * n,
        },
        index_least: match used.groups {
            0 => 0,
            g => slot_count(g).map_or(0, |slots| slot * slots as u64),
        },
        hashes,
        offsets,
        keys: Bytes {
            allocated: keys as u64,
            live: used.keys as u64,
        },
        key_fixed: n * key_fixed as u64,
        rows: Bytes {
            allocated: t.states.allocated() as u64,
            live: n * t.states.group_bytes() as u64,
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
    t.index.tags.fill(EMPTY);
    t.sketches.clear();
    t.keys.truncate(0);
    t.states.truncate(0);
    t.len = 0;
}

/// Free every buffer of an empty table, and return the bytes it held, as [`bytes_for`] counts
/// them. The table then has room for nothing until it grows again, and releasing it again
/// frees nothing.
pub(crate) fn release(t: &mut GroupTable) -> Result<usize, ConfigError> {
    debug_assert!(t.is_empty(), "released a table holding groups");
    if t.groups == 0 {
        return Ok(0);
    }
    let size = TableSize {
        groups: t.groups,
        key_bytes: t.capacity(Part::Keys),
        sketch_bytes: t.sketches.capacity(),
    };
    let held = bytes_for(size, t.states.group_bytes(), &packing_of(&t.keys))?;
    (t.len, t.groups) = (0, 0);
    t.keys = t.keys.released();
    t.states.release();
    t.sketches = Arena::new(0)?;
    t.index = Index {
        tags: Vec::new(),
        ids: Vec::new(),
    };
    Ok(held)
}

/// How `keys` are stored.
fn packing_of(keys: &Keys) -> Packing {
    match &keys.store {
        Store::Fixed(s) => Packing::Fixed(s.packing.clone()),
        Store::Var(_) => Packing::Canonical,
    }
}

#[cfg(test)]
mod tests;
