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

use core::ops::Range;

use crate::agg::{self, Agg, AggError};
use crate::arena::{self, Arena, Kind};
use crate::bytes::{copy_short, le_u64};
use crate::columns::{Columns, Layout, Merged, Stop, Widen, Widths, Words};
use crate::fold;
use crate::frame::{self, put_keyed};
use crate::key;
use crate::pack::{Fixed, Packing, CANONICAL, MAX_FIXED};
use crate::schema::{group_hash, Schema, COUNT_DISTINCT};
use crate::sketch;
use crate::{regrow, vec_with, ConfigError, Invalid};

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
/// AVG is a SUM, which carries its count, and a variance's state counts as a float SUM's.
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

/// The bit of a pair's word in [`group_pairs`]'s `order` that says its value is present; the
/// rest is its group's number.
const PRESENT: u32 = 1 << 31;

/// A group's sum in [`held_bound`] whose first sketch is dense.
const DENSE_FIRST: u32 = u32::MAX;

/// Find the group of each of the table's pairs, of `s`, and return how many groups there are:
/// index the first pair of each group by its group part's hash ([`part_hash`]), in place of the
/// pairs, so that each later pair of a group finds it by its group part. Groups are numbered as
/// their first pairs come: `order[id]` holds pair `id`'s group's number, and [`PRESENT`] when
/// its value is. Ungrouped, its pairs are the one group's, and nothing is written. Changes
/// nothing else: [`reindex`] indexes the pairs again, and [`fold_pairs`] folds them.
pub(crate) fn group_pairs(t: &mut GroupTable, s: &Schema, order: &mut [u32]) -> usize {
    let n = t.len;
    assert!(n < PRESENT as usize, "{n} pairs");
    if !s.output().grouped() {
        // Every pair is of the one group, which [`crate::spill::fold`] folds alone.
        return usize::from(n > 0);
    }
    let pairs = &mut order[..n];
    t.index.tags.fill(EMPTY);
    let (keys, mut slots) = (&t.keys, t.index.slots());
    let mut groups = 0;
    for id in 0..n {
        let key = keys.key(id);
        let (at, present) = s.pair_group(key).expect("a table of pairs");
        let hash = part_hash(s, key, at);
        // Each group's first pair is indexed, and matched by its group part alone.
        let same = |first: usize| {
            let other = keys.key(first);
            s.pair_group(other)
                .is_some_and(|(len, _)| other[..len] == key[..at])
        };
        let g = match slots.find(hash, same) {
            Ok(slot) => pairs[slots.ids[slot] as usize] & !PRESENT,
            Err(slot) => {
                slots.put(slot, hash, id);
                groups += 1;
                groups - 1
            }
        };
        pairs[id] = g | if present { PRESENT } else { 0 };
    }
    groups as usize
}

/// A hash of pair `key`'s group part, its first `at` bytes, that [`group_pairs`] indexes the
/// pairs by: a packed group part's bytes eight at a time, cheaper than its group's hash
/// ([`group_hash`]), which folds field by field; a canonical one's, its group's hash.
fn part_hash(s: &Schema, key: &[u8], at: usize) -> u64 {
    match s.packing() {
        Packing::Fixed(_) => {
            let words = key[..at].chunks(8).map(|bytes| {
                let mut word = [0; 8];
                word[..bytes.len()].copy_from_slice(bytes);
                u64::from_le_bytes(word)
            });
            words.fold(key::Fold::START, key::Fold::word).finish()
        }
        Packing::Canonical => group_hash(s, key),
    }
}

/// A column of the table's pairs, of `s`, too narrow for what folding them may add up to, in
/// any group: a COUNT(DISTINCT)'s count, as many as there are pairs, or a count or sum, all of
/// its pairs' ([`Columns::fold_widen`]). Known before the pairs are grouped, so that a table
/// widens first, and groups once.
pub(crate) fn fold_widen(t: &GroupTable, s: &Schema) -> Option<Widen> {
    let distinct = |a: usize| s.specs()[a].kind == COUNT_DISTINCT;
    t.states.fold_widen(t.len, distinct)
}

/// The room in its arena the table needs past what it has to fold its pairs, of `s`, which
/// [`group_pairs`] grouped in `order` into `groups` groups: the held states their merges may
/// take ([`held_bound`]). `row` holds a row; `order` after the pairs is overwritten.
pub(crate) fn fold_room(
    t: &GroupTable,
    s: &Schema,
    order: &mut [u32],
    groups: usize,
    row: &mut [u64],
) -> Option<usize> {
    let held = agg::spans(s.aggs()).filter(|(agg, _)| agg.held().is_some());
    let bound = held.map(|(agg, span)| held_bound(t, (agg, span), order, groups, row));
    let bound = bound.fold(0, usize::saturating_add);
    (bound > arena::room(&t.sketches)).then_some(bound)
}

/// The most bytes merging the held states of `agg`, words `span` of a row, of the table's pairs
/// into their groups, none of which has any yet, allocates in the arena: a text MIN or MAX
/// keeps a copy of a value at each merge, or none; a group's sketch grows as its pairs'
/// entries add up ([`sketch::fold_bytes`]), summed in `order` after the pairs, a
/// group's with [`PRESENT`] when one is dense, unless its first is dense: then the rest merge
/// into its copy where it lies ([`DENSE_FIRST`]).
fn held_bound(
    t: &GroupTable,
    (agg, span): (Agg, Range<usize>),
    order: &mut [u32],
    groups: usize,
    row: &mut [u64],
) -> usize {
    let (n, empty) = (t.len, [0; 2]);
    let (pairs, sums) = order[..n + groups].split_at_mut(n);
    let (mut copies, sketches, bytes) = (0, agg.held() == Some(Kind::Sketch), t.sketches.bytes());
    sums.fill(0);
    for (id, &pair) in pairs.iter().enumerate() {
        t.states.row(id, row);
        let (w, g) = (&row[span.clone()], (pair & !PRESENT) as usize);
        if w[0] == 0 {
            continue;
        }
        if !sketches {
            copies += agg::held_growth(agg, &empty, &t.sketches, w, bytes);
            continue;
        }
        let src = agg::held_in(Kind::Sketch, w, bytes);
        let (sum, dense) = (sums[g] & !PRESENT, sums[g] & PRESENT);
        sums[g] = match (sums[g], sketch::sparse_entries(src)) {
            (DENSE_FIRST, _) => DENSE_FIRST,
            (0, None) => DENSE_FIRST,
            (_, None) => sums[g] | PRESENT,
            // Past `SPARSE_MAX` entries, any more count alike; a sketch counts once it is
            // there, entries or none.
            (_, Some(e)) => dense | sum.saturating_add(e.max(1) as u32).min(!PRESENT),
        };
    }
    let grown = sums.iter().map(|&sum| match sum {
        0 => 0,
        DENSE_FIRST => sketch::DENSE_BYTES,
        _ => sketch::fold_bytes((sum & !PRESENT) as usize, sum & PRESENT != 0),
    });
    copies + grown.fold(0, usize::saturating_add)
}

/// Fold the table's pairs, of `s`, which [`group_pairs`] grouped in `order` into `groups`
/// groups, in place: group `g` becomes group id `g`, its key its first pair's group part
/// stored as `out` stores keys ([`Schema::output`]'s packing), its hash its group's, and its
/// states the merge of its pairs' contributions
/// ([`fold::contribute`]), which `rows`, `ids` and `staged`, a frame's worth of rows, stage a
/// slice of pairs at a time. A group's first pair comes no later than its id, so every slot a
/// group takes was read first. The index keeps its slots, each now naming its group.
///
/// The columns and the arena must hold what folding adds up to ([`fold_widen`], [`fold_room`]):
/// a slice that
/// stops short of it fails the fold, as the table then holds part of it.
pub(crate) fn fold_pairs(
    t: &mut GroupTable,
    s: &Schema,
    (order, groups): (&mut [u32], usize),
    out: &Packing,
    (rows, ids, staged): (&mut [u64], &mut [u32], &mut Arena),
) -> Result<(), FoldError> {
    let n = t.len;
    let slice = ids.len().min(rows.len() / t.states.row_words().max(1));
    match s.counts_only() {
        true => fold_counts(t, order, groups, (rows, &mut ids[..slice]))?,
        false => fold_states(t, s, &order[..n], (rows, &mut ids[..slice], staged))?,
    }
    let pairs = &order[..n];
    fold_keys(t, s, pairs, out);
    let slots = t.index.slots();
    for (tag, id) in slots.tags.iter().zip(slots.ids.iter_mut()) {
        if *tag != EMPTY {
            *id = pairs[*id as usize] & !PRESENT;
        }
    }
    compact_len(t, groups);
    Ok(())
}

/// Fold pairs whose every aggregate is a COUNT(DISTINCT): each group's count is how many of
/// its pairs have a value, counted in `order` after the pairs, then merged into the group as
/// one row, `rows` and `ids` holding a slice of groups at a time.
fn fold_counts(
    t: &mut GroupTable,
    order: &mut [u32],
    groups: usize,
    (rows, ids): (&mut [u64], &mut [u32]),
) -> Result<(), FoldError> {
    let (n, rw) = (t.len, t.states.row_words());
    let (pairs, counts) = order[..n + groups].split_at_mut(n);
    counts.fill(0);
    for &pair in pairs.iter().filter(|&&pair| pair & PRESENT != 0) {
        counts[(pair & !PRESENT) as usize] += 1;
    }
    t.states.empty(0..groups);
    for start in (0..groups).step_by(ids.len()) {
        let end = (start + ids.len()).min(groups);
        let rows = &mut rows[..(end - start) * rw];
        for ((row, id), g) in rows
            .chunks_exact_mut(rw)
            .zip(ids.iter_mut())
            .zip(start..end)
        {
            row.fill(u64::from(counts[g]));
            *id = g as u32;
        }
        merge(t, &ids[..end - start], rows, &[])?;
    }
    Ok(())
}

/// Fold each pair's contribution ([`fold::contribute`]) into its group, a slice of pairs at a
/// time staged in `rows`, `ids` and `staged`: a group is emptied before its first pair merges.
fn fold_states(
    t: &mut GroupTable,
    s: &Schema,
    pairs: &[u32],
    (rows, ids, staged): (&mut [u64], &mut [u32], &mut Arena),
) -> Result<(), FoldError> {
    let (n, rw, aggs) = (t.len, t.states.row_words(), s.aggs());
    let (mut start, mut made) = (0, 0);
    while start < n {
        let end = (start + ids.len()).min(n);
        for (i, slot) in ids[..end - start].iter_mut().enumerate() {
            *slot = (start + i) as u32;
        }
        let rows = &mut rows[..(end - start) * rw];
        let slice = ids[..end - start].iter().copied();
        t.states.put_rows(slice, (t.states.starts(), rw), rows);
        staged.clear();
        let mut taken = 0;
        for (row, &pair) in rows.chunks_exact_mut(rw).zip(&pairs[start..end]) {
            fold::contribute(s, pair & PRESENT != 0, row);
            // Held states move out of the arena their groups' merge into.
            if agg::copy_held(aggs, row, t.sketches.bytes(), staged).is_err() {
                break;
            }
            ids[taken] = pair & !PRESENT;
            taken += 1;
        }
        if taken == 0 {
            return Err(FoldError::NoRoom);
        }
        let firsts = ids[..taken].iter().map(|&g| g as usize + 1).max();
        let firsts = firsts.unwrap_or(0).max(made);
        t.states.empty(made..firsts);
        made = firsts;
        merge(t, &ids[..taken], &rows[..taken * rw], staged.bytes())?;
        start += taken;
    }
    staged.clear();
    Ok(())
}

/// Merge `rows`, whose held states are in `sketches`, into groups `ids`, all of them.
fn merge(t: &mut GroupTable, ids: &[u32], rows: &[u64], sketches: &[u8]) -> Result<(), FoldError> {
    match t.states.merge(ids, 0, rows, &mut t.sketches, sketches) {
        Ok(Merged::All) => Ok(()),
        Ok(Merged::Stopped(..)) => Err(FoldError::NoRoom),
        Err(error) => Err(FoldError::Aggregate(error)),
    }
}

/// Why [`fold_pairs`] failed: a merge's own error, or room the columns or arena lacked.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FoldError {
    Aggregate(AggError),
    NoRoom,
}

/// Move each group's first pair's group part, as `out` stores it, to the group's id, with its
/// group's hash. A group's first pair comes no later than its id, and its key no earlier than
/// every key before it, so each is read before anything is written over it: an arena's
/// offsets are read a pair ahead of the writes.
fn fold_keys(t: &mut GroupTable, s: &Schema, pairs: &[u32], out: &Packing) {
    let (hashes, store) = (&mut t.keys.hashes, &mut t.keys.store);
    let first = |id: usize, made: usize| (pairs[id] & !PRESENT) as usize == made;
    let mut made = 0;
    match (store, out) {
        (Store::Fixed(p), Packing::Fixed(to)) => {
            let (from, len) = (p.packing.key_len(), to.key_len());
            for id in 0..pairs.len() {
                if first(id, made) {
                    hashes[made] = group_hash(s, &p.bytes[id * from..][..from]);
                    p.bytes.copy_within(id * from..id * from + len, made * len);
                    made += 1;
                }
            }
            p.packing = to.clone();
        }
        (Store::Var(c), _) => {
            let (mut start, mut at) = (0, 0);
            for id in 0..pairs.len() {
                let end = c.offsets[id + 1] as usize;
                if first(id, made) {
                    let key = &c.bytes[start..end];
                    hashes[made] = group_hash(s, key);
                    let group = &key[..s.pair_group(key).map_or(key.len(), |(len, _)| len)];
                    let len = out.stored_len(&CANONICAL, group);
                    let mut stored = [0; MAX_FIXED];
                    match out {
                        Packing::Canonical => {
                            let group = group.len();
                            c.bytes.copy_within(start..start + group, at);
                        }
                        Packing::Fixed(_) => {
                            out.store(&CANONICAL, group, &mut stored);
                            c.bytes[at..at + len].copy_from_slice(&stored[..len]);
                        }
                    }
                    at += len;
                    // Within the arena, whose length fits a `u32`.
                    c.offsets[made + 1] = at as u32;
                    made += 1;
                }
                start = end;
            }
        }
        (Store::Fixed(_), Packing::Canonical) => unreachable!("packed pairs fold to packed groups"),
    }
}

/// Have the empty table store keys as `packing` says, packed keys of another length in the
/// same bytes: a table of packed pairs stores the groups they fold into as [`fold_pairs`]
/// does, and pairs again once those are output. Its sizes are its pairs': it grows, shrinks
/// and is released storing them.
pub(crate) fn store_as(t: &mut GroupTable, packing: &Packing) {
    assert!(t.is_empty(), "a table holding groups stores keys as it did");
    if let (Store::Fixed(p), Packing::Fixed(fixed)) = (&mut t.keys.store, packing) {
        p.packing = fixed.clone();
    }
}

/// Keep only the groups `keep` accepts, in id order, and rebuild the index over them. Sketches
/// stay where they are: their slots move with their rows.
#[cfg(test)]
pub(crate) fn retain(t: &mut GroupTable, keep: impl Fn(&[u8], &[u64]) -> bool) {
    let mut row = vec![0; t.states.row_words()];
    let mut ids: Vec<u32> = Vec::new();
    for id in 0..t.len {
        t.row(id, &mut row);
        if keep(t.key(id), &row) {
            ids.push(id as u32);
        }
    }
    retain_ids(t, &mut ids);
}

/// Keep the groups whose count in row word `word` is within `counts`. `ids` holds at least the
/// table's groups.
pub(crate) fn retain_counts(
    t: &mut GroupTable,
    word: usize,
    counts: std::ops::RangeInclusive<u64>,
    ids: &mut [u32],
) {
    let mut kept = 0;
    t.each_count(word, |id, count| {
        if counts.contains(&count) {
            ids[kept] = id as u32;
            kept += 1;
        }
    });
    if kept < t.len() {
        retain_ids(t, &mut ids[..kept]);
    }
}

/// Keep only `ids`, in increasing id order, and rebuild the index. `ids` is sorted in place.
pub(crate) fn retain_ids(t: &mut GroupTable, ids: &mut [u32]) {
    ids.sort_unstable();
    for (kept, &id) in ids.iter().enumerate() {
        // Kept groups move only towards the front, so group `id` is read before it is written
        // over.
        t.keys.move_key(id as usize, kept);
    }
    t.states.retain(ids);
    compact_len(t, ids.len());
    reindex(t);
}

/// Keep the first `kept` groups. The kept ones have moved to the front, but no length has
/// changed yet, so what the table used before is still read.
fn compact_len(t: &mut GroupTable, kept: usize) {
    note_fullest(t);
    t.len = kept;
    t.keys.truncate(kept);
    t.states.truncate(kept);
}

/// Grow `part` to hold `to` groups or bytes, at least what it holds. Key, row and hash buffers
/// reserve capacity without zeroing unused slots. Growing the groups rebuilds the index, whose
/// size follows them, from stored hashes. A refusal before the index leaves
/// extra reserved capacity, which is harmless. Packed keys grow with the groups, so growing
/// their key bytes does nothing.
pub(crate) fn grow(t: &mut GroupTable, part: Part, to: usize) -> Result<GrowNs, ConfigError> {
    let mut ns = GrowNs::default();
    match part {
        Part::Groups => {
            let slots = slot_count(to).ok_or(ConfigError::TooLarge)?;
            let t0 = grow_tick();
            t.states.reserve(to)?;
            t.keys.grow_groups(to)?;
            t.groups = to;
            ns.reserve = grow_elapsed(t0);
            if slots > t.index.tags.len() {
                // The old index is freed before the new one is allocated, so growing never
                // holds two. A refusal leaves the table with no index: it must not be read
                // again, which holds because `OutOfMemory` ends its reducer.
                let t0 = grow_tick();
                t.index = Index {
                    tags: Vec::new(),
                    ids: Vec::new(),
                };
                t.index = Index::new(slots)?;
                ns.slots = grow_elapsed(t0);
                let t0 = grow_tick();
                reindex(t);
                ns.reindex = grow_elapsed(t0);
            }
            Ok(ns)
        }
        Part::Keys => {
            let t0 = grow_tick();
            if let Store::Var(s) = &mut t.keys.store {
                regrow(&mut s.bytes, to)?;
                s.capacity = to;
            }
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

/// Give the empty table room for `to` groups, fewer than it has, its key and sketch arenas
/// kept: what an emptied table gives up so that a column widens within the bytes it holds.
/// A refusal leaves the table with too little room to be used again, which holds because
/// `OutOfMemory` ends its reducer.
pub(crate) fn shrink_groups(t: &mut GroupTable, to: usize) -> Result<(), ConfigError> {
    debug_assert!(
        t.is_empty() && to <= t.groups,
        "shrank a table holding groups"
    );
    let slots = slot_count(to).ok_or(ConfigError::TooLarge)?;
    // Each buffer is freed before its smaller one is allocated: nothing in them is kept.
    t.states.release();
    t.states.reserve(to)?;
    t.keys.shrink_groups(to)?;
    t.groups = to;
    if slots < t.index.tags.len() {
        t.index = Index {
            tags: Vec::new(),
            ids: Vec::new(),
        };
        t.index = Index::new(slots)?;
    }
    Ok(())
}

/// Widen a column to take what [`Consumed::Narrow`] stopped at, keeping its room for the
/// table's groups ([`Columns::widen`]): its old values are held beside the new while they are
/// copied, unless the table is empty.
pub(crate) fn widen(t: &mut GroupTable, w: Widen) -> Result<(), ConfigError> {
    t.states.widen(w, t.groups)
}

/// Bytes of the largest buffer of `part` at a capacity of `n` groups or bytes that growing it
/// from there holds beside its new one, the widest state column `column` bytes a group. Not
/// the index, which [`grow`] frees first.
pub(crate) fn largest_buffer(
    part: Part,
    n: usize,
    column: usize,
    packing: &Packing,
) -> Result<usize, ConfigError> {
    let largest = || match (part, packing) {
        (Part::Groups, _) => {
            let (keys, hashes) = key_buffers(n, packing)?;
            Some(keys.max(hashes).max(n.checked_mul(column)?))
        }
        (Part::Keys, Packing::Fixed(_)) => Some(0),
        (Part::Keys, Packing::Canonical) | (Part::Sketches, _) => Some(n),
    };
    largest().ok_or(ConfigError::TooLarge)
}

/// Index the groups again, unless they are appended, which leaves the index empty.
pub(crate) fn reindex(t: &mut GroupTable) {
    let indexed = match t.find {
        Find::ByKey => t.len,
        Find::Append => 0,
    };
    let keys = &t.keys;
    t.index.rebuild(indexed, |id| keys.hash(id));
}

/// How `keys` are stored.
fn packing_of(keys: &Keys) -> Packing {
    match &keys.store {
        Store::Fixed(s) => Packing::Fixed(s.packing.clone()),
        Store::Var(_) => Packing::Canonical,
    }
}

#[cfg(test)]
mod tests {
    /// [`bytes_for`] of `groups`, `key_bytes` and `sketch_bytes`.
    fn bytes_of(
        groups: usize,
        key_bytes: usize,
        sketch_bytes: usize,
        state_bytes: usize,
        packing: &Packing,
    ) -> Result<usize, ConfigError> {
        let size = TableSize {
            groups,
            key_bytes,
            sketch_bytes,
        };
        bytes_for(size, state_bytes, packing)
    }
    use super::*;
    use crate::agg::{merge_row, read_at, write_at, Agg, State};
    use crate::pack::{Segment, CANONICAL, MAX_FIXED};
    use crate::testutil::{open, row_of, upsert, Groups, Rng};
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

    /// The table's groups, canonical keys only, as rows.
    fn table_groups(t: &GroupTable) -> Groups {
        let mut rows = Groups::new(t.states.row_words());
        for id in 0..t.len() {
            rows.push(t.key(id), &row_of(t, id));
        }
        rows
    }

    fn groups(t: &GroupTable) -> Summary {
        reference(table_groups(t).all())
    }

    fn key_bytes_used(t: &GroupTable) -> usize {
        t.keys.used()
    }

    /// An index past [`WARM_FROM`] bytes fetches slots and keys ahead, for either store.
    #[test]
    fn a_table_that_fetches_ahead_matches_a_reference() {
        let (distinct, n) = (12_000, 40_000);
        assert!(warms(slot_count(distinct).unwrap()));
        assert!(!warms(slot_count(300).unwrap()));
        let apply = |t: &mut GroupTable, rows: &Groups| {
            for start in (0..n).step_by(777) {
                let batch = rows.batch(start..(start + 777).min(n));
                assert_eq!(upsert(t, batch), Ok(Consumed::All));
            }
        };
        let rows = input(5, n, distinct as u64);
        let mut t = open(distinct, distinct * 14, 0, &AGGS, &CANONICAL).unwrap();
        apply(&mut t, &rows);
        assert_eq!(groups(&t), reference(rows.all()));

        let (rows, packing) = (canonical_input(5, n, distinct as u64), packed());
        let mut t = open(distinct, 0, 0, &AGGS, &packing).unwrap();
        apply(&mut t, &rows.stored(&packing));
        assert_eq!(unpacked(&t, &packing), reference(rows.all()));
    }

    #[test]
    fn groups_match_a_reference_whatever_the_batch_size() {
        let rows = input(3, 2000, 300);
        let expect = reference(rows.all());
        for size in [1, 7, 64, 2000] {
            let mut t = open(300, 300 * 14, 0, &AGGS, &CANONICAL).unwrap();
            for start in (0..2000).step_by(size) {
                let batch = rows.batch(start..(start + size).min(2000));
                assert_eq!(upsert(&mut t, batch), Ok(Consumed::All));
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
        let Ok(Consumed::Full(n, out_of)) = upsert(t, rows.all()) else {
            panic!("expected the table to fill")
        };
        assert_eq!(out_of, part);
        let prefix = reference(rows.batch(0..n));
        assert_eq!(groups(t), prefix);
        assert!(!prefix.contains_key(rows.all().key(n)));
        let (len, used) = (t.len(), key_bytes_used(t));
        assert_eq!(
            upsert(t, rows.batch(n..rows.len())),
            Ok(Consumed::Full(0, part))
        );
        assert_eq!((groups(t), t.len(), key_bytes_used(t)), (prefix, len, used));
        n
    }

    #[test]
    fn a_table_out_of_groups_stops_at_the_first_new_key() {
        let rows = input(5, 500, 100);
        let mut t = open(10, 10_000, 0, &AGGS, &CANONICAL).unwrap();
        fill_until_full(&mut t, &rows, Part::Groups);
        assert_eq!(t.len(), 10);
    }

    #[test]
    fn a_table_out_of_arena_stops_at_the_first_key_that_does_not_fit() {
        let rows = input(7, 500, 100);
        let mut t = open(100, 60, 0, &AGGS, &CANONICAL).unwrap();
        let n = fill_until_full(&mut t, &rows, Part::Keys);
        assert!(t.len() < 100);
        assert!(key_bytes_used(&t) + rows.all().key(n).len() > 60);
    }

    #[test]
    fn a_table_grown_whenever_it_fills_holds_what_one_large_enough_does() {
        let rows = input(11, 3000, 700);
        let mut t = open(1, 14, 0, &AGGS, &CANONICAL).unwrap();
        let mut from = 0;
        while let Consumed::Full(n, part) = upsert(&mut t, rows.batch(from..3000)).unwrap() {
            let before = groups(&t);
            let to = 2 * t.capacity(part);
            grow(&mut t, part, to).unwrap();
            assert_eq!(groups(&t), before, "grown {part:?}");
            // Exactly what `bytes_for` counts, however full the part was.
            let Store::Var(Canonical {
                capacity,
                offsets,
                bytes,
            }) = &t.keys.store
            else {
                panic!("canonical keys");
            };
            let held = (
                bytes.capacity(),
                t.states.allocated(),
                t.keys.hashes.capacity(),
            );
            assert_eq!(
                held,
                (*capacity, t.groups * RW * 8, t.groups),
                "grown {part:?}"
            );
            assert_eq!(offsets.capacity(), t.groups + 1);
            from += n;
        }
        assert_eq!(groups(&t), reference(rows.all()));
        assert!(t.capacity(Part::Groups) >= 700 && t.capacity(Part::Keys) >= key_bytes_used(&t));
    }

    #[test]
    fn memory_counts_what_bytes_for_allocates_and_what_the_groups_use() {
        let mut t = open(300, 300 * 14, 0, &AGGS, &CANONICAL).unwrap();
        upsert(&mut t, input(3, 2000, 300).all()).unwrap();
        let m = memory(&t, 4);
        let n = t.len() as u64;
        assert_eq!(
            m.total().allocated,
            bytes_of(300, 300 * 14, 0, RW * 8, &CANONICAL).unwrap() as u64
        );
        assert_eq!((m.tables, m.groups, m.capacity), (1, n, 300));
        assert_eq!(
            (m.keys.live, m.key_fixed),
            (key_bytes_used(&t) as u64, 4 * n)
        );
        assert_eq!(
            (m.index.live, m.hashes.live, m.offsets.live),
            (5 * n, 8 * n, 4 * (n + 1))
        );
        assert_eq!(m.index_least, 5 * slot_count(t.len()).unwrap() as u64);
        // At their widest, COUNT is 8 bytes and SUM 24, a count and a value.
        let states = States {
            count: 8 * n,
            sum_int: 24 * n,
            ..States::default()
        };
        assert_eq!((m.states, m.rows.live), (states, 32 * n));
    }

    #[test]
    fn memory_reports_the_fullest_table_once_it_holds_fewer() {
        let mut t = open(300, 300 * 14, 0, &AGGS, &CANONICAL).unwrap();
        upsert(&mut t, input(3, 2000, 300).all()).unwrap();
        let full = memory(&t, 4);
        // Fewer groups after a clear, then after keeping two: still the fullest.
        clear(&mut t);
        upsert(&mut t, input(5, 100, 20).all()).unwrap();
        assert_eq!(memory(&t, 4), full);
        retain_ids(&mut t, &mut [3, 0]);
        assert_eq!(memory(&t, 4), full);
        // More groups than ever, in a table grown for them: those, and what it holds now.
        grow(&mut t, Part::Groups, 600).unwrap();
        grow(&mut t, Part::Keys, 600 * 14).unwrap();
        let more = input(7, 4000, 500);
        assert_eq!(upsert(&mut t, more.all()), Ok(Consumed::All));
        let m = memory(&t, 4);
        assert!(m.groups > full.groups);
        assert_eq!(
            (m.groups, m.keys.live),
            (t.len() as u64, key_bytes_used(&t) as u64)
        );
        assert_eq!(
            m.total().allocated,
            bytes_of(600, 600 * 14, 0, RW * 8, &CANONICAL).unwrap() as u64
        );
    }

    #[test]
    fn a_refused_growth_leaves_the_table_as_it_was() {
        let rows = input(13, 500, 100);
        let mut t = open(10, 1000, 16, &AGGS, &CANONICAL).unwrap();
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
        assert_eq!(upsert(&mut t, rest), Ok(Consumed::Full(0, Part::Groups)));
        grow(&mut t, Part::Groups, 200).unwrap();
        assert_eq!(upsert(&mut t, rest), Ok(Consumed::All));
        assert_eq!(groups(&t), reference(rows.all()));
    }

    #[test]
    fn existing_groups_still_merge_once_groups_or_arena_run_out() {
        let rows = input(9, 40, 4);
        let distinct = reference(rows.all());
        let exact_arena = distinct.keys().map(Vec::len).sum();
        for (groups_cap, key_bytes) in [(distinct.len(), 1000), (100, exact_arena)] {
            let mut t = open(groups_cap, key_bytes, 0, &AGGS, &CANONICAL).unwrap();
            assert_eq!(upsert(&mut t, rows.all()), Ok(Consumed::All));
            assert_eq!(t.len(), distinct.len());
            assert_eq!(upsert(&mut t, rows.all()), Ok(Consumed::All));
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
        let slot = crate::arena::Slot::of(0..sketch.len());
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
            upsert(t, one)
        }
        let sketches = |t: &GroupTable, id: usize| {
            crate::agg::held_in(
                crate::arena::Kind::Sketch,
                &row_of(t, id)[1..],
                t.sketches(),
            )
            .to_vec()
        };
        // Room for two small sketches' slots and no more.
        let mut t = open(10, 1000, 2 * 17, &[Agg::Count, Agg::Sketch], &CANONICAL).unwrap();
        assert_eq!(apply(&mut t, sketched(1, 0..3)), Ok(Consumed::All));
        assert_eq!(apply(&mut t, sketched(2, 0..2)), Ok(Consumed::All));
        // A new group, and an existing one whose sketch must move, are both full, and change
        // nothing.
        let before = (t.len(), row_of(&t, 0).to_vec(), sketches(&t, 0));
        let full = Ok(Consumed::Full(0, Part::Sketches));
        assert_eq!(apply(&mut t, sketched(3, 0..1)), full);
        assert_eq!(apply(&mut t, sketched(1, 3..20)), full);
        assert_eq!((t.len(), row_of(&t, 0).to_vec(), sketches(&t, 0)), before);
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
        let before = (t.len(), row_of(&t, 1).to_vec(), sketches(&t, 1));
        grow(&mut t, Part::Sketches, 1000).unwrap();
        assert_eq!((t.len(), row_of(&t, 1).to_vec(), sketches(&t, 1)), before);
        assert_eq!(apply(&mut t, sketched(5, 0..1)), Ok(Consumed::All));
        assert_eq!(apply(&mut t, sketched(4, 4..20)), Ok(Consumed::All));
        assert_eq!(sketches(&t, 1), sketched(4, 0..20).2);
        // The arena's bytes in use, abandoned slots included, and each group's count and slot.
        let m = memory(&t, 0);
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
        let mut used = open(64, 64 * 40, 0, &AGGS, &CANONICAL).unwrap();
        upsert(&mut used, long.all()).unwrap();
        clear(&mut used);
        let short = input(13, 50, 40);
        upsert(&mut used, short.all()).unwrap();
        clear(&mut used);
        upsert(&mut used, short.all()).unwrap();
        let mut fresh = open(64, 64 * 40, 0, &AGGS, &CANONICAL).unwrap();
        upsert(&mut fresh, short.all()).unwrap();
        assert_eq!(groups(&used), groups(&fresh));
        assert_eq!(key_bytes_used(&used), key_bytes_used(&fresh));
        assert!(!groups(&used).contains_key(&[0; 40][..]));
    }

    /// A refit releases its emptied table and grows it again ([`release`]): it then holds keys
    /// as a new table does, canonical or packed.
    #[test]
    fn a_released_table_grown_again_behaves_like_a_new_one() {
        let inputs = [
            (CANONICAL.clone(), input(13, 500, 40)),
            (packed(), canonical_input(13, 500, 40)),
        ];
        for (packing, rows) in inputs {
            let mut t = open(64, 64 * 20, 0, &AGGS, &packing).unwrap();
            upsert(&mut t, rows.batch(0..100)).unwrap();
            clear(&mut t);
            assert!(release(&mut t).unwrap() > 0);
            for (part, to) in [(Part::Groups, 64), (Part::Keys, 64 * 20)] {
                grow(&mut t, part, to).unwrap();
            }
            upsert(&mut t, rows.all()).unwrap();
            let mut fresh = open(64, 64 * 20, 0, &AGGS, &packing).unwrap();
            upsert(&mut fresh, rows.all()).unwrap();
            assert_eq!(unpacked(&t, &packing), unpacked(&fresh, &packing));
        }
    }

    /// A refit gives up groups of its emptied table ([`shrink_groups`]), keeping its key arena:
    /// it then holds keys as a new table of that many groups does, canonical or packed.
    #[test]
    fn a_shrunk_table_behaves_like_a_new_one() {
        let inputs = [
            (CANONICAL.clone(), input(13, 500, 40)),
            (packed(), canonical_input(13, 500, 40)),
        ];
        for (packing, rows) in inputs {
            let mut t = open(128, 64 * 20, 0, &AGGS, &packing).unwrap();
            upsert(&mut t, rows.batch(0..100)).unwrap();
            let keys = t.capacity(Part::Keys);
            clear(&mut t);
            shrink_groups(&mut t, 48).unwrap();
            assert_eq!(t.capacity(Part::Groups), 48);
            if packing == CANONICAL {
                assert_eq!(t.capacity(Part::Keys), keys);
            }
            upsert(&mut t, rows.all()).unwrap();
            let mut fresh = open(48, 64 * 20, 0, &AGGS, &packing).unwrap();
            upsert(&mut fresh, rows.all()).unwrap();
            assert_eq!(unpacked(&t, &packing), unpacked(&fresh, &packing));
        }
    }

    #[test]
    fn retained_groups_keep_their_order_and_their_index() {
        let rows = input(17, 3000, 400);
        let mut t = open(400, 400 * 14, 0, &AGGS, &CANONICAL).unwrap();
        upsert(&mut t, rows.all()).unwrap();
        // Keep every group with more than 7 rows: some runs of kept groups, some of dropped.
        let kept = |row: &[u64]| row[0] > 7;
        let expect: Vec<(Vec<u8>, Vec<u64>)> = (0..t.len())
            .filter(|&id| kept(&row_of(&t, id)))
            .map(|id| (t.key(id).to_vec(), row_of(&t, id).to_vec()))
            .collect();
        assert!(!expect.is_empty() && expect.len() < t.len());
        retain(&mut t, |_, row| kept(row));
        let got: Vec<_> = (0..t.len())
            .map(|id| (t.key(id).to_vec(), row_of(&t, id).to_vec()))
            .collect();
        assert_eq!(got, expect);
        assert_eq!(
            key_bytes_used(&t),
            expect.iter().map(|(k, _)| k.len()).sum()
        );
        // The index finds every kept group and no dropped one: the rows again merge into the
        // kept groups and recreate the dropped ones, as they would into the kept groups alone.
        let mut expect_table = open(400, 400 * 14, 0, &AGGS, &CANONICAL).unwrap();
        let mut survivors = Groups::new(RW);
        for (key, row) in &expect {
            survivors.push(key, row);
        }
        upsert(&mut expect_table, survivors.all()).unwrap();
        upsert(&mut expect_table, rows.all()).unwrap();
        assert_eq!(upsert(&mut t, rows.all()), Ok(Consumed::All));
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
        let mut t = open(8, 64, 0, &AGGS, &CANONICAL).unwrap();
        assert_eq!(upsert(&mut t, rows.all()), Ok(Consumed::All));
        assert_eq!(t.len(), keys.len());
        assert_eq!(groups(&t), reference(rows.all()));
    }

    #[test]
    fn groups_read_back_as_a_batch() {
        let rows = input(15, 300, 120);
        let mut t = open(120, 120 * 14, 0, &AGGS, &CANONICAL).unwrap();
        upsert(&mut t, rows.all()).unwrap();
        let mut copy = open(120, 120 * 14, 0, &AGGS, &CANONICAL).unwrap();
        let all = table_groups(&t);
        for start in (0..t.len()).step_by(17) {
            let batch = all.batch(start..(start + 17).min(t.len()));
            assert_eq!(upsert(&mut copy, batch), Ok(Consumed::All));
        }
        assert_eq!(groups(&copy), groups(&t));
        for id in 0..t.len() {
            assert_eq!(
                (copy.key(id), row_of(&copy, id)),
                (t.key(id), row_of(&t, id))
            );
        }
    }

    #[test]
    fn an_empty_key_needs_no_arena_and_is_a_single_group() {
        let mut rows = Groups::new(RW);
        for _ in 0..100 {
            rows.push(&[], &row(1, 1));
        }
        let mut t = open(1, 0, 0, &AGGS, &CANONICAL).unwrap();
        assert_eq!(upsert(&mut t, rows.all()), Ok(Consumed::All));
        assert_eq!(t.len(), 1);
        assert_eq!(read_at(&AGGS, &row_of(&t, 0), 0), State::Count(100));
    }

    #[test]
    fn an_overflowing_row_fails_without_changing_its_group() {
        let mut rows = Groups::new(RW);
        rows.push(&[7], &row(1, i128::MAX));
        let mut t = open(4, 8, 0, &AGGS, &CANONICAL).unwrap();
        upsert(&mut t, rows.all()).unwrap();
        let before = row_of(&t, 0).to_vec();
        assert_eq!(upsert(&mut t, rows.all()), Err(AggError::Overflow));
        assert_eq!(row_of(&t, 0), before);
    }

    #[test]
    fn keys_sharing_a_hash_tag_and_home_slot_stay_separate_groups() {
        // Capacity 4 has one group of 8 slots: find two eight-byte keys whose hashes agree on
        // the tag, so the second's probe matches the first's tag and compares keys.
        let mut seen = HashMap::new();
        let (a, b) = (0u64..)
            .find_map(|k| {
                let h = crate::testutil::hash(&k.to_le_bytes());
                seen.insert(tag_of(h), k).map(|first| (first, k))
            })
            .unwrap();
        let mut rows = Groups::new(RW);
        for (key, n) in [(a, 1), (b, 2), (a, 10), (b, 20)] {
            rows.push(&key.to_le_bytes(), &row(n, 0));
        }
        let mut t = open(4, 32, 0, &AGGS, &CANONICAL).unwrap();
        for i in 0..rows.len() {
            assert_eq!(upsert(&mut t, rows.batch(i..i + 1)), Ok(Consumed::All));
        }
        assert_eq!(t.len(), 2);
        assert_eq!(
            (t.key(0), read_at(&AGGS, &row_of(&t, 0), 0)),
            (&a.to_le_bytes()[..], State::Count(11))
        );
        assert_eq!(
            (t.key(1), read_at(&AGGS, &row_of(&t, 1), 0)),
            (&b.to_le_bytes()[..], State::Count(22))
        );
    }

    /// An index takes the fewest slots, a power of two and at least eight, that keep it at most
    /// three quarters full, and `index_full` is the most groups those slots hold.
    #[test]
    fn an_index_is_at_most_three_quarters_full_and_index_full_fills_it() {
        for n in 1..5000 {
            let slots = slot_count(n).unwrap();
            assert!(slots.is_power_of_two() && 4 * n <= 3 * slots, "{n}");
            assert!(
                slots == 8 || 4 * n > 3 * (slots / 2),
                "{n}: half the slots hold it"
            );
            let full = index_full(n).unwrap();
            assert!(full >= n && slot_count(full) == Some(slots), "{n}");
            assert!(slot_count(full + 1).unwrap() > slots, "{n}");
        }
    }

    #[test]
    fn capacity_arithmetic_is_checked() {
        let invalid = Err(ConfigError::Invalid(Invalid::Groups));
        assert_eq!(bytes_of(0, 1, 0, 1, &CANONICAL), invalid);
        assert_eq!(bytes_of(u32::MAX as usize, 1, 0, 1, &CANONICAL), invalid);
        assert!(open(0, 1, 0, &AGGS, &CANONICAL).is_err());
        if let Ok(past) = usize::try_from(u64::from(u32::MAX) + 1) {
            assert_eq!(
                bytes_of(1, past, 0, 1, &CANONICAL),
                Err(ConfigError::Invalid(Invalid::KeyArena))
            );
            assert_eq!(
                bytes_of(1, 0, past, 1, &CANONICAL),
                Err(ConfigError::TooLarge)
            );
        }
        assert_eq!(
            bytes_of(8, 0, 0, usize::MAX / 2, &CANONICAL),
            Err(ConfigError::TooLarge)
        );
        // 4 offsets, 3 hashes, 10 key bytes, 3 groups' states of 4 bytes, 8 slots and 5
        // sketch bytes.
        assert_eq!(
            bytes_of(3, 10, 5, 4, &CANONICAL),
            Ok(4 * 4 + 8 * 3 + 10 + 3 * 4 + 5 * 8 + 5)
        );
        // Packed keys of 5 bytes take 5 a group and a hash, whatever the key bytes.
        let five = Packing::Fixed(Fixed::new(&[Segment {
            nullable: true,
            widths: &[4],
        }]));
        assert_eq!(
            bytes_of(3, 99, 5, 4, &five),
            Ok(5 * 3 + 8 * 3 + 3 * 4 + 5 * 8 + 5)
        );
    }

    #[test]
    fn largest_buffer_is_the_largest_that_growing_the_groups_keeps() {
        for aggs in [&[][..], &[Agg::Count], &AGGS] {
            for n in [1, 2, 3, 100, 1000] {
                for packing in [CANONICAL.clone(), packed()] {
                    let t = open(n, 16, 0, aggs, &packing).unwrap();
                    // Reserved capacity of what `grow` holds beside the new buffer; the index
                    // is freed first.
                    let hashes = t.keys.hashes.capacity() * size_of::<u64>();
                    let keys = match &t.keys.store {
                        Store::Fixed(s) => [s.bytes.capacity(), hashes],
                        Store::Var(s) => [s.offsets.capacity() * size_of::<u32>(), hashes],
                    };
                    let columns = (0..t.states.columns()).map(|c| t.states.column_bytes(c));
                    let kept = keys.into_iter().chain(columns);
                    assert_eq!(
                        largest_buffer(Part::Groups, n, t.states.largest(), &packing),
                        Ok(kept.max().unwrap()),
                        "{aggs:?}, {n} groups, {packing:?}"
                    );
                }
            }
        }
    }

    /// Keys of an INT32 part that may be NULL and an INT64 one, packed to 13 bytes of 20.
    fn packed() -> Packing {
        Packing::Fixed(Fixed::new(&[Segment {
            nullable: true,
            widths: &[4, 8],
        }]))
    }

    /// A canonical key of [`packed`]'s parts for `k`: NULL, negative and INT32's extremes among
    /// them.
    fn canonical(k: u64) -> Vec<u8> {
        let null = k % 7 == 3;
        let int = match (null, k % 11) {
            (true, _) => 0,
            (false, 0) => i64::from(i32::MIN),
            (false, 1) => i64::from(i32::MAX),
            (false, _) => (k % 5000) as i64 - 2500,
        };
        let wide = (k.wrapping_mul(0x9e37_79b9_7f4a_7c15) >> (k % 64)) as i64;
        let mut key = u32::from(null).to_be_bytes().to_vec();
        key.extend(int.to_be_bytes());
        key.extend(wide.to_be_bytes());
        key
    }

    /// `n` rows of keys of [`canonical`] drawn from `distinct` values, as [`input`]'s.
    fn canonical_input(seed: u64, n: usize, distinct: u64) -> Groups {
        let mut rng = Rng::new(seed);
        let mut rows = Groups::new(RW);
        for i in 0..n {
            rows.push(&canonical(rng.below(distinct)), &row(1, i as i128));
        }
        rows
    }

    /// The groups of a table storing keys as `packing` says, by canonical key.
    fn unpacked(t: &GroupTable, packing: &Packing) -> Summary {
        let mut g = Groups::new(RW);
        for id in 0..t.len() {
            g.push(
                packing.unpack(t.key(id), &mut [0; MAX_FIXED]),
                &row_of(t, id),
            );
        }
        reference(g.all())
    }

    #[test]
    fn a_table_of_packed_keys_holds_what_a_canonical_one_does() {
        let (rows, packing) = (canonical_input(17, 4000, 900), packed());
        let stored = rows.stored(&packing);
        let mut t = open(1, 0, 0, &AGGS, &packing).unwrap();
        let mut from = 0;
        while let Consumed::Full(n, part) = upsert(&mut t, stored.batch(from..4000)).unwrap() {
            assert_eq!(part, Part::Groups, "packed keys grow with the groups");
            let to = 2 * t.capacity(part);
            grow(&mut t, part, to).unwrap();
            from += n;
        }
        let mut expect = open(1000, 1000 * 20, 0, &AGGS, &CANONICAL).unwrap();
        upsert(&mut expect, rows.all()).unwrap();
        assert_eq!(unpacked(&t, &packing), groups(&expect));
        assert_eq!(t.len(), expect.len());
        // Ids in insertion order, as the canonical table's: the same keys.
        for id in 0..t.len() {
            assert_eq!(
                packing.unpack(t.key(id), &mut [0; MAX_FIXED]),
                expect.key(id)
            );
        }
        // What the groups use: 13 bytes a key and its hash, no offsets.
        let m = memory(&t, 20);
        let n = t.len() as u64;
        assert_eq!((m.keys.live, m.key_fixed), (13 * n, 13 * n));
        assert_eq!((m.hashes.live, m.offsets), (8 * n, Bytes::default()));
        let held = bytes_of(t.capacity(Part::Groups), 0, 0, RW * 8, &packing).unwrap();
        assert_eq!(m.total().allocated, held as u64);
    }

    #[test]
    fn retained_and_cleared_packed_tables_hold_what_canonical_ones_do() {
        let packing = packed();
        let mut t = open(1000, 0, 0, &AGGS, &packing).unwrap();
        let mut expect = open(1000, 1000 * 20, 0, &AGGS, &CANONICAL).unwrap();
        let both = |t: &mut GroupTable, expect: &mut GroupTable, rows: &Groups| {
            upsert(t, rows.stored(&packing).all()).unwrap();
            upsert(expect, rows.all()).unwrap();
        };
        both(&mut t, &mut expect, &canonical_input(1, 2000, 600));
        let mut ids: Vec<u32> = (0..t.len() as u32).filter(|id| id % 3 != 1).collect();
        retain_ids(&mut t, &mut ids.clone());
        retain_ids(&mut expect, &mut ids);
        both(&mut t, &mut expect, &canonical_input(2, 2000, 900));
        assert_eq!(unpacked(&t, &packing), groups(&expect));
        clear(&mut t);
        clear(&mut expect);
        both(&mut t, &mut expect, &canonical_input(3, 500, 300));
        assert_eq!(unpacked(&t, &packing), groups(&expect));
    }

    #[test]
    fn a_new_packed_group_without_room_for_its_sketches_is_taken_back() {
        let aggs = [Agg::Count, Agg::Sketch];
        let packing = packed();
        let apply = |t: &mut GroupTable, k: u64, values| {
            let (_, row, sketch) = sketched(k, values);
            let mut g = Groups::new(3);
            g.push(&canonical(k), &row);
            let g = g.stored(&packed());
            let one = Batch {
                sketches: &sketch,
                ..g.all()
            };
            upsert(t, one)
        };
        // Room for two small sketches' slots and no more.
        let mut t = open(10, 0, 2 * 17, &aggs, &packing).unwrap();
        assert_eq!(apply(&mut t, 1, 0..3), Ok(Consumed::All));
        assert_eq!(apply(&mut t, 2, 0..2), Ok(Consumed::All));
        let full = Ok(Consumed::Full(0, Part::Sketches));
        assert_eq!(apply(&mut t, 3, 0..1), full);
        assert_eq!(t.len(), 2, "the new group is taken back");
        // Its slot is empty again: the others are found, and it goes in once there is room.
        assert_eq!(apply(&mut t, 2, 0..1), Ok(Consumed::All));
        grow(&mut t, Part::Sketches, 1000).unwrap();
        assert_eq!(apply(&mut t, 3, 0..1), Ok(Consumed::All));
        assert_eq!(apply(&mut t, 1, 0..1), Ok(Consumed::All));
        assert_eq!(t.len(), 3);
        let counts: Vec<u64> = (0..3).map(|id| row_of(&t, id)[0]).collect();
        assert_eq!(counts, [2, 2, 1]);
    }

    #[test]
    #[should_panic]
    fn inactive_groups_are_not_readable() {
        let t = open(4, 8, 0, &AGGS, &CANONICAL).unwrap();
        t.key(0);
    }
}
