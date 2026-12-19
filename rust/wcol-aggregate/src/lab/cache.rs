//! A fixed-capacity aggregation cache: sets of `ways` slots, a slot a key, its hash and its
//! group's states (entry `slot` of [`Columns`]). A key hashes to one set and is compared, by
//! hash first, with that set's ways only: no probe sequence, no resizing, no chains.
//!
//! A key that misses is admitted ([`Admit`]) into a way its set's [`Policy`] picks, whose group,
//! if any, is evicted: its key, hash and states go to an [`Evicted`] buffer, which the caller
//! sends on as a States frame's rows. A key not admitted is cold. A cold key's run of one row
//! is forwarded raw; a longer run folds into a spare entry of the states, past the slots, and
//! goes on as one state, as a run's rows do in the combiner, so no run is sent row by row.
//!
//! Keys are found a segment at a time ([`Cache::find`]), then the segment's rows update their
//! slots' states with the batch kernels ([`Columns::update`]). A slot that a key of the segment
//! found or took is pinned until the segment's rows are applied, so no later key of the segment
//! evicts it; a key whose every way is pinned is forwarded raw. Pins, admission and eviction
//! decide only where a row's value goes, never whether it counts: a cold row and an evicted
//! group both reach the reducers, which merge them, so results are exact whatever is cached.
//!
//! A key whose hash is [`EMPTY`], or longer than a slot holds, is never cached.

use core::ops::Range;

use crate::agg::NO_GROUP;
use crate::columns::{Columns, Widths};
use crate::schema::Schema;

use super::work::Keyed;

/// Which way of a full set a key takes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Policy {
    /// Each set's ways in turn: the oldest key goes.
    Fifo,
    /// The ways in turn of one counter shared by every set: no metadata a set.
    Rotate,
    /// A hand per set and a counter of up to 3 hits per slot: the hand passes a slot whose
    /// counter is above 0, taking one off, and takes the first at 0 (CLOCK).
    Clock,
}

/// Which keys that miss take a slot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Admit {
    All,
    /// A key seen before: a direct-mapped table of 16-bit fingerprints of this many entries, a
    /// power of two, records each key that missed; a key whose fingerprint is there is
    /// admitted. A false match admits a key early, and an overwritten entry delays one.
    TwoHit(usize),
}

#[derive(Clone, Copy, Debug)]
pub struct CacheConfig {
    /// Sets, and ways a set, 1, 2, 4 or 8. A key's set is its hash's low 32 bits times `sets`,
    /// over 2^32, so any count of sets fills a budget.
    pub sets: usize,
    pub ways: usize,
    pub policy: Policy,
    pub admit: Admit,
    /// Bytes of a key a slot holds: a packed key's length, or the most of a canonical one.
    pub key_room: usize,
}

/// What the cache did: exact counts.
#[derive(Clone, Copy, Debug, Default)]
pub struct CacheStats {
    /// Keys (runs) looked up, and those that found their group.
    pub keys: u64,
    pub hits: u64,
    pub hit_rows: u64,
    /// Keys given a slot, and the groups those slots held.
    pub admitted: u64,
    pub evicted: u64,
    /// Keys not cached: not admitted, every way pinned, or too long or of hash [`EMPTY`]; the
    /// rows forwarded raw; and the runs of two rows or more sent as states, and their rows.
    pub cold: u64,
    pub pinned: u64,
    pub long: u64,
    pub cold_rows: u64,
    pub runs: u64,
    pub run_rows: u64,
    /// Slots whose hash was compared, and keys compared because their hashes matched.
    pub probes: u64,
    pub compares: u64,
    /// Groups sent when the scan ended.
    pub flushed: u64,
}

/// An empty slot's hash: a key of this hash is never cached.
pub const EMPTY: u64 = u64::MAX;

pub struct Cache {
    sets: usize,
    ways: usize,
    policy: Policy,
    room: usize,
    hashes: Vec<u64>,
    /// Canonical keys' lengths; empty for packed keys, every one `room` long.
    lens: Vec<u16>,
    keys: Vec<u8>,
    states: Columns,
    counts_only: bool,
    /// Fifo and Clock: each set's next way.
    hands: Vec<u8>,
    /// Clock: each slot's hits, at most 3.
    counters: Vec<u8>,
    /// Spare entries of `states`, past the slots: the next free, and how many.
    spare: usize,
    spares: usize,
    rotate: usize,
    filter: Vec<u16>,
    pinned: Vec<u64>,
    pub stats: CacheStats,
}

/// Groups evicted from the cache, waiting to be sent: their keys, hashes and states, rows of
/// `row_words`. A slot's states are read once the segment's keys are found
/// ([`Cache::take_states`]), before its new key's rows update it.
pub struct Evicted {
    pub key_offsets: Vec<u32>,
    pub keys: Vec<u8>,
    pub hashes: Vec<u64>,
    pub rows: Vec<u64>,
    slots: Vec<u32>,
    row_words: usize,
}

impl Evicted {
    /// Room for `groups` groups of keys at most `key_room` long, without growing.
    pub fn new(groups: usize, key_room: usize, row_words: usize) -> Self {
        let mut key_offsets = Vec::with_capacity(groups + 1);
        key_offsets.push(0);
        Self {
            key_offsets,
            keys: Vec::with_capacity(groups * key_room),
            hashes: Vec::with_capacity(groups),
            rows: Vec::with_capacity(groups * row_words),
            slots: Vec::with_capacity(groups),
            row_words,
        }
    }

    pub fn len(&self) -> usize {
        self.hashes.len()
    }

    pub fn is_empty(&self) -> bool {
        self.hashes.is_empty()
    }

    /// Room for this many more groups.
    pub fn room(&self) -> usize {
        self.hashes.capacity() - self.hashes.len()
    }

    pub fn key(&self, i: usize) -> &[u8] {
        &self.keys[self.key_offsets[i] as usize..self.key_offsets[i + 1] as usize]
    }

    pub fn clear(&mut self) {
        self.key_offsets.truncate(1);
        self.keys.clear();
        self.hashes.clear();
        self.rows.clear();
    }

    pub fn bytes(&self) -> usize {
        4 * self.key_offsets.capacity()
            + self.keys.capacity()
            + 8 * self.hashes.capacity()
            + 8 * self.rows.capacity()
            + 4 * self.slots.capacity()
    }

    fn push(&mut self, key: &[u8], hash: u64, slot: usize) {
        self.keys.extend_from_slice(key);
        self.key_offsets.push(self.keys.len() as u32);
        self.hashes.push(hash);
        // Slots are below `u32::MAX`.
        self.slots.push(slot as u32);
    }
}

impl Cache {
    /// Bytes a cache of `slots` slots of `schema` holds, besides its filter.
    pub fn slot_bytes(schema: &Schema, config: &CacheConfig) -> usize {
        let fixed = schema.string_parts() == 0;
        let lens = if fixed { 0 } else { 2 };
        let counter = usize::from(config.policy == Policy::Clock);
        8 + config.key_room + lens + counter + schema.state_bytes(Widths::Widest)
    }

    /// A cache of `config`, with `spares` spare entries for cold runs: at least the keys a
    /// [`Cache::find`] is given.
    pub fn new(schema: &Schema, config: CacheConfig, spares: usize) -> Self {
        assert!(config.sets > 0 && config.ways.is_power_of_two() && config.ways <= 8);
        assert!(config.sets * config.ways < u32::MAX as usize - spares);
        let slots = config.sets * config.ways;
        let fixed = schema.string_parts() == 0;
        let entries = slots + spares;
        let mut states = Columns::new(schema.columns(), entries, Widths::Widest).expect("room");
        states.extend(entries);
        let filter = match config.admit {
            Admit::All => Vec::new(),
            Admit::TwoHit(n) => {
                assert!(n.is_power_of_two());
                vec![0; n]
            }
        };
        let hands = match config.policy {
            Policy::Rotate => Vec::new(),
            Policy::Fifo | Policy::Clock => vec![0; config.sets],
        };
        let counters = match config.policy {
            Policy::Clock => vec![0; slots],
            Policy::Fifo | Policy::Rotate => Vec::new(),
        };
        Self {
            sets: config.sets,
            ways: config.ways,
            policy: config.policy,
            room: config.key_room,
            hashes: vec![EMPTY; slots],
            lens: if fixed { Vec::new() } else { vec![0; slots] },
            keys: vec![0; slots * config.key_room],
            states,
            counts_only: schema.counts_only(),
            hands,
            counters,
            spare: slots,
            spares,
            rotate: 0,
            filter,
            pinned: vec![0; slots.div_ceil(64)],
            stats: CacheStats::default(),
        }
    }

    /// Bytes the cache allocated.
    pub fn bytes(&self) -> usize {
        8 * self.hashes.capacity()
            + 2 * self.lens.capacity()
            + self.keys.capacity()
            + self.states.allocated()
            + self.hands.capacity()
            + self.counters.capacity()
            + 2 * self.filter.capacity()
            + 8 * self.pinned.capacity()
    }

    pub fn slots(&self) -> usize {
        self.hashes.len()
    }

    /// Give `batch`'s keys `keys` their entries in `ids`, a key at a time in order: a slot, a
    /// spare entry for a cold run of two rows or more, whose key goes into `runs`, or
    /// [`NO_GROUP`] for a cold row, which goes raw. A key that takes an occupied slot evicts
    /// its group into `evicted`. Both buffers have room for one a key, and `keys` are at most
    /// the spares.
    pub fn find(
        &mut self,
        batch: &Keyed,
        keys: Range<usize>,
        ids: &mut [u32],
        evicted: &mut Evicted,
        runs: &mut Evicted,
    ) {
        debug_assert!(evicted.room() >= keys.len() && runs.room() >= keys.len());
        debug_assert!(keys.len() <= self.spares);
        match self.lens.is_empty() {
            true => self.find_keys::<true>(batch, keys, ids, evicted, runs),
            false => self.find_keys::<false>(batch, keys, ids, evicted, runs),
        }
    }

    fn find_keys<const FIXED: bool>(
        &mut self,
        batch: &Keyed,
        keys: Range<usize>,
        ids: &mut [u32],
        evicted: &mut Evicted,
        runs: &mut Evicted,
    ) {
        let (ways, sets) = (self.ways, self.sets as u64);
        self.stats.keys += keys.len() as u64;
        for (k, id) in keys.zip(ids.iter_mut()) {
            let (hash, key) = (batch.hashes[k], batch.key(k));
            let base = (((hash & 0xffff_ffff) * sets) >> 32) as usize * ways;
            let mut hit = None;
            for s in base..base + ways {
                if self.hashes[s] == hash {
                    self.stats.compares += 1;
                    if self.key::<FIXED>(s) == key {
                        hit = Some(s);
                        break;
                    }
                }
            }
            if let Some(s) = hit {
                self.stats.probes += (s - base + 1) as u64;
                self.stats.hits += 1;
                self.stats.hit_rows += batch.rows_of(k).len() as u64;
                if self.policy == Policy::Clock {
                    self.counters[s] = (self.counters[s] + 1).min(3);
                }
                self.pin(s);
                *id = s as u32;
                continue;
            }
            self.stats.probes += ways as u64;
            *id = match self.take(hash, base, key.len()) {
                Err(cold) => {
                    *cold += 1;
                    let rows = batch.rows_of(k).len() as u64;
                    match rows > 1 && key.len() <= self.room {
                        true => {
                            let spare = self.spare;
                            self.spare += 1;
                            runs.push(key, hash, spare);
                            self.stats.runs += 1;
                            self.stats.run_rows += rows;
                            spare as u32
                        }
                        false => {
                            self.stats.cold_rows += rows;
                            NO_GROUP
                        }
                    }
                }
                Ok(s) => {
                    if self.hashes[s] != EMPTY {
                        evicted.push(self.key::<FIXED>(s), self.hashes[s], s);
                        self.stats.evicted += 1;
                    }
                    self.hashes[s] = hash;
                    self.keys[s * self.room..][..key.len()].copy_from_slice(key);
                    if !FIXED {
                        // A slot holds at most `room` bytes, checked by `take`.
                        self.lens[s] = key.len() as u16;
                    }
                    self.stats.admitted += 1;
                    self.pin(s);
                    s as u32
                }
            };
        }
    }

    fn key<const FIXED: bool>(&self, s: usize) -> &[u8] {
        let len = if FIXED {
            self.room
        } else {
            usize::from(self.lens[s])
        };
        &self.keys[s * self.room..][..len]
    }

    /// The slot a key of `hash`, `len` bytes long, that missed in the set at `base` takes, or
    /// the count of why it takes none.
    fn take(&mut self, hash: u64, base: usize, len: usize) -> Result<usize, &mut u64> {
        if hash == EMPTY || len > self.room {
            return Err(&mut self.stats.long);
        }
        if !self.admit(hash) {
            return Err(&mut self.stats.cold);
        }
        let (ways, set) = (self.ways, base / self.ways);
        let free = |c: &Self, w: usize| !c.pinned(base + w);
        let way = match self.policy {
            Policy::Fifo => {
                let hand = usize::from(self.hands[set]);
                let way = (0..ways).map(|i| (hand + i) & (ways - 1)).find(|&w| free(self, w));
                if let Some(w) = way {
                    self.hands[set] = ((w + 1) & (ways - 1)) as u8;
                }
                way
            }
            Policy::Rotate => {
                self.rotate = self.rotate.wrapping_add(1);
                let hand = self.rotate;
                (0..ways).map(|i| (hand + i) & (ways - 1)).find(|&w| free(self, w))
            }
            Policy::Clock => {
                let mut hand = usize::from(self.hands[set]);
                let mut way = None;
                // Each pass takes one off every counter it passes: four passes reach 0.
                for _ in 0..4 * ways {
                    let w = hand;
                    hand = (hand + 1) & (ways - 1);
                    if !free(self, w) {
                        continue;
                    }
                    let counter = &mut self.counters[base + w];
                    if *counter == 0 {
                        way = Some(w);
                        break;
                    }
                    *counter -= 1;
                }
                self.hands[set] = hand as u8;
                way
            }
        };
        match way {
            Some(w) => {
                if self.policy == Policy::Clock {
                    self.counters[base + w] = 0;
                }
                Ok(base + w)
            }
            None => Err(&mut self.stats.pinned),
        }
    }

    /// Whether a key of `hash` that missed is admitted.
    fn admit(&mut self, hash: u64) -> bool {
        if self.filter.is_empty() {
            return true;
        }
        // Bits the set and, within a reducer's keys, the route leave free: the set is the low
        // word's top bits, the route the high word's.
        let at = (hash >> 36) as usize & (self.filter.len() - 1);
        let print = (hash >> 8) as u16 | 1;
        match self.filter[at] == print {
            true => true,
            false => {
                self.filter[at] = print;
                false
            }
        }
    }

    fn pin(&mut self, s: usize) {
        self.pinned[s >> 6] |= 1 << (s & 63);
    }

    fn pinned(&self, s: usize) -> bool {
        self.pinned[s >> 6] >> (s & 63) & 1 == 1
    }

    /// Read the evicted groups' states into `out`, and empty their slots' states for the keys
    /// that took them.
    pub fn take_states(&mut self, out: &mut Evicted) {
        if out.slots.is_empty() {
            return;
        }
        let rw = out.row_words;
        let at = out.rows.len();
        out.rows.resize(at + rw * out.slots.len(), 0);
        self.states.put_rows(&out.slots, rw, &mut out.rows[at..]);
        self.states.reset(&out.slots);
        out.slots.clear();
    }

    /// Update the entries `groups` gives each row with the row's `inputs`, then unpin the slots
    /// and read the spare entries' states into `runs`, freeing them.
    pub fn update(
        &mut self,
        groups: &[u32],
        inputs: &[(crate::agg::Input, i8)],
        ids: &[u32],
        runs: &mut Evicted,
    ) -> Result<(), crate::agg::AggError> {
        if !self.counts_only {
            self.states.update(groups, inputs)?;
        }
        let slots = self.slots();
        for &id in ids.iter().filter(|&&id| (id as usize) < slots) {
            self.pinned[id as usize >> 6] &= !(1 << (id & 63));
        }
        self.take_states(runs);
        self.spare = slots;
        Ok(())
    }

    /// Move every cached group, from slot `from` on, into `out` while it has room. Returns the
    /// slot after the last moved: [`Cache::slots`] once all are.
    pub fn flush(&mut self, from: usize, out: &mut Evicted) -> usize {
        let mut s = from;
        while s < self.slots() && out.room() > 0 {
            if self.hashes[s] != EMPTY {
                let key = match self.lens.is_empty() {
                    true => self.key::<true>(s),
                    false => self.key::<false>(s),
                };
                out.push(key, self.hashes[s], s);
                self.hashes[s] = EMPTY;
                self.stats.flushed += 1;
            }
            s += 1;
        }
        self.take_states(out);
        s
    }
}
