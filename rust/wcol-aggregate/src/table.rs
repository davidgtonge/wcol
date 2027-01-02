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
use crate::bytes::copy_short;
use crate::columns::{Columns, Layout, Merged, Stop, Widths, Words};
use crate::frame::put_keyed;
use crate::pack::Packing;
use crate::ConfigError;

mod batch;
mod index;
mod keys;
mod memory;
mod pairs;
mod resize;
mod rows;

pub use batch::Batch;
pub(crate) use batch::{Consumed, KeyBatch, Part, Short};
#[cfg(test)]
pub(crate) use index::tag_of;
pub(crate) use index::{index_full, slot_count, Find};
pub use memory::{bytes_for, Bytes, States, TableMemory, TableSize};
pub(crate) use memory::{clear, memory, release, MOST_GROUPS};
pub(crate) use rows::TableRows;

use index::{warms, Index, EMPTY, PREFETCHES};
use keys::{KeyStore, Keys, Store};
use memory::InUse;

pub(crate) use pairs::{
    fold_pairs, fold_room, fold_widen, group_pairs, store_as, FoldError, MOST_PAIRS,
};
pub(crate) use resize::{grow, largest_buffer, retain_ids, retain_within, shrink_groups, widen};

pub(crate) struct GroupTable {
    len: usize,
    /// How [`group`] gives a key its group: only [`clear`] changes it, so a table's groups are
    /// all found one way.
    find: Find,
    /// Groups the table has room for: its keys', rows' and hashes' capacity.
    groups: usize,
    keys: Keys,
    states: Columns,
    sketches: Arena,
    index: Index,
    /// What the table used when it held the most groups, recorded before [`clear`] or a retain
    /// drops them: what [`memory`] reports once it holds fewer.
    ///
    /// [`memory`]: fn@memory
    fullest: InUse,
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

    /// Every group's key's hash, in id order: as many as there are groups, or it panics, so that a
    /// walk of them beside the ids misses none.
    pub(crate) fn hashes(&self) -> &[u64] {
        &self.keys.hashes[..self.len]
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

    /// Each group's integer in the state whose words start at `word` in a row, with its id, in id
    /// order ([`Columns::each_int`]).
    pub(crate) fn each_int(&self, word: usize, f: impl FnMut(usize, i128)) {
        self.states.each_int(word, self.len, f);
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

    pub(crate) fn find(&self) -> Find {
        self.find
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
/// inserting groups while the groups and the key arena have room, `ids` holding each row's
/// group. The batch's states merge a column at a time ([`Columns::merge`]) up to the first row a
/// column cannot take at its width
/// ([`Short::Wide`]) or whose sketches do not fit the arena: every column then holds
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
            Some(part) => Consumed::Stopped(m, Short::Of(part)),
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
                Stop::Sketches => Consumed::Stopped(k, Short::Of(Part::Sketches)),
                Stop::Widen(widen) => Consumed::Stopped(k, Short::Wide(widen)),
            })
        }
    }
}

#[cfg(test)]
mod tests;
