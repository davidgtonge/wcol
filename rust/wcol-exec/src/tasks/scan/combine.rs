//! The scan task's `Combine` output (`docs/scan-task.md`, step 4): each selected row of a lent
//! batch updates its group's states in its combiner, whose frames go to the reducers, one port
//! per partition.
//!
//! The batch's rows are keyed a segment at a time ([`Keyed`]): each distinct key is written once,
//! as the schema's tables store it, with its hash, and each kept row points at its key. A row
//! whose key equals the kept row's before it points at the same key: a run folds into one
//! group without a lookup. While the combiner finds groups by key
//! ([`Combiner::finds_by_key`]), a dictionary tuple seen apart also points at its entry's key,
//! so only new keys are written; while it appends, nothing is looked up. Keys without a string
//! part pack, and are written a key part at a time over the segment's new keys
//! ([`packed`]); keys with one are canonical, written a row at a time
//! ([`Keyed::key_canonical`]). The combiner gives each key its group ([`Combiner::group_ids`]), then
//! updates the rows' groups from their values, an aggregate at a time ([`Combiner::update`]), by
//! these rules for a row: COUNT(*) counts a row; every other aggregate skips a NULL input;
//! COUNT and COUNT(DISTINCT) count a present value, the distinct value being the key's last part;
//! SUM, AVG, MIN and MAX take the value plus the aggregate's offset (`SUM(c + 3)`); approx distinct
//! sketches a number, a float by its order key.
//!
//! With no key, every kept row is in the one group, of the empty key: no row is keyed, and
//! the rows take their group from the selection in one pass.
//!
//! When every grouping column is dictionary-encoded, and the combiner finds groups by key, a
//! tuple of dictionary ids maps to its group: a dense slot if the cardinality product fits a
//! fixed budget, otherwise a hash of the packed ids. Only a tuple not seen since the last flush
//! or dictionary change is decoded into a key. Equal logical values still share a group,
//! because a miss still goes through [`Combiner::group_ids`].
//!
//! Memory is fixed at open, but for the dictionary cache, which is bounded. A combiner that
//! fills mid-batch is flushed, and the batch is taken again from the scanner
//! ([`super::source::ParquetScan::lent`]) once the flush has gone: nothing is copied.
//! The scanner still owns the fused selection for the lent batch. A residual mask is kept
//! only when the batch filter ran. Resume re-reads those bits; groups die with a flush.

use std::mem::size_of;
use std::ops::Range;

use wcol_aggregate::agg::{Agg, FloatEntries, FloatRows, Input, IntEntries, IntRows, NO_GROUP};
use wcol_aggregate::combine::{CombineError, Combiner, CombinerConfig, Forwarded};
use wcol_aggregate::pack::{Fixed, Packing, CANONICAL};
use wcol_aggregate::schema::{key_len, put_key, KeyError, Part, Schema};
use wcol_aggregate::stream::{write_header, FrameKind, HEADER_BYTES};
use wcol_aggregate::{key_hash, Fold};

use crate::program::aggregates::{distinct_column, hashes_text_distinct, text_hash};
use crate::program::types::check_aggregates;
use wcol_data::catalog::CatalogColumn;
use wcol_data::{
    utf8_span, DictRef, DictionaryId, Entries, Entry, FloatValues, IntValues, WcolBatch, WcolColumn,
};

use super::program::Combine;
use super::timings::{since, tick};
use crate::tasks::reduce::{combiner_config, frame_bytes, schema, Unsupported};

/// Key parts a schema holds at most.
const MAX_PARTS: usize = 32;
/// Packed-id hash keys this many dictionary parts; more parts use dense slots or the
/// canonical path.
const MAX_PACKED_PARTS: usize = 4;
/// Bytes the dictionary-id cache may hold: dense slots or an open-addressed id-tuple table.
const DICT_CACHE_BYTES: usize = 256 << 10;
/// First capacity of the packed-id hash, grown until [`DICT_CACHE_BYTES`].
const HASH_START: usize = 256;
/// Bytes of string key parts a segment holds besides the longest key: a segment of long keys
/// has fewer rows.
const STRING_KEY_BYTES: usize = 64 * 1024;
/// No key: before a segment's first kept row.
const NO_KEY: u32 = u32::MAX;
/// A row's [`Keyed::refs`]: its group is in [`Keyed::groups`] already, its dictionary entry's.
const GIVEN: u32 = u32::MAX - 1;
/// A key's [`Keyed::key_entries`]: no dictionary entry made it.
const NO_ENTRY: u32 = u32::MAX;

/// Dictionary-native keying: canonical keys built versus dictionary-tuple cache hits.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct KeyingStats {
    /// Canonical keys written with `put_key`.
    pub keys_built: u64,
    /// Keys hashed and probed by [`Combiner::group_ids`].
    pub keys_hashed: u64,
    /// Rows that took a dictionary-tuple cache hit (same-segment key or live group).
    pub dict_hits: u64,
    /// Bytes the dictionary-id cache holds, peak across absorbed tasks.
    pub cache_bytes: u64,
    /// Kept rows keyed.
    pub rows: u64,
    /// Bytes written by `put_key` (canonical representation overhead).
    pub key_bytes_constructed: u64,
}

impl KeyingStats {
    pub fn absorb(&mut self, other: Self) {
        self.keys_built += other.keys_built;
        self.keys_hashed += other.keys_hashed;
        self.dict_hits += other.dict_hits;
        self.rows += other.rows;
        self.cache_bytes = self.cache_bytes.max(other.cache_bytes);
        self.key_bytes_constructed += other.key_bytes_constructed;
    }
}

/// What each row reads: its key parts' columns, then each aggregate's.
#[derive(Debug, PartialEq, Eq)]
struct Inputs {
    keys: Vec<u32>,
    /// The only key part is a text value keyed by its hash (`hashes_text_distinct`).
    hashed: bool,
    aggs: Vec<AggInput>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct AggInput {
    /// `None` for COUNT(*).
    column: Option<u32>,
    offset: i8,
}

/// Where each input is in the batch at hand.
#[derive(Debug, Default)]
struct Places {
    keys: Vec<usize>,
    aggs: Vec<Option<usize>>,
}

/// The batch's columns each input reads.
#[derive(Clone, Copy)]
struct Columns<'a, 'c> {
    batch: &'c [WcolColumn<'c>],
    places: &'a Places,
}

impl<'c> Columns<'_, 'c> {
    fn key(&self, k: usize) -> &'c WcolColumn<'c> {
        &self.batch[self.places.keys[k]]
    }

    fn agg(&self, a: usize) -> Option<&'c WcolColumn<'c>> {
        self.places.aggs[a].map(|at| &self.batch[at])
    }
}

/// A combine, open: its combiner, and the keyed segment of the lent batch.
pub(super) struct CombineOutput {
    combiner: Combiner,
    schema: Schema,
    inputs: Inputs,
    places: Places,
    /// Each aggregate, in the schema's order, and the constant its values add (`SUM(c + 3)`).
    aggs: Vec<(Agg, i8)>,
    keyed: Keyed,
    /// The lent batch's row to go on from once the flush has gone: the combiner filled
    /// mid-batch.
    resume: Option<usize>,
    /// Once the scan has ended, the next port to send its End frame, after the last flush.
    ending: Option<u32>,
    frame_bytes: usize,
    partitions: u32,
    /// Added to each local partition so several computations share one scan's ports.
    port_base: u32,
    /// Exclusive nanoseconds of combine steps. Lookup includes insertion.
    key_ns: u64,
    lookup_ns: u64,
    update_ns: u64,
    flush_ns: u64,
    resume_ns: u64,
}

/// A segment of the lent batch's rows, keyed: each distinct key once, and each row's key.
struct Keyed {
    /// The longest key a frame holds.
    longest: usize,
    /// The key's parts: none puts every row in one group.
    key_parts: usize,
    /// The batch's rows the filter kept: bit `r % 32` of word `r / 32`.
    kept: Box<[u32]>,
    /// The kept rows that start a run of one key, as `kept` lays its bits out, for keys that
    /// pack ([`packed::mark_runs`]).
    starts: Box<[u32]>,
    /// For keys that pack, each new key's row, its word of the field being written and its
    /// hash's fold, as they are written ([`packed::write_keys`]).
    heads: Box<[u32]>,
    words: Box<[u64]>,
    folds: Box<[Fold]>,
    /// The segment's keys, as the schema's tables store them: key `k` is
    /// `keys[key_offsets[k]..key_offsets[k + 1]]`, and its hash `hashes[k]`, made with it and
    /// carried with it from here on.
    key_offsets: Box<[u32]>,
    keys: Box<[u8]>,
    hashes: Box<[u64]>,
    n_keys: usize,
    /// Each key's dictionary entry, or [`NO_ENTRY`].
    key_entries: Box<[u32]>,
    /// Each kept row's key, or [`GIVEN`]; a dropped row's is not read.
    refs: Box<[u32]>,
    /// Each key's group: the first `given` keys have one.
    ids: Box<[u32]>,
    given: usize,
    /// Each row's group, for the combiner's update: [`NO_GROUP`] for a dropped row.
    groups: Box<[u32]>,
    /// Dictionary-id tuple cache: dense slots or a packed-id hash, when every key column is
    /// dictionary-encoded.
    cache: DictCache,
    /// Canonical keys built, cache hits, and group-table probes this output has done.
    stats: KeyingStats,
    /// The segment being keyed, counted from open.
    segment: u64,
    /// The first segment whose groups live: groups die with a flush, and with another
    /// dictionary.
    live_from: u64,
}

/// A dictionary entry's key in a segment, or its group from a segment.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
enum Slot {
    #[default]
    Empty,
    Key {
        segment: u64,
        key: u32,
    },
    Group {
        segment: u64,
        id: u32,
    },
}

/// Dictionary columns of a key, when every part is [`WcolColumn::DictId`].
struct DictKeys<'a> {
    n: usize,
    ids: [&'a [u32]; MAX_PARTS],
    nulls: [&'a [u8]; MAX_PARTS],
    values: [DictRef<'a>; MAX_PARTS],
}

/// A probe into [`DictCache`]: `slot` is [`Slot::Empty`] on a miss whose `at` may be filled.
#[derive(Clone, Copy)]
struct Probe {
    at: usize,
    tag: u128,
    slot: Slot,
}

/// Bounded map from dictionary-id tuples to a segment key or a live group.
struct DictCache {
    of: [DictionaryId; MAX_PARTS],
    n: usize,
    kind: DictKind,
}

enum DictKind {
    Off,
    Dense {
        cards: [u32; MAX_PARTS],
        slots: Vec<Slot>,
    },
    Hash {
        packed: Vec<u128>,
        slots: Vec<Slot>,
        mask: usize,
        occupied: usize,
    },
}

impl DictCache {
    fn new() -> Self {
        Self {
            of: [(0, 0, 0); MAX_PARTS],
            n: 0,
            kind: DictKind::Off,
        }
    }

    fn is_on(&self) -> bool {
        !matches!(self.kind, DictKind::Off)
    }

    fn bytes(&self) -> usize {
        match &self.kind {
            DictKind::Off => 0,
            DictKind::Dense { slots, .. } => slots.len() * size_of::<Slot>(),
            DictKind::Hash { packed, slots, .. } => {
                packed.len() * size_of::<u128>() + slots.len() * size_of::<Slot>()
            }
        }
    }

    fn bind(&mut self, dicts: &DictKeys<'_>, segment: u64, live_from: &mut u64) {
        let mut of = [(0, 0, 0); MAX_PARTS];
        let mut cards = [0u32; MAX_PARTS];
        for k in 0..dicts.n {
            of[k] = dicts.values[k].id();
            cards[k] = dicts.values[k].entry_count() as u32;
        }
        if self.n == dicts.n && self.of[..dicts.n] == of[..dicts.n] {
            return;
        }
        *live_from = segment + 1;
        self.of = of;
        self.n = dicts.n;
        self.kind = dict_kind(cards, dicts.n);
    }

    fn unbind(&mut self, segment: u64, live_from: &mut u64) {
        if self.n == 0 && matches!(self.kind, DictKind::Off) {
            return;
        }
        *live_from = segment + 1;
        self.n = 0;
        self.of = [(0, 0, 0); MAX_PARTS];
        self.kind = DictKind::Off;
    }

    /// The tag of `row`'s dictionary-id tuple, read from the ids alone, without touching the
    /// cache: equal tags are equal tuples, so a row whose tag repeats the last row's needs no
    /// [`Self::probe`].
    fn tag(&self, dicts: &DictKeys<'_>, row: usize) -> Option<u128> {
        let mut ids = [0u32; MAX_PARTS];
        for (k, id) in ids.iter_mut().enumerate().take(dicts.n) {
            if dicts.nulls[k][row] == 0 {
                return None;
            }
            *id = dicts.ids[k][row];
        }
        match &self.kind {
            DictKind::Off => None,
            DictKind::Dense { cards, .. } => dense_index(cards, self.n, &ids).map(|at| at as u128),
            DictKind::Hash { .. } => Some(pack_ids(&ids, self.n)),
        }
    }

    /// The cache's slot for the tuple tagged `tag` ([`Self::tag`]).
    fn probe(&self, tag: u128) -> Option<Probe> {
        match &self.kind {
            DictKind::Off => None,
            DictKind::Dense { slots, .. } => Some(Probe {
                at: tag as usize,
                tag,
                slot: slots[tag as usize],
            }),
            DictKind::Hash {
                packed,
                slots,
                mask,
                ..
            } => hash_probe(tag, packed, slots, *mask),
        }
    }

    /// Cache `slot` for the tuple `tag` at `at`, where [`Self::probe`] found it. A segment's
    /// keys keep their positions until [`Keyed::look_up`] stamps their groups, so the hash
    /// never moves within a segment: past half full it takes no more tuples, and
    /// [`Self::grow_between_segments`] makes room before the next.
    fn stamp(&mut self, at: usize, slot: Slot, tag: u128) -> Option<usize> {
        match &mut self.kind {
            DictKind::Off => None,
            DictKind::Dense { slots, .. } => {
                slots[at] = slot;
                Some(at)
            }
            DictKind::Hash {
                packed,
                slots,
                mask,
                occupied,
            } => {
                if matches!(slots[at], Slot::Empty) {
                    if *occupied + 1 > (*mask).div_ceil(2) {
                        return None;
                    }
                    *occupied += 1;
                }
                packed[at] = tag;
                slots[at] = slot;
                Some(at)
            }
        }
    }

    /// Grow a half-full hash, before a segment's first probe.
    fn grow_between_segments(&mut self) {
        if let DictKind::Hash { occupied, mask, .. } = &self.kind {
            if *occupied + 1 > (*mask).div_ceil(2) {
                self.grow_hash();
            }
        }
    }

    fn stamp_slot(&mut self, at: usize, slot: Slot) {
        match &mut self.kind {
            DictKind::Dense { slots, .. } | DictKind::Hash { slots, .. } => {
                if at < slots.len() {
                    slots[at] = slot;
                }
            }
            DictKind::Off => {}
        }
    }

    fn grow_hash(&mut self) {
        let next = match &self.kind {
            DictKind::Hash { mask, .. } => mask.saturating_add(1).saturating_mul(2),
            _ => return,
        };
        if next == 0 || hash_bytes(next) > DICT_CACHE_BYTES {
            return;
        }
        let DictKind::Hash {
            packed,
            slots,
            occupied,
            ..
        } = std::mem::replace(&mut self.kind, DictKind::Off)
        else {
            return;
        };
        let mut new_packed = vec![0u128; next];
        let mut new_slots = vec![Slot::Empty; next];
        let new_mask = next - 1;
        for (i, &slot) in slots.iter().enumerate() {
            if matches!(slot, Slot::Empty) {
                continue;
            }
            let found = hash_probe(packed[i], &new_packed, &new_slots, new_mask)
                .expect("a larger dictionary-id hash has an empty slot");
            new_packed[found.at] = packed[i];
            new_slots[found.at] = slot;
        }
        self.kind = DictKind::Hash {
            packed: new_packed,
            slots: new_slots,
            mask: new_mask,
            occupied,
        };
    }
}

fn dict_keys<'c>(n: usize, columns: Columns<'_, 'c>) -> Option<DictKeys<'c>> {
    if n == 0 || n > MAX_PARTS {
        return None;
    }
    let first = match *columns.key(0) {
        WcolColumn::DictId {
            ids,
            nulls,
            dictionary,
            ..
        } => (ids, nulls, dictionary),
        _ => return None,
    };
    let mut ids = [first.0; MAX_PARTS];
    let mut nulls = [first.1; MAX_PARTS];
    let mut values = [first.2; MAX_PARTS];
    for k in 1..n {
        match *columns.key(k) {
            WcolColumn::DictId {
                ids: next_ids,
                nulls: next_nulls,
                dictionary,
                ..
            } => {
                ids[k] = next_ids;
                nulls[k] = next_nulls;
                values[k] = dictionary;
            }
            _ => return None,
        }
    }
    Some(DictKeys {
        n,
        ids,
        nulls,
        values,
    })
}

/// Whether rows `a` and `b` hold one dictionary-id tuple: each part NULL in both, or the same
/// entry of its column's dictionary.
fn same_ids(keys: &DictKeys<'_>, a: usize, b: usize) -> bool {
    (0..keys.n).all(|k| {
        let (nulls, ids) = (keys.nulls[k], keys.ids[k]);
        match (nulls[a] != 0, nulls[b] != 0) {
            (true, true) => ids[a] == ids[b],
            (present_a, present_b) => present_a == present_b,
        }
    })
}

fn dict_kind(cards: [u32; MAX_PARTS], n: usize) -> DictKind {
    if n == 0 || cards[..n].contains(&0) {
        return DictKind::Off;
    }
    if let Some(len) = dense_len(&cards, n) {
        return DictKind::Dense {
            cards,
            slots: vec![Slot::Empty; len],
        };
    }
    if n > MAX_PACKED_PARTS {
        return DictKind::Off;
    }
    let cap = HASH_START.next_power_of_two().max(2);
    let cap = if hash_bytes(cap) > DICT_CACHE_BYTES {
        2
    } else {
        cap
    };
    DictKind::Hash {
        packed: vec![0; cap],
        slots: vec![Slot::Empty; cap],
        mask: cap - 1,
        occupied: 0,
    }
}

fn dense_len(cards: &[u32; MAX_PARTS], n: usize) -> Option<usize> {
    let mut product: u64 = 1;
    for &c in &cards[..n] {
        product = product.checked_mul(c as u64)?;
    }
    let bytes = product.checked_mul(size_of::<Slot>() as u64)?;
    (bytes <= DICT_CACHE_BYTES as u64).then_some(product as usize)
}

fn dense_index(cards: &[u32; MAX_PARTS], n: usize, ids: &[u32; MAX_PARTS]) -> Option<usize> {
    if ids[0] >= cards[0] {
        return None;
    }
    let mut idx = ids[0] as usize;
    for k in 1..n {
        if ids[k] >= cards[k] {
            return None;
        }
        idx = idx
            .checked_mul(cards[k] as usize)?
            .checked_add(ids[k] as usize)?;
    }
    Some(idx)
}

fn pack_ids(ids: &[u32; MAX_PARTS], n: usize) -> u128 {
    let mut packed = 0u128;
    for (i, &id) in ids.iter().enumerate().take(n.min(MAX_PACKED_PARTS)) {
        packed |= (id as u128) << (32 * i);
    }
    packed
}

fn hash_bytes(cap: usize) -> usize {
    cap.saturating_mul(size_of::<u128>() + size_of::<Slot>())
}

fn mix64(tag: u128) -> u64 {
    let mut x = (tag as u64).wrapping_add((tag >> 64) as u64);
    x = x.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    x ^ (x >> 32)
}

fn hash_probe(tag: u128, packed: &[u128], slots: &[Slot], mask: usize) -> Option<Probe> {
    if mask == 0 && slots.is_empty() {
        return None;
    }
    let mut i = mix64(tag) as usize & mask;
    for _ in 0..=mask {
        match slots[i] {
            Slot::Empty => {
                return Some(Probe {
                    at: i,
                    tag,
                    slot: Slot::Empty,
                });
            }
            slot if packed[i] == tag => {
                return Some(Probe { at: i, tag, slot });
            }
            _ => i = (i + 1) & mask,
        }
    }
    None
}

/// What a combine of `config` keying `batch_rows` a batch holds besides its combiner's table
/// ([`Combiner::bytes_for`]): a scan's floor counts both.
pub fn keying_bytes(config: &CombinerConfig, batch_rows: usize) -> usize {
    Keyed::bytes(config, batch_rows)
}

/// The combiner `combine` runs with, writing into slots of `slot_bytes`: what the planner
/// checks, and what the task opens.
pub fn config(
    combine: &Combine,
    catalog: &[CatalogColumn],
    slot_bytes: usize,
) -> Result<CombinerConfig, Unsupported> {
    let schema = schema(&combine.group_by, &combine.aggregates, catalog)?;
    let budget = usize::try_from(combine.table_bytes).unwrap_or(usize::MAX);
    combiner_config(
        schema,
        budget,
        combine.partitions,
        combine.route,
        frame_bytes(slot_bytes),
    )
}

/// The least slot `combine`'s frames need, as its combiner checks it: one group, its sketches
/// at their largest ([`frame::least_bytes`]).
pub fn least_frame_bytes(
    combine: &Combine,
    catalog: &[CatalogColumn],
) -> Result<usize, Unsupported> {
    let schema = schema(&combine.group_by, &combine.aggregates, catalog)?;
    Ok(wcol_aggregate::frame::least_bytes(&schema))
}

impl Inputs {
    /// The key parts are the schema's: the GROUP BY, then a COUNT(DISTINCT)'s column.
    fn of(combine: &Combine, catalog: &[CatalogColumn]) -> Result<Self, Unsupported> {
        check_aggregates(&combine.aggregates).map_err(Unsupported::Invalid)?;
        let distinct = distinct_column(&combine.aggregates).map_err(Unsupported::Invalid)?;
        Ok(Self {
            keys: combine.group_by.iter().copied().chain(distinct).collect(),
            hashed: hashes_text_distinct(&combine.group_by, &combine.aggregates, distinct, catalog),
            aggs: combine
                .aggregates
                .iter()
                .map(|agg| AggInput {
                    column: agg.column,
                    offset: agg.offset,
                })
                .collect(),
        })
    }
}

impl CombineOutput {
    pub(super) fn open(
        combine: &Combine,
        catalog: &[CatalogColumn],
        slot_bytes: usize,
        batch_rows: usize,
    ) -> Result<Self, Unsupported> {
        let config = config(combine, catalog, slot_bytes)?;
        let inputs = Inputs::of(combine, catalog)?;
        let schema = config.schema.clone();
        let keyed = Keyed::new(&schema, &config, batch_rows);
        if schema.aggs().len() != inputs.aggs.len() {
            return Err(Unsupported::Invalid(
                "the schema's aggregates are not the combine's".into(),
            ));
        }
        let offsets = inputs.aggs.iter().map(|agg| agg.offset);
        let aggs: Vec<(Agg, i8)> = schema.aggs().iter().copied().zip(offsets).collect();
        let places = Places {
            keys: Vec::with_capacity(inputs.keys.len()),
            aggs: Vec::with_capacity(inputs.aggs.len()),
        };
        Ok(Self {
            combiner: Combiner::new(config).map_err(Unsupported::Config)?,
            places,
            inputs,
            aggs,
            keyed,
            resume: None,
            ending: None,
            frame_bytes: frame_bytes(slot_bytes),
            partitions: combine.partitions,
            port_base: 0,
            schema,
            key_ns: 0,
            lookup_ns: 0,
            update_ns: 0,
            flush_ns: 0,
            resume_ns: 0,
        })
    }

    pub(super) fn ports(&self) -> u32 {
        self.partitions
    }

    pub(super) fn port_base(&self) -> u32 {
        self.port_base
    }

    pub(super) fn set_port_base(&mut self, base: u32) {
        self.port_base = base;
    }

    /// Exclusive nanoseconds of the combine: key, lookup, update, flush, resume.
    pub(super) fn timings(&self) -> super::timings::Timings {
        super::timings::Timings {
            key: self.key_ns,
            lookup: self.lookup_ns,
            update: self.update_ns,
            flush: self.flush_ns,
            resume: self.resume_ns,
            ..super::timings::Timings::default()
        }
    }

    pub(super) fn stats(&self) -> wcol_aggregate::CombineStats {
        self.combiner.stats()
    }

    pub(super) fn keying_stats(&self) -> KeyingStats {
        let mut stats = self.keyed.stats;
        stats.cache_bytes = stats.cache_bytes.max(self.keyed.cache.bytes() as u64);
        stats
    }

    /// The port whose frame is next: a flush's, then, once the scan has ended, each port's
    /// End frame. Ports are this computation's local partitions plus [`Self::port_base`].
    pub(super) fn pending_port(&self) -> Option<u32> {
        let ending = self.ending.filter(|&port| port < self.partitions);
        self.combiner
            .next_partition()
            .or(ending)
            .map(|port| self.port_base + port)
    }

    /// Whether the lent batch has rows left to take, once the flush has gone.
    pub(super) fn resuming(&self) -> bool {
        self.resume.is_some()
    }

    /// Take `batch`'s rows that `words` keep (all when `None`), `passed` of them. A full
    /// combiner starts a flush, and the rest waits for it: [`Self::resume`].
    pub(super) fn take_words(
        &mut self,
        batch: &WcolBatch<'_>,
        words: Option<&[u32]>,
        passed: u64,
    ) -> Result<(), String> {
        if self.resume.is_some() {
            return Err("a batch is taken while the last one waits to resume".into());
        }
        self.combiner.pass(passed);
        self.keyed.keep_words(words, batch.row_count);
        self.go(batch, 0, false)
    }

    /// Take the rest of the lent batch, `batch` again, once the flush has gone: from the row
    /// it stopped at, its selection kept.
    pub(super) fn resume(&mut self, batch: &WcolBatch<'_>) -> Result<(), String> {
        let row = self.resume.take().ok_or("no batch waits to resume")?;
        self.go(batch, row, true)
    }

    /// Key and take `batch`'s rows from `row`, a segment at a time.
    fn go(&mut self, batch: &WcolBatch<'_>, mut row: usize, resuming: bool) -> Result<(), String> {
        let Self {
            combiner,
            schema,
            inputs,
            places,
            aggs,
            keyed: segment,
            resume,
            key_ns,
            lookup_ns,
            update_ns,
            flush_ns,
            resume_ns,
            ..
        } = self;
        place(places, inputs, batch)?;
        let columns = Columns {
            batch: batch.columns,
            places,
        };
        let rows = batch.row_count;
        if combiner.forwarding() {
            return forward(
                combiner, schema, inputs, aggs, columns, segment, row, rows, resume, key_ns,
                lookup_ns,
            );
        }
        while row < rows {
            let started = tick();
            let end = segment.key(schema, inputs, columns, row..rows, combiner.finds_by_key())?;
            if resuming {
                *resume_ns += since(started);
            } else {
                *key_ns += since(started);
            }
            let started = tick();
            let looked_up = segment.look_up(combiner);
            *lookup_ns += since(started);
            let started = tick();
            let stopped = looked_up
                .map_err(Failed::Combiner)
                .and_then(|()| segment.update(combiner, aggs, columns, row..end));
            *update_ns += since(started);
            match stopped.map_err(|failed| failed.describe(inputs))? {
                Some(at) => {
                    if at == row && combiner.is_empty() {
                        return Err("an empty combiner takes no row".into());
                    }
                    *resume = Some(at);
                    segment.flushed();
                    let started = tick();
                    combiner.flush();
                    *flush_ns += since(started);
                    return Ok(());
                }
                None => row = end,
            }
        }
        Ok(())
    }

    /// Send what the combiner holds, then end every port's stream: the scan has ended.
    pub(super) fn end(&mut self) {
        let started = tick();
        self.combiner.flush();
        self.flush_ns += since(started);
        self.ending = Some(0);
    }

    /// Whether the next frame is read from the lent batch: forwarded rows wait for it.
    pub(super) fn needs_rows(&self) -> bool {
        self.combiner.needs_rows()
    }

    /// Write the next frame, for `port`, into `out`: whole, or not at all when `out` has less
    /// room than a frame may need, so frames go straight from the combiner into the slot.
    /// `batch` is the lent batch, which forwarded rows are read from.
    pub(super) fn write(
        &mut self,
        port: u32,
        out: &mut [u8],
        batch: Option<&WcolBatch<'_>>,
    ) -> Result<usize, String> {
        let local = port.checked_sub(self.port_base).ok_or_else(|| {
            format!(
                "port {port} is below this computation's base {}",
                self.port_base
            )
        })?;
        if self.combiner.next_partition().is_none() && self.ending == Some(local) {
            if out.len() < HEADER_BYTES {
                return Ok(0);
            }
            write_header(out, FrameKind::End, 0);
            self.ending = Some(local + 1);
            return Ok(HEADER_BYTES);
        }
        if out.len() < self.frame_bytes {
            return Ok(0);
        }
        let values;
        let forwarded;
        let rows = match batch.filter(|_| self.combiner.needs_rows()) {
            Some(batch) => {
                place(&mut self.places, &self.inputs, batch)?;
                let columns = Columns {
                    batch: batch.columns,
                    places: &self.places,
                };
                values = inputs(&self.aggs, columns, 0..batch.row_count)
                    .map_err(|e| e.describe(&self.inputs))?;
                forwarded = self.keyed.forwarded(&values);
                Some(&forwarded)
            }
            None => None,
        };
        match self.combiner.next_frame_into(out, rows) {
            Ok(Some((partition, len))) if partition == local => Ok(len),
            Ok(Some((partition, _))) => Err(format!(
                "the combiner's next frame is for port {}, not {port}",
                self.port_base + partition
            )),
            Ok(None) => Err(format!("no frame waits for port {port}")),
            Err(e) => Err(combine_error(e, &self.inputs)),
        }
    }
}

/// Key `batch`'s rows from `row` a segment at a time, and forward each segment's kept rows:
/// their frames are read from the batch, still lent, so the segment's keys stay until they
/// are taken. `resume` is where the next segment starts.
#[allow(clippy::too_many_arguments)]
fn forward(
    combiner: &mut Combiner,
    schema: &Schema,
    scan_inputs: &Inputs,
    aggs: &[(Agg, i8)],
    columns: Columns<'_, '_>,
    keyed: &mut Keyed,
    mut row: usize,
    rows: usize,
    resume: &mut Option<usize>,
    key_ns: &mut u64,
    lookup_ns: &mut u64,
) -> Result<(), String> {
    let values = inputs(aggs, columns, 0..rows).map_err(|e| e.describe(scan_inputs))?;
    while row < rows {
        let started = tick();
        let end = keyed.key(schema, scan_inputs, columns, row..rows, false)?;
        *key_ns += since(started);
        let started = tick();
        let stopped = combiner
            .forward(&keyed.forwarded(&values), keyed.kept_rows(row..end))
            .map_err(|e| combine_error(e, scan_inputs))?;
        *lookup_ns += since(started);
        row = stopped.map_or(end, |at| at as usize);
        if combiner.needs_rows() {
            *resume = (row < rows).then_some(row);
            return Ok(());
        }
    }
    Ok(())
}

/// Where each of `inputs` is in `batch`.
fn place(places: &mut Places, inputs: &Inputs, batch: &WcolBatch<'_>) -> Result<(), String> {
    let find = |id: u32| {
        batch
            .columns
            .iter()
            .position(|column| column.column() == id)
            .ok_or_else(|| format!("column {id} was not decoded"))
    };
    places.keys.clear();
    places.aggs.clear();
    for &id in &inputs.keys {
        places.keys.push(find(id)?);
    }
    for agg in &inputs.aggs {
        places.aggs.push(agg.column.map(find).transpose()?);
    }
    Ok(())
}

fn combine_error(error: CombineError, inputs: &Inputs) -> String {
    match error {
        CombineError::KeyTooLong => format!(
            "a group key of columns {:?} is longer than a frame holds",
            inputs.keys
        ),
        other => format!("the combiner failed: {other:?}"),
    }
}

impl Keyed {
    /// The longest key a frame holds, and the bytes a segment's keys take at most.
    fn key_room(schema: &Schema, config: &CombinerConfig, batch_rows: usize) -> (usize, usize) {
        let longest = schema.max_key_bytes_in(config.frame_bytes - HEADER_BYTES);
        let strings = match schema.string_parts() {
            0 => 0,
            _ => longest + STRING_KEY_BYTES,
        };
        (longest, batch_rows * schema.key_fixed() + strings)
    }

    /// The most [`Keyed::new`]'s keying holds: its batch's buffers, and its dictionary-id
    /// cache twice over, as a new one is made before the old goes (`bind`, `grow_hash`).
    fn bytes(config: &CombinerConfig, batch_rows: usize) -> usize {
        let (_, keys) = Self::key_room(&config.schema, config, batch_rows);
        // `kept` and `starts`, `key_offsets`, then `key_entries`, `refs`, `ids`, `groups` and
        // `heads`; `words`, `hashes` and `folds`.
        let words = 2 * batch_rows.div_ceil(32) + (batch_rows + 1) + 5 * batch_rows;
        words * size_of::<u32>() + 3 * batch_rows * size_of::<u64>() + keys + 2 * DICT_CACHE_BYTES
    }

    fn new(schema: &Schema, config: &CombinerConfig, batch_rows: usize) -> Self {
        let (longest, keys) = Self::key_room(schema, config, batch_rows);
        Self {
            longest,
            key_parts: schema.key_parts(),
            kept: vec![0; batch_rows.div_ceil(32)].into(),
            starts: vec![0; batch_rows.div_ceil(32)].into(),
            heads: vec![0; batch_rows].into(),
            words: vec![0; batch_rows].into(),
            folds: vec![Fold::START; batch_rows].into(),
            key_offsets: vec![0; batch_rows + 1].into(),
            keys: vec![0; keys].into(),
            hashes: vec![0; batch_rows].into(),
            n_keys: 0,
            key_entries: vec![NO_ENTRY; batch_rows].into(),
            refs: vec![NO_KEY; batch_rows].into(),
            ids: vec![NO_GROUP; batch_rows].into(),
            given: 0,
            groups: vec![NO_GROUP; batch_rows].into(),
            cache: DictCache::new(),
            stats: KeyingStats::default(),
            segment: 0,
            live_from: 1,
        }
    }

    fn keep_words(&mut self, words: Option<&[u32]>, rows: usize) {
        let dest = &mut self.kept[..rows.div_ceil(32)];
        match words {
            Some(kept) => dest.copy_from_slice(&kept[..dest.len()]),
            None => dest.fill(u32::MAX),
        }
    }

    /// The segment's keys, and `inputs`, to forward.
    fn forwarded<'a>(&'a self, inputs: &'a [(Input<'a>, i8)]) -> Forwarded<'a> {
        Forwarded {
            key_offsets: &self.key_offsets[..=self.n_keys],
            keys: &self.keys,
            hashes: &self.hashes[..self.n_keys],
            refs: &self.refs,
            inputs,
        }
    }

    /// The kept rows of `rows`, in order.
    fn kept_rows(&self, rows: Range<usize>) -> impl Iterator<Item = u32> + Clone + '_ {
        let mut at = KeptRows::new(&self.kept, rows);
        core::iter::from_fn(move || at.next(&self.kept).map(|row| row as u32))
    }

    /// The combiner flushed: the groups it gave are gone.
    fn flushed(&mut self) {
        self.live_from = self.segment + 1;
    }

    /// Key `rows` as a new segment, until its key bytes are full: a dropped row takes no group,
    /// and each kept row takes the kept row's before it when their keys are equal. When the
    /// combiner finds groups by key (`hashing`) and every key column is dictionary-encoded,
    /// such a row otherwise takes its id-tuple's group if it has one, else its tuple's key in
    /// the segment, without writing a key. Any other row takes a new key, packed or canonical
    /// as the schema's tables store it. Returns the row after the segment's last.
    fn key(
        &mut self,
        schema: &Schema,
        inputs: &Inputs,
        columns: Columns<'_, '_>,
        rows: Range<usize>,
        hashing: bool,
    ) -> Result<usize, String> {
        let n_parts = inputs.keys.len();
        let dicts = dict_keys(n_parts, columns);
        match &dicts {
            Some(keys) => self.cache.bind(keys, self.segment, &mut self.live_from),
            None => self.cache.unbind(self.segment, &mut self.live_from),
        }
        self.cache.grow_between_segments();
        self.stats.cache_bytes = self.stats.cache_bytes.max(self.cache.bytes() as u64);
        self.segment += 1;
        (self.n_keys, self.given, self.key_offsets[0]) = (0, 0, 0);
        if self.key_parts == 0 {
            // The one key, the empty one, if any row is kept.
            if KeptRows::new(&self.kept, rows.clone())
                .next(&self.kept)
                .is_some()
            {
                let len = put_key(schema, &[], &mut self.keys)
                    .map_err(|e| format!("a key the combiner cannot hold: {e:?}"))?;
                (self.n_keys, self.key_offsets[1]) = (1, len as u32);
                self.hashes[0] = key_hash(schema, schema.packing(), &self.keys[..len]);
                self.stats.keys_built += 1;
                self.stats.key_bytes_constructed += len as u64;
            }
            return Ok(rows.end);
        }
        match schema.packing() {
            Packing::Fixed(fixed) => self.key_packed(
                schema,
                fixed,
                inputs,
                columns,
                rows,
                dicts.as_ref(),
                hashing,
            ),
            Packing::Canonical => self.key_canonical(schema, inputs, columns, rows, dicts, hashing),
        }
    }

    /// Key `rows` of a schema whose keys pack, as [`Keyed::key_canonical`] keys them but for
    /// how: a kept row that starts no run takes the key before it ([`packed::mark_runs`]); one
    /// that does takes its dictionary tuple's group or key when the cache has them, else a new
    /// key; then the new keys are written packed, and hashed, a key part at a time
    /// ([`packed::write_keys`]). They always fit: a segment is the rest of the batch.
    #[allow(clippy::too_many_arguments)]
    fn key_packed(
        &mut self,
        schema: &Schema,
        fixed: &Fixed,
        inputs: &Inputs,
        columns: Columns<'_, '_>,
        rows: Range<usize>,
        dicts: Option<&DictKeys<'_>>,
        hashing: bool,
    ) -> Result<usize, String> {
        let probing = hashing && self.cache.is_on();
        packed::mark_runs(
            &mut self.starts,
            &self.kept,
            rows.clone(),
            columns,
            inputs.keys.len(),
        );
        self.groups[rows.clone()].fill(NO_GROUP);
        let (mut last_ref, mut last_group) = (NO_KEY, NO_GROUP);
        let mut kept = KeptRows::new(&self.kept, rows.clone());
        while let Some(row) = kept.next(&self.kept) {
            self.stats.rows += 1;
            if self.starts[row >> 5] >> (row & 31) & 1 == 0 {
                (self.refs[row], self.groups[row]) = (last_ref, last_group);
                continue;
            }
            let mut cache_at = None;
            if let Some(probe) = dicts
                .filter(|_| probing)
                .and_then(|keys| self.cache.tag(keys, row))
                .and_then(|tag| self.cache.probe(tag))
            {
                match probe.slot {
                    Slot::Group { segment, id } if segment >= self.live_from => {
                        self.stats.dict_hits += 1;
                        (self.refs[row], self.groups[row]) = (GIVEN, id);
                        (last_ref, last_group) = (GIVEN, id);
                        continue;
                    }
                    Slot::Key { segment, key } if segment == self.segment => {
                        self.stats.dict_hits += 1;
                        (self.refs[row], last_ref) = (key, key);
                        continue;
                    }
                    _ => cache_at = Some((probe.at, probe.tag)),
                }
            }
            let k = self.n_keys as u32;
            self.heads[self.n_keys] = row as u32;
            self.key_entries[self.n_keys] = self.stamp_key(k, cache_at);
            self.n_keys += 1;
            (self.refs[row], last_ref) = (k, k);
        }
        let (n, len) = (self.n_keys, fixed.key_len());
        let scratch = packed::Scratch {
            heads: &self.heads[..n],
            words: &mut self.words[..n],
            folds: &mut self.folds[..n],
        };
        let keys = &mut self.keys[..n * len];
        packed::write_keys(
            schema,
            fixed,
            columns,
            inputs.hashed,
            scratch,
            keys,
            &mut self.hashes[..n],
        )
        .map_err(|fault| match fault {
            packed::Fault::Unproven => format!(
                "a key of columns {:?} breaks what the plan proved of it: a value wider \
                     than proven, or NULL",
                inputs.keys
            ),
            packed::Fault::Type(p) => {
                format!("a key the combiner cannot hold: {:?}", KeyError::Type(p))
            }
        })?;
        for (k, offset) in self.key_offsets[..=n].iter_mut().enumerate() {
            // Within the segment's key bytes.
            *offset = (k * len) as u32;
        }
        self.stats.keys_built += n as u64;
        self.stats.key_bytes_constructed += (n * len) as u64;
        Ok(rows.end)
    }

    /// Key `rows` of a schema whose keys are canonical, a row at a time ([`Keyed::key`]).
    fn key_canonical(
        &mut self,
        schema: &Schema,
        inputs: &Inputs,
        columns: Columns<'_, '_>,
        rows: Range<usize>,
        dicts: Option<DictKeys<'_>>,
        hashing: bool,
    ) -> Result<usize, String> {
        let n_parts = inputs.keys.len();
        let (mut values, mut last) = ([Value::Null; MAX_PARTS], [Value::Null; MAX_PARTS]);
        let mut parts = [Part::Null; MAX_PARTS];
        let (mut last_ref, mut last_group) = (NO_KEY, NO_GROUP);
        let mut last_row = None;
        let probing = hashing && self.cache.is_on();
        self.groups[rows.clone()].fill(NO_GROUP);
        let mut kept = KeptRows::new(&self.kept, rows.clone());
        while let Some(row) = kept.next(&self.kept) {
            self.stats.rows += 1;
            // A run of one key, common in sorted files, takes the run's key unprobed: dictionary
            // ids as they are, which index the batch's dictionaries alike, and other values
            // once read. Equal values make equal keys: `put_key` writes -0.0 as 0.0, and a hash
            // of equal text is equal. A NaN equals nothing, so it starts a key, which the
            // combiner groups; a NaN's dictionary entry is one value, so it does not.
            let same = match &dicts {
                Some(keys) => last_row.is_some_and(|last| same_ids(keys, last, row)),
                None => {
                    for (k, v) in values[..n_parts].iter_mut().enumerate() {
                        *v = value(columns.key(k), row);
                    }
                    last_row.is_some() && values[..n_parts] == last[..n_parts]
                }
            };
            if same {
                (self.refs[row], self.groups[row]) = (last_ref, last_group);
                continue;
            }
            last_row = Some(row);
            // A dictionary tuple's group or key, while the combiner finds groups by key: hash
            // aggregation that pays for itself only then.
            let mut cache_at = None;
            if let Some(probe) = dicts
                .as_ref()
                .filter(|_| probing)
                .and_then(|keys| self.cache.tag(keys, row))
                .and_then(|tag| self.cache.probe(tag))
            {
                match probe.slot {
                    Slot::Group { segment, id } if segment >= self.live_from => {
                        self.stats.dict_hits += 1;
                        (self.refs[row], self.groups[row]) = (GIVEN, id);
                        (last_ref, last_group) = (GIVEN, id);
                        continue;
                    }
                    Slot::Key { segment, key } if segment == self.segment => {
                        self.stats.dict_hits += 1;
                        (self.refs[row], last_ref) = (key, key);
                        continue;
                    }
                    _ => cache_at = Some((probe.at, probe.tag)),
                }
            }
            match dicts {
                Some(_) => {
                    for (k, v) in values[..n_parts].iter_mut().enumerate() {
                        *v = value(columns.key(k), row);
                    }
                }
                None => last[..n_parts].copy_from_slice(&values[..n_parts]),
            }
            for (part_of, &v) in parts[..n_parts].iter_mut().zip(&values[..n_parts]) {
                *part_of = part(v, inputs.hashed);
            }
            match self.write_new_key(schema, &parts[..n_parts], cache_at)? {
                Some(k) => (self.refs[row], last_ref) = (k, k),
                None => return Ok(row),
            }
        }
        Ok(rows.end)
    }

    /// Write one canonical key into the segment. `None` if the key bytes are full.
    fn write_new_key(
        &mut self,
        schema: &Schema,
        parts: &[Part<'_>],
        cache_at: Option<(usize, u128)>,
    ) -> Result<Option<u32>, String> {
        let need = key_len(schema, parts);
        if need > self.longest {
            return Err(format!(
                "a group key of {need} bytes, longer than a frame holds"
            ));
        }
        let at = self.key_offsets[self.n_keys] as usize;
        let room = &mut self.keys[at..];
        if need > room.len() {
            return Ok(None);
        }
        let len = put_key(schema, parts, room)
            .map_err(|e| format!("a key the combiner cannot hold: {e:?}"))?;
        self.stats.key_bytes_constructed += len as u64;
        let k = self.n_keys as u32;
        self.hashes[self.n_keys] = key_hash(schema, &CANONICAL, &self.keys[at..at + len]);
        self.n_keys += 1;
        self.key_offsets[self.n_keys] = (at + len) as u32;
        self.stats.keys_built += 1;
        self.key_entries[k as usize] = self.stamp_key(k, cache_at);
        Ok(Some(k))
    }

    /// Point the dictionary cache's entry `cache_at`, a miss, at the segment's new key `k`:
    /// the key's entry, or [`NO_ENTRY`] when none takes it.
    fn stamp_key(&mut self, k: u32, cache_at: Option<(usize, u128)>) -> u32 {
        match cache_at {
            Some((entry, tag)) => self
                .cache
                .stamp(
                    entry,
                    Slot::Key {
                        segment: self.segment,
                        key: k,
                    },
                    tag,
                )
                .map(|at| at as u32)
                .unwrap_or(NO_ENTRY),
            None => NO_ENTRY,
        }
    }

    /// Give the segment's keys their groups, as many as the combiner holds, and a dictionary
    /// tuple's key's group to its cache slot.
    fn look_up(&mut self, combiner: &mut Combiner) -> Result<(), CombineError> {
        let n = self.n_keys;
        self.stats.keys_hashed += n as u64;
        self.given = combiner.group_ids(
            &self.key_offsets[..=n],
            &self.keys,
            &self.hashes[..n],
            &mut self.ids[..n],
        )?;
        for (&entry, &id) in self.key_entries[..self.given]
            .iter()
            .zip(&self.ids[..self.given])
        {
            if entry != NO_ENTRY {
                self.cache.stamp_slot(
                    entry as usize,
                    Slot::Group {
                        segment: self.segment,
                        id,
                    },
                );
            }
        }
        Ok(())
    }

    /// Update the groups of `rows`, keyed in this segment, with their values. Returns the row
    /// the combiner filled at, if it did: the rows before it are taken, and the rest are not.
    fn update(
        &mut self,
        combiner: &mut Combiner,
        aggs: &[(Agg, i8)],
        columns: Columns<'_, '_>,
        rows: Range<usize>,
    ) -> Result<Option<usize>, Failed> {
        let stop = self.groups_of(rows.clone());
        let taken = match stop > rows.start {
            true => {
                let values = inputs(aggs, columns, rows.start..stop)?;
                combiner.update(&self.groups[rows.start..stop], &values)?
            }
            false => 0,
        };
        let at = rows.start + taken;
        Ok((at < rows.end).then_some(at))
    }

    /// Each of `rows`' kept rows' group, until one whose key has none: the table was full.
    /// Returns the row after the last with one.
    fn groups_of(&mut self, rows: Range<usize>) -> usize {
        if self.key_parts == 0 {
            return self.one_group(rows);
        }
        let mut kept = KeptRows::new(&self.kept, rows.clone());
        while let Some(row) = kept.next(&self.kept) {
            match self.refs[row] {
                GIVEN => {}
                key if (key as usize) < self.given => self.groups[row] = self.ids[key as usize],
                _ => return row,
            }
        }
        rows.end
    }

    /// With no key, each of `rows`' group from the selection: the one group, or [`NO_GROUP`]
    /// for a dropped row. Returns the first kept row if the combiner had no room for the
    /// group, the rows before it dropped, else the row after `rows`.
    fn one_group(&mut self, rows: Range<usize>) -> usize {
        let stop = match self.n_keys > self.given {
            true => KeptRows::new(&self.kept, rows.clone())
                .next(&self.kept)
                .unwrap_or(rows.end),
            false => rows.end,
        };
        let id = match self.given {
            0 => NO_GROUP,
            _ => self.ids[0],
        };
        let kept = &self.kept;
        for (row, group) in (rows.start..stop).zip(&mut self.groups[rows.start..stop]) {
            *group = match kept[row >> 5] >> (row & 31) & 1 {
                0 => NO_GROUP,
                _ => id,
            };
        }
        stop
    }
}

/// The kept rows of a range, in order, by their selection bits: a pass over them costs what
/// the kept rows do, not every row. Each word is read when reached, so the bits need not stay
/// borrowed between rows.
#[derive(Clone)]
struct KeptRows {
    word: usize,
    bits: u32,
    end: usize,
}

impl KeptRows {
    fn new(kept: &[u32], rows: Range<usize>) -> Self {
        let word = rows.start >> 5;
        let bits = match rows.is_empty() {
            true => 0,
            false => kept[word] & (u32::MAX << (rows.start & 31)),
        };
        Self {
            word,
            bits,
            end: rows.end,
        }
    }

    fn next(&mut self, kept: &[u32]) -> Option<usize> {
        while self.bits == 0 {
            self.word += 1;
            if self.word << 5 >= self.end {
                return None;
            }
            self.bits = kept[self.word];
        }
        let row = (self.word << 5) + self.bits.trailing_zeros() as usize;
        self.bits &= self.bits - 1;
        (row < self.end).then_some(row)
    }
}

/// Why taking rows stopped: the combiner failed, or a column is not one its aggregate reads.
#[derive(Debug, PartialEq)]
enum Failed {
    Combiner(CombineError),
    Input(String),
}

impl From<CombineError> for Failed {
    fn from(error: CombineError) -> Self {
        Failed::Combiner(error)
    }
}

impl Failed {
    fn describe(self, inputs: &Inputs) -> String {
        match self {
            Failed::Combiner(error) => combine_error(error, inputs),
            Failed::Input(why) => why,
        }
    }
}

/// Each aggregate's input from `rows` of `columns`, with its offset, in the schema's order.
fn inputs<'c>(
    aggs: &[(Agg, i8)],
    columns: Columns<'_, 'c>,
    rows: Range<usize>,
) -> Result<Vec<(Input<'c>, i8)>, Failed> {
    aggs.iter()
        .enumerate()
        .map(|(a, &(agg, offset))| {
            let input = input(agg, columns.agg(a), rows.clone()).map_err(Failed::Input)?;
            Ok((input, offset))
        })
        .collect()
}

/// `agg`'s input from `rows` of `column` (none for COUNT(*)): COUNT reads only whether each
/// value is present; the others read numbers, a dictionary's gathered from its entries.
fn input<'c>(
    agg: Agg,
    column: Option<&WcolColumn<'c>>,
    rows: Range<usize>,
) -> Result<Input<'c>, String> {
    let Some(column) = column else {
        return Ok(Input::Rows);
    };
    let text = || {
        Err(format!(
            "a {agg:?} of column {} reads text",
            column.column()
        ))
    };
    Ok(match *column {
        WcolColumn::I64 { nulls, .. }
        | WcolColumn::F64 { nulls, .. }
        | WcolColumn::DictId { nulls, .. }
        | WcolColumn::Utf8 { nulls, .. }
            if agg == Agg::Count =>
        {
            Input::Present(&nulls[rows])
        }
        WcolColumn::I64 { values, nulls, .. } => Input::Int {
            values: match values.slice(rows.clone()) {
                IntValues::I64(v) => IntRows::I64(v),
                IntValues::I32(v) => IntRows::I32(v),
                IntValues::Bools(v) => IntRows::Bools(v),
            },
            present: &nulls[rows],
        },
        WcolColumn::F64 { values, nulls, .. } => Input::Float {
            values: match values.slice(rows.clone()) {
                FloatValues::F64(v) => FloatRows::F64(v),
                FloatValues::F32(v) => FloatRows::F32(v),
            },
            present: &nulls[rows],
        },
        WcolColumn::DictId {
            ids,
            nulls,
            dictionary,
            ..
        } => {
            let (ids, present) = (&ids[rows.clone()], &nulls[rows]);
            match dictionary.as_entries() {
                Entries::Bools(e) => Input::IntDict {
                    ids,
                    entries: IntEntries::Bools(e),
                    present,
                },
                Entries::Int32(e) => Input::IntDict {
                    ids,
                    entries: IntEntries::Int32(e),
                    present,
                },
                Entries::Int64(e) => Input::IntDict {
                    ids,
                    entries: IntEntries::Int64(e),
                    present,
                },
                Entries::Float(e) => Input::FloatDict {
                    ids,
                    entries: FloatEntries::Float(e),
                    present,
                },
                Entries::Double(e) => Input::FloatDict {
                    ids,
                    entries: FloatEntries::Double(e),
                    present,
                },
                Entries::Bytes(..) => return text(),
            }
        }
        WcolColumn::Utf8 { .. } => return text(),
    })
}

/// One row's value of a column: integers as `i64`, floats as `f64`, byte arrays as slices.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Value<'a> {
    Null,
    Int(i64),
    Float(f64),
    Bytes(&'a [u8]),
}

fn value<'a>(column: &WcolColumn<'a>, row: usize) -> Value<'a> {
    match *column {
        WcolColumn::I64 { nulls, .. }
        | WcolColumn::F64 { nulls, .. }
        | WcolColumn::DictId { nulls, .. }
        | WcolColumn::Utf8 { nulls, .. }
            if nulls[row] == 0 =>
        {
            Value::Null
        }
        WcolColumn::I64 { values, .. } => Value::Int(values.get(row)),
        WcolColumn::F64 { values, .. } => Value::Float(values.get(row)),
        WcolColumn::Utf8 {
            offsets,
            lengths,
            bytes,
            ..
        } => Value::Bytes(utf8_span(offsets, lengths, bytes, row)),
        WcolColumn::DictId {
            ids, dictionary, ..
        } => match dictionary.as_entries().get(ids[row] as usize) {
            Some(Entry::Int(v)) => Value::Int(v),
            Some(Entry::Float(v)) => Value::Float(v),
            Some(Entry::Bytes(v)) => Value::Bytes(v),
            None => panic!("dictionary id {} out of range", ids[row]),
        },
    }
}

/// A key part of `value`: a text value keyed by its hash when `hashed`.
fn part(value: Value<'_>, hashed: bool) -> Part<'_> {
    match value {
        Value::Null => Part::Null,
        Value::Int(v) => Part::Int(v),
        Value::Float(v) => Part::Float(v),
        Value::Bytes(b) if hashed => Part::Int(text_hash(b)),
        Value::Bytes(b) => Part::Bytes(b),
    }
}

/// The bytes `put_key` writes for `parts`.
mod packed;
#[cfg(test)]
pub(crate) mod testing;
#[cfg(test)]
mod tests;
