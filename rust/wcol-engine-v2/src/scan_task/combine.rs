//! The scan task's `Combine` output (`docs/scan-task.md`, step 4): each selected row of a lent
//! batch updates its group's states in v2's combiner, whose frames go to the reducers, one port
//! per partition.
//!
//! The batch's rows are keyed a segment at a time ([`Keyed`]): each distinct key is written
//! once, and each kept row points at its key. A row whose key equals the kept row's before it
//! points at the same key, and with one dictionary column as the key, a row points at its
//! entry's key, so only new keys are written. The combiner gives each key its group
//! ([`Combiner::group_ids`]), then updates the rows' groups from their values, an aggregate at
//! a time ([`Combiner::update`]), by the engine's rules for a row: COUNT(*) counts a row; every other aggregate skips a NULL input; COUNT and COUNT(DISTINCT) count a present
//! value, the distinct value being the key's last part; SUM, AVG, MIN and MAX take the value
//! plus the aggregate's offset (`SUM(c + 3)`); approx distinct sketches a number, a float by
//! its order key.
//!
//! With no key, every kept row is in the one group, of the empty key: no row is keyed, and
//! the rows take their group from the selection in one pass.
//!
//! When every grouping column is dictionary-encoded, a tuple of dictionary ids maps to its
//! group: a dense slot if the cardinality product fits a fixed budget, otherwise a hash of the
//! packed ids. Only a tuple not seen since the last flush or dictionary change is decoded into
//! a canonical key. Equal logical values still share a group, because a miss still goes through
//! `put_key` and [`Combiner::group_ids`]. Mixed or PLAIN keys keep the canonical path.
//!
//! Memory is fixed at open, but for the dictionary cache, which is bounded. A combiner that
//! fills mid-batch is flushed, and the batch is taken again from the scanner
//! ([`super::source::ParquetScanV2::lent`]) once the flush has gone: nothing is copied.
//! The scanner still owns the fused selection for the lent batch. A residual mask is kept
//! only when the batch filter ran. Resume re-reads those bits; groups die with a flush.

use std::mem::size_of;
use std::ops::Range;
use std::sync::Arc;

use wcol_reducer_v2::agg::{Agg, Input, NO_GROUP};
use wcol_reducer_v2::combine::{
    CombineError, CombineMode, Combiner, CombinerConfig, Forwarded, Route,
};
use wcol_reducer_v2::schema::{put_key, Part, Schema};
use wcol_reducer_v2::stream::{write_header, FrameKind, HEADER_BYTES, MAX_FRAME};

use wcol_engine::for_v2::ir::CatalogColumn;
use wcol_engine::for_v2::program::to_ir;
use wcol_engine::for_v2::query::{distinct_column, hashes_text_distinct, text_hash, SelectionMask};
use wcol_engine::for_v2::stream::{
    utf8_span, DictEntries, DictionaryValues, WcolBatch, WcolColumn,
};

use super::program::Combine;
use super::timings::{since, tick};
use crate::reducer_v2::{combiner_config, schema, Unsupported};

mod int_plan;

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
    /// Keys hashed by [`Combiner::group_ids`].
    pub keys_hashed: u64,
    /// Rows that took a dictionary-tuple cache hit (same-segment key or live group).
    pub dict_hits: u64,
    /// Group-table probes: the keys passed to [`Combiner::group_ids`].
    pub group_probes: u64,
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
        self.group_probes += other.group_probes;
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
    /// Keyless integer aggregates compiled onto shared [`int_plan::FoldPlan`] statistics.
    fold: Option<int_plan::FoldPlan>,
    /// One schema-shaped partial, filled by the fold then merged once per batch.
    fold_row: Box<[u64]>,
}

/// A segment of the lent batch's rows, keyed: each distinct key once, and each row's key.
struct Keyed {
    /// The longest key a frame holds.
    longest: usize,
    /// The key's parts: none puts every row in one group.
    key_parts: usize,
    /// The batch's rows the filter kept: bit `r % 32` of word `r / 32`.
    kept: Box<[u32]>,
    /// The segment's keys: key `k` is `keys[key_offsets[k]..key_offsets[k + 1]]`.
    key_offsets: Box<[u32]>,
    keys: Box<[u8]>,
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

/// A dictionary's identity: its row group, its column, and its entries' address. Each row
/// group's dictionary is a new `Arc`, as the engine's kernels expect.
type Dictionary = (u32, u32, usize);

fn dictionary_of(values: &DictionaryValues) -> Dictionary {
    let entries = match &values.entries {
        DictEntries::Int(entries) => Arc::as_ptr(entries).cast::<u8>(),
        DictEntries::Float(entries) => Arc::as_ptr(entries).cast(),
        DictEntries::Bytes { bytes, .. } => Arc::as_ptr(bytes).cast(),
    };
    (values.scope, values.column, entries as usize)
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
    values: [&'a DictionaryValues; MAX_PARTS],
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
    of: [Dictionary; MAX_PARTS],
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
            of[k] = dictionary_of(dicts.values[k]);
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

    fn probe(&self, dicts: &DictKeys<'_>, row: usize) -> Option<Probe> {
        let mut ids = [0u32; MAX_PARTS];
        for k in 0..dicts.n {
            if dicts.nulls[k][row] == 0 {
                return None;
            }
            ids[k] = dicts.ids[k][row];
        }
        match &self.kind {
            DictKind::Off => None,
            DictKind::Dense { cards, slots } => {
                let at = dense_index(cards, self.n, &ids)?;
                Some(Probe {
                    at,
                    tag: at as u128,
                    slot: slots[at],
                })
            }
            DictKind::Hash {
                packed,
                slots,
                mask,
                ..
            } => {
                let tag = pack_ids(&ids, self.n);
                hash_probe(tag, packed, slots, *mask)
            }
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
                    if *occupied + 1 > (*mask + 1) / 2 {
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
            if *occupied + 1 > (*mask + 1) / 2 {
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

fn dict_kind(cards: [u32; MAX_PARTS], n: usize) -> DictKind {
    if n == 0 || cards[..n].iter().any(|&c| c == 0) {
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
    for i in 0..n.min(MAX_PACKED_PARTS) {
        packed |= (ids[i] as u128) << (32 * i);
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

/// A group's reducer: by its group's key when there is a GROUP BY, so every reducer holds
/// whole groups (a pair goes with its group); by the whole key otherwise, so a COUNT(DISTINCT)
/// alone spreads its values over the reducers.
fn route(group_by: &[u32]) -> Route {
    match group_by.is_empty() {
        true => Route::Key,
        false => Route::Group,
    }
}

/// The frames a slot of `slot_bytes` takes whole.
fn frame_bytes(slot_bytes: usize) -> usize {
    slot_bytes.min(MAX_FRAME)
}

/// Default is Adaptive: local combining until a flush shows it does not shrink the
/// partials. `WCOL_COMBINE_MODE=local` or `forward` forces one strategy for benches.
fn combine_mode() -> CombineMode {
    match std::env::var("WCOL_COMBINE_MODE").ok().as_deref() {
        Some("forward") => CombineMode::PartitionForward,
        Some("local") => CombineMode::LocalAggregate,
        _ => CombineMode::Adaptive,
    }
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
        route(&combine.group_by),
        frame_bytes(slot_bytes),
    )
}

impl Inputs {
    /// The key parts are the schema's: the GROUP BY, then a COUNT(DISTINCT)'s column.
    fn of(combine: &Combine, catalog: &[CatalogColumn]) -> Result<Self, Unsupported> {
        let ir = to_ir::aggregates(&combine.aggregates).map_err(Unsupported::Invalid)?;
        let distinct = distinct_column(&ir).map_err(Unsupported::Invalid)?;
        Ok(Self {
            keys: combine.group_by.iter().copied().chain(distinct).collect(),
            hashed: hashes_text_distinct(&combine.group_by, &ir, distinct, catalog),
            aggs: ir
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
        let mut config = config(combine, catalog, slot_bytes)?;
        config.mode = combine_mode();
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
        let fold = int_plan::compile(schema.key_parts(), &aggs, &inputs.aggs);
        let fold_row = match fold.is_some() {
            true => vec![0u64; schema.row_words()].into_boxed_slice(),
            false => Box::from([]),
        };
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
            fold,
            fold_row,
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

    pub(super) fn stats(&self) -> wcol_reducer_v2::CombineStats {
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

    /// Take `batch`'s rows that `selection` keeps. A full combiner starts a flush, and the
    /// rest waits for it: [`Self::resume`].
    pub(super) fn take(
        &mut self,
        batch: &WcolBatch<'_>,
        selection: Option<&SelectionMask>,
    ) -> Result<(), String> {
        self.take_words(
            batch,
            selection.and_then(SelectionMask::words),
            selection.map_or(batch.row_count as u64, SelectionMask::selected_count),
        )
    }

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
            fold,
            fold_row,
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
            let end = segment.key(schema, inputs, columns, row..rows)?;
            if resuming {
                *resume_ns += since(started);
            } else {
                *key_ns += since(started);
            }
            let started = tick();
            let looked_up = segment.look_up(combiner);
            *lookup_ns += since(started);
            let started = tick();
            let stopped = looked_up.map_err(Failed::Combiner).and_then(|()| {
                segment.update(
                    combiner,
                    aggs,
                    &inputs.aggs,
                    columns,
                    row..end,
                    fold.as_ref(),
                    fold_row,
                )
            });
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
        let end = keyed.key(schema, scan_inputs, columns, row..rows)?;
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
    fn new(schema: &Schema, config: &CombinerConfig, batch_rows: usize) -> Self {
        let longest = schema.max_key_bytes_in(config.frame_bytes - HEADER_BYTES);
        let strings = match schema.string_parts() {
            0 => 0,
            _ => longest + STRING_KEY_BYTES,
        };
        Self {
            longest,
            key_parts: schema.key_parts(),
            kept: vec![0; batch_rows.div_ceil(32)].into(),
            key_offsets: vec![0; batch_rows + 1].into(),
            keys: vec![0; batch_rows * schema.key_fixed() + strings].into(),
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

    #[cfg(test)]
    fn keep(&mut self, selection: Option<&SelectionMask>, rows: usize) {
        self.keep_words(selection.and_then(SelectionMask::words), rows);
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
    /// and each kept row takes the kept row's before it when their values are equal. When every
    /// key column is dictionary-encoded, a row takes its id-tuple's group if it has one, else
    /// its tuple's key in the segment, without decoding a canonical key. Any other row takes a
    /// new key. Returns the row after the segment's last.
    fn key(
        &mut self,
        schema: &Schema,
        inputs: &Inputs,
        columns: Columns<'_, '_>,
        rows: Range<usize>,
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
                    .map_err(|e| format!("a key v2 cannot hold: {e:?}"))?;
                (self.n_keys, self.key_offsets[1]) = (1, len as u32);
                self.stats.keys_built += 1;
                self.stats.key_bytes_constructed += len as u64;
            }
            return Ok(rows.end);
        }
        let (mut values, mut last) = ([Value::Null; MAX_PARTS], [Value::Null; MAX_PARTS]);
        let mut parts = [Part::Null; MAX_PARTS];
        let (mut last_ref, mut last_group) = (NO_KEY, NO_GROUP);
        let mut last_tag: Option<u128> = None;
        let mut last_was_dict = false;
        self.groups[rows.clone()].fill(NO_GROUP);
        let mut kept = KeptRows::new(&self.kept, rows.clone());
        while let Some(row) = kept.next(&self.kept) {
            self.stats.rows += 1;
            if self.cache.is_on() {
                if let Some(keys) = dicts.as_ref() {
                    if let Some(probe) = self.cache.probe(keys, row) {
                        if last_tag == Some(probe.tag) && last_ref != NO_KEY {
                            self.stats.dict_hits += 1;
                            (self.refs[row], self.groups[row]) = (last_ref, last_group);
                            last_was_dict = true;
                            continue;
                        }
                        last_tag = Some(probe.tag);
                        match probe.slot {
                            Slot::Group { segment, id } if segment >= self.live_from => {
                                self.stats.dict_hits += 1;
                                (self.refs[row], self.groups[row]) = (GIVEN, id);
                                (last_ref, last_group) = (GIVEN, id);
                                last_was_dict = true;
                                continue;
                            }
                            Slot::Key { segment, key } if segment == self.segment => {
                                self.stats.dict_hits += 1;
                                (self.refs[row], last_ref) = (key, key);
                                last_was_dict = true;
                                continue;
                            }
                            _ => {
                                for (k, v) in values[..n_parts].iter_mut().enumerate() {
                                    *v = value(columns.key(k), row);
                                }
                                last[..n_parts].copy_from_slice(&values[..n_parts]);
                                for (part_of, &v) in
                                    parts[..n_parts].iter_mut().zip(&values[..n_parts])
                                {
                                    *part_of = part(v, inputs.hashed);
                                }
                                match self.write_new_key(
                                    schema,
                                    &parts[..n_parts],
                                    Some((probe.at, probe.tag)),
                                )? {
                                    Some(k) => (self.refs[row], last_ref) = (k, k),
                                    None => return Ok(row),
                                }
                                last_was_dict = true;
                                continue;
                            }
                        }
                    }
                }
                last_tag = None;
            }
            for (k, v) in values[..n_parts].iter_mut().enumerate() {
                *v = value(columns.key(k), row);
            }
            // Equal values make equal keys: `put_key` writes -0.0 as 0.0, and a hash of equal text
            // is equal. A NaN equals nothing, so it starts a key, which the combiner groups.
            // A dictionary-tuple hit does not refresh `last`, so a following NULL must not
            // join that hit by comparing against a stale Null.
            if !last_was_dict && last_ref != NO_KEY && values[..n_parts] == last[..n_parts] {
                (self.refs[row], self.groups[row]) = (last_ref, last_group);
                continue;
            }
            last_was_dict = false;
            last[..n_parts].copy_from_slice(&values[..n_parts]);
            for (part_of, &v) in parts[..n_parts].iter_mut().zip(&values[..n_parts]) {
                *part_of = part(v, inputs.hashed);
            }
            match self.write_new_key(schema, &parts[..n_parts], None)? {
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
        let need = key_bytes(schema, parts);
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
        let len =
            put_key(schema, parts, room).map_err(|e| format!("a key v2 cannot hold: {e:?}"))?;
        self.stats.key_bytes_constructed += len as u64;
        let k = self.n_keys as u32;
        self.n_keys += 1;
        self.key_offsets[self.n_keys] = (at + len) as u32;
        self.stats.keys_built += 1;
        self.key_entries[k as usize] = match cache_at {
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
        };
        Ok(Some(k))
    }

    /// Give the segment's keys their groups, as many as the combiner holds, and a dictionary
    /// tuple's key's group to its cache slot.
    fn look_up(&mut self, combiner: &mut Combiner) -> Result<(), CombineError> {
        let n = self.n_keys;
        self.stats.keys_hashed += n as u64;
        self.stats.group_probes += n as u64;
        self.given = combiner.group_ids(&self.key_offsets[..=n], &self.keys, &mut self.ids[..n])?;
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
        agg_inputs: &[AggInput],
        columns: Columns<'_, '_>,
        rows: Range<usize>,
        fold: Option<&int_plan::FoldPlan>,
        fold_row: &mut [u64],
    ) -> Result<Option<usize>, Failed> {
        let stop = self.groups_of(rows.clone());
        let taken = match stop > rows.start {
            true => match fold {
                Some(plan) => {
                    let groups = &self.groups[rows.start..stop];
                    plan.fill(aggs, agg_inputs, columns, groups, fold_row)?;
                    if let Some(group) = groups.iter().copied().find(|&g| g != NO_GROUP) {
                        combiner.merge_group(group, fold_row)?;
                    }
                    combiner.count_inputs((stop - rows.start) as u64);
                    stop - rows.start
                }
                None => {
                    let values = inputs(aggs, columns, rows.start..stop)?;
                    combiner.update(&self.groups[rows.start..stop], &values)?
                }
            },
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
            values: &values[rows.clone()],
            present: &nulls[rows],
        },
        WcolColumn::F64 { values, nulls, .. } => Input::Float {
            values: &values[rows.clone()],
            present: &nulls[rows],
        },
        WcolColumn::DictId {
            ids,
            nulls,
            dictionary,
            ..
        } => match &dictionary.entries {
            DictEntries::Int(entries) => Input::IntDict {
                ids: &ids[rows.clone()],
                entries,
                present: &nulls[rows],
            },
            DictEntries::Float(entries) => Input::FloatDict {
                ids: &ids[rows.clone()],
                entries,
                present: &nulls[rows],
            },
            DictEntries::Bytes { .. } => return text(),
        },
        WcolColumn::Utf8 { .. } => return text(),
    })
}

/// One row's value of a column, in the engine's shapes.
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
        WcolColumn::I64 { values, .. } => Value::Int(values[row]),
        WcolColumn::F64 { values, .. } => Value::Float(values[row]),
        WcolColumn::Utf8 {
            offsets,
            lengths,
            bytes,
            ..
        } => Value::Bytes(utf8_span(offsets, lengths, bytes, row)),
        WcolColumn::DictId {
            ids, dictionary, ..
        } => {
            let id = ids[row] as usize;
            match &dictionary.entries {
                DictEntries::Int(entries) => Value::Int(entries[id]),
                DictEntries::Float(entries) => Value::Float(entries[id]),
                DictEntries::Bytes { offsets, bytes } => {
                    Value::Bytes(utf8_span(offsets, None, bytes, id))
                }
            }
        }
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
fn key_bytes(schema: &Schema, parts: &[Part<'_>]) -> usize {
    let strings = parts
        .iter()
        .enumerate()
        .filter(|&(p, _)| schema.string_keys() & (1 << p) != 0)
        .map(|(_, part)| match part {
            Part::Bytes(b) => b.len(),
            _ => 0,
        })
        .sum::<usize>();
    schema.key_fixed() + strings
}

/// Drive [`CombineOutput::take`] for `n_aggs` keyless integer `SUM(x + k)` over `values`.
/// The `keyless_fold` criterion bench uses this so adding aggregates stays O(rows), not
/// O(rows × aggregates).
pub fn take_keyless_offset_sums(n_aggs: usize, values: &[i64]) -> Result<(), String> {
    use wcol_engine::for_v2::ir::{CatalogColumn, ColumnKind};
    use wcol_engine::for_v2::program::{AggExpr, AggKind};

    let catalog = [CatalogColumn {
        name: "x".into(),
        kind: ColumnKind::Number,
        physical: 2,
        type_length: 0,
        max_def: 1,
        max_rep: 0,
    }];
    let aggregates = (0..n_aggs)
        .map(|i| AggExpr {
            kind: AggKind::Sum,
            column: Some(0),
            offset: (i % 90) as i8,
        })
        .collect();
    let combine = Combine {
        group_by: Vec::new(),
        aggregates,
        partitions: 1,
        table_bytes: 4 << 20,
    };
    let mut output = CombineOutput::open(&combine, &catalog, 32 << 10, values.len())
        .map_err(|e| format!("{e:?}"))?;
    let present = vec![1u8; values.len()];
    let column = WcolColumn::I64 {
        column: 0,
        values,
        nulls: &present,
    };
    let batch = WcolBatch {
        row_count: values.len(),
        dict_scope: 0,
        columns: &[column],
    };
    output.take(&batch, None)
}

#[cfg(test)]
mod tests;
