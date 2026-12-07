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
//! With one dictionary column as the key, an entry's group, once given, goes to its later rows
//! with no key written, in this batch and the next ones of the same dictionary, until a flush.
//!
//! Memory is fixed at open, but for the dictionary slots, which grow to the largest dictionary
//! keyed. A combiner that fills mid-batch is flushed, and the batch is taken again from the
//! scanner ([`super::source::ParquetScanV2::lent`]) once the flush has gone: nothing is copied.
//! Its selection is kept, so it goes on from the row it stopped at, keyed again: groups die
//! with a flush.

use std::ops::Range;
use std::sync::Arc;

use wcol_reducer_v2::agg::{Agg, Input, NO_GROUP};
use wcol_reducer_v2::combine::{CombineError, Combiner, CombinerConfig, Route};
use wcol_reducer_v2::schema::{put_key, Part, Schema};
use wcol_reducer_v2::stream::{write_header, FrameKind, HEADER_BYTES, MAX_FRAME};

use wcol_engine::for_v2::ir::CatalogColumn;
use wcol_engine::for_v2::program::to_ir;
use wcol_engine::for_v2::query::{distinct_column, hashes_text_distinct, text_hash, SelectionMask};
use wcol_engine::for_v2::stream::{DictEntries, DictionaryValues, WcolBatch, WcolColumn};

use super::program::Combine;
use super::timings::{since, tick};
use crate::reducer_v2::{combiner_config, schema, Unsupported};

/// Key parts a schema holds at most.
const MAX_PARTS: usize = 32;
/// Bytes of string key parts a segment holds besides the longest key: a segment of long keys
/// has fewer rows.
const STRING_KEY_BYTES: usize = 64 * 1024;
/// No key: before a segment's first kept row.
const NO_KEY: u32 = u32::MAX;
/// A row's [`Keyed::refs`]: its group is in [`Keyed::groups`] already, its dictionary entry's.
const GIVEN: u32 = u32::MAX - 1;
/// A key's [`Keyed::key_entries`]: no dictionary entry made it.
const NO_ENTRY: u32 = u32::MAX;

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
    /// Nanoseconds keying rows, and giving them groups and updating those.
    build_ns: u64,
    merge_ns: u64,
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
    /// With one dictionary column as the key, each entry's key in the segment, or its group.
    slots: Vec<Slot>,
    /// The dictionary the slots are of.
    dictionary: Option<Dictionary>,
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
        let aggs = schema.aggs().iter().copied().zip(offsets).collect();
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
            schema,
            build_ns: 0,
            merge_ns: 0,
        })
    }

    pub(super) fn ports(&self) -> u32 {
        self.partitions
    }

    /// Nanoseconds keying rows, and giving them groups and updating those.
    pub(super) fn timings(&self) -> (u64, u64) {
        (self.build_ns, self.merge_ns)
    }

    /// The port whose frame is next: a flush's, then, once the scan has ended, each port's
    /// End frame.
    pub(super) fn pending_port(&self) -> Option<u32> {
        let ending = self.ending.filter(|&port| port < self.partitions);
        self.combiner.next_partition().or(ending)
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
        if self.resume.is_some() {
            return Err("a batch is taken while the last one waits to resume".into());
        }
        let passed = selection.map_or(batch.row_count as u64, |s| s.selected_count());
        self.combiner.pass(passed);
        self.keyed.keep(selection, batch.row_count);
        self.go(batch, 0)
    }

    /// Take the rest of the lent batch, `batch` again, once the flush has gone: from the row
    /// it stopped at, its selection kept.
    pub(super) fn resume(&mut self, batch: &WcolBatch<'_>) -> Result<(), String> {
        let row = self.resume.take().ok_or("no batch waits to resume")?;
        self.go(batch, row)
    }

    /// Key and take `batch`'s rows from `row`, a segment at a time.
    fn go(&mut self, batch: &WcolBatch<'_>, mut row: usize) -> Result<(), String> {
        let Self {
            combiner,
            schema,
            inputs,
            places,
            aggs,
            keyed: segment,
            resume,
            build_ns,
            merge_ns,
            ..
        } = self;
        place(places, inputs, batch)?;
        let columns = Columns {
            batch: batch.columns,
            places,
        };
        let rows = batch.row_count;
        while row < rows {
            let started = tick();
            let end = segment.key(schema, inputs, columns, row..rows)?;
            *build_ns += since(started);
            let started = tick();
            let looked_up = segment.look_up(combiner);
            let stopped = looked_up
                .map_err(Failed::Combiner)
                .and_then(|()| segment.update(combiner, aggs, columns, row..end));
            *merge_ns += since(started);
            match stopped.map_err(|failed| failed.describe(inputs))? {
                Some(at) => {
                    if at == row && combiner.is_empty() {
                        return Err("an empty combiner takes no row".into());
                    }
                    *resume = Some(at);
                    segment.flushed();
                    combiner.flush();
                    return Ok(());
                }
                None => row = end,
            }
        }
        Ok(())
    }

    /// Send what the combiner holds, then end every port's stream: the scan has ended.
    pub(super) fn end(&mut self) {
        self.combiner.flush();
        self.ending = Some(0);
    }

    /// Write the next frame, for `port`, into `out`: whole, or not at all when `out` has less
    /// room than a frame may need, so frames go straight from the combiner into the slot.
    pub(super) fn write(&mut self, port: u32, out: &mut [u8]) -> Result<usize, String> {
        if self.combiner.next_partition().is_none() && self.ending == Some(port) {
            if out.len() < HEADER_BYTES {
                return Ok(0);
            }
            write_header(out, FrameKind::End, 0);
            self.ending = Some(port + 1);
            return Ok(HEADER_BYTES);
        }
        if out.len() < self.frame_bytes {
            return Ok(0);
        }
        match self.combiner.next_frame() {
            Ok(Some((partition, frame))) if partition == port => {
                out[..frame.len()].copy_from_slice(frame);
                Ok(frame.len())
            }
            Ok(Some((partition, _))) => Err(format!(
                "the combiner's next frame is for port {partition}, not {port}"
            )),
            Ok(None) => Err(format!("no frame waits for port {port}")),
            Err(e) => Err(combine_error(e, &self.inputs)),
        }
    }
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
            slots: Vec::new(),
            dictionary: None,
            segment: 0,
            live_from: 1,
        }
    }

    /// Keep the rows of a new batch of `rows` that `selection` keeps, for every segment of it.
    fn keep(&mut self, selection: Option<&SelectionMask>, rows: usize) {
        let words = &mut self.kept[..rows.div_ceil(32)];
        match selection.and_then(SelectionMask::words) {
            Some(kept) => words.copy_from_slice(&kept[..words.len()]),
            None => words.fill(u32::MAX),
        }
    }

    /// The combiner flushed: the groups it gave are gone.
    fn flushed(&mut self) {
        self.live_from = self.segment + 1;
    }

    /// Key `rows` as a new segment, until its key bytes are full: a dropped row takes no group,
    /// and each kept row takes the kept row's before it when their values are equal. With one dictionary column as the key, a
    /// row takes its entry's group if it has one, else its entry's key in the segment. Any
    /// other row takes a new key. Returns the row after the segment's last.
    fn key(
        &mut self,
        schema: &Schema,
        inputs: &Inputs,
        columns: Columns<'_, '_>,
        rows: Range<usize>,
    ) -> Result<usize, String> {
        let n_parts = inputs.keys.len();
        let dictionary = match n_parts {
            1 => match *columns.key(0) {
                WcolColumn::DictId {
                    ids,
                    nulls,
                    dictionary,
                    ..
                } => Some((ids, nulls, dictionary)),
                _ => None,
            },
            _ => None,
        };
        if let Some((_, _, values)) = dictionary {
            let of = dictionary_of(values);
            if self.dictionary != Some(of) {
                (self.dictionary, self.live_from) = (Some(of), self.segment + 1);
            }
            let entries = values.entry_count();
            if self.slots.len() < entries {
                self.slots.resize(entries, Slot::Empty);
            }
        }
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
            }
            return Ok(rows.end);
        }
        let (mut values, mut last) = ([Value::Null; MAX_PARTS], [Value::Null; MAX_PARTS]);
        let mut parts = [Part::Null; MAX_PARTS];
        let (mut last_ref, mut last_group) = (NO_KEY, NO_GROUP);
        self.groups[rows.clone()].fill(NO_GROUP);
        let mut kept = KeptRows::new(&self.kept, rows.clone());
        while let Some(row) = kept.next(&self.kept) {
            for (k, v) in values[..n_parts].iter_mut().enumerate() {
                *v = value(columns.key(k), row);
            }
            // Equal values make equal keys: `put_key` writes -0.0 as 0.0, and a hash of equal text
            // is equal. A NaN equals nothing, so it starts a key, which the combiner groups.
            if last_ref != NO_KEY && values[..n_parts] == last[..n_parts] {
                (self.refs[row], self.groups[row]) = (last_ref, last_group);
                continue;
            }
            last[..n_parts].copy_from_slice(&values[..n_parts]);
            let entry = dictionary
                .filter(|&(_, nulls, _)| nulls[row] != 0)
                .map(|(ids, ..)| ids[row] as usize);
            match entry.map(|e| self.slots[e]) {
                Some(Slot::Group { segment, id }) if segment >= self.live_from => {
                    (self.refs[row], self.groups[row]) = (GIVEN, id);
                    (last_ref, last_group) = (GIVEN, id);
                    continue;
                }
                Some(Slot::Key { segment, key }) if segment == self.segment => {
                    (self.refs[row], last_ref) = (key, key);
                    continue;
                }
                _ => {}
            }
            for (part_of, &v) in parts[..n_parts].iter_mut().zip(&values[..n_parts]) {
                *part_of = part(v, inputs.hashed);
            }
            let need = key_bytes(schema, &parts[..n_parts]);
            if need > self.longest {
                return Err(format!(
                    "a group key of {need} bytes, longer than a frame holds"
                ));
            }
            // An empty segment holds the longest key.
            let at = self.key_offsets[self.n_keys] as usize;
            let room = &mut self.keys[at..];
            if need > room.len() {
                return Ok(row);
            }
            let len = put_key(schema, &parts[..n_parts], room)
                .map_err(|e| format!("a key v2 cannot hold: {e:?}"))?;
            let k = self.n_keys as u32;
            self.n_keys += 1;
            self.key_offsets[self.n_keys] = (at + len) as u32;
            self.key_entries[k as usize] = match entry {
                Some(e) => {
                    self.slots[e] = Slot::Key {
                        segment: self.segment,
                        key: k,
                    };
                    e as u32
                }
                None => NO_ENTRY,
            };
            (self.refs[row], last_ref) = (k, k);
        }
        Ok(rows.end)
    }

    /// Give the segment's keys their groups, as many as the combiner holds, and a dictionary
    /// entry's key's group to its entry.
    fn look_up(&mut self, combiner: &mut Combiner) -> Result<(), CombineError> {
        let n = self.n_keys;
        self.given = combiner.group_ids(&self.key_offsets[..=n], &self.keys, &mut self.ids[..n])?;
        for (&entry, &id) in self.key_entries[..self.given]
            .iter()
            .zip(&self.ids[..self.given])
        {
            if entry != NO_ENTRY {
                self.slots[entry as usize] = Slot::Group {
                    segment: self.segment,
                    id,
                };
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
    let span = |offsets: &[u32], r: usize| offsets[r] as usize..offsets[r + 1] as usize;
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
        WcolColumn::Utf8 { offsets, bytes, .. } => Value::Bytes(&bytes[span(offsets, row)]),
        WcolColumn::DictId {
            ids, dictionary, ..
        } => {
            let id = ids[row] as usize;
            match &dictionary.entries {
                DictEntries::Int(entries) => Value::Int(entries[id]),
                DictEntries::Float(entries) => Value::Float(entries[id]),
                DictEntries::Bytes { offsets, bytes } => Value::Bytes(&bytes[span(offsets, id)]),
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

#[cfg(test)]
mod tests;
