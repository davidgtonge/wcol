//! The scan task's `Combine` output (`docs/scan-task.md`, step 4): each selected row of a lent
//! batch updates its group's states in its combiner, whose frames go to the reducers, one port
//! per partition.
//!
//! The batch's rows are keyed a segment at a time ([`Keyed`]): each run of one key is written
//! once, as the schema's tables store it, with its hash, and each kept row points at its run's
//! key, so a run folds into one group with one lookup. The keys are written a key part at a
//! time over the segment ([`build`]): packed when no part is a string, canonical otherwise. The combiner gives each key its group ([`Combiner::group_ids`]), then
//! updates the rows' groups from their values, an aggregate at a time ([`Combiner::update`]), by
//! these rules for a row: COUNT(*) counts a row; every other aggregate skips a NULL input;
//! COUNT and COUNT(DISTINCT) count a present value, the distinct value being the key's last part;
//! SUM, AVG, MIN and MAX take the value plus the aggregate's offset (`SUM(c + 3)`); approx distinct
//! sketches a number, a float by its order key.
//!
//! With no key, every kept row is in the one group, of the empty key: no row is keyed, and
//! the rows take their group from the selection in one pass.
//!
//! Memory is fixed at open. A combiner that
//! fills mid-batch is flushed, and the batch is taken again from the scanner
//! ([`super::source::ParquetScan::lent`]) once the flush has gone: nothing is copied.
//! The scanner still owns the fused selection for the lent batch. A residual mask is kept
//! only when the batch filter ran. Resume re-reads those bits; groups die with a flush.

use std::mem::size_of;
use std::ops::Range;

use wcol_aggregate::agg::{Agg, FloatEntries, FloatRows, Input, IntEntries, IntRows, NO_GROUP};
use wcol_aggregate::combine::{CombineError, Combiner, CombinerConfig, Forwarded};
use wcol_aggregate::schema::Schema;
use wcol_aggregate::stream::{write_header, FrameKind, HEADER_BYTES};
use wcol_aggregate::{key_hash, Fold};

use crate::program::aggregates::{distinct_column, hashes_text_distinct};
use crate::program::types::check_aggregates;
use wcol_data::catalog::CatalogColumn;
use wcol_data::{Entries, FloatValues, IntValues, WcolBatch, WcolColumn};

use super::program::Combine;
use super::timings::{since, tick};
use crate::tasks::reduce::{combiner_config, frame_bytes, schema, Unsupported};

/// Bytes of string key parts a segment holds besides the longest key: a segment of long keys
/// has fewer rows.
const STRING_KEY_BYTES: usize = 64 * 1024;
/// No key: before a segment's first kept row.
const NO_KEY: u32 = u32::MAX;

/// The scan's keying: kept rows keyed, and the keys written for them and hashed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct KeyingStats {
    /// Keys written: a segment's new keys.
    pub keys_built: u64,
    /// Keys hashed and probed by [`Combiner::group_ids`].
    pub keys_hashed: u64,
    /// Kept rows keyed.
    pub rows: u64,
    /// Bytes of the keys written, as the schema's tables store them.
    pub key_bytes_constructed: u64,
}

impl KeyingStats {
    pub fn absorb(&mut self, other: Self) {
        self.keys_built += other.keys_built;
        self.keys_hashed += other.keys_hashed;
        self.rows += other.rows;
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
    /// The kept rows that start a run of one key, as `kept` lays its bits out
    /// ([`Keyed::mark_runs`]).
    starts: Box<[u32]>,
    /// Each new key's row, its word of the part being written and its hash's fold, as they are
    /// written ([`build::write_keys`]).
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
    /// Each kept row's key; a dropped row's is not read.
    refs: Box<[u32]>,
    /// Each key's group: the first `given` keys have one.
    ids: Box<[u32]>,
    given: usize,
    /// Each row's group, for the combiner's update: [`NO_GROUP`] for a dropped row.
    groups: Box<[u32]>,
    /// Rows keyed, and keys written and hashed, by this output.
    stats: KeyingStats,
}

/// What a combine of `config` keying `batch_rows` a batch holds besides its combiner's table
/// ([`Combiner::bytes_for`]): its keying, and its aggregates' inputs ([`inputs`]). A scan's
/// floor counts both.
pub fn keying_bytes(config: &CombinerConfig, batch_rows: usize) -> usize {
    let inputs = config.schema.aggs().len() * size_of::<(Input<'static>, i8)>();
    Keyed::bytes(config, batch_rows) + inputs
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
        self.keyed.stats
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
        segment.mark_runs(columns, inputs.keys.len(), row..rows);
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

/// Key `batch`'s rows from `row` a segment at a time, their runs marked, and forward each
/// segment's kept rows: their frames are read from the batch, still lent, so the segment's
/// keys stay until they are taken. `resume` is where the next segment starts.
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
    /// The longest key a frame holds, and the bytes a segment's keys take at most.
    fn key_room(schema: &Schema, config: &CombinerConfig, batch_rows: usize) -> (usize, usize) {
        let longest = schema.max_key_bytes_in(config.frame_bytes - HEADER_BYTES);
        let strings = match schema.string_parts() {
            0 => 0,
            _ => longest + STRING_KEY_BYTES,
        };
        (
            longest,
            batch_rows * schema.min_stored_key_bytes() + strings,
        )
    }

    /// The most [`Keyed::new`]'s keying holds: its batch's buffers.
    fn bytes(config: &CombinerConfig, batch_rows: usize) -> usize {
        let (_, keys) = Self::key_room(&config.schema, config, batch_rows);
        // `kept` and `starts`, `key_offsets`, then `refs`, `ids`, `groups` and `heads`; `words`,
        // `hashes` and `folds`.
        let words = 2 * batch_rows.div_ceil(32) + (batch_rows + 1) + 4 * batch_rows;
        words * size_of::<u32>() + 3 * batch_rows * size_of::<u64>() + keys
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
            refs: vec![NO_KEY; batch_rows].into(),
            ids: vec![NO_GROUP; batch_rows].into(),
            given: 0,
            groups: vec![NO_GROUP; batch_rows].into(),
            stats: KeyingStats::default(),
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

    /// Mark which kept rows of `rows` start a run of one key, for [`Keyed::key`] to key them a
    /// segment at a time.
    fn mark_runs(&mut self, columns: Columns<'_, '_>, parts: usize, rows: Range<usize>) {
        build::mark_runs(&mut self.starts, &self.kept, rows, columns, parts);
    }

    /// Key `rows`, their runs marked ([`Keyed::mark_runs`]), as a new segment, until its key
    /// bytes are full: a dropped row takes no group, a kept row that starts a run takes a new
    /// key, and any other the kept row's key before it. The new keys are written, as the
    /// schema's tables store them, and hashed, a key part at a time ([`build::write_keys`]).
    /// Returns the row after the segment's last.
    fn key(
        &mut self,
        schema: &Schema,
        inputs: &Inputs,
        columns: Columns<'_, '_>,
        rows: Range<usize>,
    ) -> Result<usize, String> {
        let n_parts = inputs.keys.len();
        (self.n_keys, self.given, self.key_offsets[0]) = (0, 0, 0);
        if self.key_parts == 0 {
            // The one key, the empty one, if any row is kept.
            if KeptRows::new(&self.kept, rows.clone())
                .next(&self.kept)
                .is_some()
            {
                (self.n_keys, self.key_offsets[1]) = (1, 0);
                self.hashes[0] = key_hash(schema, schema.packing(), &[]);
                self.stats.keys_built += 1;
            }
            return Ok(rows.end);
        }
        self.groups[rows.clone()].fill(NO_GROUP);
        // The segment's first kept row starts a run, whatever the row before it.
        if let Some(first) = KeptRows::new(&self.kept, rows.clone()).next(&self.kept) {
            self.starts[first >> 5] |= 1 << (first & 31);
        }
        let (base, strings) = (schema.min_stored_key_bytes(), schema.string_keys());
        let texts = (0..n_parts).filter(|&p| strings >> p & 1 == 1);
        let mut last_ref = NO_KEY;
        let mut end = rows.end;
        let mut kept = KeptRows::new(&self.kept, rows.clone());
        while let Some(row) = kept.next(&self.kept) {
            self.stats.rows += 1;
            if self.starts[row >> 5] >> (row & 31) & 1 == 0 {
                self.refs[row] = last_ref;
                continue;
            }
            let need = match strings {
                0 => base,
                _ => {
                    base + texts
                        .clone()
                        .map(|p| build::text_len(columns.key(p), row))
                        .sum::<usize>()
                }
            };
            if need > self.longest {
                return Err(format!(
                    "a group key of {need} bytes, longer than a frame holds"
                ));
            }
            let at = self.key_offsets[self.n_keys] as usize;
            if at + need > self.keys.len() {
                // The segment's key bytes are full: the next segment takes this row.
                self.stats.rows -= 1;
                end = row;
                break;
            }
            let k = self.n_keys as u32;
            self.heads[self.n_keys] = row as u32;
            self.n_keys += 1;
            self.key_offsets[self.n_keys] = (at + need) as u32;
            (self.refs[row], last_ref) = (k, k);
        }
        let n = self.n_keys;
        let scratch = build::Scratch {
            heads: &self.heads[..n],
            words: &mut self.words[..n],
            folds: &mut self.folds[..n],
        };
        build::write_keys(
            schema,
            columns,
            inputs.hashed,
            scratch,
            &mut self.key_offsets[..=n],
            &mut self.keys,
            &mut self.hashes[..n],
        )
        .map_err(|fault| match fault {
            build::Fault::Unproven => format!(
                "a key of columns {:?} breaks what the plan proved of it: a value wider \
                     than proven, or NULL",
                inputs.keys
            ),
            build::Fault::Type(p) => format!(
                "a key the combiner cannot hold: key part {p}'s column holds values of \
                 another type"
            ),
        })?;
        self.stats.keys_built += n as u64;
        self.stats.key_bytes_constructed += u64::from(self.key_offsets[n]);
        Ok(end)
    }

    /// Give the segment's keys their groups, as many as the combiner holds.
    fn look_up(&mut self, combiner: &mut Combiner) -> Result<(), CombineError> {
        let n = self.n_keys;
        self.stats.keys_hashed += n as u64;
        self.given = combiner.group_ids(
            &self.key_offsets[..=n],
            &self.keys,
            &self.hashes[..n],
            &mut self.ids[..n],
        )?;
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
            match self.refs[row] as usize {
                key if key < self.given => self.groups[row] = self.ids[key],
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

/// Each aggregate's input from `rows` of `columns`, with its offset, in the schema's order:
/// exactly one each, as [`keying_bytes`] counts them.
fn inputs<'c>(
    aggs: &[(Agg, i8)],
    columns: Columns<'_, 'c>,
    rows: Range<usize>,
) -> Result<Vec<(Input<'c>, i8)>, Failed> {
    let mut values = Vec::with_capacity(aggs.len());
    for (a, &(agg, offset)) in aggs.iter().enumerate() {
        let input = input(agg, columns.agg(a), rows.clone()).map_err(Failed::Input)?;
        values.push((input, offset));
    }
    Ok(values)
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

mod build;
#[cfg(test)]
pub(crate) mod testing;
#[cfg(test)]
mod tests;
