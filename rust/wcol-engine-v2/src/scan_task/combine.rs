//! The scan task's `Combine` output (`docs/scan-task.md`, step 4): each selected row of a lent
//! batch as a one-row partial of the job's schema, merged by v2's combiner, whose frames go to
//! the reducers, one port per partition.
//!
//! A row's partial is the engine's for one row: COUNT(*) counts it; every other aggregate
//! skips a NULL input; COUNT and COUNT(DISTINCT) count a present value, the distinct value
//! being the key's last part; SUM, AVG, MIN and MAX take the value plus the aggregate's offset
//! (`SUM(c + 3)`); approx distinct sketches a number, a float by its order key.
//!
//! Kept rows with equal keys, one after another, make one partial instead: the one their
//! partials merge to, folded ([`fold`]). With no key, a build's kept rows are one run. Approx
//! distinct's sketches keep a partial a row.
//!
//! Memory is fixed at open: the combiner, and scratch for one build of partials. A batch whose
//! rows fill the combiner is flushed mid-batch, and taken again from the scanner
//! ([`super::source::ParquetScanV2::lent`]) once the flush has gone: nothing is copied.

use wcol_reducer_v2::agg::{self, Agg, State};
use wcol_reducer_v2::combine::{CombineError, Combiner, CombinerConfig, Route};
use wcol_reducer_v2::schema::{put_key, Part, Schema};
use wcol_reducer_v2::sketch::{self, Slot};
use wcol_reducer_v2::stream::{write_header, FrameKind, HEADER_BYTES, MAX_FRAME};
use wcol_reducer_v2::table::Batch;

use wcol_engine::for_v2::ir::CatalogColumn;
use wcol_engine::for_v2::program::to_ir;
use wcol_engine::for_v2::query::{
    distinct_column, float_key, hashes_text_distinct, text_hash, SelectionMask,
};
use wcol_engine::for_v2::stream::{DictEntries, WcolBatch, WcolColumn};

use self::fold::Fold;
use super::program::Combine;
use super::timings::{since, tick};
use crate::reducer_v2::{combiner_config, schema, Unsupported};

mod fold;

/// Key parts a schema holds at most.
const MAX_PARTS: usize = 32;
/// Bytes of string key parts one build holds besides the longest key: a build of long keys
/// has fewer rows.
const STRING_BUILD_BYTES: usize = 64 * 1024;

/// What each partial reads: its key parts' columns, then each aggregate's.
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

/// A combine, open: its combiner and the scratch its partials are built in.
pub(super) struct CombineOutput {
    combiner: Combiner,
    schema: Schema,
    inputs: Inputs,
    places: Places,
    partials: Partials,
    built: Built,
    /// The row of the lent batch to go on from once the flush has gone: the combiner filled
    /// mid-batch.
    resume: Option<usize>,
    /// Once the scan has ended, the next port to send its End frame, after the last flush.
    ending: Option<u32>,
    frame_bytes: usize,
    partitions: u32,
    /// Nanoseconds building partials, and merging them.
    build_ns: u64,
    merge_ns: u64,
}

/// What a build makes of the kept rows.
enum Partials {
    /// A partial for each run of rows with equal keys, its states folded.
    Runs(Fold),
    /// A partial a row, merged by the combiner: approx distinct's sketches fold no cheaper.
    Rows,
}

impl Partials {
    fn of(schema: &Schema, inputs: &Inputs) -> Self {
        match Fold::of(schema.aggs(), inputs) {
            Some(fold) => Partials::Runs(fold),
            None => Partials::Rows,
        }
    }
}

/// One build of partials, laid out as a [`Batch`], and the rows of the batch each one holds.
struct Built {
    /// The longest key a frame holds, and each partial's words.
    longest: usize,
    row_words: usize,
    rows: usize,
    key_offsets: Box<[u32]>,
    keys: Box<[u8]>,
    key_len: usize,
    words: Box<[u64]>,
    sketches: Box<[u8]>,
    sketch_len: usize,
    /// Each partial's first row, and the row after its last: the kept rows between are its run.
    from: Box<[u32]>,
    ends: Box<[u32]>,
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
        let partials = Partials::of(&schema, &inputs);
        // With no key, a build's rows are one run: one partial.
        let build_rows = match (&partials, inputs.keys.is_empty()) {
            (Partials::Runs(_), true) => 1,
            _ => batch_rows,
        };
        let built = Built::new(&schema, &config, build_rows);
        let places = Places {
            keys: Vec::with_capacity(inputs.keys.len()),
            aggs: Vec::with_capacity(inputs.aggs.len()),
        };
        Ok(Self {
            combiner: Combiner::new(config).map_err(Unsupported::Config)?,
            places,
            inputs,
            partials,
            built,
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

    /// Nanoseconds building partials, and merging them.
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

    /// Take `batch`'s rows that `selection` keeps: from its first, or where a full combiner
    /// left it. A full combiner starts a flush, and the rest waits for it.
    pub(super) fn take(
        &mut self,
        batch: &WcolBatch<'_>,
        selection: Option<&SelectionMask>,
    ) -> Result<(), String> {
        let mut row = match self.resume.take() {
            Some(row) => row,
            None => {
                let passed = selection.map_or(batch.row_count as u64, |s| s.selected_count());
                self.combiner.pass(passed);
                0
            }
        };
        place(&mut self.places, &self.inputs, batch)?;
        let columns = Columns {
            batch: batch.columns,
            places: &self.places,
        };
        while row < batch.row_count {
            let started = tick();
            let next = build(
                &mut self.built,
                &self.schema,
                &self.inputs,
                &self.partials,
                columns,
                selection,
                row..batch.row_count,
            )?;
            self.build_ns += since(started);
            let built = self.built.rows;
            let started = tick();
            let taken = self.combiner.add(self.built.batch());
            self.merge_ns += since(started);
            let taken = taken.map_err(|e| combine_error(e, &self.inputs))?;
            if taken < built {
                if taken == 0 && self.combiner.is_empty() {
                    return Err("an empty combiner takes no partial".into());
                }
                self.resume = Some(self.built.from[taken] as usize);
                self.combiner.flush();
                return Ok(());
            }
            row = next;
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

impl Built {
    fn new(schema: &Schema, config: &CombinerConfig, batch_rows: usize) -> Self {
        let longest = schema.max_key_bytes_in(config.frame_bytes - HEADER_BYTES);
        let strings = match schema.string_parts() {
            0 => 0,
            _ => longest + STRING_BUILD_BYTES,
        };
        let sketch_bytes = batch_rows * schema.sketches() * sketch::of_value(0).len();
        Self {
            longest,
            row_words: schema.row_words(),
            rows: 0,
            key_offsets: vec![0; batch_rows + 1].into(),
            keys: vec![0; batch_rows * schema.key_fixed() + strings].into(),
            key_len: 0,
            words: vec![0; batch_rows * schema.row_words()].into(),
            sketches: vec![0; sketch_bytes].into(),
            sketch_len: 0,
            from: vec![0; batch_rows].into(),
            ends: vec![0; batch_rows].into(),
        }
    }

    fn batch(&self) -> Batch<'_> {
        Batch {
            key_offsets: &self.key_offsets[..=self.rows],
            keys: &self.keys[..self.key_len],
            rows: &self.words[..self.rows * self.row_words],
            sketches: &self.sketches[..self.sketch_len],
        }
    }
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

/// An aggregate's one-row state of `input` (none for COUNT(*)), and the value it sketches,
/// if any.
fn state(agg: Agg, input: Option<Value<'_>>, offset: i8) -> Result<(State, Option<i64>), String> {
    let none = |state| Ok((state, None));
    match (agg, input) {
        (Agg::Count, None) => none(State::Count(1)),
        (Agg::Count, Some(v)) => none(State::Count(u64::from(v != Value::Null))),
        (Agg::SumInt | Agg::MinInt | Agg::MaxInt, Some(Value::Int(v))) => none(State::Int {
            count: 1,
            value: i128::from(v) + i128::from(offset),
        }),
        (Agg::SumInt | Agg::MinInt | Agg::MaxInt, Some(Value::Null)) => {
            none(State::Int { count: 0, value: 0 })
        }
        (Agg::SumFloat | Agg::MinFloat | Agg::MaxFloat, Some(Value::Float(v))) => {
            none(State::Float {
                count: 1,
                value: v + f64::from(offset),
            })
        }
        (Agg::SumFloat | Agg::MinFloat | Agg::MaxFloat, Some(Value::Null)) => none(State::Float {
            count: 0,
            value: 0.0,
        }),
        (Agg::Sketch, Some(Value::Int(v))) => Ok((State::Count(1), Some(v))),
        (Agg::Sketch, Some(Value::Float(v))) => Ok((State::Count(1), Some(float_key(v) as i64))),
        (Agg::Sketch, Some(Value::Null)) => none(State::Count(0)),
        (agg, input) => Err(format!("a {agg:?} of {input:?}")),
    }
}

/// Build the partials of the rows `selection` keeps in `rows`, into `built`, until it is full.
/// Returns the row after the last built: `rows.end` when every kept row was.
///
/// Keys go a row at a time, as they decide which rows fit; then the states go in loops over
/// the built partials, a column's shape and an aggregate the same throughout.
fn build(
    built: &mut Built,
    schema: &Schema,
    inputs: &Inputs,
    partials: &Partials,
    columns: Columns<'_, '_>,
    selection: Option<&SelectionMask>,
    rows: std::ops::Range<usize>,
) -> Result<usize, String> {
    let next = keys(built, schema, inputs, partials, columns, selection, rows)?;
    let (n, rw) = (built.rows, built.row_words);
    // An empty state's other words are never read; zeroed, a frame's bytes are its states'.
    built.words[..n * rw].fill(0);
    // A build whose runs are each a row takes its states a row at a time: the states a fold
    // of each would give, cheaper.
    let joined = built.from[..n]
        .iter()
        .zip(&built.ends[..n])
        .any(|(f, e)| e - f > 1);
    match partials {
        Partials::Runs(fold) if joined => fold::states(fold, built, columns, selection)?,
        Partials::Runs(_) | Partials::Rows => {
            for (a, (agg, span)) in agg::spans(schema.aggs()).enumerate() {
                let offset = inputs.aggs[a].offset;
                match columns.agg(a) {
                    None => states(built, agg, span, offset, |_| None)?,
                    Some(column) => {
                        states(built, agg, span, offset, |row| Some(value(column, row)))?
                    }
                }
            }
        }
    }
    Ok(next)
}

/// Key the rows `selection` keeps in `rows`, into `built`, until its partials or key bytes
/// are full: the rows a build holds. With [`Partials::Runs`], a row whose key is the last
/// row's joins its partial, needing no room. Returns the row after the last keyed.
fn keys(
    built: &mut Built,
    schema: &Schema,
    inputs: &Inputs,
    partials: &Partials,
    columns: Columns<'_, '_>,
    selection: Option<&SelectionMask>,
    rows: std::ops::Range<usize>,
) -> Result<usize, String> {
    let n_keys = inputs.keys.len();
    let runs = matches!(partials, Partials::Runs(_));
    let capacity = built.from.len();
    let (mut values, mut last) = ([Value::Null; MAX_PARTS], [Value::Null; MAX_PARTS]);
    let mut parts = [Part::Null; MAX_PARTS];
    (built.rows, built.key_len, built.sketch_len) = (0, 0, 0);
    let kept = rows
        .clone()
        .filter(|&r| selection.is_none_or(|s| s.is_selected(r)));
    for row in kept {
        for (k, v) in values[..n_keys].iter_mut().enumerate() {
            *v = value(columns.key(k), row);
        }
        // Equal values make equal keys: `put_key` writes -0.0 as 0.0, and a hash of equal text
        // is equal. A NaN equals nothing, so it starts a partial, which the combiner merges.
        if runs && built.rows > 0 && values[..n_keys] == last[..n_keys] {
            built.ends[built.rows - 1] = row as u32 + 1;
            continue;
        }
        if built.rows == capacity {
            return Ok(row);
        }
        for (part_of, &v) in parts[..n_keys].iter_mut().zip(&values[..n_keys]) {
            *part_of = part(v, inputs.hashed);
        }
        let need = key_bytes(schema, &parts[..n_keys]);
        if need > built.longest {
            return Err(format!(
                "a group key of {need} bytes, longer than a frame holds"
            ));
        }
        // An empty build holds the longest key.
        let key_room = &mut built.keys[built.key_len..];
        if need > key_room.len() {
            return Ok(row);
        }
        let len = put_key(schema, &parts[..n_keys], key_room)
            .map_err(|e| format!("a key v2 cannot hold: {e:?}"))?;
        built.key_len += len;
        built.from[built.rows] = row as u32;
        built.ends[built.rows] = row as u32 + 1;
        built.rows += 1;
        built.key_offsets[built.rows] = built.key_len as u32;
        last[..n_keys].copy_from_slice(&values[..n_keys]);
        // With no key, every kept row after the first joins its partial.
        if runs && n_keys == 0 {
            built.ends[0] = rows.end as u32;
            break;
        }
    }
    Ok(rows.end)
}

/// One aggregate's state in each built row, its words at `span`, from `input` (none for
/// COUNT(*)) of the row's batch row.
fn states<'v>(
    built: &mut Built,
    agg: Agg,
    span: std::ops::Range<usize>,
    offset: i8,
    input: impl Fn(usize) -> Option<Value<'v>>,
) -> Result<(), String> {
    let rw = built.row_words;
    for (i, &row) in built.from[..built.rows].iter().enumerate() {
        let (state, sketched) = state(agg, input(row as usize), offset)?;
        // An empty state's words stay zero, as a fold leaves them.
        let (State::Count(count) | State::Int { count, .. } | State::Float { count, .. }) = state;
        if count == 0 {
            continue;
        }
        let w = &mut built.words[i * rw..][span.clone()];
        agg::write(agg, w, state).map_err(|e| format!("a {agg:?} state: {e:?}"))?;
        if let Some(v) = sketched {
            let one = sketch::of_value(v);
            let at = built.sketch_len;
            built.sketches[at..at + one.len()].copy_from_slice(&one);
            w[1] = Slot::of(at..at + one.len()).word();
            built.sketch_len += one.len();
        }
    }
    Ok(())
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
