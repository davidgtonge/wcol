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
//! COUNT counts a present value; COUNT(DISTINCT)'s value is the key's last part, and its state
//! is never read: the reducer counts a pair once when its value is present, so a combiner of
//! COUNT(DISTINCT)s alone updates nothing and sends counts of 0; SUM, AVG, MIN and MAX take the
//! value plus the aggregate's offset (`SUM(c + 3)`); approx distinct sketches a number, a float
//! by its order key.
//!
//! With no key, every kept row is in the one group, of the empty key: no row is keyed, and
//! the rows take their group from the selection in one pass.
//!
//! Memory is fixed at open. A combiner that
//! fills mid-batch is flushed, and the batch is taken again from the scanner
//! ([`super::source::ParquetScan::lent`]) once the flush has gone: nothing is copied.
//! The scanner still owns the fused selection for the lent batch. A residual mask is kept
//! only when the batch filter ran. Resume re-reads those bits; groups die with a flush.

use std::mem::{self, size_of};
use std::ops::Range;

use wcol_aggregate::agg::{
    Agg, AggError, FloatEntries, FloatRows, Input, IntEntries, IntRows, TextEntries, TextRows,
    NO_GROUP,
};
use wcol_aggregate::arena::Kind;
use wcol_aggregate::combine::{CombineError, Combiner, CombinerConfig, Forwarded, Wrote};
use wcol_aggregate::schema::Schema;
use wcol_aggregate::stream::{write_header, FrameKind, HEADER_BYTES};
use wcol_aggregate::text::MAX_TEXT;
use wcol_aggregate::{key_hash, Fold};

use crate::program::aggregates::{distinct_column, hashes_text_distinct};
use crate::program::types::check_aggregates;
use wcol_data::catalog::CatalogColumn;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::{holds_null, Entries, FloatValues, IntValues, WcolBatch, WcolColumn};

use super::program::Combine;
use super::task::Written;
use super::timings::{since, tick, Timings};
use crate::tasks::reduce::{combiner_config, frame_bytes, schema, Unsupported};

/// Bytes of string key parts a segment holds besides the longest key: a segment of long keys
/// has fewer rows.
const STRING_KEY_BYTES: usize = 64 * 1024;
/// No key: before a segment's first, whose number wraps from it to 0.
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
    /// Each aggregate, in the schema's order.
    aggs: Vec<AggInput>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct AggInput {
    agg: Agg,
    /// `None` for COUNT(*).
    column: Option<u32>,
    /// The constant its values add (`SUM(c + 3)`).
    offset: i8,
}

/// Where each input is in the batch at hand.
#[derive(Debug, Default)]
struct Places {
    keys: Vec<usize>,
    aggs: Vec<Option<usize>>,
    /// The key parts whose columns hold a NULL in the batch, a bit a part.
    null_keys: u32,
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

    /// Whether key part `k`'s column holds a NULL in the batch.
    fn key_holds_null(&self, k: usize) -> bool {
        self.places.null_keys >> k & 1 == 1
    }
}

/// A combine, open: its combiner, and the keyed segment of the lent batch.
pub(super) struct CombineOutput {
    combiner: Combiner,
    inputs: Inputs,
    /// Where the lent batch's columns are, placed when it was taken.
    places: Places,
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
    /// Exclusive nanoseconds of the combine's key, lookup, update, flush and resume steps.
    /// Lookup includes insertion, and, forwarding, routing.
    timings: Timings,
    /// When only the smallest groups are wanted ([`Combine::smallest`]), the least first key
    /// parts kept so far.
    least: Option<Least>,
}

/// The `n` least distinct values of a combine's first key part among the rows it kept, in
/// order, when only its `n` smallest groups by key are wanted ([`Combine::smallest`]).
///
/// A group among the `n` smallest has fewer than `n` groups below it, so fewer than `n`
/// distinct first key parts below its own. Every scan's `n`-th least value is therefore at
/// least that group's first key part, from its first `n` values to its end, and a row whose
/// first key part is greater, or NULL (last, ascending), is of no group that can be output:
/// dropping it leaves every such group's rows, and its aggregates, whole.
#[derive(Debug)]
pub(super) struct Least {
    n: usize,
    values: Vec<i64>,
}

/// What a combine wanting only its `n` smallest groups holds for their least first key parts,
/// allocated once ([`Least`]): a scan's floor counts it.
pub fn least_bytes(n: u64) -> usize {
    usize::try_from(n)
        .unwrap_or(usize::MAX)
        .saturating_mul(size_of::<i64>())
}

impl Least {
    fn new(n: u64) -> Self {
        let n = usize::try_from(n).unwrap_or(usize::MAX).max(1);
        Self {
            n,
            values: Vec::with_capacity(n),
        }
    }

    /// The `n`-th least value: no later row past it is wanted. `None` until `n` are known.
    pub(super) fn bound(&self) -> Option<i64> {
        (self.values.len() == self.n).then(|| self.values[self.n - 1])
    }

    fn offer(&mut self, value: i64) {
        if self.bound().is_some_and(|bound| value >= bound) {
            return;
        }
        if let Err(at) = self.values.binary_search(&value) {
            self.values.truncate(self.n - 1);
            self.values.insert(at, value);
        }
    }

    /// Offer the first key part of each of `rows` rows of `column` that `kept` keeps, then
    /// clear the kept bits of the rows past the bound: whether any row is still kept.
    fn keep(&mut self, column: &WcolColumn<'_>, kept: &mut [u32], rows: usize) -> bool {
        for row in kept_rows(kept, rows) {
            if let Some(value) = int_at(column, row) {
                self.offer(value);
            }
        }
        let Some(bound) = self.bound() else {
            return true;
        };
        let mut any = false;
        for (w, mask) in words(0..rows) {
            let mut bits = kept[w] & mask;
            while bits != 0 {
                let bit = bits.trailing_zeros();
                bits &= bits - 1;
                if int_at(column, w * 32 + bit as usize).is_none_or(|value| value > bound) {
                    kept[w] &= !(1 << bit);
                }
            }
            any |= kept[w] & mask != 0;
        }
        any
    }
}

/// The rows of `0..rows` that `kept` keeps.
fn kept_rows(kept: &[u32], rows: usize) -> impl Iterator<Item = usize> + '_ {
    words(0..rows).flat_map(move |(w, mask)| {
        let mut bits = kept[w] & mask;
        std::iter::from_fn(move || {
            let bit = (bits != 0).then(|| bits.trailing_zeros() as usize)?;
            bits &= bits - 1;
            Some(w * 32 + bit)
        })
    })
}

/// Row `row`'s integer, `None` when it is NULL or the column holds no integers.
fn int_at(column: &WcolColumn<'_>, row: usize) -> Option<i64> {
    match column {
        WcolColumn::I64 { values, nulls, .. } => (nulls[row] != 0).then(|| values.get(row)),
        WcolColumn::DictId {
            ids,
            nulls,
            dictionary,
            ..
        } => (nulls[row] != 0)
            .then(|| dictionary.as_entries().int(ids[row] as usize))
            .flatten(),
        _ => None,
    }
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
    /// Each kept row's key: its run's. A dropped row's is neither written nor read.
    refs: Box<[u32]>,
    /// Each key's group: the first `given` keys have one.
    ids: Box<[u32]>,
    given: usize,
    /// Each row's group, for the combiner's update: [`NO_GROUP`] for a dropped row.
    groups: Box<[u32]>,
    /// Room for the lent batch's aggregates' inputs, a batch's at a time ([`inputs`]).
    values: Vec<(Input<'static>, i8)>,
    /// Rows keyed, and keys written and hashed, by this output.
    stats: KeyingStats,
    /// Lab (`WCOL_LAB_UPDATE=runs`): whether the combiner takes runs ([`Combiner::takes_runs`]),
    /// and room for a segment's: each a group and its rows.
    takes_runs: bool,
    runs: Vec<(usize, Range<usize>)>,
}

/// What a combine of `config` keying `batch_rows` a batch holds besides its combiner's table
/// ([`Combiner::bytes_for`]): its keying, and its aggregates' inputs ([`Keyed::bytes`]). A
/// scan's floor counts it.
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
    /// The key parts are the schema's: the GROUP BY, then a COUNT(DISTINCT)'s column. The
    /// aggregates are `schema`'s, which `combine`'s are.
    fn of(
        combine: &Combine,
        catalog: &[CatalogColumn],
        schema: &Schema,
    ) -> Result<Self, Unsupported> {
        check_aggregates(&combine.aggregates).map_err(Unsupported::Invalid)?;
        let distinct = distinct_column(&combine.aggregates).map_err(Unsupported::Invalid)?;
        if schema.aggs().len() != combine.aggregates.len() {
            return Err(Unsupported::Invalid(
                "the schema's aggregates are not the combine's".into(),
            ));
        }
        Ok(Self {
            keys: combine.group_by.iter().copied().chain(distinct).collect(),
            hashed: hashes_text_distinct(&combine.group_by, &combine.aggregates, distinct, catalog),
            aggs: combine
                .aggregates
                .iter()
                .zip(schema.aggs())
                .map(|(agg, &kind)| AggInput {
                    agg: kind,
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
        let inputs = Inputs::of(combine, catalog, &config.schema)?;
        let keyed = Keyed::new(&config, batch_rows);
        let places = Places {
            keys: Vec::with_capacity(inputs.keys.len()),
            aggs: Vec::with_capacity(inputs.aggs.len()),
            null_keys: 0,
        };
        Ok(Self {
            combiner: Combiner::new(config).map_err(Unsupported::Config)?,
            places,
            inputs,
            keyed,
            resume: None,
            ending: None,
            frame_bytes: frame_bytes(slot_bytes),
            partitions: combine.partitions,
            port_base: 0,
            timings: Timings::default(),
            least: combine.smallest.map(Least::new),
        })
    }

    /// The bound its smallest groups put on the first key part, if they do.
    pub(super) fn least(&self) -> Option<&Least> {
        self.least.as_ref()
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
    pub(super) fn timings(&self) -> Timings {
        self.timings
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
    ) -> WcolResult<()> {
        if self.resume.is_some() {
            return Err("a batch is taken while the last one waits to resume".into());
        }
        self.combiner.pass(passed);
        // A batch whose filters keep no row, as most of a selective filter's are, has none to
        // take: not walked a row at a time to find so.
        if passed == 0 {
            return Ok(());
        }
        self.keyed.keep_words(words, batch.row_count);
        if let Some(least) = &mut self.least {
            place(&mut self.places, &self.inputs, batch)?;
            let column = &batch.columns[self.places.keys[0]];
            let kept = &mut self.keyed.kept[..batch.row_count.div_ceil(32)];
            if !least.keep(column, kept, batch.row_count) {
                return Ok(());
            }
        }
        self.go(batch, 0, false)
    }

    /// Take the rest of the lent batch, `batch` again, once the flush has gone: from the row
    /// it stopped at, its selection kept.
    pub(super) fn resume(&mut self, batch: &WcolBatch<'_>) -> WcolResult<()> {
        let row = self.resume.take().ok_or("no batch waits to resume")?;
        self.go(batch, row, true)
    }

    /// Key and take `batch`'s rows from `row`, a segment at a time.
    fn go(&mut self, batch: &WcolBatch<'_>, mut row: usize, resuming: bool) -> WcolResult<()> {
        let Self {
            combiner,
            inputs,
            places,
            keyed: segment,
            resume,
            timings,
            ..
        } = self;
        place(places, inputs, batch)?;
        let columns = Columns {
            batch: batch.columns,
            places,
        };
        let rows = batch.row_count;
        if combiner.forwarding() {
            *resume = forward(combiner, inputs, columns, segment, row..rows, timings)?;
            return Ok(());
        }
        segment.mark_runs(columns, inputs.keys.len(), row..rows);
        while row < rows {
            let started = tick();
            let end = segment.key(combiner.schema(), inputs, columns, row..rows)?;
            match resuming {
                true => timings.resume += since(started),
                false => timings.key += since(started),
            }
            let started = tick();
            let looked_up = segment.look_up(combiner);
            timings.lookup += since(started);
            let started = tick();
            let stopped = looked_up
                .map_err(Failed::Combiner)
                .and_then(|()| segment.update(combiner, &inputs.aggs, columns, row..end));
            timings.update += since(started);
            match stopped.map_err(|failed| failed.describe(inputs))? {
                Some(at) => {
                    if at == row && combiner.is_empty() {
                        return Err("an empty combiner takes no row".into());
                    }
                    *resume = Some(at);
                    let started = tick();
                    combiner.flush();
                    timings.flush += since(started);
                    return Ok(());
                }
                None => row = end,
            }
        }
        Ok(())
    }

    /// Close the frames the combiner left open for more forwarded rows: the scan waits.
    pub(super) fn close(&mut self) {
        self.combiner.close();
    }

    /// Send what the combiner holds, then end every port's stream: the scan has ended.
    pub(super) fn end(&mut self) {
        let started = tick();
        self.combiner.flush();
        self.timings.flush += since(started);
        self.ending = Some(0);
    }

    /// Whether the next frame is read from the lent batch: forwarded rows wait for it.
    pub(super) fn needs_rows(&self) -> bool {
        self.combiner.needs_rows()
    }

    /// Write the next frame, for `port`, into `out`: whole, or not at all when `out` has less
    /// room than a frame may need, so frames go straight from the combiner into the slot; or
    /// forwarded rows into the frame left open in `out`, the port's slot, until it closes.
    /// `batch` is the lent batch, which forwarded rows are read from.
    pub(super) fn write(
        &mut self,
        port: u32,
        out: &mut [u8],
        batch: Option<&WcolBatch<'_>>,
    ) -> WcolResult<Written> {
        let local = port.checked_sub(self.port_base).ok_or_else(|| {
            format!(
                "port {port} is below this computation's base {}",
                self.port_base
            )
        })?;
        if self.combiner.next_partition().is_none() && self.ending == Some(local) {
            if out.len() < HEADER_BYTES {
                return Ok(Written::Bytes(0));
            }
            write_header(out, FrameKind::End, 0);
            self.ending = Some(local + 1);
            return Ok(Written::Bytes(HEADER_BYTES));
        }
        if out.len() < self.frame_bytes {
            return Ok(Written::Bytes(0));
        }
        let next = match batch.filter(|_| self.combiner.needs_rows()) {
            // Forwarded rows are read from the batch they were taken from, placed then.
            Some(batch) => {
                let columns = Columns {
                    batch: batch.columns,
                    places: &self.places,
                };
                let keyed = &mut self.keyed;
                let values = agg_inputs(
                    &mut keyed.values,
                    &self.inputs.aggs,
                    columns,
                    0..batch.row_count,
                )
                .map_err(|e| e.describe(&self.inputs))?;
                let next = self
                    .combiner
                    .next_frame_into(out, Some(&keyed.forwarded(&values)));
                keyed.values = emptied(values);
                next
            }
            None => self.combiner.next_frame_into(out, None),
        };
        match next {
            Ok(Some(Wrote::Frame { partition, len })) if partition == local => {
                Ok(Written::Bytes(len))
            }
            Ok(Some(Wrote::Held { partition })) if partition == local => Ok(Written::Held),
            Ok(Some(Wrote::Frame { partition, .. } | Wrote::Held { partition })) => Err(format!(
                "the combiner's next frame is for port {}, not {port}",
                self.port_base + partition
            )
            .into()),
            Ok(None) => Err(format!("no frame waits for port {port}").into()),
            Err(e) => Err(combine_error(e, &self.inputs)),
        }
    }
}

/// Key `rows` of the lent batch's `columns` a segment at a time, a key a kept row, and forward
/// each segment's kept rows: their frames are read from the batch, still lent, so the segment's
/// keys stay until they are taken. Returns where the next segment starts, if any rows wait for
/// those frames.
fn forward(
    combiner: &mut Combiner,
    inputs: &Inputs,
    columns: Columns<'_, '_>,
    keyed: &mut Keyed,
    rows: Range<usize>,
    timings: &mut Timings,
) -> WcolResult<Option<usize>> {
    let values = agg_inputs(&mut keyed.values, &inputs.aggs, columns, 0..rows.end)
        .map_err(|e| e.describe(inputs))?;
    keyed.start_each(rows.clone());
    let mut row = rows.start;
    let resume = loop {
        if row == rows.end {
            break None;
        }
        let started = tick();
        let end = keyed.key(combiner.schema(), inputs, columns, row..rows.end)?;
        timings.key += since(started);
        let started = tick();
        let stopped = combiner
            .forward(&keyed.forwarded(&values), keyed.forwarded_rows())
            .map_err(|e| combine_error(e, inputs))?;
        timings.lookup += since(started);
        row = stopped.map_or(end, |at| at as usize);
        if combiner.needs_rows() {
            break (row < rows.end).then_some(row);
        }
    };
    keyed.values = emptied(values);
    Ok(resume)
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
    places.null_keys = 0;
    for (k, &id) in inputs.keys.iter().enumerate() {
        let at = find(id)?;
        places.keys.push(at);
        // A NULL's run and mask cost a pass a batch that finds one.
        if holds_null(batch.columns[at].nulls()) {
            places.null_keys |= 1 << k;
        }
    }
    for agg in &inputs.aggs {
        places.aggs.push(agg.column.map(find).transpose()?);
    }
    Ok(())
}

/// The combiner's failure, classed as the reducer's same failure is
/// ([`crate::tasks::reduce::failure`]).
fn combine_error(error: CombineError, inputs: &Inputs) -> WcolError {
    match error {
        // Longer than WCOL holds: its limit on a valid request.
        CombineError::KeyTooLong => WcolError::new(
            ErrorClass::Refused,
            format!(
                "a group key of columns {:?} is longer than a frame holds",
                inputs.keys
            ),
        ),
        CombineError::Agg(AggError::TooLong) => WcolError::new(
            ErrorClass::Refused,
            format!(
                "a text MIN or MAX's value is longer than {MAX_TEXT} bytes: it is refused, never cut"
            ),
        ),
        CombineError::Agg(error @ (AggError::Overflow | AggError::Unproven)) => WcolError::new(
            ErrorClass::BadInput,
            format!("the combiner failed: {error:?}"),
        ),
        CombineError::Agg(AggError::Mismatch | AggError::Full)
        | CombineError::Flushing
        | CombineError::Internal(_) => format!("the combiner failed: {error:?}").into(),
    }
}

impl Keyed {
    /// The longest key a frame holds, and the bytes a segment's keys take at most.
    fn key_room(config: &CombinerConfig, batch_rows: usize) -> (usize, usize) {
        let schema = &config.schema;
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

    /// The rows a segment keys, and the most keys it holds: a key a kept row at most, or, with
    /// no key part, no row keyed and the one empty key.
    fn keyed_rows(config: &CombinerConfig, batch_rows: usize) -> (usize, usize) {
        match config.schema.key_parts() {
            0 => (0, 1),
            _ => (batch_rows, batch_rows),
        }
    }

    /// The most [`Keyed::new`]'s keying holds: its batch's buffers, and its aggregates' inputs.
    fn bytes(config: &CombinerConfig, batch_rows: usize) -> usize {
        let ((_, key_bytes), (rows, keys)) = (
            Self::key_room(config, batch_rows),
            Self::keyed_rows(config, batch_rows),
        );
        // `kept` and `groups`; `starts` and `refs`; `key_offsets`, `ids` and `heads`, then
        // `words`, `hashes` and `folds`.
        let words = batch_rows.div_ceil(32) + batch_rows + rows.div_ceil(32) + rows + 3 * keys + 1;
        let inputs = config.schema.aggs().len() * size_of::<(Input<'static>, i8)>();
        let runs = Self::runs_room(config, keys) * size_of::<(usize, Range<usize>)>();
        words * size_of::<u32>() + 3 * keys * size_of::<u64>() + key_bytes + inputs + runs
    }

    /// Lab: room for a segment's runs, one a key, if the combiner takes them.
    fn runs_room(config: &CombinerConfig, keys: usize) -> usize {
        match Combiner::takes_runs(&config.schema) {
            true => keys,
            false => 0,
        }
    }

    fn new(config: &CombinerConfig, batch_rows: usize) -> Self {
        let ((longest, key_bytes), (rows, keys)) = (
            Self::key_room(config, batch_rows),
            Self::keyed_rows(config, batch_rows),
        );
        Self {
            longest,
            key_parts: config.schema.key_parts(),
            kept: vec![0; batch_rows.div_ceil(32)].into(),
            starts: vec![0; rows.div_ceil(32)].into(),
            heads: vec![0; keys].into(),
            words: vec![0; keys].into(),
            folds: vec![Fold::START; keys].into(),
            key_offsets: vec![0; keys + 1].into(),
            keys: vec![0; key_bytes].into(),
            hashes: vec![0; keys].into(),
            n_keys: 0,
            refs: vec![NO_KEY; rows].into(),
            ids: vec![NO_GROUP; keys].into(),
            given: 0,
            groups: vec![NO_GROUP; batch_rows].into(),
            values: Vec::with_capacity(config.schema.aggs().len()),
            stats: KeyingStats::default(),
            takes_runs: Combiner::takes_runs(&config.schema),
            runs: Vec::with_capacity(Self::runs_room(config, keys)),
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

    /// The rows that head the segment's keys: with a key a kept row ([`Keyed::start_each`]),
    /// its kept rows.
    fn forwarded_rows(&self) -> &[u32] {
        &self.heads[..self.n_keys]
    }

    /// Mark which kept rows of `rows` start a run of one key, for [`Keyed::key`] to key them a
    /// segment at a time.
    fn mark_runs(&mut self, columns: Columns<'_, '_>, parts: usize, rows: Range<usize>) {
        // The one empty key has no runs to find.
        if self.key_parts > 0 {
            build::mark_runs(&mut self.starts, &self.kept, rows, columns, parts);
        }
    }

    /// Start a key at each kept row of `rows`, runs or not: forwarded rows are mostly of
    /// distinct keys, which is why they forward, so finding their runs costs more than it saves.
    fn start_each(&mut self, rows: Range<usize>) {
        let words = rows.start >> 5..rows.end.div_ceil(32);
        self.starts[words.clone()].copy_from_slice(&self.kept[words]);
    }

    /// Key `rows`, their runs marked ([`Keyed::mark_runs`]), as a new segment, until its key
    /// bytes are full: each kept row that starts a run takes a new key, and every other row its
    /// run's. The new keys are written, as the schema's tables store them, and hashed, a key
    /// part at a time ([`build::write_keys`]). Returns the row after the segment's last.
    fn key(
        &mut self,
        schema: &Schema,
        inputs: &Inputs,
        columns: Columns<'_, '_>,
        rows: Range<usize>,
    ) -> Result<usize, String> {
        (self.n_keys, self.given, self.key_offsets[0]) = (0, 0, 0);
        let Some(first) = KeptRows::new(&self.kept, rows.clone()).next(&self.kept) else {
            return Ok(rows.end);
        };
        if self.key_parts == 0 {
            // The one key, the empty one.
            (self.n_keys, self.key_offsets[1]) = (1, 0);
            self.hashes[0] = key_hash(schema, &[]);
            self.stats.keys_built += 1;
            return Ok(rows.end);
        }
        // The segment's first kept row starts a run, whatever the row before it.
        self.starts[first >> 5] |= 1 << (first & 31);
        let end = self.heads(schema, columns, rows.clone())?;
        self.point_at_runs(rows.start..end);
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

    /// Give each kept row of `rows` that starts a run a new key, its row its head, until the
    /// segment's key bytes are full. Returns the row after the segment's last: the head that
    /// did not fit, or the end of `rows`.
    fn heads(
        &mut self,
        schema: &Schema,
        columns: Columns<'_, '_>,
        rows: Range<usize>,
    ) -> Result<usize, String> {
        let (base, strings) = (schema.min_stored_key_bytes(), schema.string_keys());
        let texts = (0..schema.key_parts()).filter(|&p| strings >> p & 1 == 1);
        let (heads, offsets, room) = (
            &mut self.heads[..],
            &mut self.key_offsets[..],
            self.keys.len(),
        );
        let (mut n, mut at, mut end) = (0, 0, rows.end);
        let mut starts = KeptRows::new(&self.starts, rows);
        while let Some(row) = starts.next(&self.starts) {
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
            if at + need > room {
                // The segment's key bytes are full: the next segment takes this row.
                end = row;
                break;
            }
            heads[n] = row as u32;
            at += need;
            n += 1;
            offsets[n] = at as u32;
        }
        self.n_keys = n;
        Ok(end)
    }

    /// Point each kept row of `rows` at its run's key, the runs' heads given their keys in
    /// order, a word of rows at a time. Counts the kept rows keyed.
    fn point_at_runs(&mut self, rows: Range<usize>) {
        let (kept, starts, refs) = (&self.kept, &self.starts, &mut self.refs);
        // The last run's key.
        let mut key = NO_KEY;
        let mut keyed = 0;
        for (w, bits) in words(rows) {
            let (kept, starts) = (kept[w] & bits, starts[w] & bits);
            // Runs start only at kept rows.
            if kept == 0 {
                continue;
            }
            keyed += kept.count_ones();
            if kept == u32::MAX {
                let mut starts = starts;
                for at in &mut refs[w << 5..][..32] {
                    key = key.wrapping_add(starts & 1);
                    starts >>= 1;
                    *at = key;
                }
                continue;
            }
            let mut rest = kept;
            while rest != 0 {
                let bit = rest.trailing_zeros();
                rest &= rest - 1;
                let started = (starts & (u32::MAX >> (31 - bit))).count_ones();
                refs[(w << 5) + bit as usize] = key.wrapping_add(started);
            }
            key = key.wrapping_add(starts.count_ones());
        }
        self.stats.rows += u64::from(keyed);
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
        aggs: &[AggInput],
        columns: Columns<'_, '_>,
        rows: Range<usize>,
    ) -> Result<Option<usize>, Failed> {
        if self.takes_runs && self.key_parts > 0 {
            return self.update_runs(combiner, aggs, columns, rows);
        }
        let stop = self.groups_of(rows.clone());
        let taken = match stop > rows.start {
            true => {
                let values = agg_inputs(&mut self.values, aggs, columns, rows.start..stop)?;
                let taken = combiner.update(&self.groups[rows.start..stop], &values);
                self.values = emptied(values);
                taken?
            }
            false => 0,
        };
        let at = rows.start + taken;
        Ok((at < rows.end).then_some(at))
    }

    /// Lab (`WCOL_LAB_UPDATE=runs`): [`Keyed::update`] by the segment's runs, each a key's
    /// group and its rows from its head to the next key's, rather than a group a row.
    fn update_runs(
        &mut self,
        combiner: &mut Combiner,
        aggs: &[AggInput],
        columns: Columns<'_, '_>,
        rows: Range<usize>,
    ) -> Result<Option<usize>, Failed> {
        let (n, given) = (self.n_keys, self.given);
        let stop = match given < n {
            true => self.heads[given] as usize,
            false => rows.end,
        };
        if stop > rows.start {
            let (heads, ids) = (&self.heads[..n], &self.ids[..given]);
            self.runs.clear();
            self.runs.extend(ids.iter().enumerate().map(|(k, &id)| {
                let end = heads.get(k + 1).map_or(rows.end, |&h| h as usize);
                (
                    id as usize,
                    heads[k] as usize - rows.start..end - rows.start,
                )
            }));
            let values = agg_inputs(&mut self.values, aggs, columns, rows.start..stop)?;
            let len = stop - rows.start;
            let updated = combiner.update_runs(&self.runs, &self.kept, rows.start, len, &values);
            self.values = emptied(values);
            updated?;
        }
        Ok((stop < rows.end).then_some(stop))
    }

    /// Each of `rows`' group, until the first kept row whose key has none: the table was full.
    /// Keys have groups in order, so that row is the head of the first key without one.
    /// Returns the row after the last with one.
    fn groups_of(&mut self, rows: Range<usize>) -> usize {
        if self.key_parts == 0 {
            return self.one_group(rows);
        }
        let stop = match self.given < self.n_keys {
            true => self.heads[self.given] as usize,
            false => rows.end,
        };
        let (kept, refs, ids) = (&self.kept, &self.refs, &self.ids[..self.given]);
        let groups = &mut self.groups;
        groups[rows.start..stop].fill(NO_GROUP);
        // Every kept row before `stop` has a key with a group.
        for (w, bits) in words(rows.start..stop) {
            let mut rest = kept[w] & bits;
            if rest == u32::MAX {
                let at = w << 5..(w << 5) + 32;
                for (group, &key) in groups[at.clone()].iter_mut().zip(&refs[at]) {
                    *group = ids[key as usize];
                }
                continue;
            }
            while rest != 0 {
                let row = (w << 5) + rest.trailing_zeros() as usize;
                rest &= rest - 1;
                groups[row] = ids[refs[row] as usize];
            }
        }
        stop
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
        let (kept, groups) = (&self.kept, &mut self.groups);
        groups[rows.start..stop].fill(NO_GROUP);
        // A word of rows at a time: a whole word kept, as an unfiltered scan's are, at once.
        for (w, bits) in words(rows.start..stop) {
            let mut rest = kept[w] & bits;
            if rest == u32::MAX {
                groups[w << 5..][..32].fill(id);
                continue;
            }
            while rest != 0 {
                groups[(w << 5) + rest.trailing_zeros() as usize] = id;
                rest &= rest - 1;
            }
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

/// The selection words `rows` covers, each with the bits of its rows of `rows`: all 32 but in
/// the first and last word. A pass may take a whole word of kept rows at once.
pub(super) fn words(rows: Range<usize>) -> impl Iterator<Item = (usize, u32)> {
    let (first, end) = (rows.start >> 5, rows.end.div_ceil(32));
    let (head, tail) = (
        u32::MAX << (rows.start & 31),
        u32::MAX >> ((32 - rows.end % 32) % 32),
    );
    (first..end).map(move |w| {
        let head = if w == first { head } else { u32::MAX };
        let tail = if w + 1 == end { tail } else { u32::MAX };
        (w, head & tail)
    })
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
    fn describe(self, inputs: &Inputs) -> WcolError {
        match self {
            Failed::Combiner(error) => combine_error(error, inputs),
            Failed::Input(why) => why.into(),
        }
    }
}

/// Each aggregate's input from `rows` of `columns`, with its offset, in the schema's order, in
/// `room`'s allocation: exactly one each, as [`Keyed::bytes`] counts them. Give the room back
/// with [`emptied`].
fn agg_inputs<'c>(
    room: &mut Vec<(Input<'static>, i8)>,
    aggs: &[AggInput],
    columns: Columns<'_, 'c>,
    rows: Range<usize>,
) -> Result<Vec<(Input<'c>, i8)>, Failed> {
    let mut values = emptied(mem::take(room));
    for (a, agg) in aggs.iter().enumerate() {
        let input = input(agg.agg, columns.agg(a), rows.clone()).map_err(Failed::Input)?;
        values.push((input, agg.offset));
    }
    Ok(values)
}

/// `values` emptied, for another batch's inputs: its room, not its contents, outlives them, as
/// a batch's column views' does ([`wcol_data::emptied_views`]).
fn emptied<'b>(mut values: Vec<(Input<'_>, i8)>) -> Vec<(Input<'b>, i8)> {
    values.clear();
    // std collects a vector into one of the same layout in place, keeping its allocation.
    values.into_iter().map(|_| unreachable!()).collect()
}

/// `agg`'s input from `rows` of `column` (none for COUNT(*)): COUNT reads only whether each
/// value is present; a text MIN or MAX reads text; the others read numbers, a dictionary's
/// gathered from its entries.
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
        WcolColumn::Utf8 {
            offsets,
            lengths,
            bytes,
            nulls,
            ..
        } if agg.held() == Some(Kind::Text) => Input::Text {
            values: TextRows {
                starts: match lengths {
                    Some(_) => &offsets[rows.clone()],
                    None => &offsets[rows.start..rows.end + 1],
                },
                lengths: lengths.map(|lengths| &lengths[rows.clone()]),
                bytes,
            },
            present: &nulls[rows],
        },
        WcolColumn::DictId {
            ids,
            nulls,
            dictionary,
            ..
        } if agg.held() == Some(Kind::Text) => match dictionary.as_entries() {
            Entries::Bytes(ends, bytes) => Input::TextDict {
                ids: &ids[rows.clone()],
                entries: TextEntries { ends, bytes },
                present: &nulls[rows],
            },
            _ => {
                return Err(format!(
                    "a {agg:?} of column {} reads numbers",
                    column.column()
                ))
            }
        },
        WcolColumn::I64 { .. } | WcolColumn::F64 { .. } if agg.held() == Some(Kind::Text) => {
            return Err(format!(
                "a {agg:?} of column {} reads numbers",
                column.column()
            ))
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
