//! The scan task's `Combine` output (`docs/scan-task.md`, step 4): each selected row of a lent
//! batch updates its group's states in its combiner, whose frames go to the reducers, one port
//! per partition.
//!
//! The batch's rows are keyed a segment at a time ([`Keyed`]): each run of one key is written
//! once, as the schema's tables store it, with its hash, and each kept row points at its run's
//! key, so a run folds into one group with one lookup. The keys are written a key part at a
//! time over the segment ([`build`]): packed when no part is a string, canonical otherwise. The combiner gives each key its group ([`Combiner::group_ids`]), then
//! updates each run's group from its kept rows' values, an aggregate at a time
//! ([`Combiner::update`]), by these rules for a row: COUNT(*) counts a row; every other
//! aggregate skips a NULL input; COUNT counts a present value; COUNT(DISTINCT)'s value is the
//! key's last part, and its state is never read: the reducer counts a pair once when its value
//! is present, so a combiner of COUNT(DISTINCT)s alone updates nothing and sends counts of 0;
//! SUM, AVG, MIN and MAX take the value plus the aggregate's offset (`SUM(c + 3)`); approx
//! distinct sketches a number, a float by its order key.
//!
//! With no key, every kept row is in the one group, of the empty key: no row is keyed, and
//! the batch is one run from its first kept row.
//!
//! Memory is fixed at open. A combiner that
//! fills mid-batch is flushed, and the batch is taken again from the scanner
//! ([`crate::tasks::scan::source::ParquetScan::lent`]) once the flush has gone: nothing is copied.
//! The scanner still owns the fused selection for the lent batch. A residual mask is kept
//! only when the batch filter ran. Resume re-reads those bits; groups die with a flush.

use std::mem::size_of;
use std::ops::Range;

use wcol_aggregate::agg::Agg;
use wcol_aggregate::combine::{CombineError, Combiner, CombinerConfig, Forwarding, Taking, Wrote};
use wcol_aggregate::schema::Schema;
use wcol_aggregate::stream::{write_header, FrameKind, HEADER_BYTES};

use crate::program::aggregates::{distinct_column, hashes_text_distinct};
use crate::program::types::check_aggregates;
use wcol_data::catalog::CatalogColumn;
use wcol_data::error::{WcolError, WcolResult};
use wcol_data::{holds_null, WcolBatch, WcolColumn};

use super::Written;
use crate::tasks::reduce::{
    aggregate_error, combiner_config, frame_bytes, key_too_long, schema, Unsupported,
};
use crate::tasks::scan::program::Combine;
use crate::tasks::scan::timings::{since, tick, Timings};

use agg_inputs::{agg_inputs, emptied, Failed};
pub(crate) use hash::{route, RowHashes, ROW_HASH_BYTES};
use keyed::Keyed;
pub use least::least_bytes;
pub(crate) use least::Least;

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
    /// Hashed when the only key part is a text value keyed by its hash
    /// (`hashes_text_distinct`).
    text: build::TextKeys,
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
pub(crate) struct CombineOutput {
    combiner: Combiner,
    inputs: Inputs,
    /// Where the lent batch's columns are, placed when it was taken.
    places: Places,
    keyed: Keyed,
    at: At,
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

/// Where a combine is in its input's batches.
#[derive(Clone, Copy)]
enum At {
    /// Between two: the next is taken from its first row.
    Between,
    /// In the lent one, which it goes on in from this row once its frames have gone.
    Stopped(usize),
    /// Past the last: after the last flush, the next port to send its End frame.
    Ending(u32),
}

/// What a combine holds for each key part and aggregate besides its keying, at most: its
/// schema's, and where a batch has its column. About 130 bytes measured.
const PART_BYTES: usize = 256;

/// What a combine of `config` keying `batch_rows` a batch holds besides its combiner's table
/// ([`Combiner::bytes_for`]): itself, its schema, its keying, and its aggregates' inputs
/// ([`Keyed::bytes`]). A scan's floor counts it.
pub fn keying_bytes(config: &CombinerConfig, batch_rows: usize) -> usize {
    let parts = config.schema.key_parts() + config.schema.aggs().len();
    size_of::<CombineOutput>() + parts * PART_BYTES + Keyed::bytes(config, batch_rows)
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
            text: match hashes_text_distinct(
                &combine.group_by,
                &combine.aggregates,
                distinct,
                catalog,
            ) {
                true => build::TextKeys::Hashed,
                false => build::TextKeys::Stored,
            },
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
    pub(crate) fn open(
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
            at: At::Between,
            frame_bytes: frame_bytes(slot_bytes),
            partitions: combine.partitions,
            port_base: 0,
            timings: Timings::default(),
            least: combine.smallest.map(Least::new),
        })
    }

    /// The bound its smallest groups put on the first key part, if they do.
    pub(crate) fn least(&self) -> Option<&Least> {
        self.least.as_ref()
    }

    pub(crate) fn ports(&self) -> u32 {
        self.partitions
    }

    pub(crate) fn port_base(&self) -> u32 {
        self.port_base
    }

    pub(crate) fn set_port_base(&mut self, base: u32) {
        self.port_base = base;
    }

    /// Exclusive nanoseconds of the combine: key, lookup, update, flush, resume.
    pub(crate) fn timings(&self) -> Timings {
        self.timings
    }

    pub(crate) fn stats(&self) -> wcol_aggregate::CombineStats {
        self.combiner.stats()
    }

    pub(crate) fn keying_stats(&self) -> KeyingStats {
        self.keyed.stats
    }

    /// The port whose frame is next: a flush's, then, once the scan has ended, each port's
    /// End frame. Ports are this computation's local partitions plus [`Self::port_base`].
    pub(crate) fn pending_port(&self) -> Option<u32> {
        let ending = match self.at {
            At::Ending(port) => Some(port).filter(|&port| port < self.partitions),
            At::Between | At::Stopped(_) => None,
        };
        self.combiner
            .next_partition()
            .or(ending)
            .map(|port| self.port_base + port)
    }

    /// Whether the lent batch has rows left to take, once the flush has gone.
    pub(crate) fn resuming(&self) -> bool {
        matches!(self.at, At::Stopped(_))
    }

    /// Take `batch`'s rows that `words` keep (all when `None`), `passed` of them. A full
    /// combiner starts a flush, and the rest waits for it: [`Self::resume`].
    pub(crate) fn take_words(
        &mut self,
        batch: &WcolBatch<'_>,
        words: Option<&[u32]>,
        passed: u64,
    ) -> WcolResult<()> {
        match self.at {
            At::Between => {}
            At::Stopped(_) => {
                return Err("a batch is taken while the last one waits to resume".into())
            }
            At::Ending(_) => return Err("a batch is taken past the last".into()),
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
    pub(crate) fn resume(&mut self, batch: &WcolBatch<'_>) -> WcolResult<()> {
        let At::Stopped(row) = self.at else {
            return Err("no batch waits to resume".into());
        };
        self.at = At::Between;
        self.go(batch, row, true)
    }

    /// Key and take `batch`'s rows from `row`, a segment at a time.
    fn go(&mut self, batch: &WcolBatch<'_>, mut row: usize, resuming: bool) -> WcolResult<()> {
        let Self {
            combiner,
            inputs,
            places,
            keyed: segment,
            at,
            timings,
            ..
        } = self;
        place(places, inputs, batch)?;
        let columns = Columns {
            batch: batch.columns,
            places,
        };
        let rows = batch.row_count;
        let mut local = match combiner.taking() {
            Taking::Local(local) => local,
            Taking::Forward(to) => {
                let stopped = forward(to, inputs, columns, segment, row..rows, timings)?;
                *at = stopped.map_or(At::Between, At::Stopped);
                return Ok(());
            }
        };
        segment.mark_runs(columns, inputs.keys.len(), row..rows);
        while row < rows {
            let started = tick();
            let end = segment.key(local.schema(), inputs, columns, row..rows)?;
            match resuming {
                true => timings.resume += since(started),
                false => timings.key += since(started),
            }
            let started = tick();
            let looked_up = segment.look_up(&mut local);
            timings.lookup += since(started);
            let started = tick();
            let stopped = looked_up
                .map_err(Failed::Combiner)
                .and_then(|()| segment.update(&mut local, &inputs.aggs, columns, row..end));
            timings.update += since(started);
            match stopped.map_err(Failed::describe)? {
                Some(stop) => {
                    if stop == row && combiner.is_empty() {
                        return Err("an empty combiner takes no row".into());
                    }
                    *at = At::Stopped(stop);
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
    pub(crate) fn close(&mut self) {
        self.combiner.close();
    }

    /// Send what the combiner holds, then end every port's stream: the scan has ended.
    pub(crate) fn end(&mut self) -> WcolResult<()> {
        if self.resuming() {
            return Err("a scan ended while its last batch waits to resume".into());
        }
        let started = tick();
        self.combiner.flush();
        self.timings.flush += since(started);
        self.at = At::Ending(0);
        Ok(())
    }

    /// Whether the next frame is read from the lent batch: forwarded rows wait for it.
    pub(crate) fn needs_rows(&self) -> bool {
        self.combiner.needs_rows()
    }

    /// Write the next frame, for `port`, into `out`: whole, or not at all when `out` has less
    /// room than a frame may need, so frames go straight from the combiner into the slot; or
    /// forwarded rows into the frame left open in `out`, the port's slot, until it closes.
    /// `batch` is the lent batch, which forwarded rows are read from.
    pub(crate) fn write(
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
        let ends = matches!(self.at, At::Ending(next) if next == local);
        if ends && self.combiner.next_partition().is_none() {
            if out.len() < HEADER_BYTES {
                return Ok(Written::Bytes(0));
            }
            write_header(out, FrameKind::End, 0);
            self.at = At::Ending(local + 1);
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
                .map_err(Failed::describe)?;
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
            Err(e) => Err(combine_error(e)),
        }
    }
}

/// Key `rows` of the lent batch's `columns` a segment at a time, a key a kept row, and forward
/// each segment's kept rows: their frames are read from the batch, still lent, so the segment's
/// keys stay until they are taken. Returns where the next segment starts, if any rows wait for
/// those frames.
fn forward(
    mut combiner: Forwarding<'_>,
    inputs: &Inputs,
    columns: Columns<'_, '_>,
    keyed: &mut Keyed,
    rows: Range<usize>,
    timings: &mut Timings,
) -> WcolResult<Option<usize>> {
    let values = agg_inputs(&mut keyed.values, &inputs.aggs, columns, 0..rows.end)
        .map_err(Failed::describe)?;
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
            .map_err(combine_error)?;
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
fn place(places: &mut Places, inputs: &Inputs, batch: &WcolBatch<'_>) -> WcolResult<()> {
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

/// The combiner's failure, as the reducer's same failure is
/// ([`crate::tasks::reduce::failure`]).
fn combine_error(error: CombineError) -> WcolError {
    match error {
        CombineError::KeyTooLong => key_too_long(),
        CombineError::Agg(why) => aggregate_error(why),
        CombineError::Flushing | CombineError::Internal(_) => {
            format!("the combiner failed: {error:?}").into()
        }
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

mod agg_inputs;
mod build;
mod hash;
mod keyed;
mod least;
#[cfg(test)]
pub(crate) mod testing;
#[cfg(test)]
mod tests;
