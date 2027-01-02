//! A scan's combiner (`docs/one-host.md`): rows' raw values folded into a table of groups,
//! and the table sent on, when full and at the end, as frames to the reducer each group
//! belongs to.
//!
//! Local aggregation is optional. [`CombineMode::PartitionForward`] sorts a lent batch's kept
//! rows by partition and writes them into Raw frames, their keys and their aggregates' inputs
//! gathered a column at a time from the batch where it lies ([`crate::raw`]): the batch stays
//! lent until its rows are taken. A partition's Raw frame stays open in its slot across
//! batches, filling until it is full, the rows' layout changes, or [`Combiner::close`] closes it:
//! a batch's rows of one partition are few when there are many partitions, and a frame of each
//! would cost its slot, its edge and its reducer's step for little. Both paths share one
//! partition order and one drain:
//! Batch → Group table → Partition order → States frame, or Batch → Partition order → Raw
//! frame. A reducer reads a Raw frame's rows as the states of groups of a row each, so it
//! applies either kind alike.
//! [`CombineMode::Adaptive`] starts local and, once its flushes' States frames take as many
//! bytes as the rows that went in would in Raw frames, switches to forwarding for the rest of
//! the scan.
//!
//! Local combining is two reductions. The scan gives a run of rows with equal keys one key
//! (`wcol-exec`'s keying), which folds the run into one group without a lookup. The table then
//! finds each key's group by hash, which folds keys that recur apart. A filling whose keys found
//! groups for under one byte in [`COMBINING`] has the next fillings append each key as a group
//! of its own, the probe skipped ([`crate::bypass`]): runs still fold, and the reducers combine
//! the rest, as they combine what several flushes send.
//!
//! Every buffer is allocated by [`Combiner::new`], [`Combiner::bytes_for`] bytes of them;
//! taking rows and draining frames never allocate. A combiner never spills: a flush is how it
//! makes room, and the reducers merge what several flushes send.
//!
//! A group's reducer is the high half of its key's hash ([`crate::key::Fold`]), which the scan
//! makes with the key, so every scan of a job sends a group to the same one. Frames carry the
//! hash on, and tables index by bits the reducer does not choose by, so a reducer's groups do
//! not crowd its table's slots.

use crate::agg::{AggError, Input, Kept, Runs};
use crate::bypass::{self, Intake};
use crate::columns::Widths;
use crate::frame;
use crate::pack::Packing;
use crate::partitions;
use crate::raw::{self, Shape};
use crate::schema::{group_hash, Schema};
use crate::stream::{HEADER_BYTES, MAX_FRAME};
use crate::table::{self, clear, group, Bytes, GroupTable, KeyBatch, TableMemory};
use crate::{filled, ConfigError, Invalid};
use core::mem::take;

mod config;
mod drain;

pub use config::{CombineError, CombineMode, CombineStats, CombinerConfig, Route};
pub use drain::Wrote;
use drain::{Flush, Forward, Open};

/// Forward from open unless there is no GROUP BY, or the aggregates cannot go in a Raw frame
/// ([`raw::sends`]): one group always combines, and held states stay on the local path.
fn can_forward(c: &CombinerConfig) -> bool {
    c.schema.key_parts() > 0 && raw::sends(c.schema.aggs())
}

fn starts_forward(c: &CombinerConfig) -> bool {
    c.mode == CombineMode::PartitionForward && can_forward(c)
}

fn may_switch(c: &CombinerConfig) -> bool {
    c.mode == CombineMode::Adaptive && can_forward(c)
}

/// Switch when flushed groups' States frames took at least the bytes the rows that produced
/// them would take in Raw frames, after this many input rows: a group's states are often
/// wider than a row's inputs, so local combining that halves the rows can still send more.
/// A single table-full of unique keys is not enough: Q33's first flush looks unique even
/// though the scan as a whole compresses.
#[cfg(test)]
const ADAPT_WINDOW: u64 = 32;
#[cfg(not(test))]
const ADAPT_WINDOW: u64 = 1 << 18;

/// A filling whose keys found groups for under one byte in this many has the next fillings
/// append ([`crate::bypass`]): a twentieth. A key the table finds saves a pair the reducer would
/// otherwise take, but a probe costs every key that reaches the table, and runs, folded before
/// it, take most repeats.
pub(crate) const COMBINING: u64 = 20;

pub struct Combiner {
    common: Common,
    mode: Mode,
}

/// What a combiner has however it sends rows on.
struct Common {
    config: CombinerConfig,
    /// Rows that passed the filter since the last frame.
    passed: u64,
    /// Each sorted item's partition: a group id's, or a forwarded row's by its place.
    partition: Box<[u32]>,
    /// The items, group ids or batch rows, in partition order.
    order: Box<[u32]>,
    /// Once sorted, where each partition's run of `order` ends ([`partitions::sort`]).
    ends: Box<[u32]>,
    /// How a Raw frame's inputs are laid out, for the forwarded rows it holds, or for those
    /// Adaptive weighs.
    shape: Shape,
    stats: CombineStats,
}

/// How a combiner sends rows on: [`CombineMode`] says which it opens with, and Adaptive goes
/// from the first to the second, once.
#[expect(
    clippy::large_enum_variant,
    reason = "a scan has one, which moves once at most"
)]
enum Mode {
    Local(Local),
    Forward(Forward),
}

/// Local combining: rows fold into a table of groups.
struct Local {
    table: GroupTable,
    /// How this filling finds keys' groups, and what finding them saved.
    intake: Intake,
    /// One group's row, read out of the table on its way into the frame.
    row: Box<[u64]>,
    /// The table's frames waiting to be taken; `None` while filling.
    drain: Option<Flush>,
    /// What decides whether to forward from here on, for a combiner that may.
    adapt: Option<Adapt>,
    /// The frames forwarding would leave open: allocated at open, as everything is.
    open: Box<[Option<Open>]>,
}

/// Adaptive's count of what local combining saves.
#[derive(Default)]
struct Adapt {
    /// The rows this filling applied.
    rows: u64,
    /// The bytes of States frames its flush has sent.
    sent: u64,
    /// The rows of the fillings weighed.
    weighed: u64,
    /// The bytes Raw frames of those rows would take, less those their States frames took.
    saved: i64,
}

impl Adapt {
    /// Weigh the filling just flushed, of `groups`, and start the next: whether rows go forward
    /// from here on, local combining having saved no bytes over [`ADAPT_WINDOW`] rows. A Raw row
    /// takes a group's key, hash and offset, the flushed groups' on average, and `inputs` bytes
    /// in place of `states`.
    fn weigh(&mut self, groups: usize, states: usize, inputs: usize) -> bool {
        let (rows, sent) = (take(&mut self.rows), take(&mut self.sent));
        let keyed = (sent / groups as u64).saturating_sub(states as u64);
        let raw = rows.saturating_mul(keyed + inputs as u64);
        self.weighed += rows;
        self.saved = self.saved.saturating_add(raw as i64 - sent as i64);
        self.weighed >= ADAPT_WINDOW && self.saved <= 0
    }
}

/// How a combiner takes a batch's rows, for its caller to match once a batch: it stays so
/// until a flush's last frame is taken ([`Combiner::next_frame_into`]).
pub enum Taking<'c> {
    /// Keys to groups, then rows into their groups.
    Local(Combining<'c>),
    /// Rows as they are, skipping the table's hash probe.
    Forward(Forwarding<'c>),
}

/// A combiner that combines locally.
pub struct Combining<'c> {
    common: &'c mut Common,
    local: &'c mut Local,
}

/// The groups a filling gave a batch's leading keys ([`Combining::group_ids`]). While it is held
/// nothing else reaches the combiner, so no flush comes between the ids and the rows they are
/// for; and [`KeyGroups::update`] takes it, so rows update their groups once.
///
/// ```
/// use wcol_aggregate::combine::{Combining, KeyRows};
/// fn once(mut combiner: Combining, rows: KeyRows) {
///     let groups = combiner.group_ids(&[], &[], &[], &mut []).unwrap();
///     groups.update(rows, &[]).unwrap();
/// }
/// ```
///
/// Twice does not compile:
///
/// ```compile_fail,E0382
/// use wcol_aggregate::combine::{Combining, KeyRows};
/// fn twice(mut combiner: Combining, rows: KeyRows) {
///     let groups = combiner.group_ids(&[], &[], &[], &mut []).unwrap();
///     groups.update(rows, &[]).unwrap();
///     groups.update(rows, &[]).unwrap();
/// }
/// ```
///
/// Nor does a flush, or anything else of the combiner's, in between:
///
/// ```compile_fail,E0499
/// use wcol_aggregate::combine::{Combiner, KeyRows, Taking};
/// fn flushed(combiner: &mut Combiner, rows: KeyRows) {
///     if let Taking::Local(mut local) = combiner.taking() {
///         let groups = local.group_ids(&[], &[], &[], &mut []).unwrap();
///         combiner.flush();
///         groups.update(rows, &[]).unwrap();
///     }
/// }
/// ```
#[must_use]
pub struct KeyGroups<'a> {
    common: &'a mut Common,
    local: &'a mut Local,
    /// Key `k`'s group.
    ids: &'a [u32],
}

/// A batch's kept rows by key, as a scan keys them: key `k`'s are those from batch row
/// `heads[k]` up to the next key's head, the last's up to `end`, whose bit in `kept` is set. The
/// inputs' row `i` is batch row `start + i`, and no row before the first head is kept.
#[derive(Clone, Copy)]
pub struct KeyRows<'a> {
    pub heads: &'a [u32],
    pub kept: &'a [u32],
    pub start: usize,
    pub end: usize,
}

/// A combiner that forwards rows.
pub struct Forwarding<'c> {
    common: &'c mut Common,
    forward: &'c mut Forward,
}

/// A lent batch's rows to forward, borrowed from the scan until their frames are taken.
#[derive(Clone, Copy)]
pub struct Forwarded<'a> {
    /// The batch's keys, as the schema's tables store them ([`Schema::packing`]): key `k` is
    /// `keys[key_offsets[k]..key_offsets[k + 1]]`, and its hash `hashes[k]`
    /// ([`crate::schema::key_hash`]).
    pub key_offsets: &'a [u32],
    pub keys: &'a [u8],
    pub hashes: &'a [u64],
    /// Each batch row's key.
    pub refs: &'a [u32],
    /// Each aggregate's input, in the schema's order, indexed by batch row, and the constant
    /// its values add.
    pub inputs: &'a [(Input<'a>, i8)],
}

impl Forwarded<'_> {
    /// Key `k`, as the schema's tables store it.
    fn key(&self, k: usize) -> Option<&[u8]> {
        let (start, end) = (*self.key_offsets.get(k)?, *self.key_offsets.get(k + 1)?);
        self.keys.get(start as usize..end as usize)
    }
}

/// A frame's payload bytes, after the config's checks.
fn payload(c: &CombinerConfig) -> Result<usize, ConfigError> {
    let s = &c.schema;
    let invalid = |what| Err(ConfigError::Invalid(what));
    if c.partitions == 0 {
        return invalid(Invalid::Partitions);
    }
    if !(frame::least_bytes(s)..=MAX_FRAME).contains(&c.frame_bytes) {
        return invalid(Invalid::FrameBytes);
    }
    let payload = c.frame_bytes - HEADER_BYTES;
    if c.key_bytes < s.max_key_bytes_in(payload) {
        return invalid(Invalid::KeyBytes);
    }
    if c.sketch_bytes < s.max_sketch_bytes() {
        return invalid(Invalid::SketchBytes);
    }
    Ok(payload)
}

impl Combiner {
    /// The bytes [`Combiner::new`] allocates for `config`, or why it would fail.
    pub fn bytes_for(config: &CombinerConfig) -> Result<usize, ConfigError> {
        payload(config)?;
        let (s, rw) = (&config.schema, config.schema.row_words());
        let shape = Shape::bytes_for(s.aggs().len());
        let open = (config.partitions as usize).checked_mul(size_of::<Option<Open>>());
        let table = match starts_forward(config) {
            true => 0,
            false => table::bytes_for(
                config.table(),
                s.columns().group_bytes(Widths::Widest),
                s.packing(),
            )?,
        };
        (|| {
            let ids = config
                .groups
                .checked_mul(2)?
                .checked_add(config.partitions as usize + 1)?
                .checked_mul(4)?;
            // A table comes with its list of columns, and a group's row to read out of it.
            let beside = match table {
                0 => 0,
                _ => rw.checked_mul(8)?.checked_add(s.columns().heap_bytes())?,
            };
            table
                .checked_add(ids)?
                .checked_add(beside)?
                .checked_add(shape)?
                .checked_add(open?)
        })()
        .ok_or(ConfigError::TooLarge)
    }

    pub fn new(config: CombinerConfig) -> Result<Self, ConfigError> {
        Self::bytes_for(&config)?;
        let schema = &config.schema;
        let open = filled(config.partitions as usize, None)?;
        let mode = match starts_forward(&config) {
            true => Mode::Forward(Forward::new(open)),
            false => Mode::Local(Local {
                table: GroupTable::new(
                    config.table(),
                    (schema.columns(), Widths::Widest),
                    schema.packing(),
                )?,
                intake: Intake::FIRST,
                row: filled(schema.row_words(), 0)?,
                drain: None,
                adapt: may_switch(&config).then(Adapt::default),
                open,
            }),
        };
        let common = Common {
            passed: 0,
            partition: filled(config.groups, 0)?,
            order: filled(config.groups, 0)?,
            ends: filled(config.partitions as usize + 1, 0)?,
            shape: Shape::new(schema.aggs().len())?,
            stats: CombineStats::default(),
            config,
        };
        Ok(Self { common, mode })
    }

    /// The partials' schema: what the reducers read.
    pub fn schema(&self) -> &Schema {
        &self.common.config.schema
    }

    /// How rows are taken, for this batch.
    pub fn taking(&mut self) -> Taking<'_> {
        let common = &mut self.common;
        match &mut self.mode {
            Mode::Local(local) => Taking::Local(Combining { common, local }),
            Mode::Forward(forward) => Taking::Forward(Forwarding { common, forward }),
        }
    }

    /// Whether rows skip the table's hash probe: each goes into a Raw frame.
    #[cfg(feature = "test-support")]
    pub fn forwarding(&self) -> bool {
        matches!(self.mode, Mode::Forward(_))
    }

    /// Rows applied, groups inserted vs updated, bytes of frames sent, table flushes, and the
    /// table's bytes.
    pub fn stats(&self) -> CombineStats {
        match &self.mode {
            Mode::Local(local) => CombineStats {
                table: self.common.table_memory(&local.table),
                ..self.common.stats
            },
            Mode::Forward(_) => self.common.stats,
        }
    }

    /// Count `rows` that passed the filter: the next flush's first frame carries them.
    pub fn pass(&mut self, rows: u64) {
        self.common.passed += rows;
    }

    /// Whether the table holds no groups, no frames wait, and none is open.
    pub fn is_empty(&self) -> bool {
        match &self.mode {
            Mode::Local(local) => local.table.is_empty() && local.drain.is_none(),
            Mode::Forward(forward) => forward.is_empty(),
        }
    }

    /// The partition `key`, as the schema's tables store it, goes to, as every scan of the job
    /// sends it.
    #[cfg(feature = "test-support")]
    pub fn partition(&self, key: &[u8]) -> u32 {
        let config = &self.common.config;
        let hash = crate::schema::key_hash(&config.schema, key);
        Router::of(config).partition(hash, || key)
    }

    /// Start sending the table on: take frames with [`Combiner::next_frame_into`]. An empty
    /// combiner sends nothing, its passed rows dropped. Forwarding closes its open frames
    /// ([`Combiner::close`]). While frames of an earlier flush or close wait, this starts
    /// nothing, and is no error, as taking rows then is: the caller takes those frames first.
    pub fn flush(&mut self) {
        match &mut self.mode {
            Mode::Local(local) => local.flush(&mut self.common),
            Mode::Forward(forward) => forward.close(),
        }
    }

    /// Start closing the Raw frames left open for more forwarded rows: take them with
    /// [`Combiner::next_frame_into`], lending each its partition's slot. A scan that waits
    /// for work closes them, so rows that joined one are not held back while it waits, and one
    /// that ends does ([`Combiner::flush`]). While frames wait, this starts nothing, as a flush
    /// then does not. Local combining leaves none open.
    pub fn close(&mut self) {
        match &mut self.mode {
            Mode::Local(_) => {}
            Mode::Forward(forward) => forward.close(),
        }
    }
}

impl Forwarding<'_> {
    /// [`Combiner::schema`].
    pub fn schema(&self) -> &Schema {
        &self.common.config.schema
    }

    /// [`Combiner::needs_rows`].
    pub fn needs_rows(&self) -> bool {
        self.forward.needs_rows()
    }

    /// Forward `rows`' batch rows `kept`, in batch order, in Raw frames: sort them by
    /// partition, and put them in their frames with [`Combiner::next_frame_into`], lending `rows`
    /// again for each, until [`Combiner::next_partition`] is `None`. Returns the first row not
    /// taken, `None` when every one was: the caller forwards the rest once they are put.
    pub fn forward(&mut self, rows: &Forwarded, kept: &[u32]) -> Result<Option<u32>, CombineError> {
        let c = &mut *self.common;
        if self.forward.busy() {
            return Err(CombineError::Flushing);
        }
        c.check_keys(rows.key_offsets)?;
        let ends = rows.key_offsets.last().map(|&end| end as usize);
        if rows.key_offsets.len() != rows.hashes.len() + 1 || ends > Some(rows.keys.len()) {
            return Err(CombineError::Internal("a key and a hash for each key"));
        }
        if kept.is_empty() {
            return Ok(None);
        }
        // The one input check, and the frames' layout: writing them then depends on no value.
        let schema = &c.config.schema;
        c.shape
            .fill(schema.aggs(), rows.inputs)
            .map_err(CombineError::Agg)?;
        let router = Router::of(&c.config);
        let n = kept.len().min(c.partition.len());
        for (slot, &row) in c.partition[..n].iter_mut().zip(kept) {
            let k = *rows
                .refs
                .get(row as usize)
                .ok_or(CombineError::Internal("a forwarded row past its batch"))?;
            let hash = *rows
                .hashes
                .get(k as usize)
                .ok_or(CombineError::Internal("a forwarded row without a key"))?;
            *slot = router.partition(hash, || rows.key(k as usize).expect("keys checked"));
        }
        partitions::count(&c.partition[..n], &mut c.ends);
        partitions::sort(
            &c.partition[..n],
            kept[..n].iter().copied(),
            &mut c.order,
            &mut c.ends,
        );
        c.stats.flushes += 1;
        c.stats.inserted += n as u64;
        c.stats.rows += n as u64;
        // Passed rows go on the next frame to close.
        self.forward.sorted(n, partitions::at(&c.ends, 0));
        Ok(kept.get(n).copied())
    }
}

impl Combining<'_> {
    /// [`Combiner::schema`].
    pub fn schema(&self) -> &Schema {
        &self.common.config.schema
    }

    /// The group of each key, held in `ids`, key `i` being
    /// `keys[key_offsets[i]..key_offsets[i + 1]]`, as the schema's tables store it
    /// ([`Schema::packing`]), and its hash `hashes[i]` ([`crate::schema::key_hash`]): the offsets
    /// need not start at 0, so a batch resumes at row `k` with `key_offsets[k..]` and
    /// `hashes[k..]`. New groups are inserted with every state empty. The leading keys have groups:
    /// fewer than all when the table is full, and the caller then updates those rows, flushes and
    /// asks again for the rest.
    ///
    /// Offsets that are no keys' are `Internal` or `KeyTooLong`, never a panic: ones that go
    /// backwards, give a key another length than the schema packs or holds, or end past `keys`.
    /// Offsets that pass those checks and are still not the keys' cannot be told from keys: they
    /// group other bytes, a wrong answer.
    pub fn group_ids<'a>(
        &'a mut self,
        key_offsets: &[u32],
        keys: &[u8],
        hashes: &[u64],
        ids: &'a mut [u32],
    ) -> Result<KeyGroups<'a>, CombineError> {
        let (c, local) = (&mut *self.common, &mut *self.local);
        if local.drain.is_some() {
            return Err(CombineError::Flushing);
        }
        c.check_keys(key_offsets)?;
        // The offsets do not go backwards, so the last bounds them all.
        if key_offsets
            .last()
            .is_some_and(|&end| end as usize > keys.len())
        {
            return Err(CombineError::Internal("key offsets past the keys' bytes"));
        }
        let n = key_offsets.len().saturating_sub(1);
        if hashes.len() < n {
            return Err(CombineError::Internal("a hash for each key"));
        }
        if ids.len() < n {
            return Err(CombineError::Internal("an id for each key"));
        }
        let table = &mut local.table;
        let before = table.len();
        let batch = KeyBatch {
            offsets: key_offsets,
            bytes: keys,
            hashes,
        };
        let (grouped, _) = group(table, batch, &mut ids[..n]);
        let inserted = table.len() - before;
        c.stats.inserted += inserted as u64;
        c.stats.updated += (grouped - inserted) as u64;
        match &mut local.intake {
            Intake::ByKey { .. } if grouped == 0 => {}
            Intake::ByKey { brought, saved } => {
                let fixed = bypass::fixed(c.config.schema.row_words());
                let (b, s) = bypass::took(&key_offsets[..=grouped], &ids[..grouped], before, fixed);
                (*brought, *saved) = (*brought + b, *saved + s);
            }
            Intake::Append { .. } => c.stats.appended += grouped as u64,
        }
        table.fill_states();
        Ok(KeyGroups {
            common: c,
            local,
            ids: &ids[..grouped],
        })
    }
}

impl<'a> KeyGroups<'a> {
    /// How many leading keys have groups.
    pub fn count(&self) -> usize {
        self.ids.len()
    }

    /// The groups of runs whose keys recur, run `r`'s key `keys[r]` being one with a group, which
    /// takes its place: [`KeyGroups::update`] then takes a head for each run, not each key.
    pub fn by_run(self, keys: &'a mut [u32]) -> Self {
        for key in keys.iter_mut() {
            *key = self.ids[*key as usize];
        }
        Self { ids: keys, ..self }
    }

    /// Update every aggregate of each key's group with its kept rows' values of `inputs`, `rows`
    /// having a head for each key with a group: each aggregate's, in the schema's order, and the
    /// constant added to its values
    /// ([`crate::columns::Columns::update`]). Returns how many leading rows were applied, each
    /// wholly: fewer than all when the held states' arena is full, the rest untouched; the
    /// caller then flushes, and asks for the rest's ids again. An error is terminal: the
    /// batch's earlier rows were applied. When every aggregate is a COUNT(DISTINCT), rows
    /// update nothing ([`Schema::counts_only`]).
    pub fn update(self, rows: KeyRows, inputs: &[(Input, i8)]) -> Result<usize, CombineError> {
        let (c, local) = (self.common, self.local);
        let aggs = c.config.schema.aggs();
        if inputs.len() != aggs.len() {
            return Err(CombineError::Internal("an input for each aggregate"));
        }
        if self.ids.len() != rows.heads.len() {
            return Err(CombineError::Internal("a head for each key with a group"));
        }
        let runs = Runs {
            groups: self.ids,
            heads: rows.heads,
            kept: Kept::Bits(rows.kept),
            start: rows.start,
            end: rows.end,
        };
        // The Raw layout the rows would take forwarded, which Adaptive weighs at the flush. The
        // filling's first update's stands for the filling: a column keeps its kind through a
        // scan, so only a presence byte a row can differ, and filling once spares each update a
        // pass over its presence.
        if local.adapt.as_ref().is_some_and(|adapt| adapt.rows == 0) {
            c.shape.fill(aggs, inputs).map_err(CombineError::Agg)?;
        }
        let (states, arena) = local.table.states_mut();
        // Held states first: they may not fit, and then the other aggregates take the same rows.
        let n = match aggs.iter().any(|agg| agg.held().is_some()) {
            true => {
                let max_text = c.config.schema.max_text();
                let taken = states.update_held(arena, runs, inputs, max_text);
                taken.map_err(|why| match why {
                    AggError::TooLong => CombineError::TextTooLong(max_text),
                    why => CombineError::Agg(why),
                })?
            }
            false => runs.len(),
        };
        let runs = runs.upto(n);
        if !c.config.schema.counts_only() {
            states.update(runs, inputs).map_err(CombineError::Agg)?;
        }
        let rows = runs.kept_count(0..runs.len());
        c.stats.rows += rows;
        if let Some(adapt) = &mut local.adapt {
            adapt.rows += rows;
        }
        Ok(runs.len())
    }
}

impl Common {
    /// `table`'s bytes, with the partition sort's two ids a group.
    fn table_memory(&self, table: &GroupTable) -> TableMemory {
        let schema = &self.config.schema;
        let mut memory = table::memory(table, schema.key_fixed());
        memory.order = Bytes {
            allocated: 4 * (self.partition.len() + self.order.len()) as u64,
            live: 8 * memory.groups,
        };
        memory
    }

    /// Every key as the schema's tables store it: packed at the packing's length, else
    /// `Internal`; canonical within a frame of the config's, else `KeyTooLong`, or `Internal`
    /// for offsets that go backwards, which are no keys at all.
    fn check_keys(&self, key_offsets: &[u32]) -> Result<(), CombineError> {
        let schema = &self.config.schema;
        if let Packing::Fixed(fixed) = schema.packing() {
            let len = fixed.key_len() as u32;
            let unpacked = Err(CombineError::Internal("a key not packed as the schema's"));
            // Offsets that pass `u32::MAX` and start again also differ by `len` in 32 bits, but
            // end short of where the keys do: one check a batch, not one a key.
            if let [first, rest @ .., last] = key_offsets {
                let bytes = (rest.len() as u64 + 1) * u64::from(len);
                if u64::from(*last) != u64::from(*first) + bytes {
                    return unpacked;
                }
            }
            return match key_offsets
                .windows(2)
                .all(|w| w[1].wrapping_sub(w[0]) == len)
            {
                true => Ok(()),
                false => unpacked,
            };
        }
        let longest = schema.max_key_bytes_in(self.config.frame_bytes - HEADER_BYTES) as u64;
        // In 64 bits an offset before the one it follows wraps to a length no key has, so one
        // pass finds both faults, and only a batch that fails is read again to tell them apart.
        match key_offsets
            .windows(2)
            .all(|w| u64::from(w[1]).wrapping_sub(u64::from(w[0])) <= longest)
        {
            true => Ok(()),
            false if key_offsets.is_sorted() => Err(CombineError::KeyTooLong),
            false => Err(CombineError::Internal("key offsets out of order")),
        }
    }
}

impl Local {
    /// Start sending the table on ([`Combiner::flush`]).
    fn flush(&mut self, c: &mut Common) {
        if self.drain.is_some() {
            return;
        }
        let passed = take(&mut c.passed);
        let (table, n) = (&self.table, self.table.len());
        if n == 0 {
            return;
        }
        c.stats.flushes += 1;
        let router = Router::of(&c.config);
        for (id, slot) in c.partition[..n].iter_mut().enumerate() {
            *slot = router.partition(table.hash(id), || table.key(id));
        }
        partitions::count(&c.partition[..n], &mut c.ends);
        partitions::sort(&c.partition[..n], 0..n as u32, &mut c.order, &mut c.ends);
        self.drain = Some(Flush::sorted(n, partitions::at(&c.ends, 0), passed));
    }

    /// Empty the table, whose `groups` a flush sent, for the next filling. Returns what forwards
    /// in its place from here on, if Adaptive finds that combining no longer pays.
    fn refill(&mut self, c: &mut Common, groups: usize) -> Option<Forward> {
        self.intake = bypass::next(self.intake, COMBINING);
        clear(&mut self.table, self.intake.find());
        let states = 8 * c.config.schema.row_words();
        let adapt = self.adapt.as_mut()?;
        if !adapt.weigh(groups, states, c.shape.row_bytes()) {
            return None;
        }
        c.stats.table = c.table_memory(&self.table);
        Some(Forward::new(take(&mut self.open)))
    }
}

/// Each of `rows`' batch rows' key, as `schema` stores it, and its hash.
fn keyed<'a>(schema: &Schema, rows: &Forwarded<'a>) -> impl Fn(u32) -> (&'a [u8], u64) + 'a {
    let Forwarded {
        key_offsets,
        keys,
        hashes,
        refs,
        ..
    } = *rows;
    // A packed key's place follows from its number ([`Combiner::check_keys`]).
    let packed = match schema.packing() {
        Packing::Fixed(fixed) => Some((key_offsets[0] as usize, fixed.key_len())),
        Packing::Canonical => None,
    };
    // Called a row at a time where keys are written, so it is inlined there.
    #[inline(always)]
    move |row| {
        let k = refs[row as usize] as usize;
        let key = match packed {
            Some((first, len)) => &keys[first + k * len..][..len],
            None => &keys[key_offsets[k] as usize..key_offsets[k + 1] as usize],
        };
        (key, hashes[k])
    }
}

/// How a combiner routes a key to its partition, decided once for its keys: by the key's hash,
/// or, a pair under [`Route::Group`], by its group's.
#[derive(Clone, Copy)]
struct Router<'c> {
    partitions: u32,
    /// The schema of the pairs that go by their group's hash.
    groups: Option<&'c Schema>,
}

impl<'c> Router<'c> {
    fn of(c: &'c CombinerConfig) -> Self {
        let groups = matches!(c.route, Route::Group) && c.schema.pairs();
        Self {
            partitions: c.partitions,
            groups: groups.then_some(&c.schema),
        }
    }

    /// The partition of the key whose hash is `hash`, `key` giving it as the schema's tables
    /// store it, its group's hash folded here.
    fn partition<'k>(self, hash: u64, key: impl FnOnce() -> &'k [u8]) -> u32 {
        let hash = match self.groups {
            Some(schema) => group_hash(schema, key()),
            None => hash,
        };
        route(hash, self.partitions)
    }
}

/// Multiply-shift: the hash's high half, spread evenly over `partitions`.
pub fn route(hash: u64, partitions: u32) -> u32 {
    (((hash >> 32) * u64::from(partitions)) >> 32) as u32
}

#[cfg(test)]
mod tests;
