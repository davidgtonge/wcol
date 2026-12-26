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

use crate::agg::{Input, Runs};
use crate::bypass::{self, Intake};
use crate::columns::Widths;
use crate::frame;
use crate::pack::Packing;
use crate::raw::{self, Shape};
use crate::schema::{group_hash, key_hash, Schema};
use crate::stream::{HEADER_BYTES, MAX_FRAME};
use crate::table::{self, group, Bytes, GroupTable, KeyBatch, TableMemory};
use crate::{filled, ConfigError, Invalid};

mod config;
mod drain;

pub use config::{CombineError, CombineMode, CombineStats, CombinerConfig, Route};
pub use drain::Wrote;
use drain::{Drain, Open, Source};

/// Forward from open unless there is no GROUP BY, or the aggregates cannot go in a Raw frame
/// ([`raw::sends`]): one group always combines, and held states stay on the local path.
fn can_forward(c: &CombinerConfig) -> bool {
    c.schema.key_parts() > 0 && raw::sends(c.schema.aggs())
}

fn starts_forward(c: &CombinerConfig) -> bool {
    c.mode == CombineMode::PartitionForward && can_forward(c)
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
    config: CombinerConfig,
    /// The local-combining scratch pad; absent while forwarding, which sorts lent rows by
    /// partition and writes them into Raw frames, skipping the table.
    table: Option<GroupTable>,
    /// Rows that passed the filter since the last frame.
    passed: u64,
    /// Each sorted item's partition: a group id's, or a forwarded row's by its place.
    partition: Box<[u32]>,
    /// The items, group ids or batch rows, in partition order.
    order: Box<[u32]>,
    /// Once sorted, the end of each partition's run in `order`: one more than the partitions.
    starts: Box<[u32]>,
    /// Frames waiting to be taken; `None` while filling.
    drain: Drain,
    /// One group's row, read out of the table on its way into the frame.
    row: Box<[u64]>,
    /// How a Raw frame's inputs are laid out, for the forwarded rows it holds.
    shape: Shape,
    /// Each partition's Raw frame left open in its slot, if any.
    open: Box<[Option<Open>]>,
    stats: CombineStats,
    /// How this filling finds keys' groups, and what finding them saved.
    intake: Intake,
    /// The rows applied at the last flush, so Adaptive sees this filling's rows.
    adapt_seen: u64,
    adapt_in: u64,
    /// The bytes Raw frames of the rows flushed would take, less those their States frames took.
    adapt_saved: i64,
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

/// A counting sort of `items` by `partition`, item `j`'s, into `order`, keeping their order
/// within each partition. Afterwards `starts[p]` is the end of partition `p`'s run.
fn sort_by_partition(
    partition: &[u32],
    items: impl Iterator<Item = u32>,
    order: &mut [u32],
    starts: &mut [u32],
) {
    starts.fill(0);
    for &p in partition {
        starts[p as usize + 1] += 1;
    }
    for p in 1..starts.len() {
        starts[p] += starts[p - 1];
    }
    for (&p, item) in partition.iter().zip(items) {
        order[starts[p as usize] as usize] = item;
        starts[p as usize] += 1;
    }
}

/// The partition whose run holds `order[next]`.
fn run_at(starts: &[u32], next: usize) -> u32 {
    starts.partition_point(|&end| end as usize <= next) as u32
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
            let columns = if table > 0 {
                s.columns().heap_bytes()
            } else {
                0
            };
            table
                .checked_add(ids)?
                .checked_add(rw.checked_mul(8)?)?
                .checked_add(columns)?
                .checked_add(shape)?
                .checked_add(open?)
        })()
        .ok_or(ConfigError::TooLarge)
    }

    pub fn new(config: CombinerConfig) -> Result<Self, ConfigError> {
        Self::bytes_for(&config)?;
        let rw = config.schema.row_words();
        let table = match starts_forward(&config) {
            true => None,
            false => Some(GroupTable::new(
                config.table(),
                (config.schema.columns(), Widths::Widest),
                config.schema.packing(),
            )?),
        };
        Ok(Self {
            table,
            passed: 0,
            partition: filled(config.groups, 0)?,
            order: filled(config.groups, 0)?,
            starts: filled(config.partitions as usize + 1, 0)?,
            drain: Drain::None,
            row: filled(rw, 0)?,
            shape: Shape::new(config.schema.aggs().len())?,
            open: filled(config.partitions as usize, None)?,
            stats: CombineStats::default(),
            intake: Intake::FIRST,
            adapt_seen: 0,
            adapt_in: 0,
            adapt_saved: 0,
            config,
        })
    }

    /// The partials' schema: what the reducers read.
    pub fn schema(&self) -> &Schema {
        &self.config.schema
    }

    /// Whether rows skip the table's hash probe: each goes into a Raw frame.
    pub fn forwarding(&self) -> bool {
        self.table.is_none()
    }

    /// Rows applied, groups inserted vs updated, bytes of frames sent, table flushes, and the
    /// table's bytes.
    pub fn stats(&self) -> CombineStats {
        match &self.table {
            Some(table) => CombineStats {
                table: self.table_memory(table),
                ..self.stats
            },
            None => self.stats,
        }
    }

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

    /// Count `rows` that passed the filter: the next flush's first frame carries them.
    pub fn pass(&mut self, rows: u64) {
        self.passed += rows;
    }

    /// Forward `rows`' batch rows `kept`, in batch order, in Raw frames: sort them by
    /// partition, and put them in their frames with [`Self::next_frame_into`], lending `rows`
    /// again for each, until [`Self::next_partition`] is `None`. Returns the first row not
    /// taken, `None` when every one was: the caller forwards the rest once they are put.
    pub fn forward(&mut self, rows: &Forwarded, kept: &[u32]) -> Result<Option<u32>, CombineError> {
        if self.drain.busy() {
            return Err(CombineError::Flushing);
        }
        if !self.forwarding() {
            return Err(CombineError::Internal("forward is for forwarding"));
        }
        self.check_keys(rows.key_offsets)?;
        let ends = rows.key_offsets.last().map(|&end| end as usize);
        if rows.key_offsets.len() != rows.hashes.len() + 1 || ends > Some(rows.keys.len()) {
            return Err(CombineError::Internal("a key and a hash for each key"));
        }
        if kept.is_empty() {
            return Ok(None);
        }
        // The one input check, and the frames' layout: writing them then depends on no value.
        let schema = &self.config.schema;
        self.shape
            .fill(schema.aggs(), rows.inputs)
            .map_err(CombineError::Agg)?;
        let router = Router::of(&self.config);
        let n = kept.len().min(self.partition.len());
        for (slot, &row) in self.partition[..n].iter_mut().zip(kept) {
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
        sort_by_partition(
            &self.partition[..n],
            kept[..n].iter().copied(),
            &mut self.order,
            &mut self.starts,
        );
        self.stats.flushes += 1;
        self.stats.inserted += n as u64;
        self.stats.rows += n as u64;
        // Passed rows go on the next frame to close.
        self.drain = Drain::Frames {
            source: Source::Forwarded,
            next: 0,
            end: n,
            partition: run_at(&self.starts, 0),
            passed: 0,
        };
        Ok(kept.get(n).copied())
    }

    /// The group of each key into `ids`, key `i` being `keys[key_offsets[i]..key_offsets[i + 1]]`,
    /// as the schema's tables store it ([`Schema::packing`]), and its hash `hashes[i]`
    /// ([`crate::schema::key_hash`]): the offsets need not start at 0, so a
    /// batch resumes at row `k` with `key_offsets[k..]` and `hashes[k..]`. New
    /// groups are inserted with every state empty. Returns how many leading keys have
    /// ids: fewer than all when the table is full, and the caller then updates those rows, flushes
    /// and asks again for the rest. Ids stay a group's until the next flush.
    ///
    /// Offsets that are no keys' are `Internal` or `KeyTooLong`, never a panic: ones that go
    /// backwards, give a key another length than the schema packs or holds, or end past `keys`.
    /// Offsets that pass those checks and are still not the keys' cannot be told from keys: they
    /// group other bytes, a wrong answer.
    pub fn group_ids(
        &mut self,
        key_offsets: &[u32],
        keys: &[u8],
        hashes: &[u64],
        ids: &mut [u32],
    ) -> Result<usize, CombineError> {
        if self.drain.busy() {
            return Err(CombineError::Flushing);
        }
        self.check_keys(key_offsets)?;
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
        let Some(table) = self.table.as_mut() else {
            return Err(CombineError::Internal("group ids are for local combining"));
        };
        let before = table.len();
        let batch = KeyBatch {
            offsets: key_offsets,
            bytes: keys,
            hashes,
        };
        let (grouped, _) = group(table, batch, &mut ids[..n]);
        let inserted = table.len() - before;
        self.stats.inserted += inserted as u64;
        self.stats.updated += (grouped - inserted) as u64;
        match &mut self.intake {
            Intake::ByKey { .. } if grouped == 0 => {}
            Intake::ByKey { brought, saved } => {
                let fixed = bypass::fixed(self.config.schema.row_words());
                let (b, s) = bypass::took(&key_offsets[..=grouped], &ids[..grouped], before, fixed);
                (*brought, *saved) = (*brought + b, *saved + s);
            }
            Intake::Append { .. } => self.stats.appended += grouped as u64,
        }
        table.fill_states();
        Ok(grouped)
    }

    /// Update every aggregate of each of `runs`' group with its kept rows' values of `inputs`:
    /// each aggregate's, in the schema's order, and the constant added to its values
    /// ([`crate::columns::Columns::update`]). Returns how many leading rows were applied, each
    /// wholly: fewer than all when the held states' arena is full, the rest untouched; the
    /// caller then flushes, and asks for the rest's ids again. An error is terminal: the
    /// batch's earlier rows were applied. When every aggregate is a COUNT(DISTINCT), rows
    /// update nothing ([`Schema::counts_only`]).
    pub fn update(&mut self, runs: Runs, inputs: &[(Input, i8)]) -> Result<usize, CombineError> {
        if self.drain.busy() {
            return Err(CombineError::Flushing);
        }
        let aggs = self.config.schema.aggs();
        if inputs.len() != aggs.len() {
            return Err(CombineError::Internal("an input for each aggregate"));
        }
        if runs.groups.len() != runs.heads.len() {
            return Err(CombineError::Internal("a group for each run"));
        }
        // The Raw layout the rows would take forwarded, which Adaptive weighs at the flush. The
        // filling's first update's stands for the filling: a column keeps its kind through a
        // scan, so only a presence byte a row can differ, and filling once spares each update a
        // pass over its presence.
        let first = self.stats.rows == self.adapt_seen;
        if first && self.config.mode == CombineMode::Adaptive && can_forward(&self.config) {
            self.shape.fill(aggs, inputs).map_err(CombineError::Agg)?;
        }
        let (states, arena) = self
            .table
            .as_mut()
            .ok_or(CombineError::Internal("updates are for local combining"))?
            .states_mut();
        // Held states first: they may not fit, and then the other aggregates take the same rows.
        let n = match aggs.iter().any(|agg| agg.held().is_some()) {
            true => states.update_held(arena, runs, inputs),
            false => Ok(runs.len()),
        };
        let runs = runs.upto(n.map_err(CombineError::Agg)?);
        if !self.config.schema.counts_only() {
            states.update(runs, inputs).map_err(CombineError::Agg)?;
        }
        self.stats.rows += runs.kept_count(0..runs.len());
        Ok(runs.len())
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

    /// Whether the table holds no groups, no frames wait, and none is open.
    pub fn is_empty(&self) -> bool {
        self.table.as_ref().is_none_or(GroupTable::is_empty)
            && !self.drain.busy()
            && self.open.iter().all(Option::is_none)
    }

    /// The partition `key`, as the schema's tables store it, goes to, as every scan of the job
    /// sends it.
    pub fn partition(&self, key: &[u8]) -> u32 {
        Router::of(&self.config).partition(key_hash(&self.config.schema, key), || key)
    }

    /// Start sending the table on: take frames with [`Combiner::next_frame_into`]. An empty
    /// combiner sends nothing, its passed rows dropped. Forwarding closes its open frames
    /// ([`Combiner::close`]). While frames of an earlier flush or close wait, this starts
    /// nothing, and is no error, as taking rows then is: the caller takes those frames first.
    pub fn flush(&mut self) {
        if self.drain.busy() {
            return;
        }
        let Some(table) = self.table.as_ref() else {
            return self.close();
        };
        let passed = core::mem::take(&mut self.passed);
        let n = table.len();
        if n == 0 {
            return;
        }
        let rows = self.stats.rows - self.adapt_seen;
        self.adapt_seen = self.stats.rows;
        self.stats.flushes += 1;
        let router = Router::of(&self.config);
        for (id, slot) in self.partition[..n].iter_mut().enumerate() {
            *slot = router.partition(table.hash(id), || table.key(id));
        }
        sort_by_partition(
            &self.partition[..n],
            0..n as u32,
            &mut self.order,
            &mut self.starts,
        );
        self.drain = Drain::Frames {
            source: Source::Table {
                rows,
                sent: self.stats.sent.bytes,
            },
            next: 0,
            end: n,
            partition: run_at(&self.starts, 0),
            passed,
        };
    }

    /// Start closing the Raw frames left open for more forwarded rows: take them with
    /// [`Combiner::next_frame_into`], lending each its partition's slot. A scan that waits
    /// for work closes them, so rows that joined one are not held back while it waits, and one
    /// that ends does ([`Combiner::flush`]). While frames wait, this starts nothing, as a flush
    /// then does not.
    pub fn close(&mut self) {
        if self.drain.busy() {
            return;
        }
        if let Some(partition) = self.open_from(0) {
            self.drain = Drain::Close { partition };
        }
    }

    /// The first partition from `from` with an open frame.
    fn open_from(&self, from: u32) -> Option<u32> {
        (from..self.config.partitions).find(|&p| self.open[p as usize].is_some())
    }

    /// One-way: local combining that saved no bytes over [`ADAPT_WINDOW`] rows becomes
    /// forwarding. A flush's `groups` took `states` bytes of frames; a Raw row takes a group's
    /// key, hash and offset, the flushed groups' on average, and its inputs in place of states.
    fn maybe_adapt(&mut self, rows: u64, groups: usize, states: u64) {
        if self.config.mode != CombineMode::Adaptive
            || self.forwarding()
            || !can_forward(&self.config)
        {
            return;
        }
        let keyed =
            (states / groups as u64).saturating_sub(8 * self.config.schema.row_words() as u64);
        let raw = rows.saturating_mul(keyed + self.shape.row_bytes() as u64);
        self.adapt_in += rows;
        self.adapt_saved = self.adapt_saved.saturating_add(raw as i64 - states as i64);
        if self.adapt_in < ADAPT_WINDOW {
            return;
        }
        if self.adapt_saved <= 0 {
            if let Some(table) = self.table.take() {
                self.stats.table = self.table_memory(&table);
            }
        }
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
