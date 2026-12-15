//! A scan's combiner (`docs/one-host.md`): rows' raw values folded into a table of groups,
//! and the table sent on, when full and at the end, as frames to the reducer each group
//! belongs to.
//!
//! Local aggregation is optional. [`CombineMode::PartitionForward`] sorts a lent batch's kept
//! rows by partition and writes each as a one-row partial straight into its frame, read from
//! the batch where it lies: the batch stays lent until its frames are taken. Both paths share
//! one partition order and one drain: Batch → Group table → Partition order → Frame, or
//! Batch → Partition order → Frame. Reducers cannot tell which produced a frame.
//! [`CombineMode::Adaptive`] starts local and, after a flush whose groups are most of the rows
//! that went in, switches to forwarding for the rest of the scan.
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
//! A group's reducer is the high half of its key's hash ([`crate::key::hash`]), which the scan
//! makes with the key, so every scan of a job sends a group to the same one. Frames carry the
//! hash on, and tables index by bits the reducer does not choose by, so a reducer's groups do
//! not crowd its table's slots.

use crate::agg::{Agg, AggError, Input};
use crate::bypass::{self, Intake};
use crate::columns::Widths;
use crate::encode::encode_one;
use crate::frame::{self, FrameStats, Label, Rows};
use crate::key;
use crate::pack::{Packing, CANONICAL, MAX_FIXED};
use crate::schema::Schema;
use crate::stream::{HEADER_BYTES, MAX_FRAME};
use crate::table::{self, clear, group, Bytes, Find, GroupTable, KeyForm, Refused, TableMemory};
use crate::{filled, ConfigError, Invalid};

/// What a group's reducer is a hash of.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Route {
    /// The whole canonical key: a COUNT(DISTINCT)'s (group, value) pair goes by both.
    Key,
    /// The group's canonical key: a pair goes by its group's segment alone. For a schema without
    /// pairs, the same as [`Route::Key`].
    Group,
}

/// How a scan combines before it sends frames. Local aggregation is an optional reduction,
/// not a required stage: when it does not shrink what the reducers would see, rows go
/// through as one-row partials of the same protocol.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CombineMode {
    /// Start local. After a flush, if the table emitted nearly as many groups as rows that
    /// went in, switch to forwarding for the rest of the scan. Sketches stay local.
    Adaptive,
    /// Always hash-aggregate in the scanner.
    #[default]
    LocalAggregate,
    /// Never hash-aggregate: each row is a one-row partial of its partition's frame.
    PartitionForward,
}

#[derive(Clone, Debug)]
pub struct CombinerConfig {
    /// The partials' schema: what the reducers read.
    pub schema: Schema,
    /// Groups the table holds, at least 1.
    pub groups: usize,
    /// Bytes of keys the table holds, at least the longest key a frame of `frame_bytes` holds
    /// ([`Schema::max_key_bytes_in`] its payload). Only keys with a string part are held in an
    /// arena: packed keys take their length a group ([`Schema::packing`]).
    pub key_bytes: usize,
    /// Bytes of sketches the table holds, at least [`Schema::max_sketch_bytes`].
    pub sketch_bytes: usize,
    /// Reducers, at least 1.
    pub partitions: u32,
    pub route: Route,
    /// The longest frame [`Combiner::next_frame_into`] writes, header included: the slot a host
    /// lends it. At most [`MAX_FRAME`], and at least a frame of one group with
    /// no string values and its sketches at their largest. A smaller frame needs a smaller
    /// slot and holds shorter string keys.
    pub frame_bytes: usize,
    /// Whether this combiner hashes locally, forwards, or decides from the first window.
    pub mode: CombineMode,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CombineError {
    /// Rows taken while a flush's frames are still to be taken.
    Flushing,
    /// A state overflowed. Terminal, as in the reducer: rows before it were applied.
    Agg(AggError),
    /// A key longer than a frame of `frame_bytes` holds: a string value too long for the
    /// host's slot. Terminal; nothing of its batch was applied.
    KeyTooLong,
    /// A group did not fit an empty frame's buffers.
    Internal(&'static str),
}

/// What a combiner observed: enough to decide whether local combining is paying for itself,
/// and to compare the frames it sends against what the reducers ingest.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CombineStats {
    /// Rows applied through [`Combiner::update`], [`Combiner::forward`] or a fold.
    pub rows: u64,
    pub inserted: u64,
    pub updated: u64,
    /// Keys appended as groups of their own, unlooked-up ([`COMBINING`]), within `inserted`.
    pub appended: u64,
    pub flushes: u64,
    /// Encoded frames taken by the host.
    pub sent: FrameStats,
    /// The table at its fullest, and the partition sort's ids. Nothing while forwarding from
    /// open; a table dropped for forwarding is counted as it was.
    pub table: TableMemory,
}

impl CombineStats {
    /// Fold `other` into this total, as one job's scans or reducers do.
    pub fn absorb(&mut self, other: Self) {
        self.rows += other.rows;
        self.inserted += other.inserted;
        self.updated += other.updated;
        self.appended += other.appended;
        self.flushes += other.flushes;
        self.sent.absorb(other.sent);
        self.table.absorb(other.table);
    }
}

/// Forward from open unless there is no GROUP BY, or a sketch: one group always combines,
/// and sketches stay on the local path.
fn can_forward(c: &CombinerConfig) -> bool {
    c.schema.key_parts() > 0 && !c.schema.aggs().contains(&Agg::Sketch)
}

fn starts_forward(c: &CombinerConfig) -> bool {
    c.mode == CombineMode::PartitionForward && can_forward(c)
}

/// Switch when flushed groups are at least four fifths of the rows that produced them,
/// after this many input rows. A single table-full of unique keys is not enough: Q33's
/// first flush looks unique even though the scan as a whole compresses.
#[cfg(test)]
const ADAPT_WINDOW: u64 = 32;
#[cfg(not(test))]
const ADAPT_WINDOW: u64 = 1 << 18;
const ADAPT_GROUPS: u64 = 4;
const ADAPT_ROWS: u64 = 5;

/// A filling whose keys found groups for under one byte in this many has the next fillings
/// append ([`crate::bypass`]): a twentieth. A key the table finds saves a pair the reducer would
/// otherwise take, but a probe costs every key that reaches the table, and runs, folded before
/// it, take most repeats.
pub(crate) const COMBINING: u64 = 20;

pub struct Combiner {
    config: CombinerConfig,
    /// The local-combining scratch pad; absent while forwarding, which sorts lent rows by
    /// partition and writes them as one-row partials, skipping the table.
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
    /// One forwarded row's partial, or one group's row read out of the table, on its way into
    /// the frame.
    row: Box<[u64]>,
    stats: CombineStats,
    /// How this filling finds keys' groups, and what finding them saved.
    intake: Intake,
    /// The rows applied at the last flush, so Adaptive sees this filling's rows.
    adapt_seen: u64,
    adapt_in: u64,
    adapt_out: u64,
}

/// What `order` holds, while its frames are taken.
#[derive(Clone, Copy)]
enum Source {
    /// A flush's group ids; `rows` went into them, for Adaptive.
    Table { rows: u64 },
    /// A lent batch's rows, which the caller lends again for each frame.
    Forwarded,
}

enum Drain {
    None,
    /// `order[next..end]` waits to be written, `partition`'s run first.
    Frames {
        source: Source,
        next: usize,
        end: usize,
        partition: u32,
        /// Passed rows to put on the next frame (zero after the first).
        passed: u64,
    },
}

impl Drain {
    fn busy(&self) -> bool {
        !matches!(self, Drain::None)
    }
}

/// A lent batch's rows to forward, borrowed from the scan until their frames are taken.
pub struct Forwarded<'a> {
    /// The batch's keys: key `k` is `keys[key_offsets[k]..key_offsets[k + 1]]`, and its hash
    /// `hashes[k]` ([`crate::key::hash`]).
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
    /// Batch row `row`'s key and its hash.
    fn key_of(&self, row: u32) -> Option<(&[u8], u64)> {
        let k = *self.refs.get(row as usize)? as usize;
        let (start, end) = (*self.key_offsets.get(k)?, *self.key_offsets.get(k + 1)?);
        Some((
            self.keys.get(start as usize..end as usize)?,
            *self.hashes.get(k)?,
        ))
    }
}

/// One partition's run of `order`, read in place for [`frame::encode`].
enum Run<'a> {
    Table {
        table: &'a GroupTable,
        ids: &'a [u32],
        packing: &'a Packing,
        /// A group's row, read out of the table's columns on its way into the frame.
        scratch: &'a mut [u64],
    },
    Forwarded {
        rows: &'a Forwarded<'a>,
        ids: &'a [u32],
        aggs: &'a [Agg],
        scratch: &'a mut [u64],
    },
}

impl Run<'_> {
    /// The first `n` of the run: what one frame holds.
    fn take(self, n: usize) -> Self {
        match self {
            Run::Table {
                table,
                ids,
                packing,
                scratch,
            } => Run::Table {
                table,
                ids: &ids[..n],
                packing,
                scratch,
            },
            Run::Forwarded {
                rows,
                ids,
                aggs,
                scratch,
            } => Run::Forwarded {
                rows,
                ids: &ids[..n],
                aggs,
                scratch,
            },
        }
    }
}

impl Rows for Run<'_> {
    fn count(&self) -> usize {
        match self {
            Run::Table { ids, .. } | Run::Forwarded { ids, .. } => ids.len(),
        }
    }

    fn key(&self, i: usize) -> &[u8] {
        match self {
            Run::Table { table, ids, .. } => table.key(ids[i] as usize),
            Run::Forwarded { rows, ids, .. } => {
                rows.key_of(ids[i]).expect("keys checked when forwarded").0
            }
        }
    }

    fn hash(&self, i: usize) -> u64 {
        match self {
            Run::Table { table, ids, .. } => table.hash(ids[i] as usize),
            Run::Forwarded { rows, ids, .. } => {
                rows.key_of(ids[i]).expect("keys checked when forwarded").1
            }
        }
    }

    fn packing(&self) -> &Packing {
        match self {
            Run::Table { packing, .. } => packing,
            Run::Forwarded { .. } => &CANONICAL,
        }
    }

    fn row(&mut self, i: usize, _words: usize) -> (&[u64], &[u8]) {
        match self {
            Run::Table {
                table,
                ids,
                scratch,
                ..
            } => {
                table.row(ids[i] as usize, scratch);
                (scratch, table.sketches())
            }
            Run::Forwarded {
                rows,
                ids,
                aggs,
                scratch,
            } => {
                encode_one(aggs, rows.inputs, ids[i] as usize, scratch)
                    .expect("inputs checked when forwarded");
                (scratch, &[])
            }
        }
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
        let table = match starts_forward(config) {
            true => 0,
            false => table::bytes_for(
                config.groups,
                config.key_bytes,
                config.sketch_bytes,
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
                .checked_add(columns)
        })()
        .ok_or(ConfigError::TooLarge)
    }

    pub fn new(config: CombinerConfig) -> Result<Self, ConfigError> {
        Self::bytes_for(&config)?;
        let rw = config.schema.row_words();
        let table = match starts_forward(&config) {
            true => None,
            false => Some(GroupTable::new(
                config.groups,
                config.key_bytes,
                config.sketch_bytes,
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
            stats: CombineStats::default(),
            intake: Intake::FIRST,
            adapt_seen: 0,
            adapt_in: 0,
            adapt_out: 0,
            config,
        })
    }

    /// Whether rows skip the table's hash probe: each becomes a one-row partial.
    pub fn forwarding(&self) -> bool {
        self.table.is_none()
    }

    /// Whether the table finds keys' groups by hash this filling: a key repeated apart then
    /// folds into one group. False while forwarding, or appending each key ([`COMBINING`]).
    pub fn finds_by_key(&self) -> bool {
        self.table.is_some() && self.intake.find() == Find::ByKey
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

    /// Forward `rows`' batch rows that `kept` lists, in batch order, as one-row partials: sort
    /// them by partition, and take their frames with [`Self::next_frame_into`], lending `rows`
    /// again for each, until [`Self::next_partition`] is `None`. Returns the first row not
    /// taken, `None` when every one was: the caller forwards the rest once the frames are
    /// taken.
    pub fn forward(
        &mut self,
        rows: &Forwarded,
        kept: impl Iterator<Item = u32> + Clone,
    ) -> Result<Option<u32>, CombineError> {
        if self.drain.busy() {
            return Err(CombineError::Flushing);
        }
        if !self.forwarding() {
            return Err(CombineError::Internal("forward is for forwarding"));
        }
        self.check_keys(rows.key_offsets)?;
        let (mut n, mut stopped) = (0, None);
        let mut last: Option<(u32, u32)> = None;
        for row in kept.clone() {
            if n == self.order.len() {
                stopped = Some(row);
                break;
            }
            let key = *rows
                .refs
                .get(row as usize)
                .ok_or(CombineError::Internal("a forwarded row past its batch"))?;
            // Runs of a key are common: route each run once.
            self.partition[n] = match last {
                Some((k, p)) if k == key => p,
                _ => {
                    let (key_bytes, hash) = rows
                        .key_of(row)
                        .ok_or(CombineError::Internal("a forwarded row without a key"))?;
                    let p = partition_of(&self.config, key_bytes, hash);
                    last = Some((key, p));
                    p
                }
            };
            n += 1;
        }
        let Some(first) = kept.clone().next() else {
            return Ok(None);
        };
        // The one input check: encoding then depends on no value.
        encode_one(
            self.config.schema.aggs(),
            rows.inputs,
            first as usize,
            &mut self.row,
        )
        .map_err(CombineError::Agg)?;
        sort_by_partition(
            &self.partition[..n],
            kept,
            &mut self.order,
            &mut self.starts,
        );
        self.stats.flushes += 1;
        self.stats.inserted += n as u64;
        self.stats.rows += n as u64;
        self.drain = Drain::Frames {
            source: Source::Forwarded,
            next: 0,
            end: n,
            partition: run_at(&self.starts, 0),
            passed: core::mem::take(&mut self.passed),
        };
        Ok(stopped)
    }

    /// The group of each key into `ids`, key `i` being `keys[key_offsets[i]..key_offsets[i + 1]]`
    /// and its hash `hashes[i]` ([`crate::key::hash`]): the offsets need not start at 0, so a
    /// batch resumes at row `k` with `key_offsets[k..]` and `hashes[k..]`. New
    /// groups are inserted with every state empty. Returns how many leading keys have
    /// ids: fewer than all when the table is full, and the caller then updates those rows, flushes
    /// and asks again for the rest. Ids stay a group's until the next flush.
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
        let n = key_offsets.len().saturating_sub(1);
        if hashes.len() < n {
            return Err(CombineError::Internal("a hash for each key"));
        }
        let Some(table) = self.table.as_mut() else {
            return Err(CombineError::Internal("group ids are for local combining"));
        };
        let before = table.len();
        let key = |i: usize| &keys[key_offsets[i] as usize..key_offsets[i + 1] as usize];
        let grouped = match group(table, key, |i| hashes[i], KeyForm::Canonical, &mut ids[..n]) {
            (_, Some(Refused::Unproven)) => return Err(CombineError::Agg(AggError::Unproven)),
            (grouped, _) => grouped,
        };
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

    /// Update every aggregate of group `groups[i]` ([`NO_GROUP`](crate::agg::NO_GROUP): none)
    /// with row `i`'s values of `inputs`: each aggregate's, in the schema's order, and the
    /// constant added to its values ([`crate::columns::Columns::update`]). Returns how many leading rows were
    /// applied, each wholly: fewer than all when the sketches' arena is full, the rest
    /// untouched; the caller then flushes, and asks for the rest's ids again. An error is
    /// terminal: the batch's earlier rows were applied.
    pub fn update(
        &mut self,
        groups: &[u32],
        inputs: &[(Input, i8)],
    ) -> Result<usize, CombineError> {
        if self.drain.busy() {
            return Err(CombineError::Flushing);
        }
        let aggs = self.config.schema.aggs();
        if inputs.len() != aggs.len() {
            return Err(CombineError::Internal("an input for each aggregate"));
        }
        let (states, arena) = self
            .table
            .as_mut()
            .ok_or(CombineError::Internal("updates are for local combining"))?
            .states_mut();
        // Sketches first: they may not fit, and then the other aggregates take the same rows.
        let n = match aggs.contains(&Agg::Sketch) {
            true => states.update_sketches(arena, groups, inputs),
            false => Ok(groups.len()),
        };
        let n = n.map_err(CombineError::Agg)?;
        states
            .update(&groups[..n], inputs)
            .map_err(CombineError::Agg)?;
        self.stats.rows += groups[..n]
            .iter()
            .filter(|&&g| g != crate::agg::NO_GROUP)
            .count() as u64;
        Ok(n)
    }

    /// `KeyTooLong` unless every key fits a frame of the config's: string keys may not.
    fn check_keys(&self, key_offsets: &[u32]) -> Result<(), CombineError> {
        let schema = &self.config.schema;
        if schema.string_parts() == 0 {
            return Ok(());
        }
        let longest = schema.max_key_bytes_in(self.config.frame_bytes - HEADER_BYTES);
        match key_offsets
            .windows(2)
            .any(|w| (w[1] - w[0]) as usize > longest)
        {
            true => Err(CombineError::KeyTooLong),
            false => Ok(()),
        }
    }

    /// Whether the table holds no groups, and no frames wait.
    pub fn is_empty(&self) -> bool {
        self.table.as_ref().is_none_or(GroupTable::is_empty) && !self.drain.busy()
    }

    /// The partition `key` goes to, as every scan of the job sends it.
    pub fn partition(&self, key: &[u8]) -> u32 {
        partition_of(&self.config, key, key::hash(key))
    }

    /// Start sending the table on: take frames with [`Combiner::next_frame_into`]. An empty
    /// combiner sends nothing, its passed rows dropped. Forwarding holds nothing between
    /// batches to send.
    pub fn flush(&mut self) {
        if self.drain.busy() {
            return;
        }
        let passed = core::mem::take(&mut self.passed);
        let Some(table) = self.table.as_ref() else {
            return;
        };
        let n = table.len();
        if n == 0 {
            return;
        }
        let rows = self.stats.rows - self.adapt_seen;
        self.adapt_seen = self.stats.rows;
        self.stats.flushes += 1;
        let mut canonical = [0; MAX_FIXED];
        for id in 0..n {
            self.partition[id] = match self.config.route {
                Route::Key => route(table.hash(id), self.config.partitions),
                Route::Group => {
                    let packing = self.config.schema.packing();
                    let key = packing.unpack(table.key(id), &mut canonical);
                    partition_of(&self.config, key, table.hash(id))
                }
            };
        }
        sort_by_partition(
            &self.partition[..n],
            0..n as u32,
            &mut self.order,
            &mut self.starts,
        );
        self.drain = Drain::Frames {
            source: Source::Table { rows },
            next: 0,
            end: n,
            partition: run_at(&self.starts, 0),
            passed,
        };
    }

    /// One-way: local combining that did not shrink over [`ADAPT_WINDOW`] rows becomes
    /// forwarding.
    fn maybe_adapt(&mut self, rows: u64, groups: usize) {
        if self.config.mode != CombineMode::Adaptive
            || self.forwarding()
            || !can_forward(&self.config)
        {
            return;
        }
        self.adapt_in += rows;
        self.adapt_out += groups as u64;
        if self.adapt_in < ADAPT_WINDOW {
            return;
        }
        if self.adapt_out.saturating_mul(ADAPT_ROWS) >= self.adapt_in.saturating_mul(ADAPT_GROUPS) {
            if let Some(table) = self.table.take() {
                self.stats.table = self.table_memory(&table);
            }
        }
    }

    /// Whether the next frame reads forwarded rows: the caller lends them to
    /// [`Self::next_frame_into`].
    pub fn needs_rows(&self) -> bool {
        matches!(
            self.drain,
            Drain::Frames {
                source: Source::Forwarded,
                ..
            }
        )
    }

    /// The partition of the frame [`Combiner::next_frame_into`] would write, without writing it, so
    /// a host can wait for that port's room; `None` when no flush has frames left.
    pub fn next_partition(&self) -> Option<u32> {
        match self.drain {
            Drain::None => None,
            Drain::Frames { partition, .. } => Some(partition),
        }
    }

    /// Encode the next frame (header and payload) into `out`. Returns its partition and
    /// length; the last frame ends the flush, the table empty again, and `None` when no flush
    /// has frames left. An `out` shorter than `frame_bytes` is backpressure: nothing encoded,
    /// drain unchanged. A forwarded drain reads its rows from `rows`, the [`Forwarded`] given
    /// to [`Self::forward`].
    pub fn next_frame_into(
        &mut self,
        out: &mut [u8],
        rows: Option<&Forwarded>,
    ) -> Result<Option<(u32, usize)>, CombineError> {
        if out.len() < self.config.frame_bytes {
            return Ok(None);
        }
        let Drain::Frames {
            source,
            next,
            end,
            partition,
            passed,
        } = self.drain
        else {
            return Ok(None);
        };
        let schema = &self.config.schema;
        let ids = &self.order[next..self.starts[partition as usize] as usize];
        let mut run = match (source, rows) {
            (Source::Table { .. }, _) => Run::Table {
                table: self.table.as_ref().expect("a table drain has its table"),
                ids,
                packing: schema.packing(),
                scratch: &mut self.row,
            },
            (Source::Forwarded, Some(rows)) => Run::Forwarded {
                rows,
                ids,
                aggs: schema.aggs(),
                scratch: &mut self.row,
            },
            (Source::Forwarded, None) => {
                return Err(CombineError::Internal("a forwarded drain without its rows"));
            }
        };
        let n = frame::fitting(schema, self.config.frame_bytes - HEADER_BYTES, &mut run);
        if n == 0 {
            return Err(CombineError::Internal(
                "a group does not fit an empty frame",
            ));
        }
        let len = frame::encode(out, schema, Label::NONE, passed, run.take(n));
        self.stats.sent.note(len, n);
        let next = next + n;
        if next < end {
            self.drain = Drain::Frames {
                source,
                next,
                end,
                partition: run_at(&self.starts, next),
                passed: 0,
            };
            return Ok(Some((partition, len)));
        }
        // The table stays whole until its groups are written.
        self.drain = Drain::None;
        if let Source::Table { rows } = source {
            let table = self.table.as_mut().expect("a table drain has its table");
            clear(table);
            self.intake = bypass::next(self.intake, COMBINING);
            table.set_find(self.intake.find());
            self.maybe_adapt(rows, end);
        }
        Ok(Some((partition, len)))
    }
}

/// The partition of `key`'s group, `hash` being the key's: under [`Route::Group`] a pair goes
/// by its group's key, whose hash is made here.
fn partition_of(c: &CombinerConfig, key: &[u8], hash: u64) -> u32 {
    let hash = match c.route {
        Route::Key => hash,
        Route::Group => match c.schema.group_layout().len_of(key) {
            len if len == key.len() => hash,
            len => key::hash(&key[..len]),
        },
    };
    route(hash, c.partitions)
}

/// Multiply-shift: the hash's high half, spread evenly over `partitions`.
fn route(hash: u64, partitions: u32) -> u32 {
    (((hash >> 32) * u64::from(partitions)) >> 32) as u32
}

#[cfg(test)]
mod tests;
