//! A scan's combiner (`docs/v2-host.md`): rows' one-row states merged into a table of groups,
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
//! Every buffer is allocated by [`Combiner::new`], [`Combiner::bytes_for`] bytes of them;
//! taking rows and draining frames never allocate. A combiner never spills: a flush is how it
//! makes room, and the reducers merge what several flushes send.
//!
//! A group's reducer is a hash of its canonical key, so every scan of a job sends a group to
//! the same one. The hash is xxh3, seeded: independent of the table's own index hash, so a
//! reducer's groups do not crowd its table's slots.

use crate::agg::{merge_row, update, update_sketches, Agg, AggError, Input};
use crate::encode::encode_one;
use crate::frame::{self, Label, Rows};
use crate::schema::Schema;
use crate::stream::{HEADER_BYTES, MAX_FRAME};
use crate::table::{self, clear, group, upsert, Batch, Consumed, Group, GroupTable};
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
    /// ([`Schema::max_key_bytes_in`] its payload).
    pub key_bytes: usize,
    /// Bytes of sketches the table holds, at least [`Schema::max_sketch_bytes`].
    pub sketch_bytes: usize,
    /// Reducers, at least 1.
    pub partitions: u32,
    pub route: Route,
    /// The longest frame [`Combiner::next_frame`] writes, header included: the slot a host
    /// copies frames into whole. At most [`MAX_FRAME`], and at least a frame of one group with
    /// no string values and its sketches at their largest. A smaller frame costs less memory
    /// and holds shorter string keys.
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
    pub rows: u64,
    pub inserted: u64,
    pub updated: u64,
    pub bytes_emitted: u64,
    pub flushes: u64,
    /// Encoded frames taken by the host.
    pub frames: u64,
    /// Rows packed into those frames.
    pub frame_rows: u64,
    pub frame_bytes_min: u64,
    pub frame_bytes_max: u64,
}

impl CombineStats {
    /// Fold `other` into this total, as one job's scans or reducers do.
    pub fn absorb(&mut self, other: Self) {
        let frames = self.frames;
        self.rows += other.rows;
        self.inserted += other.inserted;
        self.updated += other.updated;
        self.bytes_emitted += other.bytes_emitted;
        self.flushes += other.flushes;
        self.frames += other.frames;
        self.frame_rows += other.frame_rows;
        self.frame_bytes_min = match (frames, other.frames) {
            (0, _) => other.frame_bytes_min,
            (_, 0) => self.frame_bytes_min,
            _ => self.frame_bytes_min.min(other.frame_bytes_min),
        };
        self.frame_bytes_max = self.frame_bytes_max.max(other.frame_bytes_max);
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

pub struct Combiner {
    config: CombinerConfig,
    /// Absent while forwarding: the table is a local-combining scratch pad.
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
    /// The frame written when the caller lends no buffer.
    frame: Box<[u8]>,
    /// One forwarded row's partial, encoded on its way into the frame.
    row: Box<[u64]>,
    /// Sort lent rows by partition and write them as one-row partials, skipping the table.
    forwarding: bool,
    /// Rows applied through [`Combiner::add`], [`Combiner::update`] or [`Combiner::forward`].
    consumed: u64,
    /// [`consumed`] at the last flush, so Adaptive sees this filling's rows.
    adapt_seen: u64,
    adapt_in: u64,
    adapt_out: u64,
    inserted: u64,
    updated: u64,
    emitted: u64,
    flushes: u64,
    frames: u64,
    frame_rows: u64,
    frame_bytes_min: u64,
    frame_bytes_max: u64,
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
    /// The batch's keys: key `k` is `keys[key_offsets[k]..key_offsets[k + 1]]`.
    pub key_offsets: &'a [u32],
    pub keys: &'a [u8],
    /// Each batch row's key.
    pub refs: &'a [u32],
    /// Each aggregate's input, in the schema's order, indexed by batch row, and the constant
    /// its values add.
    pub inputs: &'a [(Input<'a>, i8)],
}

impl Forwarded<'_> {
    fn key_of(&self, row: u32) -> Option<&[u8]> {
        let k = *self.refs.get(row as usize)? as usize;
        let (start, end) = (*self.key_offsets.get(k)?, *self.key_offsets.get(k + 1)?);
        self.keys.get(start as usize..end as usize)
    }
}

/// One partition's run of `order`, read in place for [`frame::encode`].
enum Run<'a> {
    Table {
        table: &'a GroupTable,
        ids: &'a [u32],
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
            Run::Table { table, ids } => Run::Table {
                table,
                ids: &ids[..n],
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
            Run::Table { table, ids } => table.key(ids[i] as usize),
            Run::Forwarded { rows, ids, .. } => {
                rows.key_of(ids[i]).expect("keys checked when forwarded")
            }
        }
    }

    fn row(&mut self, i: usize, _words: usize) -> (&[u64], &[u8]) {
        match self {
            Run::Table { table, ids } => (table.row(ids[i] as usize), table.sketches()),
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
    let smallest = HEADER_BYTES + frame::bytes(s, 1, s.key_fixed(), s.max_sketch_bytes());
    if !(smallest..=MAX_FRAME).contains(&c.frame_bytes) {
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

/// How many of `rows`, from the first, one frame of `payload` bytes holds: the layout a frame
/// is then written to, decided before any byte is.
fn frame_len(schema: &Schema, payload: usize, rows: &mut impl Rows) -> usize {
    let (sketched, rw) = (frame::has_sketches(schema), schema.row_words());
    let (mut keys, mut sketches) = (0, 0);
    for n in 0..rows.count() {
        keys += rows.key(n).len();
        if sketched {
            let (row, arena) = rows.row(n, rw);
            sketches += frame::row_sketch_bytes(schema, row, arena);
        }
        if !frame::fits(schema, payload, n + 1, keys, sketches) {
            return n;
        }
    }
    rows.count()
}

impl Combiner {
    /// The bytes [`Combiner::new`] allocates for `config`, or why it would fail.
    pub fn bytes_for(config: &CombinerConfig) -> Result<usize, ConfigError> {
        let payload = payload(config)?;
        let rw = config.schema.row_words();
        let table = match starts_forward(config) {
            true => 0,
            false => table::bytes_for(config.groups, config.key_bytes, config.sketch_bytes, rw)?,
        };
        (|| {
            let ids = config
                .groups
                .checked_mul(2)?
                .checked_add(config.partitions as usize + 1)?
                .checked_mul(4)?;
            table
                .checked_add(ids)?
                .checked_add(rw.checked_mul(8)?)?
                .checked_add(payload + HEADER_BYTES)
        })()
        .ok_or(ConfigError::TooLarge)
    }

    pub fn new(config: CombinerConfig) -> Result<Self, ConfigError> {
        Self::bytes_for(&config)?;
        let payload = payload(&config)?;
        let rw = config.schema.row_words();
        let forwarding = starts_forward(&config);
        let table = match forwarding {
            true => None,
            false => Some(GroupTable::new(
                config.groups,
                config.key_bytes,
                config.sketch_bytes,
                rw,
            )?),
        };
        Ok(Self {
            table,
            passed: 0,
            partition: filled(config.groups, 0)?,
            order: filled(config.groups, 0)?,
            starts: filled(config.partitions as usize + 1, 0)?,
            drain: Drain::None,
            frame: filled(payload + HEADER_BYTES, 0)?,
            row: filled(rw, 0)?,
            forwarding,
            consumed: 0,
            adapt_seen: 0,
            adapt_in: 0,
            adapt_out: 0,
            inserted: 0,
            updated: 0,
            emitted: 0,
            flushes: 0,
            frames: 0,
            frame_rows: 0,
            frame_bytes_min: 0,
            frame_bytes_max: 0,
            config,
        })
    }

    /// Whether rows skip the table's hash probe: each becomes a one-row partial.
    pub fn forwarding(&self) -> bool {
        self.forwarding
    }

    /// Rows applied, groups inserted vs updated, bytes of frames sent, and table flushes.
    pub fn stats(&self) -> CombineStats {
        CombineStats {
            rows: self.consumed,
            inserted: self.inserted,
            updated: self.updated,
            bytes_emitted: self.emitted,
            flushes: self.flushes,
            frames: self.frames,
            frame_rows: self.frame_rows,
            frame_bytes_min: self.frame_bytes_min,
            frame_bytes_max: self.frame_bytes_max,
        }
    }

    fn note_frame(&mut self, len: usize, rows: usize) {
        self.frames += 1;
        self.frame_rows += rows as u64;
        self.emitted += len as u64;
        let len = len as u64;
        if self.frames == 1 {
            self.frame_bytes_min = len;
        } else {
            self.frame_bytes_min = self.frame_bytes_min.min(len);
        }
        self.frame_bytes_max = self.frame_bytes_max.max(len);
    }

    /// Count `rows` that passed the filter: the next flush's first frame carries them.
    pub fn pass(&mut self, rows: u64) {
        self.passed += rows;
    }

    /// Merge `batch`'s rows, one-row partials of the config's schema, into their groups.
    /// Returns how many leading rows it took: fewer than all when the table is full, and the
    /// caller then flushes and adds the rest.
    pub fn add(&mut self, batch: Batch) -> Result<usize, CombineError> {
        if self.drain.busy() {
            return Err(CombineError::Flushing);
        }
        self.check_keys(batch.key_offsets)?;
        let Some(table) = self.table.as_mut() else {
            return Err(CombineError::Internal("add is for local combining"));
        };
        let before = table.len();
        let took = match upsert(table, self.config.schema.aggs(), batch) {
            Ok(Consumed::All) => batch.len(),
            Ok(Consumed::Full(n, _)) => n,
            Err(e) => return Err(CombineError::Agg(e)),
        };
        let new = (table.len() - before) as u64;
        self.inserted += new;
        self.updated += took as u64 - new;
        self.consumed += took as u64;
        Ok(took)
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
        if !self.forwarding {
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
            // Runs of a key are common: hash each run once.
            self.partition[n] = match last {
                Some((k, p)) if k == key => p,
                _ => {
                    let key_bytes = rows
                        .key_of(row)
                        .ok_or(CombineError::Internal("a forwarded row without a key"))?;
                    let p = partition_of(&self.config, key_bytes);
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
        self.flushes += 1;
        self.inserted += n as u64;
        self.consumed += n as u64;
        self.drain = Drain::Frames {
            source: Source::Forwarded,
            next: 0,
            end: n,
            partition: run_at(&self.starts, 0),
            passed: core::mem::take(&mut self.passed),
        };
        Ok(stopped)
    }

    /// The group of each key into `ids`, key `i` being `keys[key_offsets[i]..key_offsets[i + 1]]`:
    /// the offsets need not start at 0, so a batch resumes at row `k` with `key_offsets[k..]`.
    /// New groups are inserted with every state empty, zero words. Returns how many leading keys have ids:
    /// fewer than all when the table is full, and the caller then updates those rows, flushes
    /// and asks again for the rest. Ids stay a group's until the next flush.
    pub fn group_ids(
        &mut self,
        key_offsets: &[u32],
        keys: &[u8],
        ids: &mut [u32],
    ) -> Result<usize, CombineError> {
        if self.drain.busy() {
            return Err(CombineError::Flushing);
        }
        self.check_keys(key_offsets)?;
        let n = key_offsets.len().saturating_sub(1);
        let rw = self.config.schema.row_words();
        for (i, id) in ids[..n].iter_mut().enumerate() {
            let key = &keys[key_offsets[i] as usize..key_offsets[i + 1] as usize];
            *id = match group(self.table.as_mut().expect("local combining"), key) {
                Ok(Group::Old(id)) => {
                    self.updated += 1;
                    id as u32
                }
                Ok(Group::New(id)) => {
                    self.table.as_mut().expect("local combining").states_mut().0[id * rw..][..rw]
                        .fill(0);
                    self.inserted += 1;
                    id as u32
                }
                Err(_) => return Ok(i),
            };
        }
        Ok(n)
    }

    /// Update every aggregate of group `groups[i]` ([`NO_GROUP`](crate::agg::NO_GROUP): none) with row `i`'s values of
    /// `inputs`: each aggregate's, in the schema's order, and the constant added to its values
    /// (as [`crate::agg::update`]). Returns how many leading rows were applied, each wholly:
    /// fewer than all when the sketches' arena is full, the rest untouched; the caller then
    /// flushes, and asks for the rest's ids again. An error is terminal, as [`Combiner::add`]'s.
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
        let rw = self.config.schema.row_words();
        let (rows, arena) = self.table.as_mut().expect("local combining").states_mut();
        // Sketches first: they may not fit, and then the other aggregates take the same rows.
        let mut n = groups.len();
        if aggs.contains(&Agg::Sketch) {
            n = update_sketches(aggs, rows, rw, arena, groups, inputs)
                .map_err(CombineError::Agg)?;
        }
        for ((agg, span), &(input, offset)) in crate::agg::spans(aggs).zip(inputs) {
            if agg != Agg::Sketch {
                update(agg, span, rows, rw, &groups[..n], input, offset)
                    .map_err(CombineError::Agg)?;
            }
        }
        self.consumed += groups[..n]
            .iter()
            .filter(|&&g| g != crate::agg::NO_GROUP)
            .count() as u64;
        Ok(n)
    }

    /// Merge one schema-shaped partial `src` into `group`. Integer folds use this once per
    /// batch instead of [`Self::update`] per row per aggregate.
    pub fn merge_group(&mut self, group: u32, src: &[u64]) -> Result<(), CombineError> {
        if self.drain.busy() {
            return Err(CombineError::Flushing);
        }
        let rw = self.config.schema.row_words();
        if src.len() != rw {
            return Err(CombineError::Internal("a full row"));
        }
        let aggs = self.config.schema.aggs();
        let (rows, arena) = self.table.as_mut().expect("local combining").states_mut();
        let dst = &mut rows[(group as usize) * rw..][..rw];
        merge_row(aggs, dst, arena, src, &[]).map_err(CombineError::Agg)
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

    /// The partition `key` hashes to, as every scan of the job does.
    pub fn partition(&self, key: &[u8]) -> u32 {
        partition_of(&self.config, key)
    }

    /// Start sending the table on: take frames with [`Combiner::next_frame`]. An empty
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
        let rows = self.consumed - self.adapt_seen;
        self.adapt_seen = self.consumed;
        self.flushes += 1;
        for id in 0..n {
            self.partition[id] = partition_of(&self.config, table.key(id));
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

    /// Rows applied through a fold: [`Self::merge_group`] does not count them.
    pub fn count_inputs(&mut self, n: u64) {
        self.consumed += n;
    }

    /// One-way: local combining that did not shrink over [`ADAPT_WINDOW`] rows becomes
    /// forwarding.
    fn maybe_adapt(&mut self, rows: u64, groups: usize) {
        if self.config.mode != CombineMode::Adaptive
            || self.forwarding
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
            self.forwarding = true;
            self.table = None;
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

    /// The partition of the frame [`Combiner::next_frame`] would write, without writing it, so
    /// a host can wait for that port's room; `None` when no flush has frames left.
    pub fn next_partition(&self) -> Option<u32> {
        match self.drain {
            Drain::None => None,
            Drain::Frames { partition, .. } => Some(partition),
        }
    }

    /// The next frame: its partition, and the frame (header and payload), at most
    /// `frame_bytes`. The last frame ends the flush, the table empty again; `None` when no
    /// flush has frames left. `rows` is what was forwarded, while forwarding.
    pub fn next_frame(
        &mut self,
        rows: Option<&Forwarded>,
    ) -> Result<Option<(u32, &[u8])>, CombineError> {
        match self.next_frame_into(&mut [], rows)? {
            None => Ok(None),
            Some((partition, len)) => Ok(Some((partition, &self.frame[..len]))),
        }
    }

    /// Encode the next frame into `out` when `out` holds a whole frame; otherwise into
    /// `self.frame` (tests, empty `out`). Returns the partition and the encoded length.
    /// A short non-empty `out` is backpressure: nothing encoded, drain unchanged. A forwarded
    /// drain reads its rows from `rows`, the [`Forwarded`] given to [`Self::forward`].
    pub fn next_frame_into(
        &mut self,
        out: &mut [u8],
        rows: Option<&Forwarded>,
    ) -> Result<Option<(u32, usize)>, CombineError> {
        if !out.is_empty() && out.len() < self.config.frame_bytes {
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
        let n = frame_len(schema, self.config.frame_bytes - HEADER_BYTES, &mut run);
        if n == 0 {
            return Err(CombineError::Internal(
                "a group does not fit an empty frame",
            ));
        }
        let dest = match out.len() >= self.config.frame_bytes {
            true => out,
            false => &mut self.frame,
        };
        let len = frame::encode(dest, schema, Label::NONE, passed, run.take(n));
        self.note_frame(len, n);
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
            clear(self.table.as_mut().expect("a table drain has its table"));
            self.maybe_adapt(rows, end);
        }
        Ok(Some((partition, len)))
    }
}

/// The partition `key`'s group goes to.
fn partition_of(c: &CombinerConfig, key: &[u8]) -> u32 {
    let hashed = match c.route {
        Route::Key => key,
        Route::Group => &key[..c.schema.group_layout().len_of(key)],
    };
    let hash = xxhash_rust::xxh3::xxh3_64_with_seed(hashed, SEED);
    // Multiply-shift: the high bits, spread evenly over the partitions.
    (((hash >> 32) * u64::from(c.partitions)) >> 32) as u32
}

/// Any fixed value: what matters is that every scan of a job uses the same one.
const SEED: u64 = 0x5743_4f4c_5632;

#[cfg(test)]
mod tests;
