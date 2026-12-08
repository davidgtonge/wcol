//! A scan's combiner (`docs/v2-host.md`): rows' one-row states merged into a table of groups,
//! and the table sent on, when full and at the end, as frames to the reducer each group
//! belongs to.
//!
//! Local aggregation is optional. [`CombineMode::PartitionForward`] hashes each key once and
//! appends a one-row partial into that partition's own staging buffer. A full buffer seals a
//! frame; other partitions keep their rows. Reducers cannot tell which strategy produced a
//! frame. [`CombineMode::Adaptive`] starts local and, after a flush whose groups are most of
//! the rows that went in, switches to forwarding for the rest of the scan.
//!
//! Every buffer is allocated by [`Combiner::new`], [`Combiner::bytes_for`] bytes of them;
//! [`Combiner::add`] and the flush never allocate. A combiner never spills: a flush is how it
//! makes room, and the reducers merge what several flushes send.
//!
//! A group's reducer is a hash of its canonical key, so every scan of a job sends a group to
//! the same one. The hash is xxh3, seeded: independent of the table's own index hash, so a
//! reducer's groups do not crowd its table's slots.

use crate::agg::{merge_row, update, update_sketches, Agg, AggError, Input};
use crate::encode::encode_one;
use crate::frame::{self, Label, Staged};
use crate::schema::Schema;
use crate::sketch::Arena;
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

/// Bytes of one forwarded partition's staging: 64 partitions stay near 3 MiB.
const PART_STAGE_BYTES: usize = 48 << 10;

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
    /// [`Combiner::add`] while a flush's frames are still to be taken.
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
    /// Keys and row words copied into partition/table staging before encode.
    pub bytes_staged: u64,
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
        self.bytes_staged += other.bytes_staged;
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
    /// Rows that passed the filter since the last flush.
    passed: u64,
    /// Each group's partition, then a flush's group ids by partition.
    partition: Box<[u32]>,
    order: Box<[u32]>,
    /// Per partition, where its ids start in `order`: one more than the partitions.
    starts: Box<[u32]>,
    /// Frames waiting to be taken; `None` while filling.
    drain: Drain,
    /// The frame being filled, and the frame written.
    key_offsets: Box<[u32]>,
    keys: Box<[u8]>,
    rows: Box<[u64]>,
    sink: Arena,
    frame: Box<[u8]>,
    /// Per-partition forwarded rows: keyed queries without sketches allocate these at open.
    parts: Box<[PartBuf]>,
    /// [`flush`] is walking every non-empty part, one frame at a time.
    sealing_all: bool,
    /// Hash keys to partitions and stage one-row partials, skipping the group table.
    forwarding: bool,
    /// Rows applied through [`Combiner::add`] or [`Combiner::update`].
    consumed: u64,
    /// [`consumed`] at the last flush, so Adaptive sees this filling's rows.
    adapt_seen: u64,
    adapt_in: u64,
    adapt_out: u64,
    inserted: u64,
    updated: u64,
    staged: u64,
    emitted: u64,
    flushes: u64,
    frames: u64,
    frame_rows: u64,
    frame_bytes_min: u64,
    frame_bytes_max: u64,
}

enum Drain {
    None,
    Table {
        next: usize,
        /// Passed rows to put on the next encoded frame (zero after the first).
        passed: u64,
        /// Passed rows for the whole flush, for Adaptive.
        flush_passed: u64,
        groups: usize,
    },
    /// A forwarded frame is staged in `parts[partition]`, not yet encoded.
    Ready {
        partition: u32,
        n: usize,
        passed: u64,
    },
}

/// One partition's forwarded rows, bounded by [`PART_STAGE_BYTES`].
struct PartBuf {
    key_offsets: Box<[u32]>,
    keys: Box<[u8]>,
    rows: Box<[u64]>,
    n: usize,
}

impl PartBuf {
    fn new(rows: usize, key_bytes: usize, row_words: usize) -> Result<Self, ConfigError> {
        Ok(Self {
            key_offsets: filled(rows + 1, 0)?,
            keys: filled(key_bytes, 0)?,
            rows: filled(rows.checked_mul(row_words).ok_or(ConfigError::TooLarge)?, 0)?,
            n: 0,
        })
    }

    fn clear(&mut self) {
        self.n = 0;
        if let Some(first) = self.key_offsets.first_mut() {
            *first = 0;
        }
    }
}

impl Drain {
    fn busy(&self) -> bool {
        !matches!(self, Drain::None)
    }
}

/// The sizes [`Combiner::new`] allocates, after its checks.
struct Sizes {
    payload: usize,
    frame_rows: usize,
    frame_keys: usize,
    frame_sketches: usize,
}

fn sizes(c: &CombinerConfig) -> Result<Sizes, ConfigError> {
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
    let frame_rows = frame::max_rows(s, payload);
    // A frame's string values and its sketches are within its payload.
    let strings = if s.string_parts() > 0 { payload } else { 0 };
    let sketches = if s.max_sketch_bytes() > 0 { payload } else { 0 };
    Ok(Sizes {
        payload,
        frame_rows,
        frame_keys: frame_rows * s.key_fixed() + strings,
        frame_sketches: sketches,
    })
}

fn part_payload(c: &CombinerConfig) -> usize {
    c.frame_bytes
        .saturating_sub(HEADER_BYTES)
        .min(PART_STAGE_BYTES)
}

/// Rows and key bytes one forwarded partition holds in [`PART_STAGE_BYTES`].
fn part_cap(c: &CombinerConfig) -> Result<(usize, usize), ConfigError> {
    let s = &c.schema;
    let payload = part_payload(c);
    let rows = frame::max_rows(s, payload).max(1);
    let strings = if s.string_parts() > 0 { payload } else { 0 };
    let keys = rows
        .checked_mul(s.key_fixed())
        .and_then(|fixed| fixed.checked_add(strings))
        .ok_or(ConfigError::TooLarge)?;
    Ok((rows, keys))
}

fn wants_parts(c: &CombinerConfig) -> bool {
    can_forward(c) && c.mode != CombineMode::LocalAggregate
}

fn parts_bytes(c: &CombinerConfig) -> Result<usize, ConfigError> {
    // Planning uses LocalAggregate, so only forced forwarding replaces the table in the
    // budget. Adaptive allocates the same buffers at open, outside the planned table size.
    if !starts_forward(c) {
        return Ok(0);
    }
    let (rows, keys) = part_cap(c)?;
    let rw = c.schema.row_words();
    let one = (|| {
        rows.checked_add(1)?
            .checked_mul(4)?
            .checked_add(keys)?
            .checked_add(rows.checked_mul(rw)?.checked_mul(8)?)
    })()
    .ok_or(ConfigError::TooLarge)?;
    (c.partitions as usize)
        .checked_mul(one)
        .ok_or(ConfigError::TooLarge)
}

impl Combiner {
    /// The bytes [`Combiner::new`] allocates for `config`, or why it would fail.
    pub fn bytes_for(config: &CombinerConfig) -> Result<usize, ConfigError> {
        let z = sizes(config)?;
        let rw = config.schema.row_words();
        let forwarding = starts_forward(config);
        let table = if forwarding {
            0
        } else {
            table::bytes_for(config.groups, config.key_bytes, config.sketch_bytes, rw)?
        };
        let words = || {
            let ids = if forwarding {
                0
            } else {
                config
                    .groups
                    .checked_mul(2)?
                    .checked_add(config.partitions as usize + 1)?
                    .checked_mul(4)?
            };
            let staging = if forwarding {
                0
            } else {
                let offsets = z.frame_rows.checked_add(1)?.checked_mul(4)?;
                let rows = z.frame_rows.checked_mul(rw)?.checked_mul(8)?;
                offsets
                    .checked_add(z.frame_keys)?
                    .checked_add(rows)?
                    .checked_add(z.frame_sketches)?
            };
            table
                .checked_add(ids)?
                .checked_add(staging)?
                .checked_add(z.payload + HEADER_BYTES)
        };
        let extra = parts_bytes(config)?;
        words()
            .and_then(|n| n.checked_add(extra))
            .ok_or(ConfigError::TooLarge)
    }

    pub fn new(config: CombinerConfig) -> Result<Self, ConfigError> {
        Self::bytes_for(&config)?;
        let z = sizes(&config)?;
        let rw = config.schema.row_words();
        let forwarding = starts_forward(&config);
        let (key_offsets, keys, rows, sink) = if forwarding {
            (filled(0, 0)?, filled(0, 0)?, filled(0, 0)?, Arena::new(0)?)
        } else {
            (
                filled(z.frame_rows + 1, 0)?,
                filled(z.frame_keys, 0)?,
                filled(z.frame_rows * rw, 0)?,
                Arena::new(z.frame_sketches)?,
            )
        };
        let (table, partition, order, starts) = if forwarding {
            (None, filled(0, 0)?, filled(0, 0)?, filled(0, 0)?)
        } else {
            (
                Some(GroupTable::new(
                    config.groups,
                    config.key_bytes,
                    config.sketch_bytes,
                    rw,
                )?),
                filled(config.groups, 0)?,
                filled(config.groups, 0)?,
                filled(config.partitions as usize + 1, 0)?,
            )
        };
        let parts = if wants_parts(&config) {
            let (part_rows, part_keys) = part_cap(&config)?;
            (0..config.partitions)
                .map(|_| PartBuf::new(part_rows, part_keys, rw))
                .collect::<Result<Vec<_>, _>>()?
                .into_boxed_slice()
        } else {
            Box::from([])
        };
        Ok(Self {
            table,
            passed: 0,
            partition,
            order,
            starts,
            drain: Drain::None,
            key_offsets,
            keys,
            rows,
            sink,
            frame: filled(z.payload + HEADER_BYTES, 0)?,
            parts,
            sealing_all: false,
            forwarding,
            consumed: 0,
            adapt_seen: 0,
            adapt_in: 0,
            adapt_out: 0,
            inserted: 0,
            updated: 0,
            staged: 0,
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
            bytes_staged: self.staged,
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
        if self.forwarding {
            return self.add_forward(batch);
        }
        let table = self.table.as_mut().expect("local combining");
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

    fn add_forward(&mut self, batch: Batch) -> Result<usize, CombineError> {
        let rw = self.config.schema.row_words();
        for i in 0..batch.len() {
            let key = batch.key(i);
            let row = &batch.rows[i * rw..][..rw];
            let p = partition_of(&self.config, key);
            if !self.stage_encoded(p, key, row)? {
                self.seal_part(p)?;
                self.inserted += i as u64;
                self.consumed += i as u64;
                return Ok(i);
            }
        }
        self.inserted += batch.len() as u64;
        self.consumed += batch.len() as u64;
        Ok(batch.len())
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

    /// Whether the table holds no groups, and no forwarded rows wait.
    pub fn is_empty(&self) -> bool {
        self.table.as_ref().is_none_or(GroupTable::is_empty)
            && self.parts.iter().all(|p| p.n == 0)
            && !self.drain.busy()
    }

    /// The partition `key` hashes to, as every scan of the job does.
    pub fn partition(&self, key: &[u8]) -> u32 {
        partition_of(&self.config, key)
    }

    /// Start sending the table on, or the open forwarded frame: take frames with
    /// [`Combiner::next_frame`]. An empty combiner sends nothing, its passed rows dropped.
    pub fn flush(&mut self) {
        if self.drain.busy() {
            return;
        }
        if self.forwarding {
            self.sealing_all = true;
            self.arm_next_part();
            return;
        }
        let passed = core::mem::take(&mut self.passed);
        let table = self.table.as_ref().expect("local combining");
        let (n, partitions) = (table.len(), self.config.partitions as usize);
        if n == 0 {
            return;
        }
        let in_rows = self.consumed - self.adapt_seen;
        self.adapt_seen = self.consumed;
        self.flushes += 1;
        for id in 0..n {
            self.partition[id] = partition_of(&self.config, table.key(id));
        }
        // A counting sort by partition, keeping id order within each.
        let starts = &mut self.starts;
        starts.fill(0);
        for &p in &self.partition[..n] {
            starts[p as usize + 1] += 1;
        }
        for p in 0..partitions {
            starts[p + 1] += starts[p];
        }
        for (id, &p) in self.partition[..n].iter().enumerate() {
            self.order[starts[p as usize] as usize] = id as u32;
            starts[p as usize] += 1;
        }
        self.drain = Drain::Table {
            next: 0,
            passed,
            flush_passed: in_rows,
            groups: n,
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

    /// The partition of the frame [`Combiner::next_frame`] would write, without writing it, so
    /// a host can wait for that port's room; `None` when no flush has frames left.
    pub fn next_partition(&self) -> Option<u32> {
        match self.drain {
            Drain::None => None,
            Drain::Table { next, .. } => Some(self.partition[self.order[next] as usize]),
            Drain::Ready { partition, .. } => Some(partition),
        }
    }

    /// The flush's next frame: its partition, and the frame (header and payload), at most
    /// `frame_bytes`. The last frame ends the flush, the table empty again; `None` when
    /// no flush has frames left.
    pub fn next_frame(&mut self) -> Result<Option<(u32, &[u8])>, CombineError> {
        match self.next_frame_into(&mut [])? {
            None => Ok(None),
            Some((partition, len)) => Ok(Some((partition, &self.frame[..len]))),
        }
    }

    /// Encode the next frame into `out` when `out` holds a whole frame; otherwise into
    /// `self.frame` (tests, empty `out`). Returns the partition and the encoded length.
    /// A short non-empty `out` is backpressure: nothing encoded, drain unchanged.
    pub fn next_frame_into(
        &mut self,
        out: &mut [u8],
    ) -> Result<Option<(u32, usize)>, CombineError> {
        if !out.is_empty() && out.len() < self.config.frame_bytes {
            return Ok(None);
        }
        match self.drain {
            Drain::None => Ok(None),
            Drain::Ready {
                partition,
                n,
                passed,
            } => self.encode_staged(partition, n, passed, out),
            Drain::Table {
                next,
                passed,
                flush_passed,
                groups,
            } => self.next_table_frame(next, passed, flush_passed, groups, out),
        }
    }

    fn encode_staged(
        &mut self,
        partition: u32,
        n: usize,
        passed: u64,
        out: &mut [u8],
    ) -> Result<Option<(u32, usize)>, CombineError> {
        let dest = if out.len() >= self.config.frame_bytes {
            out
        } else {
            &mut self.frame
        };
        let rw = self.config.schema.row_words();
        let len = {
            let part = &self.parts[partition as usize];
            let batch = Batch {
                key_offsets: &part.key_offsets[..=n],
                keys: &part.keys,
                rows: &part.rows[..n * rw],
                sketches: &[],
            };
            frame::encode(dest, &self.config.schema, Label::NONE, passed, batch)
        };
        self.parts[partition as usize].clear();
        self.note_frame(len, n);
        self.drain = Drain::None;
        if self.sealing_all {
            self.arm_next_part();
        }
        Ok(Some((partition, len)))
    }

    fn next_table_frame(
        &mut self,
        mut next: usize,
        passed: u64,
        flush_passed: u64,
        groups: usize,
        out: &mut [u8],
    ) -> Result<Option<(u32, usize)>, CombineError> {
        let payload = self.config.frame_bytes - HEADER_BYTES;
        let (mut n, mut partition) = (0, None);
        let mut staged_bytes = 0u64;
        {
            let schema = &self.config.schema;
            let mut staged = Staged {
                key_offsets: &mut self.key_offsets,
                keys: &mut self.keys,
                rows: &mut self.rows,
                sketches: &mut self.sink,
            };
            staged.sketches.clear();
            let table = self.table.as_ref().expect("local combining");
            while next < table.len() {
                let id = self.order[next] as usize;
                let p = self.partition[id];
                if partition.is_some_and(|q| q != p) {
                    break;
                }
                let (key, row) = (table.key(id), table.row(id));
                let fits =
                    frame::stage(schema, payload, &mut staged, n, key, row, table.sketches())
                        .map_err(|_| {
                            CombineError::Internal("a frame's sketches do not fit its sink")
                        })?;
                if !fits {
                    break;
                }
                staged_bytes += (key.len() + row.len() * 8) as u64;
                (n, partition, next) = (n + 1, Some(p), next + 1);
            }
        }
        self.staged += staged_bytes;
        let Some(p) = partition else {
            return Err(CombineError::Internal(
                "a group does not fit an empty frame",
            ));
        };
        let ended = next >= self.table.as_ref().expect("local combining").len();
        if ended {
            clear(self.table.as_mut().expect("local combining"));
            self.drain = Drain::None;
            self.maybe_adapt(flush_passed, groups);
        } else {
            self.drain = Drain::Table {
                next,
                passed: 0,
                flush_passed,
                groups,
            };
        }
        let dest = if out.len() >= self.config.frame_bytes {
            out
        } else {
            &mut self.frame
        };
        let rw = self.config.schema.row_words();
        let batch = Batch {
            key_offsets: &self.key_offsets[..=n],
            keys: &self.keys,
            rows: &self.rows[..n * rw],
            sketches: self.sink.bytes(),
        };
        let len = frame::encode(dest, &self.config.schema, Label::NONE, passed, batch);
        self.note_frame(len, n);
        Ok(Some((p, len)))
    }

    /// Write each of `order`'s rows as a one-row partial of `refs[row]`'s key to that key's
    /// partition. `order[i]` indexes `refs` and `inputs`. Returns how many leading `order`
    /// entries were staged; fewer than all when a partition's buffer is full, and the caller
    /// then takes it and writes the rest. Order need not be partition-major.
    pub fn write(
        &mut self,
        key_offsets: &[u32],
        keys: &[u8],
        refs: &[u32],
        inputs: &[(Input, i8)],
        order: &[u32],
    ) -> Result<usize, CombineError> {
        if self.drain.busy() {
            return Err(CombineError::Flushing);
        }
        if !self.forwarding {
            return Err(CombineError::Internal("write is for forwarding"));
        }
        self.check_keys(key_offsets)?;
        for (j, &row) in order.iter().enumerate() {
            let i = row as usize;
            let key_i = refs[i];
            if (key_i as usize).saturating_add(1) >= key_offsets.len() {
                continue;
            }
            let key = &keys
                [key_offsets[key_i as usize] as usize..key_offsets[key_i as usize + 1] as usize];
            if !self.append(key, inputs, i)? {
                return Ok(j);
            }
        }
        Ok(order.len())
    }

    /// Encode `inputs[row]` as a one-row partial into `key`'s partition buffer. `Ok(false)` if
    /// that buffer was full: nothing staged for this row, a frame is ready, and the caller
    /// retries this row after taking it.
    pub fn append(
        &mut self,
        key: &[u8],
        inputs: &[(Input<'_>, i8)],
        row: usize,
    ) -> Result<bool, CombineError> {
        if self.drain.busy() {
            return Err(CombineError::Flushing);
        }
        if !self.forwarding {
            return Err(CombineError::Internal("append is for forwarding"));
        }
        let longest = self
            .config
            .schema
            .max_key_bytes_in(self.config.frame_bytes - HEADER_BYTES);
        if key.len() > longest {
            return Err(CombineError::KeyTooLong);
        }
        let p = partition_of(&self.config, key);
        if !self.stage_one(p, key, inputs, row)? {
            self.seal_part(p)?;
            return Ok(false);
        }
        self.inserted += 1;
        self.consumed += 1;
        Ok(true)
    }

    fn stage_one(
        &mut self,
        p: u32,
        key: &[u8],
        inputs: &[(Input<'_>, i8)],
        row: usize,
    ) -> Result<bool, CombineError> {
        let rw = self.config.schema.row_words();
        let payload = part_payload(&self.config);
        let part = &mut self.parts[p as usize];
        let n = part.n;
        let start = part.key_offsets.get(n).copied().unwrap_or(0) as usize;
        let end = start + key.len();
        let room = n + 1 < part.key_offsets.len()
            && frame::fits(&self.config.schema, payload, n + 1, end, 0);
        if !room {
            if n == 0 {
                return Err(CombineError::Internal(
                    "a group does not fit an empty frame",
                ));
            }
            return Ok(false);
        }
        encode_one(
            self.config.schema.aggs(),
            inputs,
            row,
            &mut part.rows[n * rw..][..rw],
        )
        .map_err(CombineError::Agg)?;
        part.keys[start..end].copy_from_slice(key);
        part.key_offsets[n + 1] = end as u32;
        part.n = n + 1;
        self.staged += (key.len() + rw * 8) as u64;
        Ok(true)
    }

    fn stage_encoded(&mut self, p: u32, key: &[u8], row: &[u64]) -> Result<bool, CombineError> {
        let payload = part_payload(&self.config);
        let part = &mut self.parts[p as usize];
        let n = part.n;
        if n + 1 >= part.key_offsets.len() {
            if n == 0 {
                return Err(CombineError::Internal(
                    "a group does not fit an empty frame",
                ));
            }
            return Ok(false);
        }
        let start = part.key_offsets[n] as usize;
        let end = start + key.len();
        if !frame::fits(&self.config.schema, payload, n + 1, end, 0) {
            if n == 0 {
                return Err(CombineError::Internal(
                    "a group does not fit an empty frame",
                ));
            }
            return Ok(false);
        }
        let rw = self.config.schema.row_words();
        part.rows[n * rw..][..rw].copy_from_slice(row);
        part.keys[start..end].copy_from_slice(key);
        part.key_offsets[n + 1] = end as u32;
        part.n = n + 1;
        self.staged += (key.len() + rw * 8) as u64;
        Ok(true)
    }

    fn seal_part(&mut self, p: u32) -> Result<(), CombineError> {
        let n = self.parts[p as usize].n;
        if n == 0 {
            return Err(CombineError::Internal(
                "a group does not fit an empty frame",
            ));
        }
        let passed = core::mem::take(&mut self.passed);
        self.flushes += 1;
        self.drain = Drain::Ready {
            partition: p,
            n,
            passed,
        };
        Ok(())
    }

    fn arm_next_part(&mut self) {
        for (i, part) in self.parts.iter().enumerate() {
            if part.n > 0 {
                let passed = core::mem::take(&mut self.passed);
                self.flushes += 1;
                self.drain = Drain::Ready {
                    partition: i as u32,
                    n: part.n,
                    passed,
                };
                return;
            }
        }
        self.sealing_all = false;
    }

    /// Seal every non-empty partition buffer so [`Self::next_frame`] can encode them.
    pub fn seal(&mut self) -> Result<(), CombineError> {
        self.flush();
        Ok(())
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
