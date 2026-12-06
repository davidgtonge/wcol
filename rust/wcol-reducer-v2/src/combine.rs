//! A scan's combiner (`docs/v2-host.md`): rows' one-row states merged into a table of groups,
//! and the table sent on, when full and at the end, as frames to the reducer each group
//! belongs to.
//!
//! Every buffer is allocated by [`Combiner::new`], [`Combiner::bytes_for`] bytes of them;
//! [`Combiner::add`] and the flush never allocate. A combiner never spills: a flush is how it
//! makes room, and the reducers merge what several flushes send.
//!
//! A group's reducer is a hash of its canonical key, so every scan of a job sends a group to
//! the same one. The hash is xxh3, seeded: independent of the table's own index hash, so a
//! reducer's groups do not crowd its table's slots.

use crate::agg::{update, update_sketches, Agg, AggError, Input};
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

pub struct Combiner {
    config: CombinerConfig,
    table: GroupTable,
    /// Rows that passed the filter since the last flush.
    passed: u64,
    /// Each group's partition, then a flush's group ids by partition.
    partition: Box<[u32]>,
    order: Box<[u32]>,
    /// Per partition, where its ids start in `order`: one more than the partitions.
    starts: Box<[u32]>,
    /// Where a flush is in `order`, and the rows its next frame carries; `None` when filling.
    /// While `Some`, groups remain to be sent: the last frame ends the flush.
    flush: Option<(usize, u64)>,
    /// The frame being filled, and the frame written.
    key_offsets: Box<[u32]>,
    keys: Box<[u8]>,
    rows: Box<[u64]>,
    sink: Arena,
    frame: Box<[u8]>,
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

impl Combiner {
    /// The bytes [`Combiner::new`] allocates for `config`, or why it would fail.
    pub fn bytes_for(config: &CombinerConfig) -> Result<usize, ConfigError> {
        let z = sizes(config)?;
        let rw = config.schema.row_words();
        let table = table::bytes_for(config.groups, config.key_bytes, config.sketch_bytes, rw)?;
        let words = || {
            let ids = config
                .groups
                .checked_mul(2)?
                .checked_add(config.partitions as usize + 1)?
                .checked_mul(4)?;
            let offsets = z.frame_rows.checked_add(1)?.checked_mul(4)?;
            let rows = z.frame_rows.checked_mul(rw)?.checked_mul(8)?;
            table
                .checked_add(ids)?
                .checked_add(offsets)?
                .checked_add(z.frame_keys)?
                .checked_add(rows)?
                .checked_add(z.frame_sketches)?
                .checked_add(z.payload + HEADER_BYTES)
        };
        words().ok_or(ConfigError::TooLarge)
    }

    pub fn new(config: CombinerConfig) -> Result<Self, ConfigError> {
        Self::bytes_for(&config)?;
        let z = sizes(&config)?;
        let rw = config.schema.row_words();
        Ok(Self {
            table: GroupTable::new(config.groups, config.key_bytes, config.sketch_bytes, rw)?,
            passed: 0,
            partition: filled(config.groups, 0)?,
            order: filled(config.groups, 0)?,
            starts: filled(config.partitions as usize + 1, 0)?,
            flush: None,
            key_offsets: filled(z.frame_rows + 1, 0)?,
            keys: filled(z.frame_keys, 0)?,
            rows: filled(z.frame_rows * rw, 0)?,
            sink: Arena::new(z.frame_sketches)?,
            frame: filled(z.payload + HEADER_BYTES, 0)?,
            config,
        })
    }

    /// Count `rows` that passed the filter: the next flush's first frame carries them.
    pub fn pass(&mut self, rows: u64) {
        self.passed += rows;
    }

    /// Merge `batch`'s rows, one-row partials of the config's schema, into their groups.
    /// Returns how many leading rows it took: fewer than all when the table is full, and the
    /// caller then flushes and adds the rest.
    pub fn add(&mut self, batch: Batch) -> Result<usize, CombineError> {
        if self.flush.is_some() {
            return Err(CombineError::Flushing);
        }
        self.check_keys(batch.key_offsets)?;
        match upsert(&mut self.table, self.config.schema.aggs(), batch) {
            Ok(Consumed::All) => Ok(batch.len()),
            Ok(Consumed::Full(n, _)) => Ok(n),
            Err(e) => Err(CombineError::Agg(e)),
        }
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
        if self.flush.is_some() {
            return Err(CombineError::Flushing);
        }
        self.check_keys(key_offsets)?;
        let n = key_offsets.len().saturating_sub(1);
        let rw = self.config.schema.row_words();
        for (i, id) in ids[..n].iter_mut().enumerate() {
            let key = &keys[key_offsets[i] as usize..key_offsets[i + 1] as usize];
            *id = match group(&mut self.table, key) {
                Ok(Group::Old(id)) => id as u32,
                Ok(Group::New(id)) => {
                    self.table.states_mut().0[id * rw..][..rw].fill(0);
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
        if self.flush.is_some() {
            return Err(CombineError::Flushing);
        }
        let aggs = self.config.schema.aggs();
        if inputs.len() != aggs.len() {
            return Err(CombineError::Internal("an input for each aggregate"));
        }
        let rw = self.config.schema.row_words();
        let (rows, arena) = self.table.states_mut();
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

    /// Whether the table holds no groups.
    pub fn is_empty(&self) -> bool {
        self.table.is_empty()
    }

    /// Start sending the table on: take its frames with [`Combiner::next_frame`]. A table of
    /// no groups sends nothing, its passed rows dropped, as the engine's combiner does.
    pub fn flush(&mut self) {
        if self.flush.is_some() {
            return;
        }
        let passed = core::mem::take(&mut self.passed);
        let (n, partitions) = (self.table.len(), self.config.partitions as usize);
        if n == 0 {
            return;
        }
        for id in 0..n {
            self.partition[id] = partition_of(&self.config, self.table.key(id));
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
        self.flush = Some((0, passed));
    }

    /// The partition of the frame [`Combiner::next_frame`] would write, without writing it, so
    /// a host can wait for that port's room; `None` when no flush has frames left.
    pub fn next_partition(&self) -> Option<u32> {
        let (next, _) = self.flush?;
        Some(self.partition[self.order[next] as usize])
    }

    /// The flush's next frame: its partition, and the frame (header and payload), at most
    /// `frame_bytes`. The last frame ends the flush, the table empty again; `None` when
    /// no flush has frames left.
    pub fn next_frame(&mut self) -> Result<Option<(u32, &[u8])>, CombineError> {
        let Some((mut next, passed)) = self.flush else {
            return Ok(None);
        };
        let schema = &self.config.schema;
        let mut staged = Staged {
            key_offsets: &mut self.key_offsets,
            keys: &mut self.keys,
            rows: &mut self.rows,
            sketches: &mut self.sink,
        };
        staged.sketches.clear();
        let (mut n, mut partition) = (0, None);
        while next < self.table.len() {
            let id = self.order[next] as usize;
            let p = self.partition[id];
            if partition.is_some_and(|q| q != p) {
                break;
            }
            let (key, row) = (self.table.key(id), self.table.row(id));
            let payload = self.config.frame_bytes - HEADER_BYTES;
            let fits = frame::stage(
                schema,
                payload,
                &mut staged,
                n,
                key,
                row,
                self.table.sketches(),
            )
            .map_err(|_| CombineError::Internal("a frame's sketches do not fit its sink"))?;
            if !fits {
                break;
            }
            (n, partition, next) = (n + 1, Some(p), next + 1);
        }
        let Some(p) = partition else {
            return Err(CombineError::Internal(
                "a group does not fit an empty frame",
            ));
        };
        if next < self.table.len() {
            self.flush = Some((next, 0));
        } else {
            clear(&mut self.table);
            self.flush = None;
        }
        let rw = schema.row_words();
        let batch = Batch {
            key_offsets: &self.key_offsets[..=n],
            keys: &self.keys,
            rows: &self.rows[..n * rw],
            sketches: self.sink.bytes(),
        };
        let len = frame::encode(&mut self.frame, schema, Label::NONE, passed, batch);
        Ok(Some((p, &self.frame[..len])))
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
