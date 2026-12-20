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

use crate::agg::{AggError, Input};
use crate::bypass::{self, Intake};
use crate::columns::Widths;
use crate::frame::{self, FrameStats, Label, RawRows, Rows};
use crate::pack::Packing;
use crate::raw::{self, Shape};
use crate::schema::{group_hash, key_hash, Schema};
use crate::stream::{HEADER_BYTES, MAX_FRAME};
use crate::table::{self, clear, group, Bytes, Find, GroupTable, KeyBatch, Part, TableMemory};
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
/// through as they are, in Raw frames.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum CombineMode {
    /// Start local. After a flush, if the table's States frames took as many bytes as the rows
    /// that went in would in Raw frames, switch to forwarding for the rest of the scan. Held
    /// states stay local.
    Adaptive,
    /// Always hash-aggregate in the scanner.
    #[default]
    LocalAggregate,
    /// Never hash-aggregate: each row goes into its partition's Raw frame.
    PartitionForward,
    /// Lab: always find keys' groups, never append ([`crate::bypass`] off).
    ByKey,
    /// Lab: no lookup at all. Each run of one key (the scan's keying folds it) is a group of
    /// its own, appended, and goes on as a partial.
    Runs,
    /// Lab: frozen membership. Find and insert keys until `groups` are indexed; then keys the
    /// table holds update their groups, and any other key is appended as a group of its own,
    /// until the table is full and flushes. Each flush starts learning again.
    Frozen { groups: usize },
    /// Lab: [`CombineMode::Frozen`] at the most groups whose index, hashes, keys and states
    /// fit `bytes` ([`groups_within`]): a working set sized for a core's L1d.
    FrozenBytes { bytes: usize },
}

/// Lab: the most groups, at least 8, whose index, hashes, keys and widest states fit `bytes`,
/// as [`table::bytes_for`] counts them, a canonical key taken as [`LAB_KEY_BYTES`].
pub fn groups_within(bytes: usize, config: &CombinerConfig) -> usize {
    let s = &config.schema;
    let state = s.columns().group_bytes(Widths::Widest);
    let fits = |groups: usize| {
        table::bytes_for(groups, groups * LAB_KEY_BYTES, 0, state, s.packing())
            .is_ok_and(|b| b <= bytes)
    };
    let mut groups = 8;
    while groups < config.groups && fits(groups + 1) {
        groups += 1;
    }
    groups
}

/// Lab: the bytes a canonical (variable-length) key is taken to store, for [`groups_within`].
pub const LAB_KEY_BYTES: usize = 24;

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
    /// Bytes of held states (sketches, text values) the table holds, at least
    /// [`Schema::max_sketch_bytes`].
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
    /// Lab: the Raw frames among them.
    pub raw: FrameStats,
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
        self.raw.absorb(other.raw);
        self.table.absorb(other.table);
    }
}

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

/// What `order` holds, while its frames are taken.
#[derive(Clone, Copy)]
enum Source {
    /// A flush's group ids; `rows` went into them, and `sent` bytes of frames went before them,
    /// for Adaptive.
    Table { rows: u64, sent: u64 },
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
    /// The open Raw frames wait to be closed, `partition`'s first.
    Close {
        partition: u32,
    },
}

/// A partition's Raw frame, open in its slot for more forwarded rows: its room, and what it
/// holds.
#[derive(Clone, Copy)]
struct Open {
    room: RawRows,
    held: RawRows,
}

/// What [`Combiner::next_frame_into`] did with the slot it was lent.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Wrote {
    /// `partition`'s frame, `len` bytes of it, header included, is closed: it goes.
    Frame { partition: u32, len: usize },
    /// Forwarded rows joined `partition`'s frame, open in the slot: the slot keeps it, and is
    /// lent for the partition again until it closes.
    Held { partition: u32 },
}

impl Drain {
    fn busy(&self) -> bool {
        !matches!(self, Drain::None)
    }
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

/// One partition's run of a flushed table's groups, read in place for [`frame::encode`].
struct Run<'a> {
    table: &'a GroupTable,
    ids: &'a [u32],
    /// A group's row, read out of the table's columns on its way into the frame.
    scratch: &'a mut [u64],
}

impl Run<'_> {
    /// The first `n` of the run: what one frame holds.
    fn take(self, n: usize) -> Self {
        Run {
            ids: &self.ids[..n],
            ..self
        }
    }
}

impl Rows for Run<'_> {
    fn count(&self) -> usize {
        self.ids.len()
    }

    fn key(&self, i: usize) -> &[u8] {
        self.table.key(self.ids[i] as usize)
    }

    fn hash(&self, i: usize) -> u64 {
        self.table.hash(self.ids[i] as usize)
    }

    fn row(&mut self, i: usize, _words: usize) -> (&[u64], &[u8]) {
        self.table.row(self.ids[i] as usize, self.scratch);
        (self.scratch, self.table.sketches())
    }

    fn put_rows(&mut self, words: usize, out: &mut [u8]) {
        self.table.put_rows(self.ids, words, out);
    }

    fn put_keys(&self, ends: &mut [u8], bytes: &mut [u8], hashes: &mut [u8]) -> usize {
        let ids = self.ids.iter().map(|&id| id as usize);
        self.table.put_keys(ids, ends, bytes, hashes)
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
                .checked_add(columns)?
                .checked_add(shape)?
                .checked_add(open?)
        })()
        .ok_or(ConfigError::TooLarge)
    }

    pub fn new(config: CombinerConfig) -> Result<Self, ConfigError> {
        Self::bytes_for(&config)?;
        let rw = config.schema.row_words();
        let mut table = match starts_forward(&config) {
            true => None,
            false => Some(GroupTable::new(
                config.groups,
                config.key_bytes,
                config.sketch_bytes,
                (config.schema.columns(), Widths::Widest),
                config.schema.packing(),
            )?),
        };
        let intake = match config.mode {
            CombineMode::Runs => Intake::Append { more: 0 },
            _ => Intake::FIRST,
        };
        if let Some(table) = &mut table {
            table.set_find(intake.find());
            match config.mode {
                CombineMode::Frozen { groups } => table.cap_index(groups)?,
                CombineMode::FrozenBytes { bytes } => {
                    let groups = groups_within(bytes, &config);
                    if std::env::var_os("WCOL_LAB_SAY").is_some() {
                        std::eprintln!("lab: l1:{bytes} indexes {groups} groups");
                    }
                    table.cap_index(groups)?
                }
                _ => {}
            }
        }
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
            intake,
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
        let batch = KeyBatch {
            offsets: key_offsets,
            bytes: keys,
            hashes,
        };
        let frozen = matches!(table.find(), Find::Frozen { .. });
        let (mut grouped, part) = group(table, batch, &mut ids[..n]);
        // Lab: a frozen-membership table whose index is full, with room left, stops indexing
        // and appends the keys it does not hold.
        let mut appended = match frozen {
            true => table.len() - before,
            false => 0,
        };
        let indexed_full = part == Some(Part::Groups) && table.find() == Find::ByKey;
        let freezes = matches!(
            self.config.mode,
            CombineMode::Frozen { .. } | CombineMode::FrozenBytes { .. }
        );
        if freezes && indexed_full && table.len() < table.capacity(Part::Groups) {
            table.freeze();
            let at = table.len();
            let rest = KeyBatch {
                offsets: &key_offsets[grouped..],
                bytes: keys,
                hashes: &hashes[grouped..],
            };
            let (more, _) = group(table, rest, &mut ids[grouped..n]);
            grouped += more;
            appended += table.len() - at;
        }
        self.stats.appended += appended as u64;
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
    /// applied, each wholly: fewer than all when the held states' arena is full, the rest
    /// untouched; the caller then flushes, and asks for the rest's ids again. An error is
    /// terminal: the batch's earlier rows were applied. When every aggregate is a
    /// COUNT(DISTINCT), rows update nothing ([`Schema::counts_only`]).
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
            true => states.update_held(arena, groups, inputs),
            false => Ok(groups.len()),
        };
        let n = n.map_err(CombineError::Agg)?;
        if !self.config.schema.counts_only() {
            states
                .update(&groups[..n], inputs)
                .map_err(CombineError::Agg)?;
        }
        self.stats.rows += groups[..n]
            .iter()
            .filter(|&&g| g != crate::agg::NO_GROUP)
            .count() as u64;
        Ok(n)
    }

    /// Every key as the schema's tables store it: packed at the packing's length, else
    /// `Internal`; canonical within a frame of the config's, else `KeyTooLong`.
    fn check_keys(&self, key_offsets: &[u32]) -> Result<(), CombineError> {
        let schema = &self.config.schema;
        if let Packing::Fixed(fixed) = schema.packing() {
            let len = fixed.key_len() as u32;
            return match key_offsets
                .windows(2)
                .all(|w| w[1].wrapping_sub(w[0]) == len)
            {
                true => Ok(()),
                false => Err(CombineError::Internal("a key not packed as the schema's")),
            };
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
    /// ([`Combiner::close`]).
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
    /// that ends does ([`Combiner::flush`]).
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
            Drain::Frames { partition, .. } | Drain::Close { partition } => Some(partition),
        }
    }

    /// Write the next frame into `out`, the slot of its partition ([`Self::next_partition`]):
    /// the table's groups, or a frame closing, go whole; forwarded rows join their partition's
    /// Raw frame, open in the slot until it is full or closed. The last frame ends the flush,
    /// the table empty again; `None` when no flush has frames left. An `out` shorter than
    /// `frame_bytes` is backpressure: nothing written, drain unchanged. A forwarded drain
    /// reads its rows from `rows`, the [`Forwarded`] given to [`Self::forward`].
    ///
    /// An open frame is the bytes of the slot it was opened in: the caller lends that slot,
    /// none of it sent, each time the partition is next, until the frame closes.
    pub fn next_frame_into(
        &mut self,
        out: &mut [u8],
        rows: Option<&Forwarded>,
    ) -> Result<Option<Wrote>, CombineError> {
        if out.len() < self.config.frame_bytes {
            return Ok(None);
        }
        let (source, next, end, partition, passed) = match self.drain {
            Drain::None => return Ok(None),
            Drain::Close { partition } => {
                let wrote = self.closed(out, partition)?;
                self.drain = match self.open_from(partition + 1) {
                    Some(partition) => Drain::Close { partition },
                    None => Drain::None,
                };
                return Ok(Some(wrote));
            }
            Drain::Frames {
                source,
                next,
                end,
                partition,
                passed,
            } => (source, next, end, partition, passed),
        };
        let (n, wrote) = match (source, rows) {
            (Source::Table { .. }, _) => {
                let (schema, payload) =
                    (&self.config.schema, self.config.frame_bytes - HEADER_BYTES);
                let mut run = Run {
                    table: self.table.as_ref().expect("a table drain has its table"),
                    ids: &self.order[next..self.starts[partition as usize] as usize],
                    scratch: &mut self.row,
                };
                let (n, _) = frame::fitting(schema, payload, &mut run);
                if n == 0 {
                    return Err(no_room());
                }
                let len = frame::encode(out, schema, Label::NONE, passed, run.take(n));
                self.stats.sent.note(len, n);
                (n, Wrote::Frame { partition, len })
            }
            (Source::Forwarded, Some(rows)) => self.join(out, rows, partition, next)?,
            (Source::Forwarded, None) => {
                return Err(CombineError::Internal("a forwarded drain without its rows"));
            }
        };
        let next = next + n;
        if next < end {
            self.drain = Drain::Frames {
                source,
                next,
                end,
                partition: run_at(&self.starts, next),
                passed: 0,
            };
            return Ok(Some(wrote));
        }
        // The table stays whole until its groups are written.
        self.drain = Drain::None;
        if let Source::Table { rows, sent } = source {
            let table = self.table.as_mut().expect("a table drain has its table");
            clear(table);
            // Lab modes keep their intake: by key, appending, or learning again (frozen).
            if let CombineMode::Adaptive | CombineMode::LocalAggregate = self.config.mode {
                self.intake = bypass::next(self.intake, COMBINING);
            }
            table.set_find(self.intake.find());
            self.maybe_adapt(rows, end, self.stats.sent.bytes - sent);
        }
        Ok(Some(wrote))
    }

    /// Put `partition`'s forwarded rows, its run of the order from `next`, in its frame open in
    /// `out`, opening one there if it has none, as many as fit; then close the frame if it is
    /// full, or these rows cannot join it. Returns how many rows went in, and what was written.
    // Kept out of `next_frame_into`, so the row-at-a-time key reads are inlined into the loop
    // that writes them.
    #[inline(never)]
    fn join(
        &mut self,
        out: &mut [u8],
        rows: &Forwarded,
        partition: u32,
        next: usize,
    ) -> Result<(usize, Wrote), CombineError> {
        let schema = &self.config.schema;
        // The inputs `forward` laid the rows out by.
        if rows.inputs.len() != schema.aggs().len() {
            return Err(CombineError::Internal("an input for each aggregate"));
        }
        let p = partition as usize;
        let ids = &self.order[next..self.starts[p] as usize];
        let keyed = keyed(schema, rows);
        let open = match self.open[p] {
            Some(open) => {
                let head = &out[frame::raw_parts(schema, open.room)[3]..];
                if !self.shape.joins(head, rows.inputs) {
                    return Ok((0, self.closed(out, partition)?));
                }
                open
            }
            None => {
                let key_len = match schema.packing() {
                    Packing::Fixed(fixed) => fixed.key_len(),
                    // Room for keys as long as these on average, and for the first.
                    Packing::Canonical => {
                        let lens = ids.iter().map(|&row| keyed(row).0.len());
                        let first = lens.clone().next().unwrap_or(0);
                        lens.sum::<usize>().div_ceil(ids.len().max(1)).max(first)
                    }
                };
                let (head, row) = (
                    self.shape.head_bytes(rows.inputs.len()),
                    self.shape.row_bytes(),
                );
                let payload = self.config.frame_bytes - HEADER_BYTES;
                let room =
                    frame::raw_room(schema, payload, head, row, key_len).ok_or_else(no_room)?;
                let inputs = frame::raw_parts(schema, room)[3];
                self.shape.put_head(&mut out[inputs..], rows.inputs);
                Open {
                    room,
                    held: RawRows::default(),
                }
            }
        };
        let keys = ids.iter().map(
            #[inline(always)]
            |&row| keyed(row),
        );
        let held = frame::put_raw_keys(out, schema, open.room, open.held, keys);
        if held.rows == 0 {
            return Err(no_room());
        }
        let n = held.rows - open.held.rows;
        let inputs = frame::raw_parts(schema, open.room)[3];
        let (cap, at) = (open.room.rows, open.held.rows);
        let section = &mut out[inputs..];
        self.shape
            .put_rows(section, cap, at, rows.inputs, &ids[..n]);
        self.open[p] = Some(Open { held, ..open });
        if n < ids.len() || held.rows == cap {
            return Ok((n, self.closed(out, partition)?));
        }
        Ok((n, Wrote::Held { partition }))
    }

    /// Close `partition`'s open frame in `out`, with the passed rows not yet sent.
    fn closed(&mut self, out: &mut [u8], partition: u32) -> Result<Wrote, CombineError> {
        let Open { room, held } = self.open[partition as usize]
            .take()
            .ok_or(CombineError::Internal("a frame closed that is not open"))?;
        let passed = core::mem::take(&mut self.passed);
        let len = frame::close_raw(out, &self.config.schema, room, held, passed);
        self.stats.sent.note(len, held.rows);
        self.stats.raw.note(len, held.rows);
        Ok(Wrote::Frame { partition, len })
    }
}

fn no_room() -> CombineError {
    CombineError::Internal("a group does not fit an empty frame")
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
pub(crate) fn route(hash: u64, partitions: u32) -> u32 {
    (((hash >> 32) * u64::from(partitions)) >> 32) as u32
}

#[cfg(test)]
mod tests;
