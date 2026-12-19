//! WCOL's reducer: merges the partial aggregates arriving on many input streams into one
//! partial, spilling partitions of its groups whenever its resident groups run out.
//!
//! Sans-I/O. The host calls [`step`] with an [`Event`] and performs the [`Action`] it returns:
//! it lends input buffers with [`input_lend`], writes and reads spill runs, and sends output
//! frames.
//! Each operation carries an [`Op`]; the completion naming it resumes the reducer, and a stale
//! or duplicate completion is ignored.
//!
//! Every piece of state has one owner, [`Reducer`]:
//! - `streams`: input, lent. A stream's read cursor is its only progress; a frame
//!   stays in its stream, and a lent buffer holding it stays lent, until every row of it has
//!   been applied.
//! - `frame`: the one frame being applied, and `next`, the first row of it not yet applied.
//!   Nothing else tracks input progress. The frame is checked whole when it is taken, then
//!   copied a slice of rows at a time into `ws.key_offsets`/`ws.rows`, whose keys and sketches
//!   stay in the frame; which slice is held there is a cache, re-derivable from the frame.
//! - `table`: resident groups. `partitions`: the groups spilled and not yet output, by
//!   partition, each its newest segment, whose header links the one before ([`spill`]).
//!   `rebuild`: the partition being read back, and where.
//! - `phase`: what the reducer is doing. `pending`: the one operation it waits for.
//!
//! [`Reducer::bytes_for`] is the most a reducer holds, but for a carry of [`MAX_FRAME`] a stream
//! allocates the first time a lent buffer cuts a frame. What it spilled is in it: a partition is
//! one descriptor, its segments a list on the host.
//! [`Reducer::new`] opens with less: a table of [`Config::start_groups`] groups, and nothing to
//! spill with. [`Reducer::floor_bytes`] counts that table and what a spill allocates
//! ([`Reducer::spill_bytes`]). When the table's part runs out, [`step`] asks the host for the
//! bytes to grow it, about doubling up to the config's size ([`Action::Grow`]). It grows only
//! when the host grants them, and spills when the host refuses or the part is already at that
//! size. Before its first spill it may grow past that size, into half of what it and the blocks
//! share, so that groups that fit them never spill; that spill gives the blocks what it held
//! past it. A rebuild opens it again at its opening size, and grows it as its partitions need:
//! past that size, into what the blocks kept in memory leave of [`Config::block_memory`],
//! rather than split a partition. A host that grants every growth
//! sees the spills of a reducer opened at full size. The
//! spill block and the list of partitions are allocated at the first spill, and the read buffer
//! at the first rebuild.
//! `bytes_for` counts the old buffer a growing part holds beside its new one.
#![forbid(unsafe_code)]

pub mod agg;
pub mod arena;
mod bypass;
mod bytes;
mod columns;
pub mod combine;
mod fold;
pub mod frame;
mod heap;
mod key;
pub mod pack;
mod rank;
mod raw;
mod run;
pub mod schema;
pub mod sketch;
mod spill;
pub mod stream;
pub mod table;
#[cfg(test)]
mod testutil;
pub mod text;

use agg::AggError;
use arena::Arena;
use columns::Widen;
pub use columns::Widths;
pub use combine::CombineStats;
use frame::DecodeError;
pub use key::{Fold, Layout};
pub use schema::{canonical_key_hash, key_hash};
use schema::{Keys, Schema};
pub use spill::{SpillStats, Volume};
use stream::{
    Frame, FrameKind, StreamError, StreamState, StreamStatus, HEADER_BYTES, MAX_FRAME, MAX_PAYLOAD,
};
use table::{upsert, Batch, Consumed, GroupTable, Part};

#[derive(Clone, Debug, PartialEq)]
pub struct Config {
    pub schema: Schema,
    pub inputs: usize,
    /// The longest output frame, header included: the host's output slot, which then holds
    /// whole frames. At most [`MAX_FRAME`], and at least a frame of one group of
    /// [`Config::written`] with no string values and its sketches at their largest. A group
    /// whose key such a frame cannot hold fails the reducer ([`Error::KeyTooLong`]).
    pub frame_bytes: usize,
    /// The schema output frames are written in, when it is not the schema's output: one of the
    /// same key parts, stored as the output stores them ([`Schema::packing`]), whose aggregates
    /// include the output's, matched by wire kind and column, and are empty in every row for the
    /// rest. Reducers of one grouping key but different
    /// aggregates pad their output to one schema, so that one finaliser reads it all.
    pub emit: Option<Schema>,
    /// Resident groups at most while receiving once the reducer has spilled, a spill starting
    /// when a new group does not fit them: the working set the reducer prefers. Before its first
    /// spill, and in a rebuild rather than split a partition, it may hold more, within
    /// [`Config::block_memory`].
    pub groups: usize,
    /// Groups the table opens with, from 1 to `groups`; past half of `groups` it opens at
    /// `groups`. Its arenas open at the same share. A full part about doubles, up to the
    /// config's size, as the host grants it ([`Action::Grow`]), before the table spills.
    pub start_groups: usize,
    /// Bytes of the key arena, which holds keys with a string part, at least
    /// [`Schema::max_key_bytes`]: a spill also starts when a new group's key does not fit them.
    /// Packed keys take their length a group, in no arena ([`Schema::packing`]), so for them
    /// this is only that least.
    pub key_bytes: usize,
    /// Bytes of resident sketches at most, at least [`Config::min_sketch_bytes`]. A spill also
    /// starts when a row's sketches need more.
    pub sketch_bytes: usize,
    /// Bytes per spill write and per segment read: a segment's header and a block of one
    /// longest group (a longest key and a row) at least ([`Config::min_io_bytes`]).
    pub io_bytes: usize,
    /// Bytes of spilled blocks the reducer keeps in memory, as the host grants them, rather than
    /// write to the host: a run's blocks stay in memory while these hold one more, and the rest
    /// of the run goes to the host. A rebuild reads a block in memory where it lies, as it reads
    /// one the host fills. 0 writes every block to the host. A rebuild's table may take what
    /// the blocks leave of these bytes, past the config's size; before its first spill, a
    /// receiving table may take half of what they and the config's table add up to, when that
    /// is more than the config's table ([`receiving_room`]).
    pub block_memory: usize,
    /// Bytes of the receiving table and `ws.order`, about what a cache holds, past which the
    /// table grows only once its keys repeat ([`bypass::Seen`]): each growth past them decides.
    /// A table whose keys hardly repeat stays at this size and spills each filling, while the
    /// host keeps its blocks in memory; the rebuild then combines a partition at a time, in a
    /// table of about the partition's size.
    pub window_bytes: usize,
    /// The query's LIMIT, from the reducer's spec.
    pub limit: Limit,
}

/// The query's HAVING and LIMIT as the planner gives the reducer: the count its groups must
/// have, rows to skip, rows to fetch, the aggregate whose count ranks the groups
/// (`ORDER BY count DESC`), and the order of groups tied on it. Every output partial is
/// labelled with the limit; inputs' own labels are ignored.
///
/// HAVING drops a group before the rank sees it, so the planner gives it only to a reducer whose
/// groups are whole: the reducers of a graph partitioned by the group keys, or else the
/// finaliser's merge.
///
/// A rank under a limit keeps only the `skip + fetch` first groups in rank order: the highest
/// count first, then the tie order. It holds that many counts and keys to find them, and for
/// pairs, which fold as they are output, their records ([`Reducer::rank_bytes`]), which
/// [`Reducer::bytes_for`] counts. A reducer that spilled cuts each partition so: it outputs up to
/// that many groups a partition. A host whose budget the rank exceeds plans the reducer
/// without it: the finalizer cuts the same groups, from more of them.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Limit {
    pub skip: u64,
    pub fetch: Option<u64>,
    pub cut: Cut,
    /// The output's key parts that order groups of one count, each ascending with NULLs last,
    /// as the query's ORDER BY does; groups they leave tied go by canonical key.
    pub ties: Vec<usize>,
    pub having: Option<CountBound>,
}

/// Which groups a reducer outputs under a LIMIT. A cut drops groups, so the planner gives one
/// only to a reducer whose groups are whole.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Cut {
    /// Every group: the LIMIT only labels the frames.
    #[default]
    None,
    /// Any `skip + fetch` groups, as an unordered LIMIT may return: the first the reducer
    /// outputs, after which it reads no more of its spilled partitions. Only a grouped query's
    /// groups, not pairs, which fold as they are output.
    Any,
    /// The first `skip + fetch` groups by the count of an aggregate, an index into the schema's
    /// aggregates, which must be a COUNT or COUNT(DISTINCT) of a grouped query: the rank.
    Rank(usize),
}

/// A HAVING over one COUNT of a grouped query, which has no COUNT(DISTINCT): the groups whose
/// count of aggregate `aggregate` is within `min..=max`. None are when `min > max`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CountBound {
    pub aggregate: usize,
    pub min: u64,
    pub max: u64,
}

/// An operation's identity. 64 bits, so ids never repeat within a job.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Op(u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Event {
    Poll,
    InputEnded {
        stream: usize,
    },
    /// `stream`'s producer never opened it: it contributes nothing and sends no End frame.
    InputAbsent {
        stream: usize,
    },
    Done(Op),
    IoFailed(Op),
    /// The host refused [`Action::Grow`] `op`: the table spills instead.
    Refused(Op),
}

#[derive(Debug)]
pub enum Action<'a> {
    /// Every open stream is waiting for bytes.
    NeedInput,
    /// Append `bytes` to spill run `run`. Nothing reads the run until it is sealed.
    Write {
        op: Op,
        run: u64,
        bytes: &'a [u8],
    },
    /// Fill `buf` from spill run `run` at `offset`. The reducer reads the run on from there up to
    /// `until`, its segment's end, before it reads elsewhere: a host may read ahead that far.
    Read {
        op: Op,
        run: u64,
        offset: u64,
        until: u64,
        buf: &'a mut [u8],
    },
    /// Send `frame` downstream: encode it where it goes, or read its groups in place.
    Output {
        op: Op,
        frame: OutputFrame<'a>,
    },
    /// Make spill run `run` durable and readable: every write to it has completed and none
    /// follows. The reducer releases the groups the run holds only once this completes.
    Seal {
        op: Op,
        run: u64,
    },
    /// Grant the bytes to grow the table's part that ran out, before it grows
    /// (`docs/native-host.md` section 6). `extra_bytes` stay with the reducer until it is
    /// dropped. `temporary_bytes`, the old buffer a growth holds beside its new one, are free
    /// again once the step that grows returns: the one [`Event::Done`] `op` is given to.
    /// [`Event::Refused`] spills instead.
    Grow {
        op: Op,
        extra_bytes: usize,
        temporary_bytes: usize,
    },
    Finished,
    Failed(Error),
}

/// One output frame, held as its groups rather than encoded: the host encodes it where it
/// sends it, its output slot ([`OutputFrame::write`]), or reads the groups where they lie
/// ([`OutputFrame::groups`]). They stay put until the host completes the output.
pub struct OutputFrame<'a> {
    bytes: usize,
    partial: Option<Partial<'a>>,
}

/// A Partial frame's groups and what its header says.
struct Partial<'a> {
    schema: &'a Schema,
    label: frame::Label,
    passed: u64,
    groups: OutputGroups<'a>,
}

/// Where an output frame's groups lie: staged by the reducer (groups folded from pairs, or a
/// rank's kept ones), or a run of the table's own, read in place as the combiner's are.
enum OutputGroups<'a> {
    Staged(Batch<'a>),
    Table(TableRows<'a>),
}

/// The table's groups `ids`, in id order: each row read out of the table's columns into `row`,
/// and with [`Config::emit`] padded into `padded` as `from` maps its words.
struct TableRows<'a> {
    table: &'a GroupTable,
    ids: core::ops::Range<usize>,
    row: &'a mut [u64],
    emit: Option<(&'a [Option<u32>], &'a mut [u64])>,
}

impl frame::Rows for TableRows<'_> {
    fn count(&self) -> usize {
        self.ids.len()
    }

    fn key(&self, i: usize) -> &[u8] {
        self.table.key(self.ids.start + i)
    }

    fn hash(&self, i: usize) -> u64 {
        self.table.hash(self.ids.start + i)
    }

    fn row(&mut self, i: usize, _words: usize) -> (&[u64], &[u8]) {
        self.table.row(self.ids.start + i, self.row);
        // Padding moves sketch slots as they are: they still point into the table's sketches.
        match &mut self.emit {
            Some((from, padded)) => {
                spill::pad(from, self.row, padded);
                (padded, self.table.sketches())
            }
            None => (self.row, self.table.sketches()),
        }
    }

    fn put_rows(&mut self, words: usize, out: &mut [u8]) {
        for i in 0..self.count() {
            frame::put_words(self.row(i, words).0, &mut out[8 * words * i..]);
        }
    }

    fn put_keys(&self, ends: &mut [u8], bytes: &mut [u8], hashes: &mut [u8]) -> usize {
        self.table.put_keys(self.ids.clone(), ends, bytes, hashes)
    }
}

impl frame::Rows for OutputGroups<'_> {
    fn count(&self) -> usize {
        match self {
            OutputGroups::Staged(batch) => batch.count(),
            OutputGroups::Table(rows) => rows.count(),
        }
    }

    fn key(&self, i: usize) -> &[u8] {
        match self {
            OutputGroups::Staged(batch) => batch.key(i),
            OutputGroups::Table(rows) => rows.key(i),
        }
    }

    fn hash(&self, i: usize) -> u64 {
        match self {
            OutputGroups::Staged(batch) => frame::Rows::hash(batch, i),
            OutputGroups::Table(rows) => rows.hash(i),
        }
    }

    fn row(&mut self, i: usize, words: usize) -> (&[u64], &[u8]) {
        match self {
            OutputGroups::Staged(batch) => frame::Rows::row(batch, i, words),
            OutputGroups::Table(rows) => rows.row(i, words),
        }
    }

    fn put_rows(&mut self, words: usize, out: &mut [u8]) {
        match self {
            OutputGroups::Staged(batch) => batch.put_rows(words, out),
            OutputGroups::Table(rows) => rows.put_rows(words, out),
        }
    }

    fn put_keys(&self, ends: &mut [u8], bytes: &mut [u8], hashes: &mut [u8]) -> usize {
        match self {
            OutputGroups::Staged(batch) => batch.put_keys(ends, bytes, hashes),
            OutputGroups::Table(rows) => rows.put_keys(ends, bytes, hashes),
        }
    }
}

impl<'a> OutputFrame<'a> {
    const END: OutputFrame<'static> = OutputFrame {
        bytes: HEADER_BYTES,
        partial: None,
    };

    /// Its bytes on the wire, header included: at most [`Config::frame_bytes`].
    pub fn bytes(&self) -> usize {
        self.bytes
    }

    /// Encode it at the start of `out`, at least [`OutputFrame::bytes`] long.
    pub fn write(&mut self, out: &mut [u8]) {
        match &mut self.partial {
            Some(p) => {
                let len = frame::encode(out, p.schema, p.label, p.passed, &mut p.groups);
                debug_assert_eq!(len, self.bytes);
            }
            None => stream::write_header(out, FrameKind::End, 0),
        }
    }

    /// A Partial frame's groups, rows of [`Config::written`] read where they lie; none for the
    /// End frame.
    pub fn groups(&mut self) -> Option<impl frame::Rows + use<'_, 'a>> {
        self.partial.as_mut().map(|p| &mut p.groups)
    }
}

impl std::fmt::Debug for OutputFrame<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let groups = self.partial.as_ref().map(|p| frame::Rows::count(&p.groups));
        f.debug_struct("OutputFrame")
            .field("bytes", &self.bytes)
            .field("groups", &groups)
            .finish()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Stream {
        stream: usize,
        error: StreamError,
    },
    Decode {
        stream: usize,
        error: DecodeError,
    },
    UnexpectedFrame {
        stream: usize,
        kind: FrameKind,
    },
    NoSuchStream(usize),
    Aggregate(AggError),
    /// A spill run read back holds a segment whose header does not describe the schema's
    /// columns, a block whose check does not match or whose key or sketch bytes are not framed
    /// as a segment's, or a segment that ends partway through a block.
    CorruptRun(u64),
    /// The inputs' filter-passed rows add up to more than `u64::MAX`.
    PassedRowsOverflow,
    Io(Op),
    /// The allocator refused to grow a buffer within [`Reducer::bytes_for`].
    OutOfMemory,
    /// A group's key is longer than an output frame of [`Config::frame_bytes`] holds: a string
    /// value too long for the host's slot.
    KeyTooLong,
    /// A broken invariant: a bug in the reducer, never caused by input.
    Internal(&'static str),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConfigError {
    Invalid(Invalid),
    /// The buffers' total size overflows or exceeds `isize::MAX`.
    TooLarge,
    /// The allocator refused a buffer.
    OutOfMemory,
}

/// What makes a schema or config invalid.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Invalid {
    /// More than 32 key parts, a float or string bit past them, or a part marked both.
    KeyParts,
    /// No key parts and no aggregates.
    Empty,
    /// An aggregate's wire kind and state disagree.
    AggregateState,
    /// [`schema::Proofs`] that do not fit their schema.
    Proofs,
    /// One row cannot fit a frame.
    RowTooLarge,
    /// A COUNT(DISTINCT) with no key part to be its value.
    DistinctWithoutValue,
    /// COUNT(DISTINCT)s of more than one column.
    DistinctColumns,
    /// `key_bytes` is below the longest key.
    KeyBytes,
    /// `key_bytes` is past what `u32` arena offsets reach.
    KeyArena,
    /// `io_bytes` is below [`Config::min_io_bytes`].
    IoBytes,
    /// `sketch_bytes` is below twice a row's longest sketches.
    SketchBytes,
    /// An `emit` schema of pairs, of other key parts than the output's, storing them otherwise,
    /// or lacking one of its aggregates.
    Emit,
    /// `groups` is outside `1..u32::MAX`.
    Groups,
    /// `start_groups` is outside `1..=groups`.
    StartGroups,
    /// The rank names something other than a COUNT of a grouped query, or a cut to any groups
    /// is of an ungrouped query's or of pairs.
    Cut,
    /// The tie order names a part past the output's key parts.
    Ties,
    /// A HAVING over something other than a COUNT of a grouped query, or with a COUNT(DISTINCT),
    /// whose groups fold only as they are output.
    Having,
    /// A combiner with no partitions to send to.
    Partitions,
    /// A `frame_bytes` past [`stream::MAX_FRAME`], or below a frame of one group with no string
    /// values and its sketches at their largest.
    FrameBytes,
}

/// Exclusive time inside [`step`]: each nanosecond of a step is charged to one bucket.
/// Hashing and table probes are inside `upsert_ns`; [`new_groups`] vs [`old_groups`] splits
/// insertion (copy of the incoming partial when there are no sketches) from merge.
/// `step_ns` is the whole `step` body; [`accounted_ns`] is the buckets without it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReduceStats {
    /// Partial frames taken from the streams: their payloads' bytes.
    pub taken: frame::FrameStats,
    pub new_groups: u64,
    pub old_groups: u64,
    /// Rows the receiving table appended as groups of their own, unlooked-up ([`bypass`]):
    /// within `new_groups`.
    pub appended: u64,
    /// Host events: commit, end, completions.
    pub apply_ns: u64,
    pub inspect_ns: u64,
    pub open_ns: u64,
    pub decode_ns: u64,
    pub upsert_ns: u64,
    pub grow_ns: u64,
    /// Breakdown of [`grow_ns`]: reserve (alloc and copy of live data in every growing buffer,
    /// `ws.order` and the sketch arena included, no zeroing of unused key/row capacity),
    /// EMPTY-init of new index slots, reinsert from stored hashes.
    pub grow_reserve_ns: u64,
    pub grow_slots_ns: u64,
    pub grow_reindex_ns: u64,
    /// Columns of the table's states widened to hold a row, and the time it took, within
    /// [`grow_ns`].
    pub widenings: u64,
    pub widen_ns: u64,
    /// Widenings of an empty table that held too few bytes for them, which gave up room to fit.
    pub refits: u64,
    pub release_ns: u64,
    pub output_ns: u64,
    pub finalize_ns: u64,
    /// Drive/receive dispatch not in a named region.
    pub other_ns: u64,
    /// Whole [`step`] bodies. Host copies around `step` are outside this.
    pub step_ns: u64,
    /// Clock samples taken to charge the buckets (one [`Instant::now`] each).
    pub clocks: u64,
    pub spill: SpillStats,
    /// The group table at its fullest, and the ids its spills and output sort, one a group.
    pub table: table::TableMemory,
}

impl ReduceStats {
    /// Exclusive buckets inside [`step`], not including `step_ns` itself.
    pub fn accounted_ns(&self) -> u64 {
        self.apply_ns
            + self.inspect_ns
            + self.open_ns
            + self.decode_ns
            + self.upsert_ns
            + self.grow_ns
            + self.release_ns
            + self.output_ns
            + self.finalize_ns
            + self.other_ns
    }

    pub fn absorb(&mut self, other: Self) {
        self.taken.absorb(other.taken);
        self.new_groups += other.new_groups;
        self.old_groups += other.old_groups;
        self.appended += other.appended;
        self.apply_ns += other.apply_ns;
        self.inspect_ns += other.inspect_ns;
        self.open_ns += other.open_ns;
        self.decode_ns += other.decode_ns;
        self.upsert_ns += other.upsert_ns;
        self.grow_ns += other.grow_ns;
        self.grow_reserve_ns += other.grow_reserve_ns;
        self.grow_slots_ns += other.grow_slots_ns;
        self.grow_reindex_ns += other.grow_reindex_ns;
        self.widenings += other.widenings;
        self.widen_ns += other.widen_ns;
        self.refits += other.refits;
        self.release_ns += other.release_ns;
        self.output_ns += other.output_ns;
        self.finalize_ns += other.finalize_ns;
        self.other_ns += other.other_ns;
        self.step_ns += other.step_ns;
        self.clocks += other.clocks;
        self.spill.absorb(other.spill);
        self.table.absorb(other.table);
    }
}

/// Which exclusive bucket [`Reducer`] is charging. Host time between `step` calls is not a
/// bucket.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Charge {
    Apply,
    Inspect,
    Open,
    Decode,
    Upsert,
    Grow,
    Release,
    Output,
    Finalize,
    Other,
}

#[cfg(not(target_arch = "wasm32"))]
type Tick = std::time::Instant;
#[cfg(target_arch = "wasm32")]
type Tick = ();

pub(crate) fn tick() -> Tick {
    #[cfg(not(target_arch = "wasm32"))]
    return std::time::Instant::now();
    #[cfg(target_arch = "wasm32")]
    ()
}

pub struct Reducer {
    config: Config,
    dims: Dims,
    streams: Box<[StreamState]>,
    /// The stream whose frames are looked for first, so every stream gets a turn.
    next_stream: usize,
    frame: Option<PendingFrame>,
    /// Filter-passed rows of every fully applied frame. Sent in the first output frame.
    passed_rows: u64,
    table: GroupTable,
    /// Bytes the table and `ws.order` may hold: the floor's, the table at its opening size with
    /// every column at its widest, and the extra bytes of every growth, granted by the host or,
    /// in a rebuild, moved from the blocks' grant; less what the first spill gave the blocks
    /// ([`give_back`]).
    held: usize,
    /// Spilled blocks kept in memory.
    blocks: spill::Blocks,
    /// How the receiving table's filling takes rows: by key, or appended once fillings combine
    /// almost nothing ([`bypass`]).
    intake: bypass::Intake,
    /// The prints by which the receiving table stays at [`Config::window_bytes`]; `None` once
    /// it grows past them for good, or where it never reaches them or its groups hold states
    /// in an arena, which every filling's spill would copy again ([`windowed`]).
    window: Option<bypass::Seen>,
    next_run: u64,
    /// Partitions spilled and not yet output, the next to rebuild last: allocated at its most at
    /// the first spill ([`spill::most_partitions`]).
    partitions: Vec<spill::Partition>,
    /// The partitions the spills of the receiving reducer, or of the partition being rebuilt,
    /// write, once the first of them created them.
    target: Option<spill::Target>,
    rebuild: Option<spill::Rebuild>,
    /// How the folded group of the table being output ends, and the folded group a partition
    /// left for the next (its key this many bytes, in `ws.folded`).
    fold: spill::Fold,
    carried: Option<usize>,
    /// The groups a cut to any may still output ([`Cut::Any`]).
    owed: Option<usize>,
    /// The host has taken an output frame, so later ones carry no `passed_rows`.
    frame_sent: bool,
    phase: Phase,
    pending: Option<(Op, Io)>,
    next_op: u64,
    ws: Workspace,
    /// With [`Config::emit`], each of its row words: the output row's word it takes, or none.
    emit_from: Option<Box<[Option<u32>]>>,
    stats: ReduceStats,
    clock: Tick,
    step_at: Tick,
    bucket: Charge,
}

/// An output pass: the table's groups from `source` into `sink`.
#[derive(Clone, Copy)]
struct Pass {
    source: Source,
    sink: Sink,
    /// A group being put, in `ws.held` (its key this many bytes).
    held: Option<usize>,
    /// Groups in the sink's buffer, not yet sent.
    buffered: usize,
}

/// Where a pass's groups come from.
#[derive(Clone, Copy)]
enum Source {
    /// The table's pairs, in `ws.order` from `next`: each group's adjacent, so that they
    /// fold.
    Table { next: usize },
    /// The groups a rank's round over the table kept, in `round`, from `next`: their records
    /// in `ws.arena` ([`rank`]).
    Kept { next: usize, round: rank::Round },
}

/// Sizes derived once from the config.
#[derive(Clone, Copy)]
struct Dims {
    row_words: usize,
    /// The most bytes the table and `ws.order` hold ([`most_held`]).
    most_held: usize,
    /// The longest key.
    max_key: usize,
    /// Most rows per output frame, and per decoded slice of an input frame.
    frame_rows: usize,
    /// Words of a decoded slice's rows, or of an output frame's: enough for either.
    slice_words: usize,
    /// Key bytes of an output frame's groups: enough for a whole frame.
    slice_keys: usize,
    /// An output frame's payload bytes at most.
    payload: usize,
    /// What every output partial's header says about the LIMIT.
    label: frame::Label,
    /// For pairs, the longest key of a group they fold into.
    folded_key: Option<usize>,
    /// Bytes of an output frame's sketches: within its payload.
    sink_sketches: usize,
    /// The cut to the top groups, when the query ranks them.
    rank: Option<Rank>,
    /// The groups a cut to any outputs at most.
    any: Option<usize>,
}

/// Output only the `keep` first groups in rank order, the count being word `word` of a row;
/// spilled, their records are held in an arena of `arena` bytes.
#[derive(Clone, Copy)]
struct Rank {
    word: usize,
    keep: usize,
    arena: usize,
}

#[derive(Clone, Copy)]
struct PendingFrame {
    stream: usize,
    frame: Frame,
    /// What [`frame::open`] found the frame's payload to be.
    header: frame::Header,
    /// First row not yet applied to the table.
    next: usize,
    /// `ws.key_offsets`/`ws.rows` hold rows `decoded.0..decoded.1`, with `next` between them.
    decoded: (usize, usize),
}

/// A spill run and the bytes written to it.
#[derive(Clone, Copy)]
struct Run {
    id: u64,
    bytes: u64,
    /// The run's leading bytes, kept in memory: the host holds the rest, from its offset 0.
    memory: u64,
}

#[derive(Clone, Copy)]
enum Phase {
    Receiving,
    /// Writing the resident groups, by partition in `ws.order`, as `run`; `written` are
    /// committed.
    Spilling {
        run: Run,
        written: usize,
        then: Then,
        widen: Option<Widen>,
    },
    /// Waiting for `run` to be sealed; then the groups it holds are released, the column the
    /// spill was for, if any, widens in the emptied table, and the reducer goes on as `then`.
    Sealing {
        run: Run,
        then: Then,
        widen: Option<Widen>,
    },
    /// Reading a partition's segments back into the table ([`Reducer::rebuild`]).
    Rebuilding,
    /// Outputting the table's pairs, folded into groups, or a rank's groups kept of them.
    Outputting(Pass),
    /// Sending the table's groups from group `next`, in id order, a frame at a time read where
    /// they lie.
    Sending {
        next: usize,
    },
    /// Sending the End frame (after an empty partial if no frame has been sent).
    Closing,
    Finished,
    Failed(Error),
}

/// What a reducer does once a spill is done.
#[derive(Clone, Copy)]
enum Then {
    /// Take input again.
    Receive,
    /// Read on in the partition being rebuilt.
    Rebuild,
    /// Rebuild the next partition: the spill took the last groups of the input, or of a
    /// partition that split.
    Finish,
}

/// Where a pass puts its groups: output frames, or a rank's round. `folded` is the group the
/// table's pairs fold into, in `ws.folded` (its key this many bytes).
#[derive(Clone, Copy)]
struct Sink {
    stage: Stage,
    folded: Option<usize>,
}

/// What an output pass does with its groups.
#[derive(Clone, Copy)]
enum Stage {
    /// A round of a ranked output: each group is offered to `ws.kept`, which keeps the records
    /// of the first in rank order, output after the pass ([`Source::Kept`]).
    Counts { round: rank::Round },
    /// Output frames of every group.
    Frames,
}

/// An operation, carrying what its completion advances by.
#[derive(Clone, Copy)]
enum Io {
    /// `len` bytes of spill buffer holding `groups` groups.
    Write {
        run: u64,
        len: usize,
        groups: usize,
    },
    /// Into the read buffer, after the `keep` bytes left from its last block; its segment ends
    /// at `until`.
    Read {
        run: u64,
        offset: u64,
        until: u64,
        keep: usize,
        len: usize,
    },
    /// The first `groups` staged groups as one Partial frame, `bytes` long.
    Output {
        groups: usize,
        bytes: usize,
    },
    /// The End frame.
    End,
    Seal {
        run: u64,
    },
    /// `growth`, keeping `extra` more bytes from the host and `from_blocks` of the bytes it
    /// granted for blocks and they no longer hold, and holding `temporary` while it grows.
    Grow {
        growth: Growth,
        extra: usize,
        from_blocks: usize,
        temporary: usize,
    },
}

/// What a granted [`Io::Grow`] grows.
#[derive(Clone, Copy)]
enum Growth {
    /// The table's `part`, to `to`.
    Table { part: Part, to: usize },
    /// A column of the table's states, to hold what a row needs.
    Widen(Widen),
    /// Room to keep spilled blocks in memory.
    Blocks,
}

/// A group a pass holds while it takes contributions: its key and the key's hash, its row, and
/// its sketches. When a merge finds `sketches` full, the group's sketches move to `spare`, which
/// then holds only them, and the two swap: each holds a row's longest sketches twice, the
/// group's and the most a merge adds, so the merge then fits.
struct Group {
    key: Box<[u8]>,
    hash: u64,
    row: Box<[u64]>,
    sketches: Arena,
    spare: Arena,
}

impl Group {
    /// For a key of at most `key` bytes and rows of `schema`, if `key` is `Some`.
    fn new(key: Option<usize>, schema: &Schema) -> Result<Self, ConfigError> {
        let (key_bytes, words, sketches) = group_sizes(key, schema);
        Ok(Self {
            key: filled(key_bytes, 0)?,
            hash: 0,
            row: filled(words, 0)?,
            sketches: Arena::new(sketches)?,
            spare: Arena::new(sketches)?,
        })
    }
}

/// A [`Group`]'s key bytes, row words and bytes of each of its arenas.
fn group_sizes(key: Option<usize>, schema: &Schema) -> (usize, usize, usize) {
    match key {
        Some(key) => (key, schema.row_words(), 2 * schema.max_sketch_bytes()),
        None => (0, 0, 0),
    }
}

struct Workspace {
    /// A decoded slice of the pending frame or of a segment's block, its keys and sketches
    /// where they lie; in an output pass, the groups of the next output frame, their keys in
    /// `keys` and sketches in `sink`. At most `frame_rows` rows, laid out as a [`Batch`].
    key_offsets: Box<[u32]>,
    keys: Box<[u8]>,
    hashes: Box<[u64]>,
    rows: Box<[u64]>,
    /// The groups of a decoded slice's rows ([`upsert`]).
    ids: Box<[u32]>,
    sink: Arena,
    /// Resident group ids, [`spill::ORDER_WORDS`] words a group: by partition while spilling,
    /// and in the order pairs are output.
    order: Box<[u32]>,
    /// Where each partition's groups start in `order` while spilling, its segment in the run
    /// being written, and the group its pairs share.
    bounds: [usize; spill::FAN + 1],
    starts: [u64; spill::FAN],
    shared: [spill::Shared; spill::FAN],
    /// One spill write: a block, after its segment's header for a segment's first. Empty until
    /// the first spill.
    spill: Box<[u8]>,
    /// The read buffer, holding a segment's header and a longest block. Empty until the first
    /// rebuild.
    read: Box<[u8]>,
    /// The group a pass puts.
    held: Group,
    /// The group an output pass folds pairs into. Empty unless rows are pairs.
    folded: Group,
    /// A group's row: a resident one's to output or spill.
    record: Box<[u64]>,
    /// A rank's record's row words ([`rank::put_words`]), or a run header's column
    /// description.
    state: Box<[u8]>,
    /// The widths of the segment being read, then of the run being written: one byte a column
    /// ([`columns::Layout::put_state`]).
    widths: Box<[u8]>,
    /// An output row padded to [`Config::emit`]. Empty without one.
    padded: Box<[u64]>,
    /// The highest counts of the resident groups a rank cuts: [`Rank::keep`] of them, or none.
    top: Box<[u64]>,
    /// The first groups in rank order of a rank's round over folded pairs, and their records'
    /// arena: their counts, and where their records lie in `arena` ([`rank`]). Empty without a
    /// rank.
    kept: Box<[rank::Kept]>,
    arena: Box<[u8]>,
}

impl Config {
    /// The schema of the output frames: [`Config::emit`], or the schema's output.
    pub fn written(&self) -> &Schema {
        self.emit.as_ref().unwrap_or(self.schema.output())
    }

    /// The order of groups tied on the rank's count ([`Limit::ties`]).
    fn ties(&self) -> rank::Ties<'_> {
        let packing = self.schema.output_packing();
        rank::Ties::new(self.schema.output(), &self.limit.ties, packing)
    }

    /// The least `frame_bytes`: a frame of one widest group, as written
    /// ([`frame::least_bytes`]).
    pub fn least_frame_bytes(&self) -> usize {
        frame::least_bytes(self.written())
    }

    /// The least `sketch_bytes` for `schema`: twice a row's longest sketches, room for a group's
    /// sketches and those a merge into them makes.
    pub fn min_sketch_bytes(schema: &Schema) -> usize {
        2 * schema.max_sketch_bytes()
    }

    /// The least `io_bytes` for `schema`: a segment's header and a block of one longest group,
    /// every column at its widest, which a segment's first read holds.
    pub fn min_io_bytes(schema: &Schema) -> usize {
        let layout = schema.columns();
        let shape = run::Shape {
            key: schema.run_key(),
            state: layout.group_bytes(Widths::Widest),
            sketches: schema.sketches(),
            texts: schema.texts(),
        };
        let longest = run::block_len(
            shape,
            schema.max_stored_key_bytes(),
            schema.max_sketch_bytes(),
        );
        run::header_len(layout.columns()) + longest
    }
}

impl Reducer {
    /// The most bytes a reducer of `config` holds, however many times it spills: its table grown
    /// to the config's size, what it allocates to spill ([`Reducer::spill_bytes`]), the blocks
    /// it keeps in memory or its table past that size ([`Config::block_memory`]), and the
    /// old buffer a part holds while it
    /// grows. A host whose buffers cut frames adds [`MAX_FRAME`] an input, a stream's carry for a
    /// cut frame, which one that lends whole frames never allocates ([`stream`]). Fails exactly
    /// as [`Reducer::new`] would before it allocates: a host can check a config against its
    /// memory budget without allocating.
    pub fn bytes_for(config: &Config) -> Result<usize, ConfigError> {
        let d = dims(config)?;
        let held = bytes(config, &d, d.most_held, growth_bytes(config)?)?;
        add(held, config.block_memory)
    }

    /// What a reducer of `config` needs to make progress, spilling included: [`bytes_for`]'s
    /// buffers, but its table at the size it opens with, every column of its states at its
    /// widest so that it holds any row. Each growth past it is granted ([`Action::Grow`]), so a
    /// host that grants every one holds at most [`bytes_for`].
    ///
    /// [`bytes_for`]: Reducer::bytes_for
    pub fn floor_bytes(config: &Config) -> Result<usize, ConfigError> {
        let d = dims(config)?;
        bytes(config, &d, floor_held(config)?, 0)
    }

    /// The bytes a reducer of `config` allocates only once it spills, within
    /// [`Reducer::floor_bytes`]: its spill block, its read buffer, and the list of the partitions
    /// its spills write, at its most.
    pub fn spill_bytes(config: &Config) -> Result<usize, ConfigError> {
        let partitions = spill::most_partitions(&config.schema);
        add(
            mul(2, config.io_bytes)?,
            mul(partitions, size_of::<spill::Partition>())?,
        )
    }

    /// The old buffer a growth or a widening of `config`'s table holds beside its new one, at
    /// its largest: within [`Reducer::bytes_for`], held only while the table moves.
    pub fn growth_bytes(config: &Config) -> Result<usize, ConfigError> {
        growth_bytes(config)
    }

    /// The bytes the rank of `config`'s LIMIT holds, within [`Reducer::bytes_for`] and
    /// [`Reducer::floor_bytes`] alike: `keep` counts to cut resident groups, and `keep` groups
    /// with their records' arena to cut folded pairs ([`rank`]). 0 without a cut.
    pub fn rank_bytes(config: &Config) -> Result<usize, ConfigError> {
        let per_group = size_of::<u64>() + size_of::<rank::Kept>();
        match dims(config)?.rank {
            Some(cut) => add(mul(cut.keep, per_group)?, cut.arena),
            None => Ok(0),
        }
    }

    pub fn new(config: Config) -> Result<Self, ConfigError> {
        let dims = dims(&config)?;
        // Every size below is part of this checked total, so none overflows.
        let growth = growth_bytes(&config)?;
        bytes(&config, &dims, dims.most_held, growth)?;
        let (s, rw) = (&config.schema, dims.row_words);
        let mut streams = vec_with(config.inputs)?;
        for _ in 0..config.inputs {
            streams.push(StreamState::new(Box::default()));
        }
        let (groups, key_bytes, sketch_bytes) = opening(&config, s);
        let states = (s.columns(), Widths::Narrowest);
        let table = GroupTable::new(groups, key_bytes, sketch_bytes, states, s.packing())?;
        let ws = Workspace {
            key_offsets: filled(dims.frame_rows + 1, 0)?,
            keys: filled(dims.slice_keys, 0)?,
            hashes: filled(dims.frame_rows, 0)?,
            rows: filled(dims.slice_words, 0)?,
            ids: filled(dims.frame_rows, 0)?,
            sink: Arena::new(dims.sink_sketches)?,
            order: filled(mul(groups, spill::ORDER_WORDS)?, 0)?,
            bounds: [0; spill::FAN + 1],
            starts: [0; spill::FAN],
            shared: [spill::Shared::Empty; spill::FAN],
            spill: Box::default(),
            read: Box::default(),
            held: Group::new(Some(held_key(&dims)), s)?,
            folded: Group::new(dims.folded_key, s)?,
            record: filled(rw, 0)?,
            state: filled(8 * rw, 0)?,
            widths: filled(2 * s.columns().columns(), 0)?,
            padded: filled(padded_words(&config), 0)?,
            top: filled(dims.rank.map_or(0, |rank| rank.keep), 0)?,
            kept: filled(dims.rank.map_or(0, |rank| rank.keep), rank::Kept::default())?,
            arena: filled(dims.rank.map_or(0, |rank| rank.arena), 0)?,
        };
        Ok(Self {
            dims,
            streams: streams.into_boxed_slice(),
            next_stream: 0,
            frame: None,
            passed_rows: 0,
            table,
            held: floor_held(&config)?,
            blocks: spill::Blocks::default(),
            intake: bypass::Intake::FIRST,
            window: match windowed(&config, &dims) {
                true => Some(bypass::Seen::new(filled(bypass::PRINTS, 0)?)),
                false => None,
            },
            next_run: 0,
            partitions: Vec::new(),
            target: None,
            rebuild: None,
            fold: spill::Fold::Ends,
            carried: None,
            owed: dims.any,
            frame_sent: false,
            phase: Phase::Receiving,
            pending: None,
            next_op: 0,
            ws,
            emit_from: emit_from(&config)?,
            stats: ReduceStats::default(),
            clock: tick(),
            step_at: tick(),
            bucket: Charge::Apply,
            config,
        })
    }

    pub fn stats(&self) -> ReduceStats {
        let mut table = self.table_memory();
        table.order = table::Bytes {
            allocated: 4 * self.ws.order.len() as u64,
            live: 4 * spill::ORDER_WORDS as u64 * table.groups,
        };
        ReduceStats {
            table,
            ..self.stats
        }
    }

    fn table_memory(&self) -> table::TableMemory {
        table::memory(&self.table, self.config.schema.key_fixed())
    }

    /// The bytes of the pending [`Action::Write`], where they lie in the spill block, or none:
    /// a host that writes them out from there reads them while the write waits.
    pub fn pending_write(&self) -> &[u8] {
        match self.pending {
            Some((_, Io::Write { len, .. })) => &self.ws.spill[..len],
            _ => &[],
        }
    }

    fn begin_step(&mut self) {
        let now = tick();
        self.step_at = now;
        self.clock = now;
        self.bucket = Charge::Apply;
    }

    pub(crate) fn charge(&mut self, next: Charge) {
        if self.bucket == next {
            return;
        }
        self.flush_charge();
        self.bucket = next;
    }

    fn flush_charge(&mut self) {
        #[cfg(not(target_arch = "wasm32"))]
        {
            let now = std::time::Instant::now();
            let ns = u64::try_from(now.saturating_duration_since(self.clock).as_nanos())
                .unwrap_or(u64::MAX);
            *self.stats.bucket_mut(self.bucket) += ns;
            self.stats.clocks += 1;
            self.clock = now;
        }
        #[cfg(target_arch = "wasm32")]
        {}
    }

    fn end_step(&mut self) {
        self.flush_charge();
        #[cfg(not(target_arch = "wasm32"))]
        {
            self.stats.step_ns += u64::try_from(
                self.clock
                    .saturating_duration_since(self.step_at)
                    .as_nanos(),
            )
            .unwrap_or(u64::MAX);
        }
    }
}

impl ReduceStats {
    // Only the timed charge writes a bucket, and Wasm has no clock.
    #[cfg(not(target_arch = "wasm32"))]
    fn bucket_mut(&mut self, charge: Charge) -> &mut u64 {
        match charge {
            Charge::Apply => &mut self.apply_ns,
            Charge::Inspect => &mut self.inspect_ns,
            Charge::Open => &mut self.open_ns,
            Charge::Decode => &mut self.decode_ns,
            Charge::Upsert => &mut self.upsert_ns,
            Charge::Grow => &mut self.grow_ns,
            Charge::Release => &mut self.release_ns,
            Charge::Output => &mut self.output_ns,
            Charge::Finalize => &mut self.finalize_ns,
            Charge::Other => &mut self.other_ns,
        }
    }
}

/// What [`Reducer::new`]'s table holds: [`Config::start_groups`], and the same share of the
/// config's key and sketch bytes, still holding a longest key and sketches, so that an empty
/// table takes any row. A part that would open past [`half`] its size opens at its size.
fn opening(config: &Config, s: &Schema) -> (usize, usize, usize) {
    let snap = |open: usize, most: usize| match open > half(most) {
        true => most,
        false => open,
    };
    let groups = snap(config.start_groups, config.groups);
    let share = |bytes: usize, least: usize| {
        let scaled = bytes.div_ceil(config.groups).saturating_mul(groups);
        snap(scaled.clamp(least, bytes), bytes)
    };
    (
        groups,
        share(config.key_bytes, s.max_key_bytes()),
        share(config.sketch_bytes, Config::min_sketch_bytes(s)),
    )
}

/// The table at the config's size: groups, key bytes and sketch bytes.
fn full(config: &Config) -> (usize, usize, usize) {
    (config.groups, config.key_bytes, config.sketch_bytes)
}

/// The config's size of `part`: groups, key bytes or sketch bytes.
fn most(config: &Config, part: Part) -> usize {
    match part {
        Part::Groups => config.groups,
        Part::Keys => config.key_bytes,
        Part::Sketches => config.sketch_bytes,
    }
}

/// The largest size a part grows to `most`, its config's size, from: half of it, rounded up.
/// A part opens at `most` rather than past it ([`opening`]) and steps to it from no more
/// ([`next_size`]), so the old buffer a growth holds beside its new one is bounded
/// ([`growth_bytes`]).
fn half(most: usize) -> usize {
    most.div_ceil(2)
}

/// The size a part of `have` grows to on its way to `most`, about double: the smallest past
/// `have` up to [`half`] of `most`, and then `most`. Groups step through sizes that fill their
/// index ([`table::index_full`]): an index follows its table's groups, so a size that only
/// budgets chose would give the same groups a larger index, as the budget grew. Bytes step
/// through `most / 2`, `most / 4`, and so on, each rounded up.
fn next_size(part: Part, have: usize, most: usize) -> usize {
    match part {
        Part::Groups => table::index_full(have + 1)
            .filter(|&to| to <= half(most))
            .unwrap_or(most),
        Part::Keys | Part::Sketches => {
            let mut to = most;
            while half(to) > have {
                to = half(to);
            }
            to
        }
    }
}

/// Ask the host for the bytes to grow the table's `part`, which ran out, to its [`next_size`],
/// or past the config's size, to double: in a rebuild, when the room is likely to hold the
/// partition ([`spill::projected`]), and before the receiving reducer's first spill, when its
/// [`room`] reaches past that size; or to the largest size short of it that the table and
/// `ws.order` hold in [`table_room`]. Spill when it cannot grow, and only a spill makes room.
/// A part past the config's size counts the others at least at theirs: it grows into room past
/// the whole table at the config's size, never into room the others have yet to take, so a
/// table that grew and one opened at full size grow alike.
fn ask_to_grow(r: &mut Reducer, part: Part) -> Result<(), Error> {
    let (have, most) = (r.table.capacity(part), most(&r.config, part));
    // A rebuild's table at the config's size grows into its room even when the blocks leave
    // none past `most_held`: with its columns narrower than their widest, that room holds more
    // groups than the config's.
    let past = have >= most
        && match r.phase {
            Phase::Rebuilding => true,
            _ => room(r) > r.dims.most_held,
        };
    let to = match past {
        true => have.saturating_mul(2),
        false => next_size(part, have, most),
    };
    let (t, packing) = (&r.table, r.config.schema.packing());
    let temporary = old_buffer(part, have, t.states().largest(), packing)
        .map_err(|_| Error::Internal("a growth's size"))?;
    let room = table_room(r, temporary)?;
    let size = |to| held_at(r, part, to, past).map_err(|_| Error::Internal("a growth's size"));
    // A size the table cannot represent, past the most groups or arena bytes it indexes, does
    // not fit: the table spills there rather than fail.
    let fits = |to| Ok::<_, Error>(size(to).is_ok_and(|held| held <= room));
    let to = match (past, fits(to)?) {
        // Past the config's size, a rebuild grows only when the room holds the partition at the
        // rate its groups have filled the table: a growth that holds less only takes what kept
        // blocks free, which the split then writes to the host instead. A receiving table has
        // no partition to project: this holds its size against its room.
        (true, _) if spill::projected(r, size(have)?) > room => have,
        (_, true) => to,
        // The table at `have` fits.
        (_, false) => largest(have, to, fits)?,
    };
    if to <= have {
        *r.stats.spill.at_size.of(part) += 1;
        return spill::no_room(r, part, resume(r));
    }
    let need = size(to)?;
    if stays_at_window(r, need) {
        r.stats.spill.at_window += 1;
        return spill::no_room(r, part, resume(r));
    }
    ask_for_table(r, Growth::Table { part, to }, need, temporary);
    Ok(())
}

/// Whether the receiving table stays at its window rather than grow to hold `need` bytes, past
/// [`Config::window_bytes`]: each such growth decides, by the keys seen since the last
/// ([`bypass::Seen::partition`]), and from the first whose keys repeat the table grows for
/// good; it stays only while the blocks kept in memory hold its spill ([`spill::window_fits`]).
fn stays_at_window(r: &mut Reducer, need: usize) -> bool {
    let past = need > r.config.window_bytes && matches!(r.phase, Phase::Receiving);
    let stays = match (&mut r.window, past) {
        (Some(seen), true) => seen.partition(),
        _ => return false,
    };
    if !stays {
        r.window = None;
    }
    stays && spill::window_fits(r)
}

/// The most bytes the table and `ws.order` may hold while a growth holds `temporary` bytes of
/// old buffer beside them: their [`room`], less the old buffer past [`growth_bytes`], so the
/// table, its move and the blocks stay within [`Reducer::bytes_for`]; a split is left for when
/// they do not fit.
fn table_room(r: &Reducer, temporary: usize) -> Result<usize, Error> {
    let growth = growth_bytes(&r.config).map_err(|_| Error::Internal("a growth's size"))?;
    Ok(room(r).saturating_sub(temporary.saturating_sub(growth)))
}

/// The most bytes the table and `ws.order` may hold: while receiving, [`receiving_room`]. A
/// rebuild may take the table past [`most_held`], rather than split its partition, into what
/// the blocks kept in memory leave ([`spill::block_budget`]): the blocks it reads free theirs.
fn room(r: &Reducer) -> usize {
    match r.phase {
        Phase::Rebuilding => {
            r.dims.most_held + spill::block_budget(r, spill::blocks_bytes(&r.blocks))
        }
        _ => receiving_room(r),
    }
}

/// The most bytes a receiving table and `ws.order` may hold: [`most_held`], the config's size,
/// which favours a table near the cache; but before the first spill, half of what the table
/// and the blocks share, when that is more. So a query whose groups fit them never spills, and
/// one whose groups do not still keeps its first spill in memory, as a spill writes fewer bytes
/// than the table holds; that spill gives back what the table held past [`most_held`]
/// ([`give_back`]).
fn receiving_room(r: &Reducer) -> usize {
    match r.target {
        None => first_room(&r.config, &r.dims),
        Some(_) => r.dims.most_held,
    }
}

/// [`receiving_room`] before the first spill, the most it reaches.
fn first_room(config: &Config, d: &Dims) -> usize {
    let most = d.most_held;
    most.max(most.saturating_add(config.block_memory) / 2)
}

/// Whether a receiving table of `config` may stay at its window ([`Config::window_bytes`]): its
/// groups hold no states in an arena, and its room reaches past the window. Only then does it
/// keep [`bypass::Seen`]'s prints, within [`Reducer::floor_bytes`].
fn windowed(config: &Config, d: &Dims) -> bool {
    config.schema.sketches() == 0 && first_room(config, d) > config.window_bytes
}

/// Ask for the bytes the table needs to hold `need` for `growth`, while it holds `temporary`
/// bytes of old buffer: in a rebuild, first those the host granted for blocks and they no
/// longer hold, and the rest from the host. Taking the blocks' unused bytes keeps what the
/// host granted within [`Reducer::bytes_for`], however often a rebuild grows.
fn ask_for_table(r: &mut Reducer, growth: Growth, need: usize, temporary: usize) {
    let more = need.saturating_sub(r.held);
    let unused = match r.phase {
        Phase::Rebuilding => spill::unused_grant(&r.blocks),
        _ => 0,
    };
    let from_blocks = more.min(unused);
    issue(
        r,
        Io::Grow {
            growth,
            extra: more - from_blocks,
            from_blocks,
            temporary,
        },
    );
}

/// The bytes the table and `ws.order` hold with the table's `part` at `to`, the rest as it is,
/// or when `full`, at least at the config's size.
fn held_at(r: &Reducer, part: Part, to: usize, full: bool) -> Result<usize, ConfigError> {
    let capacity = |p| match (p == part, full) {
        (true, _) => to,
        (false, true) => r.table.capacity(p).max(most(&r.config, p)),
        (false, false) => r.table.capacity(p),
    };
    let table = (
        capacity(Part::Groups),
        capacity(Part::Keys),
        capacity(Part::Sketches),
    );
    held(&r.config, table, r.table.states().group_bytes())
}

/// Ask the host for the bytes to widen a column of the table's states to hold the row a merge
/// stopped at ([`Consumed::Narrow`]), the old column held beside the new while it is copied;
/// spill when the wider table would hold more than [`table_room`]. An empty table [`refit`]s
/// instead, and so does the table a spill, at the most or refused, empties: the column is wide
/// before the row applies again. Were it left narrow, a group whose parts each fit it but whose
/// sum does not would spill each time they meet, and a rebuild would split their partition
/// until its hash ran out.
fn ask_to_widen(r: &mut Reducer, w: Widen) -> Result<(), Error> {
    if r.table.is_empty() {
        return refit(r, w);
    }
    let need = widened_held(r, w, r.table.capacity(Part::Groups))?;
    let temporary = r.table.states().column_bytes(w.column);
    if need > table_room(r, temporary)? {
        r.stats.spill.at_size.widen += 1;
        return spill::start_spill(r, resume(r), Some(w));
    }
    ask_for_table(r, Growth::Widen(w), need, temporary);
    Ok(())
}

/// The bytes the table and `ws.order` hold once `w` widens its column, with room for `groups`
/// and its arenas as they are. `Overflow` when no width holds what the row needs, which the
/// merge has ruled out.
fn widened_held(r: &Reducer, w: Widen, groups: usize) -> Result<usize, Error> {
    let t = &r.table;
    let state_bytes = t.states().widened_bytes(w);
    let state_bytes = state_bytes.ok_or(Error::Aggregate(AggError::Overflow))?;
    let table = (groups, t.capacity(Part::Keys), t.capacity(Part::Sketches));
    held(&r.config, table, state_bytes).map_err(|_| Error::Internal("a widening's size"))
}

/// Widen a column of the empty table's states, which needs no temporary bytes. A spill empties
/// the table but keeps the room it holds: when the wider column would take the table past what
/// the reducer holds, the table first gives up the fewest groups that make it fit, its key and
/// sketch arenas kept. Only when those leave too little at its opening groups does it reopen
/// at its opening size, which the floor holds at any widths.
pub(crate) fn refit(r: &mut Reducer, w: Widen) -> Result<(), Error> {
    let have = r.table.capacity(Part::Groups);
    let fits = |groups| Ok::<_, Error>(widened_held(r, w, groups)? <= r.held);
    let groups = most_groups(&r.config, have, fits)?;
    if groups == Some(have) {
        return widen(r, w);
    }
    r.stats.refits += 1;
    r.charge(Charge::Release);
    match groups {
        Some(groups) => {
            let oom = |_| Error::OutOfMemory;
            table::shrink_groups(&mut r.table, groups).map_err(oom)?;
            r.ws.order = Box::default();
            r.ws.order = filled(groups * spill::ORDER_WORDS, 0).map_err(oom)?;
        }
        None => reopen(r, opening(&r.config, &r.config.schema))?,
    }
    widen(r, w)
}

/// The receiving reducer's first spill has emptied its table: what the table held past
/// [`most_held`] ([`receiving_room`]) goes to the blocks, which hold that spill and those after it,
/// and the table reopens at the config's size, as many of its groups as [`most_held`] holds at
/// its columns' widths, or at its opening size when none do. Its later fillings spill as a
/// table that never grew past the config's size does.
pub(crate) fn give_back(r: &mut Reducer) -> Result<(), Error> {
    let past = r.held.saturating_sub(r.dims.most_held);
    if past == 0 {
        return Ok(());
    }
    (r.held, r.blocks.granted) = (r.dims.most_held, r.blocks.granted + past);
    let (groups, keys, sketches) = full(&r.config);
    let state_bytes = r.table.states().group_bytes();
    let fits = |groups| {
        let held = held(&r.config, (groups, keys, sketches), state_bytes);
        Ok::<_, Error>(held.is_ok_and(|held| held <= r.held))
    };
    let sizes = match most_groups(&r.config, groups, fits)? {
        Some(groups) => (groups, keys, sketches),
        None => opening(&r.config, &r.config.schema),
    };
    reopen(r, sizes)
}

/// The most groups, up to `most`, that `fits`: `most`, else the largest short of it down to
/// the opening groups ([`opening`]); `None` when not even those fit, and the table opens at its
/// opening size.
fn most_groups(
    config: &Config,
    most: usize,
    fits: impl Fn(usize) -> Result<bool, Error>,
) -> Result<Option<usize>, Error> {
    let (least, ..) = opening(config, &config.schema);
    match fits(most)? {
        true => Ok(Some(most)),
        false if least < most && fits(least)? => largest(least, most, fits).map(Some),
        false => Ok(None),
    }
}

/// The receiving reducer's input has all spilled, and its table is empty: open it again at its
/// opening size when it holds more, so that each partition is rebuilt in a table of about the
/// partition's size, nearer the cache, rather than in one sized for a filling of the whole
/// input. The rebuild grows it as its partitions need ([`ask_to_grow`]), within the bytes the
/// reducer already holds.
pub(crate) fn reopen_for_rebuild(r: &mut Reducer) -> Result<(), Error> {
    let (opening, t) = (opening(&r.config, &r.config.schema), &r.table);
    let now = (
        t.capacity(Part::Groups),
        t.capacity(Part::Keys),
        t.capacity(Part::Sketches),
    );
    let held = |sizes| {
        held(&r.config, sizes, t.states().group_bytes())
            .map_err(|_| Error::Internal("a table's size"))
    };
    match held(now)? > held(opening)? {
        true => reopen(r, opening),
        false => Ok(()),
    }
}

/// Release the empty table and open it again at `sizes`: groups, key bytes and sketch bytes.
fn reopen(r: &mut Reducer, sizes: (usize, usize, usize)) -> Result<(), Error> {
    let oom = |_| Error::OutOfMemory;
    table::release(&mut r.table).map_err(oom)?;
    let (groups, keys, sketches) = sizes;
    r.ws.order = Box::default();
    r.ws.order = filled(groups * spill::ORDER_WORDS, 0).map_err(oom)?;
    for (part, to) in [
        (Part::Groups, groups),
        (Part::Keys, keys),
        (Part::Sketches, sketches),
    ] {
        table::grow(&mut r.table, part, to).map_err(oom)?;
    }
    Ok(())
}

/// The largest of `fit..over` that `fits`, given that `fit` does and `over` does not.
fn largest(
    mut fit: usize,
    mut over: usize,
    fits: impl Fn(usize) -> Result<bool, Error>,
) -> Result<usize, Error> {
    while over - fit > 1 {
        let mid = fit + (over - fit) / 2;
        *(if fits(mid)? { &mut fit } else { &mut over }) = mid;
    }
    Ok(fit)
}

/// Widen a column of the table's states, as the host granted or an empty table refits.
fn widen(r: &mut Reducer, w: Widen) -> Result<(), Error> {
    r.charge(Charge::Grow);
    let t0 = table::grow_tick();
    table::widen(&mut r.table, w).map_err(|_| Error::OutOfMemory)?;
    r.stats.widenings += 1;
    r.stats.widen_ns += table::grow_elapsed(t0);
    Ok(())
}

/// The bytes of `ws.order` a group.
const ORDER_BYTES: usize = spill::ORDER_WORDS * size_of::<u32>();

/// The largest buffer growing `part` from `n` holds beside its new one: the table's, its widest
/// state column `column` bytes a group, or for groups `ws.order`'s ([`ORDER_BYTES`] a group).
fn old_buffer(
    part: Part,
    n: usize,
    column: usize,
    packing: &pack::Packing,
) -> Result<usize, ConfigError> {
    let order = match part {
        Part::Groups => mul(n, ORDER_BYTES)?,
        Part::Keys | Part::Sketches => 0,
    };
    Ok(table::largest_buffer(part, n, column, packing)?.max(order))
}

/// Grow the table's `part` to `to`, as the host granted, with `ws.order`, which holds
/// [`spill::ORDER_WORDS`] words a group.
fn grow(r: &mut Reducer, part: Part, to: usize) -> Result<(), Error> {
    r.charge(Charge::Grow);
    let oom = |_| Error::OutOfMemory;
    // `order` first: longer than the table needs is harmless, so a refusal at either leaves
    // the reducer consistent.
    if part == Part::Groups {
        let t0 = table::grow_tick();
        lengthen(&mut r.ws.order, to * spill::ORDER_WORDS, 0).map_err(oom)?;
        r.stats.grow_reserve_ns += table::grow_elapsed(t0);
    }
    let ns = table::grow(&mut r.table, part, to).map_err(oom)?;
    r.stats.grow_reserve_ns += ns.reserve;
    r.stats.grow_slots_ns += ns.slots;
    r.stats.grow_reindex_ns += ns.reindex;
    Ok(())
}

/// The old buffer a growth or a widening holds beside its new one, at its largest. Buffers
/// grow one at a time, each from at most [`half`] its part's size, so a growth's is the
/// largest buffer of a part that grows, at that size, `ws.order` included;
/// the index is freed before its new one is allocated. A widening holds the column it widens,
/// at most the config's groups at the width it widens from.
fn growth_bytes(config: &Config) -> Result<usize, ConfigError> {
    let (s, (groups, keys, sketches)) = (&config.schema, opening(config, &config.schema));
    let widest = s.columns().largest(Widths::Widest);
    let widening = mul(config.groups, s.columns().widened_from())?;
    [
        (Part::Groups, groups),
        (Part::Keys, keys),
        (Part::Sketches, sketches),
    ]
    .into_iter()
    .filter(|&(part, open)| open < most(config, part))
    .try_fold(widening, |largest, (part, _)| {
        let from = half(most(config, part));
        Ok(largest.max(old_buffer(part, from, widest, s.packing())?))
    })
}

/// The bytes the table and `ws.order` hold at `table` (groups, key bytes, sketch bytes), a
/// group's states `state_bytes`.
fn held(
    config: &Config,
    table: (usize, usize, usize),
    state_bytes: usize,
) -> Result<usize, ConfigError> {
    let (groups, keys, sketches) = table;
    let packing = config.schema.packing();
    let table = table::bytes_for(groups, keys, sketches, state_bytes, packing)?;
    add(table, mul(groups, ORDER_BYTES)?)
}

/// The most bytes the table and `ws.order` hold: the config's size with every column of its
/// states at its narrowest, or the floor's ([`floor_held`]), whichever is more. A table whose
/// columns widen holds fewer groups: what it holds is bounded in bytes, not in groups.
fn most_held(config: &Config) -> Result<usize, ConfigError> {
    let narrowest = config.schema.columns().group_bytes(Widths::Narrowest);
    Ok(held(config, full(config), narrowest)?.max(floor_held(config)?))
}

/// The bytes the floor holds for the table and `ws.order`: the table at its opening size with
/// every column at its widest, so it holds a row at any widths.
fn floor_held(config: &Config) -> Result<usize, ConfigError> {
    let widest = config.schema.columns().group_bytes(Widths::Widest);
    held(config, opening(config, &config.schema), widest)
}

/// The bytes a reducer of `config`, whose derived sizes are `d`, holds with `held` bytes of
/// its table and `ws.order` ([`held`]) and `growth` bytes of a growing part's old buffer: the
/// total of every buffer at its largest, each counted where it is allocated.
fn bytes(config: &Config, d: &Dims, held: usize, growth: usize) -> Result<usize, ConfigError> {
    let s = &config.schema;
    let parts = [
        (config.inputs, size_of::<StreamState>()),
        (1, held),
        (1, s.columns().heap_bytes()),
        // A decoded slice's key offsets, hashes, groups and rows, and an output frame's keys
        // and sketches.
        (add(d.frame_rows, 1)?, size_of::<u32>()),
        (d.frame_rows, size_of::<u64>()),
        (d.frame_rows, size_of::<u32>()),
        (1, d.slice_keys),
        (d.slice_words, 8),
        (1, d.sink_sketches),
        // `record` and `state`, `padded` and `emit_from`.
        (2, mul(d.row_words, 8)?),
        (padded_words(config), 8 + size_of::<Option<u32>>()),
        (1, group_bytes(Some(held_key(d)), s)?),
        (1, group_bytes(d.folded_key, s)?),
        (1, Reducer::spill_bytes(config)?),
        // The widths of the spill block's columns and the read buffer's.
        (2, s.columns().columns()),
        (d.rank.map_or(0, |rank| rank.keep), size_of::<u64>()),
        (d.rank.map_or(0, |rank| rank.keep), size_of::<rank::Kept>()),
        (1, d.rank.map_or(0, |rank| rank.arena)),
        // The prints by which the receiving table stays at its window.
        (
            usize::from(windowed(config, d)),
            bypass::PRINTS * size_of::<u16>(),
        ),
        (1, growth),
    ];
    let total = parts
        .iter()
        .try_fold(0, |sum, &(n, unit)| add(sum, mul(n, unit)?))?;
    if total > isize::MAX as usize {
        return Err(ConfigError::TooLarge);
    }
    Ok(total)
}

/// The held group's key bytes: a stored key, or a rank's kept folded one.
fn held_key(d: &Dims) -> usize {
    d.max_key.max(d.folded_key.unwrap_or(0))
}

/// Bytes [`Group::new`] allocates.
fn group_bytes(key: Option<usize>, schema: &Schema) -> Result<usize, ConfigError> {
    let (key, words, sketches) = group_sizes(key, schema);
    add(add(key, mul(words, 8)?)?, mul(sketches, 2)?)
}

/// The config's checks and the sizes derived from it.
fn dims(config: &Config) -> Result<Dims, ConfigError> {
    let invalid = ConfigError::Invalid;
    // No `groups` is refused as `Groups`, by the table's own check.
    if config.groups > 0 && !(1..=config.groups).contains(&config.start_groups) {
        return Err(invalid(Invalid::StartGroups));
    }
    let (s, out) = (&config.schema, config.schema.output());
    let (row_words, max_key) = (s.row_words(), s.max_stored_key_bytes());
    if config.key_bytes < s.max_key_bytes() {
        return Err(invalid(Invalid::KeyBytes));
    }
    if config.io_bytes < Config::min_io_bytes(s) {
        return Err(invalid(Invalid::IoBytes));
    }
    if config.sketch_bytes < Config::min_sketch_bytes(s) {
        return Err(invalid(Invalid::SketchBytes));
    }
    let limit = &config.limit;
    let cuts = match limit.cut {
        Cut::None => true,
        Cut::Any => out.grouped() && !s.pairs(),
        Cut::Rank(rank) => out.grouped() && out.aggs().get(rank) == Some(&agg::Agg::Count),
    };
    if !cuts {
        return Err(invalid(Invalid::Cut));
    }
    if limit.ties.iter().any(|&part| part >= out.key_parts()) {
        return Err(invalid(Invalid::Ties));
    }
    if let Some(having) = limit.having {
        let count = out.aggs().get(having.aggregate) == Some(&agg::Agg::Count);
        if !out.grouped() || s.pairs() || !count {
            return Err(invalid(Invalid::Having));
        }
    }
    let written = config.written();
    if config.emit.is_some() && !pads(out, written) {
        return Err(invalid(Invalid::Emit));
    }
    if !(config.least_frame_bytes()..=MAX_FRAME).contains(&config.frame_bytes) {
        return Err(invalid(Invalid::FrameBytes));
    }
    let payload = config.frame_bytes - HEADER_BYTES;
    // A decoded slice holds an input frame's rows (pairs, for COUNT(DISTINCT)), an output
    // frame the groups they fold into, as written: the workspace holds either.
    let (in_rows, out_rows) = (
        frame::max_rows(s, MAX_PAYLOAD),
        frame::max_rows(written, payload),
    );
    let frame_rows = in_rows.max(out_rows);
    // Each of them a shortest key, as either schema stores it, and the strings beside.
    let fixed_key = s.min_stored_key_bytes().max(written.min_stored_key_bytes());
    let slice_words = mul(in_rows, row_words)?.max(mul(out_rows, written.row_words())?);
    // A frame's string values are within its payload.
    let strings = if s.string_parts() > 0 { MAX_PAYLOAD } else { 0 };
    // Counts past `u32` saturate.
    let label = frame::Label {
        limit: limit
            .fetch
            .map_or(u32::MAX, |n| u32::try_from(n).unwrap_or(u32::MAX)),
        offset: u32::try_from(limit.skip).unwrap_or(u32::MAX),
        ranked: matches!(limit.cut, Cut::Rank(_)),
    };
    // A cut only under a limit below `u32::MAX`, to the label's `offset + limit`
    // groups; a rank not at all when that is 0.
    let keep = match label.limit {
        u32::MAX => None,
        n => Some(
            usize::try_from(u64::from(label.offset) + u64::from(n))
                .map_err(|_| ConfigError::TooLarge)?,
        ),
    };
    let rank = match (limit.cut, keep) {
        (Cut::Rank(agg), Some(keep)) => {
            let word = agg::row_words(&s.aggs()[..agg]);
            let arena = rank::arena_bytes(out, row_words, s.max_sketch_bytes(), keep)
                .ok_or(ConfigError::TooLarge)?;
            (keep > 0).then_some(Rank { word, keep, arena })
        }
        _ => None,
    };
    let any = keep.filter(|_| limit.cut == Cut::Any);
    let (label, folded_key) = match s.keys() {
        Keys::Groups(_) => (label, None),
        // Folded COUNT(DISTINCT)s are stamped with no limit or offset: a group's values
        // may be spread over reducers, each sending its own count for the finalizer to sum.
        Keys::Pairs { output, .. } => {
            let label = frame::Label {
                limit: u32::MAX,
                offset: 0,
                ..label
            };
            (label, Some(output.max_key_bytes()))
        }
    };
    Ok(Dims {
        row_words,
        most_held: most_held(config)?,
        max_key,
        frame_rows,
        slice_words,
        slice_keys: add(mul(frame_rows, fixed_key)?, strings)?,
        payload,
        label,
        folded_key,
        sink_sketches: if written.sketches() > 0 { payload } else { 0 },
        rank,
        any,
    })
}

/// Whether `emit` pads `out` ([`Config::emit`]): groups of the same key parts, stored alike so
/// that a table's keys go into its frames as they lie, and each of `out`'s aggregates among its
/// own.
fn pads(out: &Schema, emit: &Schema) -> bool {
    let keys = |s: &Schema| (s.key_parts(), s.float_keys(), s.string_keys());
    !emit.pairs()
        && keys(emit) == keys(out)
        && emit.packing() == out.packing()
        && out.specs().iter().all(|have| emit.specs().contains(have))
}

/// Words of an output row padded to [`Config::emit`]: none without one.
fn padded_words(config: &Config) -> usize {
    config.emit.as_ref().map_or(0, Schema::row_words)
}

/// Each row word of [`Config::emit`], the word of an output row it takes, or none for an
/// aggregate the output lacks, which stays empty: zero words.
fn emit_from(config: &Config) -> Result<Option<Box<[Option<u32>]>>, ConfigError> {
    let Some(emit) = &config.emit else {
        return Ok(None);
    };
    let out = config.schema.output();
    let at: Vec<_> = agg::spans(out.aggs()).map(|(_, span)| span).collect();
    let mut from = vec_with(emit.row_words())?;
    for (want, (_, span)) in emit.specs().iter().zip(agg::spans(emit.aggs())) {
        match out.specs().iter().position(|have| have == want) {
            // Row words fit a `u32`: a row fits a frame.
            Some(i) => from.extend(at[i].clone().map(|word| Some(word as u32))),
            None => from.extend(span.map(|_| None)),
        }
    }
    Ok(Some(from.into_boxed_slice()))
}

/// Lend `stream` the host's next `len` bytes, at the start of `buf`, then step with
/// [`Event::Poll`]. The reducer reads their frames where they lie, and copies only a frame
/// a buffer's end cuts.
pub fn input_lend(r: &mut Reducer, stream: usize, buf: Box<[u8]>, len: usize) -> Result<(), Error> {
    let s = r
        .streams
        .get_mut(stream)
        .ok_or(Error::NoSuchStream(stream))?;
    stream::lend(s, buf, len).map_err(|error| Error::Stream { stream, error })
}

/// `stream`'s lent buffer back, once the reducer has read every whole frame in it. The
/// reducer asks for input only then, so a host reclaims each stream's buffer on
/// [`Action::NeedInput`].
pub fn input_reclaim(r: &mut Reducer, stream: usize) -> Option<Box<[u8]>> {
    r.streams.get_mut(stream).and_then(stream::reclaim)
}

/// Bytes the reducer copied from lent buffers: frames their ends cut.
pub fn input_carried(r: &Reducer) -> u64 {
    r.streams.iter().map(stream::carried).sum()
}

/// Apply `event`, run until the reducer needs something from the host, and say what.
pub fn step(r: &mut Reducer, event: Event) -> Action<'_> {
    r.begin_step();
    if !matches!(r.phase, Phase::Finished | Phase::Failed(_)) {
        if let Err(error) = apply(r, event).and_then(|()| drive(r)) {
            r.phase = Phase::Failed(error);
            r.pending = None;
        }
    }
    r.end_step();
    action(r)
}

fn apply(r: &mut Reducer, event: Event) -> Result<(), Error> {
    match event {
        Event::Poll => {}
        Event::InputEnded { stream } => {
            stream::end(
                r.streams
                    .get_mut(stream)
                    .ok_or(Error::NoSuchStream(stream))?,
            );
        }
        Event::InputAbsent { stream } => {
            let s = r
                .streams
                .get_mut(stream)
                .ok_or(Error::NoSuchStream(stream))?;
            stream::absent(s).map_err(|error| Error::Stream { stream, error })?;
        }
        Event::Done(op) => {
            if let Some((_, io)) = r.pending.filter(|(pending, _)| *pending == op) {
                r.pending = None;
                complete(r, io)?;
            }
        }
        Event::IoFailed(op) => {
            if r.pending.is_some_and(|(pending, _)| pending == op) {
                return Err(Error::Io(op));
            }
        }
        Event::Refused(op) => {
            let Some((_, io)) = r.pending.filter(|&(pending, _)| pending == op) else {
                return Ok(());
            };
            r.pending = None;
            // Only a growth may be refused: a refused write or read failed.
            let Io::Grow { growth, .. } = io else {
                return Err(Error::Io(op));
            };
            match growth {
                Growth::Table { part, .. } => {
                    *r.stats.spill.refused.of(part) += 1;
                    spill::no_room(r, part, resume(r))?;
                }
                Growth::Widen(w) => {
                    r.stats.spill.refused.widen += 1;
                    spill::start_spill(r, resume(r), Some(w))?;
                }
                Growth::Blocks => r.blocks.refused = true,
            }
        }
    }
    Ok(())
}

/// What a spill the table needs goes on with: the input, or the partition being rebuilt.
fn resume(r: &Reducer) -> Then {
    match r.phase {
        Phase::Rebuilding => Then::Rebuild,
        _ => Then::Receive,
    }
}

/// Record a completed operation. The phase cannot change while an operation is pending, so
/// each operation completes in the phase that issued it. A completed seal commits its run.
fn complete(r: &mut Reducer, io: Io) -> Result<(), Error> {
    match (&mut r.phase, io) {
        (Phase::Spilling { run, written, .. }, Io::Write { len, groups, .. }) => {
            *written += groups;
            run.bytes += len as u64;
        }
        (Phase::Rebuilding, Io::Read { keep, len, .. }) => {
            let b = r
                .rebuild
                .as_mut()
                .ok_or(Error::Internal("a read for no rebuild"))?;
            spill::read_done(b, keep, len);
        }
        (Phase::Outputting(m), Io::Output { .. }) => {
            m.buffered = 0;
            r.ws.sink.clear();
            r.frame_sent = true;
        }
        (Phase::Sending { next }, Io::Output { groups, .. }) => {
            *next += groups;
            r.frame_sent = true;
        }
        (&mut Phase::Sealing { run, then, widen }, Io::Seal { .. }) => {
            spill::sealed(r, run, then, widen)?
        }
        (
            _,
            Io::Grow {
                growth: Growth::Blocks,
                extra,
                ..
            },
        ) => r.blocks.granted += extra,
        (
            Phase::Receiving | Phase::Rebuilding,
            Io::Grow {
                growth,
                extra,
                from_blocks,
                ..
            },
        ) => {
            r.blocks.granted -= from_blocks;
            r.held += extra + from_blocks;
            match growth {
                Growth::Table { part, to } => grow(r, part, to)?,
                Growth::Widen(w) => widen(r, w)?,
                Growth::Blocks => return Err(Error::Internal("blocks granted twice")),
            }
        }
        (Phase::Closing, Io::Output { .. }) => r.frame_sent = true,
        (Phase::Closing, Io::End) => r.phase = Phase::Finished,
        _ => return Err(Error::Internal("an operation completed in another phase")),
    }
    Ok(())
}

/// Run phases until an operation is pending, input is needed, or the reducer is done.
fn drive(r: &mut Reducer) -> Result<(), Error> {
    while r.pending.is_none() {
        match r.phase {
            Phase::Receiving => {
                if !receive(r)? {
                    return Ok(());
                }
            }
            Phase::Spilling {
                run,
                written,
                then,
                widen,
            } => {
                r.charge(Charge::Other);
                spill::spill(r, run, written, then, widen)?;
            }
            Phase::Rebuilding => spill::rebuild(r)?,
            Phase::Outputting(m) => {
                r.charge(Charge::Finalize);
                spill::output_step(r, m)?;
            }
            Phase::Sending { next } => {
                r.charge(Charge::Finalize);
                spill::send(r, next)?;
            }
            Phase::Sealing { run, .. } => {
                r.charge(Charge::Other);
                issue(r, Io::Seal { run: run.id });
            }
            Phase::Closing => {
                r.charge(Charge::Output);
                close(r);
            }
            Phase::Finished | Phase::Failed(_) => return Ok(()),
        }
    }
    Ok(())
}

fn action(r: &mut Reducer) -> Action<'_> {
    match (r.phase, r.pending) {
        (Phase::Failed(error), _) => Action::Failed(error),
        (Phase::Finished, _) => Action::Finished,
        (_, None) => Action::NeedInput,
        (_, Some((op, Io::Write { run, len, .. }))) => Action::Write {
            op,
            run,
            bytes: &r.ws.spill[..len],
        },
        (
            _,
            Some((
                op,
                Io::Read {
                    run,
                    offset,
                    until,
                    keep,
                    len,
                },
            )),
        ) => Action::Read {
            op,
            run,
            offset,
            until,
            buf: &mut r.ws.read[keep..][..len],
        },
        (_, Some((op, Io::Seal { run }))) => Action::Seal { op, run },
        (
            _,
            Some((
                op,
                Io::Grow {
                    extra, temporary, ..
                },
            )),
        ) => Action::Grow {
            op,
            extra_bytes: extra,
            temporary_bytes: temporary,
        },
        (Phase::Sending { next }, Some((op, Io::Output { groups, bytes }))) => Action::Output {
            op,
            frame: OutputFrame {
                bytes,
                partial: Some(sent(r, next..next + groups)),
            },
        },
        (_, Some((op, Io::Output { groups, bytes }))) => Action::Output {
            op,
            frame: OutputFrame {
                bytes,
                partial: Some(staged(r, groups)),
            },
        },
        (_, Some((op, Io::End))) => Action::Output {
            op,
            frame: OutputFrame::END,
        },
    }
}

fn issue(r: &mut Reducer, io: Io) {
    r.next_op += 1;
    r.pending = Some((Op(r.next_op), io));
}

/// Apply the pending frame, or take the next one. False when every open stream needs bytes.
fn receive(r: &mut Reducer) -> Result<bool, Error> {
    if let Some(f) = r.frame {
        apply_frame(r, f)?;
        return Ok(true);
    }
    r.charge(Charge::Inspect);
    let mut waiting = false;
    let mut ready = None;
    let n = r.streams.len();
    for stream in (r.next_stream..n).chain(0..r.next_stream) {
        match stream::inspect(&r.streams[stream]) {
            StreamStatus::FrameReady(frame) => {
                ready = Some((stream, frame));
                break;
            }
            StreamStatus::NeedBytes => waiting = true,
            StreamStatus::Ended => {}
            StreamStatus::Invalid(StreamError::OutOfMemory) => return Err(Error::OutOfMemory),
            StreamStatus::Invalid(error) => return Err(Error::Stream { stream, error }),
        }
    }
    match ready {
        Some((stream, frame)) => {
            r.next_stream = (stream + 1) % n;
            take_frame(r, stream, frame)?;
        }
        None if waiting => return Ok(false),
        None => finish(r)?,
    }
    Ok(true)
}

/// One move on the pending frame: decode its next slice, apply the decoded rows (spilling if
/// the table fills), or release it once every row is applied.
fn apply_frame(r: &mut Reducer, f: PendingFrame) -> Result<(), Error> {
    let (_, end) = f.decoded;
    match (f.next == end, end == f.header.rows) {
        (true, true) => {
            r.charge(Charge::Release);
            release_frame(r, f)
        }
        (true, false) => {
            r.charge(Charge::Decode);
            decode_slice(r, f);
            Ok(())
        }
        (false, _) => {
            r.charge(Charge::Upsert);
            apply_slice(r, f)
        }
    }
}

/// Every row of `f` is applied: count its passed rows and let its stream move on.
fn release_frame(r: &mut Reducer, f: PendingFrame) -> Result<(), Error> {
    stream::consume(&mut r.streams[f.stream], f.frame);
    r.passed_rows = r
        .passed_rows
        .checked_add(f.header.passed_rows)
        .ok_or(Error::PassedRowsOverflow)?;
    r.frame = None;
    Ok(())
}

/// Copy `f`'s next slice of rows into the workspace.
fn decode_slice(r: &mut Reducer, f: PendingFrame) {
    let end = f.decoded.1;
    let n = (f.header.rows - end).min(r.dims.frame_rows);
    let payload = stream::payload(&r.streams[f.stream], f.frame);
    let ws = &mut r.ws;
    let schema = &r.config.schema;
    frame::decode_rows(
        payload,
        schema,
        &f.header,
        end..end + n,
        &mut ws.key_offsets,
        &mut ws.hashes,
        &mut ws.rows,
    );
    r.frame = Some(PendingFrame {
        decoded: (end, end + n),
        ..f
    });
}

/// Apply `f`'s decoded rows not yet applied, growing the table or spilling when it fills.
fn apply_slice(r: &mut Reducer, f: PendingFrame) -> Result<(), Error> {
    let ((start, end), rw) = (f.decoded, r.dims.row_words);
    let (from, to) = (f.next - start, end - start);
    let payload = stream::payload(&r.streams[f.stream], f.frame);
    let batch = Batch {
        key_offsets: &r.ws.key_offsets[from..=to],
        keys: f.header.keys(payload),
        hashes: &r.ws.hashes[from..to],
        rows: &r.ws.rows[from * rw..to * rw],
        sketches: f.header.sketches(payload),
    };
    let before = r.table.len();
    let consumed = upsert(&mut r.table, batch, &mut r.ws.ids).map_err(Error::Aggregate)?;
    let applied = upserted(r, consumed, before, to - from)?;
    if let Some(seen) = &mut r.window {
        seen.note(&r.ws.hashes[from..from + applied]);
    }
    match &mut r.intake {
        bypass::Intake::ByKey { brought, saved } => {
            let ends = &r.ws.key_offsets[from..=from + applied];
            let fixed = bypass::fixed(rw);
            let (b, s) = bypass::took(ends, &r.ws.ids[..applied], before, fixed);
            (*brought, *saved) = (*brought + b, *saved + s);
        }
        bypass::Intake::Append { .. } => r.stats.appended += applied as u64,
    }
    r.frame = Some(PendingFrame {
        next: f.next + applied,
        ..f
    });
    make_room(r, consumed)
}

/// The rows of `rows` an upsert applied to the table, which held `before` groups, counted.
pub(crate) fn upserted(
    r: &mut Reducer,
    consumed: Consumed,
    before: usize,
    rows: usize,
) -> Result<usize, Error> {
    let applied = match consumed {
        Consumed::All => rows,
        // `key_bytes` holds a longest key and `sketch_bytes` longest sketches, so an empty
        // table takes any row. One whose columns are too narrow refits ([`ask_to_widen`]).
        Consumed::Full(0, _) if r.table.is_empty() => {
            return Err(Error::Internal("an empty table took no row"))
        }
        Consumed::Full(n, _) | Consumed::Narrow(n, _) => n,
    };
    let new = r.table.len().saturating_sub(before);
    r.stats.new_groups += new as u64;
    r.stats.old_groups += applied.saturating_sub(new) as u64;
    Ok(applied)
}

/// Make room for the row an upsert stopped at: grow the table, widen a column, or spill. An
/// empty table takes any row, so a spill lets the rows advance.
pub(crate) fn make_room(r: &mut Reducer, consumed: Consumed) -> Result<(), Error> {
    match consumed {
        Consumed::All => Ok(()),
        Consumed::Full(_, part) => ask_to_grow(r, part),
        Consumed::Narrow(_, w) => ask_to_widen(r, w),
    }
}

fn take_frame(r: &mut Reducer, stream: usize, frame: Frame) -> Result<(), Error> {
    match frame.kind {
        FrameKind::End => stream::consume(&mut r.streams[stream], frame),
        FrameKind::Partial => {
            r.charge(Charge::Open);
            let payload = stream::payload(&r.streams[stream], frame);
            let header = frame::open(payload, &r.config.schema)
                .map_err(|error| Error::Decode { stream, error })?;
            r.stats.taken.note(payload.len(), header.rows);
            r.frame = Some(PendingFrame {
                stream,
                frame,
                header,
                next: 0,
                decoded: (0, 0),
            });
        }
        kind => return Err(Error::UnexpectedFrame { stream, kind }),
    }
    Ok(())
}

/// Every stream has ended: output the resident groups, or, once groups spilled, spill them too
/// and rebuild each partition.
fn finish(r: &mut Reducer) -> Result<(), Error> {
    r.charge(Charge::Other);
    let schema = &r.config.schema;
    if !schema.grouped() && r.table.is_empty() {
        // An ungrouped aggregate over no rows is still one row: counts 0, the rest NULL. As a
        // pair, its value is NULL, which a COUNT(DISTINCT) does not count.
        let ws = &mut r.ws;
        let mut null = [0; pack::MAX_FIXED];
        let len = schema::null_key(schema, &mut null);
        let packing = schema.packing();
        let stored = packing.stored_len(&pack::CANONICAL, &null[..len]);
        packing.store(&pack::CANONICAL, &null[..len], &mut ws.keys);
        let zeros = &mut ws.rows[..r.dims.row_words];
        zeros.fill(0);
        let one = Batch {
            key_offsets: &[0, stored as u32],
            keys: &ws.keys,
            hashes: &[schema::key_hash(schema, &ws.keys[..stored])],
            rows: zeros,
            sketches: &[],
        };
        // Empty states fit any widths.
        upsert(&mut r.table, one, &mut ws.ids).map_err(Error::Aggregate)?;
    }
    match (r.target, r.table.is_empty()) {
        (None, _) => spill::output_table(r),
        (Some(_), false) => spill::start_spill(r, Then::Finish, None)?,
        (Some(_), true) => {
            reopen_for_rebuild(r)?;
            spill::next_partition(r);
        }
    }
    Ok(())
}

/// Send an empty partial if no frame has been sent, then the End frame, each an output of its
/// own.
fn close(r: &mut Reducer) {
    if r.frame_sent {
        issue(r, Io::End);
    } else {
        output(r, 0);
    }
}

/// Send the `n` groups staged in `ws.key_offsets`/`ws.keys`/`ws.rows` as one Partial frame.
/// The host encodes it. Its keys end at `key_offsets[n]` and the sink holds its sketches and
/// nothing else, so they give its length without reading the groups again.
pub(crate) fn output(r: &mut Reducer, n: usize) {
    r.charge(Charge::Output);
    let ws = &r.ws;
    let content = frame::bytes(
        r.config.written(),
        n,
        ws.key_offsets[n] as usize,
        ws.sink.used(),
    );
    let bytes = HEADER_BYTES + content;
    issue(r, Io::Output { groups: n, bytes });
}

/// The first `n` staged groups as a Partial frame, labelled as every output is. The first frame
/// sent carries every input's passed rows; later frames carry none.
fn staged(r: &Reducer, n: usize) -> Partial<'_> {
    let (written, ws) = (r.config.written(), &r.ws);
    Partial {
        schema: written,
        label: r.dims.label,
        passed: if r.frame_sent { 0 } else { r.passed_rows },
        groups: OutputGroups::Staged(Batch {
            key_offsets: &ws.key_offsets[..=n],
            keys: &ws.keys,
            hashes: &ws.hashes[..n],
            rows: &ws.rows[..n * written.row_words()],
            sketches: ws.sink.bytes(),
        }),
    }
}

/// The table's groups `ids` as a Partial frame, labelled as [`staged`] labels it.
fn sent(r: &mut Reducer, ids: core::ops::Range<usize>) -> Partial<'_> {
    Partial {
        schema: r.config.written(),
        label: r.dims.label,
        passed: if r.frame_sent { 0 } else { r.passed_rows },
        groups: OutputGroups::Table(table_rows(&r.table, &mut r.ws, r.emit_from.as_deref(), ids)),
    }
}

/// `table`'s groups `ids`, read through the workspace's row, and padded row as `emit_from` maps
/// its words.
pub(crate) fn table_rows<'a>(
    table: &'a GroupTable,
    ws: &'a mut Workspace,
    emit_from: Option<&'a [Option<u32>]>,
    ids: core::ops::Range<usize>,
) -> TableRows<'a> {
    TableRows {
        table,
        ids,
        row: &mut ws.record,
        emit: emit_from.map(|from| (from, &mut ws.padded[..])),
    }
}

fn add(a: usize, b: usize) -> Result<usize, ConfigError> {
    a.checked_add(b).ok_or(ConfigError::TooLarge)
}

fn mul(a: usize, b: usize) -> Result<usize, ConfigError> {
    a.checked_mul(b).ok_or(ConfigError::TooLarge)
}

/// An empty vector with room for exactly `capacity` items. Every allocation goes through
/// here, so running out of memory is an error rather than an abort.
pub(crate) fn vec_with<T>(capacity: usize) -> Result<Vec<T>, ConfigError> {
    let mut v = Vec::new();
    v.try_reserve_exact(capacity)
        .map_err(|_| ConfigError::OutOfMemory)?;
    Ok(v)
}

/// Room for exactly `cap` items in `v`, keeping its items; unchanged if it has the room or the
/// allocator refuses. Every growing buffer grows through here.
///
/// Natively a new buffer takes a copy of the items, then the old one is freed, rather than
/// `realloc`: macOS's allocator reallocs a buffer of a few MiB through `vm_copy` and `madvise`,
/// at 15 to 50 ms a call once several threads grow at once, and slower with each run in a
/// process. The old buffer is held beside the new one meanwhile, as a growth's temporary bytes
/// count. Wasm keeps `realloc`, which dlmalloc extends in place: the copy measured worse on
/// local ClickBench (500k rows, 2 reducers, two rounds each), the largest task's Wasm memory
/// 1.1 MiB higher on Q9 and 0.5 MiB on Q33, and the node Wasm 1.3 KB larger.
pub(crate) fn regrow<T: Clone>(v: &mut Vec<T>, cap: usize) -> Result<(), ConfigError> {
    if v.capacity() >= cap {
        return Ok(());
    }
    #[cfg(not(target_arch = "wasm32"))]
    {
        let mut grown = vec_with(cap)?;
        grown.extend_from_slice(v);
        *v = grown;
        Ok(())
    }
    // `try_reserve_exact` counts from the length: a key arena that grows is rarely full.
    #[cfg(target_arch = "wasm32")]
    {
        v.try_reserve_exact(cap - v.len())
            .map_err(|_| ConfigError::OutOfMemory)
    }
}

/// Lengthen `buf` to `len`, the new items `value`, keeping what it holds ([`regrow`]);
/// unchanged if the allocator refuses.
pub(crate) fn lengthen<T: Clone>(
    buf: &mut Box<[T]>,
    len: usize,
    value: T,
) -> Result<(), ConfigError> {
    let mut v = std::mem::take(buf).into_vec();
    let grown = regrow(&mut v, len);
    if grown.is_ok() {
        v.resize(len.max(v.len()), value);
    }
    *buf = v.into_boxed_slice();
    grown
}

/// `len` copies of `value`.
pub(crate) fn filled<T: Clone>(len: usize, value: T) -> Result<Box<[T]>, ConfigError> {
    let mut v = vec_with(len)?;
    v.resize(len, value);
    Ok(v.into_boxed_slice())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agg::Agg;
    use crate::testutil::spec;

    /// Walks each part's growth from its opening size to the config's: every step's old
    /// buffer, beside the table at full size, fits in `bytes_for`.
    #[test]
    fn every_growth_fits_in_bytes_for_beside_the_full_table() {
        let sketched =
            Schema::new(1, 0, 1, vec![spec(schema::APPROX_DISTINCT, Agg::Sketch)]).unwrap();
        // Keys alone: no row words, so a group's largest buffer is its hash.
        let keys_only = Schema::new(1, 0, 1, Vec::new()).unwrap();
        let mut walked = 0;
        for schema in [sketched, keys_only] {
            let (key, sketch) = (schema.max_key_bytes(), schema.max_sketch_bytes());
            for groups in [1usize, 2, 3, 7, 100, 1000, 4097] {
                for start in [
                    1,
                    2,
                    groups / 3,
                    groups / 2,
                    groups.div_ceil(2),
                    groups / 2 + 1,
                    groups,
                ] {
                    for arena in [1, 3, groups] {
                        let config = Config {
                            schema: schema.clone(),
                            inputs: 1,
                            frame_bytes: MAX_FRAME,
                            emit: None,
                            groups,
                            start_groups: start.clamp(1, groups),
                            key_bytes: key * arena,
                            sketch_bytes: 2 * sketch * arena,
                            io_bytes: Config::min_io_bytes(&schema),
                            block_memory: 0,
                            window_bytes: usize::MAX,
                            limit: Limit::default(),
                        };
                        let full = Config {
                            start_groups: groups,
                            ..config.clone()
                        };
                        let (bytes, full) = (
                            Reducer::bytes_for(&config).unwrap(),
                            Reducer::bytes_for(&full).unwrap(),
                        );
                        let rw = dims(&config).unwrap().row_words;
                        let (g, k, s) = opening(&config, &config.schema);
                        for (part, open) in
                            [(Part::Groups, g), (Part::Keys, k), (Part::Sketches, s)]
                        {
                            let (mut have, most) = (open, most(&config, part));
                            while have < most {
                                let old =
                                    old_buffer(part, have, rw, config.schema.packing()).unwrap();
                                assert!(
                                    full + old <= bytes,
                                    "{part:?} from {have} of {most}, opened at {open}"
                                );
                                have = next_size(part, have, most);
                                walked += 1;
                            }
                            assert_eq!(have, most);
                        }
                    }
                }
            }
        }
        assert!(walked > 200);
    }

    /// The fewest groups that make a table grow need the index the growth builds, whatever the
    /// budget: the index follows the groups, not the size the budget allows.
    #[test]
    fn groups_grow_through_sizes_that_fill_their_index() {
        for most in [
            5_000_usize,
            786_432,
            855_119,
            1_710_238,
            3_420_476,
            100_000_000,
        ] {
            let mut have = 4096.min(most.div_ceil(2));
            while have < most {
                let to = next_size(Part::Groups, have, most);
                assert!(to > have && to <= most, "{have} to {to} of {most}");
                if to < most {
                    assert_eq!(
                        table::slot_count(have + 1),
                        table::slot_count(to),
                        "{have} to {to} of {most}"
                    );
                }
                have = to;
            }
        }
    }

    /// A key arena past half the most a canonical key's offset reaches cannot double: it grows
    /// to the largest arena the table can hold, not to a size it cannot represent, which would
    /// fail the job rather than spill. Only the arena's capacity is reserved, never touched.
    #[cfg(target_pointer_width = "64")]
    #[test]
    fn a_key_arena_that_cannot_double_grows_to_the_largest_it_can() {
        let schema = Schema::new(1, 0, 1, Vec::new()).unwrap();
        let key_bytes = (u32::MAX as usize).div_ceil(2) + 1;
        let config = Config {
            schema: schema.clone(),
            inputs: 1,
            frame_bytes: MAX_FRAME,
            emit: None,
            groups: 2,
            start_groups: 2,
            key_bytes,
            sketch_bytes: 0,
            io_bytes: Config::min_io_bytes(&schema),
            // Room past the config's size, so the arena would double before the first spill.
            block_memory: 8 * key_bytes,
            window_bytes: usize::MAX,
            limit: Limit::default(),
        };
        let mut r = Reducer::new(config).unwrap();
        assert_eq!(r.table.capacity(Part::Keys), key_bytes);
        ask_to_grow(&mut r, Part::Keys).unwrap();
        let Some((_, Io::Grow { growth, .. })) = r.pending else {
            panic!("no growth");
        };
        let Growth::Table { part, to } = growth else {
            panic!("not the table's growth");
        };
        assert!(matches!(part, Part::Keys));
        assert_eq!(to, u32::MAX as usize);
    }

    /// The receiving reducer's first spill finds its table past the config's size, every column
    /// at its widest: the config's arenas at those widths leave too little for even the opening
    /// groups, so the table reopens at its opening size, which the floor holds at any widths.
    /// What it held past the config's size goes to the blocks either way.
    #[test]
    fn a_first_spill_at_the_widest_widths_reopens_the_table_at_its_opening_size() {
        let schema = Schema::new(1, 0, 1, vec![spec(2, Agg::SumInt); 4]).unwrap();
        let config = Config {
            schema: schema.clone(),
            inputs: 1,
            frame_bytes: MAX_FRAME,
            emit: None,
            groups: 2,
            start_groups: 1,
            key_bytes: 4 * schema.max_key_bytes(),
            sketch_bytes: 0,
            io_bytes: Config::min_io_bytes(&schema),
            block_memory: 1 << 20,
            window_bytes: usize::MAX,
            limit: Limit::default(),
        };
        let mut r = Reducer::new(config).unwrap();
        let (groups, keys, _) = full(&r.config);
        let widest = (schema.columns(), Widths::Widest);
        r.table = GroupTable::new(2 * groups, keys, 0, widest, schema.packing()).unwrap();
        let past = 1_000;
        r.held = r.dims.most_held + past;
        give_back(&mut r).unwrap();
        assert_eq!((r.held, r.blocks.granted), (r.dims.most_held, past));
        let opening = opening(&r.config, &schema);
        let sizes = [Part::Groups, Part::Keys, Part::Sketches].map(|p| r.table.capacity(p));
        assert_eq!(sizes, [opening.0, opening.1, opening.2]);
        assert!(
            opening.1 < keys,
            "the floor holds the opening arena, not the config's"
        );
    }
}
