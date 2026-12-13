//! WCOL's reducer: merges the partial aggregates arriving on many input streams into one
//! partial, spilling sorted runs whenever its resident groups run out.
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
//! - `table`: resident groups. `runs`: committed spill runs, oldest first, but for a pass's
//!   inputs, which it moves to the front.
//! - `phase`: what the reducer is doing. `pending`: the one operation it waits for.
//!
//! [`Reducer::bytes_for`] is the most a reducer holds, but for a carry of [`MAX_FRAME`] a stream
//! allocates the first time a lent buffer cuts a frame. [`Reducer::new`] opens with less: a
//! table of [`Config::start_groups`] groups, and no spill or merge blocks.
//! [`Reducer::floor_bytes`] counts that table, and the fewest blocks a spill needs to finish:
//! one to write and two to merge ([`FLOOR_MERGE_BLOCKS`]). When the table's part runs out,
//! [`step`] asks the host for the bytes to grow it, about doubling up to the config's size
//! ([`Action::Grow`]). It grows only when the host grants them, and spills when the host
//! refuses or the part is already at that size. A host that grants every growth sees the
//! spills of a reducer opened at full size. The spill block is allocated at the first spill.
//! A merge pass asks the same way for the blocks to take [`Config::fan_in`] runs: refused, it
//! merges the runs the blocks it holds take, in more passes. The groups still resident when the
//! streams end stay in the table for the final pass; once the table is empty for good, its bytes
//! hold merge blocks instead (`table::release`).
//! `bytes_for` counts the old buffer a growing part holds beside its new one.
#![forbid(unsafe_code)]

pub mod agg;
mod bytes;
mod columns;
pub mod combine;
mod encode;
mod fold;
pub mod frame;
mod heap;
mod key;
pub mod pack;
mod rank;
mod run;
pub mod schema;
pub mod sketch;
mod spill;
pub mod stream;
pub mod table;
#[cfg(test)]
mod testutil;

use agg::AggError;
use columns::Widen;
pub use columns::Widths;
pub use combine::CombineStats;
use frame::DecodeError;
pub use key::{hash as key_hash, Layout};
use schema::{Keys, Schema};
use sketch::Arena;
pub use spill::{SpillStats, Volume};
use stream::{
    Frame, FrameKind, StreamError, StreamState, StreamStatus, HEADER_BYTES, MAX_FRAME, MAX_PAYLOAD,
};
use table::{upsert, Batch, Consumed, GroupTable, Part};

#[derive(Clone, Debug)]
pub struct Config {
    pub schema: Schema,
    pub inputs: usize,
    /// The longest output frame, header included: the host's output slot, which then holds
    /// whole frames. At most [`MAX_FRAME`], and at least a frame of one group of
    /// [`Config::written`] with no string values and its sketches at their largest. A group
    /// whose key such a frame cannot hold fails the reducer ([`Error::KeyTooLong`]).
    pub frame_bytes: usize,
    /// The schema output frames are written in, when it is not the schema's output: one of the
    /// same key parts, whose aggregates include the output's, matched by wire kind and column,
    /// and are empty in every row for the rest. Reducers of one grouping key but different
    /// aggregates pad their output to one schema, so that one finaliser reads it all.
    pub emit: Option<Schema>,
    /// Resident groups at most; a spill starts when a new group does not fit them.
    pub groups: usize,
    /// Groups the table opens with, from 1 to `groups`; past half of `groups` it opens at
    /// `groups`. Its arenas open at the same share. A full part grows by [`growth_factor`], up
    /// to the config's size, as the host grants it ([`Action::Grow`]), before the table spills.
    pub start_groups: usize,
    /// How many times a full part grows: 2 doubles. Values below 2 are treated as 2.
    pub growth_factor: u8,
    /// Bytes of resident keys at most, at least [`Schema::max_key_bytes`]; a spill also
    /// starts when a new group's key does not fit them. Only keys with a string part are held
    /// in an arena: packed keys take their length a group ([`Schema::packing`]).
    pub key_bytes: usize,
    /// Bytes of resident sketches at most, at least a longest sketch of each
    /// approx_count_distinct; a spill also starts when a row's sketches need more.
    pub sketch_bytes: usize,
    /// Bytes per spill write and per merge read: a run's header and a block of one longest
    /// group (a longest key and a row) at least ([`Config::min_io_bytes`]).
    pub io_bytes: usize,
    /// Runs merged at once, at least 2. More runs than this are merged in several passes.
    pub fan_in: usize,
    /// Runs that may exist at once, at least 2. Reaching it merges runs of like size before the
    /// next spill.
    pub max_runs: usize,
    /// The query's LIMIT, from the reducer's spec.
    pub limit: Limit,
}

/// The query's LIMIT as the planner gives the reducer: rows to skip, rows to fetch, the
/// aggregate whose count ranks the groups (`ORDER BY count DESC`), and the order of groups tied
/// on it. Every output partial is labelled with it; inputs' own labels are ignored.
///
/// A rank under a limit keeps only the `skip + fetch` first groups in rank order: the highest
/// count first, then the tie order. It holds that many counts and keys to find them, and once
/// groups spill, their records ([`Reducer::rank_bytes`]), which [`Reducer::bytes_for`] counts. A host whose budget that
/// exceeds plans the reducer without the rank: the finalizer cuts the same groups, from more of
/// them.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Limit {
    pub skip: u64,
    pub fetch: Option<u64>,
    /// An index into the schema's aggregates, which must be a COUNT or COUNT(DISTINCT) of a
    /// grouped query.
    pub rank: Option<usize>,
    /// The output's key parts that order groups of one count, each ascending with NULLs last,
    /// as the query's ORDER BY does; groups they leave tied go by canonical key.
    pub ties: Vec<usize>,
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
    /// The host refused [`Action::Grow`] `op`: the table spills instead, or a pass merges the
    /// runs its blocks take.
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
    /// Fill `buf` from spill run `run` at `offset`.
    Read {
        op: Op,
        run: u64,
        offset: u64,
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
    /// Delete spill run `run`: it has been merged and is never read again.
    Discard {
        op: Op,
        run: u64,
    },
    /// Grant the bytes to grow the table's part that ran out, before it grows, or the merge
    /// blocks a pass about to start takes its runs with (`docs/native-host.md` section 6).
    /// `extra_bytes` stay with the reducer until it is dropped. `temporary_bytes`, the old
    /// buffer a growth holds beside its new one, are free again once the step that grows
    /// returns: the one [`Event::Done`] `op` is given to. [`Event::Refused`] spills instead, or
    /// merges fewer runs a pass.
    Grow {
        op: Op,
        extra_bytes: usize,
        temporary_bytes: usize,
    },
    Finished,
    Failed(Error),
}

/// One output frame, held as the groups the reducer staged rather than encoded: the host
/// encodes it where it sends it, its output slot ([`OutputFrame::write`]), or reads the groups
/// where they lie ([`OutputFrame::groups`]). They stay put until the host completes the output.
#[derive(Clone, Copy)]
pub struct OutputFrame<'a> {
    bytes: usize,
    partial: Option<Partial<'a>>,
}

/// A Partial frame's groups and what its header says.
#[derive(Clone, Copy)]
struct Partial<'a> {
    schema: &'a Schema,
    label: frame::Label,
    passed: u64,
    groups: Batch<'a>,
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
    pub fn write(&self, out: &mut [u8]) {
        match self.partial {
            Some(p) => {
                let len = frame::encode(out, p.schema, p.label, p.passed, p.groups);
                debug_assert_eq!(len, self.bytes);
            }
            None => stream::write_header(out, FrameKind::End, 0),
        }
    }

    /// A Partial frame's groups, rows of [`Config::written`]; none for the End frame.
    pub fn groups(&self) -> Option<Batch<'a>> {
        self.partial.map(|p| p.groups)
    }
}

impl std::fmt::Debug for OutputFrame<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OutputFrame")
            .field("bytes", &self.bytes)
            .field("groups", &self.groups().map(|g| g.len()))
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
    /// A spill run read back holds a block whose check does not match or whose varying bytes
    /// are not framed as a run's, groups out of key order, or ends partway through a block.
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
    /// `fan_in` is below 2.
    FanIn,
    /// `max_runs` is below 2: merging needs two runs.
    MaxRuns,
    /// `key_bytes` is below the longest key.
    KeyBytes,
    /// `key_bytes` is past what `u32` arena offsets reach.
    KeyArena,
    /// `io_bytes` is below [`Config::min_io_bytes`].
    IoBytes,
    /// `sketch_bytes` is below a longest sketch of each aggregate that has one.
    SketchBytes,
    /// An `emit` schema of pairs, of other key parts than the output's, or lacking one of its
    /// aggregates.
    Emit,
    /// `groups` is outside `1..u32::MAX`.
    Groups,
    /// `start_groups` is outside `1..=groups`.
    StartGroups,
    /// The rank names something other than a COUNT of a grouped query.
    Rank,
    /// The tie order names a part past the output's key parts.
    Ties,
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
    /// every column at its widest, and the extra bytes of every growth the host granted.
    held: usize,
    /// The table's bytes when a finishing pass released it: what [`Reducer::stats`] reports
    /// for a table that no longer holds them.
    released: Option<table::TableMemory>,
    runs: Vec<Run>,
    next_run: u64,
    /// The host has taken an output frame, so later ones carry no `passed_rows`.
    frame_sent: bool,
    phase: Phase,
    pending: Option<(Op, Io)>,
    next_op: u64,
    /// Merge blocks the reducer may hold: its floor's, those the host granted, and those the
    /// table's bytes hold once it is released. A pass allocates the ones it takes.
    blocks: usize,
    ws: Workspace,
    /// With [`Config::emit`], each of its row words: the output row's word it takes, or none.
    emit_from: Option<Box<[Option<u32>]>>,
    stats: ReduceStats,
    clock: Tick,
    step_at: Tick,
    bucket: Charge,
}

/// A pass: groups from `source`, in key order, into `sink`.
#[derive(Clone, Copy)]
struct Merge {
    source: Source,
    sink: Sink,
    /// A group still taking contributions, in `ws.held` (its key this many bytes).
    held: Option<usize>,
    /// Groups in the sink's buffer, not yet sent.
    buffered: usize,
}

/// Where a pass's groups come from.
#[derive(Clone, Copy)]
enum Source {
    /// The first `inputs` runs, which [`spill::order_pass`] chose, and in a final pass the
    /// resident groups, from `resident` in `ws.order`, sorted by key: the newest input, after
    /// the runs on equal keys. The pass takes groups once every input's first read is in
    /// (`opened` of them); `heap_len` of them have a group buffered. While a group is held,
    /// `last` is the input of the group taken last, `inputs` for a resident group.
    Runs {
        inputs: usize,
        opened: usize,
        heap_len: usize,
        resident: Option<usize>,
        last: usize,
    },
    /// The resident groups, none of which spilled, in `ws.order` from `next`: pairs in key
    /// order, so that each group's pairs fold, and groups in table order.
    Table { next: usize },
    /// The groups a ranked final pass over the first `inputs` runs kept, in `round`, from
    /// `next`: their records in `ws.arena` ([`rank`]).
    Kept {
        next: usize,
        round: rank::Round,
        inputs: usize,
    },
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
}

#[derive(Clone, Copy)]
enum Phase {
    Receiving,
    /// Waiting for the host to grant the merge blocks of a pass, which then takes the runs the
    /// blocks it holds take, and continues `then`.
    Opening {
        then: Then,
    },
    /// Writing the resident groups, in `ws.order`, as `run`; `written` are committed.
    Spilling {
        run: Run,
        written: usize,
        then: Then,
    },
    Merging(Merge),
    /// Waiting for `run` to be sealed; then `after` releases what the run now holds.
    Sealing {
        run: Run,
        after: AfterSeal,
    },
    /// Discarding the `left` runs at the front, which the last pass merged; then continuing
    /// `then`.
    Discarding {
        left: usize,
        then: Then,
    },
    /// Sending the End frame (after an empty partial if no frame has been sent).
    Closing,
    Finished,
    Failed(Error),
}

#[derive(Clone, Copy)]
enum AfterSeal {
    /// Clear the resident groups, then continue `then`.
    Spill(Then),
    /// Discard the pass's `inputs` runs, at the front, then continue `then`.
    Pass { inputs: usize, then: Then },
}

/// What a reducer does once a spill or pass is done.
#[derive(Clone, Copy)]
enum Then {
    /// Take input again: a pass while receiving makes room for the full table to spill.
    Receive,
    /// Merge the runs into the output, the resident groups beside them from memory.
    Finish,
}

/// Where a pass puts its groups.
#[derive(Clone, Copy)]
enum Sink {
    /// A new run, the block being written for it in `ws.spill`, and what the pass makes room
    /// for: resuming receiving, or finishing.
    Run {
        run: Run,
        fill: run::Fill,
        then: Then,
    },
    /// The final pass's output. Only it folds pairs: `folded` is the group the held pairs fold
    /// into, in `ws.folded` (its key this many bytes).
    Output { stage: Stage, folded: Option<usize> },
}

/// What the final pass does with its groups.
#[derive(Clone, Copy)]
enum Stage {
    /// A round of a ranked output: each group is offered to `ws.kept`, which keeps the records
    /// of the first in rank order, output after the pass ([`Source::Kept`]).
    Counts { round: rank::Round },
    /// Output frames of every group.
    Frames,
}

impl Sink {
    /// The group pairs fold into, if one is held; a run's pairs are never folded.
    fn folded(self) -> Option<usize> {
        match self {
            Sink::Run { .. } => None,
            Sink::Output { folded, .. } => folded,
        }
    }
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
    /// Into merge input `cursor`'s block, after the `keep` bytes left from its last block.
    Read {
        run: u64,
        offset: u64,
        cursor: usize,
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
    Discard {
        run: u64,
    },
    /// `growth`, keeping `extra` more bytes and holding `temporary` while it grows.
    Grow {
        growth: Growth,
        extra: usize,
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
    /// The merge blocks the reducer may hold, to this many.
    Blocks(usize),
}

/// Merge blocks in [`Reducer::floor_bytes`]: the fewest a pass merges with, two runs into one,
/// so that a reducer whose every growth is refused still finishes, in more passes. With the
/// spill block, three blocks of [`Config::io_bytes`].
pub const FLOOR_MERGE_BLOCKS: usize = 2;

/// A group a pass holds while it takes contributions: its key, its row, and its sketches.
/// When a merge finds `sketches` full, the group's sketches move to `spare`, which then holds
/// only them, and the two swap: each holds a row's longest sketches twice, the group's and the
/// most a merge adds, so the merge then fits.
struct Group {
    key: Box<[u8]>,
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
    /// A decoded slice of the pending frame, its keys and sketches in the frame; in the final
    /// merge, the groups of the next output frame, their keys in `keys` and sketches in `sink`.
    /// At most `frame_rows` rows, laid out as a [`Batch`].
    key_offsets: Box<[u32]>,
    keys: Box<[u8]>,
    hashes: Box<[u64]>,
    rows: Box<[u64]>,
    /// The groups of a decoded slice's rows ([`upsert`]).
    ids: Box<[u32]>,
    sink: Arena,
    /// Resident group ids, [`spill::ORDER_WORDS`] words a group: sorted by key while spilling and
    /// to output pairs, in table order to output groups.
    order: Box<[u32]>,
    /// One spill write: a block, after its run's header for a run's first. Empty until the
    /// first spill.
    spill: Box<[u8]>,
    /// One read buffer per merge input, holding a longest block. Empty until the first spill.
    merge: Box<[u8]>,
    /// The merge's current group.
    held: Group,
    /// The group a final pass folds pairs into. Empty unless rows are pairs.
    folded: Group,
    /// The row of the run's group being merged; its sketches stay in its block.
    record: Box<[u64]>,
    /// A group's states end to end: a run's at its widths ([`run::state`]), a rank's as its
    /// row's words ([`rank::put_words`]).
    state: Box<[u8]>,
    /// The widths of each merge input's run, then of the run being written: one byte a column
    /// ([`columns::Layout::put_state`]). Meaningful only while spilling or merging.
    widths: Box<[u8]>,
    /// What the groups of each merge input's run hold, then the run being written's.
    shapes: Box<[run::Shape]>,
    /// An output row padded to [`Config::emit`]. Empty without one.
    padded: Box<[u64]>,
    /// Each merge input's place in its run, one per run in the pass. Meaningful only while
    /// merging.
    inputs: Box<[run::Cursor]>,
    /// While merging, the inputs with a group buffered, as a min-heap of their next keys
    /// (oldest run first on ties); its length is [`Merge::heap_len`].
    heap: Box<[spill::Entry]>,
    /// The highest counts of the resident groups a rank cuts: [`Rank::keep`] of them, or none.
    top: Box<[u64]>,
    /// The first groups in rank order of a ranked final pass, and their records' arena: their
    /// counts, and where their records lie in `arena` ([`rank`]). Empty without a rank.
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

    /// The least `io_bytes` for `schema`: a run's header and a block of one longest group,
    /// every column at its widest, which a run's first read holds.
    pub fn min_io_bytes(schema: &Schema) -> usize {
        let layout = schema.columns();
        let shape = run::Shape {
            key: schema.run_key(),
            state: layout.group_bytes(Widths::Widest),
            sketches: schema.sketches(),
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
    /// The most bytes a reducer of `config` holds: its table grown to the config's size, its
    /// spill and merge blocks, and the old buffer a part holds while it grows. A host whose
    /// buffers cut frames adds [`MAX_FRAME`] an input, a stream's carry for a cut frame, which
    /// one that lends whole frames never allocates ([`stream`]). Fails exactly as
    /// [`Reducer::new`] would before it allocates: a host can check a config against its
    /// memory budget without allocating.
    pub fn bytes_for(config: &Config) -> Result<usize, ConfigError> {
        let d = dims(config)?;
        bytes(
            config,
            &d,
            d.most_held,
            growth_bytes(config)?,
            config.fan_in,
        )
    }

    /// What a reducer of `config` needs to make progress, spilling included: [`bytes_for`]'s
    /// buffers, but its table at the size it opens with, every column of its states at its
    /// widest so that it holds any row, and [`FLOOR_MERGE_BLOCKS`] merge blocks. Each growth past it is granted ([`Action::Grow`]), so a host that grants every
    /// one holds at most [`bytes_for`].
    ///
    /// [`bytes_for`]: Reducer::bytes_for
    pub fn floor_bytes(config: &Config) -> Result<usize, ConfigError> {
        let d = dims(config)?;
        bytes(config, &d, floor_held(config)?, 0, FLOOR_MERGE_BLOCKS)
    }

    /// The old buffer a growth or a widening of `config`'s table holds beside its new one, at
    /// its largest: within [`Reducer::bytes_for`], held only while the table moves.
    pub fn growth_bytes(config: &Config) -> Result<usize, ConfigError> {
        growth_bytes(config)
    }

    /// The bytes the rank of `config`'s LIMIT holds, within [`Reducer::bytes_for`] and
    /// [`Reducer::floor_bytes`] alike: `keep` counts to cut resident groups, and `keep` groups
    /// with their records' arena for a final pass over complete ones ([`rank`]). 0 without a
    /// cut.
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
        bytes(&config, &dims, dims.most_held, growth, config.fan_in)?;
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
            spill: Box::default(),
            merge: Box::default(),
            held: Group::new(Some(held_key(&dims)), s)?,
            folded: Group::new(dims.folded_key, s)?,
            record: filled(rw, 0)?,
            state: filled(8 * rw, 0)?,
            widths: filled((config.fan_in + 1) * s.columns().columns(), 0)?,
            shapes: filled(config.fan_in + 1, s.run_shape(&[]))?,
            padded: filled(padded_words(&config), 0)?,
            inputs: filled(config.fan_in, run::Cursor::default())?,
            heap: filled(config.fan_in, spill::Entry::default())?,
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
            released: None,
            // One more than the limit: a pass registers its new run before discarding its inputs.
            runs: vec_with(config.max_runs + 1)?,
            next_run: 0,
            frame_sent: false,
            phase: Phase::Receiving,
            pending: None,
            next_op: 0,
            blocks: FLOOR_MERGE_BLOCKS,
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
        let mut table = self.released.unwrap_or_else(|| self.table_memory());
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
/// table takes any row. A part that would open past half its size opens at its size: it never
/// grows from more than half ([`next_size`]).
fn opening(config: &Config, s: &Schema) -> (usize, usize, usize) {
    let snap = |open: usize, most: usize| match open > most.div_ceil(2) {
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
        share(config.sketch_bytes, s.max_sketch_bytes()),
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

/// The size a part of `have` grows to on its way to `most`: the smallest of `most`, `most/factor`,
/// and so on, each rounded up, past `have`. The size it grows from is at most half of `most`,
/// rounded up, so the old buffer a growth holds beside its new one is bounded ([`growth_bytes`]).
fn next_size(have: usize, most: usize, factor: usize) -> usize {
    let factor = factor.max(2);
    let mut to = most;
    while to.div_ceil(factor) > have {
        to = to.div_ceil(factor);
    }
    to
}

/// Ask the host for the bytes to grow the table's `part`, which ran out, to its [`next_size`],
/// or the largest size short of it that the table and `ws.order` hold in [`most_held`]; spill
/// when that is no larger, and only a spill makes room.
fn ask_to_grow(r: &mut Reducer, part: Part) -> Result<(), Error> {
    let (have, most) = (r.table.capacity(part), most(&r.config, part));
    let to = next_size(have, most, r.config.growth_factor as usize);
    let size = |to| held_at(r, part, to).map_err(|_| Error::Internal("a growth's size"));
    let fits = |to| Ok::<_, Error>(size(to)? <= r.dims.most_held);
    let to = match fits(to)? {
        true => to,
        // The table at `have` fits.
        false => largest(have, to, fits)?,
    };
    if to <= have {
        *r.stats.spill.at_size.of(part) += 1;
        return spill::start_spill(r, Then::Receive);
    }
    let (t, packing) = (&r.table, r.config.schema.packing());
    let temporary = old_buffer(part, have, t.states().largest(), packing)
        .map_err(|_| Error::Internal("a growth's size"))?;
    let extra = size(to)?.saturating_sub(r.held);
    issue(
        r,
        Io::Grow {
            growth: Growth::Table { part, to },
            extra,
            temporary,
        },
    );
    Ok(())
}

/// The bytes the table and `ws.order` hold with the table's `part` at `to`, the rest as it is.
fn held_at(r: &Reducer, part: Part, to: usize) -> Result<usize, ConfigError> {
    let capacity = |p| if p == part { to } else { r.table.capacity(p) };
    let table = (
        capacity(Part::Groups),
        capacity(Part::Keys),
        capacity(Part::Sketches),
    );
    held(&r.config, table, r.table.states().group_bytes())
}

/// Ask the host for the bytes to widen a column of the table's states to hold the row a merge
/// stopped at ([`Consumed::Narrow`]), the old column held beside the new while it is copied;
/// spill when the wider table would hold more than [`most_held`]. An empty table [`refit`]s
/// instead: so a spill, at the most or refused, lets the row apply.
fn ask_to_widen(r: &mut Reducer, w: Widen) -> Result<(), Error> {
    if r.table.is_empty() {
        return refit(r, w);
    }
    let need = widened_held(r, w, r.table.capacity(Part::Groups))?;
    if need > r.dims.most_held {
        r.stats.spill.at_size.widen += 1;
        return spill::start_spill(r, Then::Receive);
    }
    let temporary = r.table.states().column_bytes(w.column);
    issue(
        r,
        Io::Grow {
            growth: Growth::Widen(w),
            extra: need.saturating_sub(r.held),
            temporary,
        },
    );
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
fn refit(r: &mut Reducer, w: Widen) -> Result<(), Error> {
    let have = r.table.capacity(Part::Groups);
    let fits = |groups| Ok::<_, Error>(widened_held(r, w, groups)? <= r.held);
    if fits(have)? {
        return widen(r, w);
    }
    let (least, ..) = opening(&r.config, &r.config.schema);
    let shrunk = match least < have && fits(least)? {
        true => Some(largest(least, have, fits)?),
        false => None,
    };
    r.stats.refits += 1;
    r.charge(Charge::Release);
    match shrunk {
        Some(groups) => {
            let oom = |_| Error::OutOfMemory;
            table::shrink_groups(&mut r.table, groups).map_err(oom)?;
            r.ws.order = Box::default();
            r.ws.order = filled(groups * spill::ORDER_WORDS, 0).map_err(oom)?;
        }
        None => reopen(r)?,
    }
    widen(r, w)
}

/// Release the empty table and open it again at its opening size.
fn reopen(r: &mut Reducer) -> Result<(), Error> {
    let oom = |_| Error::OutOfMemory;
    table::release(&mut r.table).map_err(oom)?;
    let (groups, keys, sketches) = opening(&r.config, &r.config.schema);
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
/// grow one at a time, each from at most half its part's size, rounded up ([`next_size`]), so
/// a growth's is the largest buffer of a part that grows, at that size, `ws.order` included;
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
        let from = most(config, part).div_ceil(2);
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
/// its table and `ws.order` ([`held`]), `growth` bytes of a growing part's old buffer and
/// `merge_blocks`: the total of every buffer at its largest, each counted where it is
/// allocated.
fn bytes(
    config: &Config,
    d: &Dims,
    held: usize,
    growth: usize,
    merge_blocks: usize,
) -> Result<usize, ConfigError> {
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
        // The merge blocks and the spill block.
        (add(merge_blocks, 1)?, config.io_bytes),
        (add(config.max_runs, 1)?, size_of::<Run>()),
        (
            config.fan_in,
            size_of::<run::Cursor>() + size_of::<spill::Entry>(),
        ),
        // Each run's widths and shape, the merge's inputs' and the one written.
        (
            add(config.fan_in, 1)?,
            s.columns().columns() + size_of::<run::Shape>(),
        ),
        (d.rank.map_or(0, |rank| rank.keep), size_of::<u64>()),
        (d.rank.map_or(0, |rank| rank.keep), size_of::<rank::Kept>()),
        (1, d.rank.map_or(0, |rank| rank.arena)),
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

/// Bytes [`Group::new`] allocates.
/// The held group's key bytes: a stored key, or a rank's kept folded one.
fn held_key(d: &Dims) -> usize {
    d.max_key.max(d.folded_key.unwrap_or(0))
}

fn group_bytes(key: Option<usize>, schema: &Schema) -> Result<usize, ConfigError> {
    let (key, words, sketches) = group_sizes(key, schema);
    add(add(key, mul(words, 8)?)?, mul(sketches, 2)?)
}

/// The config's checks and the sizes derived from it.
fn dims(config: &Config) -> Result<Dims, ConfigError> {
    let invalid = ConfigError::Invalid;
    if config.fan_in < 2 {
        return Err(invalid(Invalid::FanIn));
    }
    if config.max_runs < 2 {
        return Err(invalid(Invalid::MaxRuns));
    }
    // No `groups` is refused as `Groups`, by the table's own check.
    if config.groups > 0 && !(1..=config.groups).contains(&config.start_groups) {
        return Err(invalid(Invalid::StartGroups));
    }
    let (s, out) = (&config.schema, config.schema.output());
    let (row_words, max_key, fixed_key) = (s.row_words(), s.max_stored_key_bytes(), s.key_fixed());
    if config.key_bytes < s.max_key_bytes() {
        return Err(invalid(Invalid::KeyBytes));
    }
    if config.io_bytes < Config::min_io_bytes(s) {
        return Err(invalid(Invalid::IoBytes));
    }
    if config.sketch_bytes < s.max_sketch_bytes() {
        return Err(invalid(Invalid::SketchBytes));
    }
    let limit = &config.limit;
    if let Some(rank) = limit.rank {
        if !out.grouped() || out.aggs().get(rank) != Some(&agg::Agg::Count) {
            return Err(invalid(Invalid::Rank));
        }
    }
    if limit.ties.iter().any(|&part| part >= out.key_parts()) {
        return Err(invalid(Invalid::Ties));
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
    let slice_words = mul(in_rows, row_words)?.max(mul(out_rows, written.row_words())?);
    // A frame's string values are within its payload.
    let strings = if s.string_parts() > 0 { MAX_PAYLOAD } else { 0 };
    // Counts past `u32` saturate.
    let label = frame::Label {
        limit: limit
            .fetch
            .map_or(u32::MAX, |n| u32::try_from(n).unwrap_or(u32::MAX)),
        offset: u32::try_from(limit.skip).unwrap_or(u32::MAX),
        ranked: limit.rank.is_some(),
    };
    // A cut only under a limit below `u32::MAX`, to the label's `offset + limit`
    // groups, and not at all when that is 0.
    let rank = match limit.rank {
        Some(agg) if label.limit != u32::MAX => {
            let keep = u64::from(label.offset) + u64::from(label.limit);
            let keep = usize::try_from(keep).map_err(|_| ConfigError::TooLarge)?;
            let word = agg::row_words(&s.aggs()[..agg]);
            let arena = rank::arena_bytes(out, row_words, s.max_sketch_bytes(), keep)
                .ok_or(ConfigError::TooLarge)?;
            (keep > 0).then_some(Rank { word, keep, arena })
        }
        _ => None,
    };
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
    })
}

/// Whether `emit` pads `out` ([`Config::emit`]): groups of the same key parts, and each of
/// `out`'s aggregates among its own.
fn pads(out: &Schema, emit: &Schema) -> bool {
    let keys = |s: &Schema| (s.key_parts(), s.float_keys(), s.string_keys());
    !emit.pairs()
        && keys(emit) == keys(out)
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
            match (growth, r.phase) {
                (Growth::Table { part, .. }, _) => {
                    *r.stats.spill.refused.of(part) += 1;
                    spill::start_spill(r, Then::Receive)?;
                }
                (Growth::Widen(_), _) => {
                    r.stats.spill.refused.widen += 1;
                    spill::start_spill(r, Then::Receive)?;
                }
                (Growth::Blocks(_), Phase::Opening { then }) => {
                    r.stats.spill.blocks_refused += 1;
                    match then {
                        // Kept beside the blocks held, the resident groups would cost a pass
                        // for every few runs. Spilled, their table's bytes hold the blocks
                        // instead. At the run limit, a pass with the blocks held makes room.
                        Then::Finish if !r.table.is_empty() && r.runs.len() < r.config.max_runs => {
                            spill::start_spill(r, then)?
                        }
                        _ => spill::open_pass(r, then)?,
                    }
                }
                (Growth::Blocks(_), _) => {
                    return Err(Error::Internal("merge blocks out of a pass"))
                }
            }
        }
    }
    Ok(())
}

/// Record a completed operation. The phase cannot change while an operation is pending, so
/// each operation completes in the phase that issued it. A completed seal commits its run.
fn complete(r: &mut Reducer, io: Io) -> Result<(), Error> {
    match (&mut r.phase, io) {
        (Phase::Spilling { run, written, .. }, Io::Write { len, groups, .. }) => {
            *written += groups;
            run.bytes += len as u64;
        }
        (
            Phase::Merging(Merge {
                sink: Sink::Run { run, fill, .. },
                buffered,
                ..
            }),
            Io::Write { len, .. },
        ) => {
            // A pass's write takes its whole block.
            run.bytes += len as u64;
            (*fill, *buffered) = (fill.after(), 0);
        }
        (
            Phase::Merging(m),
            Io::Read {
                cursor, keep, len, ..
            },
        ) => {
            let mut m = *m;
            r.ws.inputs[cursor] = run::after_read(r.ws.inputs[cursor], keep, len);
            spill::push_input(r, &mut m, cursor)?;
            r.phase = Phase::Merging(m);
        }
        (Phase::Merging(m), Io::Output { .. }) => {
            m.buffered = 0;
            r.ws.sink.clear();
            r.frame_sent = true;
        }
        (&mut Phase::Sealing { run, after }, Io::Seal { .. }) => spill::sealed(r, run, after)?,
        (Phase::Discarding { left, .. }, Io::Discard { .. }) => {
            r.runs.remove(0);
            *left -= 1;
        }
        (Phase::Receiving, Io::Grow { growth, extra, .. }) => {
            r.held += extra;
            match growth {
                Growth::Table { part, to } => grow(r, part, to)?,
                Growth::Widen(w) => widen(r, w)?,
                Growth::Blocks(_) => return Err(Error::Internal("merge blocks while receiving")),
            }
        }
        (
            &mut Phase::Opening { then },
            Io::Grow {
                growth: Growth::Blocks(blocks),
                ..
            },
        ) => {
            r.blocks = blocks;
            spill::open_pass(r, then)?;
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
            // Entered only with its grant pending, and left when the grant is answered.
            Phase::Opening { .. } => return Err(Error::Internal("a pass waits for no grant")),
            Phase::Spilling { run, written, then } => {
                r.charge(Charge::Other);
                spill::spill(r, run, written, then)?;
            }
            Phase::Merging(m) => {
                r.charge(Charge::Finalize);
                spill::merge(r, m)?;
            }
            Phase::Sealing { run, .. } => {
                r.charge(Charge::Other);
                issue(r, Io::Seal { run: run.id });
            }
            Phase::Discarding { left, then } => {
                r.charge(Charge::Other);
                spill::discard(r, left, then)?;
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
                    cursor,
                    keep,
                    len,
                },
            )),
        ) => Action::Read {
            op,
            run,
            offset,
            buf: &mut r.ws.merge[cursor * r.config.io_bytes + keep..][..len],
        },
        (_, Some((op, Io::Seal { run }))) => Action::Seal { op, run },
        (_, Some((op, Io::Discard { run }))) => Action::Discard { op, run },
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
    let applied = match consumed {
        Consumed::All => to - from,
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
    r.frame = Some(PendingFrame {
        next: f.next + applied,
        ..f
    });
    // An empty table takes any row, so a spill lets the frame advance.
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

/// Every stream has ended: output the resident groups, or merge every run and them into the
/// output.
fn finish(r: &mut Reducer) -> Result<(), Error> {
    r.charge(Charge::Other);
    let schema = &r.config.schema;
    if !schema.grouped() && r.table.is_empty() {
        // An ungrouped aggregate over no rows is still one row: counts 0, the rest NULL. As a
        // pair, its value is NULL, which a COUNT(DISTINCT) does not count.
        let ws = &mut r.ws;
        let len = schema::null_key(schema, &mut ws.keys);
        let zeros = &mut ws.rows[..r.dims.row_words];
        zeros.fill(0);
        let one = Batch {
            key_offsets: &[0, len as u32],
            keys: &ws.keys,
            hashes: &[key::hash(&ws.keys[..len])],
            rows: zeros,
            sketches: &[],
        };
        // Empty states fit any widths.
        upsert(&mut r.table, one, &mut ws.ids).map_err(Error::Aggregate)?;
    }
    if r.runs.is_empty() {
        spill::output_table(r);
    } else {
        spill::start_pass(r, Then::Finish)?;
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
        groups: Batch {
            key_offsets: &ws.key_offsets[..=n],
            keys: &ws.keys,
            hashes: &ws.hashes[..n],
            rows: &ws.rows[..n * written.row_words()],
            sketches: ws.sink.bytes(),
        },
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
                            growth_factor: 2,
                            key_bytes: key * arena,
                            sketch_bytes: sketch * arena,
                            io_bytes: Config::min_io_bytes(&schema),
                            fan_in: 2,
                            max_runs: 2,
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
                                have = next_size(have, most, 2);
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
}
