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
//! past it. A rebuild may grow it past that size, into what the blocks kept in memory leave of
//! [`Config::block_memory`], rather than split a partition. A host that grants every growth
//! sees the spills of a reducer opened at full size. The
//! spill block and the list of partitions are allocated at the first spill, and the read buffer
//! at the first rebuild.
//! `bytes_for` counts the old buffer a growing part holds beside its new one.
//!
//! [`MAX_FRAME`]: stream::MAX_FRAME
// Denied, not forbidden, for one exception: the prefetch hint `table::index::prefetch`.
#![deny(unsafe_code)]

pub mod agg;
pub mod arena;
mod budget;
mod bypass;
mod bytes;
mod checked;
mod columns;
pub mod combine;
mod config;
mod fold;
pub mod frame;
mod grow;
mod heap;
mod key;
mod machine;
pub mod pack;
mod rank;
mod raw;
mod run;
pub mod schema;
pub mod sketch;
mod spill;
mod stats;
pub mod stream;
pub mod table;
#[cfg(test)]
mod testutil;
pub mod text;

use core::ops::Range;

use agg::AggError;
use arena::Arena;
use budget::{bytes, dims, floor_held, growth_bytes, held_key, written_at};
use checked::{add, filled, lengthen, mul, regrow, vec_with};
use columns::Widen;
pub use columns::Widths;
pub use combine::CombineStats;
pub use config::{Config, ConfigError, CountBound, Cut, Emit, Invalid, Limit};
use frame::DecodeError;
use grow::opening;
pub use key::{fingerprint, Fold, Layout};
pub use machine::{input_carried, input_lend, input_reclaim, step};
use schema::Schema;
pub use schema::{canonical_key_hash, key_hash};
pub use spill::{SpillStats, Volume};
pub use stats::ReduceStats;
use stream::{Frame, FrameKind, StreamError, StreamState, HEADER_BYTES};
use table::{GroupTable, Part, TableRows};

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
    groups: TableRows<'a, Range<u32>>,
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

/// [`Error::OutOfMemory`] for an allocation `step` was refused, whatever refused it.
fn oom<E>(_: E) -> Error {
    Error::OutOfMemory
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
    ///
    /// [`give_back`]: grow::give_back
    held: usize,
    /// Spilled blocks kept in memory.
    blocks: spill::Blocks,
    /// How the receiving table's filling takes rows: by key, or appended once fillings combine
    /// almost nothing ([`bypass`]).
    intake: bypass::Intake,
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
    /// Each of the output's aggregates' first word in a row of [`Config::written`].
    written_at: Box<[usize]>,
    stats: ReduceStats,
    clock: Tick,
    step_at: Tick,
    bucket: Charge,
}

/// Sizes derived once from the config.
#[derive(Clone, Copy)]
struct Dims {
    row_words: usize,
    /// The most bytes the table and `ws.order` hold (`budget::most_held`).
    most_held: usize,
    /// The longest key.
    max_key: usize,
    /// Most rows per decoded slice: what a States frame of the schema holds.
    frame_rows: usize,
    /// An output frame's payload bytes at most.
    payload: usize,
    /// What every output partial's header says about the LIMIT.
    label: frame::Label,
    /// For pairs, the longest key of a group they fold into.
    folded_key: Option<usize>,
    /// Bytes of the held states of a slice of pairs as they fold: none for rows that are not
    /// pairs, or hold none.
    sink_sketches: usize,
    /// The cut to the top groups, when the query ranks them.
    rank: Option<Rank>,
    /// The groups a cut to any outputs at most.
    any: Option<usize>,
}

/// Output only the `keep` first groups in rank order, the count being word `word` of a row.
#[derive(Clone, Copy)]
struct Rank {
    /// The row word of the count that ranks groups, highest first; none for a cut to the
    /// least, whose groups all tie.
    word: Option<usize>,
    keep: usize,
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
    /// Folding the table's pairs into their groups, in place, once the table holds what the
    /// fold adds up to ([`spill::fold`]).
    Folding,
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
    /// The table's next `groups` groups as one Partial frame, `bytes` long: none, of a reducer
    /// that sent no group (`machine::close`).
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

/// A group held out of the table: its key and the key's hash, its row, and its sketches. When
/// a merge finds `sketches` full, the group's sketches move to `spare`, which then holds only
/// them, and the two swap: each holds a row's longest sketches twice, the group's and the most
/// a merge adds, so the merge then fits.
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
    /// where they lie; in a fold, a slice of pairs' contributions, their sketches in `sink`
    /// ([`table::fold_pairs`]). At most `frame_rows` rows, laid out as a [`Batch`].
    ///
    /// [`Batch`]: table::Batch
    key_offsets: Box<[u32]>,
    hashes: Box<[u64]>,
    rows: Box<[u64]>,
    /// The groups of a decoded slice's rows ([`upsert`]).
    ///
    /// [`upsert`]: table::upsert
    ids: Box<[u32]>,
    sink: Arena,
    /// Resident group ids, [`spill::ORDER_WORDS`] words a group: by partition while spilling,
    /// and each pair's group, then each group's sizes, while pairs fold
    /// ([`table::group_pairs`]).
    order: Box<[u32]>,
    /// Where each partition's groups start in `order` while spilling, its segment in the run
    /// being written, and the group its pairs share.
    bounds: [usize; spill::FAN + 1],
    starts: [u64; spill::FAN],
    shared: [spill::Shared; spill::FAN],
    /// One spill write: a block, after its segment's header for a segment's first. Empty until
    /// the first spill.
    spill: Box<[u8]>,
    /// A block's LZ4 encoding as it is written ([`run::zip_bytes`]), and an LZ4 block read,
    /// decoded: a longest block. Empty until the first spill.
    encoded: Box<[u8]>,
    decoded: Box<[u8]>,
    /// The read buffer, holding a segment's header and a longest block. Empty until the first
    /// rebuild.
    read: Box<[u8]>,
    /// The one group of a table whose sketches are packed again ([`spill::no_room`]), and the
    /// buffer a rank cuts keys in.
    held: Group,
    /// The group the partitions of one group's pairs fold into, one after another
    /// ([`spill::Fold::Continues`]). Empty unless rows are pairs.
    folded: Group,
    /// A group's row: a resident one's to output or spill.
    record: Box<[u64]>,
    /// A run header's column description.
    state: Box<[u8]>,
    /// The widths of the segment being read, then of the run being written: one byte a column
    /// ([`columns::Columns::gather`]).
    widths: Box<[u8]>,
    /// A row of [`Config::written`]: one an output frame is measured by, or is read from.
    written: Box<[u64]>,
    /// The highest counts of the resident groups a rank cuts: [`Rank::keep`] of them, or none.
    top: Box<[u64]>,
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
    ///
    /// [`MAX_FRAME`]: stream::MAX_FRAME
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
    /// [`Reducer::floor_bytes`]: its spill block, its read buffer, its LZ4 buffers and the
    /// encoder's table, and the list of the partitions its spills write, at its most.
    pub fn spill_bytes(config: &Config) -> Result<usize, ConfigError> {
        let partitions = spill::most_partitions(&config.schema);
        let room = spill::room(config);
        let lz4 = add(add(run::zip_bytes(room), room)?, run::LZ4_TABLE)?;
        add(
            add(mul(2, config.io_bytes)?, lz4)?,
            mul(partitions, size_of::<spill::Partition>())?,
        )
    }

    /// The old buffer a growth or a widening of `config`'s table holds beside its new one, at
    /// its largest: within [`Reducer::bytes_for`], held only while the table moves.
    pub fn growth_bytes(config: &Config) -> Result<usize, ConfigError> {
        growth_bytes(config)
    }

    /// The bytes the rank of `config`'s LIMIT holds, within [`Reducer::bytes_for`] and
    /// [`Reducer::floor_bytes`] alike: `keep` counts to cut the table's groups ([`rank`]). 0
    /// without a cut.
    pub fn rank_bytes(config: &Config) -> Result<usize, ConfigError> {
        match dims(config)?.rank {
            Some(cut) => mul(cut.keep, size_of::<u64>()),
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
        let states = (s.columns(), Widths::Narrowest);
        let opening = opening(&config, s);
        let table = GroupTable::new(opening, states, s.packing())?;
        let ws = Workspace {
            key_offsets: filled(dims.frame_rows + 1, 0)?,
            hashes: filled(dims.frame_rows, 0)?,
            rows: filled(mul(dims.frame_rows, rw)?, 0)?,
            ids: filled(dims.frame_rows, 0)?,
            sink: Arena::new(dims.sink_sketches)?,
            order: filled(mul(opening.groups, spill::ORDER_WORDS)?, 0)?,
            bounds: [0; spill::FAN + 1],
            starts: [0; spill::FAN],
            shared: [spill::Shared::Empty; spill::FAN],
            spill: Box::default(),
            encoded: Box::default(),
            decoded: Box::default(),
            read: Box::default(),
            held: Group::new(Some(held_key(&dims)), s)?,
            folded: Group::new(dims.folded_key, s)?,
            record: filled(rw, 0)?,
            state: filled(8 * rw, 0)?,
            widths: filled(2 * s.columns().columns(), 0)?,
            written: filled(config.written().row_words(), 0)?,
            top: filled(dims.rank.map_or(0, |rank| rank.keep), 0)?,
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
            written_at: written_at(&config)?,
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

#[cfg(test)]
mod tests;
