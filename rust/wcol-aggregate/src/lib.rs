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
//! - `input`: the streams, lent. A stream's read cursor is its only progress; a frame
//!   stays in its stream, and a lent buffer holding it stays lent, until every row of it has
//!   been applied.
//! - `source`: whose rows the table takes. The streams': the one frame being applied, and
//!   `next`, the first row of it not yet applied. Nothing else tracks input progress. The frame
//!   is checked whole when it is taken, then copied a slice of rows at a time into
//!   `ws.key_offsets`/`ws.rows`, whose keys and sketches stay in the frame; which slice is held
//!   there is a cache, re-derivable from the frame.
//! - `resident`: the table of groups, and the bytes it may take. `spills`: the groups spilled
//!   and not yet output, by partition, each its newest segment, whose header links the one
//!   before ([`spill`]).
//! - `phase`: what the reducer is doing, and the one operation it waits for, with all that only
//!   that phase knows. `carry`: what the output of one partition leaves for the next's.
//! - `setup`: what is fixed at open. `ws`: buffers a step fills before it reads them, but for
//!   what a pending operation reads or writes, and the decoded slice. `meter`: what is counted
//!   and timed.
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
// Until the workspace's lint table asks for these of every crate.
#![warn(
    clippy::unwrap_used,
    clippy::allow_attributes,
    clippy::allow_attributes_without_reason
)]

pub mod agg;
pub mod arena;
mod budget;
mod bypass;
mod bytes;
mod charge;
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
pub(crate) use charge::Charge;
use charge::Meter;
use checked::{filled, lengthen, mul, regrow, vec_with};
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
use stream::{Frame, FrameKind, StreamError, StreamState};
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

/// Everything a reducer holds between steps, a field for each owner.
pub struct Reducer {
    setup: Setup,
    input: Input,
    source: Source,
    resident: Resident,
    spills: spill::Spills,
    /// The host has taken an output frame, so later ones carry no `passed_rows`.
    frame_sent: bool,
    carry: Carry,
    /// The group the partitions of one group's pairs fold into, one after another
    /// ([`Carry::Group`]). Empty unless rows are pairs.
    folded: Group,
    /// Assigned by [`machine::advance`] alone, but for the error a step fails with.
    phase: Phase,
    /// The operation the phase waits for, or the next one's, which no host has seen.
    op: Op,
    ws: Workspace,
    meter: Meter,
}

/// What is fixed once a reducer opens.
struct Setup {
    config: Config,
    dims: Dims,
    /// Each of the output's aggregates' first word in a row of [`Config::written`].
    written_at: Box<[usize]>,
}

/// The input streams, which the host lends buffers to whatever the reducer is doing.
struct Input {
    streams: Box<[StreamState]>,
    /// The stream whose frames are looked for first, so every stream gets a turn.
    next: usize,
    /// Filter-passed rows of every fully applied frame. Sent in the first output frame.
    passed_rows: u64,
}

/// The resident groups, and the bytes they may take.
struct Resident {
    table: GroupTable,
    /// Resident group ids, [`spill::ORDER_WORDS`] words a group the table has room for: by
    /// partition while spilling, and each pair's group, then each group's sizes, while pairs
    /// fold ([`table::group_pairs`]).
    order: Box<[u32]>,
    /// Bytes the table and `order` may hold: the floor's, the table at its opening size with
    /// every column at its widest, and the extra bytes of every growth, granted by the host or,
    /// in a rebuild, moved from the blocks' grant; less what the first spill gave the blocks
    /// ([`give_back`]).
    ///
    /// [`give_back`]: grow::give_back
    held: usize,
}

/// Sizes derived once from the config.
#[derive(Clone, Copy)]
struct Dims {
    row_words: usize,
    /// The most bytes the table and its order hold (`budget::most_held`).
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

/// Whose rows the table takes: a reducer first takes its streams', then, once they spilled, each
/// partition's in turn.
enum Source {
    Streams(Receiving),
    Partition(spill::Rebuild),
}

/// Where taking the streams' rows is.
struct Receiving {
    frame: Option<PendingFrame>,
    /// How the table's filling takes rows: by key, or appended once fillings combine almost
    /// nothing ([`bypass`]).
    intake: bypass::Intake,
}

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

/// What the output of one partition's groups leaves for the next's.
#[derive(Clone, Copy)]
enum Carry {
    Nothing,
    /// The groups a cut to any may still output ([`Cut::Any`]).
    Owed(usize),
    /// Of pairs, the group a partition folded into [`Reducer::folded`] and the next goes on
    /// folding into, its key this many bytes ([`spill::Fold::Continues`]).
    Group(usize),
}

/// What the reducer is doing, with all that only that phase knows: `io` is what it waits for the
/// host to do, operation [`Reducer::op`], if it waits. From `Filling` it goes on to `Spilling`
/// and back while the table runs out of room; once its source has no more rows, to `Folding`
/// for pairs and to `Sending`, or, when the source spilled, to one more `Spilling`; and from
/// there to `Filling` from the next partition, until none is left: `Closing`, then `Finished`.
enum Phase {
    /// Taking rows from the source into the table. The source's spills write `target`, once the
    /// first of them created it.
    Filling {
        target: Option<spill::Target>,
        io: Option<FillIo>,
    },
    Spilling {
        spill: Spill,
        io: Option<SpillIo>,
    },
    /// Folding the table's pairs into their groups, in place, once the table holds what the
    /// fold adds up to ([`spill::fold`]), which it may wait to grow for.
    Folding(Option<Growth>),
    /// Sending the table's groups from group `next`, in id order, a frame at a time read where
    /// they lie.
    Sending {
        next: usize,
        io: Option<Sent>,
    },
    /// Sending the End frame (after an empty partial if no frame has been sent).
    Closing(Option<CloseIo>),
    Finished,
    Failed(Error),
}

#[derive(Clone, Copy)]
enum FillIo {
    /// Into the read buffer.
    Read(spill::Read),
    Grow(Growth),
}

#[derive(Clone, Copy)]
enum SpillIo {
    /// `len` bytes of spill buffer holding the next `groups` groups.
    Write {
        len: usize,
        groups: usize,
    },
    Seal,
    /// Room to keep blocks in memory: `extra` more bytes.
    KeepBlocks {
        extra: usize,
    },
}

/// The table's next `groups` groups as one Partial frame, `bytes` long.
#[derive(Clone, Copy)]
struct Sent {
    groups: usize,
    bytes: usize,
}

#[derive(Clone, Copy)]
enum CloseIo {
    /// A Partial frame of no groups, `bytes` long, of a reducer that sent none.
    Empty {
        bytes: usize,
    },
    End,
}

/// A growth of the table, keeping `extra` more bytes from the host and `from_blocks` of the
/// bytes it granted for blocks and they no longer hold, and holding `temporary` while it grows.
#[derive(Clone, Copy)]
struct Growth {
    of: Grown,
    extra: usize,
    from_blocks: usize,
    temporary: usize,
}

#[derive(Clone, Copy)]
enum Grown {
    /// The table's `part`, to `to`.
    Table { part: Part, to: usize },
    /// A column of the table's states, to hold what a row needs.
    Widen(Widen),
}

/// What the table runs out of room for, and goes on with once it has some.
#[derive(Clone, Copy)]
enum Work {
    /// [`Phase::Filling`]'s next row.
    Fill { target: Option<spill::Target> },
    /// [`Phase::Folding`]'s groups.
    Fold,
}

impl Work {
    /// The phase that goes on with it, once `growth` is granted, if it waits for one.
    fn phase(self, growth: Option<Growth>) -> Phase {
        match self {
            Work::Fill { target } => Phase::Filling {
                target,
                io: growth.map(FillIo::Grow),
            },
            Work::Fold => Phase::Folding(growth),
        }
    }
}

/// A spill of the resident groups, by partition in their order, as `run`; `written` of them are
/// committed. Once the run is sealed the groups are released, the column the spill was for, if
/// any, widens in the emptied table, and the reducer goes on as `then`.
#[derive(Clone, Copy)]
struct Spill {
    run: Run,
    written: usize,
    target: spill::Target,
    then: Then,
    widen: Option<Widen>,
}

/// A spill run and the bytes written to it.
#[derive(Clone, Copy)]
struct Run {
    id: u64,
    bytes: u64,
    /// The run's leading bytes, kept in memory: the host holds the rest, from its offset 0.
    memory: u64,
    /// The host refused bytes to keep a block of it: the rest of it goes to the host.
    refused: bool,
}

/// What a reducer does once a spill is done.
#[derive(Clone, Copy)]
enum Then {
    /// Take more of the source's rows.
    Fill,
    /// Rebuild the next partition: the spill took the last of the source's groups.
    Finish,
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
        let resident = Resident {
            table: GroupTable::new(opening, states, s.packing())?,
            order: filled(mul(opening.groups, spill::ORDER_WORDS)?, 0)?,
            held: floor_held(&config)?,
        };
        let ws = Workspace {
            key_offsets: filled(dims.frame_rows + 1, 0)?,
            hashes: filled(dims.frame_rows, 0)?,
            rows: filled(mul(dims.frame_rows, rw)?, 0)?,
            ids: filled(dims.frame_rows, 0)?,
            sink: Arena::new(dims.sink_sketches)?,
            spill: Box::default(),
            encoded: Box::default(),
            decoded: Box::default(),
            read: Box::default(),
            held: Group::new(Some(held_key(&dims)), s)?,
            record: filled(rw, 0)?,
            state: filled(8 * rw, 0)?,
            widths: filled(2 * s.columns().columns(), 0)?,
            written: filled(config.written().row_words(), 0)?,
            top: filled(dims.rank.map_or(0, |rank| rank.keep), 0)?,
        };
        Ok(Self {
            input: Input {
                streams: streams.into_boxed_slice(),
                next: 0,
                passed_rows: 0,
            },
            source: Source::Streams(Receiving {
                frame: None,
                intake: bypass::Intake::FIRST,
            }),
            resident,
            spills: spill::Spills::default(),
            frame_sent: false,
            carry: dims.any.map_or(Carry::Nothing, Carry::Owed),
            folded: Group::new(dims.folded_key, s)?,
            phase: Phase::Filling {
                target: None,
                io: None,
            },
            op: Op(1),
            ws,
            meter: Meter::new(),
            setup: Setup {
                dims,
                written_at: written_at(&config)?,
                config,
            },
        })
    }

    pub fn stats(&self) -> ReduceStats {
        let mut table = self.table_memory();
        table.order = table::Bytes {
            allocated: 4 * self.resident.order.len() as u64,
            live: 4 * spill::ORDER_WORDS as u64 * table.groups,
        };
        ReduceStats {
            table,
            ..self.meter.stats
        }
    }

    fn table_memory(&self) -> table::TableMemory {
        table::memory(&self.resident.table, self.setup.config.schema.key_fixed())
    }

    /// The bytes of the pending [`Action::Write`], where they lie in the spill block, or none:
    /// a host that writes them out from there reads them while the write waits.
    pub fn pending_write(&self) -> &[u8] {
        match self.phase {
            Phase::Spilling {
                io: Some(SpillIo::Write { len, .. }),
                ..
            } => &self.ws.spill[..len],
            _ => &[],
        }
    }
}

#[cfg(test)]
mod tests;
