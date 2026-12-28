//! WCOL's reducer: merges the partial aggregates arriving on many input streams into one
//! partial, spilling partitions of its groups whenever its resident groups run out.
//!
//! Sans-I/O. The host calls [`step`] with an [`Event`] and performs the [`Action`] it returns:
//! it lends input buffers with [`input_lend`], writes and reads spill runs, and sends output
//! frames.
//! Each operation carries an [`Op`]; the completion naming it resumes the reducer, and a stale
//! or duplicate completion is ignored.
//!
//! `state.rs` holds the state, whose one owner is [`Reducer`].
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
#![warn(clippy::unwrap_used)]

pub mod agg;
pub mod arena;
mod budget;
mod bypass;
mod bytes;
#[cfg(debug_assertions)]
mod check;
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
mod partitions;
mod rank;
mod raw;
mod receive;
mod run;
pub mod schema;
pub mod sketch;
mod spill;
mod state;
mod stats;
pub mod stream;
pub mod table;
#[cfg(test)]
mod testutil;
pub mod text;

#[cfg(feature = "test-support")]
use core::num::NonZeroUsize;
use core::ops::Range;

use agg::AggError;
use arena::Arena;
use budget::{bytes, dims, floor_held, growth_bytes, held_key, written_at};
use checked::{filled, lengthen, mul, regrow, vec_with};
pub use columns::Widths;
pub use combine::CombineStats;
pub use config::{Config, ConfigError, CountBound, Cut, Emit, Invalid, Limit};
use frame::DecodeError;
use grow::{opening, ORDER_BYTES};
pub use key::{fingerprint, Fold, Layout};
pub use machine::step;
pub use receive::{input_carried, input_lend, input_reclaim};
#[cfg(feature = "test-support")]
pub use schema::canonical_key_hash;
pub use schema::key_hash;
use schema::Schema;
use spill::Decoded;
pub use spill::{SpillStats, Volume};
pub use state::Reducer;
use state::{
    Common, Dims, FoldScratch, Folded, Group, Input, OutputScratch, Phase, RebuildWait,
    ReceiveWait, Resident, Scratch, Setup, SpillScratch, SpillWait, TakeScratch,
};
pub use stats::ReduceStats;
use stream::{FrameKind, StreamError, StreamState};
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
    /// The host answered an operation it had not been given: a fault of the host's.
    NotAsked(Op),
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

impl Reducer {
    pub fn new(config: Config) -> Result<Self, ConfigError> {
        let dims = dims(&config)?;
        Self::of_dims(config, dims)
    }

    /// [`Reducer::new`], decoding at most `rows` rows at a time, so that a test's small frames and
    /// blocks take several slices each, as large ones do.
    #[cfg(feature = "test-support")]
    pub fn with_slices(config: Config, rows: NonZeroUsize) -> Result<Self, ConfigError> {
        let mut dims = dims(&config)?;
        dims.frame_rows = dims.frame_rows.min(rows.get());
        Self::of_dims(config, dims)
    }

    /// A reducer of `config`, whose sizes are `dims`.
    fn of_dims(config: Config, dims: Dims) -> Result<Self, ConfigError> {
        // Every size below is part of this checked total, so none overflows.
        let growth = growth_bytes(&config)?;
        bytes(&config, &dims, dims.most_held, growth)?;
        let (s, rw) = (&config.schema, dims.row_words);
        let mut streams = vec_with(config.inputs)?;
        for _ in 0..config.inputs {
            streams.push(StreamState::default());
        }
        let states = (s.columns(), Widths::Narrowest);
        let opening = opening(&config, s);
        let resident = Resident {
            table: GroupTable::new(opening, states, s.packing())?,
            order: filled(mul(opening.groups, spill::ORDER_WORDS)?, 0)?,
            held: floor_held(&config)?,
        };
        let scratch = Scratch {
            take: TakeScratch {
                ids: filled(dims.frame_rows, 0)?,
                held: Group::new(Some(held_key(&dims)), s)?,
            },
            fold: FoldScratch {
                row: filled(dims.fold_words, 0)?,
                sink: Arena::new(dims.sink_sketches)?,
            },
            output: OutputScratch {
                row: filled(config.written().row_words(), 0)?,
                top: filled(dims.rank.map_or(0, |rank| rank.keep), 0)?,
            },
            spill: SpillScratch {
                row: filled(rw, 0)?,
                state: filled(8 * rw, 0)?,
                zipped: Box::default(),
            },
        };
        let common = Common {
            input: Input {
                streams: streams.into_boxed_slice(),
                next: 0,
                passed_rows: Some(0),
            },
            resident,
            spills: spill::Spills::new(s)?,
            owed: dims.any,
            folded: Folded {
                group: Group::new(dims.folded_key, s)?,
                key_len: None,
            },
            decoded: Decoded::new(&dims)?,
            scratch,
            stats: ReduceStats::default(),
            setup: Setup {
                dims,
                written_at: written_at(&config)?,
                config,
            },
        };
        Ok(Self {
            common,
            phase: Phase::Receiving {
                intake: bypass::Intake::FIRST,
                wait: ReceiveWait::Input,
            },
            op: Op(1),
        })
    }

    pub fn stats(&self) -> ReduceStats {
        let mut table = self.table_memory();
        table.order = table::Bytes {
            allocated: (self.common.resident.table.capacity(Part::Groups) * ORDER_BYTES) as u64,
            live: 4 * spill::ORDER_WORDS as u64 * table.groups,
        };
        ReduceStats {
            table,
            ..self.common.stats
        }
    }

    fn table_memory(&self) -> table::TableMemory {
        table::memory(
            &self.common.resident.table,
            self.common.setup.config.schema.key_fixed(),
        )
    }

    /// The bytes of the pending [`Action::Write`], where they lie in the spill block, or none:
    /// a host that writes them out from there reads them while the write waits.
    pub fn pending_write(&self) -> &[u8] {
        match self.phase {
            Phase::Spilling {
                wait: SpillWait::Write { len, .. },
                ..
            } => &self.common.spills.writing.bytes[..len],
            _ => &[],
        }
    }

    /// Move out the block that holds the pending [`Action::Write`]'s bytes, or takes the pending
    /// [`Action::Read`]'s, and where in it they lie: `None` with neither pending, or with the block
    /// out already. For a host whose I/O runs on another thread, which then owns what it writes
    /// from or reads into. The block comes back ([`Self::give_back_block`]) before the reducer is
    /// stepped again.
    pub fn lend_block(&mut self) -> Option<(Box<[u8]>, Range<usize>)> {
        let (block, at) = self.io_block()?;
        (at.end <= block.len()).then(|| (core::mem::take(block), at))
    }

    /// Put back the block [`Self::lend_block`] moved out.
    pub fn give_back_block(&mut self, lent: Box<[u8]>) -> Result<(), Error> {
        match self.io_block() {
            Some((block, _)) if block.is_empty() => {
                *block = lent;
                Ok(())
            }
            _ => Err(Error::Internal("a block given back that was not lent")),
        }
    }

    /// The block of the pending write or read, and where in it its bytes lie.
    fn io_block(&mut self) -> Option<(&mut Box<[u8]>, Range<usize>)> {
        let spills = &mut self.common.spills;
        match &self.phase {
            Phase::Spilling {
                wait: SpillWait::Write { len, .. },
                ..
            } => Some((&mut spills.writing.bytes, 0..*len)),
            Phase::Rebuilding {
                wait: RebuildWait::Read(read),
                ..
            } => Some((&mut spills.reading.bytes, read.keep..read.keep + read.len)),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests;
