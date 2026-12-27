//! What a reducer holds, between steps and for one.
//!
//! Every piece of state has one owner, [`Reducer`]:
//! - `input`: the streams, lent. A stream's read cursor is its only progress; a frame
//!   stays in its stream, and a lent buffer holding it stays lent, until every row of it has
//!   been applied.
//! - `resident`: the table of groups, and the bytes it may take. `spills`: the groups spilled
//!   and not yet output, by partition, each its newest segment, whose header links the one
//!   before ([`spill`]).
//! - `phase`: what the reducer is doing, and the one operation it waits for, with all that only
//!   that phase knows; [`machine`] has the moves between them. While receiving, that is the one
//!   frame being applied; while rebuilding, the place of the partition's reader
//!   ([`spill::Rebuild`]).
//! - `decoded`: the rows of that frame, or of the reader's block, copied out and not yet
//!   applied ([`spill::Decoded`]): nothing else tracks a source's progress by rows. A frame is
//!   checked whole when it is taken, then copied a slice of rows at a time, its keys and sketches
//!   left where they are.
//! - `owed` and `folded`: what the output of one partition leaves for the next's.
//! - `setup`: what is fixed at open. `stats`: what is counted.
//! - `scratch`: room for a call's own work. What a step leaves in it, no later one reads
//!   (`tests/scratch.rs` fills it with garbage between steps). A buffer that outlives a step is
//!   with its owner: the block being read back and the one being written, in `spills`.
//!
//! [`machine`]: crate::machine

use crate::arena::Arena;
use crate::checked::filled;
use crate::columns::Widen;
use crate::config::{Config, ConfigError};
use crate::schema::Schema;
use crate::spill::Decoded;
use crate::stream::{Frame, StreamState};
use crate::table::{Find, GroupTable, Part};
use crate::{bypass, frame, spill, Error, Op, ReduceStats};

/// Everything a reducer holds between steps.
pub struct Reducer {
    pub(crate) common: Common,
    /// Assigned by `machine::advance` alone, but for the error a step fails with.
    pub(crate) phase: Phase,
    /// The operation the phase waits for, or the next one's, which no host has seen.
    pub(crate) op: Op,
}

/// What every phase works on, a field for each owner. A phase's work gets this, never the phase,
/// so it cannot move the reducer on but by returning the next one.
pub(crate) struct Common {
    pub(crate) setup: Setup,
    pub(crate) input: Input,
    pub(crate) resident: Resident,
    pub(crate) spills: spill::Spills,
    /// The groups a cut to any may still output ([`Cut::Any`]); `None` when nothing bounds them.
    ///
    /// [`Cut::Any`]: crate::Cut::Any
    pub(crate) owed: Option<usize>,
    pub(crate) folded: Folded,
    pub(crate) decoded: Decoded,
    pub(crate) scratch: Scratch,
    pub(crate) stats: ReduceStats,
}

/// What is fixed once a reducer opens.
pub(crate) struct Setup {
    pub(crate) config: Config,
    pub(crate) dims: Dims,
    /// Each of the output's aggregates' first word in a row of [`Config::written`].
    pub(crate) written_at: Box<[usize]>,
}

/// The input streams, which the host lends buffers to whatever the reducer is doing.
pub(crate) struct Input {
    pub(crate) streams: Box<[StreamState]>,
    /// The stream whose frames are looked for first, so every stream gets a turn.
    pub(crate) next: usize,
    /// Filter-passed rows of every fully applied frame; none once the first output frame, which
    /// carries them, is sent.
    pub(crate) passed_rows: Option<u64>,
}

/// The resident groups, and the bytes they may take.
pub(crate) struct Resident {
    pub(crate) table: GroupTable,
    /// [`spill::ORDER_WORDS`] words a group the table has room for, for one call's work: the ids of
    /// the groups an output keeps, or each pair's group, then each group's sizes, as pairs fold
    /// ([`table::group_pairs`]). [`spill::start`] takes it, [`spill::commit`] gives it back, and in
    /// between it is empty and the spill has it ([`spill::Writing::order`]), so that nothing else
    /// can write what the spill reads. Asked for with [`Resident::parts`]. Not an `Option`: with
    /// one, ClickBench's Q8 ran about 0.3% more instructions on x86-64.
    ///
    /// [`table::group_pairs`]: crate::table::group_pairs
    pub(crate) order: Box<[u32]>,
    /// Bytes the table and `order` may hold: the floor's, the table at its opening size with
    /// every column at its widest, and the extra bytes of every growth, granted by the host or,
    /// in a rebuild, moved from the blocks' grant; less what the first spill gave the blocks
    /// ([`give_back`]).
    ///
    /// [`give_back`]: crate::grow::give_back
    pub(crate) held: usize,
}

/// Sizes derived once from the config.
#[derive(Clone, Copy)]
pub(crate) struct Dims {
    pub(crate) row_words: usize,
    /// The most bytes the table and its order hold (`budget::most_held`).
    pub(crate) most_held: usize,
    /// The longest key.
    pub(crate) max_key: usize,
    /// Most rows per decoded slice: what a States frame of the schema holds
    /// ([`Reducer::with_slices`]).
    pub(crate) frame_rows: usize,
    /// An output frame's payload bytes at most.
    pub(crate) payload: usize,
    /// What every output partial's header says about the LIMIT.
    pub(crate) label: frame::Label,
    /// For pairs, the longest key of a group they fold into.
    pub(crate) folded_key: Option<usize>,
    /// Words of a pair's row as it folds: none for rows that are not pairs.
    pub(crate) fold_words: usize,
    /// Bytes of the held states of a slice of pairs as they fold: none for rows that are not
    /// pairs, or hold none.
    pub(crate) sink_sketches: usize,
    /// The cut to the top groups, when the query ranks them.
    pub(crate) rank: Option<Rank>,
    /// The groups a cut to any outputs at most.
    pub(crate) any: Option<usize>,
}

/// Output only the `keep` first groups in rank order, the count being word `word` of a row.
#[derive(Clone, Copy)]
pub(crate) struct Rank {
    /// The row word of the count that ranks groups, highest first; none for a cut to the
    /// least, whose groups all tie.
    pub(crate) word: Option<usize>,
    pub(crate) keep: usize,
}

/// Whose rows the table took, which bounds the bytes it may hold (`grow::table_room`).
#[derive(Clone, Copy)]
pub(crate) enum Source {
    Streams,
    /// A partition's: `read` of the `bytes` of its segments.
    Partition {
        bytes: u64,
        read: u64,
    },
}

/// Where taking the streams' rows is.
pub(crate) struct Receiving {
    pub(crate) at: At,
    /// How the table's filling takes rows: by key, or appended once fillings combine almost
    /// nothing ([`bypass`]).
    pub(crate) intake: bypass::Intake,
}

pub(crate) enum At {
    /// No frame is pending: every open stream needs bytes, once a step has looked.
    Between,
    /// Applying the frame's rows, which no step returns in the middle of.
    Applying(PendingFrame),
    /// The table grows for the frame's next row.
    Growing(PendingFrame, Growth),
}

/// The frame whose rows [`Common::decoded`] takes.
#[derive(Clone, Copy)]
pub(crate) struct PendingFrame {
    pub(crate) stream: usize,
    pub(crate) frame: Frame,
    /// What [`frame::open`] found the frame's payload to be.
    pub(crate) header: frame::Header,
}

/// What the reducer is doing, with all that only that phase knows, and what it waits for the host
/// to do: the operation [`Reducer::op`], or input. [`machine`] has the moves between them.
///
/// [`machine`]: crate::machine
pub(crate) enum Phase {
    /// Taking the streams' rows into the table.
    Receiving(Receiving),
    /// Taking a partition's rows, spilled before, into the table. It waits whenever a step
    /// returns.
    Rebuilding {
        of: spill::Rebuild,
        parts: spill::Parts,
        wait: Option<RebuildWait>,
    },
    /// Writing the resident groups to a run, then going on as `then`.
    Spilling {
        spill: Spill,
        then: Then,
        wait: SpillWait,
    },
    /// Folding the table's pairs into their groups, in place, once the table grows to hold what
    /// the fold adds up to ([`spill::fold`]). Refused, its spill parts the pairs by group, at
    /// `level`.
    Folding {
        source: Source,
        level: u8,
        growth: Growth,
    },
    /// Sending the table's groups in id order, a frame at a time read where they lie: `sent`,
    /// from group `next`.
    Sending {
        next: usize,
        sent: Sent,
    },
    /// Sending a last frame, every group being sent.
    Closing(Last),
    Finished,
    Failed(Error),
}

/// A frame of no groups that ends the output.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Last {
    /// An empty partial, to carry the passed rows ([`Input::passed_rows`]): no frame has.
    PassedRows,
    End,
}

#[derive(Clone, Copy)]
pub(crate) enum RebuildWait {
    /// Into the read buffer.
    Read(spill::Read),
    Grow(Growth),
}

#[derive(Clone, Copy)]
pub(crate) enum SpillWait {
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
pub(crate) struct Sent {
    pub(crate) groups: usize,
    pub(crate) bytes: usize,
}

/// A growth of the table, keeping `extra` more bytes from the host and `from_blocks` of the
/// bytes it granted for blocks and they no longer hold, and holding `temporary` while it grows.
#[derive(Clone, Copy)]
pub(crate) struct Growth {
    pub(crate) of: Grown,
    pub(crate) extra: usize,
    pub(crate) from_blocks: usize,
    pub(crate) temporary: usize,
}

#[derive(Clone, Copy)]
pub(crate) enum Grown {
    /// The table's `part`, to `to`.
    Table { part: Part, to: usize },
    /// A column of the table's states, to hold what a row needs.
    Widen(Widen),
}

/// How a table out of room gets some.
pub(crate) enum Room {
    /// It has, in place.
    Made,
    /// By a growth, once the host grants it.
    Grow(Growth),
    /// Only by a spill, whose emptied table widens the column.
    Spill(Option<Widen>),
}

/// A spill of the resident groups, by partition in their order, as `run`; `written` of them are
/// committed. Once the run is sealed the groups are released.
pub(crate) struct Spill {
    pub(crate) run: Run,
    pub(crate) written: usize,
    pub(crate) target: spill::Target,
}

/// A spill run and the bytes written to it.
#[derive(Clone, Copy)]
pub(crate) struct Run {
    pub(crate) id: u64,
    pub(crate) bytes: u64,
    /// The run's leading bytes, kept in memory: the host holds the rest, from its offset 0.
    pub(crate) memory: u64,
    /// The host refused bytes to keep a block of it: the rest of it goes to the host.
    pub(crate) refused: bool,
}

/// What a reducer does once a spill is done. `widen` is the column the spill was for, if any,
/// which the emptied table widens first.
pub(crate) enum Then {
    /// Apply the rest of the pending frame, whose next row found no room, to a filling that takes
    /// rows as `intake` says.
    Receive {
        frame: PendingFrame,
        intake: bypass::Intake,
        widen: Option<Widen>,
    },
    /// Take the rest of the partition's rows.
    Rebuild {
        of: spill::Rebuild,
        widen: Option<Widen>,
    },
    /// Rebuild the next partition: the source's pairs, all taken, found no room to fold in, and
    /// each partition of them folds fewer.
    Refold { widen: Option<Widen> },
    /// Rebuild the next partition: the spill took the last of the source's groups.
    Finish,
}

impl Resident {
    /// The table, and the room of its groups' order.
    pub(crate) fn parts(&mut self) -> (&mut GroupTable, &mut [u32]) {
        let (table, order) = (&mut self.table, &mut self.order);
        debug_assert!(
            table.is_empty() || !order.is_empty(),
            "a spill has the order"
        );
        (table, order)
    }
}

impl Then {
    /// How the emptied table finds the groups it takes next.
    pub(crate) fn find(&self) -> Find {
        match self {
            Then::Receive { intake, .. } => intake.find(),
            Then::Rebuild { .. } | Then::Refold { .. } | Then::Finish => Find::ByKey,
        }
    }

    pub(crate) fn widen(&self) -> Option<Widen> {
        match *self {
            Then::Receive { widen, .. } | Then::Rebuild { widen, .. } | Then::Refold { widen } => {
                widen
            }
            Then::Finish => None,
        }
    }
}

/// A group held out of the table: its key and the key's hash, its row, and its sketches. When
/// a merge finds `sketches` full, the group's sketches move to `spare`, which then holds only
/// them, and the two swap: each holds a row's longest sketches twice, the group's and the most
/// a merge adds, so the merge then fits.
pub(crate) struct Group {
    pub(crate) key: Box<[u8]>,
    pub(crate) hash: u64,
    pub(crate) row: Box<[u64]>,
    pub(crate) sketches: Arena,
    pub(crate) spare: Arena,
}

impl Group {
    /// For a key of at most `key` bytes and rows of `schema`, if `key` is `Some`.
    pub(crate) fn new(key: Option<usize>, schema: &Schema) -> Result<Self, ConfigError> {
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

/// The group the partitions of one group's pairs fold into, one after another ([`spill::Fold`]).
pub(crate) struct Folded {
    /// Room for it: none unless rows are pairs.
    pub(crate) group: Group,
    /// Its key's length, from its first pairs until it is output; `None` while there is no such
    /// group.
    pub(crate) key_len: Option<usize>,
}

/// A [`Group`]'s key bytes, row words and bytes of each of its arenas.
pub(crate) fn group_sizes(key: Option<usize>, schema: &Schema) -> (usize, usize, usize) {
    match key {
        Some(key) => (key, schema.row_words(), 2 * schema.max_sketch_bytes()),
        None => (0, 0, 0),
    }
}

/// Room for one call's own work, by the work it is for: each writes what it reads of it, and
/// leaves nothing in it for the next.
pub(crate) struct Scratch {
    pub(crate) take: TakeScratch,
    pub(crate) fold: FoldScratch,
    pub(crate) output: OutputScratch,
    pub(crate) spill: SpillScratch,
}

/// Room to put rows in the table.
pub(crate) struct TakeScratch {
    /// The groups of a batch's rows ([`upsert`]), at most a slice's ([`Decoded`]).
    ///
    /// [`upsert`]: crate::table::upsert
    pub(crate) ids: Box<[u32]>,
    /// A group to put in alone: the table's one, whose sketches are packed again
    /// ([`spill::repacked`]), or the empty one of an aggregate over no rows. A rank cuts keys in
    /// its key's room.
    pub(crate) held: Group,
}

/// Room to fold pairs: none unless rows are pairs.
pub(crate) struct FoldScratch {
    /// A pair's row.
    pub(crate) row: Box<[u64]>,
    /// The held states of a slice of pairs' contributions ([`table::fold_pairs`]).
    ///
    /// [`table::fold_pairs`]: crate::table::fold_pairs
    pub(crate) sink: Arena,
}

/// Room to output groups.
pub(crate) struct OutputScratch {
    /// A row of [`Config::written`]: one an output frame is measured by, or is read from. A host
    /// reads a frame's groups through it, each written there first.
    pub(crate) row: Box<[u64]>,
    /// The highest counts of the resident groups a rank cuts: [`Rank::keep`] of them, or none.
    pub(crate) top: Box<[u64]>,
}

/// Room to write a block of a run.
pub(crate) struct SpillScratch {
    /// A resident group's row.
    pub(crate) row: Box<[u64]>,
    /// The header's column description.
    pub(crate) state: Box<[u8]>,
    /// The block's LZ4 encoding ([`run::zip_bytes`]). Empty until the first spill.
    ///
    /// [`run::zip_bytes`]: crate::run::zip_bytes
    pub(crate) zipped: Box<[u8]>,
}
