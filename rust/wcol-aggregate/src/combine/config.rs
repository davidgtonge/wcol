//! A combiner's configuration, errors and counters.

use crate::agg::AggError;
use crate::frame::FrameStats;
use crate::schema::Schema;
use crate::table::{TableMemory, TableSize};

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
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CombineMode {
    /// Start local. After a flush, if the table's States frames took as many bytes as the rows
    /// that went in would in Raw frames, switch to forwarding for the rest of the scan. Held
    /// states stay local.
    Adaptive,
    /// Always hash-aggregate in the scanner.
    LocalAggregate,
    /// Never hash-aggregate: each row goes into its partition's Raw frame.
    PartitionForward,
}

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
    /// The longest frame [`super::Combiner::next_frame_into`] writes, header included: the slot
    /// a host lends it. At most [`crate::stream::MAX_FRAME`], and at least a frame of one group
    /// with no string values and its sketches at their largest. A smaller frame needs a smaller
    /// slot and holds shorter string keys.
    pub frame_bytes: usize,
    /// Whether this combiner hashes locally, forwards, or decides from the first window.
    pub mode: CombineMode,
}

impl CombinerConfig {
    /// The table's size: `groups`, `key_bytes` and `sketch_bytes`.
    pub fn table(&self) -> TableSize {
        TableSize {
            groups: self.groups,
            key_bytes: self.key_bytes,
            sketch_bytes: self.sketch_bytes,
        }
    }

    pub fn set_table(&mut self, size: TableSize) {
        self.groups = size.groups;
        self.key_bytes = size.key_bytes;
        self.sketch_bytes = size.sketch_bytes;
    }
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
    /// A text MIN or MAX's value longer than the bytes given,
    /// [`Schema::max_text`](crate::schema::Schema::max_text). Terminal, as `Agg` is.
    TextTooLong(usize),
    /// A broken invariant, or a caller's: a batch's parts of different lengths, say. It names
    /// which.
    Internal(&'static str),
}

/// What a combiner observed: enough to decide whether local combining is paying for itself,
/// and to compare the frames it sends against what the reducers ingest.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct CombineStats {
    /// Rows applied through [`super::KeyGroups::update`], [`super::Combiner::forward`] or a fold.
    pub rows: u64,
    pub inserted: u64,
    pub updated: u64,
    /// Keys appended as groups of their own, unlooked-up ([`super::COMBINING`]), within
    /// `inserted`.
    pub appended: u64,
    pub flushes: u64,
    /// Encoded frames taken by the host.
    pub sent: FrameStats,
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
        self.table.absorb(other.table);
    }
}
