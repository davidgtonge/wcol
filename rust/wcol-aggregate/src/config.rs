//! What a reducer is configured with, and how a config can be refused.

use crate::columns::Widths;
use crate::schema::Schema;
use crate::table::TableSize;
use crate::{frame, rank, run};

#[derive(Clone, Debug, PartialEq)]
pub struct Config {
    pub schema: Schema,
    pub inputs: usize,
    /// The longest output frame, header included: the host's output slot, which then holds
    /// whole frames. At most [`MAX_FRAME`], and at least a frame of one group of
    /// [`Config::written`] with no string values and its sketches at their largest. A group
    /// whose key such a frame cannot hold fails the reducer ([`Error::KeyTooLong`]).
    ///
    /// [`Error::KeyTooLong`]: crate::Error::KeyTooLong
    /// [`MAX_FRAME`]: crate::stream::MAX_FRAME
    pub frame_bytes: usize,
    /// The schema output frames are written in, when it is not the schema's output, and where
    /// the output's aggregates go in it ([`Emit`]). Reducers of one grouping key but different
    /// aggregates pad their output to one schema, so that one finaliser reads it all.
    pub emit: Option<Emit>,
    /// Resident groups at most while receiving once the reducer has spilled, a spill starting
    /// when a new group does not fit them: the working set the reducer prefers. Before its first
    /// spill, and in a rebuild rather than split a partition, it may hold more, within
    /// [`Config::block_memory`].
    pub groups: usize,
    /// Groups the table opens with, from 1 to `groups`; past half of `groups` it opens at
    /// `groups`. Its arenas open at the same share. A full part about doubles, up to the
    /// config's size, as the host grants it ([`Action::Grow`]), before the table spills.
    ///
    /// [`Action::Grow`]: crate::Action::Grow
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
    /// is more than the config's table (`grow::receiving_room`).
    pub block_memory: usize,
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
///
/// [`Reducer::bytes_for`]: crate::Reducer::bytes_for
/// [`Reducer::rank_bytes`]: crate::Reducer::rank_bytes
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Limit {
    pub skip: u64,
    pub fetch: Option<u64>,
    pub cut: Cut,
    /// The output's key parts that order groups of one count, each ascending with NULLs last,
    /// as the query's ORDER BY does; groups they leave tied go by canonical key.
    pub ties: Vec<usize>,
    pub having: Option<Bound>,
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
    /// The first `skip + fetch` groups in the tie order alone, as an ORDER BY of group keys has
    /// them: a rank whose every count is equal. Only a grouped query's groups, not pairs.
    Least,
}

/// A HAVING over one COUNT or integer SUM of a grouped query, which has no COUNT(DISTINCT): the
/// groups whose value of aggregate `aggregate` is within `min..=max`. None are when `min > max`.
/// A SUM's must leave out 0, which a group of no values holds too.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Bound {
    pub aggregate: usize,
    pub min: i128,
    pub max: i128,
}

impl Bound {
    /// Whether it keeps a group whose value is `value`.
    pub fn holds(&self, value: i128) -> bool {
        (self.min..=self.max).contains(&value)
    }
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
    ///
    /// [`schema::Proofs`]: crate::schema::Proofs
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
    /// or not placing each of its aggregates once, at one of the same kind and column.
    Emit,
    /// `groups` is 0, or past [`Schema::most_groups`].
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
    ///
    /// [`stream::MAX_FRAME`]: crate::stream::MAX_FRAME
    FrameBytes,
}

/// A schema an output pads to ([`Config::emit`]): one of the same key parts, stored as the
/// output stores them ([`Schema::packing`]), whose aggregate `at[i]` is the output's `i`th, of
/// the same wire kind and column. Its other aggregates are empty in every row. Placed, not
/// matched: a folded COUNT(DISTINCT c) and a COUNT(c) are alike.
#[derive(Clone, Debug, PartialEq)]
pub struct Emit {
    pub schema: Schema,
    pub at: Vec<usize>,
}

impl Config {
    /// The table at its full size: `groups`, `key_bytes` and `sketch_bytes`.
    pub fn table(&self) -> TableSize {
        TableSize {
            groups: self.groups,
            key_bytes: self.key_bytes,
            sketch_bytes: self.sketch_bytes,
        }
    }

    /// The schema of the output frames: [`Config::emit`]'s, or the schema's output.
    pub fn written(&self) -> &Schema {
        self.emit
            .as_ref()
            .map_or(self.schema.output(), |emit| &emit.schema)
    }

    /// The order of groups tied on the rank's count ([`Limit::ties`]).
    pub(super) fn ties(&self) -> rank::Ties<'_> {
        let out = self.schema.output();
        rank::Ties::new(out, &self.limit.ties, out.packing())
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
