//! WCOL reducer v2: merges the partial aggregates arriving on many input streams into one
//! partial, spilling sorted runs whenever its resident groups run out.
//!
//! Sans-I/O. The host calls [`step`] with an [`Event`] and performs the [`Action`] it returns:
//! it feeds input through [`input_spare`], writes and reads spill runs, and sends output frames.
//! Each operation carries an [`Op`]; the completion naming it resumes the reducer, and a stale
//! or duplicate completion is ignored.
//!
//! Every piece of state has one owner, [`Reducer`]:
//! - `streams`: buffered input. A stream's read cursor is its only progress; a frame stays in
//!   its stream until every row of it has been applied.
//! - `frame`: the one frame being applied, and `next`, the first row of it not yet applied.
//!   Nothing else tracks input progress. The frame is decoded a slice of rows at a time into
//!   `ws.key_offsets`/`ws.keys`/`ws.rows`; which slice is held there is a cache, re-derivable
//!   from the frame.
//! - `table`: resident groups. `runs`: committed spill runs, oldest first, but for a pass's
//!   inputs, which it moves to the front.
//! - `phase`: what the reducer is doing. `pending`: the one operation it waits for.
//!
//! Every buffer is allocated by [`Reducer::new`]; [`step`] does not allocate.
#![forbid(unsafe_code)]

pub mod agg;
mod bytes;
mod fold;
mod heap;
pub mod key;
pub mod pwcl;
mod rank;
mod run;
mod spill;
pub mod stream;
pub mod table;
#[cfg(test)]
mod testutil;

use agg::AggError;
use pwcl::{DecodeError, Schema};
use stream::{
    Frame, FrameKind, StreamError, StreamState, StreamStatus, HEADER_BYTES, MAX_FRAME, MAX_PAYLOAD,
};
use table::{upsert, Batch, Consumed, GroupTable};

#[derive(Clone, Debug)]
pub struct Config {
    pub schema: Schema,
    pub inputs: usize,
    /// Bytes buffered per input stream: at least [`MAX_FRAME`].
    pub stream_bytes: usize,
    /// Resident groups; a spill starts when a new group does not fit.
    pub groups: usize,
    /// Bytes of resident keys, at least [`Schema::max_key_bytes`]; a spill also starts when a
    /// new group's key does not fit.
    pub key_bytes: usize,
    /// Bytes per spill write and per merge read, at least one longest run record (a longest
    /// key and a row).
    pub io_bytes: usize,
    /// Runs merged at once, at least 2. More runs than this are merged in several passes.
    pub fan_in: usize,
    /// Runs that may exist at once. Reaching it merges runs of like size before the next spill;
    /// with fewer than two, there is nothing to merge and the spill fails.
    pub max_runs: usize,
    /// The query's LIMIT, from the reducer's spec.
    pub limit: Limit,
}

/// The query's LIMIT as the planner gives the reducer: rows to skip, rows to fetch, and the
/// aggregate whose count ranks the groups (`ORDER BY count DESC`). Every output partial is
/// labelled with it as the engine labels them; inputs' own labels are ignored.
///
/// A rank under a limit keeps only the `skip + fetch` groups with the highest count, as the
/// engine's reducer does, and holds that many 8-byte counts to find them, which
/// [`Reducer::bytes_for`] counts. A host whose budget that exceeds plans the reducer without the
/// rank: the finalizer cuts the same groups, from more of them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Limit {
    pub skip: u64,
    pub fetch: Option<u64>,
    /// An index into the schema's aggregates, which must be a COUNT or COUNT(DISTINCT) of a
    /// grouped query.
    pub rank: Option<usize>,
}

/// An operation's identity. 64 bits, so ids never repeat within a job.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Op(u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Event {
    Poll,
    /// The host wrote `len` bytes at the start of [`input_spare`] for `stream`.
    Input {
        stream: usize,
        len: usize,
    },
    InputEnded {
        stream: usize,
    },
    /// `stream`'s producer never opened it: it contributes nothing and sends no End frame.
    InputAbsent {
        stream: usize,
    },
    Done(Op),
    IoFailed(Op),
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
    /// Send `bytes` (whole WCS1 frames) downstream.
    Output {
        op: Op,
        bytes: &'a [u8],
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
    Finished,
    Failed(Error),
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
    /// A spill run read back holds a key longer than any group's or a record whose check does
    /// not match, or ends partway through a record.
    CorruptRun(u64),
    /// The inputs' filter-passed rows add up to more than `u64::MAX`.
    PassedRowsOverflow,
    TooManyRuns,
    Io(Op),
    /// A broken invariant: a bug in the reducer, never caused by input.
    Internal(&'static str),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConfigError {
    Invalid(&'static str),
    /// The buffers' total size overflows or exceeds `isize::MAX`.
    TooLarge,
    /// The allocator refused a buffer.
    OutOfMemory,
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
    runs: Vec<Run>,
    next_run: u64,
    /// The host has taken an output frame, so later ones carry no `passed_rows`.
    frame_sent: bool,
    phase: Phase,
    pending: Option<(Op, Io)>,
    next_op: u64,
    ws: Workspace,
}

/// A pass: groups from `source`, in key order, into `sink`.
#[derive(Clone, Copy)]
struct Merge {
    source: Source,
    sink: Sink,
    /// A group still taking contributions, in `ws.held_key` (this many bytes) and
    /// `ws.held_row`.
    held: Option<usize>,
    /// Groups in the sink's buffer, not yet sent.
    buffered: usize,
    /// What the merge is for: making room to spill and resume receiving, or finishing.
    then: Then,
}

/// Where a pass's groups come from.
#[derive(Clone, Copy)]
enum Source {
    /// The first `inputs` runs, which [`spill::order_pass`] chose. The pass takes records once
    /// every input's first block has been read (`opened` of them); `heap_len` of them have a
    /// record buffered.
    Runs {
        inputs: usize,
        opened: usize,
        heap_len: usize,
    },
    /// The resident groups, in `ws.order` from `next`: pairs that never spilled, output in key
    /// order so that each group's pairs fold.
    Table { next: usize },
}

/// Sizes derived once from the config.
#[derive(Clone, Copy)]
struct Dims {
    row_words: usize,
    /// The longest key.
    max_key: usize,
    /// Bytes per spill write and merge read.
    block: usize,
    /// Most rows per output frame, and per decoded slice of an input frame.
    frame_rows: usize,
    /// Key bytes of a decoded slice or of an output frame's groups: enough for a whole frame.
    slice_keys: usize,
    /// What every output partial's header says about the LIMIT.
    label: pwcl::Label,
    /// For pairs, the longest key of a group they fold into.
    folded_key: Option<usize>,
    /// The cut to the top groups, when the query ranks them.
    rank: Option<Rank>,
}

/// Output only the `keep` groups with the highest counts, the count being word `word` of a row.
#[derive(Clone, Copy)]
struct Rank {
    word: usize,
    keep: usize,
}

#[derive(Clone, Copy)]
struct PendingFrame {
    stream: usize,
    frame: Frame,
    rows: usize,
    passed_rows: u64,
    /// First row not yet applied to the table.
    next: usize,
    /// `ws.key_offsets`/`ws.keys`/`ws.rows` hold rows `decoded.0..decoded.1`, with `next`
    /// between them.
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
    /// Sending resident groups from `next`, in table order, as output frames: there are no
    /// runs, and the rows are groups, not pairs.
    Emitting {
        next: usize,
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

#[derive(Clone, Copy)]
enum Then {
    Receive,
    Finish,
}

/// Where a pass puts its groups. The output sinks, which end the final passes, alone fold pairs:
/// `folded` is the group the held pairs fold into, in `ws.folded_key` (this many bytes) and
/// `ws.folded_row`.
#[derive(Clone, Copy)]
enum Sink {
    /// A new run, and the bytes of records buffered in `ws.spill` for it.
    Run { run: Run, filled: usize },
    /// Pass A of a ranked final merge: each group's count goes into `ws.top[..len]`.
    Counts { len: usize, folded: Option<usize> },
    /// Output frames of the groups `cut` admits.
    Frames {
        cut: rank::Cut,
        folded: Option<usize>,
    },
}

impl Sink {
    /// The group pairs fold into, for an output sink; a run's pairs are not folded.
    fn folded(&mut self) -> Option<&mut Option<usize>> {
        match self {
            Sink::Run { .. } => None,
            Sink::Counts { folded, .. } | Sink::Frames { folded, .. } => Some(folded),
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
    /// `len` bytes of frames holding `rows` groups.
    Output {
        len: usize,
        rows: usize,
    },
    Seal {
        run: u64,
    },
    Discard {
        run: u64,
    },
}

struct Workspace {
    /// Where the pending frame's next rows are decoded from.
    cursor: pwcl::Cursor,
    /// A decoded slice of the pending frame; in the final merge, the groups of the next output
    /// frame. At most `frame_rows` rows, laid out as a [`Batch`]; `key_offsets[0]` is always 0.
    key_offsets: Box<[u32]>,
    keys: Box<[u8]>,
    rows: Box<[u64]>,
    /// Resident group ids sorted by key: while spilling, and to output resident pairs.
    order: Box<[u32]>,
    /// One spill write.
    spill: Box<[u8]>,
    /// One read block per merge input.
    merge: Box<[u8]>,
    /// The merge's current group: its key and row.
    held_key: Box<[u8]>,
    held_row: Box<[u64]>,
    /// The group a final pass folds pairs into: its key and row. Empty unless rows are pairs.
    folded_key: Box<[u8]>,
    folded_row: Box<[u64]>,
    /// The row of the run record being merged.
    record: Box<[u64]>,
    /// One output frame and an End frame.
    frame: Box<[u8]>,
    /// An output frame's groups as columns, while it is encoded.
    cells: Box<[i64]>,
    /// Each merge input's place in its run, one per run in the pass. Meaningful only while
    /// merging.
    inputs: Box<[run::Cursor]>,
    /// While merging, the inputs with a record buffered, as a min-heap of their next keys
    /// (oldest run first on ties); its length is [`Merge::heap_len`].
    heap: Box<[spill::Entry]>,
    /// The highest counts seen by a ranked final pass A: [`Rank::keep`] of them, or none.
    top: Box<[u64]>,
}

impl Config {
    /// The least `io_bytes` for `schema`: one longest run record.
    pub fn min_io_bytes(schema: &Schema) -> usize {
        run::record_len(schema.max_key_bytes(), schema.row_words())
    }
}

impl Reducer {
    /// Bytes [`Reducer::new`] allocates for `config`, failing exactly as it would before it
    /// allocates: a host can check a config against its memory budget without allocating.
    pub fn bytes_for(config: &Config) -> Result<usize, ConfigError> {
        let d = dims(config)?;
        let s = &config.schema;
        let parts = [
            (
                config.inputs,
                add(config.stream_bytes, size_of::<StreamState>())?,
            ),
            (
                1,
                table::bytes_for(config.groups, config.key_bytes, d.row_words)?,
            ),
            (1, pwcl::Cursor::bytes_for(s)),
            // A decoded slice's key offsets, keys and rows; then `held_key`.
            (add(d.frame_rows, 1)?, size_of::<u32>()),
            (1, d.slice_keys),
            (d.frame_rows, mul(d.row_words, 8)?),
            (1, d.max_key),
            // `held_row` and `record`.
            (2, mul(d.row_words, 8)?),
            (1, d.folded_key.unwrap_or(0)),
            (d.folded_key.map_or(0, |_| d.row_words), 8),
            (config.groups, size_of::<u32>()),
            // The merge blocks and the spill block.
            (add(config.fan_in, 1)?, d.block),
            (1, MAX_FRAME + HEADER_BYTES),
            (
                mul(d.frame_rows, pwcl::cell_columns(s.output()))?,
                size_of::<i64>(),
            ),
            (add(config.max_runs, 1)?, size_of::<Run>()),
            (
                config.fan_in,
                size_of::<run::Cursor>() + size_of::<spill::Entry>(),
            ),
            (d.rank.map_or(0, |rank| rank.keep), size_of::<u64>()),
        ];
        let total = parts
            .iter()
            .try_fold(0, |sum, &(n, unit)| add(sum, mul(n, unit)?))?;
        if total > isize::MAX as usize {
            return Err(ConfigError::TooLarge);
        }
        Ok(total)
    }

    pub fn new(config: Config) -> Result<Self, ConfigError> {
        // Every size below is part of `bytes_for`'s checked total, so none overflows.
        Self::bytes_for(&config)?;
        let dims = dims(&config)?;
        let (s, rw) = (&config.schema, dims.row_words);
        let mut streams = vec_with(config.inputs)?;
        for _ in 0..config.inputs {
            streams.push(StreamState::new(filled(config.stream_bytes, 0)?));
        }
        let table = GroupTable::new(config.groups, config.key_bytes, rw)?;
        let ws = Workspace {
            cursor: pwcl::Cursor::new(s)?,
            key_offsets: filled(dims.frame_rows + 1, 0)?,
            keys: filled(dims.slice_keys, 0)?,
            rows: filled(dims.frame_rows * rw, 0)?,
            order: filled(config.groups, 0)?,
            spill: filled(dims.block, 0)?,
            merge: filled(config.fan_in * dims.block, 0)?,
            held_key: filled(dims.max_key, 0)?,
            held_row: filled(rw, 0)?,
            folded_key: filled(dims.folded_key.unwrap_or(0), 0)?,
            folded_row: filled(dims.folded_key.map_or(0, |_| rw), 0)?,
            record: filled(rw, 0)?,
            frame: filled(MAX_FRAME + HEADER_BYTES, 0)?,
            cells: filled(dims.frame_rows * pwcl::cell_columns(s.output()), 0)?,
            inputs: filled(config.fan_in, run::Cursor::default())?,
            heap: filled(config.fan_in, spill::Entry::default())?,
            top: filled(dims.rank.map_or(0, |rank| rank.keep), 0)?,
        };
        Ok(Self {
            dims,
            streams: streams.into_boxed_slice(),
            next_stream: 0,
            frame: None,
            passed_rows: 0,
            table,
            // One more than the limit: a pass registers its new run before discarding its inputs.
            runs: vec_with(config.max_runs + 1)?,
            next_run: 0,
            frame_sent: false,
            phase: Phase::Receiving,
            pending: None,
            next_op: 0,
            ws,
            config,
        })
    }
}

/// The config's checks and the sizes derived from it.
fn dims(config: &Config) -> Result<Dims, ConfigError> {
    let invalid = ConfigError::Invalid;
    if config.stream_bytes < MAX_FRAME {
        return Err(invalid("stream_bytes is below one frame"));
    }
    if config.fan_in < 2 || config.max_runs == 0 {
        return Err(invalid("fan_in or max_runs"));
    }
    let (s, out) = (&config.schema, config.schema.output());
    let (row_words, max_key, fixed_key) = (s.row_words(), s.max_key_bytes(), s.key_fixed());
    if config.key_bytes < max_key {
        return Err(invalid("key_bytes is below the longest key"));
    }
    if config.io_bytes < Config::min_io_bytes(s) {
        return Err(invalid("io_bytes is below the longest run record"));
    }
    let limit = config.limit;
    if let Some(rank) = limit.rank {
        if !out.grouped() || out.aggs().get(rank) != Some(&agg::Agg::Count) {
            return Err(invalid("rank must name a COUNT of a grouped query"));
        }
    }
    // Input frames hold pairs, output frames the groups they fold into: rows of either fit.
    let frame_rows = pwcl::max_frame_rows(s).max(pwcl::max_frame_rows(out));
    // A frame's string values are within its payload.
    let strings = if s.string_parts() > 0 { MAX_PAYLOAD } else { 0 };
    // As the engine stamps it: counts past `u32` saturate.
    let label = pwcl::Label {
        limit: limit
            .fetch
            .map_or(u32::MAX, |n| u32::try_from(n).unwrap_or(u32::MAX)),
        offset: u32::try_from(limit.skip).unwrap_or(u32::MAX),
        ranked: limit.rank.is_some(),
    };
    // As the engine cuts: only under a limit below `u32::MAX`, to the label's `offset + limit`
    // groups, and not at all when that is 0.
    let rank = match limit.rank {
        Some(agg) if label.limit != u32::MAX => {
            let keep = u64::from(label.offset) + u64::from(label.limit);
            let keep = usize::try_from(keep).map_err(|_| ConfigError::TooLarge)?;
            let word = agg::row_words(&s.aggs()[..agg]);
            (keep > 0).then_some(Rank { word, keep })
        }
        _ => None,
    };
    // The engine stamps folded COUNT(DISTINCT)s with no limit or offset: a group's values may be
    // spread over reducers, each sending its own count for the finalizer to sum.
    let label = match s.pairs() {
        true => pwcl::Label {
            limit: u32::MAX,
            offset: 0,
            ..label
        },
        false => label,
    };
    Ok(Dims {
        row_words,
        max_key,
        block: config.io_bytes,
        frame_rows,
        slice_keys: add(mul(frame_rows, fixed_key)?, strings)?,
        label,
        folded_key: s.pairs().then(|| out.max_key_bytes()),
        rank,
    })
}

/// Where the host writes input for `stream`; empty for an unknown or ended stream.
pub fn input_spare(r: &mut Reducer, stream: usize) -> &mut [u8] {
    match r.streams.get_mut(stream) {
        Some(s) => stream::spare(s),
        None => &mut [],
    }
}

/// Apply `event`, run until the reducer needs something from the host, and say what.
pub fn step(r: &mut Reducer, event: Event) -> Action<'_> {
    if !matches!(r.phase, Phase::Finished | Phase::Failed(_)) {
        if let Err(error) = apply(r, event).and_then(|()| drive(r)) {
            r.phase = Phase::Failed(error);
            r.pending = None;
        }
    }
    action(r)
}

fn apply(r: &mut Reducer, event: Event) -> Result<(), Error> {
    match event {
        Event::Poll => {}
        Event::Input { stream, len } => {
            let s = r
                .streams
                .get_mut(stream)
                .ok_or(Error::NoSuchStream(stream))?;
            stream::commit(s, len).map_err(|error| Error::Stream { stream, error })?;
        }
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
                sink: Sink::Run { run, filled },
                buffered,
                ..
            }),
            Io::Write { len, groups, .. },
        ) => {
            run.bytes += len as u64;
            (*filled, *buffered) = (*filled - len, *buffered - groups);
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
        (Phase::Merging(m), Io::Output { rows, .. }) => {
            m.buffered -= rows;
            r.frame_sent = true;
        }
        (&mut Phase::Sealing { run, after }, Io::Seal { .. }) => spill::sealed(r, run, after),
        (Phase::Discarding { left, .. }, Io::Discard { .. }) => {
            r.runs.remove(0);
            *left -= 1;
        }
        (Phase::Emitting { next }, Io::Output { rows, .. }) => {
            *next += rows;
            r.frame_sent = true;
        }
        (Phase::Closing, Io::Output { .. }) => r.phase = Phase::Finished,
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
            Phase::Spilling { run, written, then } => spill::spill(r, run, written, then),
            Phase::Merging(m) => spill::merge(r, m)?,
            Phase::Sealing { run, .. } => issue(r, Io::Seal { run: run.id }),
            Phase::Discarding { left, then } => spill::discard(r, left, then)?,
            Phase::Emitting { next } => emit(r, next)?,
            Phase::Closing => close(r),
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
            buf: &mut r.ws.merge[cursor * r.dims.block + keep..][..len],
        },
        (_, Some((op, Io::Seal { run }))) => Action::Seal { op, run },
        (_, Some((op, Io::Discard { run }))) => Action::Discard { op, run },
        (_, Some((op, Io::Output { len, .. }))) => Action::Output {
            op,
            bytes: &r.ws.frame[..len],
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
    match (f.next == end, end == f.rows) {
        (true, true) => release_frame(r, f),
        (true, false) => decode_slice(r, f),
        (false, _) => apply_slice(r, f),
    }
}

/// Every row of `f` is applied: count its passed rows and let its stream move on.
fn release_frame(r: &mut Reducer, f: PendingFrame) -> Result<(), Error> {
    stream::consume(&mut r.streams[f.stream], f.frame);
    r.passed_rows = r
        .passed_rows
        .checked_add(f.passed_rows)
        .ok_or(Error::PassedRowsOverflow)?;
    r.frame = None;
    Ok(())
}

/// Decode `f`'s next slice of rows into the workspace.
fn decode_slice(r: &mut Reducer, f: PendingFrame) -> Result<(), Error> {
    let end = f.decoded.1;
    // `ws.keys` holds the keys of `frame_rows` rows of any frame: their fixed parts, and string
    // values that are within the payload.
    let n = (f.rows - end).min(r.dims.frame_rows);
    let payload = stream::payload(&r.streams[f.stream], f.frame);
    let ws = &mut r.ws;
    pwcl::decode_rows(
        payload,
        &r.config.schema,
        &mut ws.cursor,
        end..end + n,
        &mut ws.key_offsets,
        &mut ws.keys,
        &mut ws.rows,
    )
    .map_err(|error| match error {
        // Only the workspace can be too small for a slice, and it holds a whole frame's keys.
        DecodeError::Rows => Error::Internal("a slice does not fit the decode workspace"),
        error => Error::Decode {
            stream: f.stream,
            error,
        },
    })?;
    r.frame = Some(PendingFrame {
        decoded: (end, end + n),
        ..f
    });
    Ok(())
}

/// Apply `f`'s decoded rows not yet applied, spilling when the table fills.
fn apply_slice(r: &mut Reducer, f: PendingFrame) -> Result<(), Error> {
    let ((start, end), rw) = (f.decoded, r.dims.row_words);
    let (from, to) = (f.next - start, end - start);
    let batch = Batch {
        key_offsets: &r.ws.key_offsets[from..=to],
        keys: &r.ws.keys,
        rows: &r.ws.rows[from * rw..to * rw],
    };
    let applied = match upsert(&mut r.table, r.config.schema.aggs(), batch) {
        Ok(Consumed::All) => to - from,
        // `key_bytes` holds a longest key, so an empty table takes any row.
        Ok(Consumed::Full(0)) if r.table.is_empty() => {
            return Err(Error::Internal("an empty table took no row"))
        }
        Ok(Consumed::Full(n)) => n,
        Err(error) => return Err(Error::Aggregate(error)),
    };
    r.frame = Some(PendingFrame {
        next: f.next + applied,
        ..f
    });
    // An empty table takes any row, so a spill lets the frame advance.
    if f.next + applied < end {
        spill::start_spill(r, Then::Receive)?;
    }
    Ok(())
}

fn take_frame(r: &mut Reducer, stream: usize, frame: Frame) -> Result<(), Error> {
    match frame.kind {
        FrameKind::End => stream::consume(&mut r.streams[stream], frame),
        FrameKind::Partial => {
            let header = pwcl::open(
                stream::payload(&r.streams[stream], frame),
                &r.config.schema,
                &mut r.ws.cursor,
            )
            .map_err(|error| Error::Decode { stream, error })?;
            r.frame = Some(PendingFrame {
                stream,
                frame,
                rows: header.rows,
                passed_rows: header.passed_rows,
                next: 0,
                decoded: (0, 0),
            });
        }
        kind => return Err(Error::UnexpectedFrame { stream, kind }),
    }
    Ok(())
}

/// Every stream has ended: output the resident groups, or spill them and merge every run.
fn finish(r: &mut Reducer) -> Result<(), Error> {
    let schema = &r.config.schema;
    if !schema.grouped() && r.table.is_empty() {
        // An ungrouped aggregate over no rows is still one row: counts 0, the rest NULL. As a
        // pair, its value is NULL, which a COUNT(DISTINCT) does not count.
        let ws = &mut r.ws;
        let len = pwcl::null_key(schema, &mut ws.keys);
        let zeros = &mut ws.rows[..r.dims.row_words];
        zeros.fill(0);
        let one = Batch {
            key_offsets: &[0, len as u32],
            keys: &ws.keys,
            rows: zeros,
        };
        upsert(&mut r.table, schema.aggs(), one).map_err(Error::Aggregate)?;
    }
    if r.runs.is_empty() && r.config.schema.pairs() {
        spill::fold_table(r);
    } else if r.runs.is_empty() {
        if let Some(rank) = r.dims.rank {
            let ws = &mut r.ws;
            rank::cut_table(
                &mut r.table,
                rank.word,
                &mut ws.top,
                &mut ws.order,
                &mut ws.held_key,
            );
        }
        r.phase = Phase::Emitting { next: 0 };
    } else if r.table.is_empty() {
        spill::start_pass(r, Then::Finish);
    } else {
        spill::start_spill(r, Then::Finish)?;
    }
    Ok(())
}

fn emit(r: &mut Reducer, next: usize) -> Result<(), Error> {
    if next == r.table.len() {
        r.phase = Phase::Closing;
        return Ok(());
    }
    let schema = r.config.schema.output();
    let n = pwcl::frame_rows(schema, r.table.groups(next..r.table.len()));
    // Decoding bounds every key, so every group fits a frame of its own.
    if n == 0 {
        return Err(Error::Internal("a group does not fit an empty frame"));
    }
    let passed = unsent_passed_rows(r);
    let batch = r.table.groups(next..next + n);
    let (ws, label) = (&mut r.ws, r.dims.label);
    let len = pwcl::encode(&mut ws.frame, &mut ws.cells, schema, label, passed, batch);
    issue(r, Io::Output { len, rows: n });
    Ok(())
}

fn close(r: &mut Reducer) {
    let mut len = 0;
    if !r.frame_sent {
        let empty = Batch {
            key_offsets: &[0],
            keys: &[],
            rows: &[],
        };
        len = pwcl::encode(
            &mut r.ws.frame,
            &mut r.ws.cells,
            r.config.schema.output(),
            r.dims.label,
            r.passed_rows,
            empty,
        );
    }
    stream::write_header(&mut r.ws.frame[len..], FrameKind::End, 0);
    let len = len + HEADER_BYTES;
    issue(r, Io::Output { len, rows: 0 });
}

/// The first output frame carries every input's passed rows; later frames carry none.
fn unsent_passed_rows(r: &Reducer) -> u64 {
    if !r.frame_sent {
        r.passed_rows
    } else {
        0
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

/// `len` copies of `value`.
pub(crate) fn filled<T: Clone>(len: usize, value: T) -> Result<Box<[T]>, ConfigError> {
    let mut v = vec_with(len)?;
    v.resize(len, value);
    Ok(v.into_boxed_slice())
}
