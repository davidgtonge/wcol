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
//!   `ws.keys`/`ws.rows`; which slice is held there is a cache, re-derivable from the frame.
//! - `table`: resident groups. `runs`: committed spill runs, oldest first.
//! - `phase`: what the reducer is doing. `pending`: the one operation it waits for.
//!
//! Every buffer is allocated by [`Reducer::new`]; [`step`] does not allocate.
#![forbid(unsafe_code)]

pub mod agg;
pub mod pwcl;
mod spill;
pub mod stream;
pub mod table;

use agg::AggError;
use pwcl::{Column, DecodeError, Schema, Slot};
use stream::{Frame, FrameKind, StreamError, StreamState, StreamStatus, HEADER_BYTES, MAX_FRAME};
use table::{upsert, Batch, Consumed, GroupTable};

#[derive(Clone, Debug)]
pub struct Config {
    pub schema: Schema,
    pub inputs: usize,
    /// Bytes buffered per input stream: at least [`MAX_FRAME`].
    pub stream_bytes: usize,
    /// Resident groups; a spill starts when a new group does not fit.
    pub groups: usize,
    /// Records per spill write and per merge read.
    pub io_records: usize,
    /// Runs merged at once, at least 2. More runs than this are merged in several passes.
    pub fan_in: usize,
    /// Runs that may exist at once. Reaching it merges the oldest runs before the next spill;
    /// with fewer than two, there is nothing to merge and the spill fails.
    pub max_runs: usize,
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
    /// Output frames the host has taken, so only the first carries `passed_rows`.
    frames_sent: u64,
    phase: Phase,
    pending: Option<(Op, Io)>,
    next_op: u64,
    /// Merge input positions, one per run in the pass. Meaningful only while merging.
    cursors: Box<[Cursor]>,
    /// While merging, the inputs with a record buffered, as a min-heap of their next keys
    /// (oldest run first on ties); its length is [`Merge::heap_len`].
    heap: Box<[u32]>,
    ws: Workspace,
}

/// A merge pass over the oldest `inputs` runs.
#[derive(Clone, Copy)]
struct Merge {
    inputs: usize,
    /// Inputs whose first block has been read; the pass chooses records once all have.
    opened: usize,
    heap_len: usize,
    sink: Sink,
    /// `ws.held` is a group still taking contributions.
    held: bool,
    /// Groups in the sink's buffer, not yet sent.
    buffered: usize,
    /// What the merge is for: making room to spill and resume receiving, or finishing.
    then: Then,
}

/// Sizes derived once from the config.
#[derive(Clone, Copy)]
struct Dims {
    key_words: usize,
    row_words: usize,
    /// Bytes per run record: its key and row words.
    record: usize,
    /// Bytes per merge read.
    block: usize,
    /// Rows per output frame, and per decoded slice of an input frame.
    frame_rows: usize,
}

#[derive(Clone, Copy)]
struct PendingFrame {
    stream: usize,
    frame: Frame,
    rows: usize,
    passed_rows: u64,
    /// First row not yet applied to the table.
    next: usize,
    /// `ws.keys`/`ws.rows` hold rows `decoded.0..decoded.1`, with `next` between them.
    decoded: (usize, usize),
}

#[derive(Clone, Copy)]
struct Run {
    id: u64,
    groups: u64,
}

/// A merge input: `fetched` bytes of its run have been read; its block holds `pos..end`.
#[derive(Clone, Copy, Default)]
struct Cursor {
    fetched: u64,
    pos: usize,
    end: usize,
}

#[derive(Clone, Copy)]
enum Phase {
    Receiving,
    /// Writing the resident groups, in `ws.order`, as run `run`; `written` are committed.
    Spilling {
        run: u64,
        written: usize,
        then: Then,
    },
    Merging(Merge),
    /// Waiting for `run` to be sealed; then `after` releases what the run now holds.
    Sealing {
        run: Run,
        after: AfterSeal,
    },
    /// Discarding the `left` oldest runs, which the last pass merged; then continuing `then`.
    Discarding {
        left: usize,
        then: Then,
    },
    /// Sending resident groups from `next` as output frames (there are no runs).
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
    /// Discard the pass's `inputs` oldest runs, then continue `then`.
    Pass { inputs: usize, then: Then },
}

#[derive(Clone, Copy)]
enum Then {
    Receive,
    Finish,
}

#[derive(Clone, Copy)]
enum Sink {
    /// A new run, `groups` of it committed.
    Run {
        id: u64,
        groups: u64,
    },
    Frames,
}

#[derive(Clone, Copy)]
enum Io {
    Write {
        run: u64,
        len: usize,
    },
    Read {
        run: u64,
        offset: u64,
        cursor: usize,
        len: usize,
    },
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
    /// Column directory of the frame being opened.
    columns: Vec<Column>,
    /// Where the pending frame's next rows are decoded from.
    slots: Box<[Slot]>,
    /// A decoded slice of the pending frame; in the final merge, the groups of the next output
    /// frame. `frame_rows` rows.
    keys: Box<[u64]>,
    rows: Box<[u64]>,
    /// Resident group ids sorted by key, while spilling.
    order: Box<[u32]>,
    /// One spill write.
    spill: Box<[u8]>,
    /// One read block per merge input.
    merge: Box<[u8]>,
    /// The merge's current group (key, then row).
    held: Box<[u64]>,
    /// The run record being merged.
    record: Box<[u64]>,
    /// One output frame and an End frame.
    frame: Box<[u8]>,
    /// An output frame's groups as columns, while it is encoded.
    cells: Box<[i64]>,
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
                table::bytes_for(config.groups, d.key_words, d.row_words)?,
            ),
            (s.columns(), size_of::<Column>()),
            (s.slots(), size_of::<Slot>()),
            // Decoded keys and rows, then `held` and `record`: one run record each.
            (add(d.frame_rows, 2)?, d.record),
            (config.groups, size_of::<u32>()),
            // The merge blocks and the spill block.
            (add(config.fan_in, 1)?, d.block),
            (1, MAX_FRAME + HEADER_BYTES),
            (mul(d.frame_rows, pwcl::cell_columns(s))?, size_of::<i64>()),
            (add(config.max_runs, 1)?, size_of::<Run>()),
            (config.fan_in, size_of::<Cursor>() + size_of::<u32>()),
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
        let (s, kw, rw) = (&config.schema, dims.key_words, dims.row_words);
        let mut streams = vec_with(config.inputs)?;
        for _ in 0..config.inputs {
            streams.push(StreamState::new(filled(config.stream_bytes, 0)?));
        }
        let table = GroupTable::new(config.groups, kw, rw)?;
        let ws = Workspace {
            columns: vec_with(s.columns())?,
            slots: filled(s.slots(), Slot::default())?,
            keys: filled(dims.frame_rows * kw, 0)?,
            rows: filled(dims.frame_rows * rw, 0)?,
            order: filled(config.groups, 0)?,
            spill: filled(dims.block, 0)?,
            merge: filled(config.fan_in * dims.block, 0)?,
            held: filled(kw + rw, 0)?,
            record: filled(kw + rw, 0)?,
            frame: filled(MAX_FRAME + HEADER_BYTES, 0)?,
            cells: filled(dims.frame_rows * pwcl::cell_columns(s), 0)?,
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
            frames_sent: 0,
            phase: Phase::Receiving,
            pending: None,
            next_op: 0,
            cursors: filled(config.fan_in, Cursor::default())?,
            heap: filled(config.fan_in, 0)?,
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
    if config.io_records == 0 || config.fan_in < 2 || config.max_runs == 0 {
        return Err(invalid("io_records, fan_in or max_runs"));
    }
    let s = &config.schema;
    let (key_words, row_words) = (s.key_words(), s.row_words());
    let record = mul(add(key_words, row_words)?, 8)?;
    Ok(Dims {
        key_words,
        row_words,
        record,
        block: mul(config.io_records, record)?,
        frame_rows: pwcl::frame_rows(s),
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
        (Phase::Spilling { written, .. }, Io::Write { len, .. }) => {
            *written += len / r.dims.record;
        }
        (
            Phase::Merging(Merge {
                sink: Sink::Run { groups, .. },
                buffered,
                ..
            }),
            Io::Write { .. },
        ) => {
            *groups += *buffered as u64;
            *buffered = 0;
        }
        (Phase::Merging(m), Io::Read { cursor, len, .. }) => {
            let mut m = *m;
            let c = &mut r.cursors[cursor];
            c.fetched += len as u64;
            (c.pos, c.end) = (0, len);
            m.opened = m.opened.max(cursor + 1);
            m.heap_len = spill::push_input(r, m.heap_len, cursor);
            r.phase = Phase::Merging(m);
        }
        (Phase::Merging(m), Io::Output { .. }) => {
            m.buffered = 0;
            r.frames_sent += 1;
        }
        (&mut Phase::Sealing { run, after }, Io::Seal { .. }) => spill::sealed(r, run, after),
        (Phase::Discarding { left, .. }, Io::Discard { .. }) => {
            r.runs.remove(0);
            *left -= 1;
        }
        (Phase::Emitting { next }, Io::Output { rows, .. }) => {
            *next += rows;
            r.frames_sent += 1;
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
            Phase::Emitting { next } => emit(r, next),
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
        (_, Some((op, Io::Write { run, len }))) => Action::Write {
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
                    len,
                },
            )),
        ) => Action::Read {
            op,
            run,
            offset,
            buf: &mut r.ws.merge[cursor * r.dims.block..][..len],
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
    let (start, end) = f.decoded;
    if f.next == end && end == f.rows {
        stream::consume(&mut r.streams[f.stream], f.frame);
        r.passed_rows = r
            .passed_rows
            .checked_add(f.passed_rows)
            .ok_or(Error::PassedRowsOverflow)?;
        r.frame = None;
    } else if f.next == end {
        let n = (f.rows - end).min(r.dims.frame_rows);
        pwcl::decode_rows(
            stream::payload(&r.streams[f.stream], f.frame),
            &r.config.schema,
            &mut r.ws.slots,
            end,
            n,
            &mut r.ws.keys,
            &mut r.ws.rows,
        )
        .map_err(|error| Error::Decode {
            stream: f.stream,
            error,
        })?;
        r.frame = Some(PendingFrame {
            decoded: (end, end + n),
            ..f
        });
    } else {
        let (kw, rw) = (r.dims.key_words, r.dims.row_words);
        let (from, to) = (f.next - start, end - start);
        let batch = Batch {
            len: to - from,
            keys: &r.ws.keys[from * kw..to * kw],
            rows: &r.ws.rows[from * rw..to * rw],
        };
        let applied = match upsert(&mut r.table, r.config.schema.aggs(), batch) {
            Ok(Consumed::All) => to - from,
            Ok(Consumed::Full(n)) => n,
            Err(error) => return Err(Error::Aggregate(error)),
        };
        r.frame = Some(PendingFrame {
            next: f.next + applied,
            ..f
        });
        // An empty table takes any row, so a spill always lets the frame advance.
        if f.next + applied < end {
            spill::start_spill(r, Then::Receive)?;
        }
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
                &mut r.ws.columns,
                &mut r.ws.slots,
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
    if !r.config.schema.grouped() && r.table.is_empty() {
        // An ungrouped aggregate over no rows is still one row: counts 0, the rest NULL.
        let zeros = &mut r.ws.rows[..r.dims.row_words];
        zeros.fill(0);
        let one = Batch {
            len: 1,
            keys: &[],
            rows: zeros,
        };
        upsert(&mut r.table, r.config.schema.aggs(), one).map_err(Error::Aggregate)?;
    }
    if r.runs.is_empty() {
        r.phase = Phase::Emitting { next: 0 };
    } else if r.table.is_empty() {
        spill::start_pass(r, Then::Finish);
    } else {
        spill::start_spill(r, Then::Finish)?;
    }
    Ok(())
}

fn emit(r: &mut Reducer, next: usize) {
    let n = (r.table.len() - next).min(r.dims.frame_rows);
    if n == 0 {
        r.phase = Phase::Closing;
        return;
    }
    let passed = unsent_passed_rows(r);
    let (keys, rows) = r.table.groups(next..next + n);
    let (ws, schema) = (&mut r.ws, &r.config.schema);
    let len = pwcl::encode(&mut ws.frame, &mut ws.cells, schema, passed, keys, rows, n);
    issue(r, Io::Output { len, rows: n });
}

fn close(r: &mut Reducer) {
    let mut len = 0;
    if r.frames_sent == 0 {
        len = pwcl::encode(
            &mut r.ws.frame,
            &mut r.ws.cells,
            &r.config.schema,
            r.passed_rows,
            &[],
            &[],
            0,
        );
    }
    stream::write_header(&mut r.ws.frame[len..], FrameKind::End, 0);
    let len = len + HEADER_BYTES;
    issue(r, Io::Output { len, rows: 0 });
}

/// The first output frame carries every input's passed rows; later frames carry none.
fn unsent_passed_rows(r: &Reducer) -> u64 {
    if r.frames_sent == 0 {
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
fn vec_with<T>(capacity: usize) -> Result<Vec<T>, ConfigError> {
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
