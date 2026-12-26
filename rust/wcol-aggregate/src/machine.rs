//! The step machine: applies the host's event, drives the reducer to its next operation and
//! returns it as an action.

use core::ops::Range;

use crate::grow::{ask_to_grow, ask_to_widen, grown};
use crate::spill::Blocks;
use crate::stream::{self, Frame, FrameKind, StreamError, StreamState, StreamStatus, HEADER_BYTES};
use crate::table::{upsert, Batch, Consumed, GroupTable, TableRows};
use crate::{
    bypass, frame, pack, schema, spill, Action, Charge, CloseIo, Error, Event, FillIo, Grown,
    Input, Meter, Op, OutputFrame, Partial, PendingFrame, Phase, Receiving, ReduceStats, Reducer,
    Sent, Setup, Source, SpillIo, Work, Workspace,
};

/// Lend `stream` the host's next `len` bytes, from `origin`, at the start of `buf`, then step
/// with [`Event::Poll`]. The reducer reads their frames where they lie, and copies only a frame
/// a buffer's end cuts. `origin` says how much of each frame it checks ([`frame::Origin`]).
pub fn input_lend(
    r: &mut Reducer,
    stream: usize,
    buf: Box<[u8]>,
    len: usize,
    origin: frame::Origin,
) -> Result<(), Error> {
    let s = input_stream(r, stream)?;
    stream::lend(s, buf, len, origin).map_err(|error| Error::Stream { stream, error })
}

fn input_stream(r: &mut Reducer, stream: usize) -> Result<&mut StreamState, Error> {
    let s = r.input.streams.get_mut(stream);
    s.ok_or(Error::NoSuchStream(stream))
}

/// `stream`'s lent buffer back, once the reducer has read every whole frame in it. The
/// reducer asks for input only then, so a host reclaims each stream's buffer on
/// [`Action::NeedInput`].
pub fn input_reclaim(r: &mut Reducer, stream: usize) -> Option<Box<[u8]>> {
    r.input.streams.get_mut(stream).and_then(stream::reclaim)
}

/// Bytes the reducer copied from lent buffers: frames their ends cut.
pub fn input_carried(r: &Reducer) -> u64 {
    r.input.streams.iter().map(stream::carried).sum()
}

/// Apply `event`, run until the reducer needs something from the host, and say what.
pub fn step(r: &mut Reducer, event: Event) -> Action<'_> {
    r.meter.begin_step();
    if !matches!(r.phase, Phase::Finished | Phase::Failed(_)) {
        if let Err(error) = advance(r, event) {
            r.phase = Phase::Failed(error);
        }
    }
    r.meter.end_step();
    action(r)
}

/// Apply `event`, then go from phase to phase, which only this assigns, until one waits for the
/// host or the reducer is done.
fn advance(r: &mut Reducer, event: Event) -> Result<(), Error> {
    if let Some(next) = apply(r, event)? {
        r.phase = next;
    }
    loop {
        r.phase = match run(r) {
            Ok(Some(next)) => next,
            Ok(None) => return Ok(()),
            Err(error) => return Err(error),
        };
    }
}

/// Run the phase until it waits for the host, or is over: the next one.
fn run(r: &mut Reducer) -> Result<Option<Phase>, Error> {
    match &mut r.phase {
        Phase::Filling {
            target,
            io: io @ None,
        } => {
            let work = Work::Fill { target: *target };
            let (blocks, table) = (&mut r.spills.blocks, &mut r.resident.table);
            match fill(
                &r.setup,
                &mut r.input,
                &mut r.source,
                blocks,
                table,
                &mut r.ws,
                &mut r.meter,
            )? {
                Filled::Moved(consumed) => make_room(r, work, consumed).map(Some),
                Filled::Starved => Ok(None),
                Filled::Read(read) => {
                    *io = Some(FillIo::Read(read));
                    Ok(None)
                }
                Filled::Ended => {
                    let target = *target;
                    spill::end_fill(r, target).map(Some)
                }
            }
        }
        Phase::Spilling {
            spill,
            io: io @ None,
        } => {
            r.meter.charge(Charge::Other);
            *io = spill::spill(
                &r.setup,
                &r.resident,
                &mut r.spills,
                spill,
                &mut r.ws,
                &mut r.meter,
            )?;
            match (io, *spill) {
                (Some(_), _) => Ok(None),
                (None, spill) => spill::sealed(r, spill).map(Some),
            }
        }
        Phase::Folding(None) => spill::fold(r).map(Some),
        Phase::Sending {
            next,
            io: io @ None,
        } => {
            r.meter.charge(Charge::Finalize);
            *io = spill::send(&r.setup, &r.resident.table, *next, &mut r.ws, &mut r.meter)?;
            match io {
                Some(_) => Ok(None),
                None => Ok(Some(spill::output_done(r))),
            }
        }
        Phase::Closing(io @ None) => {
            r.meter.charge(Charge::Output);
            *io = Some(close(&r.setup, r.frame_sent));
            Ok(None)
        }
        // It waits, or is done.
        _ => Ok(None),
    }
}

/// Apply `event`: the phase after the one it ends, if it ends it. A stale or duplicate completion
/// does nothing.
fn apply(r: &mut Reducer, event: Event) -> Result<Option<Phase>, Error> {
    match event {
        Event::Done(op) if op == r.op => {
            r.op = Op(op.0 + 1);
            complete(r)
        }
        Event::Refused(op) if op == r.op => {
            r.op = Op(op.0 + 1);
            refuse(r, op)
        }
        Event::IoFailed(op) if op == r.op => Err(Error::Io(op)),
        Event::InputEnded { stream } => {
            stream::end(input_stream(r, stream)?);
            Ok(None)
        }
        Event::InputAbsent { stream } => {
            stream::absent(input_stream(r, stream)?)
                .map_err(|error| Error::Stream { stream, error })?;
            Ok(None)
        }
        Event::Poll | Event::Done(_) | Event::Refused(_) | Event::IoFailed(_) => Ok(None),
    }
}

/// The host completed what the phase waits for: record it. A completed seal commits its run.
fn complete(r: &mut Reducer) -> Result<Option<Phase>, Error> {
    match &mut r.phase {
        Phase::Filling { io, .. } => {
            if let Some(FillIo::Grow(growth)) = io.take() {
                grown(&mut r.resident, &mut r.spills.blocks, &mut r.meter, growth)?;
            }
        }
        Phase::Folding(io) => {
            if let Some(growth) = io.take() {
                grown(&mut r.resident, &mut r.spills.blocks, &mut r.meter, growth)?;
            }
        }
        Phase::Spilling { spill, io } => match io.take() {
            Some(SpillIo::Write { len, groups }) => {
                spill.written += groups;
                spill.run.bytes += len as u64;
            }
            Some(SpillIo::KeepBlocks { extra }) => r.spills.blocks.granted += extra,
            Some(SpillIo::Seal) => {
                let spill = *spill;
                return spill::sealed(r, spill).map(Some);
            }
            None => {}
        },
        Phase::Sending { next, io } => {
            if let Some(sent) = io.take() {
                *next += sent.groups;
                r.frame_sent = true;
            }
        }
        Phase::Closing(io) => match io.take() {
            Some(CloseIo::Empty { .. }) => r.frame_sent = true,
            Some(CloseIo::End) => return Ok(Some(Phase::Finished)),
            None => {}
        },
        Phase::Finished | Phase::Failed(_) => {}
    }
    Ok(None)
}

/// The host refused what the phase waits for, operation `op`: do without. Only bytes may be
/// refused: a refused write or read failed.
fn refuse(r: &mut Reducer, op: Op) -> Result<Option<Phase>, Error> {
    let (work, growth) = match &mut r.phase {
        Phase::Filling {
            target,
            io: Some(FillIo::Grow(growth)),
        } => (Work::Fill { target: *target }, *growth),
        Phase::Folding(Some(growth)) => (Work::Fold, *growth),
        Phase::Spilling {
            spill,
            io: io @ Some(SpillIo::KeepBlocks { .. }),
        } => {
            (spill.run.refused, *io) = (true, None);
            return Ok(None);
        }
        _ => return Err(Error::Io(op)),
    };
    let refused = &mut r.meter.stats.spill.refused;
    match growth.of {
        Grown::Table { part, .. } => {
            *refused.of(part) += 1;
            spill::no_room(r, work, part).map(Some)
        }
        Grown::Widen(w) => {
            refused.widen += 1;
            spill::spill_for(r, work, Some(w)).map(Some)
        }
    }
}

fn action(r: &mut Reducer) -> Action<'_> {
    let op = r.op;
    let (bytes, partial) = match &r.phase {
        Phase::Filling {
            io: Some(FillIo::Read(read)),
            ..
        } => {
            return Action::Read {
                op,
                run: read.run,
                offset: read.offset,
                until: read.until,
                buf: &mut r.ws.read[read.keep..][..read.len],
            }
        }
        Phase::Filling {
            io: Some(FillIo::Grow(growth)),
            ..
        }
        | Phase::Folding(Some(growth)) => {
            return Action::Grow {
                op,
                extra_bytes: growth.extra,
                temporary_bytes: growth.temporary,
            }
        }
        Phase::Spilling {
            spill,
            io: Some(io),
        } => {
            let run = spill.run.id;
            return match *io {
                SpillIo::Write { len, .. } => Action::Write {
                    op,
                    run,
                    bytes: &r.ws.spill[..len],
                },
                SpillIo::Seal => Action::Seal { op, run },
                SpillIo::KeepBlocks { extra } => Action::Grow {
                    op,
                    extra_bytes: extra,
                    temporary_bytes: 0,
                },
            };
        }
        &Phase::Sending {
            next,
            io: Some(Sent { groups, bytes }),
        } => (bytes, Some(sent(r, next..next + groups))),
        &Phase::Closing(Some(CloseIo::Empty { bytes })) => (bytes, Some(sent(r, 0..0))),
        Phase::Closing(Some(CloseIo::End)) => (HEADER_BYTES, None),
        Phase::Finished => return Action::Finished,
        Phase::Failed(error) => return Action::Failed(*error),
        // Every open stream is waiting: any other phase runs until it waits or is over.
        Phase::Filling { io: None, .. }
        | Phase::Spilling { io: None, .. }
        | Phase::Folding(None)
        | Phase::Sending { io: None, .. }
        | Phase::Closing(None) => return Action::NeedInput,
    };
    let frame = OutputFrame { bytes, partial };
    Action::Output { op, frame }
}

/// What one move of filling the table came to.
pub(crate) enum Filled {
    /// Rows taken as far as the table had room for them, or none to take yet.
    Moved(Consumed),
    /// Every open stream needs bytes.
    Starved,
    /// The partition's next bytes are the host's to read.
    Read(spill::Read),
    /// The source has no more rows.
    Ended,
}

/// Take the source's rows into the table, move after move, until one needs more than the last
/// left it.
fn fill(
    setup: &Setup,
    input: &mut Input,
    source: &mut Source,
    blocks: &mut Blocks,
    table: &mut GroupTable,
    ws: &mut Workspace,
    meter: &mut Meter,
) -> Result<Filled, Error> {
    loop {
        let filled = match source {
            Source::Streams(from) => receive(setup, input, from, table, ws, meter),
            Source::Partition(b) => spill::rebuild(setup, b, blocks, table, ws, meter),
        };
        if !matches!(filled, Ok(Filled::Moved(Consumed::All))) {
            return filled;
        }
    }
}

/// One move on the pending frame: decode its next slice, apply the decoded rows, or release it
/// once every row is applied; or take the next frame.
fn receive(
    setup: &Setup,
    input: &mut Input,
    from: &mut Receiving,
    table: &mut GroupTable,
    ws: &mut Workspace,
    meter: &mut Meter,
) -> Result<Filled, Error> {
    let Some(f) = &mut from.frame else {
        return take_frame(setup, input, from, table, ws, meter);
    };
    let stream = &mut input.streams[f.stream];
    let (_, end) = f.decoded;
    match (f.next == end, end == f.header.rows) {
        (true, true) => {
            meter.charge(Charge::Release);
            stream::consume(stream, f.frame);
            input.passed_rows = input
                .passed_rows
                .checked_add(f.header.passed_rows)
                .ok_or(Error::PassedRowsOverflow)?;
            from.frame = None;
        }
        (true, false) => {
            meter.charge(Charge::Decode);
            decode_slice(setup, stream, f, ws);
        }
        (false, _) => {
            meter.charge(Charge::Upsert);
            let payload = stream::payload(stream, f.frame);
            return apply_slice(payload, f, &mut from.intake, table, ws, &mut meter.stats)
                .map(Filled::Moved);
        }
    }
    Ok(Filled::Moved(Consumed::All))
}

/// Look for a frame, from the stream after the last one's, and take it. Once every stream has
/// ended, there is none.
fn take_frame(
    setup: &Setup,
    input: &mut Input,
    from: &mut Receiving,
    table: &mut GroupTable,
    ws: &mut Workspace,
    meter: &mut Meter,
) -> Result<Filled, Error> {
    meter.charge(Charge::Inspect);
    let mut waiting = false;
    let n = input.streams.len();
    for stream in (input.next..n).chain(0..input.next) {
        let s = &mut input.streams[stream];
        match stream::inspect(s) {
            StreamStatus::FrameReady(frame) => {
                input.next = (stream + 1) % n;
                match frame.kind {
                    FrameKind::End => stream::consume(s, frame),
                    FrameKind::Partial => {
                        meter.charge(Charge::Open);
                        from.frame = Some(open_frame(setup, s, stream, frame, &mut meter.stats)?);
                    }
                    kind => return Err(Error::UnexpectedFrame { stream, kind }),
                }
                return Ok(Filled::Moved(Consumed::All));
            }
            StreamStatus::NeedBytes => waiting = true,
            StreamStatus::Ended => {}
            StreamStatus::Invalid(StreamError::OutOfMemory) => return Err(Error::OutOfMemory),
            StreamStatus::Invalid(error) => return Err(Error::Stream { stream, error }),
        }
    }
    if waiting {
        return Ok(Filled::Starved);
    }
    meter.charge(Charge::Other);
    if !setup.config.schema.grouped() && table.is_empty() {
        add_null_row(setup, table, ws)?;
    }
    Ok(Filled::Ended)
}

/// Check `frame`, ready at the cursor of stream `stream`, `s`, whole.
fn open_frame(
    setup: &Setup,
    s: &StreamState,
    stream: usize,
    frame: Frame,
    stats: &mut ReduceStats,
) -> Result<PendingFrame, Error> {
    let payload = stream::payload(s, frame);
    let header = frame::open(payload, &setup.config.schema, stream::origin(s))
        .map_err(|error| Error::Decode { stream, error })?;
    stats.taken.note(payload.len(), header.rows);
    Ok(PendingFrame {
        stream,
        frame,
        header,
        next: 0,
        decoded: (0, 0),
    })
}

/// Copy `f`'s next slice of rows, of stream `s`, into the workspace.
fn decode_slice(setup: &Setup, s: &StreamState, f: &mut PendingFrame, ws: &mut Workspace) {
    let end = f.decoded.1;
    let n = (f.header.rows - end).min(setup.dims.frame_rows);
    frame::decode_rows(
        stream::payload(s, f.frame),
        &setup.config.schema,
        &f.header,
        end..end + n,
        frame::RowsOut {
            key_offsets: &mut ws.key_offsets,
            hashes: &mut ws.hashes,
            states: &mut ws.rows,
        },
    );
    f.decoded = (end, end + n);
}

/// Apply `f`'s decoded rows not yet applied, as far as the table has room.
fn apply_slice(
    payload: &[u8],
    f: &mut PendingFrame,
    intake: &mut bypass::Intake,
    table: &mut GroupTable,
    ws: &mut Workspace,
    stats: &mut ReduceStats,
) -> Result<Consumed, Error> {
    // `record` holds one row.
    let ((start, end), rw) = (f.decoded, ws.record.len());
    let (from, to) = (f.next - start, end - start);
    let batch = Batch {
        key_offsets: &ws.key_offsets[from..=to],
        keys: f.header.keys(payload),
        hashes: &ws.hashes[from..to],
        rows: &ws.rows[from * rw..to * rw],
        sketches: f.header.sketches(payload),
    };
    let before = table.len();
    let consumed = upsert(table, batch, &mut ws.ids).map_err(Error::Aggregate)?;
    let applied = upserted(table, stats, consumed, before, to - from)?;
    match intake {
        bypass::Intake::ByKey { brought, saved } => {
            let ends = &ws.key_offsets[from..=from + applied];
            let (b, s) = bypass::took(ends, &ws.ids[..applied], before, bypass::fixed(rw));
            (*brought, *saved) = (*brought + b, *saved + s);
        }
        bypass::Intake::Append { .. } => stats.appended += applied as u64,
    }
    f.next += applied;
    Ok(consumed)
}

/// The rows of `rows` an upsert applied to `table`, which held `before` groups, counted in
/// `stats`.
pub(crate) fn upserted(
    table: &GroupTable,
    stats: &mut ReduceStats,
    consumed: Consumed,
    before: usize,
    rows: usize,
) -> Result<usize, Error> {
    let applied = match consumed {
        Consumed::All => rows,
        // `key_bytes` holds a longest key and `sketch_bytes` longest sketches, so an empty
        // table takes any row. One whose columns are too narrow refits ([`ask_to_widen`]).
        Consumed::Full(0, _) if table.is_empty() => {
            return Err(Error::Internal("an empty table took no row"))
        }
        Consumed::Full(n, _) | Consumed::Narrow(n, _) => n,
    };
    let new = table.len().saturating_sub(before);
    stats.new_groups += new as u64;
    stats.old_groups += applied.saturating_sub(new) as u64;
    Ok(applied)
}

/// Make room for the row an upsert stopped at, if it did, as part of `work`: grow the table,
/// widen a column, or spill. An empty table takes any row, so a spill lets the rows advance.
fn make_room(r: &mut Reducer, work: Work, consumed: Consumed) -> Result<Phase, Error> {
    match consumed {
        Consumed::All => Ok(work.phase(None)),
        Consumed::Full(_, part) => ask_to_grow(r, work, part),
        Consumed::Narrow(_, w) => ask_to_widen(r, work, w),
    }
}

/// An ungrouped aggregate over no rows is still one row: counts 0, the rest NULL. As a pair, its
/// value is NULL, which a COUNT(DISTINCT) does not count.
fn add_null_row(setup: &Setup, table: &mut GroupTable, ws: &mut Workspace) -> Result<(), Error> {
    let schema = &setup.config.schema;
    let (mut null, mut key) = ([0; pack::MAX_FIXED], [0; pack::MAX_FIXED]);
    let len = schema::null_key(schema, &mut null);
    let packing = schema.packing();
    let stored = packing.stored_len(&pack::CANONICAL, &null[..len]);
    packing.store(&pack::CANONICAL, &null[..len], &mut key);
    let zeros = &mut ws.rows[..setup.dims.row_words];
    zeros.fill(0);
    let one = Batch {
        key_offsets: &[0, stored as u32],
        keys: &key,
        hashes: &[schema::key_hash(schema, &key[..stored])],
        rows: zeros,
        sketches: &[],
    };
    // Empty states fit any widths.
    upsert(table, one, &mut ws.ids).map_err(Error::Aggregate)?;
    Ok(())
}

/// An empty partial if no frame has been sent, then the End frame, each an output of its own.
fn close(setup: &Setup, frame_sent: bool) -> CloseIo {
    match frame_sent {
        true => CloseIo::End,
        false => CloseIo::Empty {
            bytes: HEADER_BYTES + frame::bytes(setup.config.written(), 0, 0, 0),
        },
    }
}

/// The table's groups `ids` as a Partial frame, labelled as every output is. The first frame
/// sent carries every input's passed rows; later frames carry none.
fn sent(r: &mut Reducer, ids: Range<usize>) -> Partial<'_> {
    Partial {
        schema: r.setup.config.written(),
        label: r.setup.dims.label,
        passed: if r.frame_sent { 0 } else { r.input.passed_rows },
        groups: table_rows(&r.resident.table, &r.setup.written_at, &mut r.ws, ids),
    }
}

/// `table`'s groups `ids`, as rows of [`Config::written`], which have its aggregates `at` these
/// words ([`Reducer::written_at`]).
///
/// [`Config::written`]: crate::Config::written
pub(crate) fn table_rows<'a>(
    table: &'a GroupTable,
    at: &'a [usize],
    ws: &'a mut Workspace,
    ids: Range<usize>,
) -> TableRows<'a, Range<u32>> {
    TableRows {
        table,
        // Ids are below `u32::MAX` ([`table::bytes_for`]).
        ids: ids.start as u32..ids.end as u32,
        at,
        row: &mut ws.written,
    }
}
