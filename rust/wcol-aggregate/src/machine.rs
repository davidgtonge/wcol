//! The step machine: applies the host's event, drives the reducer to its next operation and
//! returns it as an action.
//!
//! [`advance`] alone moves the reducer from phase to phase, and only this module's functions say
//! which comes next: what they call gets [`Common`], which has no phase in it. A step returns
//! only once the phase waits for the host, or is final:
//!
//! | [`Phase`] | Waits for | Goes on to |
//! |---|---|---|
//! | `Receiving` | input, a growth | `Spilling`, when a row finds no room; at the streams' end, *E* |
//! | `Rebuilding` | a read, a growth | `Spilling`, when a row finds no room; at the partition's end, *E* |
//! | `Spilling` | a write, a seal, room for blocks | as its [`Then`] says: `Receiving`, `Rebuilding` or *N* |
//! | `Folding` | a growth | `Sending`; `Spilling`, when it is refused |
//! | `Sending` | an output | `Sending`, the next frame; *N* after the last |
//! | `Closing` | an output: the empty partial, or the End frame | `Closing`, `Finished` |
//! | `Finished`, `Failed` | nothing | nothing |
//!
//! - *E*, a source's end ([`end_fill`]). If it spilled: `Spilling` the groups left, or *N* with
//!   none left. If not: `Sending`; but pairs that need room to fold wait in `Folding` first, and
//!   those whose group the next partition goes on folding go to *N*.
//! - *N*, the next partition ([`next_partition`]): `Rebuilding`, or `Closing` once none is left,
//!   or a cut to any has all its groups.
//!
//! A phase with nothing to wait for is passed over, as `Sending` no groups, and any phase may
//! go to `Failed`. Each event in each phase is in [`advance`], [`run`] and [`answer_phase`], and
//! is tried by `tests/events.rs`; what holds whenever a step returns is checked by `check.rs`.

use core::ops::Range;

#[cfg(debug_assertions)]
use crate::check;
use crate::grow::{answered, ask, give_back, refit};
use crate::spill::{Folded, Folds, Parts, Rebuild, Rebuilt, Target};
use crate::stream::{self, Frame, FrameKind, StreamError, StreamState, StreamStatus, HEADER_BYTES};
use crate::table::{upsert, Batch, Consumed, Find, GroupTable, TableRows};
use crate::{
    bypass, frame, pack, schema, spill, Action, At, Charge, Common, Error, Event, Input, Meter, Op,
    OutputFrame, Partial, PendingFrame, Phase, RebuildWait, Receiving, ReduceStats, Reducer, Room,
    Setup, Short, Source, Spill, SpillWait, Then, Workspace,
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
    let s = r.common.input.streams.get_mut(stream);
    s.ok_or(Error::NoSuchStream(stream))
}

/// `stream`'s lent buffer back, once the reducer has read every whole frame in it. The
/// reducer asks for input only then, so a host reclaims each stream's buffer on
/// [`Action::NeedInput`].
pub fn input_reclaim(r: &mut Reducer, stream: usize) -> Option<Box<[u8]>> {
    let s = r.common.input.streams.get_mut(stream);
    s.and_then(stream::reclaim)
}

/// Bytes the reducer copied from lent buffers: frames their ends cut.
pub fn input_carried(r: &Reducer) -> u64 {
    let streams = r.common.input.streams.iter();
    streams.map(stream::carried).sum()
}

/// The host's answer to the operation a phase waits for. A failure ends the reducer in any.
#[derive(Clone, Copy)]
pub(crate) enum Answer {
    Done,
    Refused,
}

/// An answer where a phase waits for none: [`Reducer::op`] is then one no host has seen.
const UNASKED: Error = Error::Internal("an answer to an operation no phase asked for");
/// A step returned between two rows: [`receiving`] and [`rebuilding`] return only with a wait.
const NOT_WAITING: Error = Error::Internal("a phase stopped with nothing to wait for");
/// A frame came after an output frame carried the passed rows of them all.
const SENT_EARLY: Error = Error::Internal("a frame was sent before the streams ended");

/// Apply `event`, run until the reducer needs something from the host, and say what.
pub fn step(r: &mut Reducer, event: Event) -> Action<'_> {
    #[cfg(debug_assertions)]
    let before = check::before(r, event);
    r.common.meter.begin_step();
    if let Err(error) = advance(r, event) {
        r.phase = Phase::Failed(error);
    }
    r.common.meter.end_step();
    #[cfg(debug_assertions)]
    check::after(r, before);
    action(r)
}

/// Apply `event`, then go from phase to phase, which only this assigns, until one waits for the
/// host. A finished or failed reducer stays so whatever the event.
fn advance(r: &mut Reducer, event: Event) -> Result<(), Error> {
    if let Phase::Finished | Phase::Failed(_) = r.phase {
        return Ok(());
    }
    let answer = match event {
        Event::Done(op) if op == r.op => Some(Answer::Done),
        Event::Refused(op) if op == r.op => Some(Answer::Refused),
        Event::IoFailed(op) if op == r.op => return Err(Error::Io(op)),
        Event::InputEnded { stream } => {
            stream::end(input_stream(r, stream)?);
            None
        }
        Event::InputAbsent { stream } => {
            stream::absent(input_stream(r, stream)?)
                .map_err(|error| Error::Stream { stream, error })?;
            None
        }
        // A stale or duplicate answer says nothing: what the phase waits for is asked again.
        Event::Poll | Event::Done(_) | Event::Refused(_) | Event::IoFailed(_) => None,
    };
    let mut next = match answer {
        Some(answer) => answer_phase(r, answer),
        None => run(r),
    };
    loop {
        // Matched, not `?`: that would copy a phase's bytes at every step, for the few that end
        // one.
        match next {
            Ok(Some(phase)) => r.phase = phase,
            Ok(None) => return Ok(()),
            Err(error) => return Err(error),
        }
        next = run(r);
    }
}

/// Run a phase that can go on without the host's answer, until it waits or ends: the phase after
/// it, if it ends.
fn run(r: &mut Reducer) -> Result<Option<Phase>, Error> {
    let c = &mut r.common;
    match &mut r.phase {
        Phase::Receiving { from, parts } => match from.at {
            At::Between | At::Applying(_) => receiving(c, from, *parts, Room::Made),
            At::Growing(..) => Ok(None),
        },
        Phase::Rebuilding { of, parts, wait } => match wait {
            None => rebuilding(c, of, *parts, wait, Room::Made),
            Some(_) => Ok(None),
        },
        Phase::Spilling { .. }
        | Phase::Folding { .. }
        | Phase::Sending { .. }
        | Phase::Closing
        | Phase::Finished
        | Phase::Failed(_) => Ok(None),
    }
}

/// The host answered what the phase waits for: go on with it, to the phase after it, if it ends.
/// Only bytes to hold may be refused: a refused write, read or output failed.
fn answer_phase(r: &mut Reducer, answer: Answer) -> Result<Option<Phase>, Error> {
    let (op, c) = (r.op, &mut r.common);
    r.op = Op(op.0 + 1);
    match (&mut r.phase, answer) {
        (Phase::Receiving { from, parts }, answer) => match from.at {
            At::Growing(frame, growth) => {
                from.at = At::Applying(frame);
                let room = answered(c, growth, answer)?;
                receiving(c, from, *parts, room)
            }
            At::Between | At::Applying(_) => Err(UNASKED),
        },
        (Phase::Rebuilding { of, parts, wait }, answer) => match (wait.take(), answer) {
            (Some(RebuildWait::Read(read)), Answer::Done) => {
                spill::read_done(of, read.keep, read.len);
                rebuilding(c, of, *parts, wait, Room::Made)
            }
            (Some(RebuildWait::Read(_)), Answer::Refused) => Err(Error::Io(op)),
            (Some(RebuildWait::Grow(growth)), answer) => {
                let room = answered(c, growth, answer)?;
                rebuilding(c, of, *parts, wait, room)
            }
            (None, _) => Err(UNASKED),
        },
        (Phase::Spilling { spill, then, wait }, answer) => {
            match (*wait, answer) {
                (SpillWait::Write { len, groups }, Answer::Done) => {
                    spill.written += groups;
                    spill.run.bytes += len as u64;
                }
                (SpillWait::KeepBlocks { extra }, Answer::Done) => c.spills.blocks.granted += extra,
                (SpillWait::KeepBlocks { .. }, Answer::Refused) => spill.run.refused = true,
                (SpillWait::Seal, Answer::Done) => return sealed(c, spill, then).map(Some),
                (SpillWait::Write { .. } | SpillWait::Seal, Answer::Refused) => {
                    return Err(Error::Io(op))
                }
            }
            match spill::spill(c, spill)? {
                Some(next) => {
                    *wait = next;
                    Ok(None)
                }
                None => sealed(c, spill, then).map(Some),
            }
        }
        (
            &mut Phase::Folding {
                source,
                split,
                growth,
            },
            answer,
        ) => {
            let room = answered(c, growth, answer)?;
            fold(c, source, split, Folds::WHOLE, room).map(Some)
        }
        (Phase::Sending { next, sent }, Answer::Done) => {
            c.input.passed_rows = None;
            send(c, *next + sent.groups).map(Some)
        }
        (Phase::Closing, Answer::Done) => Ok(Some(match c.input.passed_rows.take() {
            Some(_) => close(c),
            None => Phase::Finished,
        })),
        (Phase::Sending { .. } | Phase::Closing, Answer::Refused) => Err(Error::Io(op)),
        (Phase::Finished | Phase::Failed(_), _) => Ok(None),
    }
}

fn action(r: &mut Reducer) -> Action<'_> {
    let (op, c) = (r.op, &mut r.common);
    let (bytes, partial) = match &r.phase {
        Phase::Receiving { from, .. } => match &from.at {
            At::Between => return Action::NeedInput,
            At::Growing(_, growth) => return grow(op, growth),
            At::Applying(_) => return Action::Failed(NOT_WAITING),
        },
        Phase::Rebuilding { wait, .. } => match wait {
            Some(RebuildWait::Read(read)) => {
                return Action::Read {
                    op,
                    run: read.run,
                    offset: read.offset,
                    until: read.until,
                    buf: &mut c.ws.read[read.keep..][..read.len],
                }
            }
            Some(RebuildWait::Grow(growth)) => return grow(op, growth),
            None => return Action::Failed(NOT_WAITING),
        },
        Phase::Spilling { spill, wait, .. } => {
            let run = spill.run.id;
            return match *wait {
                SpillWait::Write { len, .. } => Action::Write {
                    op,
                    run,
                    bytes: &c.ws.spill[..len],
                },
                SpillWait::Seal => Action::Seal { op, run },
                SpillWait::KeepBlocks { extra } => Action::Grow {
                    op,
                    extra_bytes: extra,
                    temporary_bytes: 0,
                },
            };
        }
        Phase::Folding { growth, .. } => return grow(op, growth),
        &Phase::Sending { next, sent } => (sent.bytes, Some(partial(c, next..next + sent.groups))),
        Phase::Closing => match c.input.passed_rows {
            Some(_) => {
                let empty = frame::bytes(c.setup.config.written(), 0, 0, 0);
                (HEADER_BYTES + empty, Some(partial(c, 0..0)))
            }
            None => (HEADER_BYTES, None),
        },
        Phase::Finished => return Action::Finished,
        Phase::Failed(error) => return Action::Failed(*error),
    };
    let frame = OutputFrame { bytes, partial };
    Action::Output { op, frame }
}

fn grow(op: Op, growth: &crate::Growth) -> Action<'static> {
    Action::Grow {
        op,
        extra_bytes: growth.extra,
        temporary_bytes: growth.temporary,
    }
}

/// Take the streams' rows, once the table got `room` for the next, until the host must grow the
/// table or bring input, or the phase ends. An empty table takes any row, so a spill lets the
/// rows advance.
fn receiving(
    c: &mut Common,
    from: &mut Receiving,
    parts: Parts,
    mut room: Room,
) -> Result<Option<Phase>, Error> {
    loop {
        match (room, &from.at) {
            (Room::Made, _) => {}
            (Room::Grow(growth), &At::Applying(frame)) => {
                from.at = At::Growing(frame, growth);
                return Ok(None);
            }
            (Room::Spill(widen), &At::Applying(frame)) => {
                let intake = from.intake;
                let then = Then::Receive {
                    frame,
                    intake,
                    widen,
                };
                return start_spill(c, parts, then).map(Some);
            }
            (Room::Grow(_) | Room::Spill(_), At::Between | At::Growing(..)) => {
                return Err(Error::Internal("room asked for with no row to take it"))
            }
        }
        let (table, ws, meter) = (&mut c.resident.table, &mut c.ws, &mut c.meter);
        room = match receive(&c.setup, &mut c.input, from, table, ws, meter) {
            Ok(Received::Short(short)) => ask(c, Source::Streams, short)?,
            Ok(Received::Starved) => return Ok(None),
            Ok(Received::Ended) => {
                return end_fill(c, Source::Streams, parts, Folds::WHOLE).map(Some)
            }
            Err(error) => return Err(error),
        };
    }
}

/// [`receiving`], of a partition's rows, until the host must read more.
fn rebuilding(
    c: &mut Common,
    of: &mut Rebuild,
    parts: Parts,
    wait: &mut Option<RebuildWait>,
    mut room: Room,
) -> Result<Option<Phase>, Error> {
    loop {
        match room {
            Room::Made => {}
            Room::Grow(growth) => {
                *wait = Some(RebuildWait::Grow(growth));
                return Ok(None);
            }
            Room::Spill(widen) => {
                return start_spill(c, parts, Then::Rebuild { of: *of, widen }).map(Some)
            }
        }
        let (table, ws, meter) = (&mut c.resident.table, &mut c.ws, &mut c.meter);
        let rebuilt = spill::rebuild(&c.setup, of, &mut c.spills.blocks, table, ws, meter);
        let source = Source::Partition {
            bytes: of.bytes,
            read: of.read,
        };
        room = match rebuilt {
            Ok(Rebuilt::Short(short)) => ask(c, source, short)?,
            Ok(Rebuilt::Read(read)) => {
                *wait = Some(RebuildWait::Read(read));
                return Ok(None);
            }
            Ok(Rebuilt::Ended) => return end_fill(c, source, parts, of.folds).map(Some),
            Err(error) => return Err(error),
        };
    }
}

/// The table has taken every row of `source`: output its groups, folding pairs into theirs, or,
/// when spills split them, spill the rest of them too.
fn end_fill(c: &mut Common, source: Source, parts: Parts, folds: Folds) -> Result<Phase, Error> {
    match parts {
        Parts::Unwritten(split) if c.setup.config.schema.pairs() => {
            fold(c, source, split, folds, Room::Made)
        }
        Parts::Unwritten(_) => output(c),
        Parts::Written(target) if c.resident.table.is_empty() => Ok(split(c, target, folds)),
        Parts::Written(_) => start_spill(c, parts, Then::Finish(folds)),
    }
}

/// Spill the resident groups to `parts`, then go on as `then`.
fn start_spill(c: &mut Common, parts: Parts, then: Then) -> Result<Phase, Error> {
    let mut spill = spill::start(c, parts)?;
    match spill::spill(c, &mut spill)? {
        Some(wait) => Ok(Phase::Spilling { spill, then, wait }),
        None => sealed(c, &spill, &then),
    }
}

/// `spill`'s run is sealed, so its groups are the partitions': go on as `then`.
fn sealed(c: &mut Common, spill: &Spill, then: &Then) -> Result<Phase, Error> {
    spill::commit(c, spill);
    // Only the receiving reducer's first spill gives anything back: from it on, a receiving
    // table grows no further than `most_held` (`receiving_room`).
    if let Then::Receive { .. } = then {
        give_back(&c.setup, &mut c.resident, &mut c.spills.blocks)?;
    }
    if let Some(w) = then.widen() {
        refit(&c.setup, &mut c.resident, &mut c.meter, w)?;
    }
    let (table, target) = (&mut c.resident.table, spill.target);
    let parts = Parts::Written(target);
    match *then {
        Then::Receive { frame, intake, .. } => {
            let (at, intake) = (At::Applying(frame), bypass::next(intake, bypass::RECEIVING));
            table.set_find(intake.find());
            let from = Receiving { at, intake };
            Ok(Phase::Receiving { from, parts })
        }
        Then::Rebuild { of, .. } => Ok(Phase::Rebuilding {
            of,
            parts,
            wait: None,
        }),
        Then::Refold { .. } => {
            table.set_find(Find::ByKey);
            Ok(split(c, target, Folds::WHOLE))
        }
        Then::Finish(folds) => {
            table.set_find(Find::ByKey);
            Ok(split(c, target, folds))
        }
    }
}

/// The source's groups are all in the partitions of `target`: rebuild them.
fn split(c: &mut Common, target: Target, folds: Folds) -> Phase {
    spill::split_ends(&mut c.spills, target, folds.ends);
    next_partition(c, folds.carried)
}

/// Rebuild the next partition, folding into the group `carried`, or close once none is left.
fn next_partition(c: &mut Common, carried: Option<usize>) -> Phase {
    match spill::next_partition(c, carried) {
        Some((of, parts)) => Phase::Rebuilding {
            of,
            parts,
            wait: None,
        },
        None => close(c),
    }
}

/// Fold the pairs of `source` in the table, once it got `room` for what they add up to, and
/// output their groups; or spill them, parted by `split`, so that each partition folds fewer.
fn fold(
    c: &mut Common,
    source: Source,
    split: spill::Split,
    folds: Folds,
    mut room: Room,
) -> Result<Phase, Error> {
    loop {
        match room {
            Room::Made => {}
            Room::Grow(growth) => {
                return Ok(Phase::Folding {
                    source,
                    split,
                    growth,
                })
            }
            Room::Spill(widen) => {
                return start_spill(c, Parts::Unwritten(split), Then::Refold { widen })
            }
        }
        room = match spill::fold(c, folds)? {
            Folded::Whole => return output(c),
            Folded::Part(key) => {
                spill::output_done(c);
                return Ok(next_partition(c, Some(key)));
            }
            Folded::Short(short) => ask(c, source, short)?,
        };
    }
}

/// Output the table's groups, which are whole: those that never spilled, or a rebuilt
/// partition's.
fn output(c: &mut Common) -> Result<Phase, Error> {
    spill::cut_groups(c);
    send(c, 0)
}

/// Send the table's groups from `next`, or, once every one is sent, go on to the next partition;
/// but a cut to any that has output every group it keeps leaves the rest unread.
fn send(c: &mut Common, next: usize) -> Result<Phase, Error> {
    if let Some(sent) = spill::send(c, next)? {
        return Ok(Phase::Sending { next, sent });
    }
    spill::output_done(c);
    Ok(match c.owed {
        0 => close(c),
        _ => next_partition(c, None),
    })
}

/// Send the End frame, or the empty partial before it.
fn close(c: &mut Common) -> Phase {
    c.meter.charge(Charge::Output);
    Phase::Closing
}

/// What the table lacks for the next row, if it does, once an upsert `consumed` rows.
pub(crate) fn short(consumed: Consumed) -> Option<Short> {
    match consumed {
        Consumed::All => None,
        Consumed::Full(_, part) => Some(Short::Of(part)),
        Consumed::Narrow(_, w) => Some(Short::Wide(w)),
    }
}

/// Why receiving stopped taking the streams' rows.
enum Received {
    /// The table has no room for the next.
    Short(Short),
    /// Every open stream needs bytes.
    Starved,
    /// Every stream has ended.
    Ended,
}

/// Take the streams' rows: decode the pending frame's next slice, apply the decoded rows, release
/// it once every row is applied, and take the next frame, until the table stops.
fn receive(
    setup: &Setup,
    input: &mut Input,
    from: &mut Receiving,
    table: &mut GroupTable,
    ws: &mut Workspace,
    meter: &mut Meter,
) -> Result<Received, Error> {
    loop {
        let At::Applying(f) = &mut from.at else {
            match take_frame(setup, input, from, meter)? {
                Taken::Frame => continue,
                Taken::Starved => return Ok(Received::Starved),
                Taken::Ended => {}
            }
            meter.charge(Charge::Other);
            if !setup.config.schema.grouped() && table.is_empty() {
                add_null_row(setup, table, ws)?;
            }
            return Ok(Received::Ended);
        };
        let stream = &mut input.streams[f.stream];
        let (_, end) = f.decoded;
        match (f.next == end, end == f.header.rows) {
            (true, true) => {
                meter.charge(Charge::Release);
                stream::consume(stream, f.frame);
                let passed = input.passed_rows.ok_or(SENT_EARLY)?;
                let passed = passed.checked_add(f.header.passed_rows);
                input.passed_rows = Some(passed.ok_or(Error::PassedRowsOverflow)?);
                from.at = At::Between;
            }
            (true, false) => {
                meter.charge(Charge::Decode);
                decode_slice(setup, stream, f, ws);
            }
            (false, _) => {
                meter.charge(Charge::Upsert);
                let payload = stream::payload(stream, f.frame);
                let consumed =
                    apply_slice(payload, f, &mut from.intake, table, ws, &mut meter.stats)?;
                if let Some(short) = short(consumed) {
                    return Ok(Received::Short(short));
                }
            }
        }
    }
}

/// What looking for the next frame found.
enum Taken {
    /// One, now pending, or an End frame, now passed.
    Frame,
    /// Every open stream needs bytes.
    Starved,
    /// Every stream has ended.
    Ended,
}

/// Look for a frame, from the stream after the last one's, and take it.
fn take_frame(
    setup: &Setup,
    input: &mut Input,
    from: &mut Receiving,
    meter: &mut Meter,
) -> Result<Taken, Error> {
    meter.charge(Charge::Inspect);
    let mut found = Taken::Ended;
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
                        from.at =
                            At::Applying(open_frame(setup, s, stream, frame, &mut meter.stats)?);
                    }
                    kind => return Err(Error::UnexpectedFrame { stream, kind }),
                }
                return Ok(Taken::Frame);
            }
            StreamStatus::NeedBytes => found = Taken::Starved,
            StreamStatus::Ended => {}
            StreamStatus::Invalid(StreamError::OutOfMemory) => return Err(Error::OutOfMemory),
            StreamStatus::Invalid(error) => return Err(Error::Stream { stream, error }),
        }
    }
    Ok(found)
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

/// The table's groups `ids` as a Partial frame, labelled as every output is. The first frame
/// sent carries every input's passed rows; later frames carry none.
fn partial(r: &mut Common, ids: Range<usize>) -> Partial<'_> {
    Partial {
        schema: r.setup.config.written(),
        label: r.setup.dims.label,
        passed: r.input.passed_rows.unwrap_or(0),
        groups: table_rows(&r.resident.table, &r.setup.written_at, &mut r.ws, ids),
    }
}

/// `table`'s groups `ids`, as rows of [`Config::written`], which have its aggregates `at` these
/// words ([`Setup::written_at`]).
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
