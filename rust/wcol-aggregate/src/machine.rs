//! The step machine: applies the host's event, drives the reducer to its next operation and
//! returns it as an action.

use core::ops::Range;

use crate::grow::{ask_to_grow, ask_to_widen, grow, widen};
use crate::stream::{self, Frame, FrameKind, StreamError, StreamState, StreamStatus, HEADER_BYTES};
use crate::table::{upsert, Batch, Consumed, GroupTable, TableRows};
use crate::{
    bypass, frame, pack, schema, spill, Action, Charge, Error, Event, Growth, Io, Op, OutputFrame,
    Partial, PendingFrame, Phase, ReduceStats, Reducer, Then, Workspace,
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
        if let Err(error) = apply(r, event).and_then(|()| drive(r)) {
            r.phase = Phase::Failed(error);
            r.pending = None;
        }
    }
    r.meter.end_step();
    action(r)
}

fn apply(r: &mut Reducer, event: Event) -> Result<(), Error> {
    match event {
        Event::Poll => {}
        Event::InputEnded { stream } => {
            stream::end(input_stream(r, stream)?);
        }
        Event::InputAbsent { stream } => {
            let s = input_stream(r, stream)?;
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
        Event::Refused(op) => {
            let Some((_, io)) = r.pending.filter(|&(pending, _)| pending == op) else {
                return Ok(());
            };
            r.pending = None;
            // Only a growth may be refused: a refused write or read failed.
            let Io::Grow { growth, .. } = io else {
                return Err(Error::Io(op));
            };
            match growth {
                Growth::Table { part, .. } => {
                    *r.meter.stats.spill.refused.of(part) += 1;
                    spill::no_room(r, part, resume(r.phase))?;
                }
                Growth::Widen(w) => {
                    r.meter.stats.spill.refused.widen += 1;
                    spill::start_spill(r, resume(r.phase), Some(w))?;
                }
                Growth::Blocks => r.spills.blocks.refused = true,
            }
        }
    }
    Ok(())
}

/// What a spill the table needs in `phase` goes on with: the input, the partition being
/// rebuilt, or, spilling the pairs a fold has no room for, the partitions it writes.
pub(super) fn resume(phase: Phase) -> Then {
    match phase {
        Phase::Rebuilding => Then::Rebuild,
        Phase::Folding => Then::Finish,
        _ => Then::Receive,
    }
}

/// Record a completed operation. The phase cannot change while an operation is pending, so
/// each operation completes in the phase that issued it. A completed seal commits its run.
fn complete(r: &mut Reducer, io: Io) -> Result<(), Error> {
    match (&mut r.phase, io) {
        (Phase::Spilling { run, written, .. }, Io::Write { len, groups, .. }) => {
            *written += groups;
            run.bytes += len as u64;
        }
        (Phase::Rebuilding, Io::Read { keep, len, .. }) => {
            let b = r
                .rebuild
                .as_mut()
                .ok_or(Error::Internal("a read for no rebuild"))?;
            spill::read_done(b, keep, len);
        }
        (Phase::Sending { next }, Io::Output { groups, .. }) => {
            *next += groups;
            r.frame_sent = true;
        }
        (&mut Phase::Sealing { run, then, widen }, Io::Seal { .. }) => {
            spill::sealed(r, run, then, widen)?
        }
        (
            _,
            Io::Grow {
                growth: Growth::Blocks,
                extra,
                ..
            },
        ) => r.spills.blocks.granted += extra,
        (
            Phase::Receiving | Phase::Rebuilding | Phase::Folding,
            Io::Grow {
                growth,
                extra,
                from_blocks,
                ..
            },
        ) => {
            r.spills.blocks.granted -= from_blocks;
            r.resident.held += extra + from_blocks;
            match growth {
                Growth::Table { part, to } => grow(&mut r.resident, &mut r.meter, part, to)?,
                Growth::Widen(w) => widen(&mut r.resident.table, &mut r.meter, w)?,
                Growth::Blocks => return Err(Error::Internal("blocks granted twice")),
            }
        }
        (Phase::Closing, Io::Output { .. }) => r.frame_sent = true,
        (Phase::Closing, Io::End) => r.phase = Phase::Finished,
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
            Phase::Spilling {
                run,
                written,
                then,
                widen,
            } => {
                r.meter.charge(Charge::Other);
                spill::spill(r, run, written, then, widen)?;
            }
            Phase::Rebuilding => spill::rebuild(r)?,
            Phase::Folding => spill::fold(r)?,
            Phase::Sending { next } => {
                r.meter.charge(Charge::Finalize);
                spill::send(r, next)?;
            }
            Phase::Sealing { run, .. } => {
                r.meter.charge(Charge::Other);
                issue(r, Io::Seal { run: run.id });
            }
            Phase::Closing => {
                r.meter.charge(Charge::Output);
                close(r);
            }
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
                    until,
                    keep,
                    len,
                },
            )),
        ) => Action::Read {
            op,
            run,
            offset,
            until,
            buf: &mut r.ws.read[keep..][..len],
        },
        (_, Some((op, Io::Seal { run }))) => Action::Seal { op, run },
        (
            _,
            Some((
                op,
                Io::Grow {
                    extra, temporary, ..
                },
            )),
        ) => Action::Grow {
            op,
            extra_bytes: extra,
            temporary_bytes: temporary,
        },
        (Phase::Sending { next }, Some((op, Io::Output { groups, bytes }))) => Action::Output {
            op,
            frame: OutputFrame {
                bytes,
                partial: Some(sent(r, next..next + groups)),
            },
        },
        (_, Some((op, Io::Output { groups, bytes }))) => Action::Output {
            op,
            frame: OutputFrame {
                bytes,
                partial: Some(sent(r, 0..groups)),
            },
        },
        (_, Some((op, Io::End))) => Action::Output {
            op,
            frame: OutputFrame::END,
        },
    }
}

pub(super) fn issue(r: &mut Reducer, io: Io) {
    r.next_op += 1;
    r.pending = Some((Op(r.next_op), io));
}

/// Apply the pending frame, or take the next one. False when every open stream needs bytes.
fn receive(r: &mut Reducer) -> Result<bool, Error> {
    if let Some(f) = r.frame {
        apply_frame(r, f)?;
        return Ok(true);
    }
    r.meter.charge(Charge::Inspect);
    let mut waiting = false;
    let mut ready = None;
    let n = r.input.streams.len();
    for stream in (r.input.next..n).chain(0..r.input.next) {
        match stream::inspect(&r.input.streams[stream]) {
            StreamStatus::FrameReady(frame) => {
                ready = Some((stream, frame));
                break;
            }
            StreamStatus::NeedBytes => waiting = true,
            StreamStatus::Ended => {}
            StreamStatus::Invalid(StreamError::OutOfMemory) => return Err(Error::OutOfMemory),
            StreamStatus::Invalid(error) => return Err(Error::Stream { stream, error }),
        }
    }
    match ready {
        Some((stream, frame)) => {
            r.input.next = (stream + 1) % n;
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
    match (f.next == end, end == f.header.rows) {
        (true, true) => {
            r.meter.charge(Charge::Release);
            release_frame(r, f)
        }
        (true, false) => {
            r.meter.charge(Charge::Decode);
            decode_slice(r, f);
            Ok(())
        }
        (false, _) => {
            r.meter.charge(Charge::Upsert);
            apply_slice(r, f)
        }
    }
}

/// Every row of `f` is applied: count its passed rows and let its stream move on.
fn release_frame(r: &mut Reducer, f: PendingFrame) -> Result<(), Error> {
    stream::consume(&mut r.input.streams[f.stream], f.frame);
    r.input.passed_rows = r
        .input
        .passed_rows
        .checked_add(f.header.passed_rows)
        .ok_or(Error::PassedRowsOverflow)?;
    r.frame = None;
    Ok(())
}

/// Copy `f`'s next slice of rows into the workspace.
fn decode_slice(r: &mut Reducer, f: PendingFrame) {
    let end = f.decoded.1;
    let n = (f.header.rows - end).min(r.setup.dims.frame_rows);
    let payload = stream::payload(&r.input.streams[f.stream], f.frame);
    let ws = &mut r.ws;
    let schema = &r.setup.config.schema;
    frame::decode_rows(
        payload,
        schema,
        &f.header,
        end..end + n,
        frame::RowsOut {
            key_offsets: &mut ws.key_offsets,
            hashes: &mut ws.hashes,
            states: &mut ws.rows,
        },
    );
    r.frame = Some(PendingFrame {
        decoded: (end, end + n),
        ..f
    });
}

/// Apply `f`'s decoded rows not yet applied, growing the table or spilling when it fills.
fn apply_slice(r: &mut Reducer, f: PendingFrame) -> Result<(), Error> {
    let ((start, end), rw) = (f.decoded, r.setup.dims.row_words);
    let (from, to) = (f.next - start, end - start);
    let payload = stream::payload(&r.input.streams[f.stream], f.frame);
    let batch = Batch {
        key_offsets: &r.ws.key_offsets[from..=to],
        keys: f.header.keys(payload),
        hashes: &r.ws.hashes[from..to],
        rows: &r.ws.rows[from * rw..to * rw],
        sketches: f.header.sketches(payload),
    };
    let before = r.resident.table.len();
    let consumed = upsert(&mut r.resident.table, batch, &mut r.ws.ids).map_err(Error::Aggregate)?;
    let applied = upserted(
        &r.resident.table,
        &mut r.meter.stats,
        consumed,
        before,
        to - from,
    )?;
    match &mut r.intake {
        bypass::Intake::ByKey { brought, saved } => {
            let ends = &r.ws.key_offsets[from..=from + applied];
            let fixed = bypass::fixed(rw);
            let (b, s) = bypass::took(ends, &r.ws.ids[..applied], before, fixed);
            (*brought, *saved) = (*brought + b, *saved + s);
        }
        bypass::Intake::Append { .. } => r.meter.stats.appended += applied as u64,
    }
    r.frame = Some(PendingFrame {
        next: f.next + applied,
        ..f
    });
    make_room(r, consumed)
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

/// Make room for the row an upsert stopped at: grow the table, widen a column, or spill. An
/// empty table takes any row, so a spill lets the rows advance.
pub(crate) fn make_room(r: &mut Reducer, consumed: Consumed) -> Result<(), Error> {
    match consumed {
        Consumed::All => Ok(()),
        Consumed::Full(_, part) => ask_to_grow(r, part),
        Consumed::Narrow(_, w) => ask_to_widen(r, w),
    }
}

fn take_frame(r: &mut Reducer, stream: usize, frame: Frame) -> Result<(), Error> {
    match frame.kind {
        FrameKind::End => stream::consume(&mut r.input.streams[stream], frame),
        FrameKind::Partial => {
            r.meter.charge(Charge::Open);
            let s = &r.input.streams[stream];
            let payload = stream::payload(s, frame);
            let header = frame::open(payload, &r.setup.config.schema, stream::origin(s))
                .map_err(|error| Error::Decode { stream, error })?;
            r.meter.stats.taken.note(payload.len(), header.rows);
            r.frame = Some(PendingFrame {
                stream,
                frame,
                header,
                next: 0,
                decoded: (0, 0),
            });
        }
        kind => return Err(Error::UnexpectedFrame { stream, kind }),
    }
    Ok(())
}

/// Every stream has ended: output the resident groups, or, once groups spilled, spill them too
/// and rebuild each partition.
fn finish(r: &mut Reducer) -> Result<(), Error> {
    r.meter.charge(Charge::Other);
    let schema = &r.setup.config.schema;
    if !schema.grouped() && r.resident.table.is_empty() {
        // An ungrouped aggregate over no rows is still one row: counts 0, the rest NULL. As a
        // pair, its value is NULL, which a COUNT(DISTINCT) does not count.
        let ws = &mut r.ws;
        let (mut null, mut key) = ([0; pack::MAX_FIXED], [0; pack::MAX_FIXED]);
        let len = schema::null_key(schema, &mut null);
        let packing = schema.packing();
        let stored = packing.stored_len(&pack::CANONICAL, &null[..len]);
        packing.store(&pack::CANONICAL, &null[..len], &mut key);
        let zeros = &mut ws.rows[..r.setup.dims.row_words];
        zeros.fill(0);
        let one = Batch {
            key_offsets: &[0, stored as u32],
            keys: &key,
            hashes: &[schema::key_hash(schema, &key[..stored])],
            rows: zeros,
            sketches: &[],
        };
        // Empty states fit any widths.
        upsert(&mut r.resident.table, one, &mut ws.ids).map_err(Error::Aggregate)?;
    }
    spill::end_intake(r)
}

/// Send an empty partial if no frame has been sent, then the End frame, each an output of its
/// own.
fn close(r: &mut Reducer) {
    if r.frame_sent {
        issue(r, Io::End);
    } else {
        let empty = frame::bytes(r.setup.config.written(), 0, 0, 0);
        issue(
            r,
            Io::Output {
                groups: 0,
                bytes: HEADER_BYTES + empty,
            },
        );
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
