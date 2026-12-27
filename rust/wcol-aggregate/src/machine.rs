//! The step machine: applies the host's event, drives the reducer to its next operation and
//! returns it as an action.
//!
//! [`advance`] alone moves the reducer from phase to phase, and only this module's functions say
//! which comes next: what they call gets [`Common`], which has no phase in it, or its parts. A
//! move that runs the next phase takes it whole, as that phase may use any of it. The others, and
//! the work every move calls, take its parts one by one, `&` those they only read. A step
//! returns only once the phase waits for the host, or is final:
//!
//! | [`Phase`] | Waits for | Goes on to |
//! |---|---|---|
//! | `Receiving` | input, a growth | `Spilling`, when a row finds no room; at the streams' end, *E* |
//! | `Rebuilding` | a read, a growth | `Spilling`, when a row finds no room; at the partition's end, *E* |
//! | `Spilling` | a write, a seal, room for blocks | as its [`Then`] says: `Receiving`, `Rebuilding` or *N* |
//! | `Folding` | a growth | `Folding`, for what else it is short of; `Sending`; `Spilling`, when it is refused |
//! | `Sending` | an output | `Sending`, the next frame; *N* after the last |
//! | `Closing` | an output: the [`Last`] frames, an empty partial or End | `Closing`, `Finished` |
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
use crate::receive::{input_stream, receive, Received};
use crate::spill::{Fold, Parts, Rebuild, Rebuilt, Spills, Split, Target};
use crate::stream::{self, HEADER_BYTES};
use crate::table::{Find, GroupTable, TableRows};
use crate::{
    bypass, frame, spill, Action, At, Charge, Common, Error, Event, Folded, Input, Last, Meter, Op,
    OutputFrame, Partial, Phase, RebuildWait, Receiving, Reducer, Room, Source, Spill, SpillWait,
    Then,
};

/// The host's answer to the operation a phase waits for. A failure ends the reducer in any.
#[derive(Clone, Copy)]
pub(crate) enum Answer {
    Done,
    Refused,
}

/// A step returned between two rows: [`receiving`] and [`rebuilding`] return only with a wait.
const NOT_WAITING: Error = Error::Internal("a phase stopped with nothing to wait for");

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
    if let Event::Done(op) | Event::Refused(op) | Event::IoFailed(op) = event {
        // While only input is asked for, `r.op` is the next operation's, which no host has seen.
        let between = matches!(
            r.phase,
            Phase::Receiving(Receiving {
                at: At::Between,
                ..
            })
        );
        if op.0 > r.op.0 || (op == r.op && between) {
            return Err(Error::NotAsked(op));
        }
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
        // A stale or repeated answer says nothing: what the phase waits for is asked again.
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
        Phase::Receiving(from) => match from.at {
            At::Between | At::Applying(_) => receiving(c, from, Room::Made),
            At::Growing(..) => Ok(None),
        },
        Phase::Rebuilding { of, parts, wait } => match wait {
            None => rebuilding(c, of, *parts, wait, Room::Made),
            Some(_) => Ok(None),
        },
        Phase::Spilling { .. }
        | Phase::Folding { .. }
        | Phase::Sending { .. }
        | Phase::Closing(_)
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
        (Phase::Receiving(from), answer) => match from.at {
            At::Growing(frame, growth) => {
                from.at = At::Applying(frame);
                let room = answered(c, growth, answer)?;
                receiving(c, from, room)
            }
            At::Between | At::Applying(_) => Err(NOT_WAITING),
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
            (None, _) => Err(NOT_WAITING),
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
            match write(c, spill)? {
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
                level,
                growth,
            },
            answer,
        ) => {
            let room = answered(c, growth, answer)?;
            fold(c, source, level, room).map(Some)
        }
        (Phase::Sending { next, sent }, Answer::Done) => {
            c.input.passed_rows = None;
            send(c, *next + sent.groups).map(Some)
        }
        (Phase::Closing(Last::PassedRows), Answer::Done) => {
            c.input.passed_rows = None;
            Ok(Some(close(&c.input, &mut c.meter)))
        }
        (Phase::Closing(Last::End), Answer::Done) => Ok(Some(Phase::Finished)),
        (Phase::Sending { .. } | Phase::Closing(_), Answer::Refused) => Err(Error::Io(op)),
        (Phase::Finished | Phase::Failed(_), _) => Ok(None),
    }
}

fn action(r: &mut Reducer) -> Action<'_> {
    let (op, c) = (r.op, &mut r.common);
    let (bytes, partial) = match &r.phase {
        Phase::Receiving(from) => match &from.at {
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
                    buf: &mut c.spills.reading.bytes[read.keep..][..read.len],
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
                    bytes: &c.spills.writing.bytes[..len],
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
        Phase::Closing(Last::PassedRows) => {
            let empty = frame::bytes(c.setup.config.written(), 0, 0, 0);
            (HEADER_BYTES + empty, Some(partial(c, 0..0)))
        }
        Phase::Closing(Last::End) => (HEADER_BYTES, None),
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
fn receiving(c: &mut Common, from: &mut Receiving, mut room: Room) -> Result<Option<Phase>, Error> {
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
                let parts = spill::of_streams(&c.setup.config.schema, &c.spills);
                return start_spill(c, parts, then).map(Some);
            }
            (Room::Grow(_) | Room::Spill(_), At::Between | At::Growing(..)) => {
                return Err(Error::Internal("room asked for with no row to take it"))
            }
        }
        let table = &mut c.resident.table;
        let (decoded, scratch) = (&mut c.decoded, &mut c.scratch);
        let received = receive(
            &c.setup,
            &mut c.input,
            from,
            table,
            decoded,
            scratch,
            &mut c.meter,
        );
        room = match received {
            Ok(Received::Short(short)) => ask(c, Source::Streams, short)?,
            Ok(Received::Starved) => return Ok(None),
            Ok(Received::Ended) => {
                let parts = spill::of_streams(&c.setup.config.schema, &c.spills);
                return end_fill(c, Source::Streams, parts).map(Some);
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
        let table = &mut c.resident.table;
        let (decoded, ids) = (&mut c.decoded, &mut c.scratch.ids);
        let rebuilt = spill::rebuild(
            &c.setup,
            of,
            &mut c.spills,
            table,
            decoded,
            ids,
            &mut c.meter,
        );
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
            Ok(Rebuilt::Ended) => {
                debug_assert_eq!(of.read, of.bytes, "a partition's bytes, not all read");
                return end_fill(c, source, parts).map(Some);
            }
            Err(error) => return Err(error),
        };
    }
}

/// The table has taken every row of `source`: output its groups, folding pairs into theirs, or,
/// when spills split them, spill the rest of them too.
fn end_fill(c: &mut Common, source: Source, parts: Parts) -> Result<Phase, Error> {
    match parts {
        Parts::Unwritten(split) if c.setup.config.schema.pairs() => match split {
            Split::Groups { level } => fold(c, source, level, Room::Made),
            Split::Keys { fold: ends, .. } => {
                c.meter.charge(Charge::Finalize);
                let (s, row) = (&c.setup.config.schema, &mut c.scratch.record);
                spill::fold_one(s, &mut c.resident, &mut c.folded, row)?;
                match ends {
                    Fold::Ends => output(c),
                    Fold::Continues => {
                        spill::output_done(s, &mut c.resident.table);
                        next_partition(&c.input, &mut c.spills, &c.folded, &mut c.meter)
                    }
                }
            }
        },
        Parts::Unwritten(_) => output(c),
        Parts::Written(target) if c.resident.table.is_empty() => split(c, target),
        Parts::Written(_) => start_spill(c, parts, Then::Finish),
    }
}

/// Spill the resident groups to `parts`, then go on as `then`.
fn start_spill(c: &mut Common, parts: Parts, then: Then) -> Result<Phase, Error> {
    spill::provision(&c.setup.config, &mut c.spills, &mut c.scratch)?;
    c.meter.charge(Charge::Finalize);
    let (s, stats) = (&c.setup.config.schema, &mut c.meter.stats.spill);
    let mut spill = spill::start(s, &mut c.resident, &mut c.spills, parts, stats)?;
    match write(c, &mut spill)? {
        Some(wait) => Ok(Phase::Spilling { spill, then, wait }),
        None => sealed(c, &spill, &then),
    }
}

/// Write `spill`'s blocks as far as the host need do nothing ([`spill::spill`]).
fn write(c: &mut Common, spill: &mut Spill) -> Result<Option<SpillWait>, Error> {
    c.meter.charge(Charge::Other);
    spill::spill(&c.setup, &c.resident, &mut c.spills, spill, &mut c.scratch)
}

/// `spill`'s run is sealed, so its groups are the partitions': go on as `then`.
fn sealed(c: &mut Common, spill: &Spill, then: &Then) -> Result<Phase, Error> {
    let (table, stats) = (&mut c.resident.table, &mut c.meter.stats.spill);
    spill::commit(spill, &mut c.spills, table, stats);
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
            Ok(Phase::Receiving(Receiving { at, intake }))
        }
        Then::Rebuild { of, .. } => Ok(Phase::Rebuilding {
            of,
            parts,
            wait: None,
        }),
        Then::Refold { .. } | Then::Finish => {
            table.set_find(Find::ByKey);
            split(c, target)
        }
    }
}

/// The source's groups are all in the partitions of `target`: rebuild them.
fn split(c: &mut Common, target: Target) -> Result<Phase, Error> {
    spill::settle_folds(&mut c.spills, target);
    next_partition(&c.input, &mut c.spills, &c.folded, &mut c.meter)
}

/// Rebuild the next partition, or close once none is left.
fn next_partition(
    input: &Input,
    spills: &mut Spills,
    folded: &Folded,
    meter: &mut Meter,
) -> Result<Phase, Error> {
    let next = spill::next_partition(spills, folded, &mut meter.stats.spill)?;
    Ok(match next {
        Some((of, parts)) => Phase::Rebuilding {
            of,
            parts,
            wait: None,
        },
        None => close(input, meter),
    })
}

/// Fold the pairs of `source` in the table, once it got `room` for what they add up to, and
/// output their groups; or spill them, parted by group at `level`, so that each partition folds
/// fewer.
fn fold(c: &mut Common, source: Source, level: u8, mut room: Room) -> Result<Phase, Error> {
    loop {
        match room {
            Room::Made => {}
            Room::Grow(growth) => {
                return Ok(Phase::Folding {
                    source,
                    level,
                    growth,
                })
            }
            Room::Spill(widen) => {
                let parts = Parts::Unwritten(Split::Groups { level });
                return start_spill(c, parts, Then::Refold { widen });
            }
        }
        c.meter.charge(Charge::Finalize);
        let (s, staged) = (&c.setup.config.schema, c.decoded.staging());
        let short = spill::fold(s, &mut c.resident, &mut c.folded, staged, &mut c.scratch)?;
        room = match short {
            None => return output(c),
            Some(short) => ask(c, source, short)?,
        };
    }
}

/// Output the table's groups, which are whole: those that never spilled, or a rebuilt
/// partition's, or the one group its pairs folded into.
fn output(c: &mut Common) -> Result<Phase, Error> {
    let ids = &mut c.scratch.ids;
    spill::unfold(&c.setup, &mut c.resident, &mut c.folded, ids, &mut c.meter)?;
    c.meter.charge(Charge::Finalize);
    spill::cut_groups(&c.setup, &mut c.resident, &mut c.owed, &mut c.scratch);
    send(c, 0)
}

/// Send the table's groups from `next`, or, once every one is sent, go on to the next partition;
/// but a cut to any that has output every group it keeps leaves the rest unread.
fn send(c: &mut Common, next: usize) -> Result<Phase, Error> {
    c.meter.charge(Charge::Finalize);
    let row = &mut c.scratch.written;
    if let Some(sent) = spill::send(&c.setup, &c.resident.table, next, row)? {
        c.meter.charge(Charge::Output);
        return Ok(Phase::Sending { next, sent });
    }
    spill::output_done(&c.setup.config.schema, &mut c.resident.table);
    match c.owed {
        Some(0) => Ok(close(&c.input, &mut c.meter)),
        _ => next_partition(&c.input, &mut c.spills, &c.folded, &mut c.meter),
    }
}

/// Send the End frame, after an empty partial if no frame has carried the passed rows.
fn close(input: &Input, meter: &mut Meter) -> Phase {
    meter.charge(Charge::Output);
    Phase::Closing(match input.passed_rows {
        Some(_) => Last::PassedRows,
        None => Last::End,
    })
}

/// The table's groups `ids` as a Partial frame, labelled as every output is. The first frame
/// sent carries every input's passed rows; later frames carry none.
fn partial(r: &mut Common, ids: Range<usize>) -> Partial<'_> {
    Partial {
        schema: r.setup.config.written(),
        label: r.setup.dims.label,
        passed: r.input.passed_rows.unwrap_or(0),
        groups: table_rows(
            &r.resident.table,
            &r.setup.written_at,
            &mut r.scratch.written,
            ids,
        ),
    }
}

/// `table`'s groups `ids`, as rows of [`Config::written`], which have its aggregates `at` these
/// words ([`Setup::written_at`]), each read through `row`.
///
/// [`Config::written`]: crate::Config::written
pub(crate) fn table_rows<'a>(
    table: &'a GroupTable,
    at: &'a [usize],
    row: &'a mut [u64],
    ids: Range<usize>,
) -> TableRows<'a, Range<u32>> {
    // Its words of no aggregate of the table stay so.
    row.fill(0);
    TableRows {
        table,
        // Ids are below `u32::MAX` ([`table::bytes_for`]).
        ids: ids.start as u32..ids.end as u32,
        at,
        row,
    }
}
