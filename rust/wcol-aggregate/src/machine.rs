//! The step machine: applies the host's event, drives the reducer to its next operation and
//! returns it as an action.
//!
//! [`advance`] alone moves the reducer from phase to phase, and only this module's functions say
//! which comes next ([`Next`]): what they call gets [`Common`], which has no phase in it, or its
//! parts. A move that runs the next phase takes it whole, as that phase may use any of it. The
//! others, and the work every move calls, take its parts one by one, `&` those they only read. A
//! step returns only once the phase waits for the host, or is final:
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
//! go to `Failed`. Each event in each phase is in [`advance`], [`look`] and [`answer_phase`], and
//! is tried by `tests/events.rs`; what holds whenever a step returns is checked by `check.rs`.

use core::ops::Range;

#[cfg(debug_assertions)]
use crate::check;
use crate::grow::{answered, ask, give_back, refit};
use crate::receive::{all_ended, input_stream, receive, Received};
use crate::spill::{Fold, Parts, Rebuild, Rebuilt, SpillStats, Spills, Split, Target};
use crate::state::{
    Common, Folded, Input, Last, PendingFrame, Phase, RebuildWait, ReceiveWait, Room, Scratch,
    Source, Spill, SpillWait, Then,
};
use crate::stream::{self, HEADER_BYTES};
use crate::table::{GroupTable, TableRows};
use crate::{bypass, frame, spill, Action, Error, Event, Op, OutputFrame, Partial, Reducer};

/// The host's answer to the operation a phase waits for. A failure ends the reducer in any.
#[derive(Clone, Copy)]
pub(crate) enum Answer {
    Done,
    Refused,
}

/// What a reducer goes on to once a phase ends.
enum Next {
    /// A phase that waits for the host, or is final.
    Phase(Phase),
    /// Taking the rest of the streams' rows, those of `frame` first: it asked for the spill now
    /// done.
    Receive {
        frame: PendingFrame,
        intake: bypass::Intake,
    },
    /// Taking the rows of a partition, or what a spill left of them.
    Rebuild { of: Rebuild, parts: Parts },
}

/// Where taking rows stopped.
#[expect(
    clippy::large_enum_variant,
    reason = "a box would allocate, and a step's moves never do"
)]
enum Stopped<Wait> {
    /// It waits for the host.
    Waits(Wait),
    /// The phase ends.
    Ends(Next),
}

/// A phase that took rows, and stopped, goes on waiting, `wait` being for what, or ends.
// Matched, not `?`, here and in [`advance`], as that copies what is next, some 300 bytes, at
// every step. With `?`, and each phase begun in a place of its own, ClickBench's Q16 ran 0.67%
// more instructions (arm64), and its Q13 0.57%.
fn go_on<Wait>(
    stopped: Result<Stopped<Wait>, Error>,
    wait: &mut Wait,
) -> Result<Option<Next>, Error> {
    match stopped {
        Ok(Stopped::Waits(new)) => {
            *wait = new;
            Ok(None)
        }
        Ok(Stopped::Ends(next)) => Ok(Some(next)),
        Err(error) => Err(error),
    }
}

/// Apply `event`, run until the reducer needs something from the host, and say what.
pub fn step(r: &mut Reducer, event: Event) -> Action<'_> {
    #[cfg(debug_assertions)]
    let before = check::before(r, event);
    if let Err(error) = advance(r, event) {
        r.phase = Phase::Failed(error);
    }
    #[cfg(debug_assertions)]
    check::after(r, before);
    action(r)
}

/// Apply `event`, then go on to what is next, until a phase, which only this assigns, waits for
/// the host. A finished or failed reducer stays so whatever the event.
fn advance(r: &mut Reducer, event: Event) -> Result<(), Error> {
    if let Phase::Finished | Phase::Failed(_) = r.phase {
        return Ok(());
    }
    if let Event::Done(op) | Event::Refused(op) | Event::IoFailed(op) = event {
        // While only input is asked for, `r.op` is the next operation's, which no host has seen.
        let between = matches!(
            r.phase,
            Phase::Receiving {
                wait: ReceiveWait::Input,
                ..
            }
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
        None => look(r),
    };
    loop {
        // A phase that takes rows begins where `next` holds it, and is `r`'s once it waits.
        next = match next {
            Ok(None) => return Ok(()),
            Ok(Some(Next::Phase(phase))) => {
                r.phase = phase;
                return Ok(());
            }
            Ok(Some(Next::Receive {
                frame,
                ref mut intake,
            })) => match receiving(&mut r.common, intake, Some((frame, Room::Made))) {
                Ok(Stopped::Waits(wait)) => {
                    let intake = *intake;
                    r.phase = Phase::Receiving { intake, wait };
                    return Ok(());
                }
                Ok(Stopped::Ends(next)) => Ok(Some(next)),
                Err(error) => return Err(error),
            },
            Ok(Some(Next::Rebuild { ref mut of, parts })) => {
                match rebuilding(&mut r.common, of, parts, Room::Made) {
                    Ok(Stopped::Waits(wait)) => {
                        let of = *of;
                        r.phase = Phase::Rebuilding { of, parts, wait };
                        return Ok(());
                    }
                    Ok(Stopped::Ends(next)) => Ok(Some(next)),
                    Err(error) => return Err(error),
                }
            }
            Err(error) => return Err(error),
        };
    }
}

/// No answer came: go on if it is input that the phase waits for, as there may be some now.
fn look(r: &mut Reducer) -> Result<Option<Next>, Error> {
    match &mut r.phase {
        Phase::Receiving {
            intake,
            wait: wait @ ReceiveWait::Input,
        } => go_on(receiving(&mut r.common, intake, None), wait),
        Phase::Receiving {
            wait: ReceiveWait::Grow(..),
            ..
        }
        | Phase::Rebuilding { .. }
        | Phase::Spilling { .. }
        | Phase::Folding { .. }
        | Phase::Sending { .. }
        | Phase::Closing(_)
        | Phase::Finished
        | Phase::Failed(_) => Ok(None),
    }
}

/// The host answered what the phase waits for: go on with it, to what is next, if it ends.
/// Only bytes to hold may be refused: a refused write, read or output failed.
fn answer_phase(r: &mut Reducer, answer: Answer) -> Result<Option<Next>, Error> {
    let (op, c) = (r.op, &mut r.common);
    r.op = Op(op.0 + 1);
    match (&mut r.phase, answer) {
        (Phase::Receiving { intake, wait }, answer) => match *wait {
            ReceiveWait::Grow(frame, growth) => {
                let room = answered(c, growth, answer)?;
                go_on(receiving(c, intake, Some((frame, room))), wait)
            }
            // It asks for no operation ([`advance`]).
            ReceiveWait::Input => Err(Error::NotAsked(op)),
        },
        (Phase::Rebuilding { of, parts, wait }, answer) => {
            let room = match (*wait, answer) {
                (RebuildWait::Read(read), Answer::Done) => {
                    spill::read_done(of, read.keep, read.len);
                    Room::Made
                }
                (RebuildWait::Read(_), Answer::Refused) => return Err(Error::Io(op)),
                (RebuildWait::Grow(growth), answer) => answered(c, growth, answer)?,
            };
            go_on(rebuilding(c, of, *parts, room), wait)
        }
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
            Ok(Some(close(&c.input)))
        }
        (Phase::Closing(Last::End), Answer::Done) => Ok(Some(Next::Phase(Phase::Finished))),
        (Phase::Sending { .. } | Phase::Closing(_), Answer::Refused) => Err(Error::Io(op)),
        (Phase::Finished | Phase::Failed(_), _) => Ok(None),
    }
}

fn action(r: &mut Reducer) -> Action<'_> {
    let (op, c) = (r.op, &mut r.common);
    let (bytes, partial) = match &r.phase {
        Phase::Receiving { wait, .. } => match wait {
            ReceiveWait::Input => return Action::NeedInput,
            ReceiveWait::Grow(_, growth) => return grow(op, growth),
        },
        Phase::Rebuilding { wait, .. } => match wait {
            RebuildWait::Read(read) => {
                return Action::Read {
                    op,
                    run: read.run,
                    offset: read.offset,
                    until: read.until,
                    buf: &mut c.spills.reading.bytes[read.keep..][..read.len],
                }
            }
            RebuildWait::Grow(growth) => return grow(op, growth),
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

fn grow(op: Op, growth: &crate::state::Growth) -> Action<'static> {
    Action::Grow {
        op,
        extra_bytes: growth.extra,
        temporary_bytes: growth.temporary,
    }
}

/// Take the streams' rows, those of the pending frame first, once the table got room for its next,
/// until the host must grow the table or bring input, or the phase ends. An empty table takes any
/// row, so a spill lets the rows advance.
fn receiving(
    c: &mut Common,
    intake: &mut bypass::Intake,
    mut pending: Option<(PendingFrame, Room)>,
) -> Result<Stopped<ReceiveWait>, Error> {
    loop {
        let frame = match pending {
            None => None,
            Some((frame, Room::Made)) => Some(frame),
            Some((frame, Room::Grow(growth))) => {
                return Ok(Stopped::Waits(ReceiveWait::Grow(frame, growth)))
            }
            Some((frame, Room::Spill(widen))) => {
                let intake = bypass::next(*intake, bypass::RECEIVING);
                let then = Then::Receive {
                    frame,
                    intake,
                    widen,
                };
                let parts = spill::of_streams(&c.setup.config.schema, &c.spills);
                return start_spill(c, parts, then).map(Stopped::Ends);
            }
        };
        let table = &mut c.resident.table;
        let (decoded, scratch) = (&mut c.decoded, &mut c.scratch.take);
        let received = receive(
            &c.setup,
            &mut c.input,
            (frame, intake),
            table,
            decoded,
            scratch,
            &mut c.stats,
        );
        pending = match received {
            Ok(Received::Short(frame, short)) => Some((frame, ask(c, Source::Streams, short)?)),
            Ok(Received::Starved) => return Ok(Stopped::Waits(ReceiveWait::Input)),
            Ok(Received::Ended) => {
                let parts = spill::of_streams(&c.setup.config.schema, &c.spills);
                return end_fill(c, Source::Streams, parts).map(Stopped::Ends);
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
    mut room: Room,
) -> Result<Stopped<RebuildWait>, Error> {
    loop {
        match room {
            Room::Made => {}
            Room::Grow(growth) => return Ok(Stopped::Waits(RebuildWait::Grow(growth))),
            Room::Spill(widen) => {
                return start_spill(c, parts, Then::Rebuild { of: *of, widen }).map(Stopped::Ends)
            }
        }
        let table = &mut c.resident.table;
        let (decoded, ids) = (&mut c.decoded, &mut c.scratch.take.ids);
        let rebuilt = spill::rebuild(
            &c.setup,
            of,
            &mut c.spills,
            table,
            decoded,
            ids,
            &mut c.stats,
        );
        let source = Source::Partition {
            bytes: of.bytes,
            read: of.read,
        };
        room = match rebuilt {
            Ok(Rebuilt::Short(short)) => ask(c, source, short)?,
            Ok(Rebuilt::Read(read)) => return Ok(Stopped::Waits(RebuildWait::Read(read))),
            Ok(Rebuilt::Ended) => {
                debug_assert_eq!(of.read, of.bytes, "a partition's bytes, not all read");
                return end_fill(c, source, parts).map(Stopped::Ends);
            }
            Err(error) => return Err(error),
        };
    }
}

/// The table has taken every row of `source`: output its groups, folding pairs into theirs, or,
/// when spills split them, spill the rest of them too.
fn end_fill(c: &mut Common, source: Source, parts: Parts) -> Result<Next, Error> {
    if let Source::Streams = source {
        all_ended(&c.input)?;
    }
    match parts {
        Parts::Unwritten(split) if c.setup.config.schema.pairs() => match split {
            Split::Groups { level } => fold(c, source, level, Room::Made),
            Split::Keys { fold: ends, .. } => {
                let (s, row) = (&c.setup.config.schema, &mut c.scratch.fold.row);
                spill::fold_one(s, &mut c.resident, &mut c.folded, row)?;
                match ends {
                    Fold::Ends => output(c),
                    Fold::Continues => {
                        spill::output_done(s, &mut c.resident.table);
                        next_partition(&c.input, &mut c.spills, &c.folded, &mut c.stats.spill)
                    }
                }
            }
        },
        Parts::Unwritten(_) => output(c),
        Parts::Written(_) => start_spill(c, parts, Then::Finish),
    }
}

/// Spill the resident groups to `parts`, then go on as `then`.
fn start_spill(c: &mut Common, parts: Parts, then: Then) -> Result<Next, Error> {
    spill::provision(&c.setup.config, &mut c.spills, &mut c.scratch.spill)?;
    let (s, stats) = (&c.setup.config.schema, &mut c.stats.spill);
    let mut spill = spill::start(s, &mut c.resident, &mut c.spills, parts, stats)?;
    match write(c, &mut spill)? {
        Some(wait) => Ok(Next::Phase(Phase::Spilling { spill, then, wait })),
        None => sealed(c, &spill, &then),
    }
}

/// Write `spill`'s blocks as far as the host need do nothing ([`spill::spill`]).
fn write(c: &mut Common, spill: &mut Spill) -> Result<Option<SpillWait>, Error> {
    spill::spill(
        &c.setup,
        &c.resident,
        &mut c.spills,
        spill,
        &mut c.scratch.spill,
    )
}

/// `spill`'s run is sealed, so its groups are the partitions': go on as `then`.
fn sealed(c: &mut Common, spill: &Spill, then: &Then) -> Result<Next, Error> {
    let (resident, stats) = (&mut c.resident, &mut c.stats.spill);
    spill::commit(spill, &mut c.spills, resident, then.find(), stats)?;
    // Only the receiving reducer's first spill gives anything back: from it on, a receiving
    // table grows no further than `most_held` (`receiving_room`).
    //
    // Giving back and widening may go in either order: the table is empty, and each sizes it at
    // the widths it has by then to what the reducer still holds. So either ends with the column
    // wide and within `most_held`, if not at the same groups, which no answer depends on. In this
    // order no column is widened in room about to be given up.
    if let Then::Receive { .. } = then {
        give_back(&c.setup, &mut c.resident, &mut c.spills.blocks)?;
    }
    if let Some(w) = then.widen() {
        refit(&c.setup, &mut c.resident, &mut c.stats, w)?;
    }
    match *then {
        Then::Receive { frame, intake, .. } => Ok(Next::Receive { frame, intake }),
        Then::Rebuild { of, .. } => Ok(Next::Rebuild {
            of,
            parts: Parts::Written(spill.target),
        }),
        Then::Refold { .. } | Then::Finish => split(c, spill.target),
    }
}

/// The source's groups are all in the partitions of `target`: rebuild them.
fn split(c: &mut Common, target: Target) -> Result<Next, Error> {
    spill::settle_folds(&mut c.spills, target);
    next_partition(&c.input, &mut c.spills, &c.folded, &mut c.stats.spill)
}

/// Rebuild the next partition, or close once none is left.
fn next_partition(
    input: &Input,
    spills: &mut Spills,
    folded: &Folded,
    stats: &mut SpillStats,
) -> Result<Next, Error> {
    let next = spill::next_partition(spills, folded, stats)?;
    Ok(match next {
        Some((of, parts)) => Next::Rebuild { of, parts },
        None => close(input),
    })
}

/// Fold the pairs of `source` in the table, once it got `room` for what they add up to, and
/// output their groups; or spill them, parted by group at `level`, so that each partition folds
/// fewer.
fn fold(c: &mut Common, source: Source, level: u8, mut room: Room) -> Result<Next, Error> {
    loop {
        match room {
            Room::Made => {}
            Room::Grow(growth) => {
                return Ok(Next::Phase(Phase::Folding {
                    source,
                    level,
                    growth,
                }))
            }
            Room::Spill(widen) => {
                let parts = Parts::Unwritten(Split::Groups { level });
                return start_spill(c, parts, Then::Refold { widen });
            }
        }
        let (s, staged) = (&c.setup.config.schema, c.decoded.staging()?);
        let Scratch { take, fold, .. } = &mut c.scratch;
        let short = spill::fold(
            s,
            &mut c.resident,
            &mut c.folded,
            (staged, &mut take.ids),
            fold,
        )?;
        room = match short {
            None => return output(c),
            Some(short) => ask(c, source, short)?,
        };
    }
}

/// Output the table's groups, which are whole: those that never spilled, or a rebuilt
/// partition's, or the one group its pairs folded into.
///
/// That group goes in the table before the cut, though no output shows it. Pairs are cut by a
/// rank alone, as the config's checks refuse a HAVING and the other cuts for them
/// (`budget::check`). A rank is no part of the answer, which the finaliser cuts again, and of one
/// group it keeps that group. Cut first, the table would rank pairs that `unfold` then drops.
/// Were another cut allowed for pairs, the order would matter: it would count or test pairs.
fn output(c: &mut Common) -> Result<Next, Error> {
    let Scratch { take, output, .. } = &mut c.scratch;
    let ids = &mut take.ids;
    spill::unfold(&c.setup, &mut c.resident, &mut c.folded, ids, &mut c.stats)?;
    spill::cut_groups(
        &c.setup,
        &mut c.resident,
        &mut c.owed,
        (&mut output.top, &mut take.held.key),
    );
    send(c, 0)
}

/// Send the table's groups from `next`, or, once every one is sent, go on to the next partition;
/// but a cut to any that has output every group it keeps leaves the rest unread.
fn send(c: &mut Common, next: usize) -> Result<Next, Error> {
    let row = &mut c.scratch.output.row;
    if let Some(sent) = spill::send(&c.setup, &c.resident.table, next, row)? {
        return Ok(Next::Phase(Phase::Sending { next, sent }));
    }
    spill::output_done(&c.setup.config.schema, &mut c.resident.table);
    match c.owed {
        Some(0) => Ok(close(&c.input)),
        _ => next_partition(&c.input, &mut c.spills, &c.folded, &mut c.stats.spill),
    }
}

/// Send the End frame, after an empty partial if no frame has carried the passed rows.
fn close(input: &Input) -> Next {
    Next::Phase(Phase::Closing(match input.passed_rows {
        Some(_) => Last::PassedRows,
        None => Last::End,
    }))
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
            &mut r.scratch.output.row,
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
