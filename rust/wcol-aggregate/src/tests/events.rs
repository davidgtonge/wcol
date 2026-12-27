//! Every event in every phase: what the reducer waits for decides what an event may do, so each
//! pair is written down here ([`expected`]) and tried, from the phase as a run first came to it.

use core::num::NonZeroUsize;
use std::collections::{BTreeMap, HashMap};

use super::*;
use crate::agg::State;
use crate::schema::{put_key, Part as KeyPart, COUNT_DISTINCT};
use crate::state::{At, Growth, Grown, Last, RebuildWait, Then};
use crate::stream::MAX_FRAME;
use crate::table::{clear, Find};
use crate::testutil::{write_at, Groups};

/// What the reducer is at whenever a step returns: a phase, and what it waits for.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Rest {
    Receiving(Wait),
    Rebuilding(Wait),
    ToReceive(Wait),
    ToRebuild(Wait),
    ToRefold(Wait),
    ToFinish(Wait),
    Folding(Wait),
    Sending,
    ClosingUnsent,
    Closing,
    Finished,
    Failed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Wait {
    Input,
    Room,
    Width,
    Read,
    Write,
    Seal,
    Keep,
}

/// Every one a run rests at.
fn every_rest() -> Vec<Rest> {
    use {Rest::*, Wait::*};
    let spills = [ToReceive as fn(Wait) -> Rest, ToRebuild, ToRefold, ToFinish];
    let spills = spills.iter().flat_map(|to| [Write, Seal, Keep].map(to));
    let mut every = vec![
        Receiving(Input),
        Receiving(Room),
        Receiving(Width),
        Rebuilding(Read),
        Rebuilding(Room),
        Rebuilding(Width),
        Folding(Room),
        Folding(Width),
        Sending,
        ClosingUnsent,
        Closing,
        Finished,
    ];
    every.extend(spills);
    every.sort();
    every
}

fn rest(r: &Reducer) -> Rest {
    let of = |growth: &Growth| match growth.of {
        Grown::Table { .. } => Wait::Room,
        Grown::Widen(_) => Wait::Width,
    };
    match &r.phase {
        Phase::Receiving(from) => Rest::Receiving(match &from.at {
            At::Between => Wait::Input,
            At::Growing(_, growth) => of(growth),
            At::Applying(_) => panic!("stopped between two rows"),
        }),
        Phase::Rebuilding { wait, .. } => Rest::Rebuilding(match wait {
            Some(RebuildWait::Read(_)) => Wait::Read,
            Some(RebuildWait::Grow(growth)) => of(growth),
            None => panic!("stopped between two rows"),
        }),
        Phase::Spilling { then, wait, .. } => {
            let wait = match wait {
                SpillWait::Write { .. } => Wait::Write,
                SpillWait::Seal => Wait::Seal,
                SpillWait::KeepBlocks { .. } => Wait::Keep,
            };
            match then {
                Then::Receive { .. } => Rest::ToReceive(wait),
                Then::Rebuild { .. } => Rest::ToRebuild(wait),
                Then::Refold { .. } => Rest::ToRefold(wait),
                Then::Finish => Rest::ToFinish(wait),
            }
        }
        Phase::Folding { growth, .. } => Rest::Folding(of(growth)),
        Phase::Sending { .. } => Rest::Sending,
        Phase::Closing(Last::PassedRows) => Rest::ClosingUnsent,
        Phase::Closing(Last::End) => Rest::Closing,
        Phase::Finished => Rest::Finished,
        Phase::Failed(_) => Rest::Failed,
    }
}

/// What an event is to the reducer: news of a stream, or an answer to the operation it waits
/// for, or will next, to the one before it, or to one two ahead.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Poll,
    Ended,
    Absent,
    Done,
    Refused,
    IoFailed,
    OldDone,
    OldRefused,
    OldIoFailed,
    AheadDone,
    AheadRefused,
    AheadIoFailed,
}

const KINDS: [Kind; 12] = [
    Kind::Poll,
    Kind::Ended,
    Kind::Absent,
    Kind::Done,
    Kind::Refused,
    Kind::IoFailed,
    Kind::OldDone,
    Kind::OldRefused,
    Kind::OldIoFailed,
    Kind::AheadDone,
    Kind::AheadRefused,
    Kind::AheadIoFailed,
];

/// Of two streams, the second is never opened.
const UNOPENED: usize = 1;

fn event(kind: Kind, op: Op) -> Event {
    let (old, ahead) = (Op(op.0 - 1), Op(op.0 + 2));
    match kind {
        Kind::Poll => Event::Poll,
        Kind::Ended => Event::InputEnded { stream: UNOPENED },
        Kind::Absent => Event::InputAbsent { stream: UNOPENED },
        Kind::Done => Event::Done(op),
        Kind::Refused => Event::Refused(op),
        Kind::IoFailed => Event::IoFailed(op),
        Kind::OldDone => Event::Done(old),
        Kind::OldRefused => Event::Refused(old),
        Kind::OldIoFailed => Event::IoFailed(old),
        Kind::AheadDone => Event::Done(ahead),
        Kind::AheadRefused => Event::Refused(ahead),
        Kind::AheadIoFailed => Event::IoFailed(ahead),
    }
}

/// What an event comes to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Comes {
    /// The reducer asks for the same again.
    Same,
    /// It goes on, to output what it would have.
    On,
    /// To this failure, for good.
    Fails(Error),
}

/// What each event comes to at each rest.
fn expected(rest: Rest, kind: Kind, op: Op) -> Comes {
    use Wait::{Input, Keep, Read, Room, Seal, Width, Write};
    let io = Comes::Fails(Error::Io(op));
    match (kind, rest) {
        // Both are final.
        (_, Rest::Finished | Rest::Failed) => Comes::Same,
        (Kind::OldDone | Kind::OldRefused | Kind::OldIoFailed | Kind::Poll, _) => Comes::Same,
        // The host says so of a stream that is already done, once the streams have ended.
        (Kind::Absent, Rest::Receiving(_) | Rest::ToReceive(_)) => Comes::Same,
        (Kind::Absent, _) => Comes::Fails(Error::Stream {
            stream: UNOPENED,
            error: StreamError::AbsentAfterInput,
        }),
        // A stream that ends with no End frame fails once its frames are looked for.
        (Kind::Ended, Rest::Receiving(Input)) => Comes::Fails(Error::Stream {
            stream: UNOPENED,
            error: StreamError::MissingEnd,
        }),
        (Kind::Ended, _) => Comes::Same,
        // No host was given these yet.
        (Kind::AheadDone | Kind::AheadRefused | Kind::AheadIoFailed, _) => {
            Comes::Fails(Error::NotAsked(Op(op.0 + 2)))
        }
        (Kind::Done | Kind::Refused | Kind::IoFailed, Rest::Receiving(Input)) => {
            Comes::Fails(Error::NotAsked(op))
        }
        (Kind::IoFailed, _) => io,
        (Kind::Done, _) => Comes::On,
        // Only bytes to hold may be refused.
        (
            Kind::Refused,
            Rest::Receiving(wait)
            | Rest::Rebuilding(wait)
            | Rest::ToReceive(wait)
            | Rest::ToRebuild(wait)
            | Rest::ToRefold(wait)
            | Rest::ToFinish(wait)
            | Rest::Folding(wait),
        ) => match wait {
            Room | Width | Keep => Comes::On,
            Input | Read | Write | Seal => io,
        },
        (Kind::Refused, Rest::Sending | Rest::ClosingUnsent | Rest::Closing) => io,
    }
}

/// A run's config and input, and the growth, counted from 0, from which the host refuses all.
#[derive(Clone)]
pub(super) struct Case {
    pub(super) config: Config,
    pub(super) frames: Vec<Box<[u8]>>,
    refuse_from: usize,
    /// The most rows decoded at a time.
    slice: NonZeroUsize,
}

/// Fewer rows than most of the frames and blocks here hold, so that the table stops, and spills,
/// partway through a slice with more to come.
const FEW: NonZeroUsize = NonZeroUsize::new(7).unwrap();

impl Case {
    /// Its reducer, before any step.
    pub(super) fn open(&self) -> Reducer {
        Reducer::with_slices(self.config.clone(), self.slice).unwrap()
    }

    /// Every growth granted.
    pub(super) fn granted(config: Config, frames: Vec<Box<[u8]>>) -> Self {
        Self {
            config,
            frames,
            refuse_from: usize::MAX,
            slice: FEW,
        }
    }
}

/// The host: what it lent and stored, and the growths it was asked for.
#[derive(Default, PartialEq)]
pub(super) struct Host {
    lent: usize,
    growths: usize,
    runs: HashMap<u64, Vec<u8>>,
    /// The groups output, and their states, read a row at a time; and the frames that held them.
    groups: u64,
    rows: Vec<u64>,
    sent: Vec<u8>,
}

/// Do what `r` asks for, and say so.
pub(super) fn answer(case: &Case, host: &mut Host, r: &mut Reducer) -> Event {
    match step(r, Event::Poll) {
        Action::NeedInput => {}
        Action::Write { op, run, bytes } => {
            host.runs.entry(run).or_default().extend_from_slice(bytes);
            return Event::Done(op);
        }
        Action::Read {
            op,
            run,
            offset,
            buf,
            ..
        } => {
            buf.copy_from_slice(&host.runs[&run][offset as usize..][..buf.len()]);
            return Event::Done(op);
        }
        Action::Output { op, mut frame } => {
            let at = host.sent.len();
            host.sent.resize(at + frame.bytes(), 0);
            frame.write(&mut host.sent[at..]);
            let words = case.config.written().row_words();
            if let Some(mut groups) = frame.groups() {
                for i in 0..frame::Rows::count(&groups) {
                    host.rows.extend(frame::Rows::row(&mut groups, i, words).0);
                    host.groups += 1;
                }
            }
            return Event::Done(op);
        }
        Action::Seal { op, .. } => return Event::Done(op),
        Action::Grow { op, .. } => {
            host.growths += 1;
            if host.growths > case.refuse_from {
                return Event::Refused(op);
            }
            return Event::Done(op);
        }
        action @ (Action::Finished | Action::Failed(_)) => panic!("nothing to do at {action:?}"),
    }
    drop(input_reclaim(r, 0));
    host.lent += 1;
    let Some(frame) = case.frames.get(host.lent - 1) else {
        return match host.lent - case.frames.len() {
            1 => Event::InputAbsent { stream: UNOPENED },
            _ => Event::InputEnded { stream: 0 },
        };
    };
    input_lend(r, 0, frame.clone(), frame.len(), frame::Origin::Outside).unwrap();
    Event::Poll
}

/// A reducer of `case` after `steps` answers of its host.
fn after(case: &Case, steps: usize) -> (Reducer, Host) {
    let (mut r, mut host) = (case.open(), Host::default());
    for _ in 0..steps {
        let event = answer(case, &mut host, &mut r);
        step(&mut r, event);
    }
    (r, host)
}

/// Run `r` on to the end: the groups it output.
fn finish(case: &Case, r: &mut Reducer, host: &mut Host) -> u64 {
    for steps in 0.. {
        if rest(r) == Rest::Finished {
            break;
        }
        assert!(steps < 10_000, "asked for the same again and again");
        let event = answer(case, host, r);
        if let Action::Failed(error) = step(r, event) {
            panic!("{error:?}");
        }
    }
    host.groups
}

/// Registers a sketch sets.
const REGISTERS: u32 = 60;

/// A Partial frame of `groups` rows of `s`, whose keys start at `from` and values are `value`.
pub(super) fn frame_of(s: &Schema, groups: usize, from: i64, value: i128) -> Box<[u8]> {
    let mut g = Groups::of(s);
    let mut key = vec![0; s.max_key_bytes()];
    for i in 0..groups as i64 {
        // Registers of its value's own, so that the sketches of a group's pairs add up.
        let mut sketch = [&[crate::sketch::SPARSE][..], &REGISTERS.to_le_bytes()].concat();
        for register in (0..REGISTERS).map(|r| (from + i) as u32 * REGISTERS + r) {
            sketch.extend(&(register as u16).to_le_bytes());
            sketch.push(3);
        }
        let value_of = KeyPart::Int(from + i);
        let parts = match s.pairs() {
            true => vec![KeyPart::Int(i % 3), value_of],
            false if s.grouped() => vec![value_of],
            false => Vec::new(),
        };
        let len = put_key(s, &parts, &mut key).unwrap();
        let mut row = vec![0; s.row_words()];
        for (at, agg) in s.aggs().iter().enumerate() {
            let state = match agg {
                Agg::SumInt => State::Int { count: 1, value },
                _ => State::Count(1),
            };
            if !matches!(agg, Agg::Sketch) {
                write_at(s.aggs(), &mut row, at, state).unwrap();
            }
        }
        if let Some(Agg::Sketch) = s.aggs().last() {
            let words = row.len();
            row[words - 2] = 1;
            row[words - 1] = arena::Slot::of(0..sketch.len()).word();
        }
        g.push_sketched(s.aggs(), &key[..len], &row, &sketch);
    }
    let mut out = vec![0; MAX_FRAME];
    let label = frame::Label {
        limit: 0,
        offset: 0,
        ranked: false,
    };
    let len = frame::encode(&mut out, s, label, 1, g.stored(s.packing()).all());
    out[..len].into()
}

pub(super) fn end_frame() -> Box<[u8]> {
    let mut out = vec![0; stream::HEADER_BYTES];
    stream::write_header(&mut out, FrameKind::End, 0);
    out.into()
}

pub(super) fn cases() -> Vec<Case> {
    let plain = Schema::new(1, 0, 0, vec![spec(2, Agg::SumInt)]).unwrap();
    let distinct = [spec(COUNT_DISTINCT, Agg::Count), spec(2, Agg::SumInt)];
    let pairs = Schema::new(2, 0, 0, distinct.to_vec()).unwrap();
    let sketched = [
        spec(COUNT_DISTINCT, Agg::Count),
        spec(schema::APPROX_DISTINCT, Agg::Sketch),
    ];
    let sketched = Schema::new(2, 0, 0, sketched.to_vec()).unwrap();
    // What is grouped; the groups a table holds; the blocks kept; the growths granted.
    let shapes = [
        (&plain, 8, 6, usize::MAX),
        (&plain, 8, 6, 3),
        (&plain, 8, 0, usize::MAX),
        (&plain, 64, 40, usize::MAX),
        (&plain, 1_000, 0, usize::MAX),
        (&pairs, 8, 6, usize::MAX),
        (&pairs, 1_000, 0, usize::MAX),
        (&pairs, 1_000, 40, 6),
        (&sketched, 1_000, 0, usize::MAX),
    ];
    let mut cases = Vec::new();
    for (schema, groups, blocks, refuse_from) in shapes {
        let io_bytes = Config::min_io_bytes(schema) + 64;
        let config = Config {
            schema: schema.clone(),
            inputs: 2,
            frame_bytes: MAX_FRAME,
            emit: None,
            groups,
            start_groups: 1,
            key_bytes: groups * schema.max_key_bytes(),
            sketch_bytes: 16 * schema.max_sketch_bytes(),
            io_bytes,
            block_memory: blocks * io_bytes,
            limit: Limit::default(),
        };
        // Sums that outgrow their column as they come, and those that only add up to more than
        // it holds, in the table, a rebuild or a fold; and no rows.
        for values in [
            &[1, 1, 200, 200, 1, 200, 70_000, 1 << 40][..],
            &[100; 8],
            &[],
        ] {
            let mut frames: Vec<_> = (0..)
                .zip(values)
                .map(|(from, &value)| frame_of(schema, 30, 13 * from, value))
                .collect();
            frames.push(end_frame());
            cases.push(Case {
                config: config.clone(),
                frames,
                refuse_from,
                slice: FEW,
            });
        }
    }
    let whole = |case: &Case| Case {
        slice: NonZeroUsize::MAX,
        ..case.clone()
    };
    let whole: Vec<_> = cases.iter().map(whole).collect();
    cases.into_iter().chain(whole).collect()
}

/// Each phase the runs of [`cases`] rest at takes each event as [`expected`] says, leaving what
/// it asked for as it was, going on to the same groups, or failing for good; and they rest at
/// every phase and wait there is.
#[test]
fn every_event_in_every_phase_does_what_it_should() {
    let mut firsts = BTreeMap::<Rest, (Case, usize, u64)>::new();
    for case in cases() {
        let groups = {
            let (mut r, mut host) = after(&case, 0);
            finish(&case, &mut r, &mut host)
        };
        let (mut r, mut host) = after(&case, 0);
        for steps in 0.. {
            firsts
                .entry(rest(&r))
                .or_insert_with(|| (case.clone(), steps, groups));
            if rest(&r) == Rest::Finished {
                break;
            }
            let event = answer(&case, &mut host, &mut r);
            step(&mut r, event);
        }
    }
    let reached: Vec<_> = firsts.keys().copied().collect();
    assert_eq!(reached, every_rest());
    for (at, (case, steps, groups)) in firsts {
        for kind in KINDS {
            let (mut r, mut host) = after(&case, steps);
            let op = r.op;
            // What it asks for is done, and any growth granted, for the events that say so.
            let granting = Case {
                refuse_from: usize::MAX,
                ..case.clone()
            };
            if !matches!(at, Rest::Receiving(Wait::Input) | Rest::Finished) {
                answer(&granting, &mut host, &mut r);
            }
            // An answer that does not say so grants nothing.
            if kind == Kind::Refused {
                (_, host) = after(&case, steps);
            }
            let asked = format!("{:?}", step(&mut r, Event::Poll));
            let event = event(kind, op);
            let got = format!("{:?}", step(&mut r, event));
            let name = format!("{at:?}, {event:?}");
            match expected(at, kind, op) {
                Comes::Same => {
                    assert_eq!((rest(&r), r.op), (at, op), "{name}");
                    assert_eq!(got, asked, "{name}");
                }
                Comes::On => {
                    assert_eq!(r.op, Op(op.0 + 1), "{name}");
                    assert_eq!(finish(&case, &mut r, &mut host), groups, "{name}");
                }
                Comes::Fails(error) => {
                    for event in KINDS.map(|kind| self::event(kind, op)) {
                        let action = step(&mut r, event);
                        assert!(
                            matches!(action, Action::Failed(e) if e == error),
                            "{name}: {action:?}, not {error:?}"
                        );
                    }
                }
            }
        }
    }
}

/// No filling ends on an empty table: the row a spill was for is applied after it. One that did
/// would have nothing to write, and every group spilled before it would be output, found by key.
#[test]
fn a_filling_that_ends_on_an_empty_table_writes_nothing() {
    let config = cases().swap_remove(6).config;
    let frames = (0..8).map(|n| frame_of(&config.schema, 30, 30 * n, 1));
    let frames = frames.chain([end_frame()]).collect();
    let case = Case::granted(config, frames);
    let (mut r, mut host) = after(&case, 0);
    let ended = loop {
        let event = answer(&case, &mut host, &mut r);
        if let Event::InputEnded { .. } = event {
            break event;
        }
        step(&mut r, event);
    };
    assert!(r.common.spills.spilled());
    let table = &mut r.common.resident.table;
    let dropped = table.len() as u64;
    clear(table, Find::Append);
    step(&mut r, ended);
    assert_eq!(rest(&r), Rest::Rebuilding(Wait::Read));
    assert_eq!(r.common.resident.table.find(), Find::ByKey);
    assert_eq!(finish(&case, &mut r, &mut host), 8 * 30 - dropped);
}
