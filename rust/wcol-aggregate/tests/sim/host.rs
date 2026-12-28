//! The simulated host.

use std::collections::{HashMap, HashSet};
use std::num::NonZeroUsize;
use std::ops::Range;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use std::{panic, thread};

use crate::alloc::{allocs, live_bytes, peak_bytes, reset_peak};
use crate::inputs::Rng;
use crate::oracle::{assert_same, read_output};
use wcol_aggregate::schema::Schema;
use wcol_aggregate::stream::{StreamError, MAX_FRAME};
use wcol_aggregate::table::Bytes;
use wcol_aggregate::{
    frame, input_carried, input_lend, input_reclaim, step, stream, Action, Config, Error, Event,
    Limit, Op, OutputFrame, Reducer,
};

#[derive(Default, Debug, PartialEq)]
pub(crate) struct Stats {
    pub(crate) writes: usize,
    pub(crate) reads: usize,
    spilled_bytes: usize,
    /// The most bytes the reducer held, within a step too.
    pub(crate) peak: isize,
    /// The bytes it held at the end.
    held: isize,
    /// Growths the host granted, and refused, and the bytes it granted them to keep.
    pub(crate) grows: usize,
    pub(crate) refused: usize,
    pub(crate) granted: isize,
    /// The reducer's own counts: partitions rebuilt, the segments they read, and the partitions
    /// that split ([`wcol_aggregate::SpillStats`]).
    pub(crate) rebuilt: u64,
    pub(crate) segments: u64,
    pub(crate) split: u64,
    /// Runs spilled from the table, those of a table at its planned size, and the groups
    /// written to them.
    pub(crate) spills: u64,
    pub(crate) at_size: u64,
    pub(crate) spilled_groups: u64,
    /// What the reducer's table allocated, and its groups used, as it reported at the end.
    pub(crate) table: Bytes,
    /// Columns of the table's states it widened.
    pub(crate) widenings: u64,
    /// Bytes of spilled blocks the reducer kept in memory rather than wrote to the host.
    pub(crate) in_memory: u64,
    /// Rows the receiving table appended unlooked-up.
    pub(crate) appended: u64,
    /// Once every stream had ended, the growths of the table the host answered.
    pub(crate) late: Late,
}

/// Growths of the table, asked for as partitions are rebuilt or pairs folded.
#[derive(Clone, Copy, Default, Debug, PartialEq)]
pub(crate) struct Late {
    pub(crate) refused: usize,
    pub(crate) granted: usize,
    /// Those granted that widened a column.
    pub(crate) widened: usize,
}

/// Which growths the host grants.
#[derive(Clone, Copy)]
pub(crate) enum Grants {
    /// Those a pool of so many bytes past the reducer's floor holds.
    Pool(isize),
    /// Every one but this, counted from 0.
    AllBut(usize),
}

/// What an I/O action asks for, owned so that a re-issued action can be compared with it.
#[derive(Debug, PartialEq)]
pub(crate) enum Request {
    Write {
        op: Op,
        run: u64,
        bytes: Vec<u8>,
    },
    Read {
        op: Op,
        run: u64,
        offset: u64,
        len: usize,
    },
    Output {
        op: Op,
        bytes: Vec<u8>,
    },
    Seal {
        op: Op,
        run: u64,
    },
    Grow {
        op: Op,
        extra: usize,
        temporary: usize,
    },
}

impl Request {
    fn of(action: &mut Action) -> Option<Self> {
        if let Action::Output { op, frame } = action {
            return Some(Request::Output {
                op: *op,
                bytes: encoded(frame),
            });
        }
        Some(match *action {
            Action::Write { op, run, bytes } => Request::Write {
                op,
                run,
                bytes: bytes.to_vec(),
            },
            Action::Read {
                op,
                run,
                offset,
                ref buf,
                ..
            } => Request::Read {
                op,
                run,
                offset,
                len: buf.len(),
            },
            Action::Seal { op, run } => Request::Seal { op, run },
            Action::Grow {
                op,
                extra_bytes,
                temporary_bytes,
            } => Request::Grow {
                op,
                extra: extra_bytes,
                temporary: temporary_bytes,
            },
            Action::Output { .. } | Action::NeedInput | Action::Finished | Action::Failed(_) => {
                return None
            }
        })
    }

    fn op(&self) -> Op {
        match *self {
            Request::Write { op, .. }
            | Request::Read { op, .. }
            | Request::Output { op, .. }
            | Request::Seal { op, .. }
            | Request::Grow { op, .. } => op,
        }
    }
}

/// `frame` encoded, as a host writes it into its slot, over what the slot last held.
fn encoded(frame: &mut OutputFrame) -> Vec<u8> {
    let mut bytes = vec![0xa5; frame.bytes()];
    frame.write(&mut bytes);
    bytes
}

/// Which requests the host fails instead of doing.
pub(crate) type FailWhen = fn(&Request) -> bool;

pub(crate) const NEVER: FailWhen = |_| false;

/// What the host does to a run's bytes, written as the ranges given, as it seals it: a store that
/// corrupts data.
pub(crate) type Tamper = fn(u64, &mut Vec<u8>, &[Range<usize>]);

pub(crate) const INTACT: Tamper = |_, _, _| {};

/// Where the host reads a run from when asked for an offset: a store with an offset bug.
pub(crate) type ReadAt = fn(u64, usize) -> usize;

pub(crate) const AS_ASKED: ReadAt = |_, offset| offset;

/// Far more steps than any test needs: a reducer that never finishes fails instead of hanging.
const MAX_STEPS: usize = 10_000_000;

pub(crate) struct Host {
    /// Each stream's bytes. An empty one is a producer that never opened its stream.
    pub(crate) inputs: Vec<Vec<u8>>,
    pub(crate) fed: Vec<usize>,
    pub(crate) ended: Vec<bool>,
    pub(crate) rng: Rng,
    pub(crate) max_chunk: usize,
    /// The host's buffers end anywhere, cutting frames, as Workers' RPC streams do, rather than
    /// holding whole frames, as the native host's slots do.
    pub(crate) cut: bool,
    /// Bytes the reducer's streams allocated, carries for cut frames, since the host last
    /// counted them.
    pub(crate) carries: isize,
}

impl Host {
    /// Give some stream bytes or its end; `None` if no stream can take anything.
    pub(crate) fn feed(&mut self, r: &mut Reducer) -> Option<Event> {
        let n = self.inputs.len();
        let start = self.rng.below(n.max(1));
        for s in (0..n).map(|i| (start + i) % n).filter(|&s| !self.ended[s]) {
            if self.inputs[s].is_empty() {
                self.ended[s] = true;
                return Some(Event::InputAbsent { stream: s });
            }
            let left = self.inputs[s].len() - self.fed[s];
            if left == 0 {
                self.ended[s] = true;
                return Some(Event::InputEnded { stream: s });
            }
            let chunk = 1 + self.rng.below(self.max_chunk);
            let rest = &self.inputs[s][self.fed[s]..];
            let len = match self.cut {
                true => chunk.min(left),
                false => whole_frames(rest, chunk),
            };
            let buf = rest[..len].into();
            // The host takes back the buffer the stream is done with, then lends the next.
            let before = live_bytes();
            let reclaimed = input_reclaim(r, s);
            self.carries += live_bytes() - before;
            drop(reclaimed);
            let before = allocs();
            let lent = input_lend(r, s, buf, len, frame::Origin::Outside);
            assert_eq!(allocs(), before, "input_lend allocated");
            match lent {
                Ok(()) => {
                    self.fed[s] += len;
                    return Some(Event::Poll);
                }
                // Input first, before the reducer asked: it still reads the last buffer.
                Err(Error::Stream {
                    error: StreamError::StillLent,
                    ..
                }) => continue,
                Err(error) => panic!("the reducer refused a lent buffer: {error:?}"),
            }
        }
        None
    }
}

/// The length of the whole frames that start `bytes`, as many as `max` bytes hold, and at least
/// one; or all of `bytes` from a frame it cuts or a bad header, which the reducer refuses.
fn whole_frames(bytes: &[u8], max: usize) -> usize {
    let mut len = 0;
    for frame in stream::split(bytes) {
        match frame {
            Ok((_, whole)) if len == 0 || len + whole.len() <= max => len += whole.len(),
            Ok(_) => break,
            Err(_) => return bytes.len(),
        }
    }
    len
}

/// Drive a reducer of `c` to the end, failing the requests `fail` picks. Other requests are
/// sometimes deferred (input first) or answered with a stale completion or failure of an
/// earlier operation; either way the reducer must ask for exactly the same operation again.
/// Asserts that it never holds more than `Reducer::bytes_for`, and one carry an input more
/// when the host cuts frames, that a host of whole frames has nothing carried, and that a
/// failure is terminal.
pub(crate) fn run(
    c: Config,
    inputs: Vec<Vec<u8>>,
    seed: u64,
    max_chunk: usize,
    fail: FailWhen,
) -> Result<(Vec<u8>, Stats), Error> {
    run_tampered(c, inputs, seed, max_chunk, fail, INTACT, AS_ASKED)
}

/// [`run`], with `tamper` applied to every run as it is sealed, and reads served from the
/// offset `read_at` gives.
pub(crate) fn run_tampered(
    c: Config,
    inputs: Vec<Vec<u8>>,
    seed: u64,
    max_chunk: usize,
    fail: FailWhen,
    tamper: Tamper,
    read_at: ReadAt,
) -> Result<(Vec<u8>, Stats), Error> {
    let grants = Grants::Pool(isize::MAX);
    in_slices(c, inputs, seed, max_chunk, (fail, tamper, read_at), grants)
}

/// Rows decoded at a time, fewer than most frames and blocks here hold: the table stops, and
/// spills, partway through a slice with more to come.
pub(crate) const FEW: NonZeroUsize = NonZeroUsize::new(7).unwrap();

/// [`host_run`] on a watched thread, decoding a few rows at a time and then as many as a
/// reducer does: it asks for the same and outputs the same. The latter's.
fn in_slices(
    c: Config,
    inputs: Vec<Vec<u8>>,
    seed: u64,
    max_chunk: usize,
    store: Store,
    grants: Grants,
) -> Result<(Vec<u8>, Stats), Error> {
    let [few, whole] = [FEW, NonZeroUsize::MAX].map(|rows| {
        let (c, inputs) = (c.clone(), inputs.clone());
        on_host_thread(WATCHDOG, move |steps| {
            host_run(steps, (c, rows), inputs, seed, max_chunk, store, grants)
        })
    });
    // What it holds is less by what its slices take.
    let asked = |run: &Result<(Vec<u8>, Stats), Error>| {
        let run = run.as_ref().map_err(|&error| error);
        run.map(|(out, stats)| {
            let stats = Stats {
                peak: 0,
                held: 0,
                ..*stats
            };
            (out.clone(), stats)
        })
    };
    assert!(asked(&few) == asked(&whole), "slices change what it does");
    whole
}

/// [`run`], the host granting growths from a pool of `pool` bytes past the reducer's floor and
/// refusing the rest, failing nothing.
pub(crate) fn run_granting(
    c: Config,
    inputs: Vec<Vec<u8>>,
    seed: u64,
    max_chunk: usize,
    pool: isize,
) -> (Vec<u8>, Stats) {
    let (store, grants) = ((NEVER, INTACT, AS_ASKED), Grants::Pool(pool));
    in_slices(c, inputs, seed, max_chunk, store, grants).unwrap()
}

/// The steps a host was last seen to have taken, and when it was first seen at them.
struct Watch {
    steps: usize,
    since: Instant,
}

impl Watch {
    fn start(now: Instant) -> Self {
        Self {
            steps: 0,
            since: now,
        }
    }

    /// How long the host, seen at `steps` `now`, has been there.
    fn still(&mut self, steps: usize, now: Instant) -> Duration {
        if steps != self.steps {
            (self.steps, self.since) = (steps, now);
        }
        now - self.since
    }
}

/// A run of any length goes on while it steps, one step however late; one that stops stepping
/// has been still since its last.
#[test]
fn a_watched_run_is_still_only_since_its_last_step() {
    let (start, minute) = (Instant::now(), Duration::from_secs(60));
    let mut watch = Watch::start(start);
    for step in 1..100 {
        let now = start + minute * step;
        assert_eq!(watch.still(step as usize, now), Duration::ZERO);
    }
    assert_eq!(watch.still(99, start + minute * 101), 2 * minute);
}

/// A run that takes a step and hangs in the next fails.
#[test]
#[should_panic(expected = "the reducer made no progress for 100ms")]
fn a_run_that_hangs_inside_a_step_fails() {
    on_host_thread(Duration::from_millis(100), |steps| {
        steps.fetch_add(1, Ordering::Relaxed);
        loop {
            thread::park();
        }
    })
}

/// Run `host` on its own thread, watched for `limit` without progress: a reducer that loops
/// inside one `step` never returns to the host, so [`MAX_STEPS`] cannot catch it. `host` counts
/// its steps in what it is given. However long the run takes, on however busy a machine, it goes
/// on while they do. A panic on the host's thread is raised again here.
pub(crate) fn on_host_thread<T: Send + 'static>(
    limit: Duration,
    host: impl FnOnce(&AtomicUsize) -> T + Send + 'static,
) -> T {
    let steps = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&steps);
    let host = thread::spawn(move || host(&counted));
    let mut watch = Watch::start(Instant::now());
    while !host.is_finished() {
        let still = watch.still(steps.load(Ordering::Relaxed), Instant::now());
        assert!(still < limit, "the reducer made no progress for {limit:?}");
        thread::sleep(Duration::from_millis(1));
    }
    host.join()
        .unwrap_or_else(|panic| panic::resume_unwind(panic))
}

/// [`run`] `c`, whose table grows, and the same config opened at full size: they must output
/// the same groups, and unless a column of their states widened, spill alike, the same runs
/// and the same output. A table whose columns widen holds what it holds in bytes: grown, it
/// stops short of the groups one opened at full size holds at its floor's widths, so it spills
/// sooner. The grown run's.
pub(crate) fn run_grown(
    c: Config,
    inputs: Vec<Vec<u8>>,
    seed: u64,
    max_chunk: usize,
) -> (Vec<u8>, Stats) {
    let (schema, full) = (
        c.schema.clone(),
        Config {
            start_groups: c.groups,
            ..c.clone()
        },
    );
    let grown = run(c, inputs.clone(), seed, max_chunk, NEVER).unwrap();
    let opened_full = run(full, inputs, seed, max_chunk, NEVER).unwrap();
    let alike = |(out, stats): &(Vec<u8>, Stats)| {
        let spills = Stats {
            peak: 0,
            held: 0,
            grows: 0,
            refused: 0,
            granted: 0,
            table: Bytes::default(),
            late: Late::default(),
            ..*stats
        };
        (out.clone(), spills)
    };
    let case = "grown and opened at full size";
    match grown.1.widenings + opened_full.1.widenings {
        0 => assert_eq!(alike(&grown), alike(&opened_full), "{case}"),
        _ => {
            let output = |(out, _): &(Vec<u8>, Stats)| read_output(&schema, out).0;
            assert_same(&output(&grown), &output(&opened_full), case);
        }
    }
    grown
}

/// Far longer than any step takes, even unoptimised on a busy machine.
pub(crate) const WATCHDOG: Duration = Duration::from_secs(30);

/// The host's store: which requests it fails, what it does to a run it seals, and where it
/// reads a run from.
type Store = (FailWhen, Tamper, ReadAt);

/// What a step held at most and kept, and what it might: checked once the host has answered it.
struct StepBytes {
    peak: isize,
    budget: isize,
    held: isize,
    kept: isize,
}

/// Check `s` against `most`, [`Reducer::bytes_for`].
fn check_step(s: StepBytes, most: isize) {
    let StepBytes {
        peak,
        budget,
        held,
        kept,
    } = s;
    assert!(peak <= most, "the reducer held {peak} bytes, past {most}");
    assert!(
        peak <= budget,
        "the reducer held {peak} bytes, past {budget} granted"
    );
    assert!(
        held <= kept,
        "the reducer kept {held} bytes, past {kept} granted"
    );
}

/// Asserts, beside what [`run`] says, that the reducer holds at most its floor, the growths
/// granted by `grants`, and a carry an input when the host cuts frames; and, within the step a
/// growth is granted to, its temporary bytes too, which are free again once that step returns.
/// Counts the steps that return in `steps`, for [`on_host_thread`].
pub(crate) fn host_run(
    steps: &AtomicUsize,
    (c, slice): (Config, NonZeroUsize),
    inputs: Vec<Vec<u8>>,
    seed: u64,
    max_chunk: usize,
    (fail, tamper, read_at): Store,
    grants: Grants,
) -> Result<(Vec<u8>, Stats), Error> {
    let cut = seed & 2 != 0;
    let carries = if cut { c.inputs * MAX_FRAME } else { 0 } as isize;
    let most = Reducer::bytes_for(&c).unwrap() as isize + carries;
    let floor = Reducer::floor_bytes(&c).unwrap() as isize + carries;
    // Bytes granted that the reducer keeps, and those it holds only in the step it grows in.
    let (mut granted, mut lent) = (0isize, 0isize);
    let before = live_bytes();
    let mut r = Reducer::with_slices(c, slice).unwrap();
    // What the reducer holds: what it opened with, and what each step grew it by. The host
    // allocates only between steps.
    let mut held = live_bytes() - before;
    let n = inputs.len();
    let mut host = Host {
        fed: vec![0; n],
        ended: vec![false; n],
        inputs,
        rng: Rng(seed | 1),
        max_chunk,
        cut,
        carries: 0,
    };
    let (mut runs, mut out, mut stats) =
        (HashMap::<u64, Vec<u8>>::new(), Vec::new(), Stats::default());
    let mut writes = HashMap::<u64, Vec<Range<usize>>>::new();
    let mut sealed = HashSet::new();
    let mut completed: Vec<Op> = Vec::new();
    let mut unanswered: Option<Request> = None;
    let (mut grow_rng, mut grows) = (Rng(seed.rotate_left(32) | 1), Vec::new());
    let mut event = Event::Poll;
    let mut unchecked = None;
    // Whether the last step and this one grow the table, granted once every stream had ended,
    // and the columns widened before the last one.
    let (mut grew, mut grows_now, mut widenings) = (false, false, 0);
    let check = |unchecked: &mut Option<StepBytes>| {
        if let Some(s) = unchecked.take() {
            check_step(s, most);
        }
    };
    for _ in 0..MAX_STEPS {
        check(&mut unchecked);
        let widened = r.stats().widenings;
        stats.late.widened += usize::from(grew && widened > widenings);
        (grew, widenings) = (std::mem::take(&mut grows_now), widened);
        held += std::mem::take(&mut host.carries);
        let before = live_bytes();
        reset_peak();
        let mut action = step(&mut r, event);
        let peak = held + peak_bytes() - before;
        steps.fetch_add(1, Ordering::Relaxed);
        let budget = floor + granted + std::mem::take(&mut lent);
        held += live_bytes() - before;
        let kept = floor + granted;
        unchecked = Some(StepBytes {
            peak,
            budget,
            held,
            kept,
        });
        (stats.peak, stats.held) = (stats.peak.max(peak), held);
        let Some(request) = Request::of(&mut action) else {
            assert!(
                unanswered.is_none(),
                "dropped {unanswered:?} for {action:?}"
            );
            match action {
                Action::Finished => {
                    check(&mut unchecked);
                    assert_eq!(sealed.len(), runs.len(), "runs written, never sealed");
                    assert!(cut || input_carried(&r) == 0, "whole frames were carried");
                    let spill = r.stats().spill;
                    (stats.rebuilt, stats.split) = (spill.rebuilt, spill.split);
                    stats.segments = spill.read.runs;
                    (stats.spills, stats.at_size) = (spill.spilled.runs, spill.at_size.total());
                    stats.spilled_groups = spill.spilled.records;
                    stats.table = r.stats().table.total();
                    stats.widenings = r.stats().widenings;
                    stats.in_memory = spill.in_memory;
                    stats.appended = r.stats().appended;
                    return Ok((out, stats));
                }
                Action::Failed(error) => {
                    check(&mut unchecked);
                    assert!(
                        matches!(step(&mut r, Event::Poll), Action::Failed(e) if e == error),
                        "a failure must be terminal"
                    );
                    return Err(error);
                }
                _ => {
                    event = host
                        .feed(&mut r)
                        .expect("the reducer wants input that every stream has given");
                    continue;
                }
            }
        };
        if let Some(asked) = unanswered.take() {
            assert_eq!(request, asked, "resumed a different operation");
        }
        if fail(&request) {
            event = Event::IoFailed(request.op());
            continue;
        }
        if let Action::Grow {
            op,
            extra_bytes,
            temporary_bytes,
        } = action
        {
            // Never deferred behind input, drawn from a source of its own and kept apart from
            // `completed`: the input a grown reducer gets is the same as one opened at full
            // size gets, so the two spill alike ([`run_grown`]).
            let answered: Vec<Op> = completed.iter().chain(&grows).copied().collect();
            if grow_rng.below(8) == 0 && !answered.is_empty() {
                let old = answered[grow_rng.below(answered.len())];
                unanswered = Some(request);
                event = match grow_rng.below(3) {
                    0 => Event::Done(old),
                    1 => Event::IoFailed(old),
                    _ => Event::Refused(old),
                };
                continue;
            }
            let (extra, temporary) = (extra_bytes as isize, temporary_bytes as isize);
            grows.push(op);
            let grant = match grants {
                Grants::Pool(pool) => extra + temporary <= pool - granted,
                Grants::AllBut(nth) => stats.grows + stats.refused != nth,
            };
            // Only the table's growths hold an old buffer: the blocks' have none.
            if temporary > 0 && host.ended.iter().all(|&ended| ended) {
                stats.late.granted += usize::from(grant);
                stats.late.refused += usize::from(!grant);
                grows_now = grant;
            }
            event = if grant {
                (granted, lent) = (granted + extra, temporary);
                stats.grows += 1;
                stats.granted = granted;
                Event::Done(op)
            } else {
                stats.refused += 1;
                Event::Refused(op)
            };
            continue;
        }
        if host.rng.below(4) == 0 {
            unanswered = Some(request);
            event = host.feed(&mut r).unwrap_or(Event::Poll);
            continue;
        }
        if host.rng.below(8) == 0 && !completed.is_empty() {
            let old = completed[host.rng.below(completed.len())];
            unanswered = Some(request);
            event = if host.rng.below(2) == 0 {
                Event::Done(old)
            } else {
                Event::IoFailed(old)
            };
            continue;
        }
        match action {
            Action::Write { run, bytes, .. } => {
                assert!(!sealed.contains(&run), "wrote to sealed run {run}");
                let run_bytes = runs.entry(run).or_default();
                let at = run_bytes.len();
                writes.entry(run).or_default().push(at..at + bytes.len());
                run_bytes.extend_from_slice(bytes);
                stats.writes += 1;
                stats.spilled_bytes += bytes.len();
            }
            Action::Read {
                run,
                offset,
                until,
                buf,
                ..
            } => {
                assert!(sealed.contains(&run), "read unsealed run {run}");
                let end = offset + buf.len() as u64;
                assert!(
                    end <= until && until <= runs[&run].len() as u64,
                    "read past its segment"
                );
                let offset = read_at(run, offset as usize);
                let bytes = &runs[&run][offset..offset + buf.len()];
                if stats.reads % 2 == 0 {
                    buf.copy_from_slice(bytes);
                } else {
                    // As a host does whose I/O owns the block until the read is done.
                    let (mut block, at) = r.lend_block().expect("a read has a block");
                    block[at].copy_from_slice(bytes);
                    r.give_back_block(block).expect("it was lent");
                }
                stats.reads += 1;
            }
            Action::Output { mut frame, .. } => out.extend_from_slice(&encoded(&mut frame)),
            Action::Seal { run, .. } => {
                let bytes = runs.get_mut(&run).expect("sealed an unwritten run");
                tamper(run, bytes, &writes[&run]);
                assert!(sealed.insert(run), "run {run} sealed twice");
            }
            Action::Grow { .. } | Action::NeedInput | Action::Finished | Action::Failed(_) => {
                unreachable!()
            }
        }
        completed.push(request.op());
        event = Event::Done(request.op());
    }
    panic!("not finished after {MAX_STEPS} steps");
}

/// A config whose spill writes and segment reads are `io` bytes more than a segment's header and
/// a block of one longest group. Numeric keys make every group one length, so most `io` cut blocks
/// at buffer ends. The key
/// and sketch arenas hold `groups` longest keys and sketches, or 4 MiB if less (every test's
/// keys and sketches fit that easily), so groups run out first; the cap keeps string schemas,
/// with 64 KiB longest keys, and sketches, 16 KiB longest, small.
pub(crate) fn config(schema: Schema, inputs: usize, groups: usize, io: usize) -> Config {
    let (max_key, max_sketches) = (schema.max_key_bytes(), schema.max_sketch_bytes());
    let arena = |longest: usize, least| groups.saturating_mul(longest).min(4 << 20).max(least);
    let least = Config::min_io_bytes(&schema);
    Config {
        inputs,
        frame_bytes: MAX_FRAME,
        emit: None,
        groups,
        // The smallest table, so every test grows it as far as it can.
        start_groups: 1,
        key_bytes: arena(max_key, max_key),
        sketch_bytes: arena(max_sketches, 2 * max_sketches),
        io_bytes: least.saturating_add(io),
        block_memory: 0,
        limit: Limit::default(),
        schema,
    }
}
