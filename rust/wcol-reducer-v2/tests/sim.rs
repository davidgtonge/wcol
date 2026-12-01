//! A simulated host drives the reducer through arbitrary fragmentation, stream interleaving,
//! spill boundaries, deferred and stale completions and failures. Inputs are real PWCL frames
//! from `wcol-engine`, and the engine's own partial merge is the oracle.
//!
//! Float sums use whole numbers so they are exact in any order: the reducer and the oracle
//! merge in different orders, and only rounding could tell them apart. MIN and MAX of floats
//! also see NaN and ±0, which every merge order must agree on.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::collections::{BTreeMap, HashMap, HashSet};

use wcol_engine::ops::query::{
    merge_partial_snapshots, PartialAggSpec, PartialGroup, PartialKeyPart, PartialSnapshot,
    PartialStat,
};
use wcol_engine::stream::partials::{
    partial_snapshot_from_wire, partial_snapshot_to_wcol, partial_state_payloads,
};
use wcol_engine::stream::wcs::{encode_frame, FRAME_DATA_BATCH, FRAME_END, FRAME_PARTIAL};
use wcol_reducer_v2::agg::{Agg, AggError};
use wcol_reducer_v2::pwcl::{AggSpec, DecodeError, Schema};
use wcol_reducer_v2::stream::{FrameKind, StreamError, HEADER_BYTES, MAX_FRAME, MAX_PAYLOAD};
use wcol_reducer_v2::{input_spare, step, Action, Config, ConfigError, Error, Event, Op, Reducer};

struct Counting;

thread_local! {
    static ALLOCS: Cell<u64> = const { Cell::new(0) };
    static LIVE: Cell<isize> = const { Cell::new(0) };
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let _ = ALLOCS.try_with(|n| n.set(n.get() + 1));
        let _ = LIVE.try_with(|n| n.set(n.get() + layout.size() as isize));
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        let _ = LIVE.try_with(|n| n.set(n.get() - layout.size() as isize));
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

fn allocs() -> u64 {
    ALLOCS.with(Cell::get)
}

fn live_bytes() -> isize {
    LIVE.with(Cell::get)
}

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
}

// --- Inputs and the oracle -------------------------------------------------------------------

/// GROUP BY (int, float): COUNT(*), SUM(int), AVG(float), MIN(float), MAX(int), MAX(float).
const KINDS: [(u8, u32, Agg); 6] = [
    (0, u32::MAX, Agg::Count),
    (2, 1, Agg::SumInt),
    (3, 2, Agg::SumFloat),
    (4, 2, Agg::MinFloat),
    (5, 1, Agg::MaxInt),
    (5, 2, Agg::MaxFloat),
];

fn grouped_aggs() -> [Agg; 6] {
    KINDS.map(|(_, _, agg)| agg)
}

fn grouped_schema() -> Schema {
    let specs = KINDS.map(|(kind, column, agg)| AggSpec { kind, column, agg });
    Schema::new(2, 0b10, specs.to_vec()).unwrap()
}

/// The flags the engine writes on a non-empty integer (or count) stat.
const INT_FLAGS: u8 = 1 | 4;

/// A node's stat for `count` integer rows all holding `v`.
fn int_stat(count: u64, v: i64) -> PartialStat {
    PartialStat {
        count,
        flags: if count == 0 { 0 } else { INT_FLAGS },
        sum_i: i128::from(v) * i128::from(count),
        sum_f: (v * count as i64) as f64,
        min_i: v.into(),
        max_i: v.into(),
        min_f: if count == 0 { f64::NAN } else { v as f64 },
        max_f: if count == 0 { f64::NAN } else { v as f64 },
        sketch: None,
    }
}

/// A node's stat for `count` float rows all holding `v`.
fn float_stat(count: u64, v: f64) -> PartialStat {
    PartialStat {
        count,
        flags: 0,
        sum_i: 0,
        sum_f: v * count as f64,
        min_i: 0,
        max_i: 0,
        min_f: if count == 0 { f64::NAN } else { v },
        max_f: if count == 0 { f64::NAN } else { v },
        sketch: None,
    }
}

fn snapshot(rng: &mut Rng, groups: usize, distinct: usize) -> PartialSnapshot {
    let float_keys = [0.0, -0.0, f64::NAN, 1.5, -2.0];
    let groups = (0..groups)
        .map(|_| {
            let a = rng.below(distinct) as i128;
            let int = if a % 17 == 0 {
                PartialKeyPart::Null
            } else {
                PartialKeyPart::Int(a)
            };
            let float = match rng.below(7) {
                5 => PartialKeyPart::Null,
                i => PartialKeyPart::Float(float_keys[i % 5].to_bits()),
            };
            let count = if rng.below(10) == 0 {
                0
            } else {
                1 + rng.below(5) as u64
            };
            let v = rng.below(2000) as i64 - 1000;
            let extreme = [f64::NAN, -0.0, 0.0, 0.5, v as f64][rng.below(5)];
            let stats = KINDS
                .iter()
                .map(|&(_, _, agg)| match agg {
                    Agg::Count => int_stat(count, 1),
                    Agg::SumInt | Agg::MinInt | Agg::MaxInt => int_stat(count, v),
                    Agg::SumFloat => float_stat(count, v as f64),
                    Agg::MinFloat | Agg::MaxFloat => float_stat(count, extreme),
                })
                .collect::<Vec<_>>();
            PartialGroup {
                key: vec![int, float],
                stats,
            }
        })
        .collect::<Vec<_>>();
    let mut merged = PartialSnapshot {
        grouped: true,
        order_groups_by_count: false,
        limit: u32::MAX,
        offset: 0,
        passed_rows: rng.below(1000) as u64,
        aggs: KINDS
            .iter()
            .map(|&(kind, column, _)| PartialAggSpec { kind, column })
            .collect(),
        groups: Vec::new(),
        key_len: 2,
        key_float_mask: 0b10,
        key_string_mask: 0,
    };
    // A node's partial has each key once.
    let mut seen = BTreeMap::new();
    for group in groups {
        seen.entry(group.key.clone()).or_insert(group);
    }
    merged.groups = seen.into_values().collect();
    merged
}

/// One input stream: WCS1 Partial frames of `frames` snapshots, then End.
fn input(rng: &mut Rng, frames: usize, groups: usize, distinct: usize) -> (Vec<u8>, Vec<Vec<u8>>) {
    let mut bytes = Vec::new();
    let mut payloads = Vec::new();
    let mut out = vec![0; MAX_FRAME];
    for _ in 0..frames {
        let state = partial_snapshot_to_wcol(&snapshot(rng, groups, distinct)).unwrap();
        for payload in partial_state_payloads(&state, MAX_PAYLOAD).unwrap() {
            let n = encode_frame(FRAME_PARTIAL, 0, &payload, &mut out).unwrap();
            bytes.extend_from_slice(&out[..n]);
            payloads.push(payload);
        }
    }
    let n = encode_frame(FRAME_END, 0, &[], &mut out).unwrap();
    bytes.extend_from_slice(&out[..n]);
    (bytes, payloads)
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Value {
    Int(i128),
    FloatBits(u64),
}

/// DuckDB's order makes every NaN equal and `-0.0` equal to `0.0`, so which of them a merge
/// keeps is unspecified: compare one representative of each.
fn float(v: f64) -> Value {
    let v = if v.is_nan() {
        f64::NAN
    } else if v == 0.0 {
        0.0
    } else {
        v
    };
    Value::FloatBits(v.to_bits())
}

type Summary = BTreeMap<Vec<PartialKeyPart>, Vec<(u64, Option<Value>)>>;

/// What finalisation reads from each stat.
fn summarize(aggs: &[Agg], groups: &[PartialGroup], into: &mut Summary) {
    for group in groups {
        assert_eq!(group.stats.len(), aggs.len());
        let stats = aggs
            .iter()
            .zip(&group.stats)
            .map(|(agg, s)| {
                let value = match (s.count, agg) {
                    (0, _) | (_, Agg::Count) => None,
                    (_, Agg::SumInt) => Some(Value::Int(s.sum_i)),
                    (_, Agg::MinInt) => Some(Value::Int(s.min_i)),
                    (_, Agg::MaxInt) => Some(Value::Int(s.max_i)),
                    (_, Agg::SumFloat) => Some(float(s.sum_f)),
                    (_, Agg::MinFloat) => Some(float(s.min_f)),
                    (_, Agg::MaxFloat) => Some(float(s.max_f)),
                };
                (s.count, value)
            })
            .collect();
        assert!(
            into.insert(group.key.clone(), stats).is_none(),
            "group sent twice"
        );
    }
}

fn oracle(aggs: &[Agg], payloads: &[Vec<u8>]) -> (Summary, u64) {
    let mut snaps = payloads
        .iter()
        .map(|p| partial_snapshot_from_wire(p).unwrap());
    let first = snaps.next().unwrap();
    let merged = snaps.fold(first, |acc, s| merge_partial_snapshots(&acc, &s).unwrap());
    let mut summary = Summary::new();
    summarize(aggs, &merged.groups, &mut summary);
    (summary, merged.passed_rows)
}

/// Decode the reducer's output: Partial frames, then exactly one End frame.
fn read_output(aggs: &[Agg], bytes: &[u8]) -> (Summary, u64, usize) {
    let (mut summary, mut passed, mut frames) = (Summary::new(), 0, 0);
    let mut at = 0;
    loop {
        let header = &bytes[at..at + HEADER_BYTES];
        let len = u32::from_le_bytes(header[8..12].try_into().unwrap()) as usize;
        assert!(len <= MAX_PAYLOAD);
        let payload = &bytes[at + HEADER_BYTES..at + HEADER_BYTES + len];
        at += HEADER_BYTES + len;
        match header[5] {
            FRAME_PARTIAL => {
                let snap = partial_snapshot_from_wire(payload).unwrap();
                passed += snap.passed_rows;
                summarize(aggs, &snap.groups, &mut summary);
                frames += 1;
            }
            FRAME_END => break,
            other => panic!("unexpected output frame {other}"),
        }
    }
    assert_eq!(at, bytes.len(), "bytes after End");
    (summary, passed, frames)
}

// --- The simulated host ----------------------------------------------------------------------

#[derive(Default, Debug)]
struct Stats {
    writes: usize,
    reads: usize,
    discards: usize,
    spilled_bytes: usize,
}

/// What an I/O action asks for, owned so that a re-issued action can be compared with it.
#[derive(Debug, PartialEq)]
enum Request {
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
    Discard {
        op: Op,
        run: u64,
    },
}

impl Request {
    fn of(action: &Action) -> Option<Self> {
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
            } => Request::Read {
                op,
                run,
                offset,
                len: buf.len(),
            },
            Action::Output { op, bytes } => Request::Output {
                op,
                bytes: bytes.to_vec(),
            },
            Action::Seal { op, run } => Request::Seal { op, run },
            Action::Discard { op, run } => Request::Discard { op, run },
            Action::NeedInput | Action::Finished | Action::Failed(_) => return None,
        })
    }

    fn op(&self) -> Op {
        match *self {
            Request::Write { op, .. }
            | Request::Read { op, .. }
            | Request::Output { op, .. }
            | Request::Seal { op, .. }
            | Request::Discard { op, .. } => op,
        }
    }
}

/// Which requests the host fails instead of doing.
type FailWhen = fn(&Request) -> bool;

const NEVER: FailWhen = |_| false;

/// Far more steps than any test needs: a reducer that never finishes fails instead of hanging.
const MAX_STEPS: usize = 10_000_000;

struct Host {
    inputs: Vec<Vec<u8>>,
    fed: Vec<usize>,
    ended: Vec<bool>,
    rng: Rng,
    max_chunk: usize,
}

impl Host {
    /// Give some stream bytes or its end; `None` if no stream can take anything.
    fn feed(&mut self, r: &mut Reducer) -> Option<Event> {
        let n = self.inputs.len();
        let start = self.rng.below(n.max(1));
        for s in (0..n).map(|i| (start + i) % n).filter(|&s| !self.ended[s]) {
            let left = self.inputs[s].len() - self.fed[s];
            if left == 0 {
                self.ended[s] = true;
                return Some(Event::InputEnded { stream: s });
            }
            let chunk = 1 + self.rng.below(self.max_chunk);
            let before = allocs();
            let spare = input_spare(r, s);
            assert_eq!(allocs(), before, "input_spare allocated");
            let len = chunk.min(left).min(spare.len());
            if len > 0 {
                spare[..len].copy_from_slice(&self.inputs[s][self.fed[s]..self.fed[s] + len]);
                self.fed[s] += len;
                return Some(Event::Input { stream: s, len });
            }
        }
        None
    }
}

/// Drive `r` to the end, failing the requests `fail` picks. Other requests are sometimes
/// deferred (input first) or answered with a stale completion or failure of an earlier
/// operation; either way the reducer must ask for exactly the same operation again. Asserts
/// that no step allocates and that a failure is terminal.
fn run(
    mut r: Reducer,
    inputs: Vec<Vec<u8>>,
    seed: u64,
    max_chunk: usize,
    fail: FailWhen,
) -> Result<(Vec<u8>, Stats), Error> {
    let n = inputs.len();
    let mut host = Host {
        fed: vec![0; n],
        ended: vec![false; n],
        inputs,
        rng: Rng(seed | 1),
        max_chunk,
    };
    let (mut runs, mut out, mut stats) =
        (HashMap::<u64, Vec<u8>>::new(), Vec::new(), Stats::default());
    let mut sealed = HashSet::new();
    let mut completed: Vec<Op> = Vec::new();
    let mut unanswered: Option<Request> = None;
    let mut event = Event::Poll;
    for _ in 0..MAX_STEPS {
        let before = allocs();
        let action = step(&mut r, event);
        assert_eq!(allocs(), before, "step allocated");
        let Some(request) = Request::of(&action) else {
            assert!(
                unanswered.is_none(),
                "dropped {unanswered:?} for {action:?}"
            );
            match action {
                Action::Finished => {
                    assert!(runs.is_empty(), "runs never discarded: {:?}", runs.keys());
                    return Ok((out, stats));
                }
                Action::Failed(error) => {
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
                runs.entry(run).or_default().extend_from_slice(bytes);
                stats.writes += 1;
                stats.spilled_bytes += bytes.len();
            }
            Action::Read {
                run, offset, buf, ..
            } => {
                assert!(sealed.contains(&run), "read unsealed run {run}");
                let offset = offset as usize;
                buf.copy_from_slice(&runs[&run][offset..offset + buf.len()]);
                stats.reads += 1;
            }
            Action::Output { bytes, .. } => out.extend_from_slice(bytes),
            Action::Seal { run, .. } => {
                assert!(runs.contains_key(&run), "sealed unwritten run {run}");
                assert!(sealed.insert(run), "run {run} sealed twice");
            }
            Action::Discard { run, .. } => {
                assert!(sealed.remove(&run), "discarded unsealed run {run}");
                assert!(runs.remove(&run).is_some(), "run {run} discarded twice");
                stats.discards += 1;
            }
            Action::NeedInput | Action::Finished | Action::Failed(_) => unreachable!(),
        }
        completed.push(request.op());
        event = Event::Done(request.op());
    }
    panic!("not finished after {MAX_STEPS} steps");
}

fn config(
    schema: Schema,
    inputs: usize,
    groups: usize,
    io_records: usize,
    fan_in: usize,
) -> Config {
    Config {
        schema,
        inputs,
        stream_bytes: MAX_FRAME + 100,
        groups,
        io_records,
        fan_in,
        max_runs: 10_000,
    }
}

// --- Tests -------------------------------------------------------------------------------------

#[test]
fn matches_the_engine_across_fragmentation_interleaving_and_spills() {
    let mut rng = Rng(42);
    let streams: Vec<_> = (0..3).map(|_| input(&mut rng, 4, 150, 120)).collect();
    let payloads: Vec<Vec<u8>> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
    let aggs = grouped_aggs();
    let (expect, expect_passed) = oracle(&aggs, &payloads);
    let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
    let cases = [
        // (groups, io_records, fan_in, max_chunk, max_runs). A small run limit forces merges
        // that make room while input is still arriving.
        (100_000, 64, 8, 100_000, 10_000),
        (100_000, 64, 8, 7, 10_000),
        (1, 1, 2, 5_000, 10_000),
        (1, 1, 2, 5_000, 2),
        (2, 3, 2, 300, 10_000),
        (3, 1, 3, 64, 3),
        (7, 5, 2, 1_000, 2),
        (50, 16, 4, 40, 4),
        (64, 2, 16, 100_000, 10_000),
    ];
    for (seed, &(groups, io, fan_in, chunk, max_runs)) in cases.iter().enumerate() {
        let mut c = config(grouped_schema(), 3, groups, io, fan_in);
        c.max_runs = max_runs;
        let r = Reducer::new(c).unwrap();
        let (out, stats) = run(r, bytes.clone(), seed as u64 + 1, chunk, NEVER).unwrap();
        let (got, passed, frames) = read_output(&aggs, &out);
        assert_same(
            &got,
            &expect,
            &format!("groups {groups} io {io} fan_in {fan_in} chunk {chunk} runs {max_runs}"),
        );
        assert_eq!(passed, expect_passed);
        assert!(frames >= 1);
        if groups < expect.len() {
            assert!(
                stats.writes > 0 && stats.reads > 0,
                "expected spills: {stats:?}"
            );
        }
    }
}

#[test]
fn many_frames_split_by_the_engine_are_decoded() {
    // Large partials split into several frames, and wide value encodings (fixed, varint,
    // whole f64, constants and copies) are all chosen by the engine's encoder.
    let mut rng = Rng(7);
    let streams: Vec<_> = (0..2).map(|_| input(&mut rng, 2, 3_000, 5_000)).collect();
    let payloads: Vec<Vec<u8>> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
    assert!(payloads.len() > 4, "expected split partials");
    let aggs = grouped_aggs();
    let (expect, expect_passed) = oracle(&aggs, &payloads);
    let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
    for groups in [100_000, 500] {
        let r = Reducer::new(config(grouped_schema(), 2, groups, 128, 4)).unwrap();
        let (out, _) = run(r, bytes.clone(), 3, 50_000, NEVER).unwrap();
        let (got, passed, frames) = read_output(&aggs, &out);
        assert_eq!((got, passed), (expect.clone(), expect_passed));
        assert!(frames > 1, "expected the output to need several frames");
    }
}

#[test]
fn an_ungrouped_aggregate_over_no_rows_outputs_one_empty_row() {
    let specs = vec![
        AggSpec {
            kind: 0,
            column: u32::MAX,
            agg: Agg::Count,
        },
        AggSpec {
            kind: 2,
            column: 1,
            agg: Agg::SumInt,
        },
    ];
    let aggs: Vec<Agg> = specs.iter().map(|s| s.agg).collect();
    let schema = Schema::new(0, 0, specs).unwrap();
    let mut end = vec![0; HEADER_BYTES];
    encode_frame(FRAME_END, 0, &[], &mut end).unwrap();
    let empty_row = Summary::from([(vec![], vec![(0, None), (0, None)])]);
    for inputs in [0, 2] {
        let r = Reducer::new(config(schema.clone(), inputs, 1, 4, 2)).unwrap();
        let (out, _) = run(r, vec![end.clone(); inputs], 1, 9, NEVER).unwrap();
        assert_eq!(read_output(&aggs, &out), (empty_row.clone(), 0, 1));
    }
}

#[test]
fn failures_are_terminal_and_explicit() {
    let mut rng = Rng(9);
    let (bytes, _) = input(&mut rng, 2, 50, 40);
    let attempt = |bytes: Vec<u8>, groups, max_runs, fail| {
        let mut c = config(grouped_schema(), 1, groups, 4, 2);
        c.max_runs = max_runs;
        run(Reducer::new(c).unwrap(), vec![bytes], 5, 1_000, fail)
    };

    // Truncated mid-frame.
    let cut = bytes[..bytes.len() - 40].to_vec();
    assert!(matches!(
        attempt(cut, 1_000, 10, NEVER),
        Err(Error::Stream {
            stream: 0,
            error: StreamError::Truncated
        })
    ));

    // A corrupt PWCL magic.
    let mut bad = bytes.clone();
    bad[HEADER_BYTES] ^= 0xff;
    assert_eq!(
        attempt(bad, 1_000, 10, NEVER).err(),
        Some(Error::Decode {
            stream: 0,
            error: DecodeError::Magic
        })
    );

    // A frame kind the reducer does not take.
    let mut data = vec![0; HEADER_BYTES + 1];
    encode_frame(FRAME_DATA_BATCH, 0, &[1], &mut data).unwrap();
    assert_eq!(
        attempt(data, 1_000, 10, NEVER).err(),
        Some(Error::UnexpectedFrame {
            stream: 0,
            kind: FrameKind::DataBatch
        })
    );

    // More spills than runs allowed.
    assert_eq!(
        attempt(bytes.clone(), 1, 1, NEVER).err(),
        Some(Error::TooManyRuns)
    );

    // Each kind of operation failing, with a one-group table so every kind is issued.
    let kinds: [FailWhen; 5] = [
        |q| matches!(q, Request::Write { .. }),
        |q| matches!(q, Request::Read { .. }),
        |q| matches!(q, Request::Output { .. }),
        |q| matches!(q, Request::Seal { .. }),
        |q| matches!(q, Request::Discard { .. }),
    ];
    for fail in kinds {
        assert!(matches!(
            attempt(bytes.clone(), 1, 10, fail),
            Err(Error::Io(_))
        ));
    }
}

#[test]
fn an_overflowing_sum_fails_the_reducer() {
    let specs = vec![AggSpec {
        kind: 2,
        column: 1,
        agg: Agg::SumInt,
    }];
    let schema = Schema::new(0, 0, specs).unwrap();
    let big = PartialStat {
        sum_i: i128::MAX,
        ..int_stat(1, 0)
    };
    let snap = PartialSnapshot {
        grouped: false,
        order_groups_by_count: false,
        limit: u32::MAX,
        offset: 0,
        passed_rows: 0,
        aggs: vec![PartialAggSpec { kind: 2, column: 1 }],
        groups: vec![PartialGroup {
            key: vec![],
            stats: vec![big],
        }],
        key_len: 0,
        key_float_mask: 0,
        key_string_mask: 0,
    };
    let payload =
        &partial_state_payloads(&partial_snapshot_to_wcol(&snap).unwrap(), MAX_PAYLOAD).unwrap()[0];
    let mut frame = vec![0; MAX_FRAME];
    let n = encode_frame(FRAME_PARTIAL, 0, payload, &mut frame).unwrap();
    let mut bytes = [&frame[..n], &frame[..n]].concat();
    let e = encode_frame(FRAME_END, 0, &[], &mut frame).unwrap();
    bytes.extend_from_slice(&frame[..e]);
    let r = Reducer::new(config(schema, 1, 1, 4, 2)).unwrap();
    assert_eq!(
        run(r, vec![bytes], 1, 100, NEVER).err(),
        Some(Error::Aggregate(AggError::Overflow))
    );
}

fn assert_same(got: &Summary, expect: &Summary, case: &str) {
    let missing: Vec<_> = expect
        .keys()
        .filter(|k| !got.contains_key(*k))
        .take(3)
        .collect();
    let extra: Vec<_> = got
        .keys()
        .filter(|k| !expect.contains_key(*k))
        .take(3)
        .collect();
    let differ: Vec<_> = expect
        .iter()
        .filter(|(k, v)| got.get(*k).is_some_and(|g| g != *v))
        .take(3)
        .map(|(k, v)| (k, v, &got[k]))
        .collect();
    assert!(
        missing.is_empty() && extra.is_empty() && differ.is_empty(),
        "{case}: {} vs {} groups; missing {missing:?}; extra {extra:?}; differ {differ:?}",
        got.len(),
        expect.len()
    );
}

#[test]
fn bytes_for_is_what_new_allocates() {
    for (inputs, groups, io, fan_in) in [(0, 1, 1, 2), (3, 100, 64, 8), (8, 5_000, 7, 3)] {
        let c = config(grouped_schema(), inputs, groups, io, fan_in);
        let expect = Reducer::bytes_for(&c).unwrap();
        let before = live_bytes();
        let r = Reducer::new(c).unwrap();
        assert_eq!(live_bytes() - before, expect as isize);
        drop(r);
    }
}

#[test]
fn an_oversized_config_fails_before_allocating() {
    let oversized = [
        config(grouped_schema(), 1, 1, usize::MAX / 2, 2),
        config(grouped_schema(), usize::MAX / 4, 1, 1, 2),
        config(
            grouped_schema(),
            1,
            u32::MAX as usize - 1,
            1,
            usize::MAX / 64,
        ),
    ];
    for c in oversized {
        assert_eq!(Reducer::bytes_for(&c), Err(ConfigError::TooLarge));
        let before = allocs();
        assert!(matches!(Reducer::new(c), Err(ConfigError::TooLarge)));
        assert_eq!(allocs(), before);
    }
}
