//! A simulated host drives the reducer through arbitrary fragmentation, stream interleaving,
//! spill boundaries, deferred and stale completions and failures. Inputs are nodes' partials as
//! partial frames, and the old engine's partial merge, kept in `common/partials.rs`, is the oracle.
//!
//! Float sums use whole numbers so they are exact in any order: the reducer and the oracle
//! merge in different orders, and only rounding could tell them apart. MIN and MAX of floats
//! also see NaN and ±0, which every merge order must agree on.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::num::NonZeroUsize;
use std::ops::Range;
use std::panic;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

#[path = "common/partials.rs"]
mod partials;

use partials::hll::Hll;
use partials::{
    canonical_hash, canonical_keys, distinct_counts_snapshot, finalize_groups, frames_hashed,
    frames_of, key_part, merge_partial_snapshots, snapshot_of, PartialAggSpec, PartialGroup,
    PartialKeyPart, PartialSnapshot, PartialStat, INT_FLAGS,
};
use wcol_aggregate::agg::{Agg, AggError, IntRows};
use wcol_aggregate::combine::{
    CombineMode, Combiner, CombinerConfig, Combining, KeyRows, Route, Taking, Wrote,
};
use wcol_aggregate::frame;
use wcol_aggregate::frame::DecodeError;
use wcol_aggregate::pack::CANONICAL;
use wcol_aggregate::schema;
use wcol_aggregate::schema::{AggSpec, Schema};
use wcol_aggregate::stream;
use wcol_aggregate::stream::{FrameKind, StreamError, HEADER_BYTES, MAX_FRAME, MAX_PAYLOAD};
use wcol_aggregate::table::{Batch, Bytes};
use wcol_aggregate::{
    input_carried, input_lend, input_reclaim, step, Action, Config, ConfigError, CountBound, Cut,
    Emit, Error, Event, Invalid, Limit, Op, OutputFrame, Reducer, Widths,
};
use wcol_data::wcs::{encode_frame, FRAME_DATA_BATCH, FRAME_END, FRAME_PARTIAL};

struct Counting;

thread_local! {
    static ALLOCS: Cell<u64> = const { Cell::new(0) };
    static LIVE: Cell<isize> = const { Cell::new(0) };
    /// The most `LIVE` has been since [`reset_peak`].
    static PEAK: Cell<isize> = const { Cell::new(0) };
    /// Refuse an allocation that would take `LIVE` past this.
    static LIMIT: Cell<isize> = const { Cell::new(isize::MAX) };
}

#[expect(
    clippy::undocumented_unsafe_blocks,
    reason = "each call hands the caller's own arguments to `System`, or fails as an allocator may"
)]
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let size = layout.size() as isize;
        if LIVE.try_with(|n| n.get() + size > LIMIT.with(Cell::get)) == Ok(true) {
            return std::ptr::null_mut();
        }
        let _ = ALLOCS.try_with(|n| n.set(n.get() + 1));
        let _ = LIVE.try_with(|n| {
            n.set(n.get() + size);
            PEAK.with(|p| p.set(p.get().max(n.get())));
        });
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

/// Every one of `n` rows kept, each a run of its own: the heads and selection bits of keys a row
/// each, for [`key_rows`].
fn each_row(n: usize) -> (Vec<u32>, Vec<u32>) {
    ((0..n as u32).collect(), vec![u32::MAX; n.div_ceil(32)])
}

/// The rows of `n` keys a row each, from [`each_row`]'s heads and bits.
fn key_rows((heads, kept): &(Vec<u32>, Vec<u32>), n: usize) -> KeyRows<'_> {
    KeyRows {
        heads: &heads[..n],
        kept,
        start: 0,
        end: n,
    }
}

fn live_bytes() -> isize {
    LIVE.with(Cell::get)
}

fn reset_peak() {
    PEAK.with(|p| p.set(live_bytes()));
}

fn peak_bytes() -> isize {
    PEAK.with(Cell::get)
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

/// The key a group of a node's partial has.
#[derive(Clone, Copy, Debug)]
enum Keys {
    /// (int, float), as [`grouped_schema`].
    Numeric,
    /// (string, int, string), as [`string_schema`]: NULLs and empty strings, values sharing
    /// prefixes, and now and then a value of 3,000 bytes, so run blocks vary in what they hold.
    Strings,
}

impl Keys {
    fn schema(self) -> Schema {
        let specs = KINDS.map(|(kind, column, agg)| AggSpec { kind, column, agg });
        match self {
            Keys::Numeric => Schema::new(2, 0b10, 0, specs.to_vec()).unwrap(),
            Keys::Strings => Schema::new(3, 0, 0b101, specs.to_vec()).unwrap(),
        }
    }

    /// The canonical key of `parts`, written out here as `key.rs` documents it: the NULL mask,
    /// the numeric parts, then the string parts with their lengths.
    fn canonical(self, parts: &[PartialKeyPart]) -> Vec<u8> {
        use PartialKeyPart::{Bytes, Float, Int, Null};
        let (numeric, strings): (&[usize], &[usize]) = match self {
            Keys::Numeric => (&[0, 1], &[]),
            Keys::Strings => (&[1], &[0, 2]),
        };
        let nulls = parts.iter().enumerate().filter(|(_, p)| **p == Null);
        let mask = nulls.fold(0u32, |mask, (p, _)| mask | 1 << p);
        let mut key = mask.to_be_bytes().to_vec();
        for &p in numeric {
            let word = match parts[p] {
                Null => 0,
                Int(v) => v as i64 as u64,
                Float(bits) => one_float(f64::from_bits(bits)).to_bits(),
                Bytes(_) => panic!("a string in numeric part {p}"),
            };
            key.extend(word.to_be_bytes());
        }
        for &p in strings {
            let value: &[u8] = match &parts[p] {
                Null => &[],
                Bytes(b) => b,
                _ => panic!("a number in string part {p}"),
            };
            key.extend((value.len() as u32).to_be_bytes());
            key.extend_from_slice(value);
        }
        key
    }

    /// Group `a`'s key; `rng` picks the parts that vary between nodes.
    fn key(self, rng: &mut Rng, a: usize) -> Vec<PartialKeyPart> {
        // Odd groups' integers are negative: their canonical bytes sort after every positive.
        let int = match (a % 17, a % 2) {
            (0, _) => PartialKeyPart::Null,
            (_, 0) => PartialKeyPart::Int(a as i128),
            _ => PartialKeyPart::Int(-(a as i128)),
        };
        match self {
            Keys::Numeric => {
                let float_keys = [0.0, -0.0, f64::NAN, 1.5, -2.0];
                let float = match rng.below(7) {
                    5 => PartialKeyPart::Null,
                    i => PartialKeyPart::Float(float_keys[i % 5].to_bits()),
                };
                vec![int, float]
            }
            Keys::Strings => {
                let first = match a % 13 {
                    0 => PartialKeyPart::Null,
                    1 => PartialKeyPart::Bytes(Vec::new()),
                    _ if a % 101 == 2 => PartialKeyPart::Bytes(vec![b'w'; 3_000]),
                    _ => PartialKeyPart::Bytes(format!("/{a:x}").repeat(1 + a % 5).into_bytes()),
                };
                let last = match rng.below(4) {
                    0 => PartialKeyPart::Null,
                    1 => PartialKeyPart::Bytes(Vec::new()),
                    i => PartialKeyPart::Bytes(b"https://example.com/path"[..8 * i].to_vec()),
                };
                vec![first, int, last]
            }
        }
    }
}

fn grouped_schema() -> Schema {
    Keys::Numeric.schema()
}

/// A node's stat for `count` integer rows all holding `v`.
fn int_stat(count: u64, v: i64) -> PartialStat {
    PartialStat {
        count,
        flags: if count == 0 { 0 } else { INT_FLAGS },
        sum_i: i128::from(v) * i128::from(count),
        sum_f: v as f64 * count as f64,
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

fn snapshot(rng: &mut Rng, keys: Keys, groups: usize, distinct: usize) -> PartialSnapshot {
    let groups = (0..groups)
        .map(|_| {
            let a = rng.below(distinct);
            let key = keys.key(rng, a);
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
                    Agg::Sketch | Agg::MinText | Agg::MaxText | Agg::Codeviation => {
                        unreachable!("KINDS holds no held state or codeviation")
                    }
                })
                .collect::<Vec<_>>();
            PartialGroup { key, stats }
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
        key_len: 0,
        key_float_mask: 0,
        key_string_mask: 0,
    };
    let schema = keys.schema();
    (
        merged.key_len,
        merged.key_float_mask,
        merged.key_string_mask,
    ) = match keys {
        Keys::Numeric => (2, 0b10, 0),
        Keys::Strings => (3, 0, 0b101),
    };
    debug_assert_eq!(schema.max_key_bytes() > 0, merged.key_len > 0);
    // A node's partial has each key once.
    let mut seen = BTreeMap::new();
    for group in groups {
        seen.entry(group.key.clone()).or_insert(group);
    }
    merged.groups = seen.into_values().collect();
    merged
}

/// One input stream: WCS1 Partial frames of `frames` snapshots, then End.
fn input(
    rng: &mut Rng,
    keys: Keys,
    frames: usize,
    groups: usize,
    distinct: usize,
) -> (Vec<u8>, Vec<PartialSnapshot>) {
    labelled_input(rng, keys, frames, groups, distinct, NO_LABEL)
}

/// A partial header's limit, offset and ranked flag.
type Label = (u32, u32, bool);

const NO_LABEL: Label = (u32::MAX, 0, false);

/// [`input`], its partials carrying `label` as a producer's do.
fn labelled_input(
    rng: &mut Rng,
    keys: Keys,
    frames: usize,
    groups: usize,
    distinct: usize,
    label: Label,
) -> (Vec<u8>, Vec<PartialSnapshot>) {
    let snaps = (0..frames).map(|_| {
        let mut snap = snapshot(rng, keys, groups, distinct);
        (snap.limit, snap.offset, snap.order_groups_by_count) = label;
        snap
    });
    stream_of(&keys.schema(), snaps.collect())
}

/// One input stream of `snaps` as partial frames of `schema`, each as full as it fits, then End;
/// and `snaps` with the keys a node sends, which the oracle merges.
fn stream_of(schema: &Schema, snaps: Vec<PartialSnapshot>) -> (Vec<u8>, Vec<PartialSnapshot>) {
    stream_hashed(schema, snaps, canonical_hash)
}

/// [`stream_of`], each key carrying `hash` of its canonical bytes.
fn stream_hashed(
    schema: &Schema,
    snaps: Vec<PartialSnapshot>,
    hash: fn(&Schema, &[u8]) -> u64,
) -> (Vec<u8>, Vec<PartialSnapshot>) {
    let mut bytes = Vec::new();
    let mut out = vec![0; MAX_FRAME];
    for snap in &snaps {
        for frame in frames_hashed(schema, snap, hash).unwrap() {
            let n = encode_frame(FRAME_PARTIAL, 0, &frame, &mut out).unwrap();
            bytes.extend_from_slice(&out[..n]);
        }
    }
    let n = encode_frame(FRAME_END, 0, &[], &mut out).unwrap();
    bytes.extend_from_slice(&out[..n]);
    (bytes, snaps.into_iter().map(canonical_keys).collect())
}

/// The length of each frame `stream` holds, header included, End included.
fn frame_lens(stream: &[u8]) -> impl Iterator<Item = usize> + '_ {
    let mut at = 0;
    std::iter::from_fn(move || {
        let header = stream.get(at..at + HEADER_BYTES)?;
        let len = HEADER_BYTES + u32::from_le_bytes(header[8..12].try_into().unwrap()) as usize;
        at += len;
        Some(len)
    })
}

#[derive(Clone, Debug, PartialEq)]
enum Value {
    Int(i128),
    FloatBits(u64),
    /// A sketch's bytes, as the oracle encodes it.
    Sketch(Vec<u8>),
}

/// DuckDB's order makes every NaN equal and `-0.0` equal to `0.0`, so which of them a merge
/// keeps is unspecified: compare one representative of each.
fn float(v: f64) -> Value {
    Value::FloatBits(one_float(v).to_bits())
}

/// One NaN, and `0.0` for `-0.0`.
fn one_float(v: f64) -> f64 {
    if v.is_nan() {
        f64::NAN
    } else if v == 0.0 {
        0.0
    } else {
        v
    }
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
                    (_, Agg::Sketch) => {
                        let mut bytes = Vec::new();
                        s.sketch.as_ref().expect("a sketch").encode(&mut bytes);
                        Some(Value::Sketch(bytes))
                    }
                    (_, Agg::MinText | Agg::MaxText | Agg::Codeviation) => {
                        unreachable!("no simulated text state or codeviation")
                    }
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

fn oracle(aggs: &[Agg], payloads: &[PartialSnapshot]) -> (Summary, u64) {
    let mut snaps = payloads.iter().cloned();
    let first = snaps.next().unwrap();
    let merged = snaps.fold(first, |acc, s| merge_partial_snapshots(&acc, &s).unwrap());
    let mut summary = Summary::new();
    summarize(aggs, &merged.groups, &mut summary);
    (summary, merged.passed_rows)
}

/// The groups of `all` a reducer under `limit` outputs: with a rank and a limit below
/// `u32::MAX`, the `offset + limit` (each clamped to `u32`) first in rank order; every group
/// when that is 0 or covers them. Rank order is the highest count first, then each part of the
/// tie order ascending with NULLs last (integers signed, floats in DuckDB's order, strings by
/// bytes), then the smaller canonical key. A cut to the least ranks by the tie order alone.
fn ranked(keys: Keys, all: &Summary, limit: &Limit) -> Summary {
    let clamp = |n: u64| u64::from(u32::try_from(n).unwrap_or(u32::MAX));
    let (rank, fetch) = match (limit.cut, limit.fetch.map(clamp)) {
        (Cut::Rank(rank), Some(fetch)) => (Some(rank), fetch),
        (Cut::Least, Some(fetch)) => (None, fetch),
        _ => return all.clone(),
    };
    let keep = clamp(limit.skip) + fetch;
    if fetch == u64::from(u32::MAX) || keep == 0 {
        return all.clone();
    }
    let mut order: Vec<_> = all
        .iter()
        .map(|(key, stats)| {
            let ties = tie_values(&limit.ties, key);
            (
                std::cmp::Reverse(rank.map_or(0, |rank| stats[rank].0)),
                ties,
                keys.canonical(key),
                key,
            )
        })
        .collect();
    order.sort();
    order
        .into_iter()
        .take(keep as usize)
        .map(|(.., key)| (key.clone(), all[key].clone()))
        .collect()
}

/// A ranked reducer's output `got` against the oracle's groups `all`: each group it outputs as
/// the oracle has it, and among them the top ones. A reducer that spilled outputs the top of
/// each partition it rebuilt, which the finalizer cuts again.
fn assert_top(keys: Keys, got: &Summary, all: &Summary, limit: &Limit, case: &str) {
    let wrong: Vec<_> = got
        .iter()
        .filter(|(k, v)| all.get(*k) != Some(*v))
        .take(3)
        .collect();
    assert!(
        wrong.is_empty(),
        "{case}: not as the oracle has them: {wrong:?}"
    );
    assert_same(&ranked(keys, got, limit), &ranked(keys, all, limit), case);
}

/// `key`'s parts `parts`, each as it sorts: NULL last, then its value.
fn tie_values(parts: &[usize], key: &[PartialKeyPart]) -> Vec<(bool, i128, u64, Vec<u8>)> {
    let value = |part: &PartialKeyPart| match part {
        PartialKeyPart::Null => (true, 0, 0, Vec::new()),
        PartialKeyPart::Int(v) => (false, *v, 0, Vec::new()),
        PartialKeyPart::Float(bits) => (false, 0, float_order(*bits), Vec::new()),
        PartialKeyPart::Bytes(b) => (false, 0, 0, b.clone()),
    };
    parts.iter().map(|&p| value(&key[p])).collect()
}

/// DuckDB's DOUBLE order as a `u64`, as the finalizer sorts: `-0.0` with `0.0`, NaN last.
fn float_order(bits: u64) -> u64 {
    let bits = one_float(f64::from_bits(bits)).to_bits();
    match bits >> 63 {
        1 => !bits,
        _ => bits | 1 << 63,
    }
}

/// The output of a reducer of `schema`: Partial frames, read as the oracle reads them, then
/// exactly one End frame.
fn output_snapshots(schema: &Schema, bytes: &[u8]) -> Vec<PartialSnapshot> {
    let mut snaps = Vec::new();
    let mut at = 0;
    loop {
        let header = &bytes[at..at + HEADER_BYTES];
        let len = u32::from_le_bytes(header[8..12].try_into().unwrap()) as usize;
        assert!(len <= MAX_PAYLOAD);
        let payload = &bytes[at + HEADER_BYTES..at + HEADER_BYTES + len];
        at += HEADER_BYTES + len;
        match header[5] {
            FRAME_PARTIAL => snaps.push(snapshot_of(schema.output(), payload).unwrap()),
            FRAME_END => break,
            other => panic!("unexpected output frame {other}"),
        }
    }
    assert_eq!(at, bytes.len(), "bytes after End");
    snaps
}

/// The output of a reducer of `schema` summarised, its passed rows, and its Partial frames.
fn read_output(schema: &Schema, bytes: &[u8]) -> (Summary, u64, usize) {
    let snaps = output_snapshots(schema, bytes);
    let mut summary = Summary::new();
    for snap in &snaps {
        summarize(schema.output().aggs(), &snap.groups, &mut summary);
    }
    let passed = snaps.iter().map(|snap| snap.passed_rows).sum();
    (summary, passed, snaps.len())
}

/// The label of each Partial frame of the reducer's output.
fn output_labels(schema: &Schema, bytes: &[u8]) -> Vec<Label> {
    let snaps = output_snapshots(schema, bytes);
    let label = |snap: &PartialSnapshot| (snap.limit, snap.offset, snap.order_groups_by_count);
    snaps.iter().map(label).collect()
}

// --- The simulated host ----------------------------------------------------------------------

#[derive(Default, Debug, PartialEq)]
struct Stats {
    writes: usize,
    reads: usize,
    spilled_bytes: usize,
    /// The most bytes the reducer held, within a step too.
    peak: isize,
    /// The bytes it held at the end.
    held: isize,
    /// Growths the host granted, and refused, and the bytes it granted them to keep.
    grows: usize,
    refused: usize,
    granted: isize,
    /// The reducer's own counts: partitions rebuilt, the segments they read, and the partitions
    /// that split ([`wcol_aggregate::SpillStats`]).
    rebuilt: u64,
    segments: u64,
    split: u64,
    /// Runs spilled from the table, those of a table at its planned size, and the groups
    /// written to them.
    spills: u64,
    at_size: u64,
    spilled_groups: u64,
    /// What the reducer's table allocated, and its groups used, as it reported at the end.
    table: Bytes,
    /// Columns of the table's states it widened.
    widenings: u64,
    /// Bytes of spilled blocks the reducer kept in memory rather than wrote to the host.
    in_memory: u64,
    /// Rows the receiving table appended unlooked-up.
    appended: u64,
    /// Once every stream had ended, the growths of the table the host answered.
    late: Late,
}

/// Growths of the table, asked for as partitions are rebuilt or pairs folded.
#[derive(Clone, Copy, Default, Debug, PartialEq)]
struct Late {
    refused: usize,
    granted: usize,
    /// Those granted that widened a column.
    widened: usize,
}

/// Which growths the host grants.
#[derive(Clone, Copy)]
enum Grants {
    /// Those a pool of so many bytes past the reducer's floor holds.
    Pool(isize),
    /// Every one but this, counted from 0.
    AllBut(usize),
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
type FailWhen = fn(&Request) -> bool;

const NEVER: FailWhen = |_| false;

/// What the host does to a run's bytes, written as the ranges given, as it seals it: a store that
/// corrupts data.
type Tamper = fn(u64, &mut Vec<u8>, &[Range<usize>]);

const INTACT: Tamper = |_, _, _| {};

/// Where the host reads a run from when asked for an offset: a store with an offset bug.
type ReadAt = fn(u64, usize) -> usize;

const AS_ASKED: ReadAt = |_, offset| offset;

/// Far more steps than any test needs: a reducer that never finishes fails instead of hanging.
const MAX_STEPS: usize = 10_000_000;

struct Host {
    /// Each stream's bytes. An empty one is a producer that never opened its stream.
    inputs: Vec<Vec<u8>>,
    fed: Vec<usize>,
    ended: Vec<bool>,
    rng: Rng,
    max_chunk: usize,
    /// The host's buffers end anywhere, cutting frames, as Workers' RPC streams do, rather than
    /// holding whole frames, as the native host's slots do.
    cut: bool,
    /// Bytes the reducer's streams allocated, carries for cut frames, since the host last
    /// counted them.
    carries: isize,
}

impl Host {
    /// Give some stream bytes or its end; `None` if no stream can take anything.
    fn feed(&mut self, r: &mut Reducer) -> Option<Event> {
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

/// `c`'s way of taking rows while it combines locally.
fn locally(c: &mut Combiner) -> Combining<'_> {
    match c.taking() {
        Taking::Local(local) => local,
        Taking::Forward(_) => panic!("the combiner forwards"),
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
fn run(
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
fn run_tampered(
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
const FEW: NonZeroUsize = NonZeroUsize::new(7).unwrap();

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
fn run_granting(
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
fn on_host_thread<T: Send + 'static>(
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
fn run_grown(c: Config, inputs: Vec<Vec<u8>>, seed: u64, max_chunk: usize) -> (Vec<u8>, Stats) {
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
const WATCHDOG: Duration = Duration::from_secs(30);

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
fn host_run(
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
                buf.copy_from_slice(&runs[&run][offset..offset + buf.len()]);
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
fn config(schema: Schema, inputs: usize, groups: usize, io: usize) -> Config {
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

// --- Tests -------------------------------------------------------------------------------------

#[test]
fn matches_the_oracle_across_fragmentation_interleaving_and_spills() {
    let mut rng = Rng(42);
    let streams: Vec<_> = (0..3)
        .map(|_| input(&mut rng, Keys::Numeric, 4, 150, 120))
        .collect();
    let payloads: Vec<PartialSnapshot> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
    let aggs = grouped_aggs();
    let (expect, expect_passed) = oracle(&aggs, &payloads);
    let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
    let cases = [
        // (groups, io, max_chunk). Tables of a few groups split every partition.
        (100_000, 64, 100_000),
        (100_000, 64, 7),
        (1, 1, 5_000),
        (2, 3, 300),
        (3, 1, 64),
        (7, 5, 1_000),
        (50, 16, 40),
        (64, 2, 100_000),
    ];
    for (seed, &(groups, io, chunk)) in cases.iter().enumerate() {
        let c = config(grouped_schema(), 3, groups, io);
        let (out, stats) = run_grown(c, bytes.clone(), seed as u64 + 1, chunk);
        let (got, passed, frames) = read_output(&grouped_schema(), &out);
        assert_same(
            &got,
            &expect,
            &format!("groups {groups} io {io} chunk {chunk}"),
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
fn a_partition_the_table_cannot_hold_splits_until_its_parts_fit() {
    // Nearly every key is new: thousands of groups, a sixteenth of them a partition, through a
    // table of 8 groups. Each partition splits, and its parts split again.
    let mut rng = Rng(5);
    let streams: Vec<_> = (0..2)
        .map(|_| input(&mut rng, Keys::Numeric, 10, 400, 1_000_000))
        .collect();
    let payloads: Vec<PartialSnapshot> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
    let (expect, expect_passed) = oracle(&grouped_aggs(), &payloads);
    let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
    let c = config(grouped_schema(), 2, 8, 64);
    let (out, stats) = run(c, bytes, 1, 100_000, NEVER).unwrap();
    let (got, passed, _) = read_output(&grouped_schema(), &out);
    assert_same(&got, &expect, "split partitions");
    assert_eq!(passed, expect_passed);
    assert!(stats.split > 16 && stats.rebuilt > 16, "{stats:?}");
}

#[test]
fn string_keys_match_the_oracle_through_spills_and_small_arenas() {
    let mut rng = Rng(77);
    let keys = Keys::Strings;
    let streams: Vec<_> = (0..3).map(|_| input(&mut rng, keys, 4, 150, 400)).collect();
    let payloads: Vec<PartialSnapshot> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
    let aggs = grouped_aggs();
    let (expect, expect_passed) = oracle(&aggs, &payloads);
    let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
    let max_key = keys.schema().max_key_bytes();
    let cases = [
        // (groups, key_bytes, io, max_chunk). The smallest arena holds one longest key, so the
        // arena runs out long before the groups do.
        (100_000, 4 << 20, 64, 100_000),
        (100_000, max_key, 0, 5_000),
        (100_000, max_key + 4_000, 1, 300),
        (1, max_key, 7, 5_000),
        (40, max_key, 5_003, 64),
        (100_000, 2 * max_key, 3, 100_000),
    ];
    for (seed, &(groups, key_bytes, io, chunk)) in cases.iter().enumerate() {
        let mut c = config(keys.schema(), 3, groups, io);
        c.key_bytes = key_bytes;
        let (out, stats) = run_grown(c, bytes.clone(), seed as u64 + 11, chunk);
        let (got, passed, frames) = read_output(&keys.schema(), &out);
        let case = format!("groups {groups} key_bytes {key_bytes} io {io}");
        assert_same(&got, &expect, &case);
        assert_eq!(passed, expect_passed);
        assert!(frames >= 1);
        if key_bytes < 2 * max_key {
            assert!(stats.writes > 0 && stats.reads > 0, "{case}: no spills");
        }
    }
}

#[test]
fn string_output_fills_frames_by_bytes_from_a_rebuild() {
    // Thousands of string groups spilled and rebuilt: the output frames fill by their string
    // bytes, long before they reach the most rows a frame can hold.
    let mut rng = Rng(21);
    let keys = Keys::Strings;
    let streams: Vec<_> = (0..2)
        .map(|_| input(&mut rng, keys, 2, 3_000, 20_000))
        .collect();
    let payloads: Vec<PartialSnapshot> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
    let aggs = grouped_aggs();
    let (expect, expect_passed) = oracle(&aggs, &payloads);
    let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
    let c = config(keys.schema(), 2, 2_000, 999);
    let (out, stats) = run(c, bytes, 4, 50_000, NEVER).unwrap();
    let (got, passed, frames) = read_output(&keys.schema(), &out);
    assert_same(&got, &expect, "string output");
    assert_eq!(passed, expect_passed);
    assert!(
        stats.reads > 0,
        "expected the output to come from a rebuild"
    );
    // More frames than the rows alone need: string bytes fill them first.
    let by_rows = got
        .len()
        .div_ceil(frame::max_rows(&keys.schema(), MAX_PAYLOAD));
    assert!(frames > by_rows, "{frames} frames for {} groups", got.len());
}

#[test]
fn a_corrupt_run_fails_the_reducer() {
    let mut rng = Rng(5);
    let keys = Keys::Strings;
    let (bytes, _) = input(&mut rng, keys, 2, 100, 400);
    let attempt = |tamper: Tamper| {
        let mut c = config(keys.schema(), 1, 20, 0);
        c.key_bytes = keys.schema().max_key_bytes();
        run_tampered(c, vec![bytes.clone()], 3, 1_000, NEVER, tamper, AS_ASKED)
    };
    assert!(attempt(INTACT).is_ok());
    // Run 0's first segment's header or blocks, or its last segment's last block, changed in
    // place: the run keeps its length.
    let cases: [(Tamper, &str); 4] = [
        (
            |run, b, _| {
                if run == 0 {
                    b[5] ^= 1;
                }
            },
            "a changed header",
        ),
        (
            |run, b, _| {
                if run == 0 {
                    set_payload(b, HEADER, u32::MAX);
                }
            },
            "a block longer than a buffer holds",
        ),
        (
            |run, b, writes| {
                if run == 0 {
                    let last = blocks(b, writes).pop().unwrap();
                    set_payload(b, last.start, (last.len() - BLOCK_HEAD + 1) as u32);
                }
            },
            "a block past its segment's end",
        ),
        (
            |run, b, _| {
                if run == 0 {
                    b[HEADER + BLOCK_HEAD + 5] ^= 1;
                }
            },
            "a changed bit of a block",
        ),
    ];
    for (tamper, case) in cases {
        assert_eq!(attempt(tamper).err(), Some(Error::CorruptRun(0)), "{case}");
    }
    // Numeric groups' blocks are LZ4: a changed bit of one's payload is caught before it is
    // decoded. Two of run 0's swapped in their segment: each passed its check where it was
    // written, so only its place gives the swap away, whatever their lengths. A block does not
    // know its segment, so a block moved into another segment's place is not caught.
    let lz4_cases: [(Tamper, &str); 2] = [
        (
            |run, b, writes| {
                if run == 0 {
                    let first = blocks(b, writes)[0].start;
                    assert_eq!(b[first + 12], LZ4, "an LZ4 block");
                    b[first + BLOCK_HEAD + 9] ^= 1;
                }
            },
            "a changed bit of an LZ4 block",
        ),
        (
            |run, b, writes| {
                if run == 0 {
                    let blocks = blocks(b, writes);
                    // A write that opens a segment starts with its header before its block.
                    let second = (1..blocks.len())
                        .find(|&i| writes[i].start == blocks[i].start)
                        .expect("two blocks in a segment");
                    let (one, two) = (&blocks[second - 1], &blocks[second]);
                    assert_eq!((b[one.start + 12], b[two.start + 12]), (LZ4, LZ4));
                    b[one.start..two.end].rotate_left(one.len());
                }
            },
            "two LZ4 blocks swapped",
        ),
    ];
    let (bytes, _) = input(&mut rng, Keys::Numeric, 2, 100, 120);
    let c = config(Keys::Numeric.schema(), 1, 20, 0);
    let intact = run_tampered(
        c.clone(),
        vec![bytes.clone()],
        3,
        1_000,
        NEVER,
        INTACT,
        AS_ASKED,
    );
    assert!(intact.is_ok());
    for (tamper, case) in lz4_cases {
        let got = run_tampered(
            c.clone(),
            vec![bytes.clone()],
            3,
            1_000,
            NEVER,
            tamper,
            AS_ASKED,
        );
        assert_eq!(got.err(), Some(Error::CorruptRun(0)), "{case}");
    }
}

#[test]
fn a_corrupt_block_past_the_first_is_caught_in_the_rebuild() {
    // The last byte of run 0 changed: found only once earlier groups of the run were taken,
    // from its earlier blocks or from the last block's buffer.
    let last: Tamper = |run, b, _| {
        if run == 0 {
            *b.last_mut().unwrap() ^= 1;
        }
    };
    // Numeric groups through buffers of under two groups: the last block arrives after refills.
    let mut rng = Rng(15);
    let (bytes, _) = input(&mut rng, Keys::Numeric, 2, 100, 120);
    let c = config(Keys::Numeric.schema(), 1, 20, 100);
    let got = run_tampered(c, vec![bytes], 3, 1_000, NEVER, last, AS_ASKED);
    assert_eq!(got.err(), Some(Error::CorruptRun(0)), "after refills");
    // A string-keyed run that fits one buffer: the last block follows others in it.
    let (bytes, _) = input(&mut rng, Keys::Strings, 2, 100, 400);
    let mut c = config(Keys::Strings.schema(), 1, 20, 0);
    c.key_bytes = Keys::Strings.schema().max_key_bytes();
    let got = run_tampered(c, vec![bytes], 3, 1_000, NEVER, last, AS_ASKED);
    assert_eq!(got.err(), Some(Error::CorruptRun(0)), "within a block");
}

/// Bytes of a segment's header for a schema of [`KINDS`]: its key framing and check, the place
/// of its partition's previous segment, and two for each of its eight state columns (COUNT's
/// count, each integer SUM and MAX's count and value, and the three float states).
const HEADER: usize = 8 + 32 + 2 * 8;
/// Bytes of a block's head: its check, group count, payload length and encoding.
const BLOCK_HEAD: usize = 13;
/// The encoding of a payload stored as LZ4.
const LZ4: u8 = 1;

/// Where each block of the run `b`, written as `writes`, lies: each write is a block, after its
/// segment's header for a segment's first.
fn blocks(b: &[u8], writes: &[Range<usize>]) -> Vec<Range<usize>> {
    let payload = |at: usize| u32::from_le_bytes(b[at + 8..at + 12].try_into().unwrap()) as usize;
    let block = |w: &Range<usize>| match BLOCK_HEAD + payload(w.start) == w.len() {
        true => w.clone(),
        false => w.start + HEADER..w.end,
    };
    writes.iter().map(block).collect()
}

/// Make the block at `at` say its payload is `len` bytes.
fn set_payload(b: &mut [u8], at: usize, len: u32) {
    b[at + 8..at + 12].copy_from_slice(&len.to_le_bytes());
}

#[test]
fn a_block_read_from_an_earlier_offset_fails_the_reducer() {
    // Numeric groups through buffers of a longest block: a read from an earlier offset gives
    // bytes that fail their block's check, or, were they a block's, its order.
    let least = Config::min_io_bytes(&Keys::Numeric.schema());
    let mut rng = Rng(15);
    let (bytes, _) = input(&mut rng, Keys::Numeric, 2, 100, 120);
    let c = config(Keys::Numeric.schema(), 1, 20, 0);
    assert_eq!(c.io_bytes, least);
    let attempt = |read_at: ReadAt| {
        run_tampered(
            c.clone(),
            vec![bytes.clone()],
            3,
            1_000,
            NEVER,
            INTACT,
            read_at,
        )
    };
    assert!(attempt(AS_ASKED).is_ok());
    // Run 0's reads after its second read the second's bytes again.
    let replay: ReadAt = |run, offset| {
        let least = Config::min_io_bytes(&Keys::Numeric.schema());
        match run == 0 && offset > least {
            true => least,
            false => offset,
        }
    };
    assert_eq!(attempt(replay).err(), Some(Error::CorruptRun(0)));
}

/// Assert each group of `bytes`, a reducer's output frames written in `schema`, carries its
/// key's hash: the next reducer finds the group by it, and hashes nothing again.
fn assert_hashes_carried(schema: &Schema, bytes: &[u8], case: &str) {
    for (kind, len, at) in output_frames(bytes) {
        if kind != FRAME_PARTIAL {
            continue;
        }
        let payload = &bytes[at + HEADER_BYTES..][..len];
        let header = frame::open(payload, schema, frame::Origin::Outside).unwrap();
        let n = header.rows;
        let (mut offsets, mut hashes) = (vec![0; n + 1], vec![0; n]);
        let mut rows = vec![0; n * schema.row_words()];
        frame::decode_rows(
            payload,
            schema,
            &header,
            0..n,
            frame::RowsOut {
                key_offsets: &mut offsets,
                hashes: &mut hashes,
                states: &mut rows,
            },
        );
        let keys = header.keys(payload);
        for (i, &hash) in hashes.iter().enumerate() {
            let mut canonical = [0; wcol_aggregate::pack::MAX_FIXED];
            let stored = &keys[offsets[i] as usize..offsets[i + 1] as usize];
            let key = schema.packing().unpack(stored, &mut canonical);
            assert_eq!(hash, canonical_hash(schema, key), "{case}: group {i}");
        }
    }
}

/// Each frame of `bytes`: its kind, payload length, and where it starts.
fn output_frames(bytes: &[u8]) -> impl Iterator<Item = (u8, usize, usize)> + '_ {
    let mut at = 0;
    core::iter::from_fn(move || {
        let header = bytes.get(at..at + HEADER_BYTES)?;
        let len = u32::from_le_bytes(header[8..12].try_into().unwrap()) as usize;
        let frame = (header[5], len, at);
        at += HEADER_BYTES + len;
        Some(frame)
    })
}

#[test]
fn output_frames_carry_each_groups_hash_resident_or_spilled() {
    // A group sent straight from the table carries the hash it arrived with, padded or not; a
    // group folded from pairs, or kept by a rank's round over them, its own group's hash.
    let mut rng = Rng(91);
    for keys in [Keys::Numeric, Keys::Strings] {
        let (stream, _) = input(&mut rng, keys, 3, 200, 300);
        let (schema, lacked) = (
            keys.schema(),
            AggSpec {
                kind: 2,
                column: 9,
                agg: Agg::SumInt,
            },
        );
        let specs = [vec![lacked], schema.specs().to_vec()].concat();
        let union = Schema::new(
            schema.key_parts(),
            schema.float_keys(),
            schema.string_keys(),
            specs,
        )
        .unwrap();
        let at = (1..union.specs().len()).collect();
        let union = Emit { schema: union, at };
        for (groups, emit) in [(100_000, None), (20, None), (20, Some(union))] {
            let c = Config {
                emit: emit.clone(),
                ..config(schema.clone(), 1, groups, 64)
            };
            let written = emit.map_or(schema.clone(), |emit| emit.schema);
            let (out, _) = run(c, vec![stream.clone()], 3, 1_000, NEVER).unwrap();
            assert_hashes_carried(&written, &out, &format!("{keys:?}, {groups} groups"));
        }
    }
    let top = Limit {
        fetch: Some(10),
        cut: Cut::Rank(0),
        ..Limit::default()
    };
    for pairs in [Pairs::Ungrouped, Pairs::Numeric, Pairs::Strings] {
        let snaps =
            (0..3).map(|_| distinct_snapshot(&mut rng, pairs, DISTINCT_KINDS.len(), 150, 40, 30));
        let (stream, _) = stream_of(&pairs.schema(), snaps.collect());
        for (groups, limit) in [
            (100_000, Limit::default()),
            (40, Limit::default()),
            (40, top.clone()),
        ] {
            if matches!(limit.cut, Cut::Rank(_)) && pairs.groups().is_none() {
                continue;
            }
            let c = Config {
                limit,
                ..config(pairs.schema(), 1, groups, 1)
            };
            let (out, _) = run(c, vec![stream.clone()], 4, 2_000, NEVER).unwrap();
            let case = format!("{pairs:?}, {groups} groups");
            assert_hashes_carried(pairs.schema().output(), &out, &case);
        }
    }
}

#[test]
fn output_frames_are_at_most_the_frame_bytes_resident_or_spilled() {
    // String groups, some of 3,000-byte keys, sent in frames of 4 KiB, a slot's: every group
    // arrives, and no frame is longer.
    let mut rng = Rng(23);
    let keys = Keys::Strings;
    let streams: Vec<_> = (0..2)
        .map(|_| input(&mut rng, keys, 2, 1_000, 5_000))
        .collect();
    let payloads: Vec<PartialSnapshot> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
    let (expect, expect_passed) = oracle(&grouped_aggs(), &payloads);
    let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
    const FRAME: usize = 4 << 10;
    for groups in [100_000, 200] {
        let c = Config {
            frame_bytes: FRAME,
            ..config(keys.schema(), 2, groups, 999)
        };
        let (out, _) = run(c, bytes.clone(), 6, 50_000, NEVER).unwrap();
        let (got, passed, frames) = read_output(&keys.schema(), &out);
        assert_same(&got, &expect, &format!("groups {groups}"));
        assert_eq!(passed, expect_passed);
        assert!(frames > 1);
        assert!(frame_lens(&out).all(|len| len <= FRAME), "groups {groups}");
    }
}

#[test]
fn an_output_padded_to_a_union_holds_empty_states_for_the_aggregates_it_lacks() {
    // As Q9's families do: each reducer pads its output to the union of their aggregates, so
    // one reducer later merges their streams. An aggregate an output lacks is empty in it, even
    // one alike to its own, as a folded COUNT(DISTINCT c) is to a COUNT(c): placed, not matched.
    let mut rng = Rng(8);
    let (stream, payloads) = input(&mut rng, Keys::Numeric, 3, 200, 300);
    let (expect, expect_passed) = oracle(&grouped_aggs(), &payloads);
    let schema = grouped_schema();
    let lacked = schema.specs()[0];
    let specs = [vec![lacked], schema.specs().to_vec()].concat();
    let union = Schema::new(2, 0b10, 0, specs).unwrap();
    let at = 0;
    let emit = Emit {
        at: (1..union.specs().len()).collect(),
        schema: union.clone(),
    };
    for groups in [100_000, 20] {
        let c = Config {
            emit: Some(emit.clone()),
            ..config(schema.clone(), 1, groups, 64)
        };
        let (out, _) = run(c, vec![stream.clone()], 3, 1_000, NEVER).unwrap();
        let (got, passed, _) = read_output(&union, &out);
        let padded: Summary = expect
            .iter()
            .map(|(key, stats)| {
                let mut stats = stats.clone();
                stats.insert(at, (0, None));
                (key.clone(), stats)
            })
            .collect();
        assert_same(&got, &padded, &format!("groups {groups}"));
        assert_eq!(passed, expect_passed);
    }
}

#[test]
fn a_group_whose_key_no_output_frame_holds_fails_the_reducer() {
    // A frame of 2 KiB holds any row, but not a group of a 3,000-byte key.
    let mut rng = Rng(31);
    let keys = Keys::Strings;
    let (stream, _) = input(&mut rng, keys, 1, 300, 300);
    for groups in [100_000, 20] {
        let c = Config {
            frame_bytes: 2 << 10,
            ..config(keys.schema(), 1, groups, 999)
        };
        let got = run(c, vec![stream.clone()], 2, 1_000, NEVER).err();
        assert_eq!(got, Some(Error::KeyTooLong), "groups {groups}");
    }
}

#[test]
fn a_frame_short_of_a_group_or_an_emit_that_drops_or_twice_places_an_aggregate_or_repacks_keys_is_invalid(
) {
    let sketched = config(Approx::A4.schema(), 1, 4, 0);
    let schema = &sketched.schema;
    let key = schema.min_stored_key_bytes();
    let smallest = HEADER_BYTES + frame::bytes(schema, 1, key, schema.max_sketch_bytes());
    let fits = Config {
        frame_bytes: smallest,
        ..sketched.clone()
    };
    assert!(Reducer::bytes_for(&fits).is_ok());
    let dropped = Schema::new(1, 0, 0, schema.specs()[1..].to_vec()).unwrap();
    let rekeyed = Schema::new(2, 0, 0, schema.specs().to_vec()).unwrap();
    let every = |schema: Schema| Emit {
        at: (0..schema.specs().len()).collect(),
        schema,
    };
    let twice = Emit {
        at: vec![0; schema.specs().len()],
        schema: schema.clone(),
    };
    let cases = [
        (smallest - 1, None, Invalid::FrameBytes),
        (MAX_FRAME + 1, None, Invalid::FrameBytes),
        (MAX_FRAME, Some(every(dropped)), Invalid::Emit),
        (MAX_FRAME, Some(every(rekeyed)), Invalid::Emit),
        (MAX_FRAME, Some(twice), Invalid::Emit),
    ];
    for (frame_bytes, emit, why) in cases {
        let c = Config {
            frame_bytes,
            emit,
            ..sketched.clone()
        };
        assert_eq!(
            Reducer::bytes_for(&c).map(drop),
            Err(ConfigError::Invalid(why))
        );
    }
    // Keys packed by other proofs: a table's keys go into its frames as they lie.
    let repacked = Config {
        emit: Some(every(narrow_schema(1))),
        ..config(grouped_schema(), 1, 4, 0)
    };
    assert_eq!(
        Reducer::bytes_for(&repacked).map(drop),
        Err(ConfigError::Invalid(Invalid::Emit))
    );
}

#[test]
fn a_key_longer_than_any_group_fails_the_reducer() {
    // With a sketch, a row whose sketch is empty has room for a key past the longest: one
    // whose row fills a frame with longest sketches.
    let specs = vec![AggSpec {
        kind: schema::APPROX_DISTINCT,
        column: 1,
        agg: Agg::Sketch,
    }];
    let schema = Schema::new(1, 0, 1, specs).unwrap();
    let longest = schema.max_key_bytes() - schema.key_fixed();
    let mut key = vec![0; schema.max_key_bytes()];
    let value = vec![b'k'; longest];
    let len = schema::put_key(&schema, &[schema::Part::Bytes(&value)], &mut key).unwrap();
    // One byte more: the string's length, after the mask, and its bytes.
    let mut over = key[..len].to_vec();
    over[4..8].copy_from_slice(&(longest as u32 + 1).to_be_bytes());
    over.push(b'k');
    let batch = Batch {
        key_offsets: &[0, over.len() as u32],
        keys: &over,
        // Not a key of the schema: a frame rejects it whatever its hash.
        hashes: &[0],
        rows: &[0, 0],
        sketches: &[],
    };
    let mut frame = vec![0; 2 * MAX_FRAME];
    let n = frame::encode(&mut frame, &schema, frame::Label::NONE, 0, batch);
    let e = encode_frame(FRAME_END, 0, &[], &mut frame[n..]).unwrap();
    let c = config(schema, 1, 10, 0);
    assert_eq!(
        run(c, vec![frame[..n + e].to_vec()], 1, 1_000, NEVER).err(),
        Some(Error::Decode {
            stream: 0,
            error: DecodeError::Key
        })
    );
}

#[test]
fn producers_labels_are_ignored_and_the_output_carries_the_configured_one() {
    // Producers label their partials with the query's LIMIT; the reducer's spec decides.
    let mut rng = Rng(33);
    let producer = (10, 1000, true);
    let streams: Vec<_> = (0..2)
        .map(|_| labelled_input(&mut rng, Keys::Numeric, 3, 200, 300, producer))
        .collect();
    let payloads: Vec<PartialSnapshot> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
    let aggs = grouped_aggs();
    let (expect, expect_passed) = oracle(&aggs, &payloads);
    let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
    let limit = |skip, fetch, cut| Limit {
        skip,
        fetch,
        cut,
        ties: Vec::new(),
        having: None,
    };
    let cases = [
        (Limit::default(), NO_LABEL),
        (limit(1000, Some(10), Cut::Rank(0)), (10, 1000, true)),
        (limit(0, None, Cut::Rank(0)), (u32::MAX, 0, true)),
        // Counts past `u32` saturate.
        (
            limit(1 << 32, Some(1 << 32), Cut::None),
            (u32::MAX, u32::MAX, false),
        ),
    ];
    for (seed, (limit, label)) in cases.into_iter().enumerate() {
        // Resident, then spilling.
        for groups in [100_000, 20] {
            let mut c = config(grouped_schema(), 2, groups, 64);
            c.limit = limit.clone();
            let (out, _) = run(c, bytes.clone(), seed as u64 + 1, 5_000, NEVER).unwrap();
            let (got, passed, frames) = read_output(&grouped_schema(), &out);
            assert_top(
                Keys::Numeric,
                &got,
                &expect,
                &limit,
                &format!("{limit:?}, {groups}"),
            );
            assert_eq!(passed, expect_passed);
            assert_eq!(
                output_labels(&grouped_schema(), &out),
                vec![label; frames],
                "{limit:?}"
            );
        }
    }
    // With no groups at all, the empty partial carries the label too.
    let mut end = vec![0; HEADER_BYTES];
    encode_frame(FRAME_END, 0, &[], &mut end).unwrap();
    let mut c = config(grouped_schema(), 1, 10, 0);
    c.limit = limit(3, Some(5), Cut::Rank(0));
    let (out, _) = run(c, vec![end], 1, 9, NEVER).unwrap();
    assert_eq!(output_labels(&grouped_schema(), &out), vec![(5, 3, true)]);
}

#[test]
fn a_ranked_query_outputs_the_top_groups_resident_or_spilled() {
    ranked_query_outputs_the_top_groups(Cut::Rank(0));
}

#[test]
fn a_cut_to_the_least_outputs_the_least_groups_by_key_resident_or_spilled() {
    ranked_query_outputs_the_top_groups(Cut::Least);
}

fn ranked_query_outputs_the_top_groups(cut: Cut) {
    let limit = |skip, fetch| Limit {
        skip,
        fetch,
        cut,
        ties: Vec::new(),
        having: None,
    };
    let limits = [
        limit(0, Some(10)),
        limit(7, Some(3)),
        limit(0, Some(1)),
        // Kept groups spanning several output frames.
        limit(0, Some(600)),
        // `keep` 0, at least every group, past `u32`, and no limit: nothing is cut.
        limit(0, Some(0)),
        limit(0, Some(100_000)),
        limit(0, Some(1 << 32)),
        limit(5, None),
    ];
    // Where nothing is cut (`keep` 0, a limit past `u32`, or none), nothing is held for
    // the cut.
    let unranked = config(grouped_schema(), 3, 100, 64);
    for limit in [&limits[4], &limits[6], &limits[7]] {
        let c = Config {
            limit: limit.clone(),
            ..unranked.clone()
        };
        assert_eq!(
            Reducer::bytes_for(&c),
            Reducer::bytes_for(&unranked),
            "{limit:?}"
        );
    }
    let aggs = grouped_aggs();
    // Each schema's tie orders: none, leaving ties to canonical bytes; every part in order;
    // and parts out of order. Negative integers, NULLs in each part, `-0.0` and NaN, and
    // strings of different lengths sort otherwise by their bytes.
    let orders: [(Keys, &[&[usize]]); 2] = [
        (Keys::Numeric, &[&[], &[0, 1], &[1, 0]]),
        (Keys::Strings, &[&[], &[0, 1, 2], &[2, 1]]),
    ];
    for (seed, (keys, orders)) in orders.into_iter().enumerate() {
        let mut rng = Rng(90 + seed as u64);
        // Few rows per group, so many groups tie on count at every cutoff.
        let streams: Vec<_> = (0..3).map(|_| input(&mut rng, keys, 3, 200, 400)).collect();
        let payloads: Vec<PartialSnapshot> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
        let (all, expect_passed) = oracle(&aggs, &payloads);
        let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
        // (groups, io): resident; spilled; spilled into partitions that split.
        for (groups, io) in [(100_000, 64), (300, 7), (40, 1)] {
            for (i, limit) in limits.iter().enumerate() {
                for &ties in orders {
                    let limit = Limit {
                        ties: ties.to_vec(),
                        ..limit.clone()
                    };
                    let mut c = config(keys.schema(), 3, groups, io);
                    c.limit = limit.clone();
                    let (out, stats) = run(c, bytes.clone(), i as u64 + 1, 3_000, NEVER).unwrap();
                    let (got, passed, _) = read_output(&keys.schema(), &out);
                    let case = format!("{limit:?}, {groups} groups");
                    assert_top(keys, &got, &all, &limit, &case);
                    assert_eq!(passed, expect_passed, "{case}");
                    assert_eq!(groups < all.len(), stats.reads > 0, "{case}: spilled?");
                }
            }
        }
    }
}

#[test]
fn a_cut_to_any_outputs_as_many_whole_groups_and_reads_no_partition_past_them() {
    let any = |skip, fetch| Limit {
        skip,
        fetch,
        cut: Cut::Any,
        ..Limit::default()
    };
    for (seed, keys) in [Keys::Numeric, Keys::Strings].into_iter().enumerate() {
        let frame_rows = frame::max_rows(&keys.schema(), MAX_PAYLOAD);
        let mut rng = Rng(70 + seed as u64);
        let streams: Vec<_> = (0..3)
            .map(|_| input(&mut rng, keys, 3, frame_rows, 3 * frame_rows))
            .collect();
        let payloads: Vec<PartialSnapshot> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
        let (all, expect_passed) = oracle(&grouped_aggs(), &payloads);
        let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
        let n = all.len() as u64;
        // (groups, io): resident; spilled; spilled into partitions that split.
        for (groups, io) in [(100_000, 64), (300, 7), (40, 1)] {
            let c = config(keys.schema(), 3, groups, io);
            let (_, uncut) = run(c.clone(), bytes.clone(), 1, 3_000, NEVER).unwrap();
            // None, a few past an offset, some spanning frames, all of them, and no limit.
            for (i, (limit, kept)) in [
                (any(0, Some(0)), 0),
                (any(7, Some(3)), 10),
                (
                    any(0, Some(2 * frame_rows as u64 + 1)),
                    2 * frame_rows as u64 + 1,
                ),
                (any(0, Some(n + 5)), n),
                (any(5, None), n),
            ]
            .into_iter()
            .enumerate()
            {
                let c = Config {
                    limit: limit.clone(),
                    ..c.clone()
                };
                let (out, stats) = run(c, bytes.clone(), i as u64 + 2, 3_000, NEVER).unwrap();
                let (got, passed, _) = read_output(&keys.schema(), &out);
                let case = format!("{keys:?}, {limit:?}, {groups} groups");
                let wrong = got.iter().filter(|(k, v)| all.get(*k) != Some(*v)).count();
                assert_eq!(wrong, 0, "{case}: groups not whole");
                assert_eq!(got.len() as u64, kept.min(n), "{case}");
                assert_eq!(passed, expect_passed, "{case}");
                assert_eq!(stats.reads > 0, uncut.reads > 0, "{case}: spilled alike");
                // Once it has output them, it rebuilds no more partitions.
                assert!(stats.rebuilt <= uncut.rebuilt, "{case}");
                if kept <= 10 && uncut.rebuilt > 1 {
                    assert!(stats.rebuilt < uncut.rebuilt, "{case}: {stats:?}");
                }
            }
        }
    }
}

#[test]
fn a_cut_to_any_or_the_least_is_of_a_grouped_query_s_groups_not_pairs() {
    let ungrouped = Schema::new(
        0,
        0,
        0,
        vec![AggSpec {
            kind: 0,
            column: u32::MAX,
            agg: Agg::Count,
        }],
    )
    .unwrap();
    for cut in [Cut::Any, Cut::Least] {
        for schema in [ungrouped.clone(), Pairs::Numeric.schema()] {
            let mut c = config(schema, 1, 10, 0);
            c.limit.cut = cut;
            let why = Invalid::Cut;
            assert_eq!(Reducer::bytes_for(&c), Err(ConfigError::Invalid(why)));
        }
        let mut c = config(grouped_schema(), 1, 10, 0);
        c.limit.cut = cut;
        assert!(Reducer::new(c).is_ok());
    }
}

#[test]
fn a_tie_waiting_for_room_in_a_frame_is_kept_once() {
    // Every group ties, and more are kept than a frame holds: ties keep arriving at full frames
    // and must wait for the flush.
    let mut rng = Rng(8);
    let mut snap = snapshot(&mut rng, Keys::Numeric, 6_000, 1 << 30);
    for group in &mut snap.groups {
        group.stats[0] = int_stat(1, 1);
    }
    let (bytes, payloads) = stream_of(&grouped_schema(), vec![snap]);
    let aggs = grouped_aggs();
    let (all, _) = oracle(&aggs, &payloads);
    let keep = 2 * frame::max_rows(&grouped_schema(), MAX_PAYLOAD) + 1;
    assert!(keep < all.len(), "{keep} of {} groups", all.len());
    let limit = Limit {
        skip: 0,
        fetch: Some(keep as u64),
        cut: Cut::Rank(0),
        ties: vec![0, 1],
        having: None,
    };
    for groups in [100_000, 300] {
        let mut c = config(grouped_schema(), 1, groups, 64);
        c.limit = limit.clone();
        let (out, _) = run(c, vec![bytes.clone()], 2, 9_000, NEVER).unwrap();
        let (got, _, frames) = read_output(&grouped_schema(), &out);
        assert!(frames > 2, "{frames} frames");
        assert_top(Keys::Numeric, &got, &all, &limit, &format!("{groups}"));
    }
}

#[test]
fn a_rank_of_long_tied_keys_keeps_the_top_resident_or_spilled() {
    // Every group ties, its first part 2,000 bytes longer: 100 such keys are more than a rank's
    // arena plans, which a cut of the table, resident or a partition's, never needs.
    let mut rng = Rng(14);
    let mut snap = snapshot(&mut rng, Keys::Strings, 1_000, 1 << 30);
    for group in &mut snap.groups {
        group.stats[0] = int_stat(1, 1);
        if let PartialKeyPart::Bytes(first) = &mut group.key[0] {
            first.splice(0..0, [b'w'; 2_000]);
        }
    }
    let schema = Keys::Strings.schema();
    let (bytes, payloads) = stream_of(&schema, vec![snap]);
    let (all, _) = oracle(&grouped_aggs(), &payloads);
    let limit = |fetch| Limit {
        skip: 0,
        fetch: Some(fetch),
        cut: Cut::Rank(0),
        ties: vec![2, 0, 1],
        having: None,
    };
    for fetch in [1, 100] {
        for groups in [100_000, 300] {
            let mut c = config(schema.clone(), 1, groups, 64);
            c.limit = limit(fetch);
            let (out, _) = run(c, vec![bytes.clone()], 4, 9_000, NEVER).unwrap();
            let (got, ..) = read_output(&schema, &out);
            let case = format!("{fetch} of {groups} groups");
            assert_top(Keys::Strings, &got, &all, &limit(fetch), &case);
        }
    }
}

#[test]
fn the_rank_reads_its_own_counts_wherever_they_are_in_the_row() {
    // The COUNT follows a SUM whose counts differ: ranking by the SUM's would keep other groups.
    let specs = [(2, 1, Agg::SumInt), (0, u32::MAX, Agg::Count)];
    let schema = Schema::new(
        2,
        0b10,
        0,
        specs
            .iter()
            .map(|&(kind, column, agg)| AggSpec { kind, column, agg })
            .collect(),
    )
    .unwrap();
    let aggs = specs.map(|(_, _, agg)| agg);
    let mut rng = Rng(12);
    let snaps = (0..3)
        .map(|_| {
            let mut snap = snapshot(&mut rng, Keys::Numeric, 400, 600);
            snap.aggs = specs
                .iter()
                .map(|&(kind, column, _)| PartialAggSpec { kind, column })
                .collect();
            for group in &mut snap.groups {
                let (sum, count) = (1 + rng.below(50) as u64, rng.below(50) as u64);
                group.stats = vec![int_stat(sum, 3), int_stat(count, 1)];
            }
            snap
        })
        .collect();
    let (bytes, payloads) = stream_of(&schema, snaps);
    let (all, _) = oracle(&aggs, &payloads);
    let limit = Limit {
        skip: 4,
        fetch: Some(20),
        cut: Cut::Rank(1),
        ties: Vec::new(),
        having: None,
    };
    for groups in [100_000, 50] {
        let mut c = config(schema.clone(), 1, groups, 64);
        c.limit = limit.clone();
        let (out, _) = run(c, vec![bytes.clone()], 3, 9_000, NEVER).unwrap();
        let (got, ..) = read_output(&schema, &out);
        assert_top(Keys::Numeric, &got, &all, &limit, &format!("{groups}"));
    }
}

#[test]
fn a_rank_must_name_a_count_of_a_grouped_query() {
    let ungrouped = Schema::new(
        0,
        0,
        0,
        vec![AggSpec {
            kind: 0,
            column: u32::MAX,
            agg: Agg::Count,
        }],
    )
    .unwrap();
    for (schema, rank) in [
        (grouped_schema(), 1),
        (grouped_schema(), 99),
        (ungrouped, 0),
    ] {
        let mut c = config(schema, 1, 10, 0);
        c.limit.cut = Cut::Rank(rank);
        let why = Invalid::Cut;
        assert_eq!(Reducer::bytes_for(&c), Err(ConfigError::Invalid(why)));
    }
    let mut c = config(grouped_schema(), 1, 10, 0);
    c.limit.cut = Cut::Rank(0);
    assert!(Reducer::new(c).is_ok());
}

#[test]
fn having_drops_groups_before_a_cut_resident_or_spilled() {
    let mut rng = Rng(41);
    let streams: Vec<_> = (0..3)
        .map(|_| input(&mut rng, Keys::Numeric, 3, 200, 400))
        .collect();
    let payloads: Vec<PartialSnapshot> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
    let (all, _) = oracle(&grouped_aggs(), &payloads);
    let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
    let mut counts: Vec<u64> = all.values().map(|stats| stats[0].0).collect();
    counts.sort_unstable();
    let median = counts[counts.len() / 2];
    assert!(counts[0] < median && median < counts[counts.len() - 1]);
    // At least, at most and exactly the median, and no count at all.
    for (min, max) in [(median, u64::MAX), (0, median), (median, median), (1, 0)] {
        let kept: Summary = all
            .iter()
            .filter(|(_, stats)| (min..=max).contains(&stats[0].0))
            .map(|(key, stats)| (key.clone(), stats.clone()))
            .collect();
        let having = Some(CountBound {
            aggregate: 0,
            min,
            max,
        });
        for cut in [Cut::None, Cut::Rank(0), Cut::Least, Cut::Any] {
            let limit = Limit {
                skip: 0,
                fetch: Some(5),
                cut,
                ties: vec![0, 1],
                having,
            };
            // Resident, then spilled into partitions that split.
            for (groups, io) in [(100_000, 64), (40, 1)] {
                let mut c = config(grouped_schema(), 3, groups, io);
                c.limit = limit.clone();
                let (out, _) = run(c, bytes.clone(), 1, 3_000, NEVER).unwrap();
                let (got, ..) = read_output(&grouped_schema(), &out);
                let case = format!("{limit:?}, {groups} groups");
                if cut == Cut::Any {
                    // Any five of them.
                    assert_eq!(got.len(), kept.len().min(5), "{case}");
                    assert!(got.iter().all(|(k, v)| kept.get(k) == Some(v)), "{case}");
                } else {
                    assert_top(Keys::Numeric, &got, &kept, &limit, &case);
                }
            }
        }
    }
}

#[test]
fn having_must_bound_a_count_of_whole_groups() {
    let bound = |aggregate| CountBound {
        aggregate,
        min: 2,
        max: u64::MAX,
    };
    let count = |kind, column| AggSpec {
        kind,
        column,
        agg: Agg::Count,
    };
    let distinct = schema::COUNT_DISTINCT;
    let pairs = Schema::new(2, 0b10, 0, vec![count(0, u32::MAX), count(distinct, 4)]).unwrap();
    let ungrouped = Schema::new(0, 0, 0, vec![count(0, u32::MAX)]).unwrap();
    for (schema, aggregate) in [
        (grouped_schema(), 1),
        (grouped_schema(), 99),
        (pairs, 0),
        (ungrouped, 0),
    ] {
        let mut c = config(schema, 1, 10, 0);
        c.limit.having = Some(bound(aggregate));
        let why = Invalid::Having;
        assert_eq!(Reducer::bytes_for(&c), Err(ConfigError::Invalid(why)));
    }
    let mut c = config(grouped_schema(), 1, 10, 0);
    c.limit.having = Some(bound(0));
    assert!(Reducer::new(c).is_ok());
}

#[test]
fn large_partials_split_into_many_frames_are_decoded() {
    let mut rng = Rng(7);
    let streams: Vec<_> = (0..2)
        .map(|_| input(&mut rng, Keys::Numeric, 2, 3_000, 5_000))
        .collect();
    let payloads: Vec<PartialSnapshot> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
    let frames: usize = streams.iter().map(|(b, _)| frame_lens(b).count()).sum();
    assert!(
        frames > 2 * payloads.len(),
        "{frames} frames: expected split partials"
    );
    let aggs = grouped_aggs();
    let (expect, expect_passed) = oracle(&aggs, &payloads);
    let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
    for groups in [100_000, 500] {
        let c = config(grouped_schema(), 2, groups, 128);
        let (out, _) = run(c, bytes.clone(), 3, 50_000, NEVER).unwrap();
        let (got, passed, frames) = read_output(&grouped_schema(), &out);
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
    let schema = Schema::new(0, 0, 0, specs).unwrap();
    let mut end = vec![0; HEADER_BYTES];
    encode_frame(FRAME_END, 0, &[], &mut end).unwrap();
    let empty_row = Summary::from([(vec![], vec![(0, None), (0, None)])]);
    for inputs in [0, 2] {
        // Streams of only an End frame, or producers that never opened theirs.
        for stream in [end.clone(), Vec::new()] {
            let c = config(schema.clone(), inputs, 1, 4);
            let (out, _) = run(c, vec![stream; inputs], 1, 9, NEVER).unwrap();
            assert_eq!(read_output(&schema, &out), (empty_row.clone(), 0, 1));
        }
    }
}

#[test]
fn a_producer_that_never_opened_its_stream_contributes_nothing() {
    let mut rng = Rng(31);
    let streams: Vec<_> = (0..2)
        .map(|_| input(&mut rng, Keys::Numeric, 3, 100, 80))
        .collect();
    let payloads: Vec<PartialSnapshot> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
    let aggs = grouped_aggs();
    let (expect, expect_passed) = oracle(&aggs, &payloads);
    let [(first, _), (second, _)] = <[_; 2]>::try_from(streams).unwrap();
    // Resident, and spilled through a small table.
    for groups in [100_000, 7] {
        let c = config(grouped_schema(), 4, groups, 16);
        let inputs = vec![Vec::new(), first.clone(), Vec::new(), second.clone()];
        let (out, _) = run(c, inputs, 3, 500, NEVER).unwrap();
        let (got, passed, _) = read_output(&grouped_schema(), &out);
        assert_same(&got, &expect, &format!("groups {groups}"));
        assert_eq!(passed, expect_passed);
    }
}

#[test]
fn failures_are_terminal_and_explicit() {
    let mut rng = Rng(9);
    let (bytes, _) = input(&mut rng, Keys::Numeric, 2, 50, 40);
    let attempt = |bytes: Vec<u8>, groups, fail| {
        let c = config(grouped_schema(), 1, groups, 4);
        run(c, vec![bytes], 5, 1_000, fail)
    };

    // Truncated mid-frame.
    let cut = bytes[..bytes.len() - 40].to_vec();
    assert!(matches!(
        attempt(cut, 1_000, NEVER),
        Err(Error::Stream {
            stream: 0,
            error: StreamError::Truncated
        })
    ));

    // A corrupt frame magic.
    let mut bad = bytes.clone();
    bad[HEADER_BYTES] ^= 0xff;
    assert_eq!(
        attempt(bad, 1_000, NEVER).err(),
        Some(Error::Decode {
            stream: 0,
            error: DecodeError::Header
        })
    );

    // A frame kind the reducer does not take.
    let mut data = vec![0; HEADER_BYTES + 1];
    encode_frame(FRAME_DATA_BATCH, 0, &[1], &mut data).unwrap();
    assert_eq!(
        attempt(data, 1_000, NEVER).err(),
        Some(Error::UnexpectedFrame {
            stream: 0,
            kind: FrameKind::DataBatch
        })
    );

    // Each kind of operation failing, with a one-group table so every kind is issued.
    let kinds: [FailWhen; 4] = [
        |q| matches!(q, Request::Write { .. }),
        |q| matches!(q, Request::Read { .. }),
        |q| matches!(q, Request::Output { .. }),
        |q| matches!(q, Request::Seal { .. }),
    ];
    for fail in kinds {
        assert!(matches!(attempt(bytes.clone(), 1, fail), Err(Error::Io(_))));
    }
}

#[test]
fn an_overflowing_sum_fails_the_reducer() {
    let specs = vec![AggSpec {
        kind: 2,
        column: 1,
        agg: Agg::SumInt,
    }];
    let schema = Schema::new(0, 0, 0, specs).unwrap();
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
    let payload = &frames_of(&schema, &snap).unwrap()[0];
    let mut frame = vec![0; MAX_FRAME];
    let n = encode_frame(FRAME_PARTIAL, 0, payload, &mut frame).unwrap();
    let mut bytes = [&frame[..n], &frame[..n]].concat();
    let e = encode_frame(FRAME_END, 0, &[], &mut frame).unwrap();
    bytes.extend_from_slice(&frame[..e]);
    let c = config(schema, 1, 1, 4);
    assert_eq!(
        run(c, vec![bytes], 1, 100, NEVER).err(),
        Some(Error::Aggregate(AggError::Overflow))
    );
}

/// [`grouped_schema`] whose integer key part the plan proves fits `width` bytes.
fn narrow_schema(width: u8) -> Schema {
    let schema = grouped_schema();
    let specs: Vec<AggSpec> = KINDS
        .map(|(kind, column, agg)| AggSpec { kind, column, agg })
        .to_vec();
    let proofs = schema::Proofs {
        key_widths: vec![width, 8],
        ..schema::Proofs::none(2, &specs)
    };
    let narrow = schema.with_proofs(proofs).unwrap();
    // A one-byte NULL bitmap, the integer at `width`, the float's 8, of today's 20.
    assert_eq!(narrow.max_stored_key_bytes(), 1 + usize::from(width) + 8);
    narrow
}

/// Keys packed to the plan's widths spill, merge and come out as canonical ones do: integers of
/// both signs and NULLs in one byte, then two. A value past its width has no frame, and a frame
/// packed by other proofs fails the job.
#[test]
fn narrow_keys_match_the_oracle_across_spills() {
    let snapshots = |rng: &mut Rng, distinct| -> Vec<_> {
        (0..4)
            .map(|_| snapshot(rng, Keys::Numeric, 150, distinct))
            .collect()
    };
    for (width, distinct) in [(1, 120), (2, 3000)] {
        let mut rng = Rng(width.into());
        let streams: Vec<_> = (0..3)
            .map(|_| stream_of(&narrow_schema(width), snapshots(&mut rng, distinct)))
            .collect();
        let payloads: Vec<PartialSnapshot> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
        let (expect, expect_passed) = oracle(&grouped_aggs(), &payloads);
        let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
        for (seed, &(groups, io, chunk)) in [(100_000, 64, 7), (3, 1, 64), (50, 16, 40)]
            .iter()
            .enumerate()
        {
            let c = config(narrow_schema(width), 3, groups, io);
            let (out, stats) = run_grown(c, bytes.clone(), seed as u64 + 1, chunk);
            let (got, passed, _) = read_output(&narrow_schema(width), &out);
            assert_same(&got, &expect, &format!("width {width} groups {groups}"));
            assert_eq!(passed, expect_passed);
            assert_eq!(groups < expect.len(), stats.writes > 0, "{stats:?}");
        }
    }
    let wide = snapshots(&mut Rng(9), 300);
    assert!(wide
        .iter()
        .any(|s| frames_of(&narrow_schema(1), s).is_err()));
    let (wide, _) = stream_of(&Keys::Numeric.schema(), wide);
    let c = config(narrow_schema(1), 1, 100_000, 64);
    let schema = DecodeError::Schema;
    assert_eq!(
        run(c, vec![wide], 1, 100, NEVER).err(),
        Some(Error::Decode {
            stream: 0,
            error: schema
        })
    );
}

/// [`grouped_schema`], its integer column proven never NULL: COUNT(*), SUM(int) and MAX(int)
/// count alike, so the table holds one count for the three.
fn shared_count_schema() -> Schema {
    let specs: Vec<AggSpec> = KINDS
        .map(|(kind, column, agg)| AggSpec { kind, column, agg })
        .to_vec();
    let proofs = schema::Proofs {
        counts_rows: KINDS.map(|(_, column, _)| column != 2).to_vec(),
        ..schema::Proofs::none(2, &specs)
    };
    let shared = grouped_schema().with_proofs(proofs).unwrap();
    let narrowest = |s: &Schema| s.state_bytes(Widths::Narrowest);
    assert_eq!(narrowest(&shared) + 2, narrowest(&grouped_schema()));
    shared
}

/// `snap` with integer values of the first `widths` of four ranges, a byte's to near `i64`'s,
/// and both signs: all four make sums that need `i128`.
fn wide_values(rng: &mut Rng, mut snap: PartialSnapshot, widths: usize) -> PartialSnapshot {
    for group in &mut snap.groups {
        let count = group.stats[0].count;
        let magnitude = match rng.below(widths) {
            0 => rng.below(100) as i64,
            1 => rng.below(1 << 20) as i64,
            2 => rng.below(1 << 40) as i64,
            _ => i64::MAX - rng.below(1000) as i64,
        };
        let v = if rng.below(2) == 0 {
            magnitude
        } else {
            -magnitude
        };
        for (stat, (_, _, agg)) in group.stats.iter_mut().zip(KINDS) {
            if matches!(agg, Agg::SumInt | Agg::MaxInt) {
                *stat = int_stat(count, v);
            }
        }
    }
    snap
}

/// Integer states that start at a byte widen as values of every width and sign arrive, a few
/// keys taking most rows, NULLs among them: through grants, through refusals that spill and
/// refit the emptied table, and within the floor's own room, under packed and canonical keys.
/// A table that grew and then spilled refits within the bytes it holds. Spilled groups of one width
/// merge with those of another. The output is the oracle's however the host answers.
#[test]
fn widening_columns_match_the_oracle_through_grants_and_refusals() {
    for keys in [Keys::Numeric, Keys::Strings] {
        let schemas = match keys {
            Keys::Numeric => vec![grouped_schema(), shared_count_schema()],
            Keys::Strings => vec![keys.schema()],
        };
        widening_matches_the_oracle(keys, &schemas);
    }
}

/// The widening test over groups of `keys`, planned with each of `schemas`.
fn widening_matches_the_oracle(keys: Keys, schemas: &[Schema]) {
    let mut rng = Rng(21);
    let streams: Vec<_> = (0..2)
        .map(|_| {
            // Every other frame's groups come from five keys. The first half's values fit a
            // byte, so a table can grow and spill before a column widens: emptied, it refits.
            let snaps = (0..8).map(|f| {
                let distinct = if f % 2 == 0 { 5 } else { 2000 };
                let snap = snapshot(&mut rng, keys, 150, distinct);
                wide_values(&mut rng, snap, if f < 4 { 1 } else { 4 })
            });
            stream_of(&keys.schema(), snaps.collect())
        })
        .collect();
    let payloads: Vec<PartialSnapshot> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
    let (expect, expect_passed) = oracle(&grouped_aggs(), &payloads);
    let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
    for schema in schemas {
        for (groups, io) in [(100_000, 64), (40, 16)] {
            // 20,000 bytes let a table grow, then refuse it, spilling it before it widens.
            for pool in [isize::MAX, 20_000, 2_000, 0] {
                let c = config(schema.clone(), 2, groups, io);
                let (out, stats) = run_granting(c, bytes.clone(), 3, 500, pool);
                let (got, passed, _) = read_output(&keys.schema(), &out);
                let case = format!("{keys:?}, {groups} groups, a pool of {pool}: {stats:?}");
                assert_same(&got, &expect, &case);
                assert_eq!(passed, expect_passed, "{case}");
                assert!(stats.widenings > 0, "{case}");
                assert_eq!(
                    stats.writes > 0,
                    groups < expect.len() || pool < isize::MAX,
                    "{case}"
                );
                // Tables of 40 groups spill segments at many widths, which their partitions'
                // rebuilds read back.
                assert!(groups > 40 || stats.rebuilt > 1, "{case}");
            }
        }
    }
}

// --- COUNT(DISTINCT) ---------------------------------------------------------------------------

/// COUNT(DISTINCT) of the last key part, beside COUNT(*), SUM(int) and MIN(float) as in Q9.
const DISTINCT_KINDS: [(u8, u32, Agg); 4] = [
    (schema::COUNT_DISTINCT, 9, Agg::Count),
    (0, u32::MAX, Agg::Count),
    (2, 1, Agg::SumInt),
    (4, 2, Agg::MinFloat),
];

/// The COUNT(DISTINCT) alone, as Q4 and Q8: the first of [`DISTINCT_KINDS`].
const ALONE: usize = 1;

/// What a COUNT(DISTINCT)'s pairs are keyed by: their group's parts, then the counted value.
#[derive(Clone, Copy, Debug)]
enum Pairs {
    /// No GROUP BY and an integer value: Q4, and Q5 and S2 with their text hashed.
    Ungrouped,
    /// [`Keys::Numeric`] groups and an integer value, as Q8 to Q11.
    Numeric,
    /// [`Keys::Strings`] groups and a string value: a group's pairs differ only past parts of
    /// varying length.
    Strings,
}

impl Pairs {
    /// Key parts, float parts and string parts, the value last.
    fn wire(self) -> (usize, u32, u32) {
        match self {
            Pairs::Ungrouped => (1, 0, 0),
            Pairs::Numeric => (3, 0b010, 0),
            Pairs::Strings => (4, 0, 0b1101),
        }
    }

    fn schema(self) -> Schema {
        self.schema_of(DISTINCT_KINDS.len())
    }

    /// The schema of the first `aggs` of [`DISTINCT_KINDS`].
    fn schema_of(self, aggs: usize) -> Schema {
        let specs = DISTINCT_KINDS[..aggs]
            .iter()
            .map(|&(kind, column, agg)| AggSpec { kind, column, agg });
        let (parts, floats, strings) = self.wire();
        Schema::new(parts, floats, strings, specs.collect()).unwrap()
    }

    /// The keys of the groups the pairs fold into, which a rank's ties are cut by.
    fn groups(self) -> Option<Keys> {
        match self {
            Pairs::Ungrouped => None,
            Pairs::Numeric => Some(Keys::Numeric),
            Pairs::Strings => Some(Keys::Strings),
        }
    }

    /// Group `a`'s key, as [`Keys::key`] picks it, then value `v`, `None` being NULL.
    fn key(self, rng: &mut Rng, a: usize, v: Option<usize>) -> Vec<PartialKeyPart> {
        let mut parts = self.groups().map_or(Vec::new(), |keys| keys.key(rng, a));
        parts.push(match (self, v) {
            (_, None) => PartialKeyPart::Null,
            (Pairs::Strings, Some(v)) => {
                PartialKeyPart::Bytes(format!("u{v}").repeat(1 + v % 3).into_bytes())
            }
            (_, Some(v)) => PartialKeyPart::Int(v as i128 - 50),
        });
        parts
    }
}

/// A node's partial of `rows` rows, of `groups` groups and `values` values, of the first `aggs`
/// of [`DISTINCT_KINDS`]: one row per pair, as a scan sends them.
fn distinct_snapshot(
    rng: &mut Rng,
    pairs: Pairs,
    aggs: usize,
    rows: usize,
    groups: usize,
    values: usize,
) -> PartialSnapshot {
    let mut seen = BTreeMap::new();
    for _ in 0..rows {
        let a = rng.below(groups);
        let value = (rng.below(8) != 0).then(|| rng.below(values));
        let key = pairs.key(rng, a, value);
        let count = 1 + rng.below(4) as u64;
        let v = rng.below(2000) as i64 - 1000;
        let min = [f64::NAN, -0.0, 0.5, v as f64][rng.below(4)];
        // A pair's COUNT(DISTINCT) state is never read: it counts once when its value is
        // present. A scan counts the rows whose value is not NULL, but every eleventh value
        // counts none, as a combiner of COUNT(DISTINCT)s alone sends them all.
        let distinct = match value {
            Some(v) if v % 11 != 10 => count,
            _ => 0,
        };
        let mut stats = vec![
            int_stat(distinct, 1),
            int_stat(count, 1),
            int_stat(count, v),
            float_stat(count, min),
        ];
        stats.truncate(aggs);
        // A node's partial has each key once.
        seen.entry(key.clone())
            .or_insert(PartialGroup { key, stats });
    }
    let (key_len, key_float_mask, key_string_mask) = pairs.wire();
    PartialSnapshot {
        grouped: pairs.groups().is_some(),
        order_groups_by_count: false,
        limit: u32::MAX,
        offset: 0,
        passed_rows: rng.below(1000) as u64,
        aggs: DISTINCT_KINDS[..aggs]
            .iter()
            .map(|&(kind, column, _)| PartialAggSpec { kind, column })
            .collect(),
        groups: seen.into_values().collect(),
        key_len: key_len as u8,
        key_float_mask,
        key_string_mask,
    }
}

/// The groups the oracle outputs for these pair partials: it merges them, then folds
/// each group's pairs. Also how many pairs there are.
fn distinct_oracle(payloads: &[PartialSnapshot]) -> (Summary, u64, usize) {
    let mut snaps = payloads.iter().cloned();
    let first = snaps.next().unwrap();
    let merged = snaps.fold(first, |acc, s| merge_partial_snapshots(&acc, &s).unwrap());
    let folded = distinct_counts_snapshot(&merged).unwrap();
    let aggs: Vec<Agg> = DISTINCT_KINDS[..merged.aggs.len()]
        .iter()
        .map(|&(_, _, agg)| agg)
        .collect();
    let mut summary = Summary::new();
    summarize(&aggs, &folded.groups, &mut summary);
    (summary, folded.passed_rows, merged.groups.len())
}

#[test]
fn count_distinct_matches_the_oracle_resident_spilled_and_ranked() {
    let unranked = Limit::default();
    // Ties go by the second group part, then the first: a NULL or negative integer, a float, a
    // string.
    let top = Limit {
        skip: 3,
        fetch: Some(10),
        cut: Cut::Rank(0),
        ties: vec![1, 0],
        having: None,
    };
    let shapes = [Pairs::Ungrouped, Pairs::Numeric, Pairs::Strings]
        .into_iter()
        .enumerate()
        .flat_map(|shape| [(shape, DISTINCT_KINDS.len()), (shape, ALONE)]);
    for ((seed, pairs), aggs) in shapes {
        let mut rng = Rng(70 + seed as u64);
        let schema = pairs.schema_of(aggs);
        // Few values and frames from every stream, so each pair is in many inputs and runs,
        // and many groups tie on their distinct count.
        let snaps = |rng: &mut Rng| {
            let snaps = (0..3).map(|_| distinct_snapshot(rng, pairs, aggs, 150, 40, 30));
            stream_of(&schema, snaps.collect())
        };
        let streams: Vec<_> = (0..3).map(|_| snaps(&mut rng)).collect();
        let payloads: Vec<PartialSnapshot> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
        let (all, expect_passed, all_pairs) = distinct_oracle(&payloads);
        let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
        let limits = match pairs.groups() {
            Some(_) => vec![unranked.clone(), top.clone()],
            None => vec![unranked.clone()],
        };
        // (groups, io): resident; spilled; spilled into partitions that split.
        for (groups, io) in [(100_000, 64), (300, 7), (40, 1)] {
            for (i, limit) in limits.iter().enumerate() {
                let mut c = config(schema.clone(), 3, groups, io);
                c.limit = limit.clone();
                let (out, stats) = run(c, bytes.clone(), i as u64 + 1, 2_000, NEVER).unwrap();
                let (got, passed, _) = read_output(&schema, &out);
                let case = format!("{pairs:?}, {aggs} aggregates, {limit:?}, {groups} groups");
                match pairs.groups() {
                    Some(keys) => assert_top(keys, &got, &all, limit, &case),
                    None => assert_same(&got, &all, &case),
                }
                assert_eq!(passed, expect_passed, "{case}");
                assert_eq!(groups < all_pairs, stats.reads > 0, "{case}: spilled?");
                // Folded counts are stamped with no limit and no offset.
                let label = (u32::MAX, 0, matches!(limit.cut, Cut::Rank(_)));
                assert!(
                    output_labels(&schema, &out).iter().all(|&l| l == label),
                    "{case}"
                );
            }
        }
    }
}

/// Folding a few groups' many pairs adds their counts and sums up past what any pair's row
/// holds, and their sketches and text up past the arena: the reducer widens the table's columns
/// and grows its arena before it folds, or, refused, spills the pairs and folds fewer at a
/// time. Its groups are the oracle's whichever it does.
#[test]
fn folding_many_pairs_into_few_groups_widens_or_spills_first() {
    for (seed, pairs) in [Pairs::Numeric, Pairs::Strings].into_iter().enumerate() {
        let mut rng = Rng(90 + seed as u64);
        let schema = pairs.schema_of(DISTINCT_KINDS.len());
        let snaps = |rng: &mut Rng| {
            let snaps = (0..2)
                .map(|_| distinct_snapshot(rng, pairs, DISTINCT_KINDS.len(), 2_000, 3, 1_000));
            stream_of(&schema, snaps.collect())
        };
        let streams: Vec<_> = (0..2).map(|_| snaps(&mut rng)).collect();
        let payloads: Vec<PartialSnapshot> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
        let (all, _, all_pairs) = distinct_oracle(&payloads);
        let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
        // Resident; in a table of every pair, with no room past it; and spilled.
        for (groups, io) in [(100_000, 64), (all_pairs, 64), (500, 7)] {
            let c = config(schema.clone(), 2, groups, io);
            let (out, stats) = run(c, bytes.clone(), 1, 2_000, NEVER).unwrap();
            let (got, ..) = read_output(&schema, &out);
            assert_same(
                &got,
                &all,
                &format!("{pairs:?}, {groups} groups: {stats:?}"),
            );
        }
    }
}

/// Pairs that fit the table, but not the wider column their fold needs, spill to fold fewer at a
/// time: into partitions the emptied table is widened for, so that none splits for want of it.
#[test]
fn a_fold_with_no_room_to_widen_spills_its_pairs_once() {
    let shape = Distinct::Exact(Pairs::Numeric);
    let pairs: Vec<_> = (0..3).flat_map(|a| pairs_of(a, 0..40)).collect();
    let mut snap = shape.partial(&pairs);
    let pairs = snap.groups.iter_mut();
    pairs.for_each(|pair| pair.stats[1] = int_stat(200, 1));
    let (bytes, payloads) = stream_of(&shape.schema(), vec![snap]);
    let c = config(shape.schema(), 1, 200, 64);
    let (out, stats) = run(c, vec![bytes], 1, 2_000, NEVER).unwrap();
    let case = format!("{stats:?}");
    assert_same(&shape.output(&out).0, &shape.expect(&payloads).0, &case);
    assert_eq!((stats.spills, stats.split), (1, 0), "{case}");
}

/// A combiner of COUNT(DISTINCT)s alone updates no state: every pair it sends counts 0, the
/// pairs of NULL values among them, and the reducer counts each group's present values,
/// resident or spilled, as the rows hold them. Ungrouped, as Q4, and grouped, as Q8.
#[test]
fn a_distinct_only_combiner_sends_counts_of_0_that_fold_to_the_rows_distinct_values() {
    use wcol_aggregate::agg::Input;
    const ROWS: usize = 3000;
    for (seed, pairs) in [Pairs::Ungrouped, Pairs::Numeric].into_iter().enumerate() {
        let schema = pairs.schema_of(ALONE);
        // Group `a`'s parts: for `Pairs::Numeric`, an int, now and then NULL, and a float.
        let group = |a: usize| match pairs.groups() {
            None => Vec::new(),
            Some(_) => {
                let int = match a % 7 {
                    0 => PartialKeyPart::Null,
                    _ => PartialKeyPart::Int(a as i128 - 20),
                };
                vec![int, PartialKeyPart::Float(((a % 3) as f64 + 0.5).to_bits())]
            }
        };
        // 3000 rows over 40 groups and 200 values, an eighth of them NULL; and each group's
        // values, as the reducer must count them.
        let mut rng = Rng(90 + seed as u64);
        let (mut offsets, mut keys, mut hashes, mut present) =
            (vec![0u32], Vec::new(), Vec::new(), Vec::new());
        let mut values: BTreeMap<Vec<PartialKeyPart>, Vec<usize>> = BTreeMap::new();
        let mut key = vec![0; schema.max_key_bytes()];
        for _ in 0..ROWS {
            let (a, value) = (rng.below(40), (rng.below(8) != 0).then(|| rng.below(200)));
            let seen = values.entry(group(a)).or_default();
            seen.extend(value);
            let mut parts = group(a);
            parts.push(value.map_or(PartialKeyPart::Null, |v| PartialKeyPart::Int(v as i128)));
            let parts: Vec<_> = parts.iter().map(|p| key_part(p).unwrap()).collect();
            let len = schema::put_key(&schema, &parts, &mut key).unwrap();
            let key = &key[..len];
            // Stored as the schema's tables store it, hashed canonical.
            let (packing, at) = (schema.packing(), keys.len());
            keys.resize(at + packing.stored_len(&CANONICAL, key), 0);
            packing.store(&CANONICAL, key, &mut keys[at..]);
            offsets.push(keys.len() as u32);
            hashes.push(canonical_hash(&schema, key));
            present.push(u8::from(value.is_some()));
        }
        let expect: Summary = values
            .into_iter()
            .map(|(group, mut seen)| {
                seen.sort_unstable();
                seen.dedup();
                (group, vec![(seen.len() as u64, None)])
            })
            .collect();
        // A table of 64 groups, so the pairs go in many flushes.
        let mut c = Combiner::new(CombinerConfig {
            key_bytes: schema.max_key_bytes(),
            sketch_bytes: 0,
            schema: schema.clone(),
            groups: 64,
            partitions: 1,
            route: Route::Group,
            frame_bytes: MAX_FRAME,
            mode: CombineMode::LocalAggregate,
        })
        .unwrap();
        let (mut ids, mut slot, mut stream) = (vec![0; ROWS], vec![0; MAX_FRAME], Vec::new());
        let (mut sent, mut nulls, each) = (0, 0, each_row(ROWS));
        let mut send = |c: &mut Combiner, stream: &mut Vec<u8>| {
            c.flush();
            // A table's frames go whole.
            while let Some(Wrote::Frame { len, .. }) = c.next_frame_into(&mut slot, None).unwrap() {
                let snap = snapshot_of(&schema, &slot[HEADER_BYTES..len]).unwrap();
                for pair in &snap.groups {
                    assert_eq!(pair.stats[0].count, 0, "{pairs:?}: {:?} counted", pair.key);
                    nulls += usize::from(pair.key.last() == Some(&PartialKeyPart::Null));
                }
                sent += snap.groups.len();
                stream.extend_from_slice(&slot[..len]);
            }
        };
        c.pass(ROWS as u64);
        let mut at = 0;
        while at < ROWS {
            let mut local = locally(&mut c);
            let groups = local
                .group_ids(&offsets[at..], &keys, &hashes[at..], &mut ids)
                .unwrap();
            let n = groups.count();
            at += groups
                .update(
                    key_rows(&each, n),
                    &[(Input::Present(&present[at..at + n]), 0)],
                )
                .unwrap();
            if at < ROWS {
                send(&mut c, &mut stream);
            }
        }
        send(&mut c, &mut stream);
        assert!(
            sent > 64 && nulls > 0,
            "{pairs:?}: {sent} pairs, {nulls} of NULL"
        );
        let mut end = vec![0; HEADER_BYTES];
        encode_frame(FRAME_END, 0, &[], &mut end).unwrap();
        stream.extend_from_slice(&end);
        // Resident, and spilled.
        for (groups, io) in [(100_000, 64), (12, 1)] {
            let c = config(schema.clone(), 1, groups, io);
            let (out, stats) = run(c, vec![stream.clone()], 1, 2_000, NEVER).unwrap();
            let case = format!("{pairs:?}, {groups} groups");
            let (got, passed, _) = read_output(&schema, &out);
            assert_eq!((got, passed), (expect.clone(), ROWS as u64), "{case}");
            assert_eq!(groups == 12, stats.reads > 0, "{case}: spilled?");
        }
    }
}

/// A distinct count over no rows outputs what the oracle does: an ungrouped one its one empty
/// row, held as its NULL value's pair even when the plan proves the column never NULL.
#[test]
fn a_count_distinct_over_no_rows_outputs_what_the_oracle_does() {
    let mut end = vec![0; HEADER_BYTES];
    encode_frame(FRAME_END, 0, &[], &mut end).unwrap();
    let empty_row = Summary::from([(vec![], vec![(0, None); 4])]);
    let required = |schema: Schema| {
        let (parts, specs) = (schema.key_parts(), schema.specs().to_vec());
        let width = |p: usize| match schema.float_keys() >> p & 1 {
            1 => 8,
            _ => 4,
        };
        let proofs = schema::Proofs {
            key_widths: (0..parts).map(width).collect(),
            nullable_keys: 0,
            ..schema::Proofs::none(parts, &specs)
        };
        schema.with_proofs(proofs).unwrap()
    };
    for pairs in [Pairs::Ungrouped, Pairs::Numeric] {
        let expect = match pairs.groups() {
            Some(_) => Summary::new(),
            None => empty_row.clone(),
        };
        for schema in [pairs.schema(), required(pairs.schema())] {
            for inputs in [0, 2] {
                let c = config(schema.clone(), inputs, 1, 4);
                let (out, _) = run(c, vec![end.clone(); inputs], 1, 9, NEVER).unwrap();
                assert_eq!(read_output(&schema, &out), (expect.clone(), 0, 1));
            }
        }
    }
}

#[test]
fn a_count_distinct_schema_needs_its_value_and_one_column() {
    let spec = |kind, column| AggSpec {
        kind,
        column,
        agg: Agg::Count,
    };
    let distinct = schema::COUNT_DISTINCT;
    assert!(Schema::new(0, 0, 0, vec![spec(distinct, 4)]).is_err());
    assert!(Schema::new(2, 0, 0, vec![spec(distinct, 4), spec(distinct, 5)]).is_err());
    let s = Schema::new(2, 0b10, 0, vec![spec(distinct, 4), spec(distinct, 4)]).unwrap();
    assert!(s.pairs() && s.grouped());
    let out = s.output();
    assert!(!out.pairs() && out.grouped());
    assert_eq!(
        out.specs(),
        [spec(1, 4), spec(1, 4)],
        "COUNT(DISTINCT)s output as COUNTs"
    );
    assert_eq!(
        (s.max_key_bytes(), out.max_key_bytes()),
        (24, 12),
        "the group's mask and word, then the value's"
    );
    let ungrouped = Schema::new(1, 0, 0b1, vec![spec(distinct, 4)]).unwrap();
    assert!(ungrouped.pairs() && !ungrouped.grouped() && !ungrouped.output().grouped());
}

// --- approx_count_distinct ---------------------------------------------------------------------

/// ClickBench's approx_count_distinct shapes, grouped by an integer.
#[derive(Clone, Copy, Debug)]
enum Approx {
    /// `approx_count_distinct(UserID)`, ranked by the finalizer, never by a reducer.
    A2,
    /// SUM, COUNT(*), AVG and `approx_count_distinct(UserID)`.
    A3,
    /// Two sketches: `approx_count_distinct(ClientIP)` and `approx_count_distinct(RegionID)`.
    A4,
    /// COUNT(DISTINCT) beside one: (group, value) pairs whose rows carry the sketch.
    Pairs,
}

impl Approx {
    fn kinds(self) -> Vec<(u8, u32, Agg)> {
        let approx = |column| (schema::APPROX_DISTINCT, column, Agg::Sketch);
        match self {
            Approx::A2 => vec![approx(9)],
            Approx::A3 => vec![
                (2, 1, Agg::SumInt),
                (0, u32::MAX, Agg::Count),
                (3, 2, Agg::SumInt),
                approx(9),
            ],
            Approx::A4 => vec![approx(7), approx(8)],
            Approx::Pairs => vec![(schema::COUNT_DISTINCT, 5, Agg::Count), approx(9)],
        }
    }

    fn aggs(self) -> Vec<Agg> {
        self.kinds().into_iter().map(|(_, _, agg)| agg).collect()
    }

    /// The group's part, and a pair's value.
    fn key_parts(self) -> usize {
        1 + usize::from(matches!(self, Approx::Pairs))
    }

    fn schema(self) -> Schema {
        let specs = self.kinds().into_iter();
        let specs = specs.map(|(kind, column, agg)| AggSpec { kind, column, agg });
        Schema::new(self.key_parts(), 0, 0, specs.collect()).unwrap()
    }
}

/// A stat of `n` rows whose values group `a`'s scan inserted into a sketch: from a window that
/// moves between nodes, so a group's sketches overlap; mostly a few values, none now and then,
/// and now and then enough to make the sketch dense.
fn sketch_stat(rng: &mut Rng, a: usize) -> PartialStat {
    let n = match rng.below(20) {
        0 => 9_000,
        1 => 0,
        _ => 1 + rng.below(40),
    };
    let start = (a * 1_000_000 + rng.below(3_000)) as i64;
    let mut hll = Hll::new();
    (start..start + n as i64).for_each(|v| hll.insert_i64(v));
    PartialStat {
        sketch: Some(hll),
        ..int_stat(n as u64, 1)
    }
}

/// A node's partial of `rows` rows of `groups` groups; for pairs, of 30 values and NULL.
fn sketch_snapshot(rng: &mut Rng, shape: Approx, rows: usize, groups: usize) -> PartialSnapshot {
    let mut seen = BTreeMap::new();
    for _ in 0..rows {
        let a = rng.below(groups);
        let mut key = vec![PartialKeyPart::Int(a as i128)];
        if let Approx::Pairs = shape {
            key.push(match rng.below(8) {
                0 => PartialKeyPart::Null,
                _ => PartialKeyPart::Int(rng.below(30) as i128),
            });
        }
        let count = 1 + rng.below(4) as u64;
        let v = rng.below(2000) as i64 - 1000;
        let counted = key.last() != Some(&PartialKeyPart::Null);
        let stats = shape
            .kinds()
            .into_iter()
            .map(|(kind, _, agg)| match (kind, agg) {
                (_, Agg::Sketch) => sketch_stat(rng, a),
                (schema::COUNT_DISTINCT, _) => int_stat(if counted { count } else { 0 }, 1),
                (_, Agg::Count) => int_stat(count, 1),
                _ => int_stat(count, v),
            })
            .collect();
        seen.entry(key.clone())
            .or_insert(PartialGroup { key, stats });
    }
    PartialSnapshot {
        grouped: true,
        order_groups_by_count: false,
        limit: u32::MAX,
        offset: 0,
        passed_rows: rng.below(1000) as u64,
        aggs: shape
            .kinds()
            .into_iter()
            .map(|(kind, column, _)| PartialAggSpec { kind, column })
            .collect(),
        groups: seen.into_values().collect(),
        key_len: shape.key_parts() as u8,
        key_float_mask: 0,
        key_string_mask: 0,
    }
}

/// What the reducer must output for these partials, their passed rows, and the rows the reducer
/// holds: groups, or pairs.
///
/// A2 to A4: the oracle's merge, its sketches byte for byte. Pairs: the oracle's final answer
/// (`finalize_groups`), as the reducer's output must finalize to it. Not the oracle's reducer,
/// whose fold (`distinct_counts_snapshot`) replaces a sketch with its estimate and drops it, so
/// the finalizer then estimates an empty sketch.
fn approx_oracle(shape: Approx, payloads: &[PartialSnapshot]) -> (Summary, u64, usize) {
    let mut snaps = payloads.iter().cloned();
    let first = snaps.next().unwrap();
    let merged = snaps.fold(first, |acc, s| merge_partial_snapshots(&acc, &s).unwrap());
    let mut summary = Summary::new();
    match shape {
        Approx::Pairs => summarize(
            &[Agg::Count; 2],
            &finalize_groups(&merged).unwrap(),
            &mut summary,
        ),
        _ => summarize(&shape.aggs(), &merged.groups, &mut summary),
    }
    (summary, merged.passed_rows, merged.groups.len())
}

/// The reducer's output as [`approx_oracle`] states it, and its passed rows.
fn approx_output(shape: Approx, bytes: &[u8]) -> (Summary, u64) {
    let Approx::Pairs = shape else {
        let (summary, passed, _) = read_output(&shape.schema(), bytes);
        return (summary, passed);
    };
    let snaps = output_snapshots(&shape.schema(), bytes);
    let mut summary = Summary::new();
    for snap in &snaps {
        summarize(
            &[Agg::Count; 2],
            &finalize_groups(snap).unwrap(),
            &mut summary,
        );
    }
    (summary, snaps.iter().map(|snap| snap.passed_rows).sum())
}

/// Groups with a few values each fill frames as their encoded sketches allow, resident and from
/// a merge: frames pack by their sketches' encoded size, not the longest a sketch can be.
#[test]
fn small_sketches_fill_output_frames() {
    let shape = Approx::A2;
    let mut rng = Rng(97);
    let snaps = (0..4).map(|_| {
        let mut snap = sketch_snapshot(&mut rng, shape, 8_000, 6_000);
        for group in &mut snap.groups {
            let values = 1 + rng.below(4) as i64;
            let mut hll = Hll::new();
            (0..values).for_each(|v| hll.insert_i64(v * 7_919 + rng.below(100) as i64));
            group.stats[0] = PartialStat {
                sketch: Some(hll),
                ..int_stat(values as u64, 1)
            };
        }
        snap
    });
    let (bytes, payloads) = stream_of(&shape.schema(), snaps.collect());
    let (expect, expect_passed, held) = approx_oracle(shape, &payloads);
    // A frame holds as many groups as fit their encoded sketches: between as many as fit
    // with the shortest output sketch, and with the longest.
    let schema = shape.schema();
    let fit = |sketch: usize| {
        let key = schema.min_stored_key_bytes();
        let fits = |n: usize| frame::fits(&schema, MAX_PAYLOAD, n, n * key, n * sketch);
        (1..).take_while(|&n| fits(n)).count()
    };
    let lengths = expect
        .values()
        .flatten()
        .filter_map(|(_, value)| match value {
            Some(Value::Sketch(bytes)) => Some(bytes.len()),
            _ => None,
        });
    let (shortest, longest) = lengths.fold((usize::MAX, 0), |(a, b), n| (a.min(n), b.max(n)));
    assert!(longest < 100, "small sketches: at most {longest} bytes");
    let (most, least) = (fit(shortest), fit(longest));
    assert!(held > 2 * most, "{held} groups, {most} a frame");
    for groups in [10_000, 500] {
        let c = config(shape.schema(), 1, groups, 64);
        let (out, stats) = run(c, vec![bytes.clone()], 3, 1 << 20, NEVER).unwrap();
        let (got, passed, frames) = read_output(&shape.schema(), &out);
        assert_same(&got, &expect, &format!("{groups} groups"));
        assert_eq!(passed, expect_passed);
        assert_eq!(groups < held, stats.reads > 0, "{groups} groups: spilled?");
        // Each partition a spilled reducer rebuilt ends on a frame of its own, part full.
        let packed = held.div_ceil(most)..=held.div_ceil(least) + stats.rebuilt as usize;
        assert!(packed.contains(&frames), "{groups} groups: {frames} frames");
    }
}

#[test]
fn approx_distinct_matches_the_oracle_resident_and_spilled() {
    let shapes = [Approx::A2, Approx::A3, Approx::A4, Approx::Pairs];
    for (seed, shape) in shapes.into_iter().enumerate() {
        let mut rng = Rng(90 + seed as u64);
        let snaps = |rng: &mut Rng| {
            let snaps = (0..3).map(|_| sketch_snapshot(rng, shape, 60, 30));
            stream_of(&shape.schema(), snaps.collect())
        };
        let streams: Vec<_> = (0..3).map(|_| snaps(&mut rng)).collect();
        let payloads: Vec<PartialSnapshot> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
        let (expect, expect_passed, held) = approx_oracle(shape, &payloads);
        // Output sketches both sparse and dense, by their tag.
        let tags: HashSet<u8> = expect
            .values()
            .flatten()
            .filter_map(|(_, value)| match value {
                Some(Value::Sketch(bytes)) => Some(bytes[0]),
                _ => None,
            })
            .collect();
        let pairs = matches!(shape, Approx::Pairs);
        assert_eq!(tags, if pairs { [].into() } else { [0, 1].into() });
        let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
        // (groups, io, max_chunk, least arena): resident, whole and fragmented; spilled; spilled
        // into partitions that split, blocks cut at every buffer; and spilled for want of
        // sketch bytes, the arena holding only twice one row's longest sketches.
        let cases = [
            (1_000, 64, 1 << 20, false),
            (1_000, 64, 777, false),
            (25, 7, 5_000, false),
            (3, 1, 3_000, false),
            (1_000, 3, 5_000, true),
        ];
        for (i, (groups, io, chunk, least)) in cases.into_iter().enumerate() {
            let mut c = config(shape.schema(), 3, groups, io);
            if least {
                c.sketch_bytes = 2 * shape.schema().max_sketch_bytes();
            }
            let (out, stats) = run_grown(c, bytes.clone(), i as u64 + 1, chunk);
            let case = format!("{shape:?}, {groups} groups, chunk {chunk}, least arena {least}");
            let (got, passed) = approx_output(shape, &out);
            assert_same(&got, &expect, &case);
            assert_eq!(passed, expect_passed, "{case}");
            assert_eq!(groups < held || least, stats.reads > 0, "{case}: spilled?");
        }
    }
}

#[test]
fn a_spilled_rank_reads_its_runs_once_and_outputs_whole_rows() {
    // SUM, COUNT(*), AVG and a sketch, ranked by the count: the groups a spilled rank keeps
    // carry their rows and sketches, so it reads its runs no more than an unranked query does.
    let shape = Approx::A3;
    let mut rng = Rng(31);
    let snaps = (0..3).map(|_| sketch_snapshot(&mut rng, shape, 60, 30));
    let (bytes, _) = stream_of(&shape.schema(), snaps.collect());
    let output = |groups, fetch: Option<u64>| {
        let mut c = config(shape.schema(), 1, groups, 7);
        c.limit = Limit {
            skip: 0,
            fetch,
            cut: fetch.map_or(Cut::None, |_| Cut::Rank(1)),
            ties: Vec::new(),
            having: None,
        };
        let (out, stats) = run(c, vec![bytes.clone()], 2, 5_000, NEVER).unwrap();
        (approx_output(shape, &out).0, stats)
    };
    let (_, unranked) = output(10, None);
    assert!(unranked.reads > 0, "spilled");
    for fetch in [1, 10, 25] {
        let (resident, stats) = output(1_000, Some(fetch));
        assert_eq!(
            (resident.len(), stats.reads),
            (fetch as usize, 0),
            "resident"
        );
        // Spilled, it outputs the top of each partition: among them, the resident top, whole.
        let (spilled, ranked) = output(10, Some(fetch));
        let kept = resident.iter().all(|(k, v)| spilled.get(k) == Some(v));
        assert!(kept, "{fetch} kept");
        assert!(
            spilled.len() as u64 <= fetch * ranked.rebuilt,
            "{fetch} kept"
        );
        assert_eq!(ranked.reads, unranked.reads, "{fetch} kept: runs read once");
    }
}

#[test]
fn a_cut_to_any_keeps_whole_rows_and_sketches_resident_or_spilled() {
    // SUM, COUNT(*), AVG and a sketch: the groups a cut to any keeps are as the uncut output has
    // them, and spilled, it reads fewer runs.
    let shape = Approx::A3;
    let mut rng = Rng(32);
    let snaps = (0..3).map(|_| sketch_snapshot(&mut rng, shape, 60, 30));
    let (bytes, _) = stream_of(&shape.schema(), snaps.collect());
    let output = |groups, cut, fetch| {
        let mut c = config(shape.schema(), 1, groups, 7);
        c.limit = Limit {
            fetch: Some(fetch),
            cut,
            ..Limit::default()
        };
        let (out, stats) = run(c, vec![bytes.clone()], 2, 5_000, NEVER).unwrap();
        (approx_output(shape, &out).0, stats)
    };
    for groups in [1_000, 10] {
        let (all, uncut) = output(groups, Cut::None, 5);
        assert_eq!(groups == 10, uncut.reads > 0, "spilled?");
        let (kept, stats) = output(groups, Cut::Any, 5);
        assert_eq!(kept.len(), 5, "{groups}");
        assert!(kept.iter().all(|(k, v)| all.get(k) == Some(v)), "{groups}");
        assert!(stats.reads <= uncut.reads, "{groups}");
        if uncut.reads > 0 {
            assert!(stats.reads < uncut.reads, "{stats:?} against {uncut:?}");
        }
    }
}

#[test]
fn a_rank_cannot_name_an_approx_distinct() {
    let mut c = config(Approx::A3.schema(), 1, 10, 0);
    let rank = |rank| Limit {
        skip: 0,
        fetch: Some(10),
        cut: Cut::Rank(rank),
        ties: Vec::new(),
        having: None,
    };
    c.limit = rank(1);
    assert!(Reducer::bytes_for(&c).is_ok());
    c.limit = rank(3);
    let invalid = Err(ConfigError::Invalid(Invalid::Cut));
    assert_eq!(Reducer::bytes_for(&c).map(drop), invalid);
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
fn a_reducer_opens_below_bytes_for_and_a_full_one_holds_all_of_it() {
    let schemas = [Keys::Numeric.schema(), Keys::Strings.schema()];
    let pairs = [Pairs::Ungrouped, Pairs::Numeric, Pairs::Strings].map(Pairs::schema);
    let approx = [Approx::A2, Approx::A3, Approx::A4, Approx::Pairs].map(Approx::schema);
    for schema in schemas.into_iter().chain(pairs).chain(approx) {
        // A rank names a count, where there is one.
        let count = schema.output().aggs().iter().position(|&g| g == Agg::Count);
        let cases = [(0, 1, 1, None), (3, 100, 64, None), (8, 5_000, 7, Some(50))];
        for (inputs, groups, io, fetch) in cases {
            let mut c = config(schema.clone(), inputs, groups, io);
            c.limit = Limit {
                skip: 9,
                fetch,
                cut: count
                    .filter(|_| schema.grouped())
                    .map_or(Cut::None, Cut::Rank),
                ties: Vec::new(),
                having: None,
            };
            let opened = |c: Config| {
                let before = live_bytes();
                let r = Reducer::new(c).unwrap();
                let opened = live_bytes() - before;
                drop(r);
                opened
            };
            // Opened at full size, a reducer holds all of its floor but what it allocates to spill
            // and its columns' room to widen: its floor holds them at their widest.
            // `bytes_for` adds the old column a widening holds beside its new one, when a column
            // may widen. One that grows opens with less.
            let full = Config {
                start_groups: groups,
                ..c.clone()
            };
            let (widest, narrowest) = (
                schema.state_bytes(Widths::Widest) as isize,
                schema.state_bytes(Widths::Narrowest) as isize,
            );
            let floor = Reducer::floor_bytes(&full).unwrap() as isize;
            let room = groups as isize * (widest - narrowest);
            let spill = Reducer::spill_bytes(&full).unwrap() as isize;
            assert_eq!(opened(full.clone()) + room, floor - spill);
            let most = Reducer::bytes_for(&full).unwrap() as isize;
            match room {
                0 => assert_eq!(most, floor),
                _ => assert!(most > floor, "{most} of {floor}"),
            }
            let small = opened(c);
            assert!(small < most - spill || groups == 1, "{small} of {most}");
        }
    }
}

#[test]
fn growing_holds_one_old_buffer_beside_a_full_size_that_bytes_for_counts() {
    let mut rng = Rng(5);
    let (bytes, _) = input(&mut rng, Keys::Numeric, 4, 150, 120);
    let c = config(grouped_schema(), 1, 50, 16);
    let full = Config {
        start_groups: 50,
        ..c.clone()
    };
    let (most, full_most) = (Reducer::bytes_for(&c), Reducer::bytes_for(&full));
    let (most, full_most) = (most.unwrap() as isize, full_most.unwrap() as isize);
    let (_, grown) = run(c, vec![bytes.clone()], 1, 1_000, NEVER).unwrap();
    let (_, opened_full) = run(full, vec![bytes], 1, 1_000, NEVER).unwrap();
    assert!(grown.writes > 0, "expected a spill: {grown:?}");
    // Opened at full size, a reducer that spilled holds as it rebuilds its table, at the widths
    // its columns reached, the spill block and the read buffer: within `bytes_for`, which also
    // counts the old column a widening holds beside its new one. Grown, it holds old buffers beside new ones on the way, within what its
    // `bytes_for` adds for that ([`a_growth_keeps_its_extra_bytes_and_frees_its_temporary_ones_when_its_step_returns`]).
    assert!(
        opened_full.peak <= full_most,
        "{opened_full:?}, {full_most}"
    );
    assert!(grown.peak <= most, "{grown:?}, {most}");
}

#[test]
fn growing_one_word_rows_frees_the_old_index_before_the_new_one() {
    // Opened at groups that do not fill its index, a table with a row of one word has no larger
    // buffer. Held beside its new one it would pass what the growth was granted, which counts
    // rows, keys, hashes and the order as old buffers, and not the index.
    let count = AggSpec {
        kind: 0,
        column: u32::MAX,
        agg: Agg::Count,
    };
    let schema = Schema::new(1, 0, 0, vec![count]).unwrap();
    let packing = schema.packing();
    let (mut stream, mut frame) = (Vec::new(), vec![0; 2 * MAX_FRAME]);
    let mut key = vec![0; schema.max_key_bytes()];
    for first in (0..400).step_by(100) {
        let (mut key_offsets, mut keys) = (vec![0], Vec::new());
        let mut hashes = Vec::new();
        for v in first..first + 100 {
            let n = schema::put_key(&schema, &[schema::Part::Int(v)], &mut key).unwrap();
            let at = keys.len();
            keys.resize(at + packing.stored_len(&CANONICAL, &key[..n]), 0);
            packing.store(&CANONICAL, &key[..n], &mut keys[at..]);
            key_offsets.push(keys.len() as u32);
            hashes.push(canonical_hash(&schema, &key[..n]));
        }
        let batch = Batch {
            key_offsets: &key_offsets,
            keys: &keys,
            hashes: &hashes,
            rows: &[1; 100],
            sketches: &[],
        };
        let n = frame::encode(&mut frame, &schema, frame::Label::NONE, 0, batch);
        stream.extend_from_slice(&frame[..n]);
    }
    let n = encode_frame(FRAME_END, 0, &[], &mut frame).unwrap();
    stream.extend_from_slice(&frame[..n]);
    let c = Config {
        start_groups: 65,
        ..config(schema, 1, 129, 16)
    };
    grow_alone(c, stream, 1);
}

#[test]
fn growths_go_ahead_as_the_pool_grants_and_a_refusal_spills_instead() {
    let mut rng = Rng(11);
    let streams: Vec<_> = (0..3)
        .map(|_| input(&mut rng, Keys::Numeric, 4, 150, 120))
        .collect();
    let payloads: Vec<PartialSnapshot> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
    let (expect, expect_passed) = oracle(&grouped_aggs(), &payloads);
    let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
    let c = config(grouped_schema(), 3, 100_000, 16);
    // `run_granting` checks every step against the floor and what was granted.
    let run = |pool: isize| {
        let (out, stats) = run_granting(c.clone(), bytes.clone(), 3, 1_000, pool);
        let (got, passed, _) = read_output(&grouped_schema(), &out);
        assert_same(&got, &expect, &format!("a pool of {pool}"));
        assert_eq!(passed, expect_passed, "a pool of {pool}");
        stats
    };
    let all = run(isize::MAX);
    let (some, none) = (run(all.granted / 2), run(0));
    assert!(all.grows > 0 && all.refused == 0, "{all:?}");
    assert!(some.grows > 0 && some.refused > 0, "{some:?}");
    assert!(none.grows == 0 && none.refused > 0, "{none:?}");
    // Where a growth was refused, the reducer spilled instead.
    assert_eq!(all.writes, 0, "{all:?}");
    assert!(
        some.writes > 0 && none.writes >= some.writes,
        "{some:?} {none:?}"
    );
}

/// The groups resident when the streams end spill too, once a spill made partitions: every
/// partition is then rebuilt from its segments alone. A reducer opened at full size asks for no
/// growth, and a pool of none changes nothing.
#[test]
fn the_last_resident_groups_spill_once_more_and_every_partition_is_rebuilt() {
    // Nearly every key is new, so a table of 100 groups spills a few times and holds some
    // groups when the streams end.
    let mut rng = Rng(9);
    let streams: Vec<_> = (0..2)
        .map(|_| input(&mut rng, Keys::Numeric, 3, 150, 1_000_000))
        .collect();
    let payloads: Vec<PartialSnapshot> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
    let (expect, expect_passed) = oracle(&grouped_aggs(), &payloads);
    let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
    let mut c = config(grouped_schema(), 2, 100, 64);
    c.start_groups = c.groups;
    let run = |pool: isize| {
        let (out, stats) = run_granting(c.clone(), bytes.clone(), 4, 100_000, pool);
        let (got, passed, _) = read_output(&grouped_schema(), &out);
        assert_same(&got, &expect, &format!("a pool of {pool}"));
        assert_eq!(passed, expect_passed, "a pool of {pool}");
        stats
    };
    let (all, none) = (run(isize::MAX), run(0));
    assert_eq!(all, none);
    assert!(all.grows == 0 && all.refused == 0, "{all:?}");
    assert_eq!(all.spills, all.at_size + 1, "{all:?}");
    assert!(
        all.split == 0 && all.spilled_groups >= expect.len() as u64,
        "{all:?}"
    );
    assert!(all.rebuilt >= 16 && all.segments >= all.rebuilt, "{all:?}");
}

#[test]
fn a_growth_keeps_its_extra_bytes_and_frees_its_temporary_ones_when_its_step_returns() {
    let mut rng = Rng(5);
    let (bytes, _) = input(&mut rng, Keys::Numeric, 4, 150, 120);
    let c = config(grouped_schema(), 1, 500, 16);
    let held_old = grow_alone(c, bytes, 6);
    assert!(held_old > 0, "no growth held an old buffer");
}

/// Feed `bytes` to a reducer of `c`, whose table grows `most` times before it does anything
/// else. After each growth it holds no more than its floor and what it was granted to keep, and
/// within the growth's step no more past that than its temporary bytes. How many held an old
/// buffer.
fn grow_alone(c: Config, bytes: Vec<u8>, most: usize) -> usize {
    // Its floor but the spill block and the read buffer, which nothing here allocates: what it opened
    // with, and its columns' room to widen in its opening table.
    let floor = (Reducer::floor_bytes(&c).unwrap() - 2 * c.io_bytes) as isize;
    let before = live_bytes();
    let mut r = Reducer::new(c).unwrap();
    let mut held = live_bytes() - before;
    let mut host = Host {
        fed: vec![0],
        ended: vec![false],
        inputs: vec![bytes],
        rng: Rng(1),
        max_chunk: 1_000,
        cut: false,
        carries: 0,
    };
    let (mut event, mut granted, mut extras) = (Event::Poll, None, 0);
    let (mut growths, mut held_old) = (0, 0);
    loop {
        let before = live_bytes();
        reset_peak();
        let action = step(&mut r, event);
        let (kept, peak) = (live_bytes() - before, peak_bytes() - before);
        let (extra, temporary) = granted.take().unwrap_or((0, 0));
        extras += extra;
        assert!(
            held + kept <= floor + extras,
            "kept {kept} bytes of {extra} granted, beside {held} of a floor of {floor} and {extras}"
        );
        assert!(
            held + peak <= floor + extras + temporary,
            "held {peak} bytes of {extra} + {temporary} granted, beside {held}"
        );
        // Alone, as the floor's room for wider columns would hide it.
        assert!(
            peak - kept.max(0) <= temporary,
            "held {} bytes past what it kept, of {temporary} granted",
            peak - kept
        );
        // The old buffer is held beside the new one only within the step.
        held_old += usize::from(temporary > 0 && peak > kept);
        held += kept;
        event = match action {
            _ if growths == most => break,
            Action::NeedInput => host.feed(&mut r).expect("input for the reducer"),
            Action::Grow {
                op,
                extra_bytes,
                temporary_bytes,
            } => {
                granted = Some((extra_bytes as isize, temporary_bytes as isize));
                growths += 1;
                Event::Done(op)
            }
            other => panic!("the table grows before anything else: {other:?}"),
        };
    }
    held_old
}

#[test]
fn a_refused_growth_fails_the_reducer_out_of_memory() {
    let mut rng = Rng(5);
    let (bytes, _) = input(&mut rng, Keys::Numeric, 4, 150, 120);
    let mut r = Reducer::new(config(grouped_schema(), 1, 50, 16)).unwrap();
    let mut host = Host {
        fed: vec![0],
        ended: vec![false],
        inputs: vec![bytes],
        rng: Rng(1),
        max_chunk: 1_000,
        cut: false,
        carries: 0,
    };
    let mut event = Event::Poll;
    let error = loop {
        // The reducer may take nothing more than it opened with.
        LIMIT.with(|limit| limit.set(live_bytes()));
        let action = step(&mut r, event);
        LIMIT.with(|limit| limit.set(isize::MAX));
        match action {
            Action::NeedInput => event = host.feed(&mut r).expect("input for the reducer"),
            // Granted: the allocation the growth makes is what fails.
            Action::Grow { op, .. } => event = Event::Done(op),
            Action::Failed(error) => break error,
            other => panic!("the table grows before anything else: {other:?}"),
        }
    };
    assert_eq!(error, Error::OutOfMemory);
    assert!(matches!(
        step(&mut r, Event::Poll),
        Action::Failed(Error::OutOfMemory)
    ));
}

#[test]
fn a_refused_carry_fails_the_reducer_out_of_memory() {
    let mut rng = Rng(5);
    let (bytes, _) = input(&mut rng, Keys::Numeric, 4, 150, 120);
    let mut r = Reducer::new(config(grouped_schema(), 1, 50, 16)).unwrap();
    assert!(matches!(step(&mut r, Event::Poll), Action::NeedInput));
    // A buffer that ends just past the first frame's header.
    let cut = HEADER_BYTES + 1;
    input_lend(&mut r, 0, bytes[..cut].into(), cut, frame::Origin::Outside).unwrap();
    assert!(matches!(step(&mut r, Event::Poll), Action::NeedInput));
    LIMIT.with(|limit| limit.set(live_bytes()));
    let reclaimed = input_reclaim(&mut r, 0);
    LIMIT.with(|limit| limit.set(isize::MAX));
    assert!(reclaimed.is_some(), "the host gets its buffer back");
    assert!(matches!(
        step(&mut r, Event::Poll),
        Action::Failed(Error::OutOfMemory)
    ));
}

#[test]
fn a_start_outside_one_to_groups_is_invalid() {
    let c = config(grouped_schema(), 1, 10, 0);
    for start in [0, 11] {
        let c = Config {
            start_groups: start,
            ..c.clone()
        };
        let invalid = Err(ConfigError::Invalid(Invalid::StartGroups));
        assert_eq!(Reducer::bytes_for(&c).map(drop), invalid);
    }
}

#[test]
fn a_config_below_the_longest_key_or_block_is_invalid() {
    let schema = Keys::Strings.schema();
    let fits = config(schema.clone(), 1, 4, 0);
    assert!(Reducer::bytes_for(&fits).is_ok());
    let cases = [
        (
            Config {
                key_bytes: fits.key_bytes.min(schema.max_key_bytes()) - 1,
                ..fits.clone()
            },
            Invalid::KeyBytes,
        ),
        (
            Config {
                io_bytes: fits.io_bytes - 1,
                ..fits.clone()
            },
            Invalid::IoBytes,
        ),
    ];
    let sketched = config(Approx::A4.schema(), 1, 4, 0);
    let below = Config {
        sketch_bytes: 2 * sketched.schema.max_sketch_bytes() - 1,
        ..sketched
    };
    for (c, why) in cases.into_iter().chain([(below, Invalid::SketchBytes)]) {
        assert_eq!(Reducer::bytes_for(&c), Err(ConfigError::Invalid(why)));
        let before = allocs();
        assert!(matches!(Reducer::new(c), Err(ConfigError::Invalid(_))));
        assert_eq!(allocs(), before);
    }
}

#[test]
fn an_oversized_config_fails_before_allocating() {
    let oversized = [
        config(grouped_schema(), 1, 1, usize::MAX / 2),
        config(grouped_schema(), usize::MAX / 4, 1, 1),
        // Each part fits; together, the table of the most groups, the spill block and the read
        // buffer pass `isize::MAX`.
        config(
            grouped_schema(),
            1,
            u32::MAX as usize - 1,
            usize::MAX / 4 - (1 << 30),
        ),
    ];
    for c in oversized {
        assert_eq!(Reducer::bytes_for(&c), Err(ConfigError::TooLarge));
        let before = allocs();
        assert!(matches!(Reducer::new(c), Err(ConfigError::TooLarge)));
        assert_eq!(allocs(), before);
    }
}

#[test]
fn a_combiner_allocates_its_bytes_once_and_never_after() {
    use wcol_aggregate::agg::Input;
    use wcol_aggregate::schema::{Part, APPROX_DISTINCT};
    let aggs = vec![
        AggSpec {
            kind: 0,
            column: 1,
            agg: Agg::Count,
        },
        AggSpec {
            kind: APPROX_DISTINCT,
            column: 1,
            agg: Agg::Sketch,
        },
    ];
    let s = Schema::new(2, 0, 0b10, aggs).unwrap();
    // 3000 rows over 500 groups with string keys, and a value each to sketch.
    let (mut offsets, mut keys, mut values) = (vec![0u32], Vec::new(), Vec::new());
    let mut hashes = Vec::new();
    let mut key = vec![0; s.max_key_bytes()];
    let mut rng = Rng(9);
    for _ in 0..3000 {
        let k = rng.below(500);
        let text = vec![b'k'; k % 40];
        let len =
            schema::put_key(&s, &[Part::Int(k as i64), Part::Bytes(&text)], &mut key).unwrap();
        keys.extend_from_slice(&key[..len]);
        offsets.push(keys.len() as u32);
        hashes.push(canonical_hash(&s, &key[..len]));
        values.push(rng.next() as i64);
    }
    let present = vec![1; values.len()];
    let config = CombinerConfig {
        key_bytes: 2 * s.max_key_bytes(),
        sketch_bytes: s.max_sketch_bytes() + 4096,
        schema: s,
        groups: 64,
        partitions: 4,
        route: Route::Key,
        frame_bytes: MAX_FRAME,
        mode: CombineMode::LocalAggregate,
    };
    let expect = Combiner::bytes_for(&config).unwrap();
    let before = live_bytes();
    let mut c = Combiner::new(config).unwrap();
    assert_eq!(live_bytes() - before, expect as isize);
    // The scan's ids and the host's frame slot.
    let (mut ids, mut slot, each) = (vec![0; 3000], vec![0; MAX_FRAME], each_row(3000));
    let (before, mut frames, mut at) = (allocs(), 0, 0);
    let mut send = |c: &mut Combiner| {
        c.flush();
        while c.next_frame_into(&mut slot, None).unwrap().is_some() {
            frames += 1;
        }
    };
    c.pass(3000);
    while at < 3000 {
        let mut local = locally(&mut c);
        let groups = local
            .group_ids(&offsets[at..], &keys, &hashes[at..], &mut ids)
            .unwrap();
        let n = groups.count();
        let sketched = Input::Int {
            values: IntRows::I64(&values[at..at + n]),
            present: &present[at..at + n],
        };
        at += groups
            .update(key_rows(&each, n), &[(Input::Rows, 0), (sketched, 0)])
            .unwrap();
        // Short of the end, the table or its sketches are full.
        if at < 3000 {
            send(&mut c);
        }
    }
    send(&mut c);
    assert_eq!(allocs(), before, "the combiner allocated");
    assert!(frames > 8, "{frames} frames");
}

/// Adaptive weighs a whole window of rows before it gives up combining: keys that never repeat
/// keep it local until a flush brings the rows it has weighed to the window, and that flush
/// switches it. The unit tests build with a window of 32 rows; this sees the one a build ships.
#[test]
fn adaptive_forwards_once_the_window_it_ships_with_saved_nothing() {
    use wcol_aggregate::agg::Input;
    use wcol_aggregate::schema::Part;
    const WINDOW: usize = 1 << 18;
    const BATCH: usize = 1 << 12;
    let count = AggSpec {
        kind: 0,
        column: 1,
        agg: Agg::Count,
    };
    let sum = AggSpec {
        kind: 2,
        agg: Agg::SumInt,
        ..count
    };
    let s = Schema::new(2, 0, 0b10, vec![count, sum]).unwrap();
    let mut c = Combiner::new(CombinerConfig {
        key_bytes: 2 * s.max_key_bytes(),
        sketch_bytes: s.max_sketch_bytes(),
        schema: s.clone(),
        groups: BATCH,
        partitions: 4,
        route: Route::Key,
        frame_bytes: MAX_FRAME,
        mode: CombineMode::Adaptive,
    })
    .unwrap();
    let (ones, present, each) = (vec![1i32; BATCH], vec![1u8; BATCH], each_row(BATCH));
    let (mut ids, mut slot) = (vec![0; BATCH], vec![0; MAX_FRAME]);
    let mut key = vec![0; s.max_key_bytes()];
    let mut send = |c: &mut Combiner| {
        c.flush();
        while c.next_frame_into(&mut slot, None).unwrap().is_some() {}
    };
    for first in (0..WINDOW).step_by(BATCH) {
        assert!(!c.forwarding(), "after {first} rows: {:?}", c.stats());
        // A batch of keys no row before it had.
        let (mut offsets, mut keys, mut hashes) = (vec![0u32], Vec::new(), Vec::new());
        for k in first..first + BATCH {
            let len = schema::put_key(&s, &[Part::Int(k as i64), Part::Bytes(b"k")], &mut key);
            let len = len.unwrap();
            keys.extend_from_slice(&key[..len]);
            offsets.push(keys.len() as u32);
            hashes.push(canonical_hash(&s, &key[..len]));
        }
        c.pass(BATCH as u64);
        let mut at = 0;
        while at < BATCH {
            let mut local = locally(&mut c);
            let groups = local
                .group_ids(&offsets[at..], &keys, &hashes[at..], &mut ids)
                .unwrap();
            let n = groups.count();
            let summed = Input::Int {
                values: IntRows::I32(&ones[..n]),
                present: &present[..n],
            };
            at += groups
                .update(key_rows(&each, n), &[(Input::Rows, 0), (summed, 0)])
                .unwrap();
            // Short of the batch's end, the table is full.
            if at < BATCH {
                send(&mut c);
            }
        }
        send(&mut c);
    }
    assert!(c.forwarding(), "{:?}", c.stats());
}

// --- Partitions: one hash for every key, and pairs split by their own hash -------------------

/// A key's hash from its canonical bytes and their schema.
type Hash = fn(&Schema, &[u8]) -> u64;

/// Every key's hash, as a pathological producer might give them.
const ONE_HASH: Hash = |_, _| 0x5eed_5eed_5eed_5eed;

/// What each key carries, named: the producers' hash, and [`ONE_HASH`].
const HASHES: [(&str, Hash); 2] = [("hashed", canonical_hash), ("one hash", ONE_HASH)];

/// A group's number and a value, `None` being NULL.
type Pair = (usize, Option<usize>);

#[test]
fn keys_of_one_hash_split_on_their_second_hash_and_match_the_oracle() {
    // Every key carries one hash: the table probes one chain, and the first eight levels of a
    // partition's digits, which come from the carried hash, part nothing until each key's second
    // hash does. String keys include ones of 3,000 bytes.
    for (seed, keys) in [Keys::Numeric, Keys::Strings].into_iter().enumerate() {
        let mut rng = Rng(70 + seed as u64);
        let snaps = (0..3).map(|_| snapshot(&mut rng, keys, 150, 400)).collect();
        let (bytes, payloads) = stream_hashed(&keys.schema(), snaps, ONE_HASH);
        let (expect, expect_passed) = oracle(&grouped_aggs(), &payloads);
        for (groups, io) in [(8, 1), (40, 64)] {
            let c = config(keys.schema(), 1, groups, io);
            let (out, stats) = run(c, vec![bytes.clone()], seed as u64 + 1, 5_000, NEVER).unwrap();
            let (got, passed, _) = read_output(&keys.schema(), &out);
            let case = format!("{keys:?}, {groups} groups: {stats:?}");
            assert_same(&got, &expect, &case);
            assert_eq!(passed, expect_passed, "{case}");
            assert!(stats.split >= 8, "{case}");
        }
    }
}

/// A distinct count: exact, alone or beside Q9's others, or exact beside an
/// approx_count_distinct.
#[derive(Clone, Copy, Debug)]
enum Distinct {
    Exact(Pairs),
    Alone(Pairs),
    WithSketch,
}

impl Distinct {
    fn schema(self) -> Schema {
        match self {
            Distinct::Exact(pairs) => pairs.schema(),
            Distinct::Alone(pairs) => pairs.schema_of(ALONE),
            Distinct::WithSketch => Approx::Pairs.schema(),
        }
    }

    /// A node's partial holding each of `pairs`, a group's number and a value, once, one row
    /// each, a `None` value NULL. A group's key depends on its number alone.
    fn partial(self, pairs: &[Pair]) -> PartialSnapshot {
        let mut seen = BTreeMap::new();
        for &(a, value) in pairs {
            let mut rng = Rng(a as u64 * 7_919 + value.map_or(0, |v| v as u64 + 1));
            let counted = u64::from(value.is_some());
            let (key, stats) = match self {
                Distinct::Exact(pairs) => (
                    pairs.key(&mut Rng(a as u64 + 1), a, value),
                    vec![
                        int_stat(counted, 1),
                        int_stat(1, 1),
                        int_stat(1, a as i64),
                        float_stat(1, value.map_or(0.5, |v| v as f64)),
                    ],
                ),
                Distinct::Alone(pairs) => (
                    pairs.key(&mut Rng(a as u64 + 1), a, value),
                    vec![int_stat(counted, 1)],
                ),
                Distinct::WithSketch => (
                    vec![
                        PartialKeyPart::Int(a as i128),
                        value.map_or(PartialKeyPart::Null, |v| PartialKeyPart::Int(v as i128)),
                    ],
                    vec![int_stat(counted, 1), sketch_stat(&mut rng, a)],
                ),
            };
            seen.entry(key.clone())
                .or_insert(PartialGroup { key, stats });
        }
        let (aggs, (key_len, key_float_mask, key_string_mask)) = match self {
            Distinct::Exact(pairs) => (DISTINCT_KINDS.to_vec(), pairs.wire()),
            Distinct::Alone(pairs) => (DISTINCT_KINDS[..ALONE].to_vec(), pairs.wire()),
            Distinct::WithSketch => (Approx::Pairs.kinds(), (2, 0, 0)),
        };
        PartialSnapshot {
            grouped: true,
            order_groups_by_count: false,
            limit: u32::MAX,
            offset: 0,
            passed_rows: pairs.len() as u64,
            aggs: aggs
                .into_iter()
                .map(|(kind, column, _)| PartialAggSpec { kind, column })
                .collect(),
            groups: seen.into_values().collect(),
            key_len: key_len as u8,
            key_float_mask,
            key_string_mask,
        }
    }

    /// What the reducer outputs for these partials, folded, and their passed rows.
    fn expect(self, payloads: &[PartialSnapshot]) -> (Summary, u64) {
        match self {
            Distinct::Exact(_) | Distinct::Alone(_) => {
                let (summary, passed, _) = distinct_oracle(payloads);
                (summary, passed)
            }
            Distinct::WithSketch => {
                let (summary, passed, _) = approx_oracle(Approx::Pairs, payloads);
                (summary, passed)
            }
        }
    }

    /// The keys of the groups pairs fold into, which a rank's ties are cut by.
    fn groups(self) -> Option<Keys> {
        match self {
            Distinct::Exact(pairs) | Distinct::Alone(pairs) => pairs.groups(),
            Distinct::WithSketch => None,
        }
    }

    fn output(self, out: &[u8]) -> (Summary, u64) {
        match self {
            Distinct::Exact(_) | Distinct::Alone(_) => {
                let (summary, passed, _) = read_output(&self.schema(), out);
                (summary, passed)
            }
            Distinct::WithSketch => approx_output(Approx::Pairs, out),
        }
    }
}

/// The pairs of group `a`, values `values`, every seventh `None` (NULL).
fn pairs_of(a: usize, values: Range<usize>) -> Vec<Pair> {
    values.map(|v| (a, (v % 7 != 6).then_some(v))).collect()
}

/// Pair-hash partitions part one group's values: every group's pairs, wherever they arrive and
/// however small the table, fold into exactly one output group. Group 0 has 400 values, groups 1
/// and 2 150 each, 40 medium groups 5 to 9 each, whose pairs split into partitions mostly empty,
/// and 300 light groups 2 each. They arrive as group 0 alone, then the rest, so
/// that a partition's first segments hold group 0 alone and later ones other groups too; the
/// rest, then group 0 alone; and spread over three streams. Tables of a few pairs split
/// partitions by group, then the heavy groups' by pair, recursively; one hash for every pair
/// makes the pair-hash split's first eight levels part nothing.
#[test]
fn every_group_of_pairs_is_output_once_however_its_pairs_split() {
    let heavy = pairs_of(0, 0..400);
    let medium = (320..360).flat_map(|a| pairs_of(a, 0..5 + a % 5));
    let mixed: Vec<_> = [pairs_of(1, 0..150), pairs_of(2, 0..150)]
        .concat()
        .into_iter()
        .chain(medium)
        .collect();
    let light: Vec<_> = (10..310).flat_map(|a| pairs_of(a, 0..2)).collect();
    let rest = [mixed.clone(), light.clone()].concat();
    let third =
        |pairs: &[Pair], i: usize| -> Vec<_> { pairs.iter().copied().skip(i).step_by(3).collect() };
    let orders: [(&str, Vec<Vec<Vec<Pair>>>); 3] = [
        (
            "one group, then the rest",
            vec![vec![heavy.clone(), rest.clone()]],
        ),
        (
            "the rest, then one group",
            vec![vec![rest.clone(), heavy.clone()]],
        ),
        (
            "spread over three streams",
            (0..3)
                .map(|i| vec![third(&heavy, i), third(&mixed, i), third(&light, i)])
                .collect(),
        ),
    ];
    let shapes = [
        Distinct::Exact(Pairs::Numeric),
        Distinct::Exact(Pairs::Strings),
        Distinct::Alone(Pairs::Numeric),
        Distinct::WithSketch,
    ];
    // The heavy groups rank first; ranked, a reducer outputs the top of each partition.
    let top = Limit {
        skip: 0,
        fetch: Some(3),
        cut: Cut::Rank(0),
        ties: vec![0],
        having: None,
    };
    for shape in shapes {
        let schema = shape.schema();
        for (order, streams) in &orders {
            for (hashing, hash) in HASHES {
                let streams: Vec<_> = streams
                    .iter()
                    .map(|parts| {
                        let snaps = parts.iter().map(|pairs| shape.partial(pairs)).collect();
                        stream_hashed(&schema, snaps, hash)
                    })
                    .collect();
                let payloads: Vec<_> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
                let (expect, expect_passed) = shape.expect(&payloads);
                let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
                let at = |groups, io, blocks: usize| {
                    let mut c = config(schema.clone(), bytes.len(), groups, io);
                    c.block_memory = blocks * c.io_bytes;
                    c
                };
                // Arenas at their least, so keys and sketches grow past the config's size too.
                let least = |c: Config| Config {
                    key_bytes: c.schema.max_key_bytes(),
                    sketch_bytes: Config::min_sketch_bytes(&c.schema),
                    ..c
                };
                let (_, all) =
                    run(least(at(40, 7, 1 << 16)), bytes.clone(), 3, 2_000, NEVER).unwrap();
                assert_eq!(all.spills, 0, "{shape:?}, {order}, {hashing}: {all:?}");
                // Blocks kept in memory: none, a few, then twice the bytes of a table holding
                // every pair. The receiving table grows into half of what it and the blocks
                // share, too little for every pair, and spills; a rebuild's grows into what the
                // blocks leave, enough for a partition's pairs.
                let twice = Config {
                    block_memory: 2 * all.table.live as usize,
                    ..least(at(40, 7, 0))
                };
                let configs = [at(3, 1, 0), at(8, 64, 3), twice];
                // Except string pairs whose heaviest group comes last: their partition's first
                // segment holds few of its pairs, so a rebuild that weighs the partition by it
                // (`spill::projected`) splits rather than grow.
                let heavy_last_strings = matches!(shape, Distinct::Exact(Pairs::Strings))
                    && *order == "the rest, then one group";
                for (seed, planned) in configs.iter().enumerate() {
                    for limit in [Limit::default(), top.clone()] {
                        let groups = planned.groups;
                        let c = Config {
                            limit: limit.clone(),
                            ..planned.clone()
                        };
                        let (out, stats) =
                            run(c, bytes.clone(), seed as u64 + 1, 2_000, NEVER).unwrap();
                        let (got, passed) = shape.output(&out);
                        let case = format!(
                            "{shape:?}, {order}, {hashing}, {groups} pairs, {limit:?}: {stats:?}"
                        );
                        match (limit.cut, shape.groups()) {
                            (Cut::None, _) => assert_same(&got, &expect, &case),
                            (Cut::Any | Cut::Least, _) => {
                                unreachable!("pairs take no cut to any or the least")
                            }
                            (Cut::Rank(_), Some(keys)) => {
                                assert_top(keys, &got, &expect, &limit, &case)
                            }
                            // Groups 0, 1 and 2 hold the most values, and rank first.
                            (Cut::Rank(_), None) => {
                                let mut heavy: Vec<_> = expect.iter().collect();
                                heavy.sort_by_key(|(_, stats)| std::cmp::Reverse(stats[0].0));
                                let kept = heavy[..3].iter().all(|(k, v)| got.get(*k) == Some(*v));
                                let as_oracle = got.iter().all(|(k, v)| expect.get(k) == Some(v));
                                assert!(kept && as_oracle, "{case}");
                            }
                        }
                        assert_eq!(passed, expect_passed, "{case}");
                        // A rebuild grows its table into the blocks' budget rather than split:
                        // with none, it splits; with room for a partition, it does not.
                        match seed {
                            0 => assert!(stats.split > 0, "{case}"),
                            2 => {
                                assert!(stats.spills > 0, "{case}");
                                assert!(heavy_last_strings || stats.split == 0, "{case}");
                            }
                            _ => {}
                        }
                    }
                }
            }
        }
    }
}

/// A heavy group's pairs are spilled once more than they would be alone, whatever is beside them:
/// a rebuild's first split parts the heaviest group's by their own hash, rather than write them
/// again at every split until no other group is left with them.
#[test]
fn a_heavy_groups_pairs_are_not_spilled_again_with_the_groups_beside_it() {
    let shape = Distinct::Exact(Pairs::Numeric);
    let heavy = pairs_of(0, 0..8_000);
    let light: Vec<_> = (1..20_001).map(|a| (a, Some(1))).collect();
    // Frames that each hold a part of every group there is, as scans send them.
    let spilled = |pairs: &[&[Pair]]| {
        let part = |i| -> Vec<_> {
            let some =
                |pairs: &&[Pair]| pairs[i..].iter().copied().step_by(100).collect::<Vec<_>>();
            pairs.iter().flat_map(some).collect()
        };
        let partials = (0..100).map(|i| shape.partial(&part(i))).collect();
        let (bytes, payloads) = stream_hashed(&shape.schema(), partials, canonical_hash);
        let c = config(shape.schema(), 1, 64, 64);
        let (out, stats) = run(c, vec![bytes], 1, 2_000, NEVER).unwrap();
        let (got, _) = shape.output(&out);
        assert_same(&got, &shape.expect(&payloads).0, &format!("{stats:?}"));
        stats.spilled_groups
    };
    let (alone, beside) = (spilled(&[&heavy]), spilled(&[&light]));
    let together = spilled(&[&heavy, &light]);
    assert!(
        together <= alone + beside + heavy.len() as u64,
        "{together} spilled, {alone} and {beside} apart"
    );
}

/// Thousands of spills through a table of two groups, the host granting a few blocks and
/// refusing the rest: what the reducer knows of its spills is a descriptor a partition, so every
/// step holds within its floor and what was granted however many it spills ([`host_run`]'s
/// check). Partitions split level after level: plain groups, and one group's distinct values
/// among light groups, every key carrying one hash, so that the heavy group's pairs split by
/// their own hash past the levels that hash parts nothing.
#[test]
fn thousands_of_spills_hold_within_the_floor_and_what_was_granted() {
    let mut rng = Rng(23);
    for frames in [3, 12] {
        let streams: Vec<_> = (0..2)
            .map(|_| input(&mut rng, Keys::Numeric, frames, 400, 1_000_000))
            .collect();
        let payloads: Vec<PartialSnapshot> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
        let (expect, expect_passed) = oracle(&grouped_aggs(), &payloads);
        let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
        let mut c = config(grouped_schema(), 2, 2, 1);
        c.block_memory = 4 * c.io_bytes;
        let pool = 3 * c.io_bytes as isize;
        let (out, stats) = run_granting(c, bytes, frames as u64, 100_000, pool);
        let (got, passed, _) = read_output(&grouped_schema(), &out);
        let case = format!("{frames} frames: {stats:?}");
        assert_same(&got, &expect, &case);
        assert_eq!(passed, expect_passed, "{case}");
        let at_least = 1_000 * frames as u64 / 3;
        assert!(stats.spills >= at_least && stats.split > 16, "{case}");
        assert!(stats.in_memory > 0 && stats.writes > 0, "{case}");
    }
    let shape = Distinct::Exact(Pairs::Numeric);
    let light = (1..400).flat_map(|a| pairs_of(a, 0..4));
    let pairs: Vec<_> = pairs_of(0, 0..3_000).into_iter().chain(light).collect();
    let (bytes, payloads) = stream_hashed(&shape.schema(), vec![shape.partial(&pairs)], ONE_HASH);
    let (expect, expect_passed) = shape.expect(&payloads);
    let mut c = config(shape.schema(), 1, 2, 1);
    c.block_memory = 4 * c.io_bytes;
    let pool = 3 * c.io_bytes as isize;
    let (out, stats) = run_granting(c, vec![bytes], 5, 100_000, pool);
    let (got, passed) = shape.output(&out);
    let case = format!("one heavy group: {stats:?}");
    assert_same(&got, &expect, &case);
    assert_eq!(passed, expect_passed, "{case}");
    assert!(stats.spills >= 1_000 && stats.split > 16, "{case}");
}

/// A rebuild whose partition outgrows the config's table grows the table into the blocks'
/// budget, what the blocks kept in memory leave of it, rather than split the partition; with no
/// budget, or a host that refuses the growth, it splits. Every step holds within `bytes_for`,
/// the floor and what was granted ([`host_run`]'s check), the table's growth past the config's
/// size included.
#[test]
fn a_rebuild_grows_its_table_into_the_blocks_budget_before_it_splits() {
    let mut rng = Rng(31);
    let streams: Vec<_> = (0..2)
        .map(|_| input(&mut rng, Keys::Numeric, 3, 400, 1_000_000))
        .collect();
    let payloads: Vec<PartialSnapshot> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
    let (expect, expect_passed) = oracle(&grouped_aggs(), &payloads);
    let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
    // Some 2,400 groups, about 150 a partition, in a table of 64.
    let at = |blocks: usize| {
        let mut c = config(grouped_schema(), 2, 64, 1);
        c.block_memory = blocks * c.io_bytes;
        c
    };
    let checked = |(out, stats): (Vec<u8>, Stats), case: &str| {
        let (got, passed, _) = read_output(&grouped_schema(), &out);
        let case = format!("{case}: {stats:?}");
        assert_same(&got, &expect, &case);
        assert_eq!(passed, expect_passed, "{case}");
        assert!(stats.spills > 0, "{case}");
        (stats, case)
    };
    let (none, case) = checked(
        run(at(0), bytes.clone(), 1, 5_000, NEVER).unwrap(),
        "no blocks",
    );
    assert!(none.split > 0, "{case}");
    // Room for a partition's groups in the rebuild's table, not for every group in the
    // receiving one, which grows into half of what it and the blocks share.
    let room = run(at(1536), bytes.clone(), 1, 5_000, NEVER).unwrap();
    let (room, case) = checked(room, "room for a partition");
    assert_eq!(room.split, 0, "{case}");
    // Every group spills, and some one of the sixteen partitions holds more than 64 of them:
    // rebuilt without a split, its table grew past the config's size.
    assert!(expect.len() > 16 * 64, "{case}");
    // The host grants nothing past the floor: the table neither grows nor keeps a block.
    let refused = run_granting(at(1 << 16), bytes, 1, 5_000, 0);
    let (refused, case) = checked(refused, "every growth refused");
    assert!(refused.split > 0 && refused.refused > 0, "{case}");
}

/// Before its first spill, a receiving table grows past the config's size into half of what it
/// and the blocks share, so groups that fit there never spill. Groups that do not fit spill once
/// from there, and that spill gives the blocks what the table held past the config's size: the
/// table spills at the config's size after it, and with room for those blocks, as here, nothing
/// reaches the host. So it goes for packed keys, for string keys and for sketches, whose arenas
/// start at their least and grow past the config's size too. Every step holds within
/// `bytes_for` and what was granted ([`host_run`]'s check).
#[test]
fn a_receiving_table_grows_into_the_blocks_budget_until_its_first_spill() {
    let mut rng = Rng(37);
    let keyed = |rng: &mut Rng, keys: Keys| {
        let streams = (0..2).map(|_| input(rng, keys, 3, 400, 1_000_000));
        let streams: Vec<_> = streams.collect();
        (keys.schema(), grouped_aggs().to_vec(), streams)
    };
    let sketched = |rng: &mut Rng| {
        let (shape, mut streams) = (Approx::A3, Vec::new());
        for _ in 0..2 {
            let snaps = (0..3).map(|_| sketch_snapshot(rng, shape, 400, 1_000_000));
            streams.push(stream_of(&shape.schema(), snaps.collect()));
        }
        (shape.schema(), shape.aggs(), streams)
    };
    // Some 2,400 groups in a table of 64.
    let inputs = [
        keyed(&mut rng, Keys::Numeric),
        keyed(&mut rng, Keys::Strings),
        sketched(&mut rng),
    ];
    for (schema, aggs, streams) in inputs {
        let payloads: Vec<PartialSnapshot> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
        let (expect, expect_passed) = oracle(&aggs, &payloads);
        let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
        let checked = |block_memory: usize| {
            let c = Config {
                key_bytes: schema.max_key_bytes(),
                sketch_bytes: Config::min_sketch_bytes(&schema),
                block_memory,
                ..config(schema.clone(), 2, 64, 1 << 10)
            };
            let (out, stats) = run(c, bytes.clone(), 1, 5_000, NEVER).unwrap();
            let (got, passed, _) = read_output(&schema, &out);
            let case = format!("{aggs:?}, {block_memory} bytes of blocks: {stats:?}");
            assert_same(&got, &expect, &case);
            assert_eq!(passed, expect_passed, "{case}");
            (stats, case)
        };
        let (none, case) = checked(0);
        assert!(none.spills > 0 && none.writes > 0, "{case}");
        let (all, case) = checked(1 << 30);
        assert_eq!(all.spills, 0, "{case}");
        // Half again the bytes of the table that holds every group: the blocks hold every spill
        // but the receiving table, which grows into half of what it and they share, does not
        // hold every group. Before its first spill it holds more than a quarter of that table's
        // bytes, where at the config's size it would hold 64 of the 2,400 groups.
        let (some, case) = checked(all.table.live as usize * 3 / 2);
        assert!(some.spills > 0 && some.spills < none.spills, "{case}");
        assert!(
            some.writes + some.reads == 0 && some.in_memory > 0,
            "{case}"
        );
        assert!(4 * some.table.live > all.table.live, "{case}, all: {all:?}");
    }
}

/// An ungrouped distinct count's pairs split by their own hash from the first spill: its one
/// group folds across all of them, ended by the last rebuilt, wherever the empty ones fall. A
/// few values in a table of three leave most of the sixteen empty.
#[test]
fn an_ungrouped_distinct_count_is_output_once_from_partitions_mostly_empty() {
    let shapes = [
        Distinct::Exact(Pairs::Ungrouped),
        Distinct::Alone(Pairs::Ungrouped),
    ];
    for (shape, values) in shapes
        .into_iter()
        .flat_map(|s| [4, 5, 7, 11, 20, 400].map(|v| (s, v)))
    {
        for (hashing, hash) in HASHES {
            let snaps = vec![shape.partial(&pairs_of(0, 0..values))];
            let (bytes, payloads) = stream_hashed(&shape.schema(), snaps, hash);
            let (expect, expect_passed) = shape.expect(&payloads);
            let c = config(shape.schema(), 1, 3, 1);
            let (out, stats) = run(c, vec![bytes], values as u64, 2_000, NEVER).unwrap();
            let (got, passed) = shape.output(&out);
            let case = format!("{shape:?}, {values} values, {hashing}: {stats:?}");
            assert_same(&got, &expect, &case);
            assert_eq!(passed, expect_passed, "{case}");
            assert!(stats.spills > 0, "{case}");
        }
    }
}

/// A segment's block holds more groups than a frame: at 256 KiB, as hosts read, a block of
/// narrow states holds several frames' rows. A rebuild decodes it a frame's rows at a time, and
/// the frames it then outputs start their keys afresh.
#[test]
fn blocks_of_more_groups_than_a_frame_are_rebuilt_in_slices() {
    let mut rng = Rng(77);
    let streams: Vec<_> = (0..2)
        .map(|_| input(&mut rng, Keys::Numeric, 6, 30_000, 60_000))
        .collect();
    let payloads: Vec<_> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
    let (expect, expect_passed) = oracle(&grouped_aggs(), &payloads);
    let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
    let rows = frame::max_rows(&grouped_schema(), MAX_PAYLOAD);
    let c = config(grouped_schema(), 2, 40_000, 256 << 10);
    let (out, stats) = run(c, bytes, 5, 50_000, NEVER).unwrap();
    let (got, passed, _) = read_output(&grouped_schema(), &out);
    assert_same(&got, &expect, &format!("{stats:?}"));
    assert_eq!(passed, expect_passed);
    let per_segment = (stats.spilled_groups / stats.segments.max(1)) as usize;
    assert!(
        per_segment > rows,
        "{per_segment} groups a segment, {rows} a frame"
    );
}

/// A group whose parts each fit a column's narrowest width, but whose sum does not: its count of
/// 200 in each of eight partials. Spills part it between runs, so a rebuild meets its parts in a
/// table at its full size, which cannot widen there. The spill that makes room leaves the column
/// wide, so the parts merge once they meet again, and the partition splits once at most.
#[test]
fn a_group_whose_parts_sum_past_their_width_is_rebuilt() {
    let mut rng = Rng(81);
    let heavy = Keys::Numeric.key(&mut Rng(5), 5);
    let snaps = (0..8)
        .map(|_| {
            let mut snap = snapshot(&mut rng, Keys::Numeric, 300, 3_000);
            let stats = KINDS
                .iter()
                .map(|&(_, _, agg)| match agg {
                    Agg::Count | Agg::SumInt | Agg::MinInt | Agg::MaxInt => int_stat(200, 7),
                    _ => float_stat(200, 7.0),
                })
                .collect();
            snap.groups.retain(|g| g.key != heavy);
            snap.groups.push(PartialGroup {
                key: heavy.clone(),
                stats,
            });
            snap
        })
        .collect();
    let (bytes, payloads) = stream_of(&grouped_schema(), snaps);
    let (expect, expect_passed) = oracle(&grouped_aggs(), &payloads);
    for groups in [8, 40] {
        let c = config(grouped_schema(), 1, groups, 64);
        let (out, stats) = run(c, vec![bytes.clone()], 3, 5_000, NEVER).unwrap();
        let (got, passed, _) = read_output(&grouped_schema(), &out);
        let case = format!("{groups} groups: {stats:?}");
        assert_same(&got, &expect, &case);
        assert_eq!(passed, expect_passed, "{case}");
        assert!(stats.widenings > 0 && stats.spills > 8, "{case}");
    }
}

/// Every growth refused alone, the rest granted: a reducer asks as it receives, spills, rebuilds
/// and folds pairs, for its table, a wider column and its blocks, and whichever the host
/// refuses, it outputs the oracle's groups. A count of 200 in each of the later partials fits a
/// byte until a rebuild adds two of them up, so a column widens there too.
#[test]
fn any_one_growth_refused_changes_no_group() {
    let whole = Limit::default();
    let any = Limit {
        fetch: Some(1 << 20),
        cut: Cut::Any,
        ..whole.clone()
    };
    let (alone, pairs) = (Some(Pairs::Ungrouped), Some(Pairs::Numeric));
    // What is grouped, and cut; the groups a table holds, and the spill blocks kept in memory.
    let cases = [
        (None, &whole, 40, 400),
        (None, &any, 40, 200),
        (None, &any, 8, 15),
        (alone, &whole, 8, 20),
        (pairs, &whole, 8, 200),
        (pairs, &whole, 4, 30),
        (pairs, &whole, 100_000, 0),
    ];
    for (i, (pairs, limit, groups, blocks)) in cases.into_iter().enumerate() {
        let mut rng = Rng(83 + i as u64);
        let schema = pairs.map_or(grouped_schema(), Pairs::schema);
        let snaps = (0..8).map(|partial| match pairs {
            None => heavy_snapshot(&mut rng, partial),
            Some(pairs) => {
                // Each partial shares half its values with the next.
                let values = 40 * partial..40 * partial + 80;
                let of_three: Vec<_> = (0..3).flat_map(|a| pairs_of(a, values.clone())).collect();
                let mut snap = Distinct::Exact(pairs).partial(&of_three);
                let later = snap.groups.iter_mut().filter(|_| partial >= 4);
                later.for_each(|pair| pair.stats[1] = int_stat(200, 1));
                snap
            }
        });
        let (stream, payloads) = stream_of(&schema, snaps.collect());
        let expect = match pairs {
            None => oracle(&grouped_aggs(), &payloads).0,
            Some(_) => distinct_oracle(&payloads).0,
        };
        let mut c = config(schema.clone(), 1, groups, 64);
        (c.block_memory, c.limit) = (blocks * c.io_bytes, limit.clone());
        let run = |nth: usize| {
            let (c, inputs) = (c.clone(), vec![stream.clone()]);
            // Another seed a run: other stale answers, and other cuts of the input.
            let seed = nth as u64;
            let (store, grants) = ((NEVER, INTACT, AS_ASKED), Grants::AllBut(nth));
            let ran = on_host_thread(WATCHDOG, move |steps| {
                host_run(steps, (c, FEW), inputs, seed, 2_000, store, grants)
            });
            let (out, stats) = ran.unwrap();
            let case = format!("case {i}, growth {nth} refused: {stats:?}");
            assert_same(&read_output(&schema, &out).0, &expect, &case);
            stats
        };
        let all = run(usize::MAX);
        let refused: usize = (0..all.grows).map(|nth| run(nth).late.refused).sum();
        let case = format!("case {i}, {refused} refused late: {all:?}");
        assert!(refused > 0 && all.late.widened > 0, "{case}");
        assert!(all.grows > all.late.granted, "{case}");
        assert_eq!(all.spills > 0, groups < 100_000, "{case}");
    }
}

/// The `nth` partial of groups each its own, but for one of 200 rows in each from the fifth on,
/// every other of them short, so that a filling of the table may hold two.
fn heavy_snapshot(rng: &mut Rng, nth: usize) -> PartialSnapshot {
    let mut snap = snapshot(rng, Keys::Numeric, 150, 1 << 30);
    if nth >= 4 {
        let stats = KINDS.iter().map(|&(_, _, agg)| match agg {
            Agg::SumFloat | Agg::MinFloat | Agg::MaxFloat => float_stat(200, 7.0),
            _ => int_stat(200, 7),
        });
        let (key, stats) = (Keys::Numeric.key(&mut Rng(5), 5), stats.collect());
        snap.groups.retain(|g| g.key != key);
        snap.groups
            .truncate(if nth.is_multiple_of(2) { 3 } else { 150 });
        snap.groups.push(PartialGroup { key, stats });
    }
    snap
}

/// Blocks kept in memory and blocks on the host are one format, rebuilt alike: any share of a
/// spill's blocks kept in memory, none to all, the host granting the bytes or refusing some,
/// gives the groups the oracle has, within the bytes granted (each step's check). With room
/// for every group, the table grows to hold them and never spills.
#[test]
fn spilled_blocks_in_memory_or_on_the_host_rebuild_alike() {
    let mut rng = Rng(91);
    for keys in [Keys::Numeric, Keys::Strings] {
        let streams: Vec<_> = (0..3).map(|_| input(&mut rng, keys, 4, 150, 120)).collect();
        let payloads: Vec<_> = streams.iter().flat_map(|(_, p)| p.clone()).collect();
        let (expect, expect_passed) = oracle(&grouped_aggs(), &payloads);
        let bytes: Vec<Vec<u8>> = streams.into_iter().map(|(b, _)| b).collect();
        for (seed, (groups, io)) in [(3, 1), (8, 64), (40, 7)].into_iter().enumerate() {
            const EVERY_GROUP: usize = 1 << 16;
            for blocks in [0usize, 2, 3, EVERY_GROUP] {
                let mut c = config(keys.schema(), 3, groups, io);
                c.block_memory = blocks.saturating_mul(c.io_bytes);
                // Every growth granted, or a pool of a few blocks that refuses most.
                let pools = [isize::MAX, 3 * c.io_bytes as isize];
                for pool in pools {
                    let seed = seed as u64 + 1;
                    let (out, stats) = run_granting(c.clone(), bytes.clone(), seed, 2_000, pool);
                    let (got, passed, _) = read_output(&keys.schema(), &out);
                    let case =
                        format!("{keys:?} {groups} groups, {blocks} blocks, {pool}: {stats:?}");
                    assert_same(&got, &expect, &case);
                    assert_eq!(passed, expect_passed, "{case}");
                    match (blocks, pool) {
                        (0, _) => assert!(stats.spills > 0 && stats.in_memory == 0, "{case}"),
                        (2, isize::MAX) => assert!(stats.in_memory > 0, "{case}"),
                        (3, isize::MAX) => assert!(
                            stats.in_memory > 0 && stats.writes > 0 && stats.reads > 0,
                            "{case}"
                        ),
                        (EVERY_GROUP, isize::MAX) => assert_eq!(stats.spills, 0, "{case}"),
                        _ => assert!(stats.spills > 0, "{case}"),
                    }
                }
            }
        }
    }
}

/// Rows whose keys hardly repeat within a filling of the table skip its lookup, each a group of
/// its own until spilled, and the rebuild combines them as the oracle does. Keys that repeat
/// within a filling are found by key, and input that turns from unique to repeating is found
/// by key again once the appended fillings end.
#[test]
fn rows_that_hardly_repeat_bypass_the_lookup_and_rebuild_alike() {
    let mut rng = Rng(97);
    for keys in [Keys::Numeric, Keys::Strings] {
        let schema = keys.schema();
        let mut snaps = |frames, rows, distinct| -> Vec<PartialSnapshot> {
            (0..frames)
                .map(|_| snapshot(&mut rng, keys, rows, distinct))
                .collect()
        };
        // Frames of 10 rows of 50 keys repeat within a 40-group table's filling.
        let unique = snaps(6, 150, 1 << 30);
        let repeating = snaps(60, 10, 50);
        let mut turning = snaps(3, 150, 1 << 30);
        let unique_rows = turning.iter().map(|s| s.groups.len()).sum::<usize>();
        turning.extend(snaps(60, 10, 50));
        let cases = [(0, unique), (1, repeating), (2, turning)];
        for (shape, input) in cases {
            let (stream, payloads) = stream_of(&schema, input);
            let (expect, expect_passed) = oracle(&grouped_aggs(), &payloads);
            let rows = payloads.iter().map(|p| p.groups.len()).sum::<usize>();
            for (seed, (groups, io)) in [(8, 64), (40, 7)].into_iter().enumerate() {
                let c = config(schema.clone(), 1, groups, io);
                let (out, stats) =
                    run_granting(c, vec![stream.clone()], seed as u64 + 1, 700, isize::MAX);
                let (got, passed, _) = read_output(&schema, &out);
                let case = format!("{keys:?} shape {shape}, {groups} groups: {stats:?}");
                assert_same(&got, &expect, &case);
                assert_eq!(passed, expect_passed, "{case}");
                let appended = stats.appended as usize;
                match (shape, groups) {
                    (0, _) => assert!(appended > 0 && appended < rows, "{case}"),
                    (1, 40) => assert!(stats.spills > 0 && appended == 0, "{case}"),
                    // An 8-group filling of the repeating rows seldom repeats: they may append.
                    (2, 8) => assert!(appended > 0, "{case}"),
                    (2, _) => assert!(
                        appended > 0 && appended <= unique_rows + 8 * groups,
                        "{case}"
                    ),
                    _ => {}
                }
            }
        }
    }
}

/// Random runs: of plain groups or a distinct count's pairs, light groups beside a heavy one,
/// through tables of a few groups or of all, with blocks kept, growths granted and groups cut at
/// random, by a host that answers late and out of turn ([`host_run`]). Each outputs the oracle's
/// groups; one that does not runs alone by its number.
#[test]
fn random_runs_output_the_oracles_groups() {
    const RUNS: u64 = 200;
    let (mut split, mut refused, mut widened) = (0, 0, 0);
    for nth in 0..RUNS {
        let mut rng = Rng((nth + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
        let pick = |rng: &mut Rng, of: &[usize]| of[rng.below(of.len())];
        let keys = [Keys::Numeric, Keys::Strings][rng.below(2)];
        let shape = [
            None,
            None,
            Some(Distinct::Exact(Pairs::Numeric)),
            Some(Distinct::Exact(Pairs::Strings)),
            Some(Distinct::Alone(Pairs::Numeric)),
            Some(Distinct::Alone(Pairs::Ungrouped)),
            Some(Distinct::WithSketch),
        ][rng.below(7)];
        let schema = shape.map_or(keys.schema(), Distinct::schema);
        let (light, heavy) = (
            pick(&mut rng, &[0, 5, 60, 400]),
            pick(&mut rng, &[1, 50, 500]),
        );
        let mut rows = pairs_of(0, 0..heavy);
        rows.extend((1..=light).flat_map(|a| pairs_of(a, 0..1 + a % 4)));
        rows.extend_from_within(..rows.len() / 2);
        if rng.below(3) > 0 {
            for i in (1..rows.len()).rev() {
                rows.swap(i, rng.below(i + 1));
            }
        }
        let inputs = 1 + rng.below(4);
        let mut snaps = vec![Vec::new(); inputs];
        for rows in rows.chunks(pick(&mut rng, &[40, 700])) {
            let snap = match shape {
                None => snapshot(&mut rng, keys, rows.len(), light + heavy),
                Some(shape) => {
                    let mut snap = shape.partial(rows);
                    // Counts that outgrow their column as they add up.
                    if matches!(shape, Distinct::Exact(_)) && rng.below(2) == 0 {
                        let pairs = snap.groups.iter_mut();
                        pairs.for_each(|pair| pair.stats[1] = int_stat(200, 1));
                    }
                    snap
                }
            };
            snaps[rng.below(inputs)].push(snap);
        }
        let hash = HASHES[usize::from(rng.below(6) == 0)].1;
        let streams = snaps.into_iter().map(|s| stream_hashed(&schema, s, hash));
        let (bytes, payloads): (Vec<_>, Vec<_>) = streams.unzip();
        let payloads = payloads.concat();
        let (all, expect_passed) = match shape {
            None => oracle(&grouped_aggs(), &payloads),
            Some(shape) => shape.expect(&payloads),
        };
        let groups = pick(&mut rng, &[3, 8, 20, 64, 1_000]);
        let io = pick(&mut rng, &[1, 7, 64, 4_000]);
        let mut c = config(schema.clone(), inputs, groups, io);
        c.start_groups = 1 + rng.below(groups);
        c.block_memory = pick(&mut rng, &[0, 2, 20, 300]) * c.io_bytes;
        let ranked_by = shape.map_or(Some(keys), Distinct::groups);
        c.limit.fetch = Some(rng.below(50) as u64);
        match rng.below(4) {
            0 if shape.is_none() => c.limit.cut = Cut::Any,
            1 if ranked_by.is_some() => (c.limit.cut, c.limit.ties) = (Cut::Rank(0), vec![0]),
            _ => c.limit.fetch = None,
        }
        let limit = c.limit.clone();
        let pool = [isize::MAX, 0, rng.below(60_000) as isize][rng.below(3)];
        let (out, stats) = run_granting(c, bytes, rng.next(), 5_000, pool);
        let (got, passed) = match shape {
            None => (read_output(&schema, &out).0, read_output(&schema, &out).1),
            Some(shape) => shape.output(&out),
        };
        let case = format!("run {nth}, {shape:?} of {groups} groups, {limit:?}: {stats:?}");
        match (limit.cut, ranked_by) {
            (Cut::Any, _) => {
                let kept = all.len().min(limit.fetch.unwrap() as usize);
                assert_eq!(got.len(), kept, "{case}");
                assert!(got.iter().all(|(k, v)| all.get(k) == Some(v)), "{case}");
            }
            (Cut::Rank(_), Some(keys)) => assert_top(keys, &got, &all, &limit, &case),
            _ => assert_same(&got, &all, &case),
        }
        assert_eq!(passed, expect_passed, "{case}");
        split += u64::from(stats.split > 0);
        refused += u64::from(stats.late.refused > 0);
        widened += u64::from(stats.late.widened > 0);
    }
    let least = split.min(refused).min(widened);
    assert!(
        least > 10,
        "{split} split, {refused} refused late, {widened} widened late"
    );
}
