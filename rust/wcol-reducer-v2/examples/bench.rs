//! Native benchmark: the engine's hash reducer (`OP_HASH_REDUCER`, the program the planner
//! gives every reducer, on a stream pool driven like `wcol-reducer`) against reducer v2, on the
//! same streams of scan-side combiner partials.
//!
//! Ranked shapes (`ORDER BY count DESC LIMIT n`) also time v2 without the cut, and compare the
//! two reducers modulo the groups tied at the cutoff, which each breaks by its own key order.
//! COUNT(DISTINCT) shapes send (group, value) pairs, as the scans' combiners do, and compare
//! the groups both reducers fold them into. Approx distinct shapes send HLL sketches, now and
//! then one dense enough to make its group's sketch dense, and compare the merged sketches byte
//! for byte.
//!
//! In-memory shapes run the hash reducer with spill off. Spilling shapes give it v2's memory
//! (its spill target is v2's `bytes_for`, its ceiling twice that), and both keep spill runs in
//! memory. Inputs are built before timing; each run's output is decoded and compared after.
//!
//! `cargo run --release --example bench [scale] [shape]`; `scale` multiplies every shape's
//! group counts (default 1), and `shape` runs only the shapes whose name contains it. With
//! `BENCH_PROFILE=1`, the matching shapes run v2 alone in a loop, for a sampling profiler.

#[path = "common/host.rs"]
mod host;

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use std::collections::HashMap;

use wcol_engine::ir::{CatalogColumn, ColumnKind};
use wcol_engine::ops::query::hll::Hll;
use wcol_engine::ops::query::{
    PartialAggSpec, PartialGroup, PartialKeyPart, PartialSnapshot, PartialStat,
};
use wcol_engine::program::types::{AggExpr, AggKind};
use wcol_engine::program::{encode_hash_reducer_program, HashReducerProgram};
use wcol_engine::spill::{SPILL_OP_RUN_COMMIT, SPILL_OP_RUN_PUT, SPILL_OP_RUN_READ};
use wcol_engine::stream::partials::{
    partial_snapshot_from_wire, partial_snapshot_to_wcol, partial_state_payloads,
};
use wcol_engine::stream::wcs::{encode_frame, FRAME_END, FRAME_PARTIAL};
use wcol_engine_v2::reducer_v2::frames::{frames_of, snapshot_of};
use wcol_engine_v2::stream_pool::{
    StreamPoolSession, STEP_FAILED, STEP_FINISHED, STEP_PROGRESS, STEP_SPILL_EXEC,
};
use wcol_reducer_v2::agg::Agg;
use wcol_reducer_v2::schema::{AggSpec, Schema};
use wcol_reducer_v2::stream::{HEADER_BYTES, MAX_FRAME, MAX_PAYLOAD};

use host::{mib, run_v2, Rng};
use wcol_reducer_v2::{Limit, Reducer};

const RUNS: usize = 3;

/// Run `f` [`RUNS`] times, returning the last result, the fastest wall time and the largest
/// peak heap above what was live before a run.
fn measure<T>(mut f: impl FnMut() -> T) -> (T, Duration, usize) {
    let (mut best, mut peak, mut out) = (Duration::MAX, 0, None);
    for _ in 0..RUNS {
        drop(out.take());
        let base = host::live();
        host::reset_peak();
        let start = Instant::now();
        out = Some(f());
        best = best.min(start.elapsed());
        peak = peak.max(host::peak() - base);
    }
    (out.expect("RUNS is not zero"), best, peak)
}

// --- Inputs ----------------------------------------------------------------------------------

struct Shape {
    name: &'static str,
    inputs: usize,
    frames_per_input: usize,
    groups_per_frame: usize,
    distinct: usize,
    key: Key,
    aggs: Vec<(u8, u32, Agg)>,
    /// v2's resident group capacity as a fraction of `distinct`; below 1 forces spills.
    resident: f64,
    /// The reducer spec's LIMIT; a rank names the COUNT, aggregate 0.
    limit: Limit,
    /// `Some(n)`: aggregate 0 is a COUNT(DISTINCT), and each row is a (group, value) pair, the
    /// `k`th being group `k / n` (no group for `Key::None`) with value `k`: `n` values a group.
    count_distinct: Option<usize>,
    /// One row in this many carries a heavy sketch.
    heavy_one_in: usize,
}

/// The GROUP BY key.
#[derive(Clone, Copy)]
enum Key {
    /// No GROUP BY.
    None,
    Int,
    IntFloat,
    /// A URL-like string of about 30 bytes, then an integer.
    StringInt,
}

impl Key {
    /// Its parts, float mask and string mask.
    fn masks(self) -> (u8, u32, u32) {
        match self {
            Key::None => (0, 0, 0),
            Key::Int => (1, 0, 0),
            Key::IntFloat => (2, 0b10, 0),
            Key::StringInt => (2, 0, 0b01),
        }
    }

    fn parts(self, k: usize) -> Vec<PartialKeyPart> {
        let int = PartialKeyPart::Int(k as i128);
        match self {
            Key::None => vec![],
            Key::Int => vec![int],
            Key::IntFloat => vec![
                int,
                PartialKeyPart::Float(((k % 97) as f64 * 0.5).to_bits()),
            ],
            Key::StringInt => {
                let url = format!("https://example.com/{}/{k}", k % 97);
                vec![PartialKeyPart::Bytes(url.into_bytes()), int]
            }
        }
    }
}

const INT_FLAGS: u8 = 1 | 4;

/// A row's key: its group's parts, then for a COUNT(DISTINCT) the counted value.
fn row_key(shape: &Shape, k: usize) -> Vec<PartialKeyPart> {
    match shape.count_distinct {
        None => shape.key.parts(k),
        Some(n) => {
            let mut key = shape.key.parts(k / n);
            key.push(PartialKeyPart::Int(k as i128));
            key
        }
    }
}

/// Key parts, the counted value included.
fn key_parts(shape: &Shape) -> u8 {
    shape.key.masks().0 + u8::from(shape.count_distinct.is_some())
}

/// Values a heavy row inserts into a sketch: more than the sparse limit (5,461 registers).
const HEAVY: i64 = 8_000;

/// A stat of `count` rows holding `v`; a sketch holds `count` values from `v` on, or [`HEAVY`].
fn stat(agg: Agg, count: u64, v: i64, heavy: bool) -> PartialStat {
    let int = matches!(
        agg,
        Agg::Count | Agg::SumInt | Agg::MinInt | Agg::MaxInt | Agg::Sketch
    );
    let sketch = (agg == Agg::Sketch).then(|| {
        let mut hll = Hll::new();
        let start = v * 1_000;
        let n = if heavy { HEAVY } else { count as i64 };
        (start..start + n).for_each(|v| hll.insert_i64(v));
        hll
    });
    let v = if agg == Agg::Count { 1 } else { v };
    PartialStat {
        count,
        flags: if count > 0 && int { INT_FLAGS } else { 0 },
        sum_i: if int {
            i128::from(v) * i128::from(count)
        } else {
            0
        },
        sum_f: (v * count as i64) as f64,
        min_i: v.into(),
        max_i: v.into(),
        min_f: v as f64,
        max_f: v as f64,
        sketch,
    }
}

/// One input stream, as the engine's partials and as v2's frames of `schema`, and how many
/// partial groups it carries.
fn input(shape: &Shape, schema: &Schema, rng: &mut Rng) -> (Vec<u8>, Vec<u8>, usize) {
    let (mut bytes, mut v2, mut rows) = (Vec::new(), Vec::new(), 0);
    let mut frame = vec![0; MAX_FRAME];
    for _ in 0..shape.frames_per_input {
        let mut groups = BTreeMap::new();
        for _ in 0..shape.groups_per_frame {
            let k = rng.below(shape.distinct);
            let key = row_key(shape, k);
            let (count, v) = (1 + rng.below(8) as u64, rng.below(2000) as i64 - 1000);
            let heavy = rng.below(shape.heavy_one_in) == 0;
            let stats = shape
                .aggs
                .iter()
                .map(|&(_, _, a)| stat(a, count, v, heavy))
                .collect();
            groups.insert(key.clone(), PartialGroup { key, stats });
        }
        rows += groups.len();
        let snap = PartialSnapshot {
            grouped: shape.key.masks().0 > 0,
            order_groups_by_count: false,
            limit: u32::MAX,
            offset: 0,
            passed_rows: 1,
            aggs: shape
                .aggs
                .iter()
                .map(|&(kind, column, _)| PartialAggSpec { kind, column })
                .collect(),
            groups: groups.into_values().collect(),
            key_len: key_parts(shape),
            key_float_mask: shape.key.masks().1,
            key_string_mask: shape.key.masks().2,
        };
        let state = partial_snapshot_to_wcol(&snap).unwrap();
        for payload in partial_state_payloads(&state, MAX_PAYLOAD).unwrap() {
            let n = encode_frame(FRAME_PARTIAL, 0, &payload, &mut frame).unwrap();
            bytes.extend_from_slice(&frame[..n]);
        }
        for payload in frames_of(schema, &snap).unwrap() {
            let n = encode_frame(FRAME_PARTIAL, 0, &payload, &mut frame).unwrap();
            v2.extend_from_slice(&frame[..n]);
        }
    }
    let n = encode_frame(FRAME_END, 0, &[], &mut frame).unwrap();
    bytes.extend_from_slice(&frame[..n]);
    v2.extend_from_slice(&frame[..n]);
    (bytes, v2, rows)
}

// --- The engine's hash reducer, driven like wcol-reducer -------------------------------------

const STEP_WORK: u32 = 100;
const SCRATCH_BYTES: usize = 1024 * 1024;
const SLOT_BYTES: usize = 256 * 1024;
/// Parquet physical types.
const INT64: i32 = 2;
const DOUBLE: i32 = 5;
const BYTE_ARRAY: i32 = 6;

/// The hash reducer program the planner would build for `shape`, with spill off, or with
/// spill at `budget` bytes and a ceiling twice that.
fn hash_program(shape: &Shape, budget: Option<u64>) -> Vec<u8> {
    let column = |name: String, physical| CatalogColumn {
        name,
        kind: ColumnKind::Number,
        physical,
        type_length: 0,
        max_def: 1,
        max_rep: 0,
    };
    // Aggregated columns by their state, then the key columns: the partials name no key
    // columns, only their types.
    let values = shape.aggs.iter().filter(|a| a.1 != u32::MAX);
    let width = values.clone().map(|a| a.1 + 1).max().unwrap_or(0);
    let mut catalog: Vec<_> = (0..width).map(|c| column(format!("v{c}"), INT64)).collect();
    for &(_, c, agg) in values {
        if matches!(agg, Agg::SumFloat | Agg::MinFloat | Agg::MaxFloat) {
            catalog[c as usize].physical = DOUBLE;
        }
    }
    let keys = match shape.key {
        Key::None => vec![],
        Key::Int => vec![column("k0".into(), INT64)],
        Key::IntFloat => vec![column("k0".into(), INT64), column("k1".into(), DOUBLE)],
        Key::StringInt => vec![
            CatalogColumn {
                kind: ColumnKind::Text,
                ..column("k0".into(), BYTE_ARRAY)
            },
            column("k1".into(), INT64),
        ],
    };
    let group_by = (width..width + keys.len() as u32).collect::<Vec<_>>();
    catalog.extend(keys);
    let aggregates: Vec<_> = shape
        .aggs
        .iter()
        .map(|&(kind, c, _)| AggExpr {
            kind: match kind {
                0 => AggKind::CountStar,
                1 => AggKind::Count,
                2 => AggKind::Sum,
                3 => AggKind::Avg,
                4 => AggKind::Min,
                5 => AggKind::Max,
                6 => AggKind::ApproxDistinct,
                _ => AggKind::CountDistinct,
            },
            column: (c != u32::MAX).then_some(c),
            offset: 0,
        })
        .collect();
    encode_hash_reducer_program(&HashReducerProgram {
        producer_count: shape.inputs as u32,
        catalog,
        group_by,
        aggregates,
        skip: shape.limit.skip,
        fetch: shape.limit.fetch,
        rank: shape.limit.rank.map(|agg| agg as u32),
        group_budget: budget.map_or(0, |b| 2 * b),
        spill: budget.map(|b| (b, 0)),
        emit_aggregates: None,
    })
}

/// Serve the session's pending spill request from `runs`, like `wcol-reducer`'s `LocalSpill`
/// but in memory. Returns the bytes written.
fn serve_spill(s: &mut StreamPoolSession, runs: &mut HashMap<String, Vec<u8>>) -> usize {
    // A put or read names its run first: a `u32` length, then the key.
    let key_and_rest = |request: &[u8]| {
        let len = u32::from_le_bytes(request[..4].try_into().unwrap()) as usize;
        let key = String::from_utf8(request[4..4 + len].to_vec()).unwrap();
        (key, request[4 + len..].to_vec())
    };
    let mut written = 0;
    match s.spill_op() {
        SPILL_OP_RUN_PUT => {
            let (key, _) = key_and_rest(s.spill_append_bytes());
            let body = s.spill_run_upload_body();
            written = body.len();
            runs.entry(key).or_default().extend_from_slice(body);
        }
        SPILL_OP_RUN_COMMIT => {}
        SPILL_OP_RUN_READ => {
            let (key, rest) = key_and_rest(s.spill_append_bytes());
            let offset = u64::from_le_bytes(rest[8..16].try_into().unwrap()) as usize;
            let len = u32::from_le_bytes(rest[16..20].try_into().unwrap()) as usize;
            let slot = s.spill_run_read_slot(len).unwrap();
            // SAFETY: the session hands out `len` writable bytes until `complete_spill`.
            let dst = unsafe { std::slice::from_raw_parts_mut(slot, len) };
            dst.copy_from_slice(&runs[&key][offset..offset + len]);
        }
        op => panic!("unsupported spill op {op}"),
    }
    s.complete_spill(true).unwrap();
    written
}

/// Run `program` over `inputs`; the output and the bytes it spilled.
fn run_hash(program: &[u8], inputs: &[Vec<u8>]) -> (Vec<u8>, usize) {
    let n = inputs.len() as u32;
    let mut s = StreamPoolSession::open_graph(
        program,
        SCRATCH_BYTES,
        n,
        1,
        SLOT_BYTES as u32,
        SLOT_BYTES as u32,
        1,
    )
    .unwrap();
    let mut fed = vec![0; inputs.len()];
    let mut ended = vec![false; inputs.len()];
    let (mut out, mut runs, mut spilled) = (Vec::new(), HashMap::new(), 0);
    loop {
        for (i, input) in inputs.iter().enumerate() {
            let port = i as u32;
            if ended[i] || s.input_free(port) == 0 {
                continue;
            }
            if fed[i] == input.len() {
                s.input_end(port).unwrap();
                ended[i] = true;
                continue;
            }
            let take = SLOT_BYTES.min(input.len() - fed[i]);
            // SAFETY: a free slot has `SLOT_BYTES` writable bytes until `input_commit`.
            let dst = unsafe { std::slice::from_raw_parts_mut(s.input_ptr(port), take) };
            dst.copy_from_slice(&input[fed[i]..fed[i] + take]);
            s.input_commit(port, take as u32).unwrap();
            fed[i] += take;
        }
        let status = s.step(STEP_WORK);
        assert_eq!(status & STEP_FAILED, 0, "engine failed: {:?}", s.error());
        if status & STEP_SPILL_EXEC != 0 {
            spilled += serve_spill(&mut s, &mut runs);
            continue;
        }
        let len = s.output_len(0) as usize;
        if len > 0 {
            // SAFETY: the slot holds `len` readable bytes until `output_release`.
            out.extend_from_slice(unsafe { std::slice::from_raw_parts(s.output_ptr(0), len) });
            s.output_release(0).unwrap();
        } else if status & STEP_FINISHED != 0 {
            return (out, spilled);
        } else {
            assert!(
                status & STEP_PROGRESS != 0 || ended.iter().any(|e| !e),
                "engine stalled"
            );
        }
    }
}

// --- Checking ---------------------------------------------------------------------------------

/// Every output group's key and, per aggregate, its count and the field finalisation reads.
type Summary = BTreeMap<Vec<PartialKeyPart>, Vec<(u64, Field)>>;

#[derive(Clone, PartialEq, Debug)]
enum Field {
    Word(i128),
    /// The engine's encoding of a sketch.
    Sketch(Vec<u8>),
}

/// The groups of a stream of partial frames, each payload read by `decode`.
fn summarize(aggs: &[Agg], bytes: &[u8], decode: impl Fn(&[u8]) -> PartialSnapshot) -> Summary {
    let mut summary = Summary::new();
    let mut at = 0;
    while at < bytes.len() {
        let len = u32::from_le_bytes(bytes[at + 8..at + 12].try_into().unwrap()) as usize;
        let payload = &bytes[at + HEADER_BYTES..at + HEADER_BYTES + len];
        if bytes[at + 5] == FRAME_PARTIAL {
            for g in decode(payload).groups {
                let stats = aggs
                    .iter()
                    .zip(&g.stats)
                    .map(|(agg, s)| {
                        let value = match agg {
                            Agg::Count => Field::Word(0),
                            Agg::SumInt => Field::Word(s.sum_i),
                            Agg::MinInt => Field::Word(s.min_i),
                            Agg::MaxInt => Field::Word(s.max_i),
                            Agg::SumFloat => Field::Word(s.sum_f.to_bits().into()),
                            Agg::MinFloat => Field::Word(s.min_f.to_bits().into()),
                            Agg::MaxFloat => Field::Word(s.max_f.to_bits().into()),
                            Agg::Sketch => {
                                let mut bytes = Vec::new();
                                s.sketch.as_ref().expect("a sketch").encode(&mut bytes);
                                Field::Sketch(bytes)
                            }
                        };
                        (s.count, value)
                    })
                    .collect();
                // The engine may split a group's state across frames; v2 never does.
                assert!(summary.insert(g.key, stats).is_none(), "group sent twice");
            }
        }
        at += HEADER_BYTES + len;
    }
    summary
}

/// The two outputs hold the same groups, except that under a rank each may keep different
/// groups tied at the cutoff: they keep as many groups of each count, the same groups above
/// the lowest count kept, and the same states for every group both keep.
fn agree(hash: &Summary, v2: &Summary, rank: Option<usize>) -> bool {
    let Some(rank) = rank else {
        return hash == v2;
    };
    let counts = |s: &Summary| {
        let mut counts: Vec<u64> = s.values().map(|stats| stats[rank].0).collect();
        counts.sort_unstable();
        counts
    };
    let cutoff = counts(v2).first().copied().unwrap_or(0);
    let above = |s: &Summary| {
        s.iter()
            .filter(|(_, stats)| stats[rank].0 > cutoff)
            .map(|(key, stats)| (key.clone(), stats.clone()))
            .collect::<Vec<_>>()
    };
    counts(hash) == counts(v2)
        && above(hash) == above(v2)
        && hash
            .iter()
            .all(|(key, stats)| v2.get(key).is_none_or(|s| s == stats))
}

// --- Shapes and report ------------------------------------------------------------------------

fn shapes(scale: usize) -> Vec<Shape> {
    let narrow = vec![
        (0, u32::MAX, Agg::Count),
        (2, 1, Agg::SumInt),
        (3, 2, Agg::SumFloat),
        (4, 2, Agg::MinFloat),
        (5, 1, Agg::MaxInt),
    ];
    let wide = (0..24)
        .map(|i| match i % 3 {
            0 => (2, i, Agg::SumInt),
            1 => (4, i, Agg::MinInt),
            _ => (3, i, Agg::SumFloat),
        })
        .collect::<Vec<_>>();
    let base = |name, distinct: usize, resident| Shape {
        name,
        inputs: 8,
        frames_per_input: 8,
        groups_per_frame: 4_000 * scale,
        distinct: distinct * scale,
        key: Key::IntFloat,
        aggs: narrow.clone(),
        resident,
        limit: Limit::default(),
        count_distinct: None,
        heavy_one_in: 400,
    };
    // 100,000 pairs (times `scale`), `per_group` values a group.
    let distinct = |name, key, per_group, resident| Shape {
        key,
        aggs: vec![(7, 0, Agg::Count)],
        count_distinct: Some(per_group),
        ..base(name, 100_000, resident)
    };
    // 2,000 groups (times `scale`), as approx distinct's stage 4 measured them.
    let approx = |name, aggs, resident| Shape {
        key: Key::Int,
        aggs,
        ..base(name, 2_000, resident)
    };
    let sketch = |column| (6, column, Agg::Sketch);
    let a2 = || vec![sketch(0)];
    let a3 = || {
        vec![
            (2, 1, Agg::SumInt),
            (0, u32::MAX, Agg::Count),
            (3, 2, Agg::SumInt),
            sketch(0),
        ]
    };
    let a4 = || vec![sketch(0), sketch(1)];
    let top = |skip, fetch| Limit {
        skip,
        fetch: Some(fetch),
        rank: Some(0),
    };
    vec![
        base("few groups, hot keys", 200, 1.0),
        base("many groups", 100_000, 1.0),
        Shape {
            name: "wide: 24 aggregates",
            key: Key::Int,
            aggs: wide,
            ..base("", 50_000, 1.0)
        },
        base("many groups, 25% resident", 100_000, 0.25),
        base("many groups, 2% resident", 100_000, 0.02),
        Shape {
            name: "string keys",
            key: Key::StringInt,
            ..base("", 100_000, 1.0)
        },
        Shape {
            name: "string keys, 25% resident",
            key: Key::StringInt,
            ..base("", 100_000, 0.25)
        },
        Shape {
            name: "ranked: top 10",
            limit: top(0, 10),
            ..base("", 100_000, 1.0)
        },
        Shape {
            name: "ranked: top 10, 25% res.",
            limit: top(0, 10),
            ..base("", 100_000, 0.25)
        },
        Shape {
            name: "ranked: 10 at 1000, 2% res.",
            limit: top(1000, 10),
            ..base("", 100_000, 0.02)
        },
        Shape {
            name: "ranked: strings, 25% res.",
            key: Key::StringInt,
            limit: top(0, 10),
            ..base("", 100_000, 0.25)
        },
        distinct("distinct: global (Q4)", Key::None, 1, 1.0),
        distinct("distinct: global, 25% res.", Key::None, 1, 0.25),
        distinct("distinct: 1k groups (Q8)", Key::Int, 100, 1.0),
        distinct("distinct: 1k groups, 25%", Key::Int, 100, 0.25),
        Shape {
            name: "distinct + 3 aggs (Q9), 25%",
            aggs: vec![
                (7, 0, Agg::Count),
                (2, 1, Agg::SumInt),
                (0, u32::MAX, Agg::Count),
                (3, 2, Agg::SumInt),
            ],
            ..distinct("", Key::Int, 100, 0.25)
        },
        Shape {
            name: "distinct: top 10 (Q13)",
            limit: top(0, 10),
            ..distinct("", Key::StringInt, 10, 1.0)
        },
        Shape {
            name: "distinct: top 10, 25% (Q13)",
            limit: top(0, 10),
            ..distinct("", Key::StringInt, 10, 0.25)
        },
        approx("approx: 1 sketch (A2)", a2(), 1.0),
        approx("approx: 1 sketch, 25% (A2)", a2(), 0.25),
        approx("approx: 3 aggs + 1 (A3)", a3(), 1.0),
        approx("approx: 3 aggs + 1, 25%", a3(), 0.25),
        approx("approx: 2 sketches (A4)", a4(), 1.0),
        approx("approx: 2 sketches, 25%", a4(), 0.25),
        // Every partial dense, as a big region's is: 200 groups, each in every frame.
        Shape {
            name: "approx: dense partials (A2)",
            groups_per_frame: 200 * scale,
            distinct: 200 * scale,
            heavy_one_in: 1,
            ..approx("", a2(), 1.0)
        },
        Shape {
            name: "approx: dense partials, 25%",
            groups_per_frame: 200 * scale,
            distinct: 200 * scale,
            heavy_one_in: 1,
            ..approx("", a2(), 0.25)
        },
    ]
}

fn main() {
    let scale = std::env::args()
        .nth(1)
        .map_or(1, |s| s.parse().expect("scale"));
    println!(
        "{:<28} {:>8} {:>7} | {:>8} {:>7} {:>8} {:>8} {:>7} | {:>8} {:>7} {:>8} {:>8} {:>7}",
        "shape",
        "in rows",
        "in MiB",
        "hash ms",
        "Mr/s",
        "peak",
        "spilled",
        "output",
        "v2 ms",
        "Mr/s",
        "peak",
        "spilled",
        "output"
    );
    let only = std::env::args().nth(2).unwrap_or_default();
    for shape in shapes(scale).into_iter().filter(|s| s.name.contains(&only)) {
        let specs = shape
            .aggs
            .iter()
            .map(|&(kind, column, agg)| AggSpec { kind, column, agg })
            .collect();
        let (_, floats, strings) = shape.key.masks();
        let schema = Schema::new(key_parts(&shape).into(), floats, strings, specs).unwrap();
        let mut rng = Rng(0x5eed);
        let built: Vec<_> = (0..shape.inputs)
            .map(|_| input(&shape, &schema, &mut rng))
            .collect();
        let rows: usize = built.iter().map(|(_, _, r)| r).sum();
        let (hash_inputs, inputs): (Vec<Vec<u8>>, Vec<Vec<u8>>) =
            built.into_iter().map(|(h, v, _)| (h, v)).unzip();
        let bytes: usize = hash_inputs.iter().map(Vec::len).sum();
        let v2_bytes: usize = inputs.iter().map(Vec::len).sum();
        let groups = ((shape.distinct as f64 * shape.resident) as usize).max(1);
        let spills = shape.resident < 1.0;
        let planned = host::config(schema.clone(), shape.inputs, groups);
        // A resident shape's table holds every group with its sketches, whatever their size, as
        // the engine's does with spill off; a spilling one plans sketches as the engine's config.
        let sketch_bytes = match spills {
            true => planned.sketch_bytes,
            false => groups.saturating_mul(schema.max_sketch_bytes()),
        };
        let config = wcol_reducer_v2::Config {
            limit: shape.limit,
            sketch_bytes,
            ..planned
        };
        let reserved = Reducer::bytes_for(&config).expect("a config that fits");
        if std::env::var_os("BENCH_PROFILE").is_some() {
            eprintln!("profiling {}", shape.name);
            loop {
                run_v2(&inputs, config.clone());
            }
        }

        let ((v2_out, v2), v2_time, v2_peak) = measure(|| run_v2(&inputs, config.clone()));
        let aggs: Vec<Agg> = shape.aggs.iter().map(|a| a.2).collect();
        let v2_summary = summarize(&aggs, &v2_out, |p| snapshot_of(schema.output(), p).unwrap());
        let rate = |t: Duration| rows as f64 / t.as_secs_f64() / 1e6;
        let program = hash_program(&shape, spills.then_some(reserved as u64));
        let ((hash_out, hash_spilled), hash_time, hash_peak) =
            measure(|| run_hash(&program, &hash_inputs));
        let hash_summary = summarize(&aggs, &hash_out, |p| partial_snapshot_from_wire(p).unwrap());
        assert!(
            agree(&hash_summary, &v2_summary, shape.limit.rank),
            "{}: outputs differ",
            shape.name
        );
        println!(
            "{:<28} {:>8} {:>7.1} | {:>8.1} {:>7.2} {:>7.1}M {:>7.1}M {:>6.1}M | {:>8.1} {:>7.2} {:>7.1}M {:>7.1}M {:>6.1}M",
            shape.name,
            rows,
            mib(bytes),
            hash_time.as_secs_f64() * 1e3,
            rate(hash_time),
            mib(hash_peak),
            mib(hash_spilled),
            mib(hash_out.len()),
            v2_time.as_secs_f64() * 1e3,
            rate(v2_time),
            mib(v2_peak),
            mib(v2.spilled),
            mib(v2_out.len()),
        );
        println!(
            "{:<28} v2 input {:.1} MiB, reserved {:.1} MiB ({} resident groups), {} writes, {} reads; {} output groups",
            "",
            mib(v2_bytes),
            mib(reserved),
            groups,
            v2.writes,
            v2.reads,
            v2_summary.len(),
        );
        if shape.limit.rank.is_some() {
            let uncut = wcol_reducer_v2::Config {
                limit: Limit {
                    rank: None,
                    ..shape.limit
                },
                ..config.clone()
            };
            let ((out, stats), time, peak) = measure(|| run_v2(&inputs, uncut.clone()));
            println!(
                "{:<28} v2 without the cut: {:.1} ms, peak {:.1} MiB, {} reads, output {:.1} MiB",
                "",
                time.as_secs_f64() * 1e3,
                mib(peak),
                stats.reads,
                mib(out.len()),
            );
        }
    }
}
