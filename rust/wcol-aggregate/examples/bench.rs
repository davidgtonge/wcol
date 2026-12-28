//! Native benchmark of the reducer on streams of scan-side combiner partials.
//!
//! Ranked shapes (`ORDER BY count DESC LIMIT n`) also time the reducer without the cut.
//! COUNT(DISTINCT) shapes send (group, value) pairs, as the scans' combiners do. Approx
//! distinct shapes send HLL sketches, now and then one dense enough to make its group's sketch
//! dense. Spilling shapes keep spill runs in memory. Inputs are built before timing.
//! `tests/sim` checks the outputs against the oracle's merge (`tests/common/partials.rs`).
//!
//! `cargo run --release --example bench [scale] [shape]`; `scale` multiplies every shape's
//! group counts (default 1), and `shape` runs only the shapes whose name contains it. With
//! `BENCH_PROFILE=1`, the matching shapes run the reducer alone in a loop, for a sampling profiler.

#[path = "common/host.rs"]
mod host;
#[expect(dead_code, reason = "only a part of it is used here")]
#[path = "../tests/common/partials.rs"]
mod partials;

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use partials::hll::Hll;
use partials::{
    frames_of, snapshot_of, PartialAggSpec, PartialGroup, PartialKeyPart, PartialSnapshot,
    PartialStat, INT_FLAGS,
};
use wcol_aggregate::agg::Agg;
use wcol_aggregate::schema::{AggKind, AggSpec, Schema};
use wcol_aggregate::stream::{HEADER_BYTES, MAX_FRAME};
use wcol_data::wcs::{encode_frame, FRAME_END, FRAME_PARTIAL};

use host::{mib, run, Rng};
use wcol_aggregate::{Cut, Limit, Reducer};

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
    aggs: Vec<(AggKind, u32, Agg)>,
    /// The reducer's resident group capacity as a fraction of `distinct`; below 1 forces spills.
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

/// One input stream of partial frames of `schema`, and how many partial groups it carries.
fn input(shape: &Shape, schema: &Schema, rng: &mut Rng) -> (Vec<u8>, usize) {
    let (mut stream, mut rows) = (Vec::new(), 0);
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
        for payload in frames_of(schema, &snap).unwrap() {
            let n = encode_frame(FRAME_PARTIAL, 0, &payload, &mut frame).unwrap();
            stream.extend_from_slice(&frame[..n]);
        }
    }
    let n = encode_frame(FRAME_END, 0, &[], &mut frame).unwrap();
    stream.extend_from_slice(&frame[..n]);
    (stream, rows)
}

// --- Checking ---------------------------------------------------------------------------------

/// How many groups a reducer of `schema` output in `bytes`, a stream of partial frames.
fn output_groups(schema: &Schema, bytes: &[u8]) -> usize {
    let (mut groups, mut at) = (0, 0);
    while at < bytes.len() {
        let len = u32::from_le_bytes(bytes[at + 8..at + 12].try_into().unwrap()) as usize;
        let payload = &bytes[at + HEADER_BYTES..at + HEADER_BYTES + len];
        if bytes[at + 5] == FRAME_PARTIAL {
            groups += snapshot_of(schema.output(), payload).unwrap().groups.len();
        }
        at += HEADER_BYTES + len;
    }
    groups
}

// --- Shapes and report ------------------------------------------------------------------------

fn shapes(scale: usize) -> Vec<Shape> {
    let narrow = vec![
        (AggKind::CountStar, u32::MAX, Agg::Count),
        (AggKind::Sum, 1, Agg::SumInt),
        (AggKind::Avg, 2, Agg::SumFloat),
        (AggKind::Min, 2, Agg::MinFloat),
        (AggKind::Max, 1, Agg::MaxInt),
    ];
    let wide = (0..24)
        .map(|i| match i % 3 {
            0 => (AggKind::Sum, i, Agg::SumInt),
            1 => (AggKind::Min, i, Agg::MinInt),
            _ => (AggKind::Avg, i, Agg::SumFloat),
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
        aggs: vec![(AggKind::CountDistinct, 0, Agg::Count)],
        count_distinct: Some(per_group),
        ..base(name, 100_000, resident)
    };
    // 2,000 groups (times `scale`), as approx distinct's stage 4 measured them.
    let approx = |name, aggs, resident| Shape {
        key: Key::Int,
        aggs,
        ..base(name, 2_000, resident)
    };
    let sketch = |column| (AggKind::ApproxDistinct, column, Agg::Sketch);
    let a2 = || vec![sketch(0)];
    let a3 = || {
        vec![
            (AggKind::Sum, 1, Agg::SumInt),
            (AggKind::CountStar, u32::MAX, Agg::Count),
            (AggKind::Avg, 2, Agg::SumInt),
            sketch(0),
        ]
    };
    let a4 = || vec![sketch(0), sketch(1)];
    let top = |skip, fetch| Limit {
        skip,
        fetch: Some(fetch),
        cut: Cut::Rank(0),
        ties: Vec::new(),
        having: None,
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
                (AggKind::CountDistinct, 0, Agg::Count),
                (AggKind::Sum, 1, Agg::SumInt),
                (AggKind::CountStar, u32::MAX, Agg::Count),
                (AggKind::Avg, 2, Agg::SumInt),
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
        "{:<28} {:>8} {:>7} | {:>8} {:>7} {:>8} {:>8} {:>7}",
        "shape", "in rows", "in MiB", "ms", "Mr/s", "peak", "spilled", "output"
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
        let (inputs, rows): (Vec<Vec<u8>>, Vec<usize>) = (0..shape.inputs)
            .map(|_| input(&shape, &schema, &mut rng))
            .unzip();
        let rows: usize = rows.iter().sum();
        let bytes: usize = inputs.iter().map(Vec::len).sum();
        let groups = ((shape.distinct as f64 * shape.resident) as usize).max(1);
        let spills = shape.resident < 1.0;
        let planned = host::config(schema.clone(), shape.inputs, groups);
        // A resident shape's table holds every group with its sketches, whatever their size; a
        // spilling one plans sketches as the config does.
        let sketch_bytes = match spills {
            true => planned.sketch_bytes,
            false => groups.max(2).saturating_mul(schema.max_sketch_bytes()),
        };
        let config = wcol_aggregate::Config {
            limit: shape.limit.clone(),
            sketch_bytes,
            ..planned
        };
        let reserved = Reducer::bytes_for(&config).expect("a config that fits");
        if std::env::var_os("BENCH_PROFILE").is_some() {
            eprintln!("profiling {}", shape.name);
            loop {
                run(&inputs, config.clone());
            }
        }

        let ((out, stats), time, peak) = measure(|| run(&inputs, config.clone()));
        let rate = |t: Duration| rows as f64 / t.as_secs_f64() / 1e6;
        println!(
            "{:<28} {:>8} {:>7.1} | {:>8.1} {:>7.2} {:>7.1}M {:>7.1}M {:>6.1}M",
            shape.name,
            rows,
            mib(bytes),
            time.as_secs_f64() * 1e3,
            rate(time),
            mib(peak),
            mib(stats.spilled),
            mib(out.len()),
        );
        println!(
            "{:<28} reserved {:.1} MiB ({} resident groups), {} writes, {} reads; {} output groups",
            "",
            mib(reserved),
            groups,
            stats.writes,
            stats.reads,
            output_groups(&schema, &out),
        );
        if matches!(shape.limit.cut, Cut::Rank(_)) {
            let uncut = wcol_aggregate::Config {
                limit: Limit {
                    cut: Cut::None,
                    ..shape.limit.clone()
                },
                ..config.clone()
            };
            let ((out, stats), time, peak) = measure(|| run(&inputs, uncut.clone()));
            println!(
                "{:<28} without the cut: {:.1} ms, peak {:.1} MiB, {} reads, output {:.1} MiB",
                "",
                time.as_secs_f64() * 1e3,
                mib(peak),
                stats.reads,
                mib(out.len()),
            );
        }
    }
}
