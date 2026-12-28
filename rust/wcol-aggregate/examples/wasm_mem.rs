//! The reducer in Wasm: the linear memory it takes against [`Reducer::bytes_for`], its speed,
//! and that a config too large for memory fails with `ConfigError::OutOfMemory`.
//!
//! ```text
//! cargo build --release --example wasm_mem --target wasm32-wasip1
//! wasmtime target/wasm32-wasip1/release/examples/wasm_mem.wasm [scale] [shape]
//! wasmtime -W max-memory-size=134217728 target/wasm32-wasip1/release/examples/wasm_mem.wasm oom
//! wasmtime target/wasm32-wasip1/release/examples/wasm_mem.wasm schemas
//! ```
//!
//! `schemas` checks only what `new` takes for ClickBench's COUNT(DISTINCT) and
//! approx_count_distinct schemas: the reducer encodes groups, not (group, value) pairs, so it
//! cannot build the former's inputs; `examples/bench.rs` times those.
//!
//! `shape` runs only the shapes whose name contains it; linear memory never shrinks, so one shape
//! per instance gives that shape's own high-water mark. Inputs are encoded by the reducer itself,
//! so nothing from `wcol-exec` (whose Wasm builds install their own allocator) is linked.
//! Natively it runs too, without the linear-memory figures.

#[path = "common/host.rs"]
mod host;

use std::time::Instant;

use wcol_aggregate::agg;
use wcol_aggregate::agg::{Agg, State};
use wcol_aggregate::frame;
use wcol_aggregate::frame::Label;
use wcol_aggregate::pack::CANONICAL;
use wcol_aggregate::schema;
use wcol_aggregate::schema::{AggKind, AggSpec, KeyKind, Part, Schema};
use wcol_aggregate::stream::{write_header, FrameKind, HEADER_BYTES, MAX_FRAME, MAX_PAYLOAD};
use wcol_aggregate::table::Batch;
use wcol_aggregate::Reducer;

use host::{mib, Rng};

/// Linear memory now, in bytes; zero when not running as Wasm.
fn memory() -> usize {
    #[cfg(target_arch = "wasm32")]
    return core::arch::wasm32::memory_size(0) * 65536;
    #[cfg(not(target_arch = "wasm32"))]
    0
}

struct Shape {
    name: &'static str,
    frames_per_input: usize,
    groups_per_frame: usize,
    distinct: usize,
    /// GROUP BY (int) or (int, float).
    float_key: bool,
    aggs: Vec<(AggKind, u32, Agg)>,
    /// Resident group capacity as a fraction of `distinct`; below 1 forces spills.
    resident: f64,
}

const INPUTS: usize = 8;

fn schema(shape: &Shape) -> Schema {
    let specs = shape
        .aggs
        .iter()
        .map(|&(kind, column, agg)| AggSpec { kind, column, agg })
        .collect();
    let key_kinds: &[KeyKind] = match shape.float_key {
        true => &[KeyKind::Int, KeyKind::Float],
        false => &[KeyKind::Int],
    };
    Schema::new(key_kinds, specs).expect("a valid schema")
}

/// A node's state for `count` rows all holding `v`.
fn state(agg: Agg, count: u64, v: i64) -> State {
    match agg {
        // Its registers stay empty: the state only sizes the reducer.
        Agg::Count | Agg::Sketch | Agg::MinText | Agg::MaxText => State::Count(count),
        Agg::SumInt => State::Int {
            count,
            value: i128::from(v) * i128::from(count),
        },
        Agg::MinInt | Agg::MaxInt => State::Int {
            count,
            value: v.into(),
        },
        Agg::SumFloat => State::Float {
            count,
            value: (v * count as i64) as f64,
        },
        Agg::MinFloat | Agg::MaxFloat => State::Float {
            count,
            value: v as f64,
        },
        Agg::Codeviation => unreachable!("no shape holds one"),
    }
}

/// One input stream of Partial frames, encoded by the reducer, then End.
fn input(shape: &Shape, schema: &Schema, rng: &mut Rng) -> Vec<u8> {
    let mut key = vec![0; schema.max_key_bytes()];
    let rw = schema.row_words();
    let mut frame = vec![0; MAX_FRAME];
    let mut out = Vec::new();
    let (mut offsets, mut keys, mut rows) = (vec![0u32], Vec::new(), Vec::new());
    let mut hashes = Vec::new();
    for _ in 0..shape.frames_per_input {
        offsets.truncate(1);
        keys.clear();
        rows.clear();
        for _ in 0..shape.groups_per_frame {
            // No NULLs: the integer, then the float.
            let k = rng.below(shape.distinct);
            let float = Part::Float((k % 97) as f64 * 0.5);
            let parts = [Part::Int(k as i64), float];
            let parts = &parts[..1 + usize::from(shape.float_key)];
            let len =
                schema::put_key(schema, parts, &mut key).expect("parts of the schema's types");
            // As the schema's tables store it: what a frame carries.
            let (packing, canonical) = (schema.packing(), &key[..len]);
            let at = keys.len();
            keys.resize(at + packing.stored_len(&CANONICAL, canonical), 0);
            packing.store(&CANONICAL, canonical, &mut keys[at..]);
            offsets.push(keys.len() as u32);
            hashes.push(wcol_aggregate::canonical_key_hash(schema, &key[..len]));
            let (count, v) = (1 + rng.below(8) as u64, rng.below(2000) as i64 - 1000);
            let mut row = vec![0; rw];
            for (g, span) in agg::spans(schema.aggs()) {
                agg::write(g, &mut row[span], state(g, count, v)).expect("states fit");
            }
            rows.extend(row);
        }
        let mut first = 0;
        while first < shape.groups_per_frame {
            let batch = |end: usize| Batch {
                key_offsets: &offsets[first..=end],
                keys: &keys,
                hashes: &hashes[first..end],
                rows: &rows[first * rw..end * rw],
                sketches: &[],
            };
            // Keys are fixed width, so every frame but the last holds `max_rows`.
            let n = frame::max_rows(schema, MAX_PAYLOAD).min(shape.groups_per_frame - first);
            let len = frame::encode(&mut frame, schema, Label::NONE, 1, batch(first + n));
            out.extend_from_slice(&frame[..len]);
            first += n;
        }
    }
    write_header(&mut frame, FrameKind::End, 0);
    out.extend_from_slice(&frame[..HEADER_BYTES]);
    out
}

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
        frames_per_input: 8,
        groups_per_frame: 4_000 * scale,
        distinct: distinct * scale,
        float_key: true,
        aggs: narrow.clone(),
        resident,
    };
    vec![
        base("few groups, hot keys", 200, 1.0),
        base("many groups", 100_000, 1.0),
        Shape {
            name: "wide: 24 aggregates",
            float_key: false,
            aggs: wide,
            ..base("", 50_000, 1.0)
        },
        base("many groups, 25% resident", 100_000, 0.25),
        base("many groups, 2% resident", 100_000, 0.02),
    ]
}

/// For each shape: what `new` takes against `bytes_for`, then a full run's speed and peaks.
fn measure_shapes(scale: usize, only: &str) {
    println!(
        "{:<27} {:>9} {:>9} {:>9} | {:>8} {:>8} {:>9} {:>9} {:>8} {:>8}",
        "shape",
        "bytes_for",
        "new heap",
        "new mem",
        "run ms",
        "Mrows/s",
        "run peak",
        "memory",
        "output",
        "spilled"
    );
    for shape in shapes(scale).into_iter().filter(|s| s.name.contains(only)) {
        let mut rng = Rng(0x5eed);
        let schema = schema(&shape);
        let inputs: Vec<Vec<u8>> = (0..INPUTS)
            .map(|_| input(&shape, &schema, &mut rng))
            .collect();
        let rows = INPUTS * shape.frames_per_input * shape.groups_per_frame;
        let groups = ((shape.distinct as f64 * shape.resident) as usize).max(1);

        let config = host::config(schema.clone(), INPUTS, groups);
        let expect = Reducer::bytes_for(&config).expect("a config that fits");
        // Cloned first: the reducer keeps its config, whose heap `bytes_for` does not count.
        let owned = config.clone();
        let (heap, mem) = (host::live(), memory());
        let r = Reducer::new(owned).expect("memory for the reducer");
        let (new_heap, new_mem) = (host::live() - heap, memory() - mem);
        assert_eq!(
            new_heap,
            expect - spill_blocks(&config),
            "{}: new opens at full size, all of bytes_for but the spill blocks",
            shape.name
        );
        drop(r);

        let base = host::live();
        host::reset_peak();
        let start = Instant::now();
        let (out, stats) = host::run(&inputs, config);
        let elapsed = start.elapsed();
        println!(
            "{:<27} {:>8.1}M {:>8.1}M {:>8.1}M | {:>8.1} {:>8.2} {:>8.1}M {:>8.1}M {:>7.1}M {:>7.1}M",
            shape.name,
            mib(expect),
            mib(new_heap),
            mib(new_mem),
            elapsed.as_secs_f64() * 1e3,
            rows as f64 / elapsed.as_secs_f64() / 1e6,
            mib(host::peak() - base),
            mib(memory()),
            mib(out.len()),
            mib(stats.spilled),
        );
    }
}

/// For ClickBench's COUNT(DISTINCT) and approx_count_distinct shapes, what `new` takes against
/// `bytes_for`.
fn clickbench_schemas() {
    let distinct = AggSpec {
        kind: AggKind::CountDistinct,
        column: 0,
        agg: Agg::Count,
    };
    let q9 = vec![
        distinct,
        AggSpec {
            kind: AggKind::Sum,
            column: 1,
            agg: Agg::SumInt,
        },
        AggSpec {
            kind: AggKind::CountStar,
            column: u32::MAX,
            agg: Agg::Count,
        },
        AggSpec {
            kind: AggKind::Avg,
            column: 2,
            agg: Agg::SumInt,
        },
    ];
    let approx = |column| AggSpec {
        kind: AggKind::ApproxDistinct,
        column,
        agg: Agg::Sketch,
    };
    let a3 = vec![q9[1], q9[2], q9[3], approx(4)];
    // (name, key parts, with a COUNT(DISTINCT)'s value last, aggregates, groups).
    // A group's sketches take 256 bytes each of arena (`host::config`), so fewer groups.
    let (one, two) = ([KeyKind::Int], [KeyKind::Int; 2]);
    let string = [KeyKind::String, KeyKind::Int];
    let shapes: [(_, &[KeyKind], _, _); 7] = [
        ("Q4: global", &one, vec![distinct], 100_000),
        ("Q8: one int group", &two, vec![distinct], 100_000),
        ("Q9: Q8 and 3 aggregates", &two, q9, 100_000),
        ("Q13: string group", &string, vec![distinct], 100_000),
        ("A2: one sketch", &one, vec![approx(4)], 20_000),
        ("A3: A2 and 3 aggregates", &one, a3, 20_000),
        ("A4: two sketches", &one, vec![approx(4), approx(5)], 20_000),
    ];
    println!("{:<24} {:>9} {:>9}", "shape", "bytes_for", "new heap");
    for (name, key, specs, groups) in shapes {
        let schema = Schema::new(key, specs).expect("a valid schema");
        let config = host::config(schema, INPUTS, groups);
        let expect = Reducer::bytes_for(&config).expect("a config that fits");
        let blocks = spill_blocks(&config);
        let heap = host::live();
        let r = Reducer::new(config).expect("memory for the reducer");
        let new_heap = host::live() - heap;
        assert_eq!(
            new_heap,
            expect - blocks,
            "{name}: new allocates bytes_for but the spill blocks"
        );
        drop(r);
        println!("{name:<24} {:>8.1}M {:>8.1}M", mib(expect), mib(new_heap));
    }
}

/// The spill block and the read buffer: a reducer allocates the spill block at its first spill,
/// and the read buffer at its first rebuild.
fn spill_blocks(config: &wcol_aggregate::Config) -> usize {
    config.io_bytes * 2
}

/// Configs from well inside to far beyond memory: each must fail, if at all, with an error.
fn out_of_memory() {
    let shape = &shapes(1)[1];
    let schema = schema(shape);
    println!(
        "{:>12} {:>12} {:>14} {:>10}",
        "groups", "bytes_for", "new", "memory"
    );
    for groups in [
        100_000,
        400_000,
        1_600_000,
        6_400_000,
        25_600_000,
        400_000_000,
    ] {
        let config = host::config(schema.clone(), INPUTS, groups);
        let size = Reducer::bytes_for(&config).map_or("-".into(), |b| format!("{:.1}M", mib(b)));
        let result = match Reducer::new(config) {
            Ok(_) => "ok".to_string(),
            Err(error) => format!("{error:?}"),
        };
        println!(
            "{groups:>12} {size:>12} {result:>14} {:>9.1}M",
            mib(memory())
        );
    }
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    match args.get(1).map(String::as_str) {
        Some("oom") => out_of_memory(),
        Some("schemas") => clickbench_schemas(),
        scale => {
            let scale = scale.map_or(1, |s| s.parse().expect("scale"));
            measure_shapes(scale, args.get(2).map_or("", String::as_str));
        }
    }
}
