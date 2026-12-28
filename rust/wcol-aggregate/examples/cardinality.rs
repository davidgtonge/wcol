//! Local hash combining versus partition-and-forward, at different group cardinalities.
//!
//! `cargo run --release -p wcol-aggregate --example cardinality`
//!
//! Q32's `GROUP BY WatchID, ClientIP` is 1.00 rows/group on both subsets: the combiner cannot
//! reduce what it sends. This example times that case against lower cardinalities, using the
//! same two-integer key and COUNT/SUM/SUM shape.

use std::time::Instant;

use wcol_aggregate::agg::{write, Agg, Input, IntRows, State};
use wcol_aggregate::combine::{
    CombineMode, Combiner, CombinerConfig, Forwarded, KeyRows, Route, Taking, Wrote,
};
use wcol_aggregate::frame;
use wcol_aggregate::frame::Label;
use wcol_aggregate::pack::CANONICAL;
use wcol_aggregate::schema::{put_key, AggKind, AggSpec, KeyKind, Part, Schema};
use wcol_aggregate::stream::MAX_FRAME;
use wcol_aggregate::table::Batch;
use wcol_aggregate::{canonical_key_hash, key_hash};

const ROWS: usize = 200_000;
const PARTITIONS: u32 = 64;
const BATCH: usize = 8_192;
const RUNS: usize = 3;

fn schema() -> Schema {
    let spec = |kind, agg| AggSpec {
        kind,
        column: 0,
        agg,
    };
    Schema::new(
        &[KeyKind::Int; 2],
        vec![
            spec(AggKind::CountStar, Agg::Count),
            spec(AggKind::Sum, Agg::SumInt),
            spec(AggKind::Avg, Agg::SumInt),
        ],
    )
    .unwrap()
}

fn config(schema: Schema, mode: CombineMode) -> CombinerConfig {
    CombinerConfig {
        key_bytes: schema.max_key_bytes() * 32_768,
        sketch_bytes: 2 * schema.max_sketch_bytes(),
        groups: 32_768,
        partitions: PARTITIONS,
        route: Route::Group,
        frame_bytes: 32 << 10,
        schema,
        mode,
    }
}

fn partition(schema: &Schema, key: &[u8]) -> u32 {
    let hash = canonical_key_hash(schema, key);
    (((hash >> 32) * u64::from(PARTITIONS)) >> 32) as u32
}

/// Take every waiting frame into its partition's slot, as a host lends it, and keep its
/// bytes: a frame left open in a slot stays there until it closes.
fn take(c: &mut Combiner, rows: Option<&Forwarded>, slots: &mut [Vec<u8>], sink: &mut Vec<u8>) {
    while let Some(p) = c.next_partition() {
        let slot = &mut slots[p as usize];
        if let Wrote::Frame { len, .. } = c.next_frame_into(slot, rows).unwrap().unwrap() {
            sink.extend_from_slice(&slot[..len]);
        }
    }
}

fn drain(c: &mut Combiner, slots: &mut [Vec<u8>], sink: &mut Vec<u8>) {
    c.flush();
    take(c, None, slots, sink);
}

fn combiner(
    schema: &Schema,
    a: &[i64],
    b: &[i64],
    values: &[i64],
    present: &[u8],
    mode: CombineMode,
) -> (u128, usize) {
    let mut c = Combiner::new(config(schema.clone(), mode)).unwrap();
    let key_width = schema.key_fixed();
    let mut key_buf = vec![0u8; BATCH * key_width];
    let mut offsets = vec![0u32; BATCH + 1];
    let mut ids = vec![0u32; BATCH];
    // Every row kept, each a run of its own: its key's.
    let kept = vec![u32::MAX; BATCH.div_ceil(32)];
    let mut refs = vec![0u32; BATCH];
    let mut hashes = vec![0u64; BATCH];
    let mut sink = Vec::with_capacity(ROWS * 32);
    let mut slots = vec![vec![0; MAX_FRAME]; PARTITIONS as usize];
    let started = Instant::now();
    let mut row = 0;
    while row < ROWS {
        let n = (ROWS - row).min(BATCH);
        offsets[0] = 0;
        let mut canonical = [0u8; 32];
        for i in 0..n {
            let at = offsets[i] as usize;
            let parts = [Part::Int(a[row + i]), Part::Int(b[row + i])];
            let len = put_key(schema, &parts, &mut canonical).unwrap();
            hashes[i] = canonical_key_hash(schema, &canonical[..len]);
            // The combiner takes keys as its table stores them.
            let packing = schema.packing();
            let stored = packing.stored_len(&CANONICAL, &canonical[..len]);
            packing.store(&CANONICAL, &canonical[..len], &mut key_buf[at..]);
            offsets[i + 1] = (at + stored) as u32;
            refs[i] = i as u32;
        }
        c.pass(n as u64);
        if c.forwarding() {
            let span = row..row + n;
            let inputs = [
                (Input::Rows, 0i8),
                (
                    Input::Int {
                        values: IntRows::I64(&values[span.clone()]),
                        present: &present[span.clone()],
                    },
                    0,
                ),
                (
                    Input::Int {
                        values: IntRows::I64(&values[span.clone()]),
                        present: &present[span],
                    },
                    0,
                ),
            ];
            let rows = Forwarded {
                key_offsets: &offsets[..=n],
                keys: &key_buf,
                hashes: &hashes[..n],
                refs: &refs,
                inputs: &inputs,
            };
            let all: Vec<u32> = (0..n as u32).collect();
            let mut from = Some(0);
            while let Some(at) = from {
                let Taking::Forward(mut to) = c.taking() else {
                    panic!("a combiner goes back to combining");
                };
                from = to.forward(&rows, &all[at as usize..]).unwrap();
                take(&mut c, Some(&rows), &mut slots, &mut sink);
            }
        } else {
            let mut at = 0;
            while at < n {
                let Taking::Local(mut local) = c.taking() else {
                    panic!("a combiner forwards mid-batch");
                };
                let groups = local
                    .group_ids(&offsets[at..=n], &key_buf, &hashes[at..n], &mut ids[at..n])
                    .unwrap();
                let given = groups.count();
                if given == 0 {
                    drain(&mut c, &mut slots, &mut sink);
                    continue;
                }
                let span = row + at..row + at + given;
                let inputs = [
                    (Input::Rows, 0i8),
                    (
                        Input::Int {
                            values: IntRows::I64(&values[span.clone()]),
                            present: &present[span.clone()],
                        },
                        0,
                    ),
                    (
                        Input::Int {
                            values: IntRows::I64(&values[span]),
                            present: &present[row + at..row + at + given],
                        },
                        0,
                    ),
                ];
                let rows = KeyRows {
                    heads: &refs[..given],
                    kept: &kept,
                    start: 0,
                    end: given,
                };
                groups.update(rows, &inputs).unwrap();
                at += given;
                if at < n {
                    drain(&mut c, &mut slots, &mut sink);
                }
            }
        }
        row += n;
    }
    drain(&mut c, &mut slots, &mut sink);
    (started.elapsed().as_nanos(), sink.len())
}

fn forward(
    schema: &Schema,
    a: &[i64],
    b: &[i64],
    values: &[i64],
    _present: &[u8],
) -> (u128, usize) {
    let key_width = schema.key_fixed();
    let rw = schema.row_words();
    let cap = 256;
    let mut offsets = vec![vec![0u32; cap + 1]; PARTITIONS as usize];
    let mut keys = vec![vec![0u8; cap * key_width]; PARTITIONS as usize];
    let mut rows = vec![vec![0u64; cap * rw]; PARTITIONS as usize];
    let mut filled = vec![0usize; PARTITIONS as usize];
    let mut frame = vec![0u8; MAX_FRAME];
    let mut sink = Vec::with_capacity(ROWS * 32);
    let mut encoded = |p: usize,
                       offsets: &mut [Vec<u32>],
                       keys: &mut [Vec<u8>],
                       rows: &mut [Vec<u64>],
                       filled: &mut [usize]| {
        let n = filled[p];
        if n == 0 {
            return;
        }
        let hashes: Vec<u64> = offsets[p][..=n]
            .windows(2)
            .map(|w| key_hash(schema, &keys[p][w[0] as usize..w[1] as usize]))
            .collect();
        let batch = Batch {
            key_offsets: &offsets[p][..=n],
            keys: &keys[p],
            hashes: &hashes,
            rows: &rows[p][..n * rw],
            sketches: &[],
        };
        let len = frame::encode(&mut frame, schema, Label::NONE, n as u64, batch);
        sink.extend_from_slice(&frame[..len]);
        filled[p] = 0;
        offsets[p][0] = 0;
    };
    let started = Instant::now();
    let mut tmp = [0u8; 32];
    for i in 0..ROWS {
        let len = put_key(schema, &[Part::Int(a[i]), Part::Int(b[i])], &mut tmp).unwrap();
        let p = partition(schema, &tmp[..len]) as usize;
        if filled[p] == cap {
            encoded(p, &mut offsets, &mut keys, &mut rows, &mut filled);
        }
        let n = filled[p];
        let at = offsets[p][n] as usize;
        // As the schema's tables store it: what a frame carries.
        let packing = schema.packing();
        packing.store(&CANONICAL, &tmp[..len], &mut keys[p][at..]);
        offsets[p][n + 1] = (at + packing.stored_len(&CANONICAL, &tmp[..len])) as u32;
        let row = &mut rows[p][n * rw..][..rw];
        row.fill(0);
        write(Agg::Count, &mut row[0..1], State::Count(1)).unwrap();
        write(
            Agg::SumInt,
            &mut row[1..4],
            State::Int {
                count: 1,
                value: i128::from(values[i]),
            },
        )
        .unwrap();
        write(
            Agg::SumInt,
            &mut row[4..7],
            State::Int {
                count: 1,
                value: i128::from(values[i]),
            },
        )
        .unwrap();
        filled[p] = n + 1;
    }
    for p in 0..PARTITIONS as usize {
        encoded(p, &mut offsets, &mut keys, &mut rows, &mut filled);
    }
    (started.elapsed().as_nanos(), sink.len())
}

fn fastest(mut f: impl FnMut() -> (u128, usize)) -> (f64, usize) {
    let mut best = u128::MAX;
    let mut bytes = 0;
    for _ in 0..RUNS {
        let (ns, n) = f();
        if ns < best {
            (best, bytes) = (ns, n);
        }
    }
    (best as f64 / 1e6, bytes)
}

fn main() {
    let schema = schema();
    let present = vec![1u8; ROWS];
    println!("Q32-shaped combine, {ROWS} rows, {PARTITIONS} partitions, fastest of {RUNS} (ms)");
    println!(
        "{:>10} {:>8} {:>10} {:>10} {:>10} {:>8} {:>10}",
        "groups", "rows/g", "local", "forward", "direct", "fwd/loc", "dir/loc"
    );
    for distinct in [1usize, 10, 100, 1_000, 10_000, ROWS / 10, ROWS] {
        let a: Vec<i64> = (0..ROWS as i64).map(|i| i % distinct as i64).collect();
        let b: Vec<i64> = (0..ROWS as i64)
            .map(|i| (i / 7) % distinct as i64)
            .collect();
        let values: Vec<i64> = (0..ROWS as i64).collect();
        let (local_ms, _) = fastest(|| {
            combiner(
                &schema,
                &a,
                &b,
                &values,
                &present,
                CombineMode::LocalAggregate,
            )
        });
        let (forward_ms, _) = fastest(|| {
            combiner(
                &schema,
                &a,
                &b,
                &values,
                &present,
                CombineMode::PartitionForward,
            )
        });
        let (direct_ms, _) = fastest(|| forward(&schema, &a, &b, &values, &present));
        println!(
            "{:>10} {:>8.2} {:>10.1} {:>10.1} {:>10.1} {:>8.2} {:>8.2}",
            distinct,
            ROWS as f64 / distinct as f64,
            local_ms,
            forward_ms,
            direct_ms,
            forward_ms / local_ms,
            direct_ms / local_ms,
        );
    }
}
