//! Replay combiner partial frames into the reducer with no scanner.
//!
//! `cargo run --release -p wcol-aggregate --example replay`
//!
//! Builds one-row partials, packs them into V2PF frames, and drives [`Reducer::step`] the
//! same way the stream pool does. Prints the time each case takes and what the reducer counted:
//! for where in it the time goes, run it under a profiler.
//!
//! `ROWS` (default 200000) scales every case. Hash-on-wire and borrowed decode are not
//! options yet: every case recomputes `hash_key` and materializes state words.

// Shared with bench and wasm_mem, which use the rest of it.
#[expect(dead_code, reason = "only a part of it is used here")]
#[path = "common/host.rs"]
mod host;

use std::env;
use std::time::Instant;

use wcol_aggregate::agg;
use wcol_aggregate::agg::{write, Agg, State};
use wcol_aggregate::frame;
use wcol_aggregate::frame::Label;
use wcol_aggregate::pack::CANONICAL;
use wcol_aggregate::schema::{put_key, AggKind, AggSpec, KeyKind, Part, Schema};
use wcol_aggregate::stream::{write_header, FrameKind, HEADER_BYTES, MAX_FRAME};
use wcol_aggregate::table::Batch;
use wcol_aggregate::{Cut, Limit, ReduceStats};

const RUNS: usize = 3;

#[derive(Clone, Copy)]
enum Keys {
    Int1,
    Int2,
    StringInt,
}

#[derive(Clone, Copy)]
struct Case {
    name: &'static str,
    key: Keys,
    /// Distinct keys. `rows / distinct` is the mean rows per group.
    distinct: usize,
    /// Rows packed into each Partial frame. 0 means as many as a payload holds.
    rows_per_frame: usize,
    /// Open the table at this many groups (growth when below `distinct`).
    start_groups: usize,
}

fn schema(key: Keys) -> Schema {
    let spec = |kind, agg| AggSpec {
        kind,
        column: 0,
        agg,
    };
    let aggs = vec![
        spec(AggKind::CountStar, Agg::Count),
        spec(AggKind::Sum, Agg::SumInt),
        spec(AggKind::Avg, Agg::SumInt),
    ];
    match key {
        Keys::Int1 => Schema::new(&[KeyKind::Int], aggs),
        Keys::Int2 => Schema::new(&[KeyKind::Int; 2], aggs),
        Keys::StringInt => Schema::new(&[KeyKind::String, KeyKind::Int], aggs),
    }
    .unwrap()
}

fn pack(schema: &Schema, rows: usize, distinct: usize, per: usize) -> Vec<u8> {
    let rw = schema.row_words();
    let max_key = schema.max_key_bytes();
    let mut key_buf = vec![0u8; rows * max_key];
    let mut canonical = vec![0u8; max_key];
    let mut offsets = vec![0u32; rows + 1];
    let mut states = vec![0u64; rows * rw];
    let mut klen = 0u32;
    let mut word = [0u8; 16];
    for i in 0..rows {
        let k = (i % distinct) as i64;
        let parts: [Part; 2] = match schema.key_parts() {
            1 => [Part::Int(k), Part::Null],
            _ if schema.string_parts() > 0 => {
                word[..8].copy_from_slice(&k.to_le_bytes());
                [Part::Bytes(&word[..8 + (k as usize % 8)]), Part::Int(k)]
            }
            _ => [Part::Int(k), Part::Int(k.wrapping_mul(0x9e37))],
        };
        let len = match schema.key_parts() {
            1 => put_key(schema, &parts[..1], &mut canonical),
            _ => put_key(schema, &parts, &mut canonical),
        }
        .unwrap();
        // As the schema's tables store it: what a frame carries.
        let packing = schema.packing();
        packing.store(&CANONICAL, &canonical[..len], &mut key_buf[klen as usize..]);
        offsets[i] = klen;
        klen += packing.stored_len(&CANONICAL, &canonical[..len]) as u32;
        let row = &mut states[i * rw..][..rw];
        for ((agg, span), state) in agg::spans(schema.aggs()).zip([
            State::Count(1),
            State::Int {
                count: 1,
                value: k.into(),
            },
            State::Int {
                count: 1,
                value: (i as i64).into(),
            },
        ]) {
            write(agg, &mut row[span], state).unwrap();
        }
    }
    offsets[rows] = klen;

    let payload = MAX_FRAME - HEADER_BYTES;
    let fit = frame::max_rows(schema, payload).max(1);
    let per = if per == 0 { fit } else { per.min(fit) };
    let mut out = Vec::with_capacity(rows * 40);
    let mut buf = vec![0u8; MAX_FRAME];
    let mut at = 0;
    while at < rows {
        let n = (rows - at).min(per);
        let start = offsets[at];
        let mut local = vec![0u32; n + 1];
        for i in 0..=n {
            local[i] = offsets[at + i] - start;
        }
        let keys = &key_buf[start as usize..offsets[at + n] as usize];
        let hashes: Vec<u64> = local
            .windows(2)
            .map(|w| {
                let key = &keys[w[0] as usize..w[1] as usize];
                wcol_aggregate::key_hash(schema, key)
            })
            .collect();
        let batch = Batch {
            key_offsets: &local,
            keys,
            hashes: &hashes,
            rows: &states[at * rw..(at + n) * rw],
            sketches: &[],
        };
        let len = frame::encode(&mut buf, schema, Label::NONE, n as u64, batch);
        out.extend_from_slice(&buf[..len]);
        at += n;
    }
    let mut end = [0u8; HEADER_BYTES];
    write_header(&mut end, FrameKind::End, 0);
    out.extend_from_slice(&end);
    out
}

fn print_stats(label: &str, wall_ms: f64, s: ReduceStats) {
    println!(
        "{label:<28} wall {wall_ms:>7.1}  frames {} new {} old {}",
        s.taken.frames, s.new_groups, s.old_groups,
    );
}

fn main() {
    let rows = env::var("ROWS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(200_000usize);
    println!("replay: {rows} rows, {RUNS} runs (ms, fastest wall)");

    let cases = [
        Case {
            name: "q32 unique tight",
            key: Keys::Int2,
            distinct: rows,
            rows_per_frame: 0,
            start_groups: rows,
        },
        Case {
            name: "q32 unique ~512/fr",
            key: Keys::Int2,
            distinct: rows,
            rows_per_frame: 512,
            start_groups: rows,
        },
        Case {
            name: "q32 unique leftover",
            key: Keys::Int2,
            distinct: rows,
            rows_per_frame: 8,
            start_groups: rows,
        },
        Case {
            name: "20 rows/group tight",
            key: Keys::Int2,
            distinct: (rows / 20).max(1),
            rows_per_frame: 0,
            start_groups: (rows / 20).max(1),
        },
        Case {
            name: "1 group tight",
            key: Keys::Int2,
            distinct: 1,
            rows_per_frame: 0,
            start_groups: 1,
        },
        Case {
            name: "q32 unique grow-4k",
            key: Keys::Int2,
            distinct: rows,
            rows_per_frame: 512,
            start_groups: 4096,
        },
        Case {
            name: "int1 unique ~512/fr",
            key: Keys::Int1,
            distinct: rows,
            rows_per_frame: 512,
            start_groups: rows,
        },
        Case {
            name: "string unique ~512/fr",
            key: Keys::StringInt,
            distinct: rows,
            rows_per_frame: 512,
            start_groups: rows,
        },
    ];

    for case in cases {
        let s = schema(case.key);
        let bytes = pack(&s, rows, case.distinct, case.rows_per_frame);
        let groups = case.start_groups.max(1);
        let mut config = host::config(s, 1, groups.max(case.distinct).max(1));
        config.start_groups = groups.min(config.groups);
        config.groups = config.groups.max(case.distinct).max(1);
        let (wall, stats) = time_run(&bytes, config);
        print_stats(case.name, wall, stats);
    }

    let s = schema(Keys::Int2);
    let unique = pack(&s, rows, rows, 512);
    println!("--- start_groups (unique, ~512/fr, growth 2x) ---");
    for start in [4096, 8192, 16_384, 32_768, rows] {
        let mut config = host::config(s.clone(), 1, rows);
        config.start_groups = start.min(config.groups);
        let (wall, stats) = time_run(&unique, config);
        print_stats(&format!("start {start}"), wall, stats);
    }
    println!("--- LIMIT (unique, pre-sized, COUNT DESC) ---");
    for keep in [0u64, 10, 100, 1000] {
        let mut config = host::config(s.clone(), 1, rows);
        config.start_groups = rows;
        if keep > 0 {
            config.limit = Limit {
                skip: 0,
                fetch: Some(keep),
                cut: Cut::Rank(0),
                ties: Vec::new(),
                having: None,
            };
        }
        let (wall, stats) = time_run(&unique, config);
        print_stats(&format!("limit {keep}"), wall, stats);
    }
}

fn time_run(bytes: &[u8], config: wcol_aggregate::Config) -> (f64, ReduceStats) {
    let mut best_wall = f64::MAX;
    let mut best_stats = ReduceStats::default();
    for _ in 0..RUNS {
        let started = Instant::now();
        let (_out, _host, stats) = host::run_full(&[bytes.to_vec()], config.clone());
        let wall = started.elapsed().as_secs_f64() * 1e3;
        if wall < best_wall {
            best_wall = wall;
            best_stats = stats;
        }
    }
    (best_wall, best_stats)
}
