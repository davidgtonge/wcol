//! Like-for-like fusion benches. Save a baseline before decoder changes:
//!
//! ```text
//! cargo bench -p wcol-scanner-v2 --bench fusion -- --save-baseline fusion_pre_refactor
//! cargo bench -p wcol-scanner-v2 --bench fusion -- --baseline fusion_pre_refactor
//! ```
//!
//! Smoke: `WCOL_BENCH_SMOKE=1` (small sample). Run on AC power, Low Power Mode off.
//!
//! Wasm size: `cargo +stable build --release -p wcol-scanner-v2 --example fusion_kernels --target wasm32-unknown-unknown`
//! then `wc -c target/wasm32-unknown-unknown/release/examples/fusion_kernels.wasm`. That binary
//! contains the monomorphized fused loops, not `size_of::<PageKernel>()`.

use std::env;

use criterion::{black_box, criterion_group, criterion_main, Criterion, Throughput};
use wcol_predicate::batch::{ColView, CompiledPredicate, Filter};
use wcol_predicate::integer::IntPred;
use wcol_predicate::mask::{and_values, full_mask, retain};
use wcol_scanner_v2::decode::plain;
use wcol_scanner_v2::predicate;
use wcol_scanner_v2::selection::Selection;

const N: usize = 1 << 16;
const SLICE: usize = 4096;

fn plain_bytes(n: usize) -> Vec<u8> {
    (0..n as i32).flat_map(|v| v.to_le_bytes()).collect()
}

fn sample_size() -> usize {
    if env::var("WCOL_BENCH_SMOKE").is_ok() {
        10
    } else {
        50
    }
}

fn decode_only(c: &mut Criterion) {
    let bytes = plain_bytes(N);
    let mut group = c.benchmark_group("decode_only");
    group.sample_size(sample_size());
    group.throughput(Throughput::Elements(N as u64));
    group.bench_function("plain_i32_store", |b| {
        let mut out = vec![0i32; N];
        b.iter(|| {
            let mut at = 0;
            for s in 0..N / SLICE {
                let dest = &mut out[s * SLICE..(s + 1) * SLICE];
                let mut i = 0;
                plain::i32(&bytes, &mut at, bytes.len(), SLICE, |v| {
                    dest[i] = v;
                    i += 1;
                })
                .unwrap();
            }
            black_box(&out);
        });
    });
    group.bench_function("plain_i32_xor", |b| {
        b.iter(|| {
            let mut at = 0;
            let mut sink = 0i32;
            for _ in 0..N / SLICE {
                plain::i32(&bytes, &mut at, bytes.len(), SLICE, |v| sink ^= v).unwrap();
            }
            black_box(sink);
        });
    });
    group.finish();
}

/// Hand-written fused loop: no generic consumer, no `FnMut`. Word-level mask writes.
fn manual_plain_i32_gt(bytes: &[u8], target: i64, mask: &mut [u32]) {
    let mut word = 0usize;
    let mut local = [0i32; 32];
    let mut n = 0usize;
    for chunk in bytes.chunks_exact(4) {
        let mut le = [0u8; 4];
        le.copy_from_slice(chunk);
        local[n] = i32::from_le_bytes(le);
        n += 1;
        if n == 32 {
            and_values(&mut mask[word..], 0, &local, |v| i64::from(v) > target);
            word += 1;
            n = 0;
        }
    }
    if n != 0 {
        and_values(&mut mask[word..], 0, &local[..n], |v| i64::from(v) > target);
    }
}

fn manual_fused_filter(c: &mut Criterion) {
    let bytes = plain_bytes(N);
    let target = 1000i64;
    let mut group = c.benchmark_group("fused_decode_filter");
    group.sample_size(sample_size());
    group.throughput(Throughput::Elements(N as u64));
    group.bench_function("plain_i32_gt_manual", |b| {
        b.iter(|| {
            let mut mask = full_mask(N);
            manual_plain_i32_gt(&bytes, target, &mut mask);
            black_box(&mask);
        });
    });
    group.finish();
}

fn decode_materialize_filter(c: &mut Criterion) {
    let bytes = plain_bytes(N);
    let target = 1000i64;
    let mut group = c.benchmark_group("decode_materialize_filter");
    group.sample_size(sample_size());
    group.throughput(Throughput::Elements(N as u64));
    group.bench_function("plain_i32_gt", |b| {
        let mut values = vec![0i64; SLICE];
        let present = vec![1u8; SLICE];
        b.iter(|| {
            let mut at = 0;
            let mut mask = full_mask(N);
            let pred = IntPred::Range {
                lo: target + 1,
                hi: i64::MAX,
            };
            for s in 0..N / SLICE {
                let mut i = 0;
                plain::i32(&bytes, &mut at, bytes.len(), SLICE, |v| {
                    values[i] = i64::from(v);
                    i += 1;
                })
                .unwrap();
                let view = ColView::I64 {
                    values: &values,
                    nulls: &present,
                };
                let cols = vec![Some(view)];
                let filter = Filter {
                    column: 0,
                    pred: CompiledPredicate::Int {
                        pred: pred.clone(),
                        negated: false,
                    },
                };
                let word0 = s * (SLICE / 32);
                retain(&mut mask[word0..word0 + SLICE / 32], |row| {
                    present[row] != 0 && pred.test(values[row])
                });
                black_box(&filter);
                black_box(&cols);
            }
            black_box(&mask);
        });
    });
    group.finish();
}

fn fused_decode_filter(c: &mut Criterion) {
    let bytes = plain_bytes(N);
    let target = 1000i64;
    let mut group = c.benchmark_group("fused_decode_filter");
    group.sample_size(sample_size());
    group.throughput(Throughput::Elements(N as u64));
    group.bench_function("plain_i32_gt_per_row", |b| {
        b.iter(|| {
            let mut at = 0;
            let mut mask = Selection::all(N);
            for s in 0..N / SLICE {
                let base = s * SLICE;
                plain::i32_required(&bytes, &mut at, bytes.len(), SLICE, |row, v| {
                    predicate::retain_gt_dense(&mut mask, base + row, v, target);
                })
                .unwrap();
            }
            black_box(&mask.words);
        });
    });
    group.bench_function("plain_i32_gt_words", |b| {
        b.iter(|| {
            let mut at = 0;
            let mut mask = Selection::all(N);
            for s in 0..N / SLICE {
                let mut row = s * SLICE;
                plain::i32_blocks(&bytes, &mut at, bytes.len(), SLICE, 32, |chunk| {
                    predicate::and_gt_i32(&mut mask, row, chunk, target);
                    row += chunk.len();
                })
                .unwrap();
            }
            black_box(&mask.words);
        });
    });
    group.bench_function("plain_i32_gt_direct", |b| {
        b.iter(|| {
            let mut at = 0;
            let mut mask = Selection::all(N);
            for s in 0..N / SLICE {
                let mut row = s * SLICE;
                plain::i32_plain_blocks(&bytes, &mut at, bytes.len(), SLICE, |chunk| {
                    predicate::and_gt_i32_plain(&mut mask, row, chunk, target);
                    row += chunk.len() / 4;
                })
                .unwrap();
            }
            black_box(&mask.words);
        });
    });
    group.finish();
}

fn fused_decode_materialize_filter(c: &mut Criterion) {
    let bytes = plain_bytes(N);
    let target = 1000i64;
    let mut group = c.benchmark_group("fused_decode_materialize_filter");
    group.sample_size(sample_size());
    group.throughput(Throughput::Elements(N as u64));
    group.bench_function("plain_i32_gt", |b| {
        let mut values = vec![0i64; N];
        b.iter(|| {
            let mut at = 0;
            let mut mask = Selection::all(N);
            for s in 0..N / SLICE {
                let mut row = s * SLICE;
                plain::i32_blocks(&bytes, &mut at, bytes.len(), SLICE, 32, |chunk| {
                    for (i, &v) in chunk.iter().enumerate() {
                        values[row + i] = i64::from(v);
                    }
                    predicate::and_gt_i32(&mut mask, row, chunk, target);
                    row += chunk.len();
                })
                .unwrap();
            }
            black_box((&mask.words, &values));
        });
    });
    group.finish();
}

fn fused_int64_and_blocks(c: &mut Criterion) {
    let bytes: Vec<u8> = (0..N as i64).flat_map(|v| v.to_le_bytes()).collect();
    let target = 1000i64;
    let mut group = c.benchmark_group("fused_decode_filter");
    group.sample_size(sample_size());
    group.throughput(Throughput::Elements(N as u64));
    group.bench_function("plain_i64_gt", |b| {
        b.iter(|| {
            let mut at = 0;
            let mut mask = Selection::all(N);
            for s in 0..N / SLICE {
                let mut row = s * SLICE;
                plain::i64_blocks(&bytes, &mut at, bytes.len(), SLICE, 32, |chunk| {
                    predicate::and_gt_i64(&mut mask, row, chunk, target);
                    row += chunk.len();
                })
                .unwrap();
            }
            black_box(&mask.words);
        });
    });
    group.finish();
}

fn scratch_and_ipc(c: &mut Criterion) {
    let bytes = plain_bytes(N);
    let mut group = c.benchmark_group("scratch_ipc");
    group.sample_size(sample_size());
    group.throughput(Throughput::Bytes(
        (N * 4 + wcol_predicate::mask::words_for(N) * 4) as u64,
    ));
    group.bench_function("mask_words_plus_plain_i32", |b| {
        let mut values = vec![0i32; SLICE];
        b.iter(|| {
            let mut at = 0;
            let mut mask = Selection::all(N);
            let mut scratch = 0usize;
            for s in 0..N / SLICE {
                let mut i = 0;
                plain::i32_blocks(&bytes, &mut at, bytes.len(), SLICE, 128, |chunk| {
                    scratch = scratch.wrapping_add(chunk.len() * 4);
                    for &v in chunk {
                        values[i] = v;
                        i += 1;
                    }
                })
                .unwrap();
                let base = s * SLICE;
                for (row, &v) in values.iter().enumerate() {
                    predicate::retain_gt_dense(&mut mask, base + row, v, 1000);
                }
            }
            black_box((scratch, mask.words.len() * 4, &mask.words));
        });
    });
    group.finish();
}

fn benches(c: &mut Criterion) {
    decode_only(c);
    decode_materialize_filter(c);
    fused_decode_filter(c);
    manual_fused_filter(c);
    fused_decode_materialize_filter(c);
    fused_int64_and_blocks(c);
    scratch_and_ipc(c);
}

criterion_group!(fusion, benches);
criterion_main!(fusion);
