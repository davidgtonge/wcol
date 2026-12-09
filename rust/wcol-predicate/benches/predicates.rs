//! Scalar vs portable SIMD predicate kernels (INT32 + validity, this slice).

use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use wcol_predicate::mask;
use wcol_predicate::simd;

fn fill_i32(n: usize, stride: i32) -> Vec<i32> {
    (0..n as i32).map(|i| i.wrapping_mul(stride)).collect()
}

fn xor_eq_scalar(values: &[i32], target: i32) -> u32 {
    values.chunks(32).fold(0u32, |bits, chunk| {
        bits ^ simd::i32_eq_scalar(chunk, target)
    })
}

fn xor_eq_word(values: &[i32], target: i32) -> u32 {
    values.chunks_exact(32).fold(0u32, |bits, chunk| {
        bits ^ simd::i32_eq(chunk.try_into().unwrap(), target)
    })
}

fn xor_gt_word(values: &[i32], target: i32) -> u32 {
    values.chunks_exact(32).fold(0u32, |bits, chunk| {
        bits ^ simd::i32_gt(chunk.try_into().unwrap(), target)
    })
}

fn xor_range_word(values: &[i32], lo: i32, hi: i32) -> u32 {
    values.chunks_exact(32).fold(0u32, |bits, chunk| {
        bits ^ simd::i32_range(chunk.try_into().unwrap(), lo, hi)
    })
}

fn xor_valid(nulls: &[u8]) -> u32 {
    nulls.chunks_exact(32).fold(0u32, |bits, chunk| {
        bits ^ simd::valid_u8x32(chunk.try_into().unwrap())
    })
}

fn bench_i32(c: &mut Criterion) {
    let mut g = c.benchmark_group("i32");
    for &n in &[32usize, 256, 4_096, 65_536] {
        g.throughput(Throughput::Elements(n as u64));
        let sequential = fill_i32(n, 1);
        let random = fill_i32(n, 1103515245u32 as i32);
        g.bench_with_input(
            BenchmarkId::new("eq_scalar", n),
            &sequential,
            |b, values| {
                b.iter(|| {
                    let values = black_box(values);
                    let target = black_box(100);
                    black_box(xor_eq_scalar(values, target))
                })
            },
        );
        g.bench_with_input(BenchmarkId::new("eq_word", n), &sequential, |b, values| {
            b.iter(|| {
                let values = black_box(values);
                let target = black_box(100);
                black_box(xor_eq_word(values, target))
            })
        });
        g.bench_with_input(BenchmarkId::new("gt_50pct", n), &sequential, |b, values| {
            b.iter(|| {
                let values = black_box(values);
                let target = black_box((n as i32) / 2);
                black_box(xor_gt_word(values, target))
            })
        });
        g.bench_with_input(BenchmarkId::new("range", n), &sequential, |b, values| {
            b.iter(|| {
                let values = black_box(values);
                black_box(xor_range_word(values, black_box(10), black_box(20)))
            })
        });
        g.bench_with_input(BenchmarkId::new("eq_random", n), &random, |b, values| {
            b.iter(|| {
                let values = black_box(values);
                black_box(xor_eq_word(values, black_box(0)))
            })
        });
        let plain: Vec<u8> = sequential.iter().flat_map(|v| v.to_le_bytes()).collect();
        g.bench_with_input(BenchmarkId::new("eq_plain", n), &plain, |b, bytes| {
            b.iter(|| {
                let bytes = black_box(bytes);
                let target = black_box(100);
                let bits = bytes
                    .chunks(128)
                    .fold(0u32, |bits, chunk| bits ^ simd::i32_eq_plain(chunk, target));
                black_box(bits)
            })
        });
    }
    g.finish();
}

fn bench_widths(c: &mut Criterion) {
    #[cfg(feature = "simd")]
    {
        let mut g = c.benchmark_group("i32_width");
        let values: [i32; 32] = core::array::from_fn(|i| i as i32);
        g.throughput(Throughput::Elements(32));
        g.bench_function("lanes4", |b| {
            b.iter(|| black_box(simd::i32_eq_lanes::<4>(black_box(&values), black_box(16))))
        });
        g.bench_function("lanes8", |b| {
            b.iter(|| black_box(simd::i32_eq_lanes::<8>(black_box(&values), black_box(16))))
        });
        g.bench_function("lanes16", |b| {
            b.iter(|| black_box(simd::i32_eq_lanes::<16>(black_box(&values), black_box(16))))
        });
        g.bench_function("lanes32", |b| {
            b.iter(|| black_box(simd::i32_eq_lanes::<32>(black_box(&values), black_box(16))))
        });
        g.finish();
    }
    #[cfg(not(feature = "simd"))]
    {
        let _ = c;
    }
}

fn bench_validity(c: &mut Criterion) {
    let mut g = c.benchmark_group("validity");
    for &n in &[32usize, 256, 4_096, 65_536] {
        g.throughput(Throughput::Elements(n as u64));
        let mut nulls = vec![1u8; n];
        for i in (0..n).step_by(17) {
            nulls[i] = 0;
        }
        g.bench_with_input(BenchmarkId::new("valid_word", n), &nulls, |b, nulls| {
            b.iter(|| black_box(xor_valid(nulls)))
        });
        g.bench_with_input(BenchmarkId::new("all_valid", n), &nulls, |b, nulls| {
            b.iter(|| black_box(mask::all_valid(nulls, n)))
        });
    }
    g.finish();
}

fn bench_mask(c: &mut Criterion) {
    let mut g = c.benchmark_group("mask");
    for &n in &[32usize, 256, 4_096, 65_536] {
        g.throughput(Throughput::Elements(n as u64));
        let full = wcol_data::mask::full_mask(n);
        let empty = vec![0u32; wcol_data::mask::words_for(n)];
        let mut sparse = wcol_data::mask::full_mask(n);
        mask::retain(&mut sparse, |row| row % 17 == 0);
        g.bench_with_input(BenchmarkId::new("count_full", n), &full, |b, mask| {
            b.iter(|| black_box(wcol_data::mask::count(mask)))
        });
        g.bench_with_input(BenchmarkId::new("count_sparse", n), &sparse, |b, mask| {
            b.iter(|| black_box(wcol_data::mask::count(mask)))
        });
        g.bench_with_input(BenchmarkId::new("is_zero_full", n), &full, |b, mask| {
            b.iter(|| black_box(wcol_data::mask::is_zero(mask)))
        });
        g.bench_with_input(BenchmarkId::new("is_zero_empty", n), &empty, |b, mask| {
            b.iter(|| black_box(wcol_data::mask::is_zero(mask)))
        });
    }
    g.finish();
}

criterion_group!(benches, bench_i32, bench_widths, bench_validity, bench_mask);
criterion_main!(benches);
