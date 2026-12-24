//! Selection mask operations.

use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use wcol_predicate::mask;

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

criterion_group!(benches, bench_mask);
criterion_main!(benches);
