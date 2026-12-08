//! Shared integer fold: time should stay ~constant as the number of derived aggregates grows.

use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion, Throughput};
use wcol_engine_v2::scan_task::take_keyless_offset_sums;

const ROWS: usize = 500_000;

fn values() -> Vec<i64> {
    (0..ROWS as i64)
        .map(|i| i.wrapping_mul(1103515245))
        .collect()
}

fn bench_keyless_fold(c: &mut Criterion) {
    let values = values();
    let mut group = c.benchmark_group("keyless_fold");
    group.throughput(Throughput::Elements(ROWS as u64));
    for n_aggs in [1usize, 10, 90, 1_000] {
        group.bench_with_input(BenchmarkId::from_parameter(n_aggs), &n_aggs, |b, &n| {
            b.iter(|| {
                take_keyless_offset_sums(black_box(n), black_box(&values)).unwrap();
            })
        });
    }
    group.finish();
}

criterion_group!(benches, bench_keyless_fold);
criterion_main!(benches);
