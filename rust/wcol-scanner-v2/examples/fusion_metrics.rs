//! Three-way fused-filter comparison: materialize+filter, per-row bitmap, word-level bitmap.
//!
//! ```text
//! cargo run --release -p wcol-scanner-v2 --example fusion_metrics
//! ```

use std::hint::black_box;
use std::time::Instant;

use wcol_predicate::integer::IntPred;
use wcol_predicate::mask::{full_mask, retain};
use wcol_scanner_v2::decode::plain;
use wcol_scanner_v2::predicate;
use wcol_scanner_v2::selection::Selection;

const N: usize = 1 << 16;
const SLICE: usize = 4096;
const WARMUP: u32 = 20;
const RUNS: u32 = 200;

fn plain_bytes(n: usize) -> Vec<u8> {
    (0..n as i32).flat_map(|v| v.to_le_bytes()).collect()
}

fn ns_per_row(label: &str, mut body: impl FnMut()) {
    for _ in 0..WARMUP {
        body();
    }
    let started = Instant::now();
    for _ in 0..RUNS {
        body();
    }
    let ns = started.elapsed().as_nanos() as f64 / f64::from(RUNS);
    let cycles = elapsed_cycles(WARMUP, RUNS, &mut body);
    println!(
        "{label:<28} {:>8.2} ns/iter  {:>6.3} ns/row  {:>7.2} cycles/row",
        ns,
        ns / N as f64,
        cycles / N as f64,
    );
}

fn elapsed_cycles(warmup: u32, runs: u32, body: &mut impl FnMut()) -> f64 {
    for _ in 0..warmup {
        body();
    }
    let start = cnt();
    for _ in 0..runs {
        body();
    }
    let end = cnt();
    (end.saturating_sub(start)) as f64 / f64::from(runs)
}

#[cfg(target_arch = "aarch64")]
fn cnt() -> u64 {
    let t: u64;
    unsafe {
        core::arch::asm!(
            "mrs {0}, cntvct_el0",
            out(reg) t,
            options(nomem, nostack, preserves_flags)
        );
    }
    t
}

#[cfg(not(target_arch = "aarch64"))]
fn cnt() -> u64 {
    Instant::now().elapsed().as_nanos() as u64
}

fn main() {
    let bytes = plain_bytes(N);
    let target = 1000i64;
    println!("N={N} SLICE={SLICE} runs={RUNS} (cntvct_el0 is the virtual timer, not retired instructions)");

    ns_per_row("materialize_then_filter", || {
        let mut values = vec![0i64; SLICE];
        let present = vec![1u8; SLICE];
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
            let word0 = s * (SLICE / 32);
            retain(&mut mask[word0..word0 + SLICE / 32], |row| {
                present[row] != 0 && pred.test(values[row])
            });
        }
        black_box(&mask);
    });

    ns_per_row("fused_per_row", || {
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

    ns_per_row("fused_word", || {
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
}
