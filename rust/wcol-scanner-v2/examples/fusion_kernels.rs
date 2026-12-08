//! Pull fused decode+filter kernels into a binary so Wasm size includes their
//! monomorphizations, not `size_of::<PageKernel>()`.
//!
//! ```text
//! cargo +stable build --release -p wcol-scanner-v2 --example fusion_kernels --target wasm32-unknown-unknown
//! wc -c target/wasm32-unknown-unknown/release/examples/fusion_kernels.wasm
//!
//! Measured 2026-12-07 (workspace `release`: fat LTO, strip): 11_827 bytes. That is the
//! monomorphized INT32/INT64 fused loops plus Wasm glue, after dead-code elimination.
//! ```

use std::hint::black_box;

use wcol_scanner_v2::decode::plain;
use wcol_scanner_v2::predicate;
use wcol_scanner_v2::selection::Selection;

fn main() {
    let n = 4096usize;
    let bytes: Vec<u8> = (0..n as i32).flat_map(|v| v.to_le_bytes()).collect();
    let mut at = 0;
    let mut mask = Selection::all(n);
    let mut values = vec![0i64; n];
    plain::i32_required(&bytes, &mut at, bytes.len(), n, |row, v| {
        values[row] = i64::from(v);
        predicate::retain_gt_dense(&mut mask, row, v, 1000);
    })
    .unwrap();
    at = 0;
    let bytes64: Vec<u8> = (0..n as i64).flat_map(|v| v.to_le_bytes()).collect();
    plain::i64_required(&bytes64, &mut at, bytes64.len(), n, |row, v| {
        predicate::retain_gt_i64_dense(&mut mask, row, v, 1000);
    })
    .unwrap();
    black_box((&mask.words, &values));
}
