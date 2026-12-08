//! Batch upsert kernels and index load-factor sweep.
//!
//! `cargo run --release -p wcol-reducer-v2 --example upsert`
//!
//! `ROWS` (default 262144) is the unique-key batch size.

fn main() {
    wcol_reducer_v2::upsert_bench::run();
}
