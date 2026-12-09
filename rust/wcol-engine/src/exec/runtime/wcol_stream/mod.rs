//! A native operator driver and WCS edge helpers (operator bodies live in `ops/`).

mod drive;

pub use drive::{drive_operator, row_batches};
