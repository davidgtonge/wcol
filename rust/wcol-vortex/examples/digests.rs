//! Prints a digest of every column of a Vortex file, to compare with those DuckDB gives for the
//! same rows in Parquet (`tests/fixtures/make.py digests`). A column that is not read prints why.
//!
//!     cargo run --release -p wcol-vortex --example digests -- file.vortex

#![warn(clippy::unwrap_used)]

#[path = "../tests/support/mod.rs"]
mod support;

use support::{footer, scan, Run};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let path = std::env::args().nth(1).ok_or("give a Vortex file")?;
    let file = std::fs::read(path)?;
    for (i, column) in footer(&file, 1 << 16)?.columns.iter().enumerate() {
        match scan(&file, &[i], &Run::default()) {
            Ok(digests) => println!("{}", digests[0].line()),
            Err(error) => println!("{}\t{error}", column.name()),
        }
    }
    Ok(())
}
