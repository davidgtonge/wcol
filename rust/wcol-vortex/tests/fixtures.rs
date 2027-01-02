//! Every column of every fixture reads as DuckDB reads the same rows of Parquet
//! (`fixtures/make.py`).

mod support;

use support::{footer, scan, Run};

fn fixture(name: &str) -> (Vec<u8>, Vec<String>) {
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures");
    let file = std::fs::read(format!("{dir}/{name}.vortex")).expect("the fixture");
    let digests = std::fs::read_to_string(format!("{dir}/{name}.digests")).expect("its digests");
    (file, digests.lines().map(String::from).collect())
}

/// Each column alone, so that a failure names every column that differs and why.
fn alone(name: &str) {
    let (file, expected) = fixture(name);
    let columns = footer(&file, 1 << 16).expect("a footer").columns.len();
    assert_eq!(columns, expected.len());
    let wrong: Vec<String> = (0..columns)
        .filter_map(|i| match scan(&file, &[i], &Run::default()) {
            Ok(read) if read[0].line() == expected[i] => None,
            Ok(read) => Some(format!("read {}, want {}", read[0].line(), expected[i])),
            Err(error) => Some(error.to_string()),
        })
        .collect();
    assert!(wrong.is_empty(), "{name}: {wrong:#?}");
}

/// All columns together, whose chunks end in different places, in batches of several sizes and
/// with reads completed in any order.
fn together(name: &str) {
    let (file, expected) = fixture(name);
    let columns: Vec<usize> = (0..expected.len()).collect();
    for (seed, batch_rows) in [1000, 8192, 100_000, 7].into_iter().enumerate() {
        let run = Run {
            batch_rows,
            seed: seed as u64 + 2,
            ..Run::default()
        };
        let read = scan(&file, &columns, &run).expect("a scan");
        let read: Vec<String> = read.iter().map(support::Digest::line).collect();
        assert_eq!(read, expected, "{name} in batches of {batch_rows}");
    }
}

#[test]
fn numbers_and_booleans_read_as_duckdb_reads_them() {
    alone("numbers");
    together("numbers");
}

#[test]
fn text_and_binary_read_as_duckdb_reads_them() {
    alone("strings");
    together("strings");
}

/// The same text written for the edition before OnPair, which the writer gives as FSST.
#[test]
fn fsst_text_reads_as_duckdb_reads_it() {
    alone("fsst");
    together("fsst");
}

#[test]
fn files_of_no_row_and_of_one_row() {
    alone("empty");
    together("empty");
    alone("one_row");
    together("one_row");
}

#[test]
fn a_footer_is_read_from_any_end_of_a_file_given() {
    let (file, expected) = fixture("numbers");
    for first in [0, 1, 8, 9, 100, 200, 4096, file.len()] {
        let footer = footer(&file, first).expect("a footer");
        assert_eq!(footer.columns.len(), expected.len(), "from {first} bytes");
    }
}

#[test]
fn a_column_may_be_left_out() {
    let (file, expected) = fixture("numbers");
    let read = scan(&file, &[3, 1], &Run::default()).expect("a scan");
    assert_eq!(read[0].line(), expected[3]);
    assert_eq!(read[1].line(), expected[1]);
    assert!(scan(&file, &[], &Run::default())
        .expect("a scan of no columns")
        .is_empty());
}
