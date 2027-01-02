//! Every column of every fixture reads as DuckDB reads the same rows of Parquet
//! (`fixtures/make.py`).

mod support;

use std::ops::Range;

use support::{batches, footer, scan, Run};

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

/// Floats as the writer encodes most of them, the odd ones patched over.
#[test]
fn floats_read_as_duckdb_reads_them() {
    alone("floats");
    together("floats");
}

/// Dates, times, timestamps and decimals read as the integers they are stored as.
#[test]
fn dates_times_and_decimals_read_as_duckdb_reads_them() {
    alone("dates");
    together("dates");
    alone("spans");
    together("spans");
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

/// Columns whose zone maps the filters' tests use.
#[test]
fn zoned_columns_read_as_duckdb_reads_them() {
    alone("zones");
    together("zones");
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

/// Scans share a file by its rows, which may be cut within any column's chunks.
#[test]
fn rows_read_in_parts_are_those_read_at_once() {
    for name in [
        "small", "long", "numbers", "strings", "fsst", "floats", "dates",
    ] {
        let (file, expected) = fixture(name);
        let rows = footer(&file, 1 << 16).expect("a footer").rows;
        let columns: Vec<usize> = (0..expected.len()).collect();
        for cuts in [vec![1], vec![rows / 2], vec![1000, 1001, rows - 1]] {
            let mut ends = cuts.clone();
            ends.push(rows);
            let starts = std::iter::once(0).chain(cuts);
            let run = Run {
                rows: starts.zip(ends).map(|(start, end)| start..end).collect(),
                ..Run::default()
            };
            let read = scan(&file, &columns, &run).expect("a scan");
            for (read, expected) in read.iter().zip(&expected) {
                assert_eq!(read.line(), *expected, "{name}, {:?}", run.rows);
            }
        }
    }
}

/// A scan may be given any rows after the last: those before them, or others of the same segment or
/// of another. What it knows of the last ones' runs and patches does not change what it reads.
#[test]
fn rows_read_in_any_order_are_those_read_alone() {
    for name in ["small", "long", "numbers", "floats", "dates"] {
        let (file, expected) = fixture(name);
        let rows = footer(&file, 1 << 16).expect("a footer").rows;
        let columns: Vec<usize> = (0..expected.len()).collect();
        let (half, most) = (rows / 2, rows - 1);
        let ranges = vec![
            half..most,
            100..half,
            half + 1..half + 2,
            0..101,
            most..rows,
            7..half + 9,
        ];
        let read = |rows: Vec<Range<u64>>| {
            let run = Run {
                rows,
                batch_rows: 1000,
                ..Run::default()
            };
            scan(&file, &columns, &run).expect("a scan")
        };
        let mut alone = read(ranges[..1].to_vec());
        for range in &ranges[1..] {
            for (all, next) in alone.iter_mut().zip(read(vec![range.clone()])) {
                all.rows += next.rows;
                all.crc.combine(&next.crc);
            }
        }
        for (read, alone) in read(ranges.clone()).iter().zip(&alone) {
            assert_eq!(read.line(), alone.line(), "{name}, {ranges:?}");
        }
    }
}

/// What a scan holds of a segment or a dictionary when its rows end serves the rows after them.
#[test]
fn rows_that_go_on_where_the_last_ended_read_nothing_twice() {
    let (file, expected) = fixture("small");
    let rows = footer(&file, 1 << 16).expect("a footer").rows;
    let columns: Vec<usize> = (0..expected.len()).collect();
    let reads = |rows| {
        let run = Run {
            rows,
            ..Run::default()
        };
        batches(&file, &columns, &run, |_| {}).expect("a scan")
    };
    let (at_once, in_parts) = (reads(vec![]), reads(vec![0..500, 500..501, 501..rows]));
    assert_eq!(in_parts, at_once);
}

#[test]
fn rows_past_the_file_are_refused() {
    let (file, _) = fixture("small");
    let rows = footer(&file, 1 << 16).expect("a footer").rows;
    let read = |from: u64| {
        let run = Run {
            rows: vec![0..1, from..rows + 1],
            ..Run::default()
        };
        scan(&file, &[0], &run).map(drop).map_err(|e| e.to_string())
    };
    let why = Err("a scan of rows the file lacks".to_string());
    assert_eq!(read(1), why);
    assert_eq!(read(rows + 2), why);
}
