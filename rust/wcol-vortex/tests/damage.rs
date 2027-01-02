//! A damaged file ends a scan in an error, or in rows, and never in a panic.

mod support;

use support::{footer, scan, Rng, Run};

fn small() -> Vec<u8> {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/small.vortex");
    std::fs::read(path).expect("the fixture")
}

/// What DuckDB reads of the same rows.
const EXPECTED: &str = include_str!("fixtures/small.digests");

/// Runs `each` over parts of `cases`, one on each core, and adds up what they count. A panic
/// in any fails the test.
fn on_every_core<T: Sync>(cases: &[T], each: impl Fn(&[T]) -> usize + Sync) -> usize {
    let cores = std::thread::available_parallelism().map_or(1, usize::from);
    std::thread::scope(|scope| {
        let parts: Vec<_> = cases
            .chunks(cases.len().div_ceil(cores).max(1))
            .map(|part| scope.spawn(|| each(part)))
            .collect();
        parts
            .into_iter()
            .map(|part| part.join().expect("no panic"))
            .sum()
    })
}

/// Scans every column of `file` together, in batches that cross its blocks of 1,024.
fn scan_all(file: &[u8]) -> Result<(), String> {
    let columns = footer(file, file.len())
        .map_err(|error| error.to_string())?
        .columns
        .len();
    read(file, &(0..columns).collect::<Vec<_>>()).map(drop)
}

/// The digest of each of `columns`.
fn read(file: &[u8], columns: &[usize]) -> Result<Vec<String>, String> {
    let run = Run {
        batch_rows: 700,
        memory_bytes: 16 << 20,
        seed: 3,
    };
    let digests = scan(file, columns, &run).map_err(|error| error.to_string())?;
    Ok(digests.iter().map(support::Digest::line).collect())
}

#[test]
fn the_small_file_reads_whole() {
    let expected: Vec<&str> = EXPECTED.lines().collect();
    let columns: Vec<usize> = (0..expected.len()).collect();
    assert_eq!(read(&small(), &columns).expect("a scan"), expected);
}

#[test]
fn a_file_cut_at_any_byte_is_an_error() {
    let file = small();
    for len in 0..file.len() {
        assert!(footer(&file[..len], 1 << 16).is_err(), "cut to {len} bytes");
    }
}

/// A file that lost bytes in its middle keeps its end, and so its footer.
#[test]
fn a_file_short_of_bytes_anywhere_is_an_error_or_rows() {
    let file = small();
    let mut rng = Rng(11);
    let cuts: Vec<std::ops::Range<usize>> = (0..200)
        .map(|_| {
            let at = rng.below(file.len() as u64) as usize;
            at..(at + 1 + rng.below(64) as usize).min(file.len())
        })
        .collect();
    on_every_core(&cuts, |cuts| {
        for range in cuts {
            let mut cut = file.clone();
            cut.drain(range.clone());
            let _ = scan_all(&cut);
        }
        0
    });
}

#[test]
fn a_flipped_byte_is_an_error_or_rows() {
    let file = small();
    let mut rng = Rng(7);
    // Anywhere, and then every eighth byte of the last 6 KiB, where the footer lies.
    let anywhere = std::iter::repeat_with(|| rng.below(file.len() as u64) as usize).take(300);
    let mut flips: Vec<usize> = anywhere.collect();
    flips.extend((file.len().saturating_sub(6 << 10)..file.len()).step_by(8));
    let errors = on_every_core(&flips, |flips| {
        let mut flipped = file.clone();
        let mut errors = 0;
        for &at in flips {
            for mask in [0x01, 0xff] {
                flipped[at] ^= mask;
                errors += usize::from(scan_all(&flipped).is_err());
                flipped[at] ^= mask;
            }
        }
        errors
    });
    assert!(errors > 50, "damage found only {errors} times");
}

/// The segments fit, and the text a batch of all the rows holds does not.
#[test]
fn a_batch_of_more_text_than_the_budget_is_refused() {
    let file = small();
    let expected: Vec<&str> = EXPECTED.lines().collect();
    let column = expected
        .iter()
        .position(|line| line.starts_with("text_constant\t"))
        .expect("the column");
    let run = Run {
        batch_rows: 100_000,
        // Five bytes a row, and 10 KB for the segment and for the text.
        memory_bytes: 510_000,
        ..Run::default()
    };
    let Err(error) = scan(&file, &[column], &run) else {
        panic!("held 23 KB of text in 10");
    };
    let error = error.to_string();
    assert!(error.contains("more text than the budget"), "{error}");
}

#[test]
fn a_scan_that_cannot_fit_its_budget_is_refused() {
    let file = small();
    let run = Run {
        memory_bytes: 1000,
        ..Run::default()
    };
    let Err(error) = scan(&file, &[3], &run) else {
        panic!("scanned within 1,000 bytes");
    };
    let error = error.to_string();
    assert!(error.contains("column i64 takes"), "{error}");
}
