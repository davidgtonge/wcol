//! A damaged file ends a scan in an error, or in rows, and never in a panic.

mod support;

use support::{footer, scan, Rng, Run};

fn small() -> Vec<u8> {
    fixture("small")
}

fn fixture(name: &str) -> Vec<u8> {
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures");
    std::fs::read(format!("{dir}/{name}.vortex")).expect("the fixture")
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
        ..Run::default()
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
    flip_bytes("small", 300, 8);
    // Of many more rows or columns, so at fewer places.
    flip_bytes("floats", 100, 60);
    flip_bytes("dates", 100, 60);
}

/// Flips bytes of `name` at `places` anywhere, and then every `step` of the last 6 KiB, where the
/// footer lies.
fn flip_bytes(name: &str, places: usize, step: usize) {
    let file = fixture(name);
    let mut rng = Rng(7);
    let anywhere = std::iter::repeat_with(|| rng.below(file.len() as u64) as usize).take(places);
    let mut flips: Vec<usize> = anywhere.collect();
    flips.extend((file.len().saturating_sub(6 << 10)..file.len()).step_by(step));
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
    assert!(
        errors > places / 6,
        "{name}: damage found only {errors} times"
    );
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
    assert!(error.contains("Column i64 takes"), "{error}");
}
