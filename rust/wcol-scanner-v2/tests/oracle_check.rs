//! The oracle itself is checked: every column of every test file decodes with the engine
//! scanner to its footer's row count and to DuckDB's cached answers (`tests/oracle/answers`).

// The v2 column types serve the page tests.
#[allow(dead_code)]
mod oracle;

use std::path::{Path, PathBuf};

fn repo(path: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join(path)
}

/// Every column of `path` against DuckDB's answers for it, one column at a time so that no
/// more than one decoded column is held.
fn check_against_duckdb(path: &Path) {
    let stem = path.file_stem().unwrap().to_str().unwrap();
    let answers =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(format!("tests/oracle/answers/{stem}.txt"));
    let answers = std::fs::read_to_string(&answers).unwrap();
    let expected: Vec<&str> = answers.lines().filter(|l| !l.starts_with('#')).collect();
    let file = oracle::engine::open(path).unwrap();
    assert_eq!(file.plan.leaves.len(), expected.len(), "{stem}: columns");
    for (leaf, want) in expected.iter().enumerate() {
        let column = oracle::column(&file, leaf).unwrap();
        assert_eq!(column.present.len() as i64, file.plan.rows, "{stem}: rows");
        assert_eq!(oracle::fingerprint(&column), *want, "{stem}");
    }
}

#[test]
fn every_fixture_column_matches_duckdb() {
    // The repository's shared fixtures, and this crate's own (see `make_fixtures.py`).
    let crate_fixtures = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
    let mut files = 0;
    for dir in [repo("tests/fixtures"), crate_fixtures] {
        for entry in std::fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.extension().is_some_and(|e| e == "parquet") {
                check_against_duckdb(&path);
                files += 1;
            }
        }
    }
    assert_eq!(files, 7, "four shared fixtures and three of this crate's");
}

#[test]
fn every_hits_column_matches_duckdb() {
    check_against_duckdb(&repo("data/hits_subset_500k.parquet"));
}
