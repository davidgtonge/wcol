//! The `wcol` command, run as a process.

use std::process::{Command, Output};
use std::time::{Duration, Instant};

/// 673 bytes that claim 28 billion rows: 14 row groups that share one run of 2 billion equal
/// dictionary ids.
const BILLIONS_OF_ROWS: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../tests/fixtures/rows/billions_of_rows.parquet"
);

fn wcol(sql: &str, timeout: &str) -> Output {
    Command::new(env!("CARGO_BIN_EXE_wcol"))
        .args([BILLIONS_OF_ROWS, sql, "--threads", "2"])
        .args(["--memory", "268435456", "--timeout", timeout])
        .output()
        .expect("the command runs")
}

#[test]
fn a_query_past_its_time_limit_ends_with_an_error() {
    let started = Instant::now();
    let ran = wcol("SELECT SUM(v) FROM hits WHERE v + 1 > 0", "1");
    assert_eq!(ran.status.code(), Some(1));
    assert!(ran.stdout.is_empty());
    assert_eq!(
        String::from_utf8_lossy(&ran.stderr),
        "the query took longer than --timeout 1\n"
    );
    let took = started.elapsed();
    assert!(took >= Duration::from_secs(1), "ended early, at {took:?}");
}

#[test]
fn a_query_within_its_time_limit_answers() {
    let ran = wcol("SELECT COUNT(*) FROM hits", "600");
    assert!(ran.status.success());
    let answer = String::from_utf8_lossy(&ran.stdout);
    assert!(answer.contains("28000000000"), "{answer}");
}

#[test]
fn a_time_limit_is_a_positive_number_of_seconds() {
    for wrong in ["0", "soon", "-1"] {
        let ran = wcol("SELECT COUNT(*) FROM hits", wrong);
        assert_eq!(ran.status.code(), Some(1), "{wrong}");
        assert!(ran.stdout.is_empty(), "{wrong}");
    }
}
