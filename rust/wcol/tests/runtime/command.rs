//! The `wcol` command, run as a process.

use std::process::{Command, Output};
use std::time::{Duration, Instant};

/// 673 bytes that claim 28 billion rows: 14 row groups that share one run of 2 billion equal
/// dictionary ids.
const BILLIONS_OF_ROWS: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../tests/fixtures/rows/billions_of_rows.parquet"
);

fn wcol(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_wcol"))
        .args(args)
        .output()
        .expect("the command runs")
}

fn timed(sql: &str, timeout: &str) -> Output {
    let limits = [
        "--threads",
        "2",
        "--memory",
        "268435456",
        "--timeout",
        timeout,
    ];
    wcol(&[&[BILLIONS_OF_ROWS, sql], &limits[..]].concat())
}

#[test]
fn help_and_version_are_answers_and_not_errors() {
    for (flag, starts) in [("--help", "usage: wcol "), ("--version", "wcol ")] {
        let ran = wcol(&[flag]);
        assert!(ran.status.success(), "{flag}");
        assert!(ran.stderr.is_empty(), "{flag}");
        let printed = String::from_utf8_lossy(&ran.stdout);
        assert!(printed.starts_with(starts), "{printed}");
    }
    let nothing_asked = wcol(&[]);
    assert_eq!(nothing_asked.status.code(), Some(1));
    assert!(nothing_asked.stdout.is_empty());
}

#[test]
fn a_query_past_its_time_limit_ends_with_an_error() {
    let started = Instant::now();
    let ran = timed("SELECT SUM(v) FROM hits WHERE v + 1 > 0", "1");
    assert_eq!(ran.status.code(), Some(2));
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
    let ran = timed("SELECT COUNT(*) FROM hits", "600");
    assert!(ran.status.success());
    let answer = String::from_utf8_lossy(&ran.stdout);
    assert!(answer.contains("28000000000"), "{answer}");
}

#[test]
fn a_time_limit_is_a_positive_number_of_seconds() {
    for wrong in ["0", "soon", "-1"] {
        let ran = timed("SELECT COUNT(*) FROM hits", wrong);
        assert_eq!(ran.status.code(), Some(1), "{wrong}");
        assert!(ran.stdout.is_empty(), "{wrong}");
    }
}

/// A script tells the classes of failure apart by the exit code (`docs/command.md`, "Errors").
#[test]
fn the_exit_code_says_whose_the_failure_is() {
    let unknown = wcol(&[BILLIONS_OF_ROWS, "SELECT nope FROM hits"]);
    assert_eq!(unknown.status.code(), Some(1));
    let why = String::from_utf8_lossy(&unknown.stderr);
    assert_eq!(why, "unknown column \"nope\"\n");

    let sql = "SELECT SUM(v) FROM hits WHERE v + 1 > 0";
    let no_room = wcol(&[BILLIONS_OF_ROWS, sql, "--threads", "2", "--memory", "1"]);
    assert_eq!(no_room.status.code(), Some(2));
    let why = String::from_utf8_lossy(&no_room.stderr);
    assert!(why.ends_with("over the host's budget of 1\n"), "{why}");

    // Text no SQL is is the query's fault; SQL that WCOL may only not read is WCOL's limit.
    let no_sql = wcol(&[BILLIONS_OF_ROWS, "SELECT v FROM hits WHERE v = 'x"]);
    assert_eq!(no_sql.status.code(), Some(1));
    let why = String::from_utf8_lossy(&no_sql.stderr);
    assert_eq!(why, "invalid sql: unterminated string literal at 29\n");
    let unread = wcol(&[BILLIONS_OF_ROWS, "SELECT [v] FROM hits"]);
    assert_eq!(unread.status.code(), Some(2));
    let why = String::from_utf8_lossy(&unread.stderr);
    let unsupported = "sql is not supported by the planner: unexpected character at 7\n";
    assert_eq!(why, unsupported);

    for failed in [unknown, no_room, no_sql, unread] {
        assert!(failed.stdout.is_empty());
    }
}
