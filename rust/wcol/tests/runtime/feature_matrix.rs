//! The feature matrix: every case of `tests/fixtures/features/cases.jsonl`, a query over a small
//! file beside it, a vendored DuckDB test file or the 500k ClickBench sample (as table `hits`),
//! run on one thread over one scan and on four threads over four. On both it must end as
//! expected, or the test fails:
//!
//! - **match**: DuckDB's answer, cached in `answers.jsonl` (`scripts/feature-matrix-answers.ts`
//!   rewrites it), under the ClickBench oracle's rules: rows in order where the query orders
//!   every one, else as a multiset; floats within a relative 1e-9; `approx_count_distinct`
//!   within 5% or 2 of the exact count; only the row count where a LIMIT has many right answers.
//!   DuckDB's booleans are 1 and 0 there, as WCOL prints them.
//! - **refused**: an error WCOL classes [`ErrorClass::Refused`] or [`ErrorClass::BadInput`] (a
//!   parse error is refused), where DuckDB refuses too, or [`REFUSED`] says why WCOL does.
//! - **known gap**: refused today, though WCOL should one day run it ([`KNOWN_GAPS`]).
//! - **known wrong**: an answer other than DuckDB's today ([`KNOWN_WRONG`]).
//!
//! A case listed where it no longer ends fails too, so a list cannot go stale: a gap that now
//! matches DuckDB leaves [`KNOWN_GAPS`]. A panic or an error of another class never passes;
//! the cases that fail so today are not run ([`NOT_RUN`]), each with its issue.

#[path = "../common/jobs.rs"]
mod jobs;

use std::cmp::Ordering;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
use std::sync::mpsc;
use std::time::Duration;

use jobs::{table_answer, FileRun};
use serde::Deserialize;
use serde_json::Value;
use wcol::run_native::{Executor, Order, Threads};
use wcol_data::error::ErrorClass;
use wcol_parquet::codec::Codec;

/// Cases WCOL refuses today and should one day run, by what each needs.
const KNOWN_GAPS: &[(&str, &[&str])] = &[
    ("comments", &["X06", "X07", "X08", "X11", "X13", "X14"]),
    ("quoted identifiers, and '' in a string", &["X03", "X05"]),
    ("!= for <>", &["F65"]),
    (
        "a table alias, and columns named with their table",
        &["X04", "S21", "S22"],
    ),
    ("a column named in another case", &["X01"]),
    ("a table named in another case", &["X02"]),
    ("BETWEEN", &["F25"]),
    ("NOT before a predicate", &["F21"]),
    ("IS NULL and IS NOT NULL", &["F23", "F24"]),
    ("SELECT DISTINCT", &["G24", "G25"]),
    ("OR, and NOT BETWEEN, which is one", &["F20", "F26", "G20"]),
    (
        "regular expressions, SIMILAR TO and GLOB in WHERE",
        &["F42", "F43", "F44", "F45", "F46", "F47", "F48", "F49"],
    ),
    ("ILIKE, and LIKE with ESCAPE", &["F39", "F40", "F41"]),
    (
        "expressions over aggregates, HAVING beyond a COUNT, and ORDER BY an unselected one",
        &[
            "E38", "E39", "E40", "G15", "G16", "G17", "G18", "G19", "O07",
        ],
    ),
    (
        "arithmetic but a column plus an integer",
        &[
            "E02", "E03", "E04", "E05", "E41", "F14", "F15", "F16", "F17", "F18", "A45", "O03",
            "O04",
        ],
    ),
    (
        "text functions, and text expressions in WHERE or a row query",
        &[
            "E10", "E11", "E12", "E14", "E15", "E16", "E17", "E18", "E19", "F50", "F51", "F52",
            "F53", "F54", "F55",
        ],
    ),
    (
        "date and time functions and literals",
        &["E29", "E30", "E31", "E32", "F59", "F60", "F61", "F62"],
    ),
    ("casts", &["E33", "F63", "F64"]),
    (
        "coalesce, nullif, hash and abs",
        &["E25", "E26", "E34", "E42"],
    ),
    (
        "CASE beyond one WHEN giving text",
        &["E21", "E22", "E24", "F56"],
    ),
    (
        "aggregates WCOL lacks, FILTER, and SUM or AVG of DISTINCT",
        &[
            "A22", "A23", "A24", "A27", "A28", "A29", "A30", "A31", "A32", "A33", "A34", "A35",
            "A36", "A46", "A47", "A51", "S18",
        ],
    ),
    (
        "COUNT(DISTINCT) of more than one column",
        &["A06", "A08", "A09", "A49"],
    ),
    ("approx_count_distinct of text", &["A25", "A25b", "A25d"]),
    ("a constant or NULL selected", &["E09", "T12", "S19"]),
    (
        "NULL and boolean literals and columns in WHERE",
        &["F66", "F72", "F76", "F77", "F84"],
    ),
    (
        "GROUP BY ALL, GROUPING SETS, ROLLUP and CUBE",
        &["G06", "G21", "G22", "G23"],
    ),
    ("DISTINCT ON", &["G26"]),
    ("NULLS FIRST and NULLS LAST", &["O11", "O12"]),
    (
        "subqueries, CTEs, joins, set operations, window functions and PIVOT",
        &[
            "F32", "S01", "S02", "S03", "S04", "S05", "S06", "S07", "S08", "S09", "S10", "S11",
            "S12", "S13", "S14", "S23", "S24",
        ],
    ),
    (
        "USING SAMPLE, * EXCLUDE, * REPLACE and read_parquet",
        &["S15", "S16", "S17", "S20"],
    ),
    ("a keyword as an alias", &["X12"]),
    ("LIST and STRUCT columns", &["P12", "P13"]),
    ("LZ4_RAW and Brotli pages", &["P05", "P06"]),
    ("BYTE_STREAM_SPLIT floats", &["P10b"]),
];

/// Cases of pages a build decodes only with one of `wcol-parquet`'s codec features, a known gap
/// without it: gzip, off for this crate's own tests and on in a workspace's, which
/// `wcol-parquet`'s defaults join; ZSTD, on with `native`.
const CODEC_GATED: &[(&str, Codec)] = &[("P03", Codec::Gzip), ("P04", Codec::Zstd)];

/// Cases WCOL refuses, though DuckDB answers them, and why that is right.
const REFUSED: &[(&str, &[&str])] = &[(
    "DuckDB casts text compared with a number to the column's type; WCOL compares neither",
    &["F13", "F90", "F91", "F92"],
)];

/// Cases WCOL answers other than DuckDB today, and why.
const KNOWN_WRONG: &[(&str, &[&str])] = &[
    (
        "WCOL reads a logical type's physical values: a DATE's days, a TIMESTAMP's or TIME's \
         ticks, a DECIMAL's unscaled integer, an unsigned integer as signed, a UUID's bytes",
        &["T01", "T02", "T03", "T05", "T06", "T07", "T08"],
    ),
    (
        "DuckDB cannot read Hadoop's LZ4 framing; WCOL answers from the footer alone",
        &["P07"],
    ),
];

/// Cases the test does not run, each failing with an error that is not a refusal.
const NOT_RUN: &[(&str, &[&str])] = &[
    (
        "the batch kernel cannot run a text range or a text NOT IN left after the fused \
         filter, and the scan fails to open with an unclassed error",
        &["F12", "F12b", "F31", "F31b", "F31c", "F31d"],
    ),
    (
        "LIKE on a number fails when the scan opens, unclassed",
        &["F83"],
    ),
    (
        "a scan of no column fails on the footer's schema: COUNT(1) alone, and COUNT(*) with a \
         LIMIT, which the footer does not answer",
        &["A03", "O20"],
    ),
    (
        "a row query of a dictionary column whose every value is NULL fails in the finaliser: \
         its dictionary frame is missing",
        &["A21d"],
    ),
];

/// Longer than any case takes in a debug build, many times over.
const TIMEOUT: Duration = Duration::from_secs(600);

/// Cases running at once, each on one executor at a time.
const WORKERS: usize = 4;

/// One query of the matrix: a line of `cases.jsonl`.
#[derive(Deserialize)]
struct Case {
    id: String,
    feature: String,
    file: String,
    sql: String,
}

/// DuckDB's answer to a case, or its error: a line of `answers.jsonl`.
#[derive(Deserialize)]
struct Answer {
    id: String,
    rows: Option<Vec<Vec<Value>>>,
    error: Option<String>,
    #[serde(default)]
    ordered: bool,
    /// Output columns that are WCOL's estimates.
    #[serde(default)]
    estimates: Vec<usize>,
    /// `"count"`: only the row count is checked.
    check: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Expect {
    Match,
    Refused,
    Gap,
    Wrong,
    NotRun,
}

/// How one run of a case ended.
enum Ended {
    Match,
    Refused(String),
    Wrong(String),
    /// Panicked, or failed with an error that is not a refusal.
    Failed(String),
}

impl std::fmt::Display for Ended {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Ended::Match => write!(f, "matched DuckDB"),
            Ended::Refused(why) => write!(f, "refused: {why}"),
            Ended::Wrong(why) => write!(f, "wrong: {why}"),
            Ended::Failed(why) => write!(f, "failed: {why}"),
        }
    }
}

impl Ended {
    /// Whether this is how a case expected to end as `expect` may end.
    fn is(&self, expect: Expect) -> bool {
        matches!(
            (self, expect),
            (Ended::Match, Expect::Match)
                | (Ended::Refused(_), Expect::Refused | Expect::Gap)
                | (Ended::Wrong(_), Expect::Wrong)
        )
    }
}

fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn lines<T: for<'de> Deserialize<'de>>(text: &str) -> Vec<T> {
    let lines = text.lines().map(serde_json::from_str);
    lines.collect::<Result<_, _>>().unwrap()
}

/// The answers, after the line naming the DuckDB that gave them.
fn answers() -> Vec<Answer> {
    let text = std::fs::read_to_string(root().join("tests/fixtures/features/answers.jsonl"));
    let text = text.unwrap();
    let (version, rest) = text.split_once('\n').unwrap();
    let version: Value = serde_json::from_str(version).unwrap();
    assert!(
        version["duckdb"].is_string(),
        "answers.jsonl names no DuckDB"
    );
    lines(rest)
}

/// The executors every case runs on, each with its scans.
fn executors() -> [(&'static str, u32, Executor); 2] {
    [
        ("one thread", 1, Executor::Single(Order::Tiers)),
        ("four threads", 4, Executor::Threads(Threads::new(4))),
    ]
}

/// How a run of `case` ended against DuckDB's `answer`.
fn run(case: &Case, answer: &Answer, nodes: u32, executor: Executor) -> Ended {
    let run = FileRun {
        table: "hits",
        batch_rows: 32_768,
        nodes,
        executor,
        budget: None,
    };
    let path = root().join(&case.file);
    let ours = catch_unwind(AssertUnwindSafe(|| table_answer(&path, &case.sql, &run)));
    match ours {
        Err(_) => Ended::Failed("panicked".into()),
        Ok(Err(err)) => match err.class() {
            ErrorClass::Refused | ErrorClass::BadInput => Ended::Refused(err.to_string()),
            class => Ended::Failed(format!("{class:?}: {err}")),
        },
        Ok(Ok(json)) => {
            let ours: Value = serde_json::from_str(&json).unwrap();
            let rows: Vec<Vec<Value>> = serde_json::from_value(ours["rows"].clone()).unwrap();
            match &answer.rows {
                None => Ended::Wrong(format!("DuckDB refuses, WCOL answers {json:.300}")),
                Some(theirs) if same_rows(&rows, theirs, answer) => Ended::Match,
                Some(theirs) => {
                    let theirs = serde_json::to_string(theirs).unwrap();
                    Ended::Wrong(format!("WCOL {json:.300}, DuckDB {theirs:.300}"))
                }
            }
        }
    }
}

/// Whether WCOL's rows `ours` are DuckDB's `theirs` under the oracle's rules.
fn same_rows(ours: &[Vec<Value>], theirs: &[Vec<Value>], answer: &Answer) -> bool {
    if ours.len() != theirs.len() {
        return false;
    }
    if answer.check.as_deref() == Some("count") {
        return true;
    }
    let estimate = |column: usize| answer.estimates.contains(&column);
    let exact = |row: &Vec<Value>| -> String {
        let cells = row
            .iter()
            .enumerate()
            .filter(|(column, _)| !estimate(*column));
        cells.map(|(_, cell)| cell.to_string() + "\0").collect()
    };
    let sorted = |rows: &[Vec<Value>]| {
        let mut rows = rows.to_vec();
        if !answer.ordered {
            rows.sort_by_cached_key(exact);
        }
        rows
    };
    let (ours, theirs) = (sorted(ours), sorted(theirs));
    ours.iter().zip(&theirs).all(|(ours, theirs)| {
        ours.len() == theirs.len()
            && (ours.iter().zip(theirs).enumerate())
                .all(|(column, (a, b))| same_cell(a, b, estimate(column)))
    })
}

/// Whether cell `ours` is `theirs`: numbers within a relative 1e-9, or an estimate's within 5%
/// or 2.
fn same_cell(ours: &Value, theirs: &Value, estimate: bool) -> bool {
    match (ours.as_f64(), theirs.as_f64()) {
        _ if ours == theirs => true,
        (Some(a), Some(b)) if estimate => (a - b).abs() <= (0.05 * b.abs()).max(2.0),
        (Some(a), Some(b)) => {
            a.partial_cmp(&b) == Some(Ordering::Equal)
                || (a - b).abs() <= 1e-9 * a.abs().max(b.abs())
        }
        _ => false,
    }
}

/// The list `id` is on, if any: a case is on at most one.
fn listed(id: &str) -> Option<Expect> {
    if let Some((_, codec)) = CODEC_GATED.iter().find(|(gated, _)| *gated == id) {
        return Some(match codec.decodes() {
            true => Expect::Match,
            false => Expect::Gap,
        });
    }
    let lists = [
        (KNOWN_GAPS, Expect::Gap),
        (REFUSED, Expect::Refused),
        (KNOWN_WRONG, Expect::Wrong),
        (NOT_RUN, Expect::NotRun),
    ];
    let mut on = lists
        .iter()
        .filter(|(list, _)| list.iter().any(|(_, ids)| ids.contains(&id)));
    let found = on.next().map(|(_, expect)| *expect);
    assert!(on.next().is_none(), "{id} is on more than one list");
    found
}

/// How `case` must end: as its list says, else refused where DuckDB refuses it, else DuckDB's.
fn expectation(case: &Case, answer: &Answer) -> Expect {
    listed(&case.id).unwrap_or(match answer.error {
        Some(_) => Expect::Refused,
        None => Expect::Match,
    })
}

#[test]
fn every_case_ends_as_the_matrix_expects() {
    let text = std::fs::read_to_string(root().join("tests/fixtures/features/cases.jsonl"));
    let cases: Vec<Case> = lines(&text.unwrap());
    let answers = answers();
    assert_eq!(
        cases.len(),
        answers.len(),
        "a case without an answer: rerun the script"
    );
    for (case, answer) in cases.iter().zip(&answers) {
        assert_eq!(
            case.id, answer.id,
            "answers.jsonl is not in the cases' order"
        );
    }
    let lists = [KNOWN_GAPS, REFUSED, KNOWN_WRONG, NOT_RUN];
    for id in lists
        .iter()
        .flat_map(|list| list.iter().flat_map(|(_, ids)| ids.iter()))
    {
        assert!(cases.iter().any(|case| case.id == *id), "{id} is no case");
    }
    let all: Vec<_> = (cases.iter().zip(&answers))
        .map(|(case, answer)| (case, answer, expectation(case, answer)))
        .collect();
    let run_cases: Vec<_> = all
        .iter()
        .filter(|(.., expect)| *expect != Expect::NotRun)
        .collect();

    let next = AtomicUsize::new(0);
    let (send, receive) = mpsc::channel();
    let ended = std::thread::scope(|scope| {
        for _ in 0..WORKERS {
            let (send, next, run_cases) = (send.clone(), &next, &run_cases);
            scope.spawn(move || loop {
                let at = next.fetch_add(1, AtomicOrdering::Relaxed);
                let Some((case, answer, _)) = run_cases.get(at) else {
                    break;
                };
                let runs = executors()
                    .map(|(on, nodes, executor)| (on, run(case, answer, nodes, executor)));
                if send.send((at, runs)).is_err() {
                    break;
                }
            });
        }
        let mut ended: Vec<Option<_>> = (0..run_cases.len()).map(|_| None).collect();
        for _ in 0..run_cases.len() {
            match receive.recv_timeout(TIMEOUT) {
                Ok((at, runs)) => ended[at] = Some(runs),
                Err(_) => {
                    let running = run_cases
                        .iter()
                        .zip(&ended)
                        .filter(|(_, ended)| ended.is_none());
                    let ids: Vec<&str> = running.map(|((case, ..), _)| case.id.as_str()).collect();
                    panic!("no case ended in {TIMEOUT:?}; unended: {ids:?}");
                }
            }
        }
        ended
    });

    let mut failures = Vec::new();
    for ((case, _, expect), runs) in run_cases.iter().zip(ended) {
        for (on, ended) in runs.unwrap().iter().filter(|(_, ended)| !ended.is(*expect)) {
            let (id, feature, sql) = (&case.id, &case.feature, &case.sql);
            failures.push(format!(
                "{id}\t{on}\texpected {expect:?}\t{ended}\t{feature}\t{sql}"
            ));
        }
    }
    let mut tally = [0usize; 5];
    for (.., expect) in &all {
        tally[*expect as usize] += 1;
    }
    let [matched, refused, gaps, wrong, not_run] = tally;
    let tally = format!(
        "{matched} match, {refused} refused, {gaps} known gaps, {wrong} known wrong, {not_run} not run"
    );
    println!("{tally}");
    assert!(
        failures.is_empty(),
        "{} failures ({tally}):\n{}",
        failures.len(),
        failures.join("\n")
    );
}

#[test]
fn a_case_file_is_in_the_repository() {
    let text = std::fs::read_to_string(root().join("tests/fixtures/features/cases.jsonl"));
    for case in lines::<Case>(&text.unwrap()) {
        let path = root().join(&case.file);
        assert!(Path::new(&path).is_file(), "{}: {}", case.id, case.file);
    }
}
