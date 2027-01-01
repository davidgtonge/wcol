//! The feature matrix: every case of `tests/fixtures/features/cases.jsonl`, a query over a small
//! file beside it, a vendored DuckDB test file or the 500k ClickBench sample (as table `hits`),
//! then every query of five randomized ClickBench runs (`random-clickbench.jsonl`, as written, with
//! their source), run on one thread over one scan and on four threads over four. On both it must
//! end as expected, or the test fails:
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
//!
//! It prints where each randomized query stopped on one thread ([`Stage`]): parsing, the logical
//! plan, the physical plan, execution, or its answer, matched or not.

#[path = "../common/jobs.rs"]
mod jobs;

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
use std::sync::mpsc;
use std::time::Duration;

use jobs::{staged_tables_answer, Failed, FileRun};
use serde::Deserialize;
use serde_json::Value;
use wcol_data::error::ErrorClass;
use wcol_host::run_native::{Executor, Order, Threads};
use wcol_parquet::Codec;

/// Cases WCOL refuses today and should one day run, by what each needs.
const KNOWN_GAPS: &[(&str, &[&str])] = &[
    (
        "date and time functions and literals",
        &["E29", "E30", "E31", "E32", "F59", "F60", "F61"],
    ),
    ("a subquery's DATE or TIMESTAMP in a HAVING", &["DW11"]),
    ("hash", &["E34"]),
    (
        "aggregates WCOL lacks, and SUM or AVG of DISTINCT",
        &[
            "A23", "A24", "A30", "A33", "A34", "A46", "A47", "A51", "S18",
        ],
    ),
    (
        "a MEDIAN of a date, a text or a BOOLEAN, of a constant, of distinct values or over a \
         window; several quantiles in a list, one from the greatest value down, a QUANTILE_DISC of \
         more than 9 digits, or one beside a key that is a whole number",
        &[
            "A738", "A739", "A740", "A741", "A742", "A743", "A745", "A746", "A765", "A775", "DW131",
        ],
    ),
    (
        "a spread (STDDEV and its like) over a window, or of distinct values",
        &["A632", "A633"],
    ),
    ("approx_count_distinct of text", &["A25", "A25b", "A25d"]),
    ("a text cast to a BOOLEAN or a DECIMAL", &["DW130", "DC16"]),
    (
        "a FULL JOIN's USING column named alone, or in a *",
        &["MT77", "MT130"],
    ),
    (
        "EXISTS of an aggregate, or with OFFSET or LIMIT 0",
        &["S115", "S116", "S117", "S118"],
    ),
    (
        "joins, PIVOT, UNNEST, recursive CTEs, EXISTS and correlated subqueries",
        &[
            "S07", "S14", "S23", "S35", "S314", "S318", "S528", "MT142", "MT143",
        ],
    ),
    (
        "USING SAMPLE, * REPLACE and read_parquet",
        &["S15", "S17", "S20"],
    ),
    ("LIST and STRUCT columns", &["P12", "P13"]),
    (
        "unsigned 32- and 64-bit columns whose statistics do not prove every value fits the \
         signed type, which the planner refuses rather than widen",
        &["T05", "T06"],
    ),
    ("LZ4 and Brotli pages", &["P05", "P06", "P07b"]),
    ("BYTE_STREAM_SPLIT floats", &["P10", "P10b"]),
    ("a float cast to text", &["E428"]),
    (
        "ILIKE, GLOB, LIKE with ESCAPE or a regular expression of a pattern that differs from row \
         to row",
        &["F507", "F508", "F509"],
    ),
    (
        "a set operation of two types in one column, or of a table's * but by UNION ALL",
        &["S232", "S245", "S263", "S291", "S292"],
    ),
];

/// Cases of pages a build decodes only with one of `wcol-parquet`'s codec features, a known gap
/// without it: gzip, off for this crate's own tests and on in a workspace's, which
/// `wcol-parquet`'s defaults join; ZSTD, on with `native`.
const CODEC_GATED: &[(&str, Codec)] = &[("P03", Codec::Gzip), ("P04", Codec::Zstd)];

/// Cases WCOL refuses, though DuckDB answers them, and why that is right.
const REFUSED: &[(&str, &[&str])] = &[
    (
        "DuckDB casts text compared with a number to the column's type; WCOL compares neither",
        &["F13", "F90", "F91", "F92"],
    ),
    (
        "a pattern with braces that RE2 reads as text and WCOL's parser does not",
        &["F44i", "F44j"],
    ),
    (
        "a subquery's TIMESTAMP in nanoseconds, finer than a literal's, which is in microseconds",
        &["DW5"],
    ),
    (
        "a TIMESTAMPTZ made a TIMESTAMP, or beside one: DuckDB's answer depends on the session's \
         time zone",
        &["DW75", "DW76", "CK10"],
    ),
    (
        "a CAST to DOUBLE of a grouped text: the finaliser computes one of numbers alone. TRY_CAST runs",
        &["E624"],
    ),
    (
        "a NOT IN of a set past the 4 MiB of an IN list, which has a NULL",
        &["S348"],
    ),
    (
        "a join on an equality that only some branches of an OR have, which compares every pair of \
         rows",
        &["MT56"],
    ),
    (
        "a join on no equality, which compares every pair of rows",
        &["MT141"],
    ),
    (
        "a GROUP BY of an alias in a query joined to several correlated subqueries: only the \
         table's columns settle whether it is one of them",
        &["S360"],
    ),
    (
        "DuckDB rounds a DECIMAL by its digits; WCOL computes one in a double, which may lie on \
         the other side of a tie or a whole number",
        &[
            "E463", "E464", "E467", "E468", "E469", "E473", "E474", "E475", "E476", "E477", "E478",
            "E479", "E490", "E491", "E492", "E493", "E494", "E495", "T443",
        ],
    ),
    (
        "a fraction as the default of a LAG or LEAD of a DECIMAL that a double holds, which DuckDB \
         rounds to the DECIMAL's places",
        &["W12", "W13"],
    ),
];

/// Cases WCOL answers other than DuckDB today, and why.
const KNOWN_WRONG: &[(&str, &[&str])] = &[];

/// Cases the test does not run, each failing with an error that is not a refusal.
const NOT_RUN: &[(&str, &[&str])] = &[];

/// Longer than any case takes in a debug build, many times over.
const TIMEOUT: Duration = Duration::from_secs(600);

/// Cases running at once, each on one executor at a time.
const WORKERS: usize = 4;

/// One query of the matrix: a line of `cases.jsonl`.
#[derive(Deserialize)]
struct Case {
    id: String,
    feature: String,
    /// The file of its one table, `hits`, where `tables` names none.
    #[serde(default)]
    file: String,
    /// Its tables' files, by name.
    #[serde(default)]
    tables: BTreeMap<String, Vec<String>>,
    sql: String,
    /// A randomized ClickBench query, which reads `hits` with [`CLICKBENCH_TYPES`].
    #[serde(skip)]
    clickbench: bool,
}

impl Case {
    /// Each table's name and files.
    fn tables(&self) -> Vec<(&str, Vec<PathBuf>)> {
        if self.tables.is_empty() {
            return vec![("hits", vec![root().join(&self.file)])];
        }
        let paths = |files: &Vec<String>| files.iter().map(|file| root().join(file)).collect();
        (self.tables.iter())
            .map(|(name, files)| (name.as_str(), paths(files)))
            .collect()
    }
}

/// The types ClickBench's DuckDB table gives the integers the sample stores, as the oracle's
/// view reads them (`scripts/feature-matrix-answers.ts`).
const CLICKBENCH_TYPES: &[(&str, &str)] = &[
    ("EventTime", "TIMESTAMP_S"),
    ("ClientEventTime", "TIMESTAMP_S"),
    ("LocalEventTime", "TIMESTAMP_S"),
    ("EventDate", "DATE"),
];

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

/// The stage of WCOL a run stopped at, or its answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    Parse,
    LogicalPlan,
    PhysicalPlan,
    Execution,
    Answer,
}

impl Stage {
    /// Where an error of `failed` stopped a run: the parser names the byte it stopped at, and
    /// the SQL planner says what of the SQL it does not support; any other refusal to plan is
    /// the physical planner's.
    fn of(failed: Failed, message: &str) -> Self {
        let parsed = message
            .rsplit_once(" at ")
            .is_some_and(|(_, at)| !at.is_empty() && at.bytes().all(|byte| byte.is_ascii_digit()));
        match failed {
            Failed::Running => Stage::Execution,
            Failed::Planning if parsed => Stage::Parse,
            Failed::Planning if message.contains("sql is not supported by the planner") => {
                Stage::LogicalPlan
            }
            Failed::Planning => Stage::PhysicalPlan,
        }
    }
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

/// How a run of `case` ended against DuckDB's `answer`, and the stage it stopped at.
fn run(case: &Case, answer: &Answer, nodes: u32, executor: Executor) -> (Stage, Ended) {
    run_with(case, answer, nodes, executor, None)
}

/// [`run`], its exchanges fixed at `hash_reducers` reducers or window tasks, if any.
fn run_with(
    case: &Case,
    answer: &Answer,
    nodes: u32,
    executor: Executor,
    hash_reducers: Option<u32>,
) -> (Stage, Ended) {
    let run = FileRun {
        table: "hits",
        types: if case.clickbench {
            CLICKBENCH_TYPES
        } else {
            &[]
        },
        batch_rows: 32_768,
        nodes,
        executor,
        budget: None,
        hash_reducers,
    };
    let tables = case.tables();
    let ours = catch_unwind(AssertUnwindSafe(|| {
        staged_tables_answer(&tables, &case.sql, &run)
    }));
    let json = match ours {
        Err(_) => return (Stage::Execution, Ended::Failed("panicked".into())),
        Ok(Err((failed, err))) => {
            let stage = Stage::of(failed, err.as_str());
            return match err.class() {
                ErrorClass::Refused | ErrorClass::BadInput => {
                    (stage, Ended::Refused(err.to_string()))
                }
                class => (stage, Ended::Failed(format!("{class:?}: {err}"))),
            };
        }
        Ok(Ok(json)) => json,
    };
    let ours: Value = serde_json::from_str(&json).unwrap();
    let rows: Vec<Vec<Value>> = serde_json::from_value(ours["rows"].clone()).unwrap();
    let ended = match &answer.rows {
        None => Ended::Wrong(format!("DuckDB refuses, WCOL answers {json:.300}")),
        Some(theirs) if same_rows(&rows, theirs, answer) => Ended::Match,
        Some(theirs) => {
            let theirs = serde_json::to_string(theirs).unwrap();
            Ended::Wrong(format!("WCOL {json:.300}, DuckDB {theirs:.300}"))
        }
    };
    (Stage::Answer, ended)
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
    let exact = |row: &Vec<Value>| {
        let cells = row.iter().enumerate();
        jobs::sort_key(
            cells
                .filter(|(column, _)| !estimate(*column))
                .map(|(_, cell)| cell),
        )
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

/// The randomized ClickBench queries' cases, after the matrix's own.
const RANDOMIZED: &str = "tests/fixtures/features/random-clickbench.jsonl";

/// Every case, the matrix's own and then the randomized ClickBench queries, and how many are
/// the matrix's own.
fn cases() -> (Vec<Case>, usize) {
    let read = |file: &str| std::fs::read_to_string(root().join(file)).unwrap();
    let mut cases: Vec<Case> = lines(&read("tests/fixtures/features/cases.jsonl"));
    let own = cases.len();
    let randomized = lines::<Case>(&read(RANDOMIZED));
    cases.extend(randomized.into_iter().map(|case| Case {
        clickbench: true,
        ..case
    }));
    (cases, own)
}

#[test]
fn every_case_ends_as_the_matrix_expects() {
    let (cases, own) = cases();
    let randomized = &cases[own..];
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
                let runs = executors().map(|(on, nodes, executor)| {
                    let (stage, ended) = run(case, answer, nodes, executor);
                    (on, stage, ended)
                });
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
    let mut stages = Vec::new();
    for ((case, _, expect), runs) in run_cases.iter().zip(ended) {
        let runs = runs.unwrap();
        if randomized.iter().any(|random| random.id == case.id) {
            let (_, stage, ended) = &runs[0];
            println!("{}\t{stage:?}\t{ended}", case.id);
            stages.push((*stage, matches!(ended, Ended::Match)));
        }
        for (on, _, ended) in runs.iter().filter(|(.., ended)| !ended.is(*expect)) {
            let (id, feature, sql) = (&case.id, &case.feature, &case.sql);
            failures.push(format!(
                "{id}\t{on}\texpected {expect:?}\t{ended}\t{feature}\t{sql}"
            ));
        }
    }
    let count = |stage| stages.iter().filter(|(at, _)| *at == stage).count();
    let matched = stages.iter().filter(|(_, matched)| *matched).count();
    println!(
        "randomized ClickBench, {} queries: stopped at parse {}, logical plan {}, physical plan \
         {}, execution {}; answered {}, {matched} as DuckDB does",
        stages.len(),
        count(Stage::Parse),
        count(Stage::LogicalPlan),
        count(Stage::PhysicalPlan),
        count(Stage::Execution),
        count(Stage::Answer),
    );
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

/// Every window case that matches DuckDB matches it too with its windows' rows exchanged by
/// their partition keys' hash to four window tasks, the plan a large table's would take, on one
/// thread and on four; as does every other case of those queries' exchanges, fixed at four.
#[test]
fn window_cases_match_through_the_window_exchange() {
    let (cases, _) = cases();
    let answers = answers();
    let windowed = (cases.iter().zip(&answers)).filter(|(case, answer)| {
        case.sql.contains(" OVER") && expectation(case, answer) == Expect::Match
    });
    let mut failures = Vec::new();
    let mut ran = 0;
    for (case, answer) in windowed {
        ran += 1;
        for (on, nodes, executor) in executors() {
            let (_, ended) = run_with(case, answer, nodes, executor, Some(4));
            if !ended.is(Expect::Match) {
                failures.push(format!("{}\t{on}\t{ended}\t{}", case.id, case.sql));
            }
        }
    }
    println!("{ran} window cases through four window tasks");
    assert!(ran > 0, "no window case matches");
    assert!(
        failures.is_empty(),
        "{} of {ran}:\n{}",
        failures.len(),
        failures.join("\n")
    );
}

#[test]
fn a_case_file_is_in_the_repository() {
    for case in cases().0 {
        for path in case.tables().iter().flat_map(|(_, paths)| paths) {
            assert!(path.is_file(), "{}: {}", case.id, path.display());
        }
    }
}

/// Rows in any order pair by what their numbers are, not by how each side writes them. Those that
/// differ still do, and rows in another order are the same only where the order is not checked.
#[test]
fn rows_pair_however_their_numbers_are_written() {
    let rows = |json: &str| -> Vec<Vec<Value>> { serde_json::from_str(json).unwrap() };
    for (ours, theirs, in_order, in_any) in [
        ("[[1.0],[2.5]]", "[[1],[2.5]]", true, true),
        ("[[1],[2.5],[10]]", "[[10],[1],[2.5]]", false, true),
        ("[[1e16],[12.0]]", "[[10000000000000000],[12]]", true, true),
        ("[[-0.0],[-5.0]]", "[[0],[-5]]", true, true),
        (
            r#"[[2.00,"b"],[2.0,"a"]]"#,
            r#"[[2,"a"],[2,"b"]]"#,
            false,
            true,
        ),
        ("[[1],[2]]", "[[1.5],[2]]", false, false),
        ("[[1.0],[1.0],[10.0]]", "[[1],[10],[10]]", false, false),
        (r#"[["1"],[2.0]]"#, "[[1],[2]]", false, false),
        // One past 2^53 is a text, so that its last digit counts.
        (
            r#"[["9007199254740993"]]"#,
            r#"[["9007199254740992"]]"#,
            false,
            false,
        ),
    ] {
        for (ordered, same) in [(true, in_order), (false, in_any)] {
            let answer = format!(r#"{{"id":"","rows":[],"ordered":{ordered}}}"#);
            let answer: Answer = serde_json::from_str(&answer).unwrap();
            let by_matrix = same_rows(&rows(ours), &rows(theirs), &answer);
            let json = |rows: &str| format!(r#"{{"rows":{rows}}}"#);
            let by_jobs = jobs::same_answer(&json(ours), &json(theirs), ordered);
            assert_eq!(
                (by_matrix, by_jobs),
                (same, same),
                "{ours} {theirs} {ordered}"
            );
        }
    }
}
