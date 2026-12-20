//! The feature matrix: every case of `tests/fixtures/features/cases.jsonl`, a query over a small
//! file beside it, a vendored DuckDB test file or the 500k ClickBench sample (as table `hits`),
//! then every query of two randomized ClickBench runs (`random-clickbench.jsonl`, as written, with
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
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
use std::sync::mpsc;
use std::time::Duration;

use jobs::{staged_answer, Failed, FileRun};
use serde::Deserialize;
use serde_json::Value;
use wcol::run_native::{Executor, Order, Threads};
use wcol_data::error::ErrorClass;
use wcol_parquet::codec::Codec;

/// Cases WCOL refuses today and should one day run, by what each needs.
const KNOWN_GAPS: &[(&str, &[&str])] = &[
    ("a table named in another case", &["X02"]),
    (
        "regular expressions with the classes the regex build leaves out: \\d, \\w, \\s, \\b \
         and \\p",
        &["F44f"],
    ),
    ("LIKE with ESCAPE", &["F41"]),
    (
        "arithmetic but a column plus an integer",
        &[
            "E02", "E03", "E04", "E05", "E41", "F14", "F15", "F16", "F17", "F18", "A45", "O03",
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
        "a CTE or derived table that groups its rows, and subqueries in expressions",
        &[
            "F32", "S02", "S03", "S36", "S37", "S38", "S39", "S40", "S41", "S42", "S43", "S44",
            "S45", "S47",
        ],
    ),
    (
        "joins, set operations, window functions, PIVOT, UNNEST, recursive CTEs, EXISTS and \
         correlated subqueries",
        &[
            "S04", "S05", "S06", "S07", "S08", "S09", "S10", "S11", "S12", "S13", "S14", "S23",
            "S24", "S35", "S48",
        ],
    ),
    (
        "USING SAMPLE, * EXCLUDE, * REPLACE and read_parquet",
        &["S15", "S16", "S17", "S20"],
    ),
    ("a keyword as an alias", &["X12"]),
    ("LIST and STRUCT columns", &["P12", "P13"]),
    (
        "unsigned 32- and 64-bit columns whose statistics do not prove every value fits the \
         signed type, which the planner refuses rather than widen",
        &["T05", "T06"],
    ),
    ("LZ4_RAW and Brotli pages", &["P05", "P06"]),
    ("BYTE_STREAM_SPLIT floats", &["P10b"]),
    (
        "a text range or a text NOT IN the scan's fused filter does not run",
        &["F12", "F12b", "F31", "F31b", "F31c", "F31d"],
    ),
    (
        "randomized ClickBench queries of scalar expressions alone: CASE with more than one \
         WHEN, or a number or an expression for a value; LOWER, UPPER, TRIM, REPLACE, \
         SUBSTRING, CHAR_LENGTH and CAST; || and arithmetic of two expressions; and predicates \
         and comparisons of them",
        &[
            "Ra024", "Ra031", "Ra037", "Ra048", "Ra055", "Ra061", "Ra069", "Ra075", "Ra083",
            "Ra089", "Ra095", "Rb026", "Rb032", "Rb038", "Rb051", "Rb057", "Rb064", "Rb070",
            "Rb074", "Rb091", "Rb100",
        ],
    ),
    (
        "randomized ClickBench queries that read a CTE or derived table that groups or limits its \
         rows (multi-stage aggregation), besides scalar expressions",
        &[
            "Ra002", "Ra016", "Ra019", "Ra032", "Ra043", "Ra057", "Ra063", "Ra073", "Ra090",
            "Ra093", "Ra097", "Rb016", "Rb021", "Rb042", "Rb043", "Rb055", "Rb082", "Rb085",
            "Rb089", "Rb099",
        ],
    ),
    (
        "randomized ClickBench queries with window functions, besides the above",
        &[
            "Ra008", "Ra014", "Ra026", "Ra033", "Ra039", "Ra040", "Ra045", "Ra049", "Ra051",
            "Ra060", "Ra064", "Ra065", "Ra070", "Ra078", "Ra081", "Ra086", "Ra092", "Ra096",
            "Ra100", "Rb006", "Rb010", "Rb011", "Rb014", "Rb024", "Rb031", "Rb036", "Rb037",
            "Rb041", "Rb044", "Rb046", "Rb052", "Rb060", "Rb062", "Rb065", "Rb066", "Rb072",
            "Rb073", "Rb078", "Rb079", "Rb081", "Rb084", "Rb088", "Rb090", "Rb096", "Rb097",
        ],
    ),
    (
        "randomized ClickBench queries with joins, or IN, EXISTS or scalar subqueries, besides the \
         above",
        &[
            "Ra001", "Ra003", "Ra004", "Ra006", "Ra007", "Ra009", "Ra011", "Ra013", "Ra015",
            "Ra018", "Ra021", "Ra022", "Ra023", "Ra027", "Ra028", "Ra029", "Ra034", "Ra035",
            "Ra036", "Ra041", "Ra042", "Ra046", "Ra047", "Ra052", "Ra053", "Ra054", "Ra056",
            "Ra058", "Ra059", "Ra062", "Ra067", "Ra068", "Ra071", "Ra074", "Ra076", "Ra077",
            "Ra079", "Ra080", "Ra084", "Ra085", "Ra087", "Ra091", "Ra094", "Ra099", "Rb001",
            "Rb002", "Rb004", "Rb005", "Rb008", "Rb009", "Rb013", "Rb017", "Rb018", "Rb019",
            "Rb022", "Rb023", "Rb027", "Rb028", "Rb030", "Rb033", "Rb034", "Rb039", "Rb047",
            "Rb048", "Rb049", "Rb050", "Rb053", "Rb054", "Rb058", "Rb059", "Rb061", "Rb063",
            "Rb068", "Rb069", "Rb071", "Rb075", "Rb076", "Rb077", "Rb080", "Rb083", "Rb086",
            "Rb093", "Rb094", "Rb095",
        ],
    ),
    (
        "randomized ClickBench queries with UNION, INTERSECT or EXCEPT, besides the above",
        &[
            "Ra005", "Ra010", "Ra012", "Ra017", "Ra020", "Ra025", "Ra030", "Ra038", "Ra044",
            "Ra050", "Ra066", "Ra072", "Ra082", "Ra088", "Ra098", "Rb003", "Rb007", "Rb012",
            "Rb015", "Rb020", "Rb025", "Rb029", "Rb035", "Rb040", "Rb045", "Rb056", "Rb067",
            "Rb087", "Rb092", "Rb098",
        ],
    ),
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
const KNOWN_WRONG: &[(&str, &[&str])] = &[(
    "DuckDB cannot read Hadoop's LZ4 framing; WCOL answers from the footer alone",
    &["P07"],
)];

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
    let run = FileRun {
        table: "hits",
        batch_rows: 32_768,
        nodes,
        executor,
        budget: None,
    };
    let path = root().join(&case.file);
    let ours = catch_unwind(AssertUnwindSafe(|| staged_answer(&path, &case.sql, &run)));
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

/// The randomized ClickBench queries' cases, after the matrix's own.
const RANDOMIZED: &str = "tests/fixtures/features/random-clickbench.jsonl";

/// Every case, the matrix's own and then the randomized ClickBench queries, and how many are
/// the matrix's own.
fn cases() -> (Vec<Case>, usize) {
    let read = |file: &str| std::fs::read_to_string(root().join(file)).unwrap();
    let mut cases: Vec<Case> = lines(&read("tests/fixtures/features/cases.jsonl"));
    let own = cases.len();
    cases.extend(lines::<Case>(&read(RANDOMIZED)));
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

#[test]
fn a_case_file_is_in_the_repository() {
    for case in cases().0 {
        let path = root().join(&case.file);
        assert!(Path::new(&path).is_file(), "{}: {}", case.id, case.file);
    }
}
