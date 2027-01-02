//! MIN and MAX of more text columns than a row of values 16 KiB long would fit a frame: each
//! holds an equal share of the frame (`Schema::max_text`), a value of that length answered and
//! one a byte longer refused, never cut.
//!
//! `tests/fixtures/wide_texts/wide_texts.parquet`, written by DuckDB: 3 000 rows in two row
//! groups, `g` BIGINT and `k` VARCHAR of 300 groups, `a` to `d` VARCHAR of a few to some 50
//! bytes, `longest` and `longer` VARCHAR, 'm' but for one row, whose values are 8 158 and 8 159
//! bytes long: the longest eight texts by an integer key hold, and one past it.

#[path = "../common/duckdb.rs"]
mod duckdb;
#[path = "../common/jobs.rs"]
mod jobs;

use duckdb::duckdb_answers;
use jobs::{
    executors, fixture_path, json_job, native_answer, same_answer, table_answer, FileRun,
    FILE_BUDGET,
};
use wcol_host::run_native::{run_native, Source};
use wcol_plan::plan::job_plan::{JobPlan, JsonGraph, Stage};

const WIDE: &str = "wide_texts/wide_texts.parquet";
/// Two reducers whose group target is the least, so that each spills.
const SPILLED: &str = r#","hashReducers":2,"groupSpill":true,"targetGroupBytes":2048"#;
const RESIDENT: &str = r#","hashReducers":2"#;

const QUERIES: [&str; 4] = [
    // Eight texts, the longest value at their limit.
    "SELECT g, MIN(a), MAX(a), MIN(b), MAX(b), MIN(c), MAX(c), MIN(longest), MAX(longest) FROM t \
     GROUP BY g",
    // Without a GROUP BY.
    "SELECT MIN(a), MAX(a), MIN(b), MAX(b), MIN(c), MAX(c), MIN(longest), MAX(longest) FROM t",
    // A string key, which takes a share of the frame too.
    "SELECT k, MIN(a), MAX(a), MIN(b), MAX(b), MIN(c), MAX(c), MIN(d), MAX(d), COUNT(*), SUM(g) \
     FROM t GROUP BY k",
    // Sixteen.
    "SELECT g, MIN(a), MAX(a), MIN(b), MAX(b), MIN(c), MAX(c), \
     MIN(UPPER(a)), MAX(UPPER(a)), MIN(UPPER(b)), MAX(UPPER(b)), MIN(UPPER(c)), MAX(UPPER(c)) \
     FROM t GROUP BY g",
];

#[test]
fn many_text_mins_and_maxes_answer_resident_or_spilled() {
    let path = fixture_path(WIDE);
    let file = std::fs::read(&path).unwrap();
    let expected = duckdb_answers(&path, "wide_texts", &QUERIES);
    for (at, (sql, expected)) in QUERIES.iter().zip(&expected).enumerate() {
        for hints in [RESIDENT, SPILLED] {
            let plan = json_job(&file, sql, 3, hints);
            for executor in executors() {
                let answer = native_answer(&file, &plan, executor);
                assert!(
                    same_answer(&answer, expected, false),
                    "{sql} {hints} {executor:?}"
                );
            }
        }
        // The grouped queries do spill.
        if at == 0 || at == 2 {
            let JobPlan::Json(Stage::Last, JsonGraph { exec, .. }) =
                json_job(&file, sql, 3, SPILLED)
            else {
                panic!("expected a json plan");
            };
            let executor = executors().next().unwrap();
            let run = run_native(&exec, &[Source::Memory(&file)], executor, u64::MAX, |_| {
                Vec::new()
            })
            .unwrap();
            assert!(run.spilled_bytes > 0, "{sql}");
        }
    }
}

/// A ROLLUP's coarser sets take each key as a text MIN, so five keys are five of them, beside
/// the query's own: TPC-DS's shape.
const ROLLUP: [&str; 1] = [
    "SELECT a, b, c, d, k, COUNT(*), MIN(longest), MAX(longest) FROM t \
     WHERE g < 20 GROUP BY ROLLUP (a, b, c, d, k)",
];

#[test]
fn a_rollup_of_many_text_keys_answers() {
    let path = fixture_path(WIDE);
    let expected = duckdb_answers(&path, "wide_texts_rollup", &ROLLUP);
    for executor in executors() {
        let run = FileRun {
            table: "t",
            types: &[],
            batch_rows: 1024,
            nodes: 3,
            executor,
            budget: Some(FILE_BUDGET),
            hash_reducers: Some(2),
        };
        let answer = table_answer(&path, ROLLUP[0], &run).unwrap();
        assert!(same_answer(&answer, &expected[0], false), "{executor:?}");
    }
}

#[test]
fn a_value_one_byte_past_the_texts_share_is_refused_by_name() {
    let file = std::fs::read(fixture_path(WIDE)).unwrap();
    let sql = "SELECT g, MIN(a), MAX(a), MIN(b), MAX(b), MIN(c), MAX(c), MIN(longer), MAX(longer) \
               FROM t GROUP BY g";
    let JobPlan::Json(Stage::Last, JsonGraph { exec, .. }) = json_job(&file, sql, 3, RESIDENT)
    else {
        panic!("expected a json plan");
    };
    for executor in executors() {
        let run = run_native(&exec, &[Source::Memory(&file)], executor, u64::MAX, |_| {
            Vec::new()
        });
        let error = run.map(drop).unwrap_err().to_string();
        assert!(
            error.contains("is longer than 8158 bytes: it is refused, never cut"),
            "{error}"
        );
    }
}
