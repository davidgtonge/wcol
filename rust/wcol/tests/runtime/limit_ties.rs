//! A LIMIT that cuts through tied rows keeps the same rows whichever scan arrives first: after
//! the query's own ORDER BY keys, rows compare by every result column in `SELECT` order,
//! ascending, NULLs last, as DuckDB orders `ORDER BY …, 1, 2, …, n`
//! (`wcol_plan::plan::sql_parser::break_ties_at_limit`). The DuckDB queries below spell that
//! order out, as the ClickBench oracle does.
//!
//! `tests/fixtures/ties/duckdb_ties.parquet`, written by DuckDB: 6 144 rows in three row
//! groups of 2 048, columns `e` BIGINT (the order key, NULL on two rows), `s` VARCHAR, `n`
//! BIGINT, `g` VARCHAR and `x` BIGINT.
//! - Ten rows share the smallest `e` (0) across all three row groups, their `s` in an order no
//!   scan reads them in: '' twice, 'ab' twice, 'alpha', 'b', 'beta', 'zeta', 'Ålpha' (after
//!   'z' in bytes) and NULL, with `n` from -7 to 9.
//! - Four share the largest `e` (99 999), one with a NULL `s`.
//! - Six groups of `g` ('', 'ab', 'b', 'c', 'Ålpha' and NULL) tie at `SUM(x) = 100` behind
//!   'top' (500), each group's rows in one or two row groups, their `MIN(n)` in another order.

#[path = "../common/duckdb.rs"]
mod duckdb;
#[path = "../common/jobs.rs"]
mod jobs;

use duckdb::duckdb_answers;
use jobs::{executors, fixture_path, json_job, json_rows, native_answer};
use wcol_plan::plan::job_plan::JobPlan;
use wcol_plan::plan::{ExecutionPlan, TaskProgram};

const TIES: &str = "ties/duckdb_ties.parquet";

/// Row top-k: each query, then DuckDB's with its ties broken by every result column.
const ROWS: [(&str, &str); 6] = [
    (
        "SELECT s, n FROM t ORDER BY e LIMIT 5",
        "SELECT s, n FROM t ORDER BY e, 1, 2 LIMIT 5",
    ),
    // Q24's shape: one printed column, filtered on itself.
    (
        "SELECT s FROM t WHERE s <> '' ORDER BY e LIMIT 6",
        "SELECT s FROM t WHERE s <> '' ORDER BY e, 1 LIMIT 6",
    ),
    // The tenth tied row is the NULL one: NULLs last leaves it out.
    (
        "SELECT s FROM t ORDER BY e LIMIT 9",
        "SELECT s FROM t ORDER BY e, 1 LIMIT 9",
    ),
    // Negative numbers first.
    (
        "SELECT n, s FROM t ORDER BY e LIMIT 3",
        "SELECT n, s FROM t ORDER BY e, 1, 2 LIMIT 3",
    ),
    (
        "SELECT s, n FROM t ORDER BY e DESC LIMIT 3",
        "SELECT s, n FROM t ORDER BY e DESC, 1, 2 LIMIT 3",
    ),
    (
        "SELECT s, n FROM t ORDER BY e LIMIT 4 OFFSET 3",
        "SELECT s, n FROM t ORDER BY e, 1, 2 LIMIT 4 OFFSET 3",
    ),
];

/// GROUP BY top-k by a sum, which every reducer sends whole to the finaliser.
const GROUPS: [(&str, &str); 3] = [
    (
        "SELECT g, SUM(x) AS total FROM t GROUP BY g ORDER BY total DESC LIMIT 4",
        "SELECT g, SUM(x) AS total FROM t GROUP BY g ORDER BY total DESC, 1, 2 LIMIT 4",
    ),
    // The key is not printed: ties go by the first printed column, not by the key.
    (
        "SELECT MIN(n) AS m, SUM(x) AS total FROM t GROUP BY g ORDER BY total DESC LIMIT 3",
        "SELECT MIN(n) AS m, SUM(x) AS total FROM t GROUP BY g ORDER BY total DESC, 1, 2 LIMIT 3",
    ),
    (
        "SELECT g, SUM(x) AS total FROM t GROUP BY g ORDER BY total DESC LIMIT 3 OFFSET 2",
        "SELECT g, SUM(x) AS total FROM t GROUP BY g ORDER BY total DESC, 1, 2 LIMIT 3 OFFSET 2",
    ),
];

/// How many of `plan`'s tasks run `program`.
fn tasks(plan: &JobPlan, program: fn(&TaskProgram) -> bool) -> usize {
    let JobPlan::Json {
        exec: ExecutionPlan::Graph { tasks, .. },
        ..
    } = plan
    else {
        panic!("expected a json graph");
    };
    tasks.iter().filter(|task| program(&task.program)).count()
}

/// Every query of `queries` gives DuckDB's rows, in order, for each of `plans` (nodes and job
/// hints) on every executor: tier order, seeds that pick tasks and delay reads at random, and
/// threads.
fn check(golden: &str, queries: &[(&str, &str)], plans: &[(u32, &str)]) {
    let file = std::fs::read(fixture_path(TIES)).unwrap();
    let duck: Vec<&str> = queries.iter().map(|(_, duck)| *duck).collect();
    let answers = duckdb_answers(&fixture_path(TIES), golden, &duck);
    for ((sql, _), expected) in queries.iter().zip(&answers) {
        let expected = json_rows(expected, false);
        for &(nodes, hints) in plans {
            let plan = json_job(&file, sql, nodes, hints);
            for executor in executors() {
                let rows = json_rows(&native_answer(&file, &plan, executor), false);
                assert_eq!(rows, expected, "{sql} on {nodes}{hints}, {executor:?}");
            }
        }
    }
}

#[test]
fn a_row_topk_keeps_the_same_tied_rows_on_every_executor() {
    let file = std::fs::read(fixture_path(TIES)).unwrap();
    // Three scans claim the three row groups, so the tied rows reach the root in the order
    // the scans finish.
    let scans = |sql| {
        tasks(&json_job(&file, sql, 3, ""), |p| {
            matches!(p, TaskProgram::Scan(_))
        })
    };
    assert_eq!(scans(ROWS[0].0), 3);
    check("limit_ties_rows", &ROWS, &[(1, ""), (3, "")]);
}

#[test]
fn a_group_topk_keeps_the_same_tied_groups_on_every_executor() {
    let file = std::fs::read(fixture_path(TIES)).unwrap();
    let reducers = |sql| {
        let plan = json_job(&file, sql, 3, r#","hashReducers":2"#);
        tasks(&plan, |p| matches!(p, TaskProgram::Reducer(_)))
    };
    assert_eq!(reducers(GROUPS[0].0), 2);
    check(
        "limit_ties_groups",
        &GROUPS,
        &[(1, ""), (3, ""), (3, r#","hashReducers":2"#)],
    );
}
