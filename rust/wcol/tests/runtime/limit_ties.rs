//! A LIMIT that cuts through tied rows keeps the same rows whichever scan arrives first: after
//! the query's own ORDER BY keys, rows compare by every result column in `SELECT` order,
//! ascending, NULLs last, as DuckDB orders `ORDER BY …, 1, 2, …, n`
//! (`wcol_plan::plan::sql_parser::break_ties_at_limit`). The DuckDB queries below spell that
//! order out, as the ClickBench oracle does. A late read is the exception: it picks its rows by
//! the query's own keys, then by row id (file position).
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
//! - `k` BIGINT and `v` VARCHAR count ties where a group key's canonical bytes sort otherwise:
//!   `k` -3, 2 and 7 three times each (negative integers after positive ones in bytes), `v`
//!   'abc', 'b' and 'zz' (shorter strings first in bytes), and (`k`, `v`) pairs (-9, 'w'),
//!   (1, 'x'), (1, NULL) and (NULL, 'x') twice each (bytes put the NULL `k` before the NULL
//!   `v`). The other rows' `k` and `v` are distinct, so a reducer of a small target spills.

#[path = "../common/duckdb.rs"]
mod duckdb;
#[path = "../common/jobs.rs"]
mod jobs;

use duckdb::duckdb_answers;
use jobs::{
    capped_json_body, executors, fixture_path, hits_subset_path, job, json_job, json_rows,
    last_json_job, native_answer,
};
use wcol_aggregate::Cut;
use wcol_exec::program::types::{KeyOrder, SortKey, SortTarget};
use wcol_host::run_native::{run_native, Executor, Order, Source};
use wcol_plan::plan::job_plan::{JobPlan, JsonGraph, Stage};
use wcol_plan::plan::late_rows::plan_late_pick;
use wcol_plan::plan::{
    plan_sql, ExecutionGraph, ExecutionPlan, PhysicalPlannerConfig, Shape, TaskProgram,
};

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

/// GROUP BY top-k by a count, which every reducer ranks: it sends only its first groups in rank
/// order, the count's ties going by the group keys in select order. Each query cuts through
/// groups that canonical key bytes would order otherwise.
const RANKED: [(&str, &str); 6] = [
    (
        "SELECT k, COUNT(*) AS c FROM t GROUP BY k ORDER BY c DESC LIMIT 3",
        "SELECT k, COUNT(*) AS c FROM t GROUP BY k ORDER BY c DESC, 1, 2 LIMIT 3",
    ),
    (
        "SELECT v, COUNT(*) AS c FROM t GROUP BY v ORDER BY c DESC LIMIT 3",
        "SELECT v, COUNT(*) AS c FROM t GROUP BY v ORDER BY c DESC, 1, 2 LIMIT 3",
    ),
    (
        "SELECT k, v, COUNT(*) AS c FROM t GROUP BY k, v ORDER BY c DESC LIMIT 4",
        "SELECT k, v, COUNT(*) AS c FROM t GROUP BY k, v ORDER BY c DESC, 1, 2, 3 LIMIT 4",
    ),
    // Ties go by `v`, then `k`: the select list's order, not the GROUP BY's.
    (
        "SELECT v, k, COUNT(*) AS c FROM t GROUP BY k, v ORDER BY c DESC LIMIT 4",
        "SELECT v, k, COUNT(*) AS c FROM t GROUP BY k, v ORDER BY c DESC, 1, 2, 3 LIMIT 4",
    ),
    (
        "SELECT k, COUNT(*) AS c FROM t GROUP BY k ORDER BY c DESC LIMIT 2 OFFSET 2",
        "SELECT k, COUNT(*) AS c FROM t GROUP BY k ORDER BY c DESC, 1, 2 LIMIT 2 OFFSET 2",
    ),
    // The NULL group ties with 'w' at the cut: NULLs last leaves it out.
    (
        "SELECT v, COUNT(*) AS c FROM t GROUP BY v ORDER BY c DESC LIMIT 3 OFFSET 3",
        "SELECT v, COUNT(*) AS c FROM t GROUP BY v ORDER BY c DESC, 1, 2 LIMIT 3 OFFSET 3",
    ),
];

/// A text key's most counted groups, which a job that reads enough rows picks by the text's
/// fingerprint ([`BY_FINGERPRINT`]): 'top' has five rows, 'x' four and the next `v` three, so
/// the cut falls between no tied groups.
const TOP: [(&str, &str); 1] = [(
    "SELECT v, COUNT(*) AS c FROM t GROUP BY v ORDER BY c DESC LIMIT 2",
    "SELECT v, COUNT(*) AS c FROM t GROUP BY v ORDER BY c DESC, 1, 2 LIMIT 2",
)];

/// Two reducers whose group target is the least, so that each spills.
const SPILLED: &str = r#","hashReducers":2,"groupSpill":true,"targetGroupBytes":2048"#;

/// A job whose few rows are enough for it to group a text key by its fingerprint.
const BY_FINGERPRINT: &str = r#","fingerprintRows":1"#;

/// How many of `plan`'s tasks run `program`.
fn tasks(plan: &JobPlan, program: fn(&TaskProgram) -> bool) -> usize {
    let JobPlan::Json(
        Stage::Last,
        JsonGraph {
            exec: ExecutionPlan::Graph(ExecutionGraph { tasks, .. }),
            ..
        },
    ) = plan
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
            for executor in executors() {
                let plan = last_json_job(&file, sql, nodes, hints, executor);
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

#[test]
fn a_ranked_count_keeps_the_same_tied_groups_resident_or_spilled() {
    let file = std::fs::read(fixture_path(TIES)).unwrap();
    let ties: [&[u32]; 6] = [&[0], &[0], &[0, 1], &[1, 0], &[0], &[0]];
    for ((sql, _), ties) in RANKED.iter().zip(ties) {
        let ranks = |plan: &JobPlan| {
            let JobPlan::Json(
                Stage::Last,
                JsonGraph {
                    exec: ExecutionPlan::Graph(ExecutionGraph { tasks, .. }),
                    ..
                },
            ) = plan
            else {
                panic!("expected a json graph");
            };
            let ranks = tasks.iter().filter_map(|task| match &task.program {
                TaskProgram::Reducer(reducer) => Some((reducer.cut, reducer.ties.clone())),
                _ => None,
            });
            ranks.collect::<Vec<_>>()
        };
        let ranked = vec![(Cut::Rank(0), ties.to_vec()); 2];
        assert_eq!(ranks(&json_job(&file, sql, 3, SPILLED)), ranked, "{sql}");
    }
    let resident = r#","hashReducers":2"#;
    for (hints, spills) in [(resident, false), (SPILLED, true)] {
        let JobPlan::Json(Stage::Last, JsonGraph { exec, .. }) =
            json_job(&file, RANKED[0].0, 3, hints)
        else {
            panic!("expected a json plan");
        };
        for executor in executors() {
            let run = run_native(&exec, &[Source::Memory(&file)], executor, u64::MAX, |_| {
                Vec::new()
            })
            .unwrap();
            assert_eq!(run.spilled_bytes > 0, spills, "{hints}, {executor:?}");
        }
    }
    check("limit_ties_ranked", &RANKED, &[(3, resident), (3, SPILLED)]);
}

/// A text key's few most counted groups are picked by the text's fingerprint, resident or
/// spilled, and their text is read back by row id, in a graph with no reducer. Where the cut
/// falls between tied groups (`RANKED`'s counts of `v`), the job's last graph is its one graph
/// instead, whose reducers rank by the text. A job that reads as few rows as these runs as
/// its one graph unless it says otherwise.
#[test]
fn a_text_keys_most_counted_groups_are_picked_by_fingerprint() {
    let file = std::fs::read(fixture_path(TIES)).unwrap();
    let one_graph = json_job(&file, TOP[0].0, 3, "");
    assert!(matches!(one_graph, JobPlan::Json(Stage::Last, _)));
    let resident = format!(r#","hashReducers":2{BY_FINGERPRINT}"#);
    let spilled = format!("{SPILLED}{BY_FINGERPRINT}");
    let (resident, spilled) = (resident.as_str(), spilled.as_str());
    let spills = |hints| {
        let JobPlan::Json(Stage::Step, JsonGraph { exec, .. }) =
            json_job(&file, TOP[0].0, 3, hints)
        else {
            panic!("its groups are not picked by fingerprint");
        };
        let tiers = Executor::from(Order::Tiers);
        let run = run_native(&exec, &[Source::Memory(&file)], tiers, u64::MAX, |_| {
            Vec::new()
        });
        run.unwrap().spilled_bytes > 0
    };
    assert_eq!([spills(resident), spills(spilled)], [false, true]);
    let reducers = |sql| {
        let first = json_job(&file, sql, 3, spilled);
        assert!(matches!(first, JobPlan::Json(Stage::Step, _)), "{sql}");
        let last = last_json_job(&file, sql, 3, spilled, Order::Tiers);
        tasks(&last, |p| matches!(p, TaskProgram::Reducer(_)))
    };
    assert_eq!(reducers(TOP[0].0), 0);
    assert_eq!(reducers(RANKED[1].0), 2);
    let plans = [(1, BY_FINGERPRINT), (3, resident), (3, spilled)];
    check("limit_ties_top", &TOP, &plans);
    check("limit_ties_ranked", &[RANKED[1], RANKED[5]], &plans[1..]);
}

/// A LIMIT with no ORDER BY may keep any of the groups: each reducer, holding its groups whole,
/// sends the root only `skip + fetch` of them, resident or spilled, each as the whole query has
/// it. Its first group key is text: under an integer one the scans keep the smallest groups
/// instead (the next test).
#[test]
fn an_unordered_limit_sends_the_root_only_as_many_whole_groups() {
    let file = std::fs::read(fixture_path(TIES)).unwrap();
    let grouped = "SELECT v, k, COUNT(*) AS c FROM t GROUP BY v, k";
    let whole = job(&capped_json_body(grouped, 100_000), &[&file], 3);
    let all = json_rows(&native_answer(&file, &whole, Order::Tiers), false);
    let sql = format!("{grouped} LIMIT 4 OFFSET 3");
    let resident = r#","hashReducers":2"#;
    for (hints, spills) in [(resident, false), (SPILLED, true)] {
        let (every, _) = root_bytes(
            &file,
            &json_job(&file, grouped, 3, hints),
            Executor::from(Order::Tiers),
        );
        let plan = json_job(&file, &sql, 3, hints);
        for executor in executors() {
            let case = format!("{hints}, {executor:?}");
            let rows = json_rows(&native_answer(&file, &plan, executor), false);
            assert_eq!(rows.len(), 4, "{case}");
            assert!(rows.iter().all(|row| all.contains(row)), "{case}: {rows:?}");
            let (bytes, spilled) = root_bytes(&file, &plan, executor);
            assert_eq!(spilled, spills, "{case}");
            // Two reducers send 7 groups each, of the fixture's thousands.
            assert!(bytes * 50 < every, "{case}: {bytes} of {every} bytes");
        }
    }
}

/// HAVING drops groups before a LIMIT with no ORDER BY takes any: as many come back as the LIMIT
/// lets, though few of the fixture's thousands pass, resident or spilled.
#[test]
fn an_unordered_limit_takes_only_groups_that_pass_having() {
    let file = std::fs::read(fixture_path(TIES)).unwrap();
    let passing = "SELECT v, COUNT(*) AS c FROM t GROUP BY v HAVING COUNT(*) > 1";
    let whole = job(&capped_json_body(passing, 100_000), &[&file], 3);
    let all = json_rows(&native_answer(&file, &whole, Order::Tiers), false);
    assert!((4..20).contains(&all.len()), "{all:?}");
    let sql = format!("{passing} LIMIT 3");
    for (hints, spills) in [(r#","hashReducers":2"#, false), (SPILLED, true)] {
        let plan = json_job(&file, &sql, 3, hints);
        let cuts = tasks(
            &plan,
            |p| matches!(p, TaskProgram::Reducer(r) if r.cut == Cut::Any && r.having.is_some()),
        );
        assert_eq!(cuts, 2, "{hints}");
        for executor in executors() {
            let case = format!("{hints}, {executor:?}");
            let rows = json_rows(&native_answer(&file, &plan, executor), false);
            assert_eq!(rows.len(), 3, "{case}");
            assert!(rows.iter().all(|row| all.contains(row)), "{case}: {rows:?}");
            assert_eq!(root_bytes(&file, &plan, executor).1, spills, "{case}");
        }
    }
}

/// The bytes `plan`'s root reads, run on `file`, and whether a reducer spilled.
fn root_bytes(file: &[u8], plan: &JobPlan, executor: Executor) -> (u64, bool) {
    let JobPlan::Json(Stage::Last, JsonGraph { exec, .. }) = plan else {
        panic!("expected a json plan");
    };
    let ExecutionPlan::Graph(ExecutionGraph {
        tasks,
        root_task_id,
        ..
    }) = exec
    else {
        panic!("expected a graph");
    };
    let run = run_native(exec, &[Source::Memory(file)], executor, u64::MAX, |_| {
        Vec::new()
    })
    .unwrap();
    let root = tasks.iter().position(|task| task.id == *root_task_id);
    (run.task_input_bytes[root.unwrap()], run.spilled_bytes > 0)
}

/// A LIMIT by group keys keeps the least groups by them, NULLs last, and each reducer, holding
/// its groups whole, sends the root only its `skip + fetch` least, resident or spilled. Under no
/// ORDER BY and an integer first key it orders the groups so: each scan also drops the rows of
/// groups past its `skip + fetch` least first key parts. The fixture ties groups on the first
/// key and holds NULLs in both.
#[test]
fn a_limit_by_group_keys_keeps_the_least_whole_groups() {
    let file = std::fs::read(fixture_path(TIES)).unwrap();
    // The 4 groups after the 3 least, each part NULLs last: `k` first, or `v` first.
    let least = |grouped: &str, k_first: bool| {
        let whole = job(&capped_json_body(grouped, 100_000), &[&file], 3);
        let mut all: Vec<serde_json::Value> =
            json_rows(&native_answer(&file, &whole, Order::Tiers), false)
                .iter()
                .map(|row| serde_json::from_str(row).unwrap())
                .collect();
        let (at_k, at_v) = if k_first { (0, 1) } else { (1, 0) };
        let k = |row: &serde_json::Value| {
            let k = row[at_k]
                .as_i64()
                .or_else(|| row[at_k].as_str()?.parse().ok());
            (k.is_none(), k)
        };
        let v = |row: &serde_json::Value| {
            let v = row[at_v].as_str().map(str::to_owned);
            (v.is_none(), v)
        };
        all.sort_by(|a, b| match k_first {
            true => k(a).cmp(&k(b)).then_with(|| v(a).cmp(&v(b))),
            false => v(a).cmp(&v(b)).then_with(|| k(a).cmp(&k(b))),
        });
        let rows: Vec<String> = all[3..7].iter().map(|row| row.to_string()).collect();
        rows
    };
    let by_k = "SELECT k, v, COUNT(*) AS c FROM t GROUP BY k, v";
    let by_v = "SELECT v, k, COUNT(*) AS c FROM t GROUP BY v, k";
    for (grouped, order) in [
        (by_k, ""),
        (by_k, " ORDER BY k, v"),
        (by_v, " ORDER BY v, k"),
    ] {
        let expect = least(grouped, grouped == by_k);
        let sql = format!("{grouped}{order} LIMIT 4 OFFSET 3");
        for (hints, spills) in [(r#","hashReducers":2"#, false), (SPILLED, true)] {
            let (every, _) = root_bytes(
                &file,
                &json_job(&file, grouped, 3, hints),
                Executor::from(Order::Tiers),
            );
            let plan = json_job(&file, &sql, 3, hints);
            for executor in executors() {
                let case = format!("{sql}, {hints}, {executor:?}");
                let rows = json_rows(&native_answer(&file, &plan, executor), false);
                assert_eq!(rows, expect, "{case}");
                let (bytes, spilled) = root_bytes(&file, &plan, executor);
                // Under an integer first key the scans keep too few rows to spill. Two
                // reducers send at most 7 groups each, of the fixture's thousands; one that
                // spilled, 7 of each partition it rebuilt.
                let cut = match grouped == by_v && spills {
                    true => bytes < every,
                    false => bytes * 50 < every,
                };
                assert!(cut, "{case}: {bytes} of {every} bytes");
                if grouped == by_v {
                    assert_eq!(spilled, spills, "{case}");
                }
            }
        }
    }
}

/// A late read picks its rows by the query's own ORDER BY keys, then by row id, and reads back
/// the rest. Its pick does not break ties by the result columns, which would read every printed
/// column in the pick, the pass a late read exists to narrow: rows tied on those keys at the cut
/// go by file position, which can differ from DuckDB's `ORDER BY …, 1, 2, …, n`.
#[test]
fn a_late_read_picks_by_the_querys_own_keys_then_row_id() {
    let (_, footer) = wcol_parquet::open_plan(&hits_subset_path()).unwrap();
    let objects = [("hits", &footer)];
    let config = PhysicalPlannerConfig::for_coordinator(32);
    let q23 = "SELECT * FROM hits WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10";
    let (_, plan, columns) = plan_late_pick(
        &plan_sql(q23, &footer).unwrap(),
        &objects,
        0,
        32_768,
        &config,
    )
    .unwrap()
    .expect("Q23 is read late");
    let column = |name: &str| {
        footer
            .leaves
            .iter()
            .position(|leaf| leaf.name == name)
            .unwrap()
    };
    let ascending = |column| SortKey {
        target: SortTarget::Column(column),
        order: KeyOrder::ASCENDING,
    };
    let picked_by = [
        ascending(column("EventTime") as u32),
        ascending(columns[0].column),
    ];
    let Shape::Rows { sort, .. } = &plan.shape else {
        panic!("the pick sorts: {:?}", plan.shape);
    };
    assert_eq!(sort, &picked_by);
    let mut decoded: Vec<&str> = plan
        .columns
        .iter()
        .filter(|&&leaf| leaf != columns[0].column)
        .map(|&leaf| footer.leaves[leaf as usize].name.as_str())
        .collect();
    decoded.sort_unstable();
    assert_eq!(decoded, ["EventTime", "URL"]);
}
