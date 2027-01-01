//! What a JSON job answers, on every executor and on any number of nodes: DuckDB's rows.

use super::*;

/// The graph whose sinks give the rows of `sql` over the hits sample.
fn rows_graph(sql: &str) -> ExecutionPlan {
    use wcol::native_job::{json_job as native_job, NativeTable};
    use wcol_plan::plan::job::PlannerHints;
    use wcol_plan::plan::job_plan::Savings;

    let request = PlanRequest {
        max_nodes: 2,
        batch_rows: 1024,
        job: native_job(&[NativeTable::one("t")], sql, 0, PlannerHints::native(None)),
        files: vec![TableFile::Parquet(footer(&hits_subset()))],
        iceberg: Vec::new(),
        append: None,
        statistics: Vec::new(),
        min_bytes_per_node: None,
        hash_reducers: None,
    };
    let JobPlan::Json(Stage::Last, JsonGraph { exec, .. }) =
        plan_rows(&request, &[], Savings::default()).unwrap()
    else {
        panic!("one graph gives the rows");
    };
    exec
}

/// Rows whose scans send just the columns asked for, whatever their order, need no root: each
/// scan is a sink, for its host to read beside the others. What takes every scan's rows
/// together has a root.
#[test]
fn rows_in_no_order_have_no_root() {
    for sql in [
        "SELECT UserID, EventTime, RegionID FROM t",
        "SELECT UserID, UserID AS u, EventTime FROM t WHERE RegionID = 229",
    ] {
        let ExecutionPlan::Graph(ExecutionGraph { tasks, edges, .. }) = rows_graph(sql) else {
            panic!("{sql}: a metadata answer");
        };
        assert_eq!((tasks.len(), edges.len()), (2, 0), "{sql}");
        let scan = |task: &ExecutionTask| matches!(task.program, TaskProgram::Scan(_));
        assert!(tasks.iter().all(scan), "{sql}");
    }
    let sorted = root_steps(&rows_graph("SELECT UserID FROM t ORDER BY EventTime"));
    let projects = |step: &CoordinatorStep| matches!(step, CoordinatorStep::Project(_));
    assert!(sorted.iter().any(projects), "{sorted:?}");
    let limited = root_steps(&rows_graph("SELECT UserID FROM t LIMIT 5"));
    let limits = |step: &CoordinatorStep| matches!(step, CoordinatorStep::Limit { .. });
    assert!(limited.iter().any(limits), "{limited:?}");
}

fn root_steps(exec: &ExecutionPlan) -> Vec<CoordinatorStep> {
    let ExecutionPlan::Graph(ExecutionGraph {
        tasks,
        root_task_id,
        ..
    }) = exec
    else {
        panic!("expected a graph");
    };
    let root = tasks.iter().find(|task| task.id == *root_task_id).unwrap();
    let TaskProgram::Finaliser(finaliser) = root.program.clone() else {
        panic!("the root is a finaliser");
    };
    finaliser.tail.steps
}

fn root_limit_fetch(exec: &ExecutionPlan) -> u64 {
    root_steps(exec)
        .into_iter()
        .find_map(|step| match step {
            CoordinatorStep::Limit { fetch, .. } => fetch,
            _ => None,
        })
        .expect("root has a limit")
}

#[test]
fn json_row_cap_keeps_one_extra_row_and_respects_sql_limit() {
    let file = fixture();
    let capped = r#"{"sources":{"t":{"key":"http://x/t.parquet"}},"sql":"SELECT d, COUNT(*) AS c FROM t GROUP BY d ORDER BY d","output":{"format":"json","rowCap":2}}"#;
    let JobPlan::Json(
        Stage::Last,
        JsonGraph {
            exec,
            columns,
            row_cap,
            ..
        },
    ) = job(capped, &[&file], 4)
    else {
        panic!("expected json");
    };
    assert_eq!(row_cap, 2);
    assert_eq!(root_limit_fetch(&exec), 3, "cap 2 asks the root for 3 rows");
    let (_, out) = run_graph(&file, &exec);
    assert_eq!(
        result_json(&exec, &columns, out[0].clone(), row_cap).unwrap(),
        r#"{"columns":["d","c"],"rows":[[0,188],[1,188]],"truncated":true}"#
    );

    // No cap: the plan asks for every row, and reserves nothing to pick among them.
    let uncapped = capped.replace(r#""rowCap":2"#, r#""rowCap":0"#);
    let JobPlan::Json(
        Stage::Last,
        JsonGraph {
            exec,
            columns,
            row_cap,
            ..
        },
    ) = job(&uncapped, &[&file], 4)
    else {
        panic!("expected json");
    };
    assert!(!root_steps(&exec)
        .iter()
        .any(|step| matches!(step, CoordinatorStep::Limit { .. })));
    let (_, out) = run_graph(&file, &exec);
    let all = result_json(&exec, &columns, out[0].clone(), row_cap).unwrap();
    assert!(all.starts_with(r#"{"columns":["d","c"],"rows":[[0,188],[1,188],["#));
    assert!(!all.contains("truncated"));

    let limited = r#"{"sources":{"t":{"key":"http://x/t.parquet"}},"sql":"SELECT d FROM t ORDER BY d LIMIT 1","output":{"format":"json","rowCap":1000}}"#;
    let JobPlan::Json(Stage::Last, JsonGraph { exec, .. }) = job(limited, &[&file], 1) else {
        panic!("expected json");
    };
    assert_eq!(
        root_limit_fetch(&exec),
        1,
        "SQL LIMIT 1 wins over rowCap 1000"
    );
}

#[test]
fn json_job_caps_rows() {
    let file = fixture();
    let body = r#"{"sources":{"t":{"key":"http://x/t.parquet"}},"sql":"SELECT d, COUNT(*) AS c FROM t GROUP BY d ORDER BY d","output":{"format":"json","rowCap":2}}"#;
    let JobPlan::Json(
        Stage::Last,
        JsonGraph {
            exec,
            columns,
            row_cap,
            ..
        },
    ) = job(body, &[&file], 4)
    else {
        panic!("expected json");
    };
    assert_eq!(row_cap, 2);
    let (_, out) = run_graph(&file, &exec);
    assert_eq!(
        result_json(&exec, &columns, out[0].clone(), row_cap).unwrap(),
        r#"{"columns":["d","c"],"rows":[[0,188],[1,188]],"truncated":true}"#
    );
}

#[test]
fn min_and_max_come_from_the_footer_and_match_a_scan() {
    let file = fixture();
    let body = |sql: &str| {
        format!(
            r#"{{"sources":{{"t":{{"key":"http://x/t.parquet"}}}},"sql":{sql:?},"output":{{"format":"json"}}}}"#
        )
    };
    let footer_only = |sql: &str| {
        matches!(
            job(&body(sql), &[&file], 4),
            JobPlan::Json(
                Stage::Last,
                JsonGraph {
                    exec: ExecutionPlan::Footer(_),
                    ..
                }
            )
        )
    };
    assert!(footer_only("SELECT MIN(d), MAX(d), COUNT(*) FROM t"));
    // DuckDB: min 0, max 49 over 9411 non-null values of 10000 rows.
    assert_eq!(
        query(&file, "SELECT MIN(d), MAX(d), COUNT(*) FROM t", 4),
        r#"{"columns":["min(d)","max(d)","count_star()"],"rows":[[0,49,10000]]}"#
    );
    // A filter that keeps every non-null value forces a scan; both answers agree.
    for (footer, scanned) in [
        (
            "SELECT MIN(d), MAX(d) FROM t",
            "SELECT MIN(d), MAX(d) FROM t WHERE d > -2147483648",
        ),
        (
            "SELECT MIN(p), MAX(p) FROM t",
            "SELECT MIN(p), MAX(p) FROM t WHERE p > -9223372036854775807",
        ),
    ] {
        assert!(!footer_only(scanned), "{scanned} reads rows");
        assert_eq!(
            query(&file, footer, 4),
            query(&file, scanned, 4),
            "{footer}"
        );
    }
    // An ungrouped aggregate is one row, which a limit keeps or drops: the footer's still.
    let none = r#"{"columns":["count_star()"],"rows":[]}"#;
    for (sql, answer) in [
        ("SELECT COUNT(*) FROM t LIMIT 0", none),
        ("SELECT COUNT(*) FROM t LIMIT 5 OFFSET 1", none),
        (
            "SELECT MIN(d), COUNT(*) FROM t LIMIT 1",
            r#"{"columns":["min(d)","count_star()"],"rows":[[0,10000]]}"#,
        ),
    ] {
        assert!(footer_only(sql), "{sql}");
        for nodes in [1, 4] {
            assert_eq!(query(&file, sql, nodes), answer, "{sql} on {nodes} nodes");
        }
    }
    // Anything the footer cannot answer still reads rows.
    assert!(!footer_only("SELECT SUM(d) FROM t"));
    assert!(!footer_only("SELECT MIN(d) FROM t WHERE p > 3"));
}

/// Row jobs give DuckDB's rows on every executor of `run_native`, on one node and on three that
/// claim their units: their scans are scan tasks, run in a stream pool, through filters,
/// projections and top-k with offsets. An ordered answer has them in order.
#[test]
fn row_jobs_give_duckdbs_rows_in_every_order() {
    let file = fixture();
    // Unordered answers stay under the 1000-row cap, which may keep any of their rows.
    let queries = [
        ("SELECT * FROM t WHERE d < 3", false),
        ("SELECT p, d FROM t WHERE d > 30 AND p < 200000000", false),
        ("SELECT d, p FROM t ORDER BY p DESC, d LIMIT 7", true),
        (
            "SELECT * FROM t WHERE p > 1000000 ORDER BY p, d LIMIT 9 OFFSET 2",
            true,
        ),
        (
            "SELECT * FROM t WHERE p > 1000000 ORDER BY p DESC LIMIT 7 OFFSET 2",
            true,
        ),
    ];
    let answers = duckdb_answers(
        &fixture_path(NULLS),
        "job_plan_rows",
        &queries.map(|(sql, _)| sql),
    );
    for ((sql, ordered), expected) in queries.into_iter().zip(&answers) {
        let expected = json_rows(expected, !ordered);
        assert!(
            (1..1000).contains(&expected.len()),
            "{sql}: {} rows",
            expected.len()
        );
        for nodes in [1, 3] {
            let plan = json_job(&file, sql, nodes, "");
            assert!(scan_programs(&plan) > 0, "{sql}: no scan task");
            for order in executors() {
                let rows = json_rows(&native_answer(&file, &plan, order), !ordered);
                assert_eq!(rows, expected, "{sql} on {nodes}, {order:?}");
            }
        }
    }
}

/// What two runs of a job must agree on.
type Same = Box<dyn Fn(&[Vec<u8>]) -> Vec<String>>;

/// Every executor of `run_native` writes what tier order does: json aggregates, rows and top-k,
/// a scan export's parts, an ordered file and an aggregate one. An ordered answer has the
/// same rows in the same order; an unordered one the same rows. Bytes can differ: producers'
/// streams interleave, so frames are cut, and scans claim units, in the order the tasks run:
/// on threads, whichever worker gets there first.
#[test]
fn run_native_writes_the_same_rows_on_every_executor() {
    let file = fixture();
    let parts = |sorted: bool| -> Same {
        Box::new(move |parts| {
            let mut rows: Vec<String> = parts
                .iter()
                .flat_map(|part| json_rows(&query(part, "SELECT * FROM t", 1), false))
                .collect();
            if sorted {
                rows.sort();
            }
            rows
        })
    };
    let mut cases: Vec<(String, ExecutionPlan, Same)> = Vec::new();
    for nodes in [1, 3] {
        for (sql, ordered) in [
            (
                "SELECT d, COUNT(*) AS c, SUM(p) AS s, AVG(p) AS a FROM t GROUP BY d ORDER BY d",
                true,
            ),
            ("SELECT COUNT(DISTINCT p) AS c FROM t WHERE d > 3", true),
            ("SELECT d, p FROM t ORDER BY p DESC, d LIMIT 7", true),
            ("SELECT d, MAX(p) AS m FROM t GROUP BY d", false),
            // Under the 1000-row cap: a capped unordered answer may keep any of its rows.
            ("SELECT d, p FROM t WHERE d < 3", false),
        ] {
            let JobPlan::Json(
                Stage::Last,
                JsonGraph {
                    exec,
                    columns,
                    row_cap,
                    ..
                },
            ) = json_job(&file, sql, nodes, "")
            else {
                panic!("expected json");
            };
            let root = exec.clone();
            let same: Same = Box::new(move |out| {
                json_rows(
                    &result_json(&root, &columns, out[0].clone(), row_cap).unwrap(),
                    !ordered,
                )
            });
            cases.push((format!("{sql} on {nodes}"), exec, same));
        }
        for (sql, same) in [
            (None, parts(true)),
            (Some("SELECT d, p FROM t ORDER BY p, d"), parts(false)),
            (
                Some("SELECT d, COUNT(*) AS c FROM t GROUP BY d"),
                parts(true),
            ),
        ] {
            let exec = export_job(&file, sql, nodes, 512 << 20);
            cases.push((format!("export {sql:?} on {nodes}"), exec, same));
        }
    }
    for (name, exec, same) in &cases {
        let expected = same(&native(&file, exec, Order::Tiers));
        for order in executors().skip(1) {
            assert!(
                same(&native(&file, exec, order)) == expected,
                "{name}, {order:?}"
            );
        }
    }
}

/// Aggregate jobs, their scans combining, give DuckDB's rows on every executor of `run_native`:
/// on one node and three, through hash reducers or straight to the finaliser, with NULL keys
/// and inputs, offsets, sums plus constants (NULL over no rows or only NULLs, and ordered by),
/// COUNT(DISTINCT) pairs and filters. An approximate distinct count is the same sketch however
/// its rows are split.
#[test]
fn aggregate_jobs_give_duckdbs_rows_in_every_order() {
    let file = fixture();
    let exact = [
        "SELECT d, COUNT(*) AS c, COUNT(p) AS n, SUM(p) AS s, AVG(p) AS a, MIN(p) AS lo, MAX(p) AS hi FROM t GROUP BY d",
        "SELECT COUNT(*) AS c, SUM(p) AS s, MIN(d) AS lo FROM t WHERE p > 1000",
        "SELECT COUNT(*) AS c, COUNT(p) AS n, SUM(p) AS s, SUM(p + 3) AS s3, SUM(p - 7) AS s7, MIN(p + 1) AS lo, MAX(p - 2) AS hi, AVG(p + 5) AS a FROM t",
        "SELECT d, SUM(p + 3) AS s, MIN(p + 1) AS lo FROM t GROUP BY d ORDER BY d",
        "SELECT d, COUNT(DISTINCT p) AS c, COUNT(*) AS n FROM t GROUP BY d ORDER BY d",
        "SELECT COUNT(DISTINCT p) AS c FROM t WHERE d > 3",
        "SELECT p, COUNT(*) AS c FROM t GROUP BY p ORDER BY c DESC, p LIMIT 5",
        "SELECT COUNT(*) AS c, SUM(p + 100) AS s, SUM(d - 1) AS m, SUM(p) AS t FROM t WHERE p = 1000000",
        "SELECT p, SUM(d + 100) AS s, SUM(d - 3) AS m, COUNT(d) AS n FROM t WHERE p < 50000000 GROUP BY p",
        "SELECT d, SUM(p + 100) AS s, SUM(p - 128) AS m FROM t GROUP BY d ORDER BY s DESC LIMIT 5",
    ];
    let answers = duckdb_answers(&fixture_path(NULLS), "job_plan_aggregates", &exact);
    let approx = "SELECT d, APPROX_COUNT_DISTINCT(p) AS a FROM t GROUP BY d";
    let queries = exact.iter().zip(answers.iter().map(Some));
    for (sql, duckdb) in queries.chain([(&approx, None)]) {
        let ordered = sql.contains("ORDER BY");
        let reference = query(&file, sql, 1);
        if let Some(duckdb) = duckdb {
            assert!(
                same_answer(&reference, duckdb, ordered),
                "{sql}:\n{reference}\n{duckdb}"
            );
        }
        for nodes in [1, 3] {
            for hints in ["", r#","hashReducers":2"#] {
                let plan = json_job(&file, sql, nodes, hints);
                let JobPlan::Json(Stage::Last, JsonGraph { exec, .. }) = &plan else {
                    panic!("expected json");
                };
                assert!(combines_in(exec) > 0, "{sql}: no scan combines");
                for order in executors() {
                    let answer = native_answer(&file, &plan, order);
                    assert!(
                        same_answer(&answer, &reference, ordered),
                        "{sql} on {nodes}{hints}, {order:?}:\n{answer}\n{reference}"
                    );
                }
            }
        }
    }
}

/// Every ClickBench query whose scans combine, on the hits subset, gives the same rows on 1, 2
/// and 4 nodes, with strings, floats, pairs and sketches. `npm run bench:native` checks their
/// answers against DuckDB under the oracle's rules for ties (`scripts/clickbench-oracle.ts`).
/// No answer is cut short: past its cap, an answer without ORDER BY may print any of its rows.
#[test]
fn clickbench_aggregates_agree_on_one_two_and_four_nodes() {
    let file = hits_subset();
    let tsv = std::fs::read_to_string(
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../scripts/clickbench-queries.tsv"),
    )
    .unwrap();
    let body = |sql: &str| capped_json_body(sql, 100_000);
    let plan = |sql: &str, nodes: u32| jobs::plan(&body(sql), &[&file], nodes, 1024);
    let (mut ran, mut differ, mut refused) = (Vec::new(), Vec::new(), Vec::new());
    for (label, sql) in tsv.lines().filter_map(|line| line.split_once('\t')) {
        let sql = sql
            .trim()
            .trim_end_matches(';')
            .replace("FROM hits", "FROM t");
        let one = match plan(&sql, 1) {
            Ok(plan @ JobPlan::Json(Stage::Last, _)) => plan,
            Ok(_) => continue,
            Err(err) => {
                refused.push(format!("{label}: {err}"));
                continue;
            }
        };
        let JobPlan::Json(Stage::Last, JsonGraph { exec, .. }) = &one else {
            unreachable!()
        };
        if combines_in(exec) == 0 || any_rows_at_limit(&sql) {
            continue;
        }
        let expected = native_answer(&file, &one, Order::Tiers);
        for nodes in [2, 4] {
            let answer = native_answer(&file, &plan(&sql, nodes).unwrap(), Order::Tiers);
            if !same_answer(&answer, &expected, sql.contains("ORDER BY")) {
                differ.push(format!(
                    "{label} on {nodes}: {sql}\n  {nodes}: {answer:.400}\n  1: {expected:.400}"
                ));
            }
        }
        ran.push(label);
    }
    println!("refused: {refused:#?}");
    assert!(
        differ.is_empty(),
        "{} differ:\n{}",
        differ.len(),
        differ.join("\n")
    );
    assert!(ran.len() > 20, "{ran:?}");
    println!("{} ClickBench aggregates: {ran:?}", ran.len());
}

/// Filters the scanner evaluates, INT compares (Q19 Eq, Q1 and Q7 Ne) and LIKE (Q20), give
/// DuckDB's answers.
#[test]
fn clickbench_fused_filters_give_duckdbs_answers() {
    let file = hits_subset();
    let queries = [
        ("SELECT COUNT(*) FROM t WHERE AdvEngineID <> 0", false),
        (
            "SELECT UserID FROM t WHERE UserID = 435090932899640449",
            false,
        ),
        ("SELECT COUNT(*) FROM t WHERE URL LIKE '%google%'", false),
        (
            "SELECT AdvEngineID, COUNT(*) FROM t WHERE AdvEngineID <> 0 GROUP BY AdvEngineID ORDER BY COUNT(*) DESC",
            true,
        ),
    ];
    let answers = duckdb_answers(
        &hits_subset_path(),
        "job_plan_fused_filters",
        &queries.map(|(sql, _)| sql),
    );
    for ((sql, ordered), expected) in queries.into_iter().zip(&answers) {
        let answer = query(&file, sql, 1);
        assert!(
            same_answer(&answer, expected, ordered),
            "{sql}\n  wcol:   {answer:.400}\n  duckdb: {expected:.400}"
        );
    }
}

/// A hash job's scans, reducers and finaliser give the rows its gather does, on every executor,
/// spilling or not. `run_graph` runs two tiers, so it cannot run this graph.
#[test]
fn run_native_runs_a_hash_job_to_its_gathers_rows() {
    let file = fixture();
    let sql = "SELECT d, COUNT(DISTINCT p) AS c, SUM(p) AS s FROM t GROUP BY d ORDER BY d";
    let expected = query(&file, sql, 1);
    let duckdb = duckdb_answers(&fixture_path(NULLS), "job_plan_hash_job", &[sql]);
    assert!(same_answer(&expected, &duckdb[0], true), "{expected}");
    for (hints, spills) in [
        (r#","hashReducers":2"#, false),
        (
            r#","hashReducers":2,"groupSpill":true,"targetGroupBytes":2048"#,
            true,
        ),
    ] {
        let body = format!(
            r#"{{"sources":{{"t":{{"key":"http://x/t.parquet"}}}},"sql":{sql:?},"output":{{"format":"json"}}{hints}}}"#
        );
        let JobPlan::Json(
            Stage::Last,
            JsonGraph {
                exec,
                columns,
                row_cap,
                ..
            },
        ) = spread_job(&body, &file, 3)
        else {
            panic!("expected json");
        };
        let ExecutionPlan::Graph(ExecutionGraph { tasks, .. }) = &exec else {
            panic!("expected a graph");
        };
        assert!(tasks.iter().any(is_reducer), "{hints}: no hash reducer");
        for order in executors() {
            let run = run_native(&exec, &[Source::Memory(&file)], order, u64::MAX, |_| {
                Vec::new()
            })
            .unwrap();
            assert_eq!(run.spilled_bytes > 0, spills, "{hints}, {order:?}");
            let [root] = run.sinks.as_slice() else {
                panic!("one root");
            };
            assert_eq!(
                result_json(&exec, &columns, root.out.clone(), row_cap).unwrap(),
                expected,
                "{hints}, {order:?}"
            );
        }
    }
}

/// A run on more workers than a node has input streams (192, c6a.metal's vCPUs) plans
/// `default_scans` scans and answers as one scan on one thread does; 192 scans asked for are
/// refused.
#[test]
fn more_workers_than_input_streams_answer() {
    const WORKERS: usize = 192;
    let scans = wcol::native_job::default_scans(WORKERS);
    assert_eq!(scans, 128);
    let run = |nodes, executor| FileRun {
        table: "t",
        types: &[],
        batch_rows: 32_768,
        nodes,
        executor,
        budget: None,
        hash_reducers: None,
    };
    for sql in [
        "SELECT COUNT(*) FROM t",
        "SELECT RegionID, COUNT(DISTINCT UserID) AS u FROM t GROUP BY RegionID ORDER BY u DESC LIMIT 10",
    ] {
        let wide = table_answer(&hits_subset_path(), sql, &run(scans, Threads::new(WORKERS).into()));
        let one = table_answer(&hits_subset_path(), sql, &run(1, Executor::Single(Order::Tiers)));
        assert_eq!(wide.unwrap(), one.unwrap(), "{sql}");
    }
    let refused = table_answer(
        &hits_subset_path(),
        "SELECT COUNT(*) FROM t",
        &run(WORKERS as u32, Threads::new(WORKERS).into()),
    );
    assert_eq!(refused.unwrap_err().class(), ErrorClass::BadInput);
}
