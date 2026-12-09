//! Aggregate jobs end in a finaliser task: node partials stream in, the finaliser merges
//! them, sorts and limits the result rows, and emits row frames. The coordinator only prints
//! those frames as JSON. Answers are DuckDB's on the same file.

#[path = "../common/jobs.rs"]
mod jobs;

use std::path::PathBuf;

use jobs::{native, run_finaliser};
use wcol::formats::parquet::open_plan;
use wcol::plan::result::rows_json;
use wcol::plan::{
    execution_plan_from_dispatch, plan_query_job, ExecutionPlan, Order, PhysicalPlannerConfig,
    QueryDispatch, RootOutputKind,
};

fn fixture() -> PathBuf {
    fixture_named("duckdb_nulls.parquet")
}

fn fixture_named(name: &str) -> PathBuf {
    jobs::fixture_path(name)
}

/// Plan, run the graph, return the client JSON.
fn job_json(sql: &str, nodes: u32) -> String {
    let path = fixture();
    let file = std::fs::read(&path).unwrap();
    let (_, footer) = open_plan(&path).unwrap();
    // The fixture is small: drop the per-node byte floor so `nodes > 1` really fans out.
    let config = PhysicalPlannerConfig {
        min_bytes_per_node: 1,
        ..PhysicalPlannerConfig::for_coordinator(nodes)
    };
    let (dispatch, plan, columns) =
        plan_query_job(sql, &[("t", &footer)], nodes, 1024, &config).unwrap();
    if let QueryDispatch::Footer(rows) = &dispatch {
        return rows_json(&columns, rows, 0).unwrap();
    }
    let exec = execution_plan_from_dispatch(&dispatch, &plan, &config).unwrap();
    let ExecutionPlan::Graph {
        tasks,
        edges,
        root_task_id,
        root_output,
        ..
    } = &exec
    else {
        panic!("expected a graph");
    };
    let root_task_id = *root_task_id;
    assert_eq!(*root_output, RootOutputKind::Rows, "{sql}");
    let producers = edges.iter().filter(|edge| edge.to == root_task_id).count();
    assert!(
        nodes == 1 || producers > 1,
        "{sql}: {producers} producer(s) on {nodes} nodes"
    );
    // A fanned-out graph's finalizer runs on its own node slot, never in the coordinator.
    let root_slot = tasks
        .iter()
        .find(|task| task.id == root_task_id)
        .unwrap()
        .slot;
    if producers > 1 {
        assert_ne!(root_slot, wcol::plan::COORDINATOR_SLOT, "{sql}");
        assert!(tasks
            .iter()
            .filter(|t| t.id != root_task_id)
            .all(|t| t.slot != root_slot));
    }
    rows_json(&columns, &native(&file, &exec, Order::Tiers)[0], 0).unwrap()
}

fn check(sql: &str, expected: &str) {
    for nodes in [1, 4] {
        assert_eq!(job_json(sql, nodes), expected, "{sql} on {nodes} nodes");
    }
}

#[test]
fn order_by_count_then_key_limit() {
    check(
        "SELECT d, COUNT(*) AS c FROM t GROUP BY d ORDER BY c DESC, d LIMIT 5",
        r#"{"columns":["d","c"],"rows":[[null,589],[13,189],[14,189],[15,189],[16,189]]}"#,
    );
}

#[test]
fn select_order_and_key_sort_desc_with_offset() {
    check(
        "SELECT SUM(p), d FROM t GROUP BY d ORDER BY d DESC LIMIT 3 OFFSET 1",
        r#"{"columns":["sum(p)","d"],"rows":[[385710681504,48],[395769046912,47],[384221979345,46]]}"#,
    );
}

#[test]
fn null_key_sorts_last_ascending() {
    check(
        "SELECT d, COUNT(*) FROM t GROUP BY d ORDER BY d LIMIT 2 OFFSET 49",
        r#"{"columns":["d","count_star()"],"rows":[[49,189],[null,589]]}"#,
    );
}

#[test]
fn ungrouped_aggregates() {
    check(
        "SELECT MIN(p), MAX(p), COUNT(d), SUM(d) FROM t",
        r#"{"columns":["min(p)","max(p)","count(d)","sum(d)"],"rows":[[436797,4294646785,9411,230628]]}"#,
    );
    check(
        "SELECT AVG(d) FROM t",
        r#"{"columns":["avg(d)"],"rows":[[24.50621613006057]]}"#,
    );
}

#[test]
fn count_distinct_and_footer_count() {
    check(
        "SELECT COUNT(DISTINCT d) AS n FROM t",
        r#"{"columns":["n"],"rows":[[50]]}"#,
    );
    check(
        "SELECT COUNT(*) FROM t",
        r#"{"columns":["count_star()"],"rows":[[10000]]}"#,
    );
}

/// A producer stream that ends before its end frame fails the finaliser rather than giving
/// an answer without its rows.
#[test]
fn finaliser_fails_when_a_producer_never_finishes() {
    let path = fixture();
    let file = std::fs::read(&path).unwrap();
    let (_, footer) = open_plan(&path).unwrap();
    let config = PhysicalPlannerConfig {
        min_bytes_per_node: 1,
        ..PhysicalPlannerConfig::for_coordinator(4)
    };
    let sql = "SELECT d, COUNT(*) FROM t GROUP BY d";
    let (dispatch, plan, _) = plan_query_job(sql, &[("t", &footer)], 4, 1024, &config).unwrap();
    let mut exec = execution_plan_from_dispatch(&dispatch, &plan, &config).unwrap();
    let ExecutionPlan::Graph {
        tasks,
        edges,
        root_task_id,
        ..
    } = &mut exec
    else {
        panic!("expected a graph");
    };
    let root = tasks.iter().find(|task| task.id == *root_task_id).unwrap();
    let root = root.program.clone();
    let root_task_id = *root_task_id;
    // Without the root, its producers are the graph's sinks: their streams, in plan order.
    tasks.retain(|task| task.id != root_task_id);
    edges.retain(|edge| edge.to != root_task_id);
    let mut streams = native(&file, &exec, Order::Tiers);
    assert!(streams.len() > 1, "{} producer(s)", streams.len());
    let cut = streams[1].len() / 2;
    streams[1].truncate(cut);
    let error = run_finaliser(&root, &streams).expect_err("a cut stream must fail the finaliser");
    assert!(error.contains("stream: 1, error: Truncated"), "{error}");
}
