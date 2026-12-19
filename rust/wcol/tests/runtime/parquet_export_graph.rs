//! Execution graph shape for hash shard export and range-sort parquet.

use std::path::PathBuf;
use std::sync::Arc;
use wcol_aggregate::combine::Route;
use wcol_exec::tasks::finalise::FinaliseInput;
use wcol_parquet::{open_plan, plan_footer, Plan};
use wcol_plan::plan::execution_graph::{ExecutionPlan, RootOutputKind, WHOLE_STREAM};
use wcol_plan::plan::job::{JobRequest, NamedObject, ObjectLocation};
use wcol_plan::plan::job_plan::{plan_job, JobPlan};
use wcol_plan::plan::{PhysicalPlannerConfig, ScanPlan, Shape, TaskProgram, WcolPhysicalPlan};

fn duckdb_footer() -> Arc<Plan> {
    let path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/duckdb_nulls.parquet");
    let file = std::fs::read(&path).unwrap();
    let n = file.len();
    let len = u32::from_le_bytes(file[n - 8..n - 4].try_into().unwrap()) as usize;
    Arc::new(plan_footer(&file[n - 8 - len..n - 8], n as u64).unwrap())
}

/// `sql` over the NULL fixture, written as Parquet through two hash reducers.
fn parquet_export(sql: &str) -> ExecutionPlan {
    let body = format!(
        r#"{{"sources":{{"t":{{"key":"http://x/t.parquet"}}}},"sql":"{sql}","output":{{"format":"parquet","bucket":"output","prefix":"out/","targetRowGroupRows":4096,"targetFileBytes":999999999}},"hashReducers":2}}"#
    );
    let request = JobRequest::Parquet {
        source: NamedObject {
            table: "t".into(),
            locations: vec![ObjectLocation::Url("http://x/t.parquet".into())],
        },
        sql: Some(sql.into()),
        bucket: "output".into(),
        prefix: "out/".into(),
        partition_by: vec![],
        target_file_bytes: 999_999_999,
        target_row_group_rows: 4096,
        idempotency_key: None,
    };
    let planned = plan_job(&request, &[duckdb_footer()], 2, 1024, None, Some(2), &body).unwrap();
    let JobPlan::Parquet { exec, .. } = planned else {
        panic!("expected parquet job plan");
    };
    exec
}

#[test]
fn hash_parquet_without_order_by_emits_export_shards() {
    let exec = parquet_export("SELECT d, COUNT(*) AS c FROM t GROUP BY d");
    let ExecutionPlan::Graph {
        tasks,
        edges,
        root_output,
        ..
    } = exec
    else {
        panic!("expected graph");
    };
    assert_eq!(root_output, RootOutputKind::Parquet);
    // Each hash reducer feeds its own shard export task, a finaliser that streams that
    // reducer's groups to its file (the host runs it beside the reducer). Nothing
    // concatenates them.
    let input = |id: u32| {
        let task = tasks.iter().find(|task| task.id == id).unwrap();
        let TaskProgram::Finaliser(finaliser) = &task.program else {
            panic!("task {id} is not a finaliser");
        };
        finaliser.input
    };
    let reducers: Vec<u32> = tasks
        .iter()
        .filter(|task| matches!(task.program, TaskProgram::Reducer(_)))
        .map(|task| task.id)
        .collect();
    assert_eq!(reducers.len(), 2, "two hash reducers");
    for reducer in &reducers {
        let exports: Vec<u32> = edges
            .iter()
            .filter(|edge| edge.from == *reducer && edge.partition == WHOLE_STREAM)
            .map(|edge| edge.to)
            .collect();
        assert_eq!(exports.len(), 1, "reducer {reducer} feeds one shard export");
        assert_eq!(input(exports[0]), FinaliseInput::Stream);
    }
}

#[test]
fn ordered_parquet_scan_plans_range_exchange() {
    let path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/duckdb_nulls.parquet");
    let (_, footer) = open_plan(&path).unwrap();
    let config = PhysicalPlannerConfig {
        min_bytes_per_node: 1,
        parquet_row_group_rows: Some(4096),
        ..PhysicalPlannerConfig::for_coordinator(4)
    };
    let sql = "SELECT d, p FROM t ORDER BY d, p";
    let (_, plan) =
        wcol_plan::plan::plan_query_graph(sql, "t.parquet", &footer, 4, 1024, &config).unwrap();
    assert!(
        matches!(
            plan,
            WcolPhysicalPlan::Scans(ScanPlan {
                shape: Shape::RangeSort { .. },
                ..
            })
        ),
        "multi-node ordered parquet should plan range exchange"
    );
}

#[test]
fn a_distinct_exported_as_shards_keeps_each_group_on_one_partition() {
    // A shard's finaliser reads one partition of each reducer family: a group's distinct values
    // must all be there, so the scans route pairs by their group, not by the whole pair.
    let exec = parquet_export("SELECT d, COUNT(DISTINCT p) AS u, COUNT(*) AS c FROM t GROUP BY d");
    let ExecutionPlan::Graph { tasks, .. } = &exec else {
        panic!("expected graph");
    };
    let finalisers: Vec<FinaliseInput> = tasks
        .iter()
        .filter_map(|task| match &task.program {
            TaskProgram::Finaliser(finaliser) => Some(finaliser.input),
            _ => None,
        })
        .collect();
    assert_eq!(
        finalisers,
        vec![FinaliseInput::Stream; 2],
        "one shard per partition"
    );
    for task in tasks {
        if let TaskProgram::Scan(scan) = &task.program {
            let combines = scan.output.combines();
            assert_eq!(combines.len(), 2, "ordinary states and pairs");
            assert!(combines.iter().all(|c| c.route == Route::Group));
        }
    }
}

#[test]
fn an_ungrouped_distinct_exported_as_parquet_is_merged_into_one_count() {
    // Each partition holds part of the one count, so no partition can write it alone.
    let exec = parquet_export("SELECT COUNT(DISTINCT p) AS u FROM t");
    let ExecutionPlan::Graph { tasks, .. } = &exec else {
        panic!("expected graph");
    };
    let finalisers: Vec<(FinaliseInput, u32)> = tasks
        .iter()
        .filter_map(|task| match &task.program {
            TaskProgram::Finaliser(finaliser) => Some((finaliser.input, finaliser.producer_count)),
            _ => None,
        })
        .collect();
    assert_eq!(finalisers.len(), 1, "{finalisers:?}");
    assert!(matches!(finalisers[0], (FinaliseInput::Merge { .. }, 2)));
}
