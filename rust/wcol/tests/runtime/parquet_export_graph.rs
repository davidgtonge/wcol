//! Execution graph shape for hash shard export and range-sort parquet.

use std::path::PathBuf;
use std::sync::Arc;
use wcol_exec::tasks::finalise::coordinator::ExportFormat;
use wcol_exec::tasks::finalise::FinaliseInput;
use wcol_parquet::{open_plan, plan_footer, Plan};
use wcol_plan::plan::execution_graph::{EdgeStream, ExecutionGraph, ExecutionPlan, RootOutputKind};
use wcol_plan::plan::job::{
    Dialect, ExportFiles, ExportTo, Job, JobRequest, NamedObject, ObjectLocation, PlannerHints,
    TableLocation,
};
use wcol_plan::plan::job_plan::{plan_next, plan_with, JobPlan, ParquetGraph, PlanRequest, Stage};
use wcol_plan::plan::{
    PhysicalPlannerConfig, ScanPlan, Shape, TableFile, TaskProgram, WcolPhysicalPlan,
};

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
    let request = JobRequest::Parquet {
        sources: vec![NamedObject {
            table: "t".into(),
            location: TableLocation::Objects(vec![ObjectLocation::Url(
                "http://x/t.parquet".into(),
            )]),
            types: vec![],
        }],
        sql: Some(sql.into()),
        to: ExportTo::Prefix {
            bucket: "output".into(),
            prefix: "out/".into(),
        },
        files: ExportFiles::Planned,
        target_file_bytes: 999_999_999,
        target_row_group_rows: 4096,
        idempotency_key: None,
    };
    let hints = PlannerHints {
        hash_reducers: Some(2),
        ..PlannerHints::default()
    };
    let job = Job {
        request,
        dialect: Dialect::default(),
        home: Vec::new(),
        now: None,
        params: None,
        hints,
    };
    let host = PlanRequest {
        max_nodes: 2,
        batch_rows: 1024,
        job,
        files: vec![TableFile::Parquet(duckdb_footer())],
        iceberg: Vec::new(),
        append: None,
        statistics: Vec::new(),
        min_bytes_per_node: None,
        hash_reducers: Some(2),
    };
    let planned = plan_next(&host, &[]).unwrap();
    let JobPlan::Parquet(Stage::Last, ParquetGraph { exec, .. }) = planned else {
        panic!("expected parquet job plan");
    };
    exec
}

#[test]
fn hash_parquet_without_order_by_emits_export_shards() {
    let exec = parquet_export("SELECT d, COUNT(*) AS c FROM t GROUP BY d");
    let ExecutionPlan::Graph(graph) = exec else {
        panic!("expected graph");
    };
    assert_eq!(graph.root_output(), Ok(RootOutputKind::Parquet));
    let ExecutionGraph { tasks, edges, .. } = graph;
    // Each hash reducer feeds its own shard export task, a finaliser that streams that
    // reducer's groups to its file (the host runs it beside the reducer). Nothing
    // concatenates them.
    let input = |id: u32| {
        let task = tasks.iter().find(|task| task.id == id).unwrap();
        let TaskProgram::Finaliser(finaliser) = &task.program else {
            panic!("task {id} is not a finaliser");
        };
        &finaliser.input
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
            .filter(|edge| edge.from == *reducer && edge.stream == EdgeStream::Whole)
            .map(|edge| edge.to)
            .collect();
        assert_eq!(exports.len(), 1, "reducer {reducer} feeds one shard export");
        assert!(matches!(input(exports[0]), FinaliseInput::Stream(_)));
    }
}

#[test]
fn ordered_parquet_scan_plans_range_exchange() {
    let path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/duckdb_nulls.parquet");
    let (_, footer) = open_plan(&path).unwrap();
    let config = PhysicalPlannerConfig {
        min_bytes_per_node: 1,
        sink: wcol_plan::plan::Sink::Parquet(ExportFormat::plain(4096)),
        ..PhysicalPlannerConfig::for_coordinator(4)
    };
    let sql = "SELECT d, p FROM t ORDER BY d, p";
    let (_, plan, _) = plan_with(sql, ("t", &footer), 1024, &config).unwrap();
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
fn a_distinct_beside_other_aggregates_exported_as_parquet_is_merged_by_one_finaliser() {
    // Each reducer family holds part of a group's values: no partition's shard holds it whole,
    // so one finaliser merges every reducer's groups, two families of two partitions.
    let exec = parquet_export("SELECT d, COUNT(DISTINCT p) AS u, COUNT(*) AS c FROM t GROUP BY d");
    let ExecutionPlan::Graph(ExecutionGraph { tasks, .. }) = &exec else {
        panic!("expected graph");
    };
    let finalisers: Vec<(&FinaliseInput, u32)> = tasks
        .iter()
        .filter_map(|task| match &task.program {
            TaskProgram::Finaliser(finaliser) => Some((&finaliser.input, finaliser.producer_count)),
            _ => None,
        })
        .collect();
    assert_eq!(finalisers.len(), 1, "{finalisers:?}");
    assert!(matches!(finalisers[0], (FinaliseInput::Merge(_), 4)));
}

#[test]
fn an_ungrouped_distinct_exported_as_parquet_is_merged_into_one_count() {
    // Each partition holds part of the one count, so no partition can write it alone.
    let exec = parquet_export("SELECT COUNT(DISTINCT p) AS u FROM t");
    let ExecutionPlan::Graph(ExecutionGraph { tasks, .. }) = &exec else {
        panic!("expected graph");
    };
    let finalisers: Vec<(&FinaliseInput, u32)> = tasks
        .iter()
        .filter_map(|task| match &task.program {
            TaskProgram::Finaliser(finaliser) => Some((&finaliser.input, finaliser.producer_count)),
            _ => None,
        })
        .collect();
    assert_eq!(finalisers.len(), 1, "{finalisers:?}");
    assert!(matches!(finalisers[0], (FinaliseInput::Merge(_), 2)));
}
