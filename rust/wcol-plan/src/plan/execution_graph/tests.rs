use super::*;
use crate::formats::parquet::{open_plan, Plan};
use crate::plan::stream_program::PLAN_V2;
use crate::plan::{plan_query_dispatch, PhysicalPlannerConfig, QueryDispatch};
use std::path::PathBuf;

fn flat_footer() -> Plan {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/flat.parquet");
    if !path.exists() {
        panic!("flat.parquet missing");
    }
    let (_, plan) = open_plan(&path).unwrap();
    plan
}

#[test]
fn aggregate_graph_ends_in_a_finalizer_on_coordinator_slot() {
    let footer = flat_footer();
    let (dispatch, plan) = plan_query_dispatch(
        "SELECT SUM(a) FROM flat",
        "flat",
        &footer,
        2,
        8,
        &PhysicalPlannerConfig::default(),
    )
    .unwrap();
    let QueryDispatch::Nodes(_) = dispatch else {
        panic!("expected nodes dispatch");
    };
    let exec =
        execution_plan_from_dispatch(&dispatch, &plan, &PhysicalPlannerConfig::default()).unwrap();
    let ExecutionPlan::Graph {
        tasks,
        edges,
        root_task_id,
        root_output,
        ..
    } = exec
    else {
        panic!("expected graph");
    };
    assert_eq!(root_output, RootOutputKind::Rows);
    assert_eq!(edges.len(), tasks.len() - 1);
    assert_eq!(root_task_id, tasks.len() as u32 - 1);
    assert_eq!(tasks[root_task_id as usize].slot, COORDINATOR_SLOT);
    let root = &tasks[root_task_id as usize].program;
    assert_eq!(root.first(), Some(&PLAN_V2));
    assert_eq!(
        root.get(5),
        Some(&crate::program::stream_program::OP_FINALIZE_FRAGMENT)
    );
    for edge in &edges {
        assert_eq!(edge.to, root_task_id);
    }
    // `flat.parquet` is smaller than two bytes, so the byte floor keeps one colocated node.
    assert!(edges
        .iter()
        .all(|edge| edge.transport == EdgeTransport::Colocated));
    assert!(tasks.iter().all(|task| task.slot == COORDINATOR_SLOT));
}

#[test]
fn several_nodes_use_do_rpc() {
    let footer = flat_footer();
    let (_, plan) = plan_query_dispatch(
        "SELECT SUM(a) FROM flat",
        "flat",
        &footer,
        2,
        8,
        &PhysicalPlannerConfig::default(),
    )
    .unwrap();
    let programs = vec![
        crate::plan::query_dispatch::NodeProgram {
            node: crate::plan::physical_plan::NodeId(0),
            program: vec![PLAN_V2],
            request_count: 1,
            fetched_bytes: 80_000,
            work: None,
        },
        crate::plan::query_dispatch::NodeProgram {
            node: crate::plan::physical_plan::NodeId(1),
            program: vec![PLAN_V2],
            request_count: 1,
            fetched_bytes: 80_000,
            work: None,
        },
    ];
    let exec = execution_plan_from_dispatch(
        &QueryDispatch::Nodes(programs),
        &plan,
        &PhysicalPlannerConfig::default(),
    )
    .unwrap();
    let ExecutionPlan::Graph { tasks, edges, .. } = exec else {
        panic!("expected graph");
    };
    assert_eq!(edges.len(), 2);
    assert!(edges
        .iter()
        .all(|edge| edge.transport == EdgeTransport::DoRpcWcs));
    assert_eq!(tasks[0].slot.0, 0);
    assert_eq!(tasks[1].slot.0, 1);
}

#[test]
fn one_node_aggregate_is_colocated_on_the_coordinator() {
    let footer = flat_footer();
    let config = PhysicalPlannerConfig::for_coordinator(8);
    let (dispatch, plan) = plan_query_dispatch(
        "SELECT SUM(a) FROM flat",
        "flat",
        &footer,
        config.max_nodes,
        8,
        &config,
    )
    .unwrap();
    let exec = execution_plan_from_dispatch(&dispatch, &plan, &config).unwrap();
    let ExecutionPlan::Graph { tasks, edges, .. } = exec else {
        panic!("expected a scan graph");
    };
    assert!(tasks.len() >= 2);
    assert!(tasks.iter().all(|task| task.slot == COORDINATOR_SLOT));
    assert!(edges
        .iter()
        .all(|edge| edge.transport == EdgeTransport::Colocated));
}

#[test]
fn ordered_parquet_range_graph_has_one_writer_per_partition() {
    let path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/duckdb_nulls.parquet");
    let (_, footer) = open_plan(&path).unwrap();
    let config = PhysicalPlannerConfig {
        min_bytes_per_node: 1,
        parquet_row_group_rows: Some(4096),
        ..PhysicalPlannerConfig::for_coordinator(4)
    };
    let (dispatch, plan, columns) = crate::plan::plan_query_job(
        "SELECT d, p FROM t ORDER BY d, p",
        &[("t", &footer)],
        4,
        1024,
        &config,
    )
    .unwrap();
    let (_, partitions) = plan_range_exchange(&plan).expect("range exchange");
    let finalize =
        crate::plan::query_dispatch::nodes_parquet_finalize_steps(&plan, &columns, &footer, 4096)
            .unwrap();
    let exec = execution_plan_for(&dispatch, &plan, &config, Some(finalize)).unwrap();
    let ExecutionPlan::Graph { tasks, edges, .. } = exec else {
        panic!("expected graph");
    };
    let shards = parquet_export_shard_task_ids(&tasks, &edges);
    assert_eq!(
        shards.len(),
        partitions as usize,
        "expected one parquet shard writer per range partition"
    );
}

#[test]
fn host_stream_cap_is_128() {
    assert!(check_stream_pool_layout(128, 128, "test").is_ok());
    assert!(check_stream_pool_layout(129, 1, "test").is_err());
    assert!(check_stream_pool_layout(1, 129, "test").is_err());
}

#[test]
fn same_slot_uses_in_process_transport() {
    let from = SlotId(1);
    let to = SlotId(1);
    assert_eq!(
        edge_transport(from, to, &PhysicalPlannerConfig::default()),
        EdgeTransport::InProcess
    );
}

/// The hash reducer opcodes of a ClickBench query's plan on the 500k sample with four nodes and
/// four reducers; `None` when it does not plan or has no hash reducer.
fn clickbench_reducers(config: &PhysicalPlannerConfig) -> Option<Vec<(String, u8)>> {
    use crate::program::stream_program::{OP_HASH_REDUCER, OP_HASH_REDUCER_V2};
    let path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../data/hits_subset_500k.parquet");
    if !path.exists() {
        eprintln!("hits_subset_500k.parquet missing: skipped");
        return None;
    }
    let (_, footer) = open_plan(&path).unwrap();
    let queries = include_str!("../../../../../scripts/clickbench-queries.tsv");
    let mut reducers = Vec::new();
    for (label, sql) in queries.lines().filter_map(|line| line.split_once('\t')) {
        let Ok((dispatch, plan)) = plan_query_dispatch(sql, "hits", &footer, 4, 8192, config)
        else {
            continue;
        };
        let Ok(ExecutionPlan::Graph { tasks, .. }) =
            execution_plan_from_dispatch(&dispatch, &plan, config)
        else {
            continue;
        };
        let mut ops: Vec<u8> = tasks
            .iter()
            .map(|task| task.program[5])
            .filter(|&op| op == OP_HASH_REDUCER || op == OP_HASH_REDUCER_V2)
            .collect();
        ops.dedup();
        assert!(ops.len() <= 1, "{label}: one reducer per plan, not {ops:?}");
        reducers.extend(ops.first().map(|&op| (label.to_string(), op)));
    }
    Some(reducers)
}

#[test]
fn clickbench_reducers_run_v2_where_it_can_when_a_job_asks() {
    use crate::program::stream_program::OP_HASH_REDUCER_V2;
    use crate::program::HashReducer;
    let mut config = PhysicalPlannerConfig::default();
    config.hash_aggregate.reducers = Some(4);
    let Some(engine) = clickbench_reducers(&config) else {
        return;
    };
    assert!(engine.iter().all(|(_, op)| *op != OP_HASH_REDUCER_V2));
    config.hash_aggregate.reducer = HashReducer::V2;
    let asked = clickbench_reducers(&config).unwrap();
    let labels = |op_is_v2: bool| {
        asked
            .iter()
            .filter(|(_, op)| (*op == OP_HASH_REDUCER_V2) == op_is_v2)
            .map(|(label, _)| label.as_str())
            .collect::<Vec<_>>()
    };
    let all =
        |reducers: &[(String, u8)]| reducers.iter().map(|(l, _)| l.clone()).collect::<Vec<_>>();
    assert_eq!(all(&asked), all(&engine));
    fn sorted(mut labels: Vec<&str>) -> Vec<&str> {
        labels.sort_unstable();
        labels
    }
    // v2 keeps every aggregate but approx distinct, and the scans combine even a
    // high-cardinality key for it (Q14 to Q16, Q30 to Q32, Q40, Q41, D5, S7 send rows to the
    // engine's reducers), COUNT(DISTINCT)'s (group, value) pairs included (Q4, Q8 to Q11, Q13).
    let v2 = [
        "Q4", "Q5", "Q7", "Q8", "Q9", "Q10", "Q11", "Q12", "Q13", "Q14", "Q15", "Q16", "Q30",
        "Q31", "Q32", "Q33", "Q36", "Q37", "Q38", "Q40", "Q41", "D1", "D3", "D4", "D5", "S2", "S3",
        "S4", "S7", "S10",
    ];
    assert_eq!(sorted(labels(true)), sorted(v2.to_vec()));
    // Approx distinct: its sketches do not fit v2's fixed-size rows.
    let engine = ["A2", "A3", "A4"];
    assert_eq!(sorted(labels(false)), sorted(engine.to_vec()));
}

#[test]
fn v2_ranks_only_a_limit_whose_counts_fit_a_mebibyte() {
    assert!(v2_rank_fits(0, Some(10)));
    assert!(v2_rank_fits(31_072, Some(100_000)));
    assert!(!v2_rank_fits(31_073, Some(100_000)));
    assert!(!v2_rank_fits(u64::MAX, Some(1)));
    assert!(!v2_rank_fits(0, None));
}
