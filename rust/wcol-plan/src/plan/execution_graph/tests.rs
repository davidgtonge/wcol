use super::*;
use crate::formats::parquet::{open_plan, Plan};
use crate::plan::host::{Host, V2Refusal};
use crate::plan::stream_program::PLAN_V2;
use crate::plan::{plan_query_dispatch, PhysicalPlannerConfig, QueryDispatch};
use crate::program::HashReducerProgram;
use std::path::PathBuf;
use wcol_engine_v2::finalise::FinaliseInput;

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
    let ExecutionPlan::Graph {
        tasks, mut edges, ..
    } = exec
    else {
        panic!("expected graph");
    };
    let shards = parquet_export_shard_task_ids(&tasks, &edges);
    assert_eq!(
        shards.len(),
        partitions as usize,
        "expected one parquet shard writer per range partition"
    );
    // A writer that sends on is not a sink, so not a shard: no planned graph has one today.
    let sends_on = shards[0];
    edges.push(ExecutionEdge {
        from: sends_on,
        to: u32::MAX - 1,
        transport: EdgeTransport::Colocated,
        partition: WHOLE_STREAM,
    });
    assert_eq!(
        parquet_export_shard_task_ids(&tasks, &edges),
        shards[1..],
        "a writer that sends on is not a shard"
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

/// The hash reducer program of each ClickBench query's plan on the 500k sample with four nodes
/// and four reducers, on the engine's host; `None` when the sample is missing.
fn clickbench_reducers() -> Option<Vec<(String, HashReducerProgram)>> {
    use crate::program::stream_program::{PlanCursor, OP_HASH_REDUCER};
    let path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../data/hits_subset_500k.parquet");
    if !path.exists() {
        eprintln!("hits_subset_500k.parquet missing: skipped");
        return None;
    }
    let (_, footer) = open_plan(&path).unwrap();
    let mut config = PhysicalPlannerConfig::default();
    config.hash_aggregate.reducers = Some(4);
    let queries = include_str!("../../../../../scripts/clickbench-queries.tsv");
    let mut reducers = Vec::new();
    for (label, sql) in queries.lines().filter_map(|line| line.split_once('\t')) {
        let Ok((dispatch, plan)) = plan_query_dispatch(sql, "hits", &footer, 4, 8192, &config)
        else {
            continue;
        };
        let Ok(ExecutionPlan::Graph { tasks, .. }) =
            execution_plan_from_dispatch(&dispatch, &plan, &config)
        else {
            continue;
        };
        let reducer = tasks.iter().find(|task| task.program[5] == OP_HASH_REDUCER);
        reducers.extend(reducer.map(|task| {
            let program = crate::program::decode_hash_reducer_program(&mut PlanCursor::new(
                &task.program[6..],
            ))
            .unwrap();
            (label.to_string(), program)
        }));
    }
    Some(reducers)
}

#[test]
fn the_v2_host_accepts_every_clickbench_reducer() {
    let Some(reducers) = clickbench_reducers() else {
        return;
    };
    let mut accepted: Vec<&str> = reducers
        .iter()
        .filter(|(_, reducer)| hash_reducer(Host::V2, reducer.clone(), true).is_ok())
        .map(|(label, _)| label.as_str())
        .collect();
    accepted.sort_unstable();
    // Every aggregate with reducers: COUNT(DISTINCT)'s (group, value) pairs (Q4, Q8 to Q11, Q13)
    // and approx distinct's sketches (A2 to A4) included. A v2 job's scans all combine
    // (`hash_scan_combines`), so their reducers read partials.
    let mut v2 = vec![
        "Q4", "Q5", "Q7", "Q8", "Q9", "Q10", "Q11", "Q12", "Q13", "Q14", "Q15", "Q16", "Q30",
        "Q31", "Q32", "Q33", "Q36", "Q37", "Q38", "Q40", "Q41", "D1", "D3", "D4", "D5", "S2", "S3",
        "S4", "S7", "S10", "A2", "A3", "A4",
    ];
    v2.sort_unstable();
    assert_eq!(accepted, v2);
    assert_eq!(reducers.len(), v2.len(), "every reducer is accepted");
}

/// A reducer v2 can run: COUNT(*) by column 0 of `flat.parquet`.
fn count_by_a(spill: Option<(u64, u32)>) -> HashReducerProgram {
    HashReducerProgram {
        producer_count: 2,
        catalog: crate::plan::catalog_from_footer(&flat_footer()),
        group_by: vec![0],
        aggregates: vec![crate::program::types::AggExpr {
            kind: crate::program::types::AggKind::CountStar,
            column: None,
            offset: 0,
        }],
        skip: 0,
        fetch: Some(10),
        rank: Some(0),
        group_budget: 1 << 20,
        spill,
        emit_aggregates: None,
    }
}

#[test]
fn the_v2_host_refuses_a_reducer_v2_cannot_run_and_never_falls_back() {
    let spill_on = count_by_a(Some((1 << 20, 0)));
    assert!(hash_reducer(Host::V2, spill_on.clone(), true).is_ok());
    assert_eq!(
        hash_reducer(Host::V2, spill_on.clone(), false).unwrap_err(),
        V2Refusal::ScansSendRows
    );
    assert_eq!(
        hash_reducer(Host::V2, count_by_a(None), true).unwrap_err(),
        V2Refusal::Reducer(wcol_engine_v2::reducer_v2::Unsupported::SpillOff)
    );
    // The engine's host takes the settings as they are.
    let engine = hash_reducer(Host::Engine, count_by_a(None), false).unwrap();
    assert_eq!(engine.spill, None);
    assert_eq!(engine.rank, Some(0));
}

#[test]
fn a_v2_reducer_ranks_only_what_fits_and_the_engines_always_ranks() {
    let big = HashReducerProgram {
        fetch: Some(1 << 20),
        ..count_by_a(Some((1 << 20, 0)))
    };
    assert_eq!(
        hash_reducer(Host::V2, big.clone(), true).unwrap().rank,
        None
    );
    assert_eq!(hash_reducer(Host::Engine, big, true).unwrap().rank, Some(0));
    let small = count_by_a(Some((1 << 20, 0)));
    assert_eq!(hash_reducer(Host::V2, small, true).unwrap().rank, Some(0));
}

#[test]
fn each_host_encodes_its_reducer_for_each_partition() {
    use crate::program::stream_program::{PlanCursor, OP_HASH_REDUCER, OP_HASH_REDUCER_V2};
    let reducer = count_by_a(Some((1 << 20, 0)));
    for (host, op) in [
        (Host::Engine, OP_HASH_REDUCER),
        (Host::V2, OP_HASH_REDUCER_V2),
    ] {
        let program = hash_reducer_program(host, &reducer, 3);
        assert_eq!(program[..6], [PLAN_V2, 1, 0, 0, 0, op]);
        let decoded =
            crate::program::decode_hash_reducer_program(&mut PlanCursor::new(&program[6..]))
                .unwrap();
        assert_eq!(decoded.spill, Some((1 << 20, 3)));
        assert_eq!(decoded.group_by, reducer.group_by);
        assert_eq!(decoded.rank, reducer.rank);
    }
}

#[test]
fn a_v2_aggregate_jobs_scans_combine_in_the_engine_combiners_budget() {
    use wcol_engine::ops::aggregate::COMBINER_FLUSH_BYTES;
    use wcol_engine_v2::scan_task::program::{decode_scan_program, ScanOutput};
    let config = PhysicalPlannerConfig {
        host: Host::V2,
        ..PhysicalPlannerConfig::default()
    };
    let (dispatch, _) = plan_query_dispatch(
        "SELECT a, COUNT(*) FROM flat GROUP BY a",
        "flat",
        &flat_footer(),
        2,
        8,
        &config,
    )
    .unwrap();
    let QueryDispatch::Nodes(programs) = dispatch else {
        panic!("expected nodes dispatch");
    };
    assert!(!programs.is_empty());
    for node in &programs {
        let mut cur = crate::program::PlanCursor::new(&node.program[6..]);
        let ScanOutput::Combine(combines) = decode_scan_program(&mut cur).unwrap().output else {
            panic!("a v2 aggregate scan that does not combine");
        };
        assert_eq!(combines.len(), 1);
        assert_eq!(combines[0].table_bytes, COMBINER_FLUSH_BYTES);
    }
}

#[test]
fn a_v2_mixed_distinct_scan_feeds_two_reducer_families() {
    use crate::program::stream_program::{OP_HASH_REDUCER_V2, OP_SCAN_V2};
    use crate::program::types::AggKind;
    use wcol_engine_v2::scan_task::program::ScanOutput;
    let config = PhysicalPlannerConfig {
        host: Host::V2,
        ..PhysicalPlannerConfig::default()
    };
    let mut config = config;
    config.hash_aggregate.reducers = Some(2);
    let (dispatch, plan) = plan_query_dispatch(
        "SELECT a, COUNT(*), COUNT(DISTINCT b) FROM flat GROUP BY a",
        "flat",
        &flat_footer(),
        2,
        8,
        &config,
    )
    .unwrap();
    let QueryDispatch::Nodes(programs) = &dispatch else {
        panic!("expected nodes dispatch");
    };
    for node in programs {
        let mut cur = crate::program::PlanCursor::new(&node.program[6..]);
        let ScanOutput::Combine(combines) =
            wcol_engine_v2::scan_task::program::decode_scan_program(&mut cur)
                .unwrap()
                .output
        else {
            panic!("a mixed scan that does not combine");
        };
        assert_eq!(combines.len(), 2);
        assert_eq!(combines[0].aggregates[0].kind, AggKind::CountStar);
        assert_eq!(combines[1].aggregates[0].kind, AggKind::CountDistinct);
        assert_eq!(combines[0].partitions, 2);
        assert_eq!(combines[1].partitions, 2);
    }
    let exec = execution_plan_from_dispatch(&dispatch, &plan, &config).unwrap();
    let finaliser = wcol_engine_v2::finalise::decode_finalise_program(root_program(&exec)).unwrap();
    let ExecutionPlan::Graph { tasks, edges, .. } = &exec else {
        panic!("expected graph");
    };
    let scans = tasks
        .iter()
        .filter(|task| task.program[5] == OP_SCAN_V2)
        .count();
    let reducers = tasks
        .iter()
        .filter(|task| task.program[5] == OP_HASH_REDUCER_V2)
        .count();
    assert_eq!(scans, programs.len());
    assert_eq!(reducers, 4);
    let scan_to_reducer = edges
        .iter()
        .filter(|edge| edge.partition != WHOLE_STREAM)
        .count();
    assert_eq!(scan_to_reducer, scans * 4);
    assert_eq!(finaliser.producer_count, 4);
    let kinds: Vec<AggKind> = finaliser.aggregates.iter().map(|agg| agg.kind).collect();
    assert_eq!(kinds, vec![AggKind::CountStar, AggKind::Count]);
}

#[test]
fn v2_ranks_only_a_limit_whose_counts_fit_a_mebibyte() {
    assert!(v2_rank_fits(0, Some(10)));
    assert!(v2_rank_fits(31_072, Some(100_000)));
    assert!(!v2_rank_fits(31_073, Some(100_000)));
    assert!(!v2_rank_fits(u64::MAX, Some(1)));
    assert!(!v2_rank_fits(0, None));
}

#[test]
fn the_graph_reads_a_scan_programs_catalog() {
    use crate::program::ScanV2;
    use wcol_engine_v2::scan_task::program::{
        encode_scan_program, RowSend, Rows, ScanOutput, ScanProgram, ScanSource,
    };
    let catalog = crate::plan::catalog_from_footer(&flat_footer());
    let program = ScanProgram {
        batch_rows: 512,
        catalog: catalog.clone(),
        source: ScanSource {
            source: 0,
            groups: Vec::new(),
            row_id: None,
            scan: ScanV2 {
                page_bytes: 1 << 20,
                dictionary_bytes: 1 << 20,
                string_bytes: 1 << 20,
                window: 4,
                read_bytes: 1 << 20,
                gap_bytes: 1 << 10,
            },
            claim_units: Vec::new(),
        },
        filter: Vec::new(),
        output: ScanOutput::Rows(Rows {
            columns: vec![0],
            top_k: None,
            send: RowSend::Coordinator,
        }),
    };
    assert_eq!(catalog_of(&encode_scan_program(&program)), Ok(catalog));
}

/// `sql` on `flat.parquet` with two nodes and `reducers`, dispatched on the engine's host, then
/// built on each host. The v2 scan task's program does not exist yet, so both keep the
/// engine's scans; only the other tasks' programs may differ.
fn on_both_hosts(
    sql: &str,
    reducers: u32,
    finalize: Option<Vec<crate::program::CoordinatorStep>>,
) -> [ExecutionPlan; 2] {
    let mut config = PhysicalPlannerConfig::default();
    config.hash_aggregate.reducers = Some(reducers);
    let (dispatch, plan) = plan_query_dispatch(sql, "flat", &flat_footer(), 2, 8, &config).unwrap();
    [Host::Engine, Host::V2].map(|host| {
        let config = PhysicalPlannerConfig {
            host,
            ..config.clone()
        };
        execution_plan_for(&dispatch, &plan, &config, finalize.clone()).unwrap()
    })
}

/// The graph without its programs, and each task's opcode.
fn shape(exec: &ExecutionPlan) -> (String, Vec<u8>) {
    let ExecutionPlan::Graph { tasks, .. } = exec else {
        panic!("expected a graph");
    };
    let ops = tasks.iter().map(|task| task.program[5]).collect();
    let mut bare = exec.clone();
    let ExecutionPlan::Graph { tasks, .. } = &mut bare else {
        unreachable!()
    };
    tasks.iter_mut().for_each(|task| task.program.clear());
    (format!("{bare:?}"), ops)
}

fn root_program(exec: &ExecutionPlan) -> &[u8] {
    let ExecutionPlan::Graph {
        tasks,
        root_task_id,
        ..
    } = exec
    else {
        panic!("expected a graph");
    };
    &tasks[*root_task_id as usize].program
}

/// Both hosts build the same tasks, slots and edges; the v2 host swaps each program in `swaps`
/// (engine opcode, v2 opcode) and keeps the rest.
fn assert_same_graph(engine: &ExecutionPlan, v2: &ExecutionPlan, swaps: &[(u8, u8)]) {
    let ((engine_graph, engine_ops), (v2_graph, v2_ops)) = (shape(engine), shape(v2));
    assert_eq!(v2_graph, engine_graph);
    let swapped: Vec<u8> = engine_ops
        .iter()
        .map(|op| {
            swaps
                .iter()
                .find(|(from, _)| from == op)
                .map_or(*op, |(_, to)| *to)
        })
        .collect();
    assert_eq!(v2_ops, swapped);
}

#[test]
fn a_v2_gather_finaliser_reads_the_scans_partials() {
    use crate::program::stream_program::{OP_FINALISE_V2, OP_FINALIZE_FRAGMENT};
    use crate::program::types::AggKind;
    let sql = "SELECT a, COUNT(DISTINCT b) FROM flat GROUP BY a";
    let [engine, v2] = on_both_hosts(sql, 1, None);
    assert_same_graph(&engine, &v2, &[(OP_FINALIZE_FRAGMENT, OP_FINALISE_V2)]);
    let finaliser = wcol_engine_v2::finalise::decode_finalise_program(root_program(&v2)).unwrap();
    let engine_root = root_program(&engine);
    assert_eq!(
        Some(finaliser.producer_count),
        program_producer_count(engine_root)
    );
    assert_eq!(finaliser.steps, decode_finalize_steps(engine_root).unwrap());
    assert_eq!(finaliser.group_by, vec![0]);
    let spill_target = PhysicalPlannerConfig::default()
        .hash_aggregate
        .target_group_bytes;
    let merge = FinaliseInput::Merge {
        spill_target,
        partition: 0,
    };
    assert_eq!(finaliser.input, merge);
    // No reducer folds a gather's pairs: the finaliser reads them as the scans send them.
    let kinds: Vec<AggKind> = finaliser.aggregates.iter().map(|agg| agg.kind).collect();
    assert_eq!(kinds, vec![AggKind::CountDistinct]);
}

#[test]
fn a_v2_hash_graph_runs_reducer_v2_and_a_finaliser_of_their_output() {
    use crate::program::stream_program::{
        OP_FINALISE_V2, OP_FINALIZE_FRAGMENT, OP_HASH_REDUCER, OP_HASH_REDUCER_V2,
    };
    use crate::program::types::AggKind;
    let sql = "SELECT a, COUNT(DISTINCT b) FROM flat GROUP BY a";
    let [engine, v2] = on_both_hosts(sql, 2, None);
    assert_same_graph(
        &engine,
        &v2,
        &[
            (OP_HASH_REDUCER, OP_HASH_REDUCER_V2),
            (OP_FINALIZE_FRAGMENT, OP_FINALISE_V2),
        ],
    );
    let finaliser = wcol_engine_v2::finalise::decode_finalise_program(root_program(&v2)).unwrap();
    assert_eq!(finaliser.producer_count, 2);
    // Its spill session follows its reducers' (partitions 0 and 1).
    let spill_target = PhysicalPlannerConfig::default()
        .hash_aggregate
        .target_group_bytes;
    let merge = FinaliseInput::Merge {
        spill_target,
        partition: 2,
    };
    assert_eq!(finaliser.input, merge);
    assert_eq!(
        finaliser.steps,
        decode_finalize_steps(root_program(&engine)).unwrap()
    );
    // The reducers fold COUNT(DISTINCT)'s pairs: their output counts each group's values.
    let kinds: Vec<AggKind> = finaliser.aggregates.iter().map(|agg| agg.kind).collect();
    assert_eq!(kinds, vec![AggKind::Count]);
}

#[test]
fn a_v2_hash_shard_export_is_a_finaliser_of_one_reducer() {
    use crate::program::stream_program::{
        OP_FINALISE_V2, OP_HASH_REDUCER, OP_HASH_REDUCER_V2, OP_SHARD_EXPORT,
    };
    use crate::program::CoordinatorStep;
    let parquet = vec![CoordinatorStep::Parquet {
        target_row_group_rows: 4096,
        columns: Vec::new(),
    }];
    // Its scans combine on the engine's host too, so it builds there from the same scans.
    let sql = "SELECT a, COUNT(DISTINCT b) FROM flat GROUP BY a";
    let [engine, v2] = on_both_hosts(sql, 2, Some(parquet.clone()));
    assert_same_graph(
        &engine,
        &v2,
        &[
            (OP_HASH_REDUCER, OP_HASH_REDUCER_V2),
            (OP_SHARD_EXPORT, OP_FINALISE_V2),
        ],
    );
    let ExecutionPlan::Graph { tasks, .. } = &v2 else {
        unreachable!()
    };
    let exports: Vec<_> = tasks
        .iter()
        .filter(|task| task.program[5] == OP_FINALISE_V2)
        .map(|task| wcol_engine_v2::finalise::decode_finalise_program(&task.program).unwrap())
        .collect();
    assert_eq!(exports.len(), 2);
    for export in exports {
        assert_eq!(export.producer_count, 1);
        assert_eq!(export.input, FinaliseInput::Stream);
        assert_eq!(export.steps, parquet);
    }
}

#[test]
fn a_finaliser_v2_cannot_read_is_refused() {
    let err = v2_finaliser_program(
        1,
        FinaliseInput::Stream,
        crate::plan::catalog_from_footer(&flat_footer()),
        vec![9],
        Vec::new(),
        Vec::new(),
    )
    .unwrap_err();
    assert_eq!(
        err,
        V2Refusal::Finaliser(wcol_engine_v2::reducer_v2::Unsupported::NoSuchColumn(9))
    );
}
