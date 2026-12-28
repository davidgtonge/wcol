use super::*;
use crate::plan::job_plan::plan_with;
use crate::plan::output_plan::{OutputDestination, OutputLayout};
use crate::plan::refusal::Refusal;
use crate::plan::table_files::TableFiles;
use crate::plan::{
    CrossSlot, FixedReducers, Merge, PhysicalPlannerConfig, Shape, Sink, WcolPhysicalPlan,
};
use std::path::PathBuf;
use wcol_aggregate::Cut;
use wcol_data::catalog::CatalogColumn;
use wcol_data::error::ErrorClass;
use wcol_exec::program::stream_program::{
    OP_FINALISE, OP_HASH_REDUCER, OP_JOIN, OP_SCAN, PROGRAM_TAG,
};
use wcol_exec::program::types::NodeId;
use wcol_exec::tasks::finalise::coordinator::ExportFormat;
use wcol_exec::tasks::finalise::FinaliseInput;
use wcol_exec::tasks::reduce::program::{HashReducerProgram, SpillTarget};
use wcol_exec::tasks::scan::program::ScanOutput;
use wcol_parquet::{open_plan, Plan};

/// The shape of `plan`, which scans.
fn shape(plan: &WcolPhysicalPlan) -> &Shape {
    match plan {
        WcolPhysicalPlan::Scans(plan) => &plan.shape,
        WcolPhysicalPlan::Footer { values, .. } => panic!("a footer answer: {values:?}"),
    }
}

/// The final aggregate of `plan`, which has one.
fn merge(plan: &WcolPhysicalPlan) -> &Merge {
    match shape(plan) {
        Shape::Gather(merge) | Shape::Hash { merge, .. } => merge,
        other => panic!("{other:?}"),
    }
}

fn graph_tasks(exec: &ExecutionPlan) -> &[ExecutionTask] {
    let ExecutionPlan::Graph(ExecutionGraph { tasks, .. }) = exec else {
        panic!("expected a graph");
    };
    tasks
}

/// Each task's program, as the opcode it is encoded under.
fn opcodes(exec: &ExecutionPlan) -> Vec<u8> {
    graph_tasks(exec)
        .iter()
        .map(|task| match task.program {
            TaskProgram::Scan(_) => OP_SCAN,
            TaskProgram::Reducer(_) => OP_HASH_REDUCER,
            TaskProgram::Finaliser(_) => OP_FINALISE,
            TaskProgram::Join(_) => OP_JOIN,
        })
        .collect()
}

fn scans(exec: &ExecutionPlan) -> Vec<&ScanProgram> {
    graph_tasks(exec)
        .iter()
        .filter_map(|task| match &task.program {
            TaskProgram::Scan(scan) => Some(scan),
            _ => None,
        })
        .collect()
}

fn finalisers(exec: &ExecutionPlan) -> Vec<&FinaliseProgram> {
    graph_tasks(exec)
        .iter()
        .filter_map(|task| match &task.program {
            TaskProgram::Finaliser(finaliser) => Some(finaliser),
            _ => None,
        })
        .collect()
}

/// What `finaliser`, which merges partials, reads.
fn merge_input(finaliser: &FinaliseProgram) -> &MergeInput {
    match &finaliser.input {
        FinaliseInput::Merge(merge) => merge,
        input => panic!("{input:?}"),
    }
}

/// Whether `finaliser` streams one reducer's groups.
fn streams(finaliser: &FinaliseProgram) -> bool {
    matches!(finaliser.input, FinaliseInput::Stream(_))
}

fn root_program(exec: &ExecutionPlan) -> &FinaliseProgram {
    let ExecutionPlan::Graph(ExecutionGraph {
        tasks,
        root_task_id,
        ..
    }) = exec
    else {
        panic!("expected a graph");
    };
    match &tasks[*root_task_id as usize].program {
        TaskProgram::Finaliser(finaliser) => finaliser,
        other => panic!("the root is not a finaliser: {other:?}"),
    }
}

fn catalog_from_footers(objects: &[(&str, &Plan)]) -> Vec<CatalogColumn> {
    (TableFiles::Parquet(objects.to_vec()).catalog()).unwrap()
}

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
    let (exec, _, _) = plan_with(
        "SELECT SUM(a) FROM flat",
        ("flat", &footer),
        8,
        &PhysicalPlannerConfig::default(),
    )
    .unwrap();
    let ExecutionPlan::Graph(graph) = exec else {
        panic!("expected graph");
    };
    assert_eq!(graph.root_output(), Ok(RootOutputKind::Rows));
    let ExecutionGraph {
        tasks,
        edges,
        root_task_id,
        ..
    } = graph;
    assert_eq!(edges.len(), tasks.len() - 1);
    assert_eq!(root_task_id, tasks.len() as u32 - 1);
    assert_eq!(tasks[root_task_id as usize].slot, SlotId::Coordinator);
    let root = tasks[root_task_id as usize].program.encode();
    assert_eq!(root[..6], [PROGRAM_TAG, 1, 0, 0, 0, OP_FINALISE]);
    for edge in &edges {
        assert_eq!(edge.to, root_task_id);
    }
    // `flat.parquet` is smaller than two bytes, so the byte floor keeps one colocated node.
    assert!(edges
        .iter()
        .all(|edge| edge.transport == EdgeTransport::Colocated));
    assert!(tasks.iter().all(|task| task.slot == SlotId::Coordinator));
}

#[test]
fn several_nodes_use_do_rpc() {
    let footer = flat_footer();
    let config = PhysicalPlannerConfig::default();
    let (exec, plan, _) =
        plan_with("SELECT SUM(a) FROM flat", ("flat", &footer), 8, &config).unwrap();
    // The same scan on two nodes.
    let programs = (0..2)
        .map(|node| NodeProgram {
            node: NodeId(node),
            program: scans(&exec)[0].clone(),
            request_count: 1,
            fetched_bytes: 80_000,
            work: None,
        })
        .collect();
    let steps = crate::plan::result::finalize_steps(merge(&plan)).unwrap();
    let ExecutionGraph { tasks, edges, .. } =
        build_aggregate_graph(programs, merge(&plan), &config, TailProgram::rows(steps)).unwrap();
    assert_eq!(edges.len(), 2);
    assert!(edges
        .iter()
        .all(|edge| edge.transport == EdgeTransport::DoRpcWcs));
    assert_eq!(tasks[0].slot, SlotId::Node(0));
    assert_eq!(tasks[1].slot, SlotId::Node(1));
}

#[test]
fn one_node_aggregate_is_colocated_on_the_coordinator() {
    let footer = flat_footer();
    let config = PhysicalPlannerConfig::for_coordinator(8);
    let (exec, _, _) = plan_with("SELECT SUM(a) FROM flat", ("flat", &footer), 8, &config).unwrap();
    let ExecutionPlan::Graph(ExecutionGraph { tasks, edges, .. }) = exec else {
        panic!("expected a scan graph");
    };
    assert!(tasks.len() >= 2);
    assert!(tasks.iter().all(|task| task.slot == SlotId::Coordinator));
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
        sink: Sink::Parquet(ExportFormat::plain(4096)),
        ..PhysicalPlannerConfig::for_coordinator(4)
    };
    let (exec, plan, _) = plan_with(
        "SELECT d, p FROM t ORDER BY d, p",
        ("t", &footer),
        1024,
        &config,
    )
    .unwrap();
    let Shape::RangeSort { splits, .. } = shape(&plan) else {
        panic!("{plan:?}");
    };
    let partitions = splits.len() + 1;
    let ExecutionPlan::Graph(mut graph) = exec else {
        panic!("expected graph");
    };
    let shards = parquet_export_shard_task_ids(&graph);
    assert_eq!(
        shards.len(),
        partitions,
        "expected one parquet shard writer per range partition"
    );
    // They are joined where the output plan asks for one file, and only there.
    assert!(partitions > 1 && graph.joined_shards().is_empty());
    for (layout, joined) in [
        (OutputLayout::SingleFile, &shards[..]),
        (OutputLayout::Partitioned, &[]),
        (OutputLayout::Hive, &[]),
    ] {
        graph.output = Some(OutputPlan {
            destination: under_a_prefix(),
            layout,
        });
        assert_eq!(graph.joined_shards(), joined);
    }
    // A writer that sends on is not a sink, so not a shard: no planned graph has one today.
    let sends_on = shards[0];
    graph.edges.push(ExecutionEdge {
        from: sends_on,
        to: u32::MAX - 1,
        transport: EdgeTransport::Colocated,
        stream: EdgeStream::Whole,
    });
    assert_eq!(
        parquet_export_shard_task_ids(&graph),
        shards[1..],
        "a writer that sends on is not a shard"
    );
}

/// A window partitioned by a column, on the native host with its window tasks fixed: each
/// scan sends a port to each window task, each task's rows go whole to one root, and a window
/// task computes the windows and keeps the LIMIT's rows, the root ordering, limiting and
/// projecting them.
#[test]
fn a_partitioned_window_runs_on_window_tasks_then_one_root() {
    let path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/duckdb_nulls.parquet");
    let (_, footer) = open_plan(&path).unwrap();
    let mut config = PhysicalPlannerConfig {
        min_bytes_per_node: 1,
        cross_slot: CrossSlot::Thread,
        ..PhysicalPlannerConfig::for_coordinator(2)
    };
    config.hash_aggregate.reducers = Some(FixedReducers::new(4).unwrap());
    let (exec, plan, _) = plan_with(
        "SELECT d, row_number() OVER (PARTITION BY p ORDER BY d) AS r FROM t ORDER BY r LIMIT 3",
        ("t", &footer),
        1024,
        &config,
    )
    .unwrap();
    let Shape::HashWindows { partitioning, .. } = shape(&plan) else {
        panic!("{plan:?}");
    };
    assert_eq!(partitioning.partitions, 4);
    let ExecutionPlan::Graph(ExecutionGraph {
        tasks,
        edges,
        root_task_id,
        ..
    }) = exec
    else {
        panic!("expected graph");
    };
    let scans: Vec<_> = (tasks.iter())
        .filter(|task| matches!(task.program, TaskProgram::Scan(_)))
        .collect();
    let finalisers = |steps: &dyn Fn(&[CoordinatorStep]) -> bool| {
        (tasks.iter())
            .filter(
                |task| matches!(&task.program, TaskProgram::Finaliser(f) if steps(&f.tail.steps)),
            )
            .count()
    };
    let windowed =
        |steps: &[CoordinatorStep]| matches!(steps.first(), Some(CoordinatorStep::Window(_)));
    assert_eq!(finalisers(&windowed), 4);
    assert_eq!(tasks.len(), scans.len() + 5);
    assert_eq!(edges.len(), scans.len() * 4 + 4);
    let root = tasks.iter().find(|task| task.id == root_task_id).unwrap();
    let TaskProgram::Finaliser(root) = &root.program else {
        panic!("a row root");
    };
    assert_eq!(root.producer_count, 4);
    assert!(!root
        .tail
        .steps
        .iter()
        .any(|step| matches!(step, CoordinatorStep::Window(_))));
    let (into_root, into_windows): (Vec<_>, Vec<_>) =
        edges.iter().partition(|edge| edge.to == root_task_id);
    assert!(into_root
        .iter()
        .all(|edge| edge.stream == EdgeStream::Whole));
    let window = |edge: &&ExecutionEdge| matches!(edge.stream, EdgeStream::Partition(0..4));
    assert!(into_windows.iter().all(window));
}

/// The rows of a window written as Parquet in no order go to as many writers as the plan has room
/// for, an equal share of the window tasks each; in an order, one root writes them.
#[test]
fn a_partitioned_window_in_no_order_has_several_writers() {
    let path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/duckdb_nulls.parquet");
    let (_, footer) = open_plan(&path).unwrap();
    let writers = |sql: &str, room: u32| {
        let mut config = PhysicalPlannerConfig {
            min_bytes_per_node: 1,
            cross_slot: CrossSlot::Thread,
            sink: Sink::Parquet(ExportFormat::plain(1024)),
            ..PhysicalPlannerConfig::for_coordinator(2)
        };
        config.hash_aggregate.reducers = Some(FixedReducers::new(4).unwrap());
        config.hash_aggregate.max_shards = room;
        let (exec, ..) = plan_with(sql, ("t", &footer), 1024, &config).unwrap();
        let ExecutionPlan::Graph(graph) = exec else {
            panic!("expected graph");
        };
        let windows = |id: u32| {
            let into = graph.edges.iter().filter(move |edge| edge.to == id);
            into.map(|edge| edge.from).collect::<Vec<_>>()
        };
        parquet_export_shard_task_ids(&graph)
            .into_iter()
            .map(windows)
            .collect::<Vec<_>>()
    };
    let sql = "SELECT d, d AS e, row_number() OVER (PARTITION BY p ORDER BY d) AS r FROM t";
    let shares = |sql: &str, room| -> Vec<usize> {
        let written = writers(sql, room);
        let mut windows = written.concat();
        windows.sort_unstable();
        windows.dedup();
        assert_eq!(windows.len(), 4, "each window task has one writer");
        written.iter().map(Vec::len).collect()
    };
    assert_eq!(shares(sql, 128), [1, 1, 1, 1]);
    assert_eq!(shares(sql, 3), [2, 2]);
    assert_eq!(shares(sql, 1), [4]);
    assert_eq!(shares(&format!("{sql} ORDER BY r"), 128), [4]);
}

#[test]
fn host_stream_cap_is_128() {
    assert!(check_stream_pool_layout(128, 128, "test").is_ok());
    assert!(check_stream_pool_layout(129, 1, "test").is_err());
    assert!(check_stream_pool_layout(1, 129, "test").is_err());
}

#[test]
fn same_slot_uses_in_process_transport() {
    let from = SlotId::Node(1);
    let to = SlotId::Node(1);
    assert_eq!(
        edge_transport(from, to, &PhysicalPlannerConfig::default()),
        EdgeTransport::InProcess
    );
}

/// Edges between slots move as the planner config says, the native host's on threads.
#[test]
fn cross_slot_edges_take_the_configs_transport() {
    let cases = [
        (CrossSlot::DoRpcWcs, EdgeTransport::DoRpcWcs),
        (CrossSlot::Thread, EdgeTransport::Thread),
    ];
    for (cross_slot, transport) in cases {
        let config = PhysicalPlannerConfig {
            cross_slot,
            ..PhysicalPlannerConfig::default()
        };
        assert_eq!(
            edge_transport(SlotId::Node(0), SlotId::Node(1), &config),
            transport
        );
        assert_eq!(
            edge_transport(SlotId::Node(1), SlotId::Node(1), &config),
            EdgeTransport::InProcess
        );
    }
}

/// Each ClickBench query's plan on the 500k sample with four nodes and four reducers, with
/// edges between slots crossing by `cross_slot`, by label; `None` when the sample is missing.
fn clickbench_plans(cross_slot: CrossSlot) -> Option<Vec<(String, ExecutionPlan)>> {
    let path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../data/hits_subset_500k.parquet");
    if !path.exists() {
        eprintln!("hits_subset_500k.parquet missing: skipped");
        return None;
    }
    let (_, footer) = open_plan(&path).unwrap();
    let mut config = PhysicalPlannerConfig {
        cross_slot,
        max_nodes: 4,
        ..PhysicalPlannerConfig::default()
    };
    config.hash_aggregate.reducers = Some(FixedReducers::new(4).unwrap());
    let queries = include_str!("../../../../../scripts/clickbench-queries.tsv");
    let plans = queries
        .lines()
        .filter_map(|line| line.split_once('\t'))
        .filter_map(|(label, sql)| {
            let (exec, _, _) = plan_with(sql, ("hits", &footer), 8192, &config).ok()?;
            Some((label.to_string(), exec))
        })
        .collect();
    Some(plans)
}

/// The hash reducer program of each ClickBench query's plan on the 500k sample with four nodes
/// and four reducers; `None` when the sample is missing.
fn clickbench_reducers() -> Option<Vec<(String, HashReducerProgram)>> {
    let reducers = clickbench_plans(CrossSlot::DoRpcWcs)?
        .into_iter()
        .filter_map(|(label, exec)| {
            let ExecutionPlan::Graph(ExecutionGraph { tasks, .. }) = exec else {
                return None;
            };
            tasks.into_iter().find_map(|task| match task.program {
                TaskProgram::Reducer(reducer) => Some((label.clone(), reducer)),
                _ => None,
            })
        })
        .collect();
    Some(reducers)
}

#[test]
fn the_reducer_accepts_every_clickbench_reducer() {
    let Some(reducers) = clickbench_reducers() else {
        return;
    };
    let mut accepted: Vec<&str> = reducers
        .iter()
        .filter(|(_, reducer)| hash_reducer(reducer.clone()).is_ok())
        .map(|(label, _)| label.as_str())
        .collect();
    accepted.sort_unstable();
    // Every aggregate with reducers: COUNT(DISTINCT)'s (group, value) pairs (Q4, Q8 to Q11, Q13),
    // approx distinct's sketches (A2 to A4) and text MIN and MAX (Q21, Q22, Q28) included. A
    // job's scans all combine (`build_ops`), so their reducers read partials.
    let mut expected = vec![
        "Q4", "Q5", "Q7", "Q8", "Q9", "Q10", "Q11", "Q12", "Q13", "Q14", "Q15", "Q16", "Q17",
        "Q18", "Q21", "Q22", "Q27", "Q28", "Q30", "Q31", "Q32", "Q33", "Q34", "Q35", "Q36", "Q37",
        "Q38", "Q39", "Q40", "Q41", "Q42", "D1", "D3", "D4", "D5", "S2", "S3", "S4", "S7", "S10",
        "A2", "A3", "A4",
    ];
    expected.sort_unstable();
    assert_eq!(accepted, expected);
    assert_eq!(reducers.len(), expected.len(), "every reducer is accepted");
}

/// A reducer can run: COUNT(*) by column 0 of `flat.parquet`.
fn count_by_a() -> HashReducerProgram {
    HashReducerProgram {
        producer_count: 2,
        catalog: catalog_from_footers(&[("", &flat_footer())]),
        group_by: vec![0],
        aggregates: vec![wcol_exec::program::types::AggExpr::CountStar],
        skip: 0,
        fetch: Some(10),
        cut: Cut::Rank(0),
        ties: vec![0],
        spill: (SpillTarget::Bytes(1 << 20), 0),
        emit_aggregates: None,
        having: None,
    }
}

#[test]
fn a_reducer_v2_cannot_run_is_refused() {
    assert!(hash_reducer(count_by_a()).is_ok());
    let no_column = HashReducerProgram {
        group_by: vec![99],
        ..count_by_a()
    };
    assert_eq!(
        hash_reducer(no_column).unwrap_err(),
        Refusal::Reducer(wcol_exec::tasks::reduce::Unsupported::NoSuchColumn(99))
    );
}

#[test]
fn a_job_whose_reducers_may_not_spill_is_refused_as_it_is_planned() {
    let mut config = PhysicalPlannerConfig::default();
    config.hash_aggregate.reducers = Some(FixedReducers::new(2).unwrap());
    let mut plan = |spills| {
        config.hash_aggregate.group_spill_enabled = spills;
        let sql = "SELECT a, COUNT(*) FROM flat GROUP BY a";
        plan_with(sql, ("flat", &flat_footer()), 8, &config).map(|_| ())
    };
    plan(true).unwrap();
    let error = plan(false).unwrap_err();
    assert_eq!(error.class(), ErrorClass::Refused);
    assert!(error.as_str().contains("groupSpill"), "{error}");
}

#[test]
fn a_reducer_ranks_only_what_fits() {
    let big = HashReducerProgram {
        fetch: Some(1 << 20),
        ..count_by_a()
    };
    let big = hash_reducer(big).unwrap();
    assert_eq!((big.cut, big.ties), (Cut::None, vec![]));
    let small = hash_reducer(count_by_a()).unwrap();
    assert_eq!((small.cut, small.ties), (Cut::Rank(0), vec![0]));
}

#[test]
fn each_partitions_reducer_spills_to_its_own_session() {
    use wcol_exec::program::Cursor;
    let reducer = count_by_a();
    let program = hash_reducer_program(&reducer, 3).encode();
    assert_eq!(program[..6], [PROGRAM_TAG, 1, 0, 0, 0, OP_HASH_REDUCER]);
    let decoded = wcol_exec::tasks::reduce::program::decode_hash_reducer_program(&mut Cursor::new(
        &program[6..],
    ))
    .unwrap();
    assert_eq!(decoded.spill, (SpillTarget::Bytes(1 << 20), 3));
    assert_eq!(decoded.group_by, reducer.group_by);
    assert_eq!(decoded.cut, reducer.cut);
    assert_eq!(decoded.ties, reducer.ties);
}

#[test]
fn a_v2_aggregate_jobs_scans_combine_in_the_planned_combiner_budget() {
    use crate::plan::query_dispatch::COMBINER_BYTES;
    let config = PhysicalPlannerConfig::default();
    let (exec, _, _) = plan_with(
        "SELECT a, COUNT(*) FROM flat GROUP BY a",
        ("flat", &flat_footer()),
        8,
        &config,
    )
    .unwrap();
    assert!(!scans(&exec).is_empty());
    for scan in scans(&exec) {
        let ScanOutput::Combine(combines) = &scan.output else {
            panic!("an aggregate scan that does not combine");
        };
        assert_eq!(combines.len(), 1);
        assert_eq!(combines[0].table_bytes, COMBINER_BYTES);
    }
}

/// A LIMIT that wants only the smallest groups by an integer first key, with no ORDER BY or
/// by the group keys: each scan keeps the rows of its `skip + fetch` least first key parts
/// and queues its units by that key's footer bounds. A string first key, a descending order,
/// HAVING or a COUNT(DISTINCT) keep every row.
#[test]
fn scans_keep_only_the_smallest_groups_under_a_limit_by_key() {
    let smallest = |sql: &str| -> Vec<Option<u64>> {
        let (exec, _) = built(sql, 2, None);
        scans(&exec)
            .iter()
            .flat_map(|scan| match &scan.output {
                ScanOutput::Combine(combines) => combines.iter().map(|c| c.smallest).collect(),
                ScanOutput::Rows(_) => vec![],
            })
            .collect()
    };
    let every = |sql: &str| smallest(sql).iter().all(Option::is_none);
    for (sql, n) in [
        ("SELECT a, COUNT(*) FROM flat GROUP BY a LIMIT 3", 3),
        (
            "SELECT a, b, COUNT(*) FROM flat GROUP BY a, b LIMIT 3 OFFSET 2",
            5,
        ),
        (
            "SELECT a, SUM(a) FROM flat GROUP BY a ORDER BY a LIMIT 4",
            4,
        ),
    ] {
        let kept = smallest(sql);
        assert!(
            !kept.is_empty() && kept.iter().all(|&k| k == Some(n)),
            "{sql}: {kept:?}"
        );
    }
    for sql in [
        "SELECT b, COUNT(*) FROM flat GROUP BY b LIMIT 3",
        "SELECT a, COUNT(*) FROM flat GROUP BY a ORDER BY a DESC LIMIT 3",
        "SELECT a, COUNT(*) FROM flat GROUP BY a HAVING COUNT(*) > 2 LIMIT 3",
        "SELECT a, COUNT(*) FROM flat GROUP BY a HAVING COUNT(*) > 2 OR SUM(a) = 1 LIMIT 3",
        "SELECT b, COUNT(*) FROM flat GROUP BY b ORDER BY b LIMIT 3",
        "SELECT a + 1 AS x, COUNT(*) FROM flat GROUP BY a + 1 ORDER BY x LIMIT 3",
        "SELECT a, COUNT(*) FROM flat GROUP BY a HAVING SUM(a) > 2 ORDER BY a LIMIT 3",
        "SELECT a, COUNT(DISTINCT b) FROM flat GROUP BY a LIMIT 3",
        "SELECT a, COUNT(*) AS c FROM flat GROUP BY a ORDER BY c LIMIT 3",
        "SELECT a, COUNT(*) FROM flat GROUP BY a",
        "SELECT a, COUNT(*) FROM flat GROUP BY a LIMIT 1025",
    ] {
        assert!(every(sql), "{sql}");
    }
}

#[test]
fn a_v2_mixed_distinct_scan_feeds_two_reducer_families() {
    use wcol_exec::program::types::{AggExpr, AggKind};
    let mut config = PhysicalPlannerConfig::default();
    config.hash_aggregate.reducers = Some(FixedReducers::new(2).unwrap());
    let (exec, _, _) = plan_with(
        "SELECT a, COUNT(*), COUNT(DISTINCT b) FROM flat GROUP BY a",
        ("flat", &flat_footer()),
        8,
        &config,
    )
    .unwrap();
    for scan in scans(&exec) {
        let ScanOutput::Combine(combines) = &scan.output else {
            panic!("a mixed scan that does not combine");
        };
        assert_eq!(combines.len(), 2);
        assert_eq!(combines[0].aggregates[0], AggExpr::CountStar);
        assert_eq!(
            combines[1].aggregates[0].kind(),
            Some(AggKind::CountDistinct)
        );
        assert_eq!(combines[0].partitions, 2);
        assert_eq!(combines[1].partitions, 2);
        // Partitioned on (a, b): the states go by their group, the pairs by the whole pair.
        assert_eq!(combines[1].route, wcol_aggregate::combine::Route::Key);
    }
    let finaliser = root_program(&exec);
    let ExecutionPlan::Graph(ExecutionGraph { edges, .. }) = &exec else {
        panic!("expected graph");
    };
    let opcodes = opcodes(&exec);
    let scans = opcodes.iter().filter(|&&op| op == OP_SCAN).count();
    let reducers = opcodes.iter().filter(|&&op| op == OP_HASH_REDUCER).count();
    assert!(scans > 0);
    assert_eq!(reducers, 4);
    let scan_to_reducer = edges
        .iter()
        .filter(|edge| edge.stream != EdgeStream::Whole)
        .count();
    assert_eq!(scan_to_reducer, scans * 4);
    assert_eq!(finaliser.producer_count, 4);
    let merge = merge_input(finaliser);
    assert_eq!(
        merge.groups.aggregates,
        [AggExpr::CountStar, AggExpr::of(AggKind::Count, 1)]
    );
}

#[test]
fn ranks_only_a_limit_whose_counts_fit_a_mebibyte() {
    let config = |fetch| {
        let reducer = HashReducerProgram {
            fetch,
            ..count_by_a()
        };
        wcol_exec::tasks::reduce::config(&reducer, 1, wcol_aggregate::stream::MAX_FRAME).unwrap()
    };
    assert!(rank_fits(&config(Some(10))));
    assert!(rank_fits(&config(None)), "no cut holds nothing");
    // 8 bytes a count.
    assert!(rank_fits(&config(Some(1 << 17))));
    assert!(!rank_fits(&config(Some((1 << 17) + 1))));
}

#[test]
fn a_scan_task_is_encoded_as_its_program() {
    use wcol_exec::program::Cursor;
    use wcol_exec::tasks::scan::program::scanner::ScannerSettings;
    use wcol_exec::tasks::scan::program::{
        decode_scan_program, Keep, RowGroups, RowSend, Rows, ScanInput, ScanSource,
    };
    let catalog = catalog_from_footers(&[("", &flat_footer())]);
    let program = ScanProgram {
        computed: Vec::new(),
        batch_rows: 512,
        catalog: catalog.clone(),
        source: ScanSource {
            input: ScanInput::Parquet(RowGroups {
                groups: Vec::new(),
                scan: ScannerSettings {
                    page_bytes: 1 << 20,
                    dictionary_bytes: 1 << 20,
                    string_bytes: 1 << 20,
                    window: 4,
                    reads: 4,
                    read_bytes: 1 << 20,
                    gap_bytes: 1 << 10,
                },
            }),
            claim_units: Vec::new(),
        },
        filter: Vec::new(),
        output: ScanOutput::Rows(Rows {
            columns: vec![0],
            keep: Keep::All,
            send: RowSend::Coordinator,
        }),
    };
    let bytes = TaskProgram::Scan(program.clone()).encode();
    assert_eq!(bytes[..6], [PROGRAM_TAG, 1, 0, 0, 0, OP_SCAN]);
    let decoded = decode_scan_program(&mut Cursor::new(&bytes[6..])).unwrap();
    assert_eq!(decoded, program);
}

/// `sql` on `flat.parquet` with two nodes and `reducers`, exported to Parquet with
/// `export_rows` rows a row group: its graph, and its plan's finalize steps.
fn built(
    sql: &str,
    reducers: u32,
    export_rows: Option<u32>,
) -> (
    ExecutionPlan,
    Vec<wcol_exec::tasks::finalise::coordinator::CoordinatorStep>,
) {
    let mut config = PhysicalPlannerConfig::default();
    config.hash_aggregate.reducers = Some(FixedReducers::new(reducers).unwrap());
    config.sink = export_rows.map_or(Sink::ROWS, |rows| Sink::Parquet(ExportFormat::plain(rows)));
    let (exec, plan, _) = plan_with(sql, ("flat", &flat_footer()), 8, &config).unwrap();
    let steps = crate::plan::result::finalize_steps(merge(&plan)).unwrap();
    (exec, steps)
}

#[test]
fn a_gather_finaliser_reads_the_scans_partials() {
    use wcol_exec::program::types::{AggExpr, AggKind};
    let sql = "SELECT a, COUNT(DISTINCT b) FROM flat GROUP BY a";
    let (exec, steps) = built(sql, 1, None);
    // `flat.parquet` is below the byte floor of a second node.
    assert_eq!(opcodes(&exec), [OP_SCAN, OP_FINALISE]);
    let finaliser = root_program(&exec);
    assert_eq!(finaliser.producer_count, 1);
    assert_eq!(finaliser.tail, TailProgram::rows(steps));
    let merge = merge_input(finaliser);
    assert_eq!(merge.groups.group_by, vec![0]);
    let spill_target = PhysicalPlannerConfig::default().hash_aggregate.spill_target;
    assert_eq!(merge.spill_target, spill_target);
    assert_eq!((merge.partition, merge.having), (0, None));
    // No reducer folds a gather's pairs: the finaliser reads them as the scans send them.
    assert_eq!(
        merge.groups.aggregates,
        [AggExpr::of(AggKind::CountDistinct, 1)]
    );
}

#[test]
fn a_hash_graph_runs_reducer_v2_and_a_finaliser_of_their_output() {
    use wcol_exec::program::types::{AggExpr, AggKind};
    let sql = "SELECT a, COUNT(DISTINCT b) FROM flat GROUP BY a";
    let (exec, steps) = built(sql, 2, None);
    assert_eq!(
        opcodes(&exec),
        [OP_SCAN, OP_HASH_REDUCER, OP_HASH_REDUCER, OP_FINALISE]
    );
    let finaliser = root_program(&exec);
    assert_eq!(finaliser.producer_count, 2);
    // Its spill session follows its reducers' (partitions 0 and 1).
    let spill_target = PhysicalPlannerConfig::default().hash_aggregate.spill_target;
    let merge = merge_input(finaliser);
    assert_eq!(merge.spill_target, spill_target);
    assert_eq!((merge.partition, merge.having), (2, None));
    assert_eq!(finaliser.tail, TailProgram::rows(steps));
    // The reducers fold COUNT(DISTINCT)'s pairs: their output counts each group's values.
    assert_eq!(merge.groups.aggregates, [AggExpr::of(AggKind::Count, 1)]);
}

#[test]
fn a_native_host_sizes_its_reducers_and_their_finalisers_tables() {
    let sql = "SELECT a, COUNT(DISTINCT b) FROM flat GROUP BY a";
    let mut config = PhysicalPlannerConfig::default();
    config.hash_aggregate.reducers = Some(FixedReducers::new(2).unwrap());
    config.hash_aggregate.spill_target = SpillTarget::HostShare;
    let (exec, _, _) = plan_with(sql, ("flat", &flat_footer()), 8, &config).unwrap();
    // No target of the plan's own: the host sizes each table to its share.
    let share = SpillTarget::HostShare;
    let reducers: Vec<&HashReducerProgram> = graph_tasks(&exec)
        .iter()
        .filter_map(|task| match &task.program {
            TaskProgram::Reducer(reducer) => Some(reducer),
            _ => None,
        })
        .collect();
    assert_eq!(reducers.len(), 2);
    for (partition, reducer) in (0u32..).zip(&reducers) {
        assert_eq!(reducer.spill, (share, partition));
    }
    let merge = merge_input(root_program(&exec));
    assert_eq!(merge.spill_target, share);
    assert_eq!((merge.partition, merge.having), (2, None));
}

/// However many reducers it takes: a gather, which has none, still runs.
#[test]
fn a_job_whose_groups_may_not_spill_is_refused_its_reducers() {
    let sql = "SELECT a, COUNT(*) FROM flat GROUP BY a";
    let planned = |reducers| {
        let mut config = PhysicalPlannerConfig::default();
        config.hash_aggregate.group_spill_enabled = false;
        config.hash_aggregate.reducers = FixedReducers::new(reducers).ok();
        plan_with(sql, ("flat", &flat_footer()), 8, &config).map(drop)
    };
    planned(1).unwrap();
    let error = planned(2).unwrap_err();
    assert_eq!(
        (error.class(), error.as_str()),
        (
            wcol_data::error::ErrorClass::Refused,
            "WCOL cannot run this job: groupSpill is false, and WCOL groups on reducers only where \
             they may spill"
        )
    );
}

#[test]
fn a_hash_shard_export_is_a_finaliser_of_one_reducer() {
    let sql = "SELECT a, COUNT(*) FROM flat GROUP BY a";
    let (exec, _) = built(sql, 2, Some(4096));
    assert_eq!(
        opcodes(&exec),
        [
            OP_SCAN,
            OP_HASH_REDUCER,
            OP_HASH_REDUCER,
            OP_FINALISE,
            OP_FINALISE
        ]
    );
    let exports = finalisers(&exec);
    assert_eq!(exports.len(), 2);
    for export in exports {
        assert_eq!(export.producer_count, 1);
        assert!(streams(export));
        assert!(matches!(
            &export.tail.sink,
            FinaliseSink::Parquet { format, .. } if *format == ExportFormat::plain(4096)
        ));
    }
}

#[test]
fn a_finaliser_v2_cannot_read_is_refused() {
    let err = readable(Groups {
        catalog: catalog_from_footers(&[("", &flat_footer())]),
        group_by: vec![9],
        ..Groups::default()
    })
    .unwrap_err();
    assert_eq!(
        err,
        Refusal::Finaliser(wcol_exec::tasks::reduce::Unsupported::NoSuchColumn(9))
    );
}

#[test]
fn having_goes_where_groups_are_whole() {
    let reducers = |exec: &ExecutionPlan| -> Vec<HashReducerProgram> {
        graph_tasks(exec)
            .iter()
            .filter_map(|task| match &task.program {
                TaskProgram::Reducer(reducer) => Some(reducer.clone()),
                _ => None,
            })
            .collect()
    };
    let merging = |exec: &ExecutionPlan| merge_input(root_program(exec)).having;
    let bound = Some(wcol_aggregate::CountBound {
        aggregate: 0,
        min: 3,
        max: u64::MAX,
    });
    let ranked = "ORDER BY c DESC LIMIT 5";
    // One family partitioned by `a`: each reducer holds its groups whole, drops those HAVING
    // does, then ranks the rest.
    let sql = format!("SELECT a, COUNT(*) AS c FROM flat GROUP BY a HAVING COUNT(*) > 2 {ranked}");
    let (exec, _) = built(&sql, 2, None);
    let on = reducers(&exec);
    assert_eq!(on.len(), 2);
    assert!(on
        .iter()
        .all(|r| r.having == bound && r.cut == Cut::Rank(0)));
    assert_eq!(merging(&exec), None);
    // Beside a COUNT(DISTINCT), whose groups fold only as they are output, HAVING keeps a
    // group by its truth once its values are final: no reducer bounds or ranks them, and on a
    // gather neither does the finaliser's merge.
    let sql = format!(
        "SELECT a, COUNT(*) AS c, COUNT(DISTINCT b) FROM flat GROUP BY a \
         HAVING COUNT(*) > 2 {ranked}"
    );
    let (exec, _) = built(&sql, 2, None);
    let on = reducers(&exec);
    assert_eq!(on.len(), 4);
    assert!(on.iter().all(|r| r.having.is_none() && r.cut == Cut::None));
    assert_eq!(merging(&exec), None);
    let (exec, _) = built(&sql, 1, None);
    assert_eq!(opcodes(&exec), [OP_SCAN, OP_FINALISE]);
    assert_eq!(merging(&exec), None);
    // A gather's finaliser merges the scans' partials into whole groups.
    let (exec, _) = built(
        "SELECT a, COUNT(*) FROM flat GROUP BY a HAVING COUNT(*) > 2",
        1,
        None,
    );
    assert_eq!(opcodes(&exec), [OP_SCAN, OP_FINALISE]);
    assert_eq!(merging(&exec), bound);
}

#[test]
fn reducers_of_whole_groups_cut_them_to_a_limit_s_groups() {
    let cuts = |sql: &str| -> Vec<(Cut, u64, Option<u64>)> {
        let (exec, _) = built(sql, 2, None);
        graph_tasks(&exec)
            .iter()
            .filter_map(|task| match &task.program {
                TaskProgram::Reducer(r) => Some((r.cut, r.skip, r.fetch)),
                _ => None,
            })
            .collect()
    };
    let any = |skip, fetch| vec![(Cut::Any, skip, Some(fetch)); 2];
    let least = |skip, fetch| vec![(Cut::Least, skip, Some(fetch)); 2];
    let none = |skip, fetch| vec![(Cut::None, skip, fetch); 2];
    for (sql, expect) in [
        // No order: any `skip + fetch` groups, HAVING dropping groups first on the reducer;
        // under an integer first key, the least groups by key, which the scans find too.
        (
            "SELECT a, COUNT(*) FROM flat GROUP BY a LIMIT 3",
            least(0, 3),
        ),
        (
            "SELECT b, SUM(a) FROM flat GROUP BY b LIMIT 3 OFFSET 2",
            any(2, 3),
        ),
        (
            "SELECT a, COUNT(*) FROM flat GROUP BY a HAVING COUNT(*) > 2 LIMIT 3",
            any(0, 3),
        ),
        // Ordered by group keys alone: the least by them.
        (
            "SELECT a, COUNT(*) FROM flat GROUP BY a ORDER BY a LIMIT 3",
            least(0, 3),
        ),
        (
            "SELECT b, SUM(a) FROM flat GROUP BY b ORDER BY b LIMIT 3 OFFSET 2",
            least(2, 3),
        ),
        // An order the reducers cannot rank by, no LIMIT, and pairs, which a reducer folds
        // only as it outputs them: every group.
        (
            "SELECT b, SUM(a) AS s FROM flat GROUP BY b ORDER BY s LIMIT 3",
            none(0, Some(3)),
        ),
        (
            "SELECT a, COUNT(*) FROM flat GROUP BY a ORDER BY a DESC LIMIT 3",
            none(0, Some(3)),
        ),
        ("SELECT a, COUNT(*) FROM flat GROUP BY a", none(0, None)),
        (
            "SELECT a, COUNT(DISTINCT b) FROM flat GROUP BY a LIMIT 3",
            none(0, Some(3)),
        ),
        // A HAVING no count bounds keeps groups only once their values are final, on the
        // finaliser: a reducer cuts none, ranked or not.
        (
            "SELECT a, COUNT(*) FROM flat GROUP BY a HAVING SUM(a) > 2 LIMIT 3",
            none(0, Some(3)),
        ),
        (
            "SELECT a, COUNT(*) FROM flat GROUP BY a HAVING SUM(a) > 2 ORDER BY a LIMIT 3",
            none(0, Some(3)),
        ),
        (
            "SELECT a, COUNT(*) AS c FROM flat GROUP BY a HAVING SUM(a) > 2 \
             ORDER BY c DESC LIMIT 3",
            none(0, Some(3)),
        ),
    ] {
        assert_eq!(cuts(sql), expect, "{sql}");
    }
    // Two families each hold part of a group: no reducer may drop one.
    let mixed = cuts("SELECT a, COUNT(*), COUNT(DISTINCT b) FROM flat GROUP BY a LIMIT 3");
    assert_eq!(mixed, vec![(Cut::None, 0, Some(3)); 4]);
}

#[test]
fn a_parquet_export_writes_shards_only_of_groups_having_kept() {
    // One family: each reducer drops the groups HAVING does, and a shard writes the rest.
    let sql = "SELECT a, COUNT(DISTINCT b), COUNT(*) FROM flat GROUP BY a HAVING COUNT(*) > 2";
    let one = "SELECT a, COUNT(*) FROM flat GROUP BY a HAVING COUNT(*) > 2";
    let (exec, _) = built(one, 2, Some(4096));
    assert_eq!(finalisers(&exec).len(), 2);
    assert!(graph_tasks(&exec).iter().all(|task| match &task.program {
        TaskProgram::Reducer(reducer) => reducer.having.is_some(),
        TaskProgram::Finaliser(finaliser) => streams(finaliser),
        _ => true,
    }));
    // Beside a COUNT(DISTINCT), one finaliser merges the groups, keeps those HAVING does by
    // its truth, the one value computed, and writes them.
    let (exec, _) = built(sql, 2, Some(4096));
    let exports = finalisers(&exec);
    assert_eq!(exports.len(), 1);
    assert_eq!(merge_input(exports[0]).groups.keep, Some(0));
    // A HAVING no count bounds, over few groups: one finaliser merges the groups, keeps them by
    // its truth, the one value computed, and writes them.
    let kept = "SELECT a, COUNT(*) FROM flat GROUP BY a HAVING SUM(a) > 2";
    let (exec, _) = built(kept, 2, Some(4096));
    let exports = finalisers(&exec);
    assert_eq!(exports.len(), 1);
    assert_eq!(merge_input(exports[0]).groups.keep, Some(0));
}

#[test]
fn a_having_of_no_one_count_is_written_in_shards_of_many_groups() {
    let path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../data/hits_subset_500k.parquet");
    let footer = open_plan(&path).unwrap().1;
    // The reducers of a native host with `memory`, and its finalisers.
    let planned = |sql: &str, memory: u64| {
        let mut config = PhysicalPlannerConfig {
            cross_slot: CrossSlot::Thread,
            sink: Sink::Parquet(ExportFormat::plain(4096)),
            ..PhysicalPlannerConfig::for_coordinator(1)
        };
        config.within(memory);
        let exec = plan_with(sql, ("hits", &footer), 1024, &config).unwrap();
        let reducer = |task: &&ExecutionTask| matches!(task.program, TaskProgram::Reducer(_));
        let reducers = graph_tasks(&exec.0).iter().filter(reducer).count();
        (reducers, finalisers(&exec.0).into_iter().cloned().collect())
    };
    let by = |key: &str, having: &str| {
        format!(
            "SELECT {key}, COUNT(*), COUNT(DISTINCT URLHash) FROM hits GROUP BY {key} \
             HAVING COUNT(*) > 2 AND {having}"
        )
    };
    let two = "COUNT(DISTINCT URLHash) > 1";
    // Each partition's shard keeps its own of the users, by the truth computed after those of
    // its two sides.
    let (_, shards): (_, Vec<FinaliseProgram>) = planned(&by("UserID", two), 8 << 30);
    assert!(shards.len() > 1);
    for shard in shards {
        let FinaliseInput::Stream(groups) = &shard.input else {
            panic!("{:?}", shard.input);
        };
        assert_eq!(groups.keep, Some(2));
    }
    // One merge writes the users where memory holds one shard, from no fewer reducers for it;
    // the regions, whose users are spread over the partitions; and the least of the users.
    let ordered = by("UserID", two) + " ORDER BY UserID LIMIT 9";
    for (sql, memory) in [
        (by("UserID", two), 256 << 20),
        (by("RegionID", two), 8 << 30),
        (ordered, 8 << 30),
    ] {
        let (reducers, merges): (_, Vec<FinaliseProgram>) = planned(&sql, memory);
        assert!(reducers > 1, "{sql}");
        assert_eq!(merges.len(), 1, "{sql}");
        assert_eq!(merge_input(&merges[0]).groups.keep, Some(2));
    }
}

#[test]
fn a_parquet_export_of_complementary_families_is_written_by_one_merge() {
    // Each family's reducers hold part of a group: no partition's shard would hold it whole.
    let sql = "SELECT a, COUNT(DISTINCT b), COUNT(*) FROM flat GROUP BY a";
    let (exec, _) = built(sql, 2, Some(4096));
    let exports = finalisers(&exec);
    assert_eq!(exports.len(), 1);
    assert!(matches!(exports[0].input, FinaliseInput::Merge(_)));
}

/// Each task's inputs, in the order of its ports.
fn inputs(exec: &ExecutionPlan) -> Vec<Vec<u32>> {
    let ExecutionPlan::Graph(ExecutionGraph { tasks, edges, .. }) = exec else {
        panic!("expected a graph");
    };
    let into = |id: u32| edges.iter().filter(move |edge| edge.to == id);
    (tasks.iter())
        .map(|task| into(task.id).map(|edge| edge.from).collect())
        .collect()
}

#[test]
fn a_native_host_joins_complementary_families_a_partition_at_a_time() {
    use wcol_exec::program::types::AggKind;
    let path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../data/hits_subset_500k.parquet");
    let footer = open_plan(&path).unwrap().1;
    let planned = |sql: &str, cross_slot| {
        let mut config = PhysicalPlannerConfig::for_coordinator(32);
        config.hash_aggregate.reducers = Some(FixedReducers::new(4).unwrap());
        config.cross_slot = cross_slot;
        let exec = plan_with(sql, ("hits", &footer), 1024, &config).unwrap();
        (scans(&exec.0).len() as u32, exec.0)
    };
    let reducer = |exec: &ExecutionPlan, id: u32| match &graph_tasks(exec)[id as usize].program {
        TaskProgram::Reducer(reducer) => reducer.clone(),
        other => panic!("{other:?}"),
    };
    let by = |key: &str| {
        format!(
            "SELECT {key}, COUNT(*) AS c, COUNT(DISTINCT UserID) FROM hits GROUP BY {key} \
             HAVING COUNT(*) > 2 ORDER BY c DESC LIMIT 10"
        )
    };
    let bound = Some(wcol_aggregate::CountBound {
        aggregate: 0,
        min: 3,
        max: u64::MAX,
    });
    // Each phrase is whole on one partition, where the counts' reducer reads the scans and the
    // distinct count's reducer: HAVING drops the phrase there or it is ranked, and the finaliser
    // reads no more than the ranked groups.
    let (first, exec) = planned(&by("SearchPhrase"), CrossSlot::Thread);
    let reads = inputs(&exec);
    let scans: Vec<u32> = (0..first).collect();
    for partition in 0..4 {
        let (joining, other) = (first + partition, first + 4 + partition);
        assert_eq!(reads[other as usize], scans);
        let pairs = reducer(&exec, other);
        assert_eq!((pairs.cut, pairs.having), (Cut::None, None));
        assert_eq!(reads[joining as usize], [&scans[..], &[other]].concat());
        let joined = reducer(&exec, joining);
        assert_eq!((joined.cut, joined.having), (Cut::Rank(0), bound));
        assert_eq!((joined.producer_count, joined.fetch), (first + 1, Some(10)));
        assert_eq!(joined.spill.1, partition);
    }
    assert_eq!(
        reads.last(),
        Some(&(first..first + 4).collect::<Vec<u32>>())
    );
    let merged = |exec: &ExecutionPlan| {
        let merge = merge_input(root_program(exec));
        (merge.partition, merge.having)
    };
    // Its runs follow the reducers'.
    assert_eq!(merged(&exec), (8, None));
    // Its scans' group partials have a COUNT of no rows in the distinct count's place.
    let ScanOutput::Combine(combines) = &self::scans(&exec)[0].output else {
        panic!("a scan that does not combine");
    };
    let kinds = |at: usize| combines[at].aggregates.iter().map(|agg| agg.kind());
    assert!(kinds(0).eq([None, Some(AggKind::Count)]));
    assert!(kinds(1).eq([Some(AggKind::CountDistinct)]));
    // Two distinct counts: the joining reducers read theirs, and no scan.
    let (first, exec) = planned(
        "SELECT SearchPhrase, COUNT(DISTINCT UserID) AS u, COUNT(DISTINCT RegionID) FROM hits \
         GROUP BY SearchPhrase ORDER BY u DESC LIMIT 10",
        CrossSlot::Thread,
    );
    let reads = inputs(&exec);
    for joining in first..first + 4 {
        assert_eq!(reads[joining as usize], [joining + 4, joining + 8]);
        assert_eq!(reducer(&exec, joining).cut, Cut::Rank(0));
    }
    assert_eq!(merged(&exec), (12, None));
    // One region's users are spread over the partitions, and between Durable Objects no reducer
    // reads another: the finaliser joins the groups.
    for (key, cross_slot) in [
        ("RegionID", CrossSlot::Thread),
        ("SearchPhrase", CrossSlot::DoRpcWcs),
    ] {
        let (first, exec) = planned(&by(key), cross_slot);
        let families: Vec<u32> = (first..first + 8).collect();
        assert_eq!(inputs(&exec).last(), Some(&families), "{key}");
        assert_eq!(merged(&exec), (8, None), "{key}");
    }
}

#[test]
fn a_native_export_of_complementary_families_is_a_shard_a_partition_of_many_groups() {
    let path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../data/hits_subset_500k.parquet");
    let footer = open_plan(&path).unwrap().1;
    let mut config = PhysicalPlannerConfig {
        cross_slot: CrossSlot::Thread,
        sink: Sink::Parquet(ExportFormat::plain(4096)),
        max_nodes: 1,
        ..Default::default()
    };
    config.hash_aggregate.reducers = Some(FixedReducers::new(2).unwrap());
    let planned = |key: &str| {
        let sql =
            format!("SELECT {key}, COUNT(DISTINCT URLHash), COUNT(*) FROM hits GROUP BY {key}");
        plan_with(&sql, ("hits", &footer), 1024, &config).unwrap().0
    };
    let exec = planned("UserID");
    let exports = finalisers(&exec);
    assert_eq!(exports.len(), 2);
    assert!(exports.iter().all(|export| streams(export)));
    // One scan, two reducers that join its groups with the distinct count's, and their shards.
    let read: Vec<Vec<u32>> = vec![vec![0, 3], vec![0, 4], vec![0], vec![0], vec![1], vec![2]];
    assert_eq!(inputs(&exec)[1..], read);
    // A region's values are spread over the partitions, so one finaliser merges the regions.
    let exec = planned("RegionID");
    let exports = finalisers(&exec);
    assert_eq!(exports.len(), 1);
    assert!(matches!(exports[0].input, FinaliseInput::Merge(_)));
}

/// The count a hash graph's reducers rank its groups by, and how they order its ties.
fn rank(plan: &WcolPhysicalPlan) -> Option<(u32, Vec<u32>)> {
    match shape(plan) {
        Shape::Hash { keys, merge, .. } => hash_graph::rank_count_aggregate(*keys, merge),
        other => panic!("{other:?}"),
    }
}

#[test]
fn whole_group_distinct_is_ranked_on_reducers() {
    // Q13 on the hits sample: each phrase is whole on one reducer, so the reducers rank its
    // distinct count; without a rank they would send every phrase.
    use wcol_aggregate::combine::Route;
    let path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../data/hits_subset_500k.parquet");
    let footer = open_plan(&path).unwrap().1;
    let mut config = PhysicalPlannerConfig::for_coordinator(32);
    config.hash_aggregate.reducers = Some(FixedReducers::new(4).unwrap());
    // The reducers' rank, and how every scan routes its pairs.
    let plan = |sql: &str| {
        let (exec, plan, _) = plan_with(sql, ("hits", &footer), 1024, &config).unwrap();
        let routes: Vec<Route> = scans(&exec)
            .iter()
            .flat_map(|scan| scan.output.combines().iter().map(|c| c.route))
            .collect();
        (rank(&plan), routes)
    };
    let (rank, routes) = plan(
        "SELECT SearchPhrase, COUNT(DISTINCT UserID) AS u FROM hits \
          WHERE SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY u DESC LIMIT 10",
    );
    assert_eq!(rank, Some((0, vec![0])));
    assert!(!routes.is_empty() && routes.iter().all(|&r| r == Route::Group));
    // RegionID groups are few: a pair goes by (RegionID, UserID), so one large region's users
    // spread over the reducers, and their counts are partial there.
    let (rank, routes) = plan(
        "SELECT RegionID, COUNT(DISTINCT UserID) AS u FROM hits \
          GROUP BY RegionID ORDER BY u DESC LIMIT 10",
    );
    assert_eq!(rank, None);
    assert!(!routes.is_empty() && routes.iter().all(|&r| r == Route::Key));
}

#[test]
fn a_count_is_ranked_when_its_limits_ties_go_by_group_keys() {
    // A LIMIT's tiebreak follows the count with every result column. Reducers order the groups
    // tied at their threshold by their key parts, in the tiebreak's order, so they rank only
    // when the group keys order those ties before any other aggregate or a descending key
    // does.
    let path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../data/hits_subset_500k.parquet");
    let footer = open_plan(&path).unwrap().1;
    let mut config = PhysicalPlannerConfig::for_coordinator(32);
    config.hash_aggregate.reducers = Some(FixedReducers::new(4).unwrap());
    let ranked = |sql: &str| {
        let (_, plan, _) = plan_with(sql, ("hits", &footer), 1024, &config).unwrap();
        rank(&plan)
    };
    for (sql, count, ties) in [
        (
            "SELECT SearchPhrase, COUNT(*) AS c FROM hits GROUP BY SearchPhrase \
              ORDER BY c DESC LIMIT 10",
            0,
            vec![0],
        ),
        (
            "SELECT COUNT(*) AS c, SearchPhrase FROM hits GROUP BY SearchPhrase \
              ORDER BY c DESC, SearchPhrase LIMIT 10",
            0,
            vec![0],
        ),
        (
            "SELECT RegionID, SUM(AdvEngineID), COUNT(*) AS c FROM hits GROUP BY RegionID \
              ORDER BY c DESC LIMIT 10",
            1,
            vec![0],
        ),
        // Ties go by the select list's order, not the GROUP BY's.
        (
            "SELECT SearchPhrase, SearchEngineID, COUNT(*) AS c FROM hits \
              GROUP BY SearchEngineID, SearchPhrase ORDER BY c DESC LIMIT 10",
            0,
            vec![1, 0],
        ),
        // A key left out of the select list orders nothing: its groups print alike.
        (
            "SELECT SearchPhrase, COUNT(*) AS c FROM hits \
              GROUP BY SearchEngineID, SearchPhrase ORDER BY c DESC LIMIT 10",
            0,
            vec![1],
        ),
    ] {
        assert_eq!(ranked(sql), Some((count, ties)), "{sql}");
    }
    for sql in [
        "SELECT SearchPhrase, COUNT(*) AS c FROM hits GROUP BY SearchPhrase \
          ORDER BY c DESC, SearchPhrase DESC LIMIT 10",
        "SELECT SUM(AdvEngineID), COUNT(*) AS c FROM hits GROUP BY RegionID \
          ORDER BY c DESC LIMIT 10",
        "SELECT SUM(AdvEngineID), RegionID, COUNT(*) AS c FROM hits GROUP BY RegionID \
          ORDER BY c DESC LIMIT 10",
    ] {
        assert_eq!(ranked(sql), None, "{sql}");
    }
}

#[test]
fn a_root_writes_the_json_on_the_coordinators_slot_and_anywhere_natively() {
    let footer = flat_footer();
    let config = PhysicalPlannerConfig::default();
    let columns = vec![ResultColumn {
        name: "s".into(),
        column: 0,
        print: wcol_exec::program::result_columns::Print::Plain,
    }];
    let (mut colocated, plan, _) =
        plan_with("SELECT SUM(a) FROM flat", ("flat", &footer), 8, &config).unwrap();
    let programs = (0..2)
        .map(|node| NodeProgram {
            node: NodeId(node),
            program: scans(&colocated)[0].clone(),
            request_count: 1,
            fetched_bytes: 80_000,
            work: None,
        })
        .collect();
    let steps = crate::plan::result::finalize_steps(merge(&plan)).unwrap();
    let on_node =
        build_aggregate_graph(programs, merge(&plan), &config, TailProgram::rows(steps)).unwrap();
    let mut on_node = ExecutionPlan::Graph(on_node);
    let node_wire = encode_execution_plan_wire(&on_node).unwrap();
    write_json_at_root(&mut on_node, &columns, 5, Host::Wasm).unwrap();
    assert_eq!(
        encode_execution_plan_wire(&on_node).unwrap(),
        node_wire,
        "a root on a node keeps sending row frames"
    );

    write_json_at_root(&mut on_node, &columns, 5, Host::Native).unwrap();
    write_json_at_root(&mut colocated, &columns, 5, Host::Wasm).unwrap();
    for exec in [&on_node, &colocated] {
        let ExecutionPlan::Graph(graph) = exec else {
            panic!("expected a graph");
        };
        assert_eq!(graph.root_output(), Ok(RootOutputKind::Json));
        assert_eq!(
            root_program(exec).tail.sink,
            FinaliseSink::Json {
                columns: columns.clone(),
                row_cap: 5
            }
        );
    }
    let text = r#"{"columns":["s"],"rows":[[1]]}"#;
    assert_eq!(
        result_json(&colocated, &columns, text.into(), 5).unwrap(),
        text
    );
    assert!(
        write_json_at_root(&mut colocated, &columns, 5, Host::Wasm).is_err(),
        "a root writes the json once"
    );
}

/// Each task's program, encoded for a host and decoded there, is itself, and encodes to the
/// same bytes.
#[test]
fn every_clickbench_task_program_decodes_to_itself() {
    for cross_slot in [CrossSlot::DoRpcWcs, CrossSlot::Thread] {
        let Some(plans) = clickbench_plans(cross_slot) else {
            return;
        };
        let tasks: Vec<_> = plans
            .iter()
            .filter_map(|(label, exec)| match exec {
                ExecutionPlan::Graph(ExecutionGraph { tasks, .. }) => Some((label, tasks)),
                ExecutionPlan::Footer(_) => None,
            })
            .flat_map(|(label, tasks)| tasks.iter().map(move |task| (label, &task.program)))
            .collect();
        // Ranked counts order their ties by group keys: a field the decoder must carry.
        let tied = |program: &TaskProgram| matches!(program, TaskProgram::Reducer(r) if !r.ties.is_empty());
        assert!(
            tasks.iter().any(|(_, program)| tied(program)),
            "no reducer orders its ties"
        );
        for (label, program) in tasks {
            let wire = program.encode();
            let decoded = decode_task_program(&wire).unwrap_or_else(|err| panic!("{label}: {err}"));
            assert_eq!(&decoded, program, "{label}");
            assert_eq!(decoded.encode(), wire, "{label}");
        }
    }
}

fn one_file(destination: OutputDestination) -> OutputPlan {
    OutputPlan {
        destination,
        layout: OutputLayout::SingleFile,
    }
}

fn under_a_prefix() -> OutputDestination {
    OutputDestination::Prefix {
        bucket: "bucket".into(),
        prefix: "jobs/1/".into(),
    }
}

/// A plan for where its own host puts files goes over no wire.
#[test]
fn an_export_to_its_hosts_own_place_does_not_encode() {
    let (exec, _) = built("SELECT a, COUNT(DISTINCT b) FROM flat GROUP BY a", 2, None);
    let output = one_file(OutputDestination::Host);
    let export = attach_output_plan(exec, output).unwrap();
    let error = encode_execution_plan_wire(&export).unwrap_err();
    assert_eq!(error.class(), wcol_data::error::ErrorClass::Bug);
}

#[test]
fn an_export_encodes_with_its_output_trailer() {
    let (exec, _) = built("SELECT a, COUNT(DISTINCT b) FROM flat GROUP BY a", 2, None);
    let output = one_file(under_a_prefix());
    let trailer = |joined: &[u32]| {
        let mut trailer = Vec::new();
        encode_output_trailer(&mut trailer, Some(&output), joined).unwrap();
        trailer
    };
    // An output, single file, its bucket and prefix, then whether shards are joined, and which.
    let to = [&[1, 0][..], b"\x06\0\0\0bucket", b"\x07\0\0\0jobs/1/"].concat();
    let joined = [1, 3, 0, 0, 0, 3, 0, 0, 0, 1, 0, 0, 0, 2, 0, 0, 0];
    assert_eq!(trailer(&[3, 1, 2]), [&to[..], &joined].concat());
    assert_eq!(trailer(&[]), [&to[..], &[0]].concat());
    // Its one writer's file is the object.
    let export = attach_output_plan(exec, output.clone()).unwrap();
    let wire = encode_execution_plan_wire(&export).unwrap();
    assert!(wire.ends_with(&trailer(&[])));
}

/// An export is planned as scans; a footer's answer reaching its output plan is a bug.
#[test]
fn a_footer_answer_given_an_output_plan_is_the_planners_bug() {
    use wcol_data::error::ErrorClass;
    let output = one_file(under_a_prefix());
    let footer = ExecutionPlan::Footer(Vec::new());
    let error = attach_output_plan(footer, output).unwrap_err();
    assert_eq!(
        (error.class(), error.as_str()),
        (ErrorClass::Bug, "a footer answer has no output plan")
    );
}

/// The kind byte of each task on `exec`'s wire, in the tasks' order.
fn wire_kinds(exec: &ExecutionPlan) -> Vec<u8> {
    let wire = encode_execution_plan_wire(exec).unwrap();
    let u32_at = |at: usize| u32::from_le_bytes(wire[at..at + 4].try_into().unwrap()) as usize;
    assert_eq!(wire[0], WIRE_TAG_EXECUTION_GRAPH);
    let mut at = 5;
    let mut kinds = Vec::new();
    for _ in 0..u32_at(1) {
        // Id and slot, the kind, then request count, fetched bytes and the program.
        kinds.push(wire[at + 8]);
        at += 21;
        at += 4 + u32_at(at);
        // No task of `flat.parquet` takes work at run time.
        assert_eq!(u32_at(at), u32::MAX as usize);
        at += 4;
    }
    kinds
}

/// Every graph has the one tag, and each task's kind beside its program: a host places a
/// reducer and wires a shard export without reading either's bytes.
#[test]
fn the_wire_carries_each_tasks_kind() {
    let kind = |kind: TaskKind| kind.wire_byte();
    let (gather, _) = built("SELECT a, COUNT(DISTINCT b) FROM flat GROUP BY a", 1, None);
    assert_eq!(
        wire_kinds(&gather),
        [TaskKind::Scan, TaskKind::Finaliser].map(kind)
    );
    let (export, _) = built("SELECT a, COUNT(*) FROM flat GROUP BY a", 2, Some(4096));
    assert_eq!(
        wire_kinds(&export),
        [
            TaskKind::Scan,
            TaskKind::Reducer,
            TaskKind::Reducer,
            TaskKind::ShardExport,
            TaskKind::ShardExport
        ]
        .map(kind)
    );
}

/// The name TypeScript gives each of these, for `tests/fixtures/graph-wire.json`.
fn task_kind_name(kind: TaskKind) -> &'static str {
    match kind {
        TaskKind::Scan => "scan",
        TaskKind::Reducer => "reducer",
        TaskKind::Join => "join",
        TaskKind::Finaliser => "finaliser",
        TaskKind::ShardExport => "shard_export",
    }
}

fn transport_name(transport: EdgeTransport) -> &'static str {
    match transport {
        EdgeTransport::InProcess => "in_process",
        EdgeTransport::DoRpcWcs => "do_rpc_wcs",
        EdgeTransport::Colocated => "colocated",
        EdgeTransport::Thread => "thread",
    }
}

/// The tags and the bytes of each kind and transport are those `tests/fixtures/graph-wire.json`
/// names, which `tests/execution-graph.test.ts` holds the TypeScript decoder to as well: neither
/// side changes one alone.
#[test]
fn the_wire_bytes_are_those_the_typescript_decoder_is_held_to() {
    let path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/graph-wire.json");
    let text = std::fs::read_to_string(path).unwrap();
    let pinned: serde_json::Value = serde_json::from_str(&text).unwrap();
    assert_eq!(pinned["footerTag"], WIRE_TAG_FOOTER_ROWS);
    assert_eq!(pinned["graphTag"], WIRE_TAG_EXECUTION_GRAPH);
    let kinds = [
        TaskKind::Scan,
        TaskKind::Reducer,
        TaskKind::Join,
        TaskKind::Finaliser,
        TaskKind::ShardExport,
    ];
    assert_eq!(pinned["taskKinds"].as_array().unwrap().len(), kinds.len());
    for kind in kinds {
        let name = &pinned["taskKinds"][kind.wire_byte() as usize];
        assert_eq!(name, task_kind_name(kind));
    }
    let transports = [
        EdgeTransport::InProcess,
        EdgeTransport::DoRpcWcs,
        EdgeTransport::Colocated,
        EdgeTransport::Thread,
    ];
    assert_eq!(
        pinned["edgeTransports"].as_array().unwrap().len(),
        transports.len()
    );
    for transport in transports {
        let name = &pinned["edgeTransports"][transport.wire_byte() as usize];
        assert_eq!(name, transport_name(transport));
    }
}

#[test]
fn every_clickbench_count_by_a_limit_ranks_with_its_keys() {
    // A spilled rank holds its kept groups' records: about 130 KiB for a LIMIT 10 by a string,
    // 252 KB for Q38's (URL, OFFSET 1000), 681 KB for Q41's (two integers, OFFSET 10000).
    let Some(reducers) = clickbench_reducers() else {
        return;
    };
    let mut ranked: Vec<&str> = reducers
        .iter()
        .filter(|(_, reducer)| {
            hash_reducer(reducer.clone()).is_ok_and(|r| matches!(r.cut, Cut::Rank(_)))
        })
        .map(|(label, _)| label.as_str())
        .collect();
    ranked.sort_unstable();
    let mut expected = vec![
        "Q12", "Q13", "Q14", "Q15", "Q16", "Q18", "Q21", "Q30", "Q31", "Q32", "Q33", "Q34", "Q35",
        "Q36", "Q37", "Q38", "Q39", "Q40", "Q41", "D5",
    ];
    expected.sort_unstable();
    assert_eq!(ranked, expected);
}

/// A column is null-free when every object's footer counts no NULL in it: a chunk without the
/// count, or counting one, in any object leaves it as its schema says.
#[test]
fn a_column_is_null_free_when_every_footer_counts_no_null() {
    let footer = flat_footer();
    let one = catalog_from_footers(&[("a", &footer)]);
    let free = one
        .iter()
        .position(|column| column.null_free)
        .expect("a column the fixture counts no NULL in");
    let frees = |catalog: &[wcol_data::catalog::CatalogColumn]| {
        catalog.iter().filter(|c| c.null_free).count()
    };
    for count in [None, Some(1)] {
        let mut other = footer.clone();
        for chunk in other.chunks.iter_mut().filter(|c| c.leaf as usize == free) {
            chunk.null_count = count;
        }
        let both = catalog_from_footers(&[("a", &footer), ("b", &other)]);
        assert!(!both[free].null_free, "a chunk counting {count:?}");
        assert_eq!(frees(&both), frees(&one) - 1, "a chunk counting {count:?}");
    }
}

#[test]
fn a_work_group_packs_its_set_above_its_source() {
    assert_eq!(WorkGroup::of(3).packed(), 3);
    let group = WorkGroup { set: 2, source: 7 };
    assert_eq!(group.packed(), (2 << 16) | 7);
}

/// The wire keeps `u32::MAX` for the coordinator's slot and for a whole stream, and a slot
/// orders as its wire number does.
#[test]
fn the_coordinators_slot_and_a_whole_stream_keep_their_wire_numbers() {
    assert_eq!(SlotId::Coordinator.wire(), u32::MAX);
    assert_eq!(SlotId::Node(3).wire(), 3);
    assert!(SlotId::Node(u32::MAX - 1) < SlotId::Coordinator);
    assert_eq!(EdgeStream::Whole.wire(), u32::MAX);
    assert_eq!(EdgeStream::Partition(2).wire(), 2);
}
