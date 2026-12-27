//! Execution graphs per plan shape: aggregate, row, Parquet parts, window and range sort; a
//! hash aggregate's is [`hash_graph`]'s.

use super::*;
use crate::plan::physical_plan::{Merge, Sink};
use crate::plan::refusal::Refusal;
use wcol_exec::program::types::{AggExpr, GroupValue};

mod join;
pub(crate) use join::build_join_graph;

/// Where a graph's scans run.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum ScanSlots {
    /// Each on its node's slot.
    Nodes,
    /// All on the coordinator's slot.
    Coordinator,
}

impl ScanSlots {
    /// A lone scan shares the coordinator's slot.
    fn of(scans: u32) -> Self {
        match scans {
            1 => Self::Coordinator,
            _ => Self::Nodes,
        }
    }
}

/// `programs` as tasks `0..` in order, each on the slot `slots` gives it.
pub(super) fn scan_tasks(programs: Vec<NodeProgram>, slots: ScanSlots) -> Vec<ExecutionTask> {
    programs
        .into_iter()
        .enumerate()
        .map(|(index, node)| ExecutionTask {
            id: index as u32,
            slot: match slots {
                ScanSlots::Coordinator => SlotId::Coordinator,
                ScanSlots::Nodes => worker_slot(node.node),
            },
            program: TaskProgram::Scan(node.program),
            request_count: node.request_count,
            fetched_bytes: node.fetched_bytes,
            work: node.work,
        })
        .collect()
}

/// The edge from `from` to `to` carrying `stream`, over what their slots say.
pub(super) fn edge(
    from: &ExecutionTask,
    to: &ExecutionTask,
    stream: EdgeStream,
    config: &PhysicalPlannerConfig,
) -> ExecutionEdge {
    ExecutionEdge {
        from: from.id,
        to: to.id,
        transport: edge_transport(from.slot, to.slot, config),
        stream,
    }
}

/// Edges from every one of `scans` to every one of `consumers`, a partition each in order.
pub(super) fn partition_edges<'a>(
    scans: &[ExecutionTask],
    consumers: impl Iterator<Item = &'a ExecutionTask> + Clone,
    config: &PhysicalPlannerConfig,
) -> Vec<ExecutionEdge> {
    let to_each = |scan| {
        let consumers = (0..).zip(consumers.clone());
        consumers
            .map(move |(partition, to)| edge(scan, to, EdgeStream::Partition(partition), config))
    };
    scans.iter().flat_map(to_each).collect()
}

/// Edges from every task of `producers` to `root`, whole streams: in process when one scan
/// shares the coordinator, else as the slots say.
fn edges_to_root(
    producers: &[ExecutionTask],
    root: &ExecutionTask,
    config: &PhysicalPlannerConfig,
) -> Vec<ExecutionEdge> {
    let mut edges = whole_streams(producers, root, config);
    if let [only] = edges.as_mut_slice() {
        only.transport = EdgeTransport::Colocated;
    }
    edges
}

/// Edges from every task of `producers` to `root`, whole streams, as the slots say.
pub(super) fn whole_streams(
    producers: &[ExecutionTask],
    root: &ExecutionTask,
    config: &PhysicalPlannerConfig,
) -> Vec<ExecutionEdge> {
    (producers.iter())
        .map(|task| edge(task, root, EdgeStream::Whole, config))
        .collect()
}

/// What a root running `steps` sends on: Parquet when they write it.
fn root_output(steps: &[CoordinatorStep]) -> RootOutputKind {
    if exports_parquet(steps) {
        RootOutputKind::Parquet
    } else {
        RootOutputKind::Rows
    }
}

/// What a finaliser sends on to `sink`.
pub(super) fn sink_output(sink: Sink) -> RootOutputKind {
    match sink {
        Sink::Rows { .. } => RootOutputKind::Rows,
        Sink::Parquet { .. } => RootOutputKind::Parquet,
    }
}

/// Node partials stream into one finalizer task, which merges them and runs `steps`, the
/// plan's sort and limit over the result rows; with a Parquet step it writes the file instead.
pub(crate) fn build_aggregate_graph(
    programs: Vec<NodeProgram>,
    merge: &Merge,
    config: &PhysicalPlannerConfig,
    steps: Vec<CoordinatorStep>,
) -> WcolResult<ExecutionGraph> {
    let Some(first) = programs.first() else {
        return Err("aggregate graph has no worker programs".into());
    };
    let producer_count = programs.len() as u32;
    check_stream_pool_layout(0, 1, "gather scan")?;
    check_stream_pool_layout(producer_count, 1, "gather finalizer")?;
    // A gather's scans send their partials straight to the finaliser.
    let aggregate = &merge.aggregate;
    let catalog = first.program.catalog.clone();
    let reduce_slot = root_slot(&programs);
    let mut tasks = scan_tasks(programs, ScanSlots::of(producer_count));
    // Scans flush when their tables fill, so even one scan can send a group twice. Its table is
    // sized as a reducer's, spilling to the session a lone reducer's would use.
    let input = FinaliseInput::Merge {
        spill_target: SpillTarget::Bytes(config.hash_aggregate.target_group_bytes),
        partition: 0,
        having: aggregate.having.bound(),
    };
    let program = finaliser_program(
        producer_count,
        input,
        catalog,
        aggregate.group_by.clone(),
        aggregate.aggregates.clone(),
        aggregate.computed.clone(),
        steps,
    )?;
    let program = TaskProgram::Finaliser(program);
    let root = ExecutionTask::fed_by_edges(tasks.len() as u32, reduce_slot, program);
    let edges = edges_to_root(&tasks, &root, config);
    let root_id = root.id;
    tasks.push(root);
    Ok(ExecutionGraph::new(
        tasks,
        edges,
        root_id,
        sink_output(merge.sink),
    ))
}

/// The task at the root of `producer_count` streams of row frames, a row query's, a late
/// read's or a range's, running `steps` over them: the row finaliser.
pub fn row_root_program(producer_count: u32, steps: Vec<CoordinatorStep>) -> FinaliseProgram {
    FinaliseProgram {
        producer_count,
        input: FinaliseInput::Rows,
        catalog: Vec::new(),
        group_by: Vec::new(),
        aggregates: Vec::new(),
        computed: Vec::new(),
        steps,
    }
}

/// The finaliser reading `producer_count` streams of partials of `group_by` and
/// `aggregates`, with the values computed from their final values, then running `steps`;
/// refused when the reducer cannot derive their schema.
pub(super) fn finaliser_program(
    producer_count: u32,
    input: FinaliseInput,
    catalog: Vec<wcol_data::catalog::CatalogColumn>,
    group_by: Vec<u32>,
    aggregates: Vec<AggExpr>,
    computed: Vec<GroupValue>,
    steps: Vec<CoordinatorStep>,
) -> Result<FinaliseProgram, Refusal> {
    wcol_exec::tasks::reduce::schema(&group_by, &aggregates, &catalog)
        .map_err(Refusal::Finaliser)?;
    Ok(FinaliseProgram {
        producer_count,
        input,
        catalog,
        group_by,
        aggregates,
        computed,
        steps,
    })
}

/// `nodes`' scans streaming rows into `root`. With no scans the root runs alone (a late read
/// that picked no rows); it writes Parquet when its program does.
pub(crate) fn build_row_graph(
    nodes: Vec<NodeProgram>,
    root: FinaliseProgram,
    config: &PhysicalPlannerConfig,
) -> WcolResult<ExecutionGraph> {
    let producer_count = nodes.len() as u32;
    check_stream_pool_layout(0, 1, "row scan")?;
    check_stream_pool_layout(producer_count, 1, "row coordinator")?;
    let root_output = root_output(&root.steps);
    let coord_slot = root_slot(&nodes);
    let mut tasks = scan_tasks(nodes, ScanSlots::of(producer_count));
    let program = TaskProgram::Finaliser(root);
    let root = ExecutionTask::fed_by_edges(tasks.len() as u32, coord_slot, program);
    let edges = edges_to_root(&tasks, &root, config);
    let root_id = root.id;
    tasks.push(root);
    Ok(ExecutionGraph::new(tasks, edges, root_id, root_output))
}

pub(crate) fn build_parquet_parts(nodes: Vec<NodeProgram>) -> WcolResult<ExecutionGraph> {
    if nodes.is_empty() {
        return Err("parquet export has no parts".into());
    }
    let slots = ScanSlots::of(nodes.len() as u32);
    Ok(ExecutionGraph::new(
        scan_tasks(nodes, slots),
        Vec::new(),
        0,
        RootOutputKind::Parquet,
    ))
}

/// The tasks of `programs`' scans, each on its node, then `partitions` tasks on the nodes after
/// them, each running `steps` over its partition of every scan's rows; and the edges between.
/// `scan` and `worker` name the two kinds in a refusal.
fn partitioned_rows(
    programs: Vec<NodeProgram>,
    config: &PhysicalPlannerConfig,
    steps: Vec<CoordinatorStep>,
    partitions: u32,
    [scan, worker]: [&'static str; 2],
) -> WcolResult<(Vec<ExecutionTask>, Vec<ExecutionEdge>)> {
    let scan_count = programs.len() as u32;
    check_stream_pool_layout(0, partitions, scan)?;
    check_stream_pool_layout(scan_count, 1, worker)?;
    let first_node = node_after(&programs);
    let mut tasks = scan_tasks(programs, ScanSlots::Nodes);
    // One input port per scan: each scan's stream stays its own (AGENTS.md, 6).
    let program = TaskProgram::Finaliser(row_root_program(scan_count, steps));
    let workers: Vec<ExecutionTask> = (0..partitions)
        .map(|partition| {
            let slot = SlotId::Node(first_node + partition);
            ExecutionTask::fed_by_edges(scan_count + partition, slot, program.clone())
        })
        .collect();
    let edges = partition_edges(&tasks, workers.iter(), config);
    tasks.extend(workers);
    Ok((tasks, edges))
}

/// Scans send their rows by their partition keys' hash to `partitions` window tasks, each
/// running `window` over the rows of its partitions; `roots` roots each run `root` over the rows
/// of their share of the window tasks, both powers of two. The first shares the coordinator's slot,
/// as an aggregate's finaliser does.
pub(crate) fn build_hash_window_graph(
    programs: Vec<NodeProgram>,
    config: &PhysicalPlannerConfig,
    window: Vec<CoordinatorStep>,
    root: Vec<CoordinatorStep>,
    (partitions, roots): (u32, u32),
) -> WcolResult<ExecutionGraph> {
    if programs.is_empty() || partitions < 2 || roots == 0 || partitions % roots != 0 {
        return Err(
            "a window exchange needs scans, window tasks, and as many for each root".into(),
        );
    }
    let share = partitions / roots;
    let scan_count = programs.len() as u32;
    let after_windows = node_after(&programs) + partitions;
    let names = ["window scan", "window task"];
    let (mut tasks, mut edges) = partitioned_rows(programs, config, window, partitions, names)?;
    check_stream_pool_layout(share, 1, "window root")?;
    let root_output = root_output(&root);
    let windows = &tasks[scan_count as usize..];
    let first_root = scan_count + partitions;
    let mut writers = Vec::new();
    for (at, windows) in (0..).zip(windows.chunks(share as usize)) {
        let slot = match at {
            0 => SlotId::Coordinator,
            _ => SlotId::Node(after_windows + at - 1),
        };
        let program = TaskProgram::Finaliser(row_root_program(share, root.clone()));
        let root = ExecutionTask::fed_by_edges(first_root + at, slot, program);
        edges.extend(whole_streams(windows, &root, config));
        writers.push(root);
    }
    tasks.extend(writers);
    Ok(ExecutionGraph::new(tasks, edges, first_root, root_output))
}

/// Range-partitioned global sort export (scan → range tasks, each running `steps`).
pub(crate) fn build_range_sort_graph(
    programs: Vec<NodeProgram>,
    config: &PhysicalPlannerConfig,
    steps: Vec<CoordinatorStep>,
    partitions: u32,
) -> WcolResult<ExecutionGraph> {
    if programs.is_empty() || partitions < 2 {
        return Err("range sort graph requires scans and at least two partitions".into());
    }
    let root = programs.len() as u32;
    let names = ["range scan", "range worker"];
    let (tasks, edges) = partitioned_rows(programs, config, steps, partitions, names)?;
    Ok(ExecutionGraph::new(
        tasks,
        edges,
        root,
        RootOutputKind::Parquet,
    ))
}
