//! Execution graphs per plan shape: aggregate, hash, row, Parquet parts and range sort.

use super::*;
use crate::plan::physical_plan::{HashKeys, Merge, Sink};
use crate::plan::query_dispatch::computed_catalog_column;
use crate::plan::refusal::Refusal;
use core::ops::Range;
use wcol_aggregate::{CountBound, Cut};
use wcol_exec::program::compute::{ColumnExpr, Computed, Type};
use wcol_exec::program::types::{AggExpr, AggKind, GroupValue, SortKey, SortTarget};
use wcol_exec::tasks::scan::program::{scan_computations, ScanOutput};

/// `programs` as tasks `0..` in order, each on its node's slot, or all on the coordinator's
/// when `colocated`.
fn scan_tasks(programs: Vec<NodeProgram>, colocated: bool) -> Vec<ExecutionTask> {
    programs
        .into_iter()
        .enumerate()
        .map(|(index, node)| ExecutionTask {
            id: index as u32,
            slot: if colocated {
                COORDINATOR_SLOT
            } else {
                worker_slot(node.node)
            },
            program: TaskProgram::Scan(node.program),
            request_count: node.request_count,
            fetched_bytes: node.fetched_bytes,
            work: node.work,
        })
        .collect()
}

/// Edges from every task of `producers` to `root` on `root_slot`, whole streams: in process
/// when one scan shares the coordinator, else as the slots say.
fn edges_to_root(
    producers: &[ExecutionTask],
    root: u32,
    root_slot: SlotId,
    config: &PhysicalPlannerConfig,
) -> Vec<ExecutionEdge> {
    let colocated = producers.len() == 1;
    producers
        .iter()
        .map(|task| ExecutionEdge {
            from: task.id,
            to: root,
            transport: if colocated {
                EdgeTransport::Colocated
            } else {
                edge_transport(task.slot, root_slot, config)
            },
            partition: WHOLE_STREAM,
        })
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
fn sink_output(sink: Sink) -> RootOutputKind {
    match sink {
        Sink::Rows => RootOutputKind::Rows,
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
) -> WcolResult<ExecutionPlan> {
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
    let mut tasks = scan_tasks(programs, producer_count == 1);
    // Scans flush when their tables fill, so even one scan can send a group twice. Its table is
    // sized as a reducer's, spilling to the session a lone reducer's would use.
    let input = FinaliseInput::Merge {
        spill_target: SpillTarget::Bytes(config.hash_aggregate.target_group_bytes),
        partition: 0,
        having: aggregate.bound(),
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
    let reduce_id = tasks.len() as u32;
    let edges = edges_to_root(&tasks, reduce_id, reduce_slot, config);
    tasks.push(ExecutionTask {
        id: reduce_id,
        slot: reduce_slot,
        program: TaskProgram::Finaliser(program),
        request_count: 0,
        fetched_bytes: 0,
        work: None,
    });
    Ok(execution_graph(
        tasks,
        edges,
        reduce_id,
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

/// The reducer's rank holds `skip + fetch` groups' counts
/// ([`wcol_aggregate::Reducer::rank_bytes`]); past this the planner gives the reducer no rank,
/// and the finalizer cuts the same rows from more groups (`limit-and-rank.md`, decision 3).
const RANK_BYTES: usize = 1 << 20;

/// Whether the rank of `config`, a reducer's, holds at most [`RANK_BYTES`].
pub(super) fn rank_fits(config: &wcol_aggregate::Config) -> bool {
    wcol_aggregate::Reducer::rank_bytes(config).is_ok_and(|bytes| bytes <= RANK_BYTES)
}

/// A hash graph's reducer settings: the reducer's, refused where it cannot run them. Decided
/// once per plan, so every reducer of a job runs the same.
pub(super) fn hash_reducer(reducer: HashReducerProgram) -> Result<HashReducerProgram, Refusal> {
    // Its frames' cap is its host's output slot, known when the task opens.
    let frame_bytes = wcol_aggregate::stream::MAX_FRAME;
    let config = |reducer: &HashReducerProgram| {
        wcol_exec::tasks::reduce::config(reducer, 1, frame_bytes).map_err(Refusal::Reducer)
    };
    if config(&reducer).is_ok_and(|config| rank_fits(&config)) {
        return Ok(reducer);
    }
    let unranked = HashReducerProgram {
        cut: Cut::None,
        ties: Vec::new(),
        ..reducer
    };
    config(&unranked)?;
    Ok(unranked)
}

/// The program of the reducer of `partition`.
pub(super) fn hash_reducer_program(reducer: &HashReducerProgram, partition: u32) -> TaskProgram {
    TaskProgram::Reducer(HashReducerProgram {
        spill: reducer.spill.map(|(target, _)| (target, partition)),
        ..reducer.clone()
    })
}

/// Adds a task of `reducer` for each of `partitions`, the reducers' numbers in the graph, each on
/// a slot of its own: `slot` is that of number 0.
fn add_reducers(
    tasks: &mut Vec<ExecutionTask>,
    reducer: &HashReducerProgram,
    partitions: Range<u32>,
    slot: u32,
) {
    for partition in partitions {
        tasks.push(ExecutionTask {
            id: tasks.len() as u32,
            slot: SlotId(slot + partition),
            program: hash_reducer_program(reducer, partition),
            request_count: 0,
            fetched_bytes: 0,
            work: None,
        });
    }
}

/// Which of its groups a reducer sends on.
struct Kept {
    cut: Cut,
    ties: Vec<u32>,
    having: Option<CountBound>,
}

impl Kept {
    const ALL: Self = Self {
        cut: Cut::None,
        ties: Vec::new(),
        having: None,
    };

    /// Those of one family's reducer that the finaliser of `merge` may need, `whole` when it
    /// holds whole groups. It then applies HAVING, and cuts them to the LIMIT's `skip + fetch`:
    /// the top by count, the least by key when group keys alone order them, or any when nothing
    /// orders them. No reducer may rank what HAVING has yet to drop.
    fn of(keys: HashKeys, merge: &Merge, whole: bool) -> Self {
        let having = merge.aggregate.bound();
        let (cut, ties) = match rank_count_aggregate(keys, merge) {
            Some((aggregate, ties)) if whole || having.is_none() => {
                (Cut::Rank(aggregate as usize), ties)
            }
            None if whole && unordered_limit(merge) => (Cut::Any, Vec::new()),
            None if whole => {
                key_order(merge).map_or((Cut::None, Vec::new()), |ties| (Cut::Least, ties))
            }
            _ => (Cut::None, Vec::new()),
        };
        Self {
            cut,
            ties,
            having: having.filter(|_| whole),
        }
    }
}

/// Gives `programs`' group partials, their first combine's, the schema of the folded output of
/// `aggregates`' reducers, for a reducer to read beside that output: in the place of each
/// COUNT(DISTINCT), whose values go to other reducers, the COUNT of a column that is always NULL.
fn pad_partials(programs: &mut [NodeProgram], aggregates: &[AggExpr]) -> WcolResult<()> {
    for NodeProgram { program, .. } in programs {
        let null = Computed {
            id: program.catalog.len() as u32,
            expr: ColumnExpr::Case {
                branches: Vec::new(),
                otherwise: None,
                of: Type::Int,
            },
        };
        let ScanOutput::Combine(combines) = &mut program.output else {
            return Err("a hash graph's scans combine".into());
        };
        let padded = |agg: &AggExpr| match agg.kind {
            AggKind::CountDistinct => AggExpr {
                kind: AggKind::Count,
                column: Some(null.id),
                ..*agg
            },
            _ => *agg,
        };
        combines[0].aggregates = aggregates.iter().map(padded).collect();
        let entry = computed_catalog_column(&null, &program.catalog)?;
        program.catalog.push(entry);
        program.computed.push(null);
    }
    Ok(())
}

/// Scan tasks emit their partials partitioned by `keys` over `partitions`: the group keys, or a
/// COUNT(DISTINCT)'s group and value (`hash_exchange_for`). One reducer task owns each
/// partition of a family. The finalizer merges reducer partials, then runs `steps`; it does not
/// see the scan rows.
///
/// Several families that partition by the group keys each hold a part of the same groups on one
/// partition. The ordinary aggregates' reducers join them there, where the host runs a reducer
/// that reads reducers and it has a port for each: they read the scans' partials
/// ([`pad_partials`]), or none where every aggregate is a distinct count, and the other
/// families' output. The finaliser, one task, would else join every group.
pub(crate) fn build_hash_graph(
    mut programs: Vec<NodeProgram>,
    keys: HashKeys,
    partitions: u32,
    merge: &Merge,
    config: &PhysicalPlannerConfig,
    steps: Vec<CoordinatorStep>,
) -> WcolResult<ExecutionPlan> {
    let Some(first) = programs.first() else {
        return Err("hash graph has no scans or reducers".into());
    };
    if partitions == 0 {
        return Err("hash graph has no scans or reducers".into());
    }
    let scan_count = programs.len() as u32;
    let catalog = first.program.catalog.clone();
    let aggregate = &merge.aggregate;
    // The computations each scan combines, one output port per partition each.
    let families = scan_computations(&aggregate.group_by, &aggregate.aggregates);
    let family_count = families.len() as u32;
    let scan_ports = partitions.saturating_mul(family_count);
    check_stream_pool_layout(0, scan_ports, "hash scan")?;
    check_stream_pool_layout(scan_count, 1, "hash reducer")?;
    check_stream_pool_layout(scan_ports, 1, "hash finalizer")?;
    let (skip, fetch) = merge
        .limit
        .map_or((0, None), |limit| (limit.skip, limit.fetch));
    let by_group = keys == HashKeys::Groups;
    let distinct = |agg: &AggExpr| agg.kind == AggKind::CountDistinct;
    let ordinary = !families[0].1.iter().any(distinct);
    let joins = match ordinary {
        true => scan_count + family_count - 1,
        false => family_count,
    };
    let joined = by_group
        && family_count > 1
        && config.cross_slot == CrossSlot::Thread
        && joins as usize <= MAX_STREAM_INPUT_PORTS;
    if joined && ordinary {
        pad_partials(&mut programs, &aggregate.aggregates)?;
    }
    // Whether the reducers the finaliser reads hold whole groups; if not, its merge makes them.
    let whole = by_group && (family_count == 1 || joined);
    // Reducers are numbered a family's partitions after another's, the joining ones first, which
    // are then all the finaliser reads. A scan's first port goes to the first that reads scans.
    let first_fed = match joined && !ordinary {
        true => partitions,
        false => 0,
    };
    let reducer_count = first_fed + scan_ports;
    let outputs = match joined {
        true => partitions,
        false => reducer_count,
    };
    let target = crate::plan::physical_plan::reducer_target(&config.hash_aggregate);
    let spill = config.hash_aggregate.group_spill_enabled;
    let reducer = |producer_count, aggregates: &[AggExpr], kept: Kept, emit_aggregates| {
        hash_reducer(HashReducerProgram {
            producer_count,
            catalog: catalog.clone(),
            group_by: aggregate.group_by.clone(),
            aggregates: aggregates.to_vec(),
            skip,
            fetch,
            cut: kept.cut,
            ties: kept.ties,
            having: kept.having,
            spill: spill.then_some((target, 0)),
            emit_aggregates,
        })
    };
    // The aggregates of the reducers' output, whose COUNT(DISTINCT)s are folded.
    let folded = Merge {
        aggregate: aggregate.folded(),
        ..merge.clone()
    };
    // The slot of the first reducer.
    let slot = programs.iter().map(|node| node.node.0).max().unwrap_or(0) + 1;
    let mut tasks = scan_tasks(programs, false);
    if joined {
        let kept = Kept::of(keys, &folded, whole);
        let joining = reducer(joins, &folded.aggregate.aggregates, kept, None)?;
        add_reducers(&mut tasks, &joining, 0..partitions, slot);
    }
    for (family, (_, aggregates)) in families.iter().enumerate() {
        let first = first_fed + family as u32 * partitions;
        if joined && first == 0 {
            continue;
        }
        let program = match family_count {
            1 => reducer(scan_count, aggregates, Kept::of(keys, merge, whole), None)?,
            // Padded to every family's aggregates, its own folded.
            _ => {
                let union = aggregate.aggregates.clone();
                reducer(scan_count, aggregates, Kept::ALL, Some(union))?
            }
        };
        add_reducers(&mut tasks, &program, first..first + partitions, slot);
    }
    let root_output = sink_output(merge.sink);
    let mut edges =
        Vec::with_capacity(scan_count as usize * scan_ports as usize + reducer_count as usize);
    for scan in &tasks[..scan_count as usize] {
        for port in 0..scan_ports {
            let to = first_fed + port;
            edges.push(ExecutionEdge {
                from: scan.id,
                to: scan_count + to,
                transport: edge_transport(scan.slot, SlotId(slot + to), config),
                partition: port,
            });
        }
    }
    for from in outputs..reducer_count {
        let to = from % partitions;
        edges.push(ExecutionEdge {
            from: scan_count + from,
            to: scan_count + to,
            transport: edge_transport(SlotId(slot + from), SlotId(slot + to), config),
            partition: WHOLE_STREAM,
        });
    }
    let v2_finaliser = |producer_count, input| {
        finaliser_program(
            producer_count,
            input,
            catalog.clone(),
            aggregate.group_by.clone(),
            folded.aggregate.aggregates.clone(),
            aggregate.computed.clone(),
            steps.clone(),
        )
        .map(TaskProgram::Finaliser)
        .map_err(WcolError::from)
    };
    // A shard per partition, written from that partition alone on its reducer's slot, needs whole
    // groups there. An ungrouped COUNT(DISTINCT)'s one count is spread over every partition: the
    // one merging finaliser below adds them up.
    if merge.shards && whole {
        let export_base = tasks.len() as u32;
        for partition in 0..outputs {
            tasks.push(ExecutionTask {
                id: export_base + partition,
                slot: SlotId(slot + partition),
                program: v2_finaliser(1, FinaliseInput::Stream)?,
                request_count: 0,
                fetched_bytes: 0,
                work: None,
            });
            edges.push(ExecutionEdge {
                from: scan_count + partition,
                to: export_base + partition,
                transport: EdgeTransport::Colocated,
                partition: WHOLE_STREAM,
            });
        }
        return Ok(execution_graph(tasks, edges, export_base, root_output));
    }
    let reduce_id = tasks.len() as u32;
    let reduce_slot = COORDINATOR_SLOT;
    tasks.push(ExecutionTask {
        id: reduce_id,
        slot: reduce_slot,
        // Its table is sized as a reducer's, and its spill runs follow the reducers' sessions.
        program: v2_finaliser(
            outputs,
            FinaliseInput::Merge {
                spill_target: target,
                partition: reducer_count,
                having: aggregate.bound().filter(|_| !whole),
            },
        )?,
        request_count: 0,
        fetched_bytes: 0,
        work: None,
    });
    for reducer in 0..outputs {
        edges.push(ExecutionEdge {
            from: scan_count + reducer,
            to: reduce_id,
            transport: edge_transport(SlotId(slot + reducer), reduce_slot, config),
            partition: WHOLE_STREAM,
        });
    }
    Ok(execution_graph(tasks, edges, reduce_id, root_output))
}

/// `nodes`' scans streaming rows into `root`. With no scans the root runs alone (a late read
/// that picked no rows); it writes Parquet when its program does.
pub(crate) fn build_row_graph(
    nodes: Vec<NodeProgram>,
    root: FinaliseProgram,
    config: &PhysicalPlannerConfig,
) -> WcolResult<ExecutionPlan> {
    let producer_count = nodes.len() as u32;
    check_stream_pool_layout(0, 1, "row scan")?;
    check_stream_pool_layout(producer_count, 1, "row coordinator")?;
    let root_output = root_output(&root.steps);
    let coord_slot = root_slot(&nodes);
    let mut tasks = scan_tasks(nodes, producer_count == 1);
    let coord_id = tasks.len() as u32;
    let edges = edges_to_root(&tasks, coord_id, coord_slot, config);
    tasks.push(ExecutionTask {
        id: coord_id,
        slot: coord_slot,
        program: TaskProgram::Finaliser(root),
        request_count: 0,
        fetched_bytes: 0,
        work: None,
    });
    Ok(execution_graph(tasks, edges, coord_id, root_output))
}

/// Whether the query takes any `skip + fetch` of its groups: a LIMIT, and after the final
/// aggregate nothing that orders or keeps them. Not of a COUNT(DISTINCT), whose groups a reducer
/// folds from pairs only as it outputs them.
pub(super) fn unordered_limit(merge: &Merge) -> bool {
    let distinct = merge
        .aggregate
        .aggregates
        .iter()
        .any(|agg| agg.kind == AggKind::CountDistinct);
    let limit = merge.limit.is_some_and(|limit| limit.fetch.is_some());
    merge.sort.is_empty() && merge.aggregate.keep.is_none() && !distinct && limit
}

/// The group-by positions a LIMIT orders groups by when its ORDER BY names group keys alone,
/// each ascending with NULLs last ([`tie_parts`]): a reducer of whole groups keeps the least by
/// them. None with a COUNT(DISTINCT), whose pairs no cut takes, or a HAVING no reducer runs.
pub(super) fn key_order(merge: &Merge) -> Option<Vec<u32>> {
    let distinct = merge
        .aggregate
        .aggregates
        .iter()
        .any(|agg| agg.kind == AggKind::CountDistinct);
    let limit = merge.limit.is_some_and(|limit| limit.fetch.is_some());
    if merge.sort.is_empty() || merge.aggregate.keep.is_some() || distinct || !limit {
        return None;
    }
    tie_parts(&merge.sort, &merge.aggregate.group_by)
}

/// The count aggregate a final top-k orders by, and the group-by positions that order the
/// groups tied on it ([`tie_parts`]), of a hash exchange on `keys`.
///
/// Only a descending `Count` or `CountStar` first, with a limit, its ties ordered by group
/// keys, no `COUNT(DISTINCT)` hiding in the same aggregate, and no HAVING but a count's bound,
/// which a reducer runs before it ranks. Anything else still emits every group.
pub(super) fn rank_count_aggregate(keys: HashKeys, merge: &Merge) -> Option<(u32, Vec<u32>)> {
    if merge.aggregate.keep.is_some() {
        return None;
    }
    let group_by = merge.aggregate.group_by.as_slice();
    // A distinct count is final on a reducer only when the exchange kept each group whole.
    let groups_whole = keys == HashKeys::Groups;
    let (first, ties) = merge.sort.split_first()?;
    if merge.limit?.fetch.is_none() || !first.descending {
        return None;
    }
    let ties = tie_parts(ties, group_by)?;
    let SortTarget::Aggregate(index) = first.target else {
        return None;
    };
    let aggregates = &merge.aggregate.aggregates;
    let distinct = aggregates
        .iter()
        .any(|agg| agg.kind == AggKind::CountDistinct);
    let agg = aggregates.get(index as usize)?;
    let rankable = if distinct {
        groups_whole && agg.kind == AggKind::CountDistinct
    } else {
        matches!(agg.kind, AggKind::Count | AggKind::CountStar)
    };
    rankable.then_some((index, ties))
}

/// The group-by positions that order a ranked count's tied groups: `ties`, the keys after the
/// count, each a group-by column, ascending, NULLs last, until every group key is ordered. A
/// reducer orders its ties by its own key parts, so `None` when another key comes first: an
/// aggregate, a descending key, or a column that is no group key. A LIMIT's tiebreak over a
/// `SELECT` list that names its keys before its other aggregates has this form. Keys after
/// every group key decide nothing, the group keys naming a group; and groups a shorter
/// tiebreak leaves tied print alike.
fn tie_parts(ties: &[SortKey], group_by: &[u32]) -> Option<Vec<u32>> {
    let mut parts: Vec<u32> = Vec::new();
    for key in ties {
        if parts.len() == group_by.len() {
            break;
        }
        let SortTarget::Column(column) = key.target else {
            return None;
        };
        let part = group_by.iter().position(|&group| group == column)? as u32;
        if key.descending || key.nulls_first {
            return None;
        }
        if !parts.contains(&part) {
            parts.push(part);
        }
    }
    Some(parts)
}

pub(crate) fn build_parquet_parts(nodes: Vec<NodeProgram>) -> WcolResult<ExecutionPlan> {
    if nodes.is_empty() {
        return Err("parquet export has no parts".into());
    }
    let colocated = nodes.len() == 1;
    Ok(execution_graph(
        scan_tasks(nodes, colocated),
        Vec::new(),
        0,
        RootOutputKind::Parquet,
    ))
}

/// Scans send their rows by their partition keys' hash to `partitions` window tasks, each
/// running `window` over the rows of its partitions; one root runs `root` over every window
/// task's rows. The root shares the coordinator's slot, as an aggregate's finaliser does.
pub(crate) fn build_hash_window_graph(
    programs: Vec<NodeProgram>,
    config: &PhysicalPlannerConfig,
    window: Vec<CoordinatorStep>,
    root: Vec<CoordinatorStep>,
    partitions: u32,
) -> WcolResult<ExecutionPlan> {
    if programs.is_empty() || partitions < 2 {
        return Err("a window exchange needs scans and at least two window tasks".into());
    }
    let scan_count = programs.len() as u32;
    check_stream_pool_layout(0, partitions, "window scan")?;
    check_stream_pool_layout(scan_count, 1, "window task")?;
    check_stream_pool_layout(partitions, 1, "window root")?;
    let last_scan = programs.iter().map(|node| node.node.0).max().unwrap_or(0);
    let root_output = root_output(&root);
    let mut tasks = scan_tasks(programs, false);
    let window_base = scan_count;
    let window_slot = |partition: u32| SlotId(last_scan + 1 + partition);
    let mut edges = Vec::with_capacity((scan_count as usize + 1) * partitions as usize);
    for scan in &tasks {
        for partition in 0..partitions {
            edges.push(ExecutionEdge {
                from: scan.id,
                to: window_base + partition,
                transport: edge_transport(scan.slot, window_slot(partition), config),
                partition,
            });
        }
    }
    let root_id = window_base + partitions;
    for partition in 0..partitions {
        tasks.push(ExecutionTask {
            id: window_base + partition,
            slot: window_slot(partition),
            // One input port per scan: each scan's stream stays its own (AGENTS.md, 6).
            program: TaskProgram::Finaliser(row_root_program(scan_count, window.clone())),
            request_count: 0,
            fetched_bytes: 0,
            work: None,
        });
        edges.push(ExecutionEdge {
            from: window_base + partition,
            to: root_id,
            transport: edge_transport(window_slot(partition), COORDINATOR_SLOT, config),
            partition: WHOLE_STREAM,
        });
    }
    tasks.push(ExecutionTask {
        id: root_id,
        slot: COORDINATOR_SLOT,
        program: TaskProgram::Finaliser(row_root_program(partitions, root)),
        request_count: 0,
        fetched_bytes: 0,
        work: None,
    });
    Ok(execution_graph(tasks, edges, root_id, root_output))
}

/// Range-partitioned global sort export (scan → range tasks, each running `steps`).
pub(crate) fn build_range_sort_graph(
    programs: Vec<NodeProgram>,
    config: &PhysicalPlannerConfig,
    steps: Vec<CoordinatorStep>,
    partitions: u32,
) -> WcolResult<ExecutionPlan> {
    if programs.is_empty() || partitions < 2 {
        return Err("range sort graph requires scans and at least two partitions".into());
    }
    let scan_count = programs.len() as u32;
    check_stream_pool_layout(0, partitions, "range scan")?;
    check_stream_pool_layout(scan_count, 1, "range worker")?;
    let last_scan = programs.iter().map(|node| node.node.0).max().unwrap_or(0);
    let mut tasks = scan_tasks(programs, false);
    let worker_base = scan_count;
    let mut edges = Vec::with_capacity(scan_count as usize * partitions as usize);
    for scan in &tasks {
        for partition in 0..partitions {
            edges.push(ExecutionEdge {
                from: scan.id,
                to: worker_base + partition,
                transport: edge_transport(scan.slot, SlotId(last_scan + 1 + partition), config),
                partition,
            });
        }
    }
    for partition in 0..partitions {
        tasks.push(ExecutionTask {
            id: worker_base + partition,
            slot: SlotId(last_scan + 1 + partition),
            // One input port per scan: each scan's stream stays its own (AGENTS.md, 6).
            program: TaskProgram::Finaliser(row_root_program(scan_count, steps.clone())),
            request_count: 0,
            fetched_bytes: 0,
            work: None,
        });
    }
    Ok(execution_graph(
        tasks,
        edges,
        worker_base,
        RootOutputKind::Parquet,
    ))
}

/// Places `joined`, a graph over a join's tasks, still its scans, for Workers, whose coordinator
/// takes edges from nodes only as whole streams. One join of a scan of each side runs with them
/// all on the coordinator's slot, as a lone scan does, unless reducers follow it: true. Any
/// other's tasks run on nodes, and the task that takes their whole streams on the coordinator's
/// slot, as a hash graph's finaliser does.
fn join_slots(joined: &mut [ExecutionTask], edges: &[ExecutionEdge], side_scans: u32) -> bool {
    let join = |task: &ExecutionTask| matches!(task.program, TaskProgram::Scan(_));
    let joins: Vec<u32> = (joined.iter().filter(|task| join(task)))
        .map(|task| task.id)
        .collect();
    let whole = edges.iter().all(|edge| edge.partition == WHOLE_STREAM);
    if joins.len() == 1 && side_scans == 2 && whole {
        (joined.iter_mut()).for_each(|task| task.slot = COORDINATOR_SLOT);
        return true;
    }
    for task in joined {
        let gathers = |edge: &ExecutionEdge| {
            edge.to == task.id && edge.partition == WHOLE_STREAM && joins.contains(&edge.from)
        };
        if edges.iter().any(gathers) {
            task.slot = COORDINATOR_SLOT;
        } else if task.slot == COORDINATOR_SLOT && joins == [task.id] {
            task.slot = SlotId(0);
        }
    }
    false
}

/// `exec`, the graph that runs what a join's tasks feed, built over them as producers in
/// scans' places, its producers made join tasks by `join`, after each side's `scans`, the
/// build side's first: each sends its rows to every join task, one port a task, by its key's
/// hash. A join task's input ports are the build side's scans', then the probe side's. Workers
/// place its tasks their own way ([`join_slots`]).
pub(crate) fn build_join_graph(
    exec: ExecutionPlan,
    scans: [Vec<NodeProgram>; 2],
    join: impl Fn(ScanProgram) -> JoinProgram,
    config: &PhysicalPlannerConfig,
) -> WcolResult<ExecutionPlan> {
    let ExecutionPlan::Graph {
        tasks: mut joined,
        edges: after,
        root_task_id,
        root_output,
        ..
    } = exec
    else {
        return Err("a join's tasks run in a graph".into());
    };
    let scan_count = (scans.iter().map(Vec::len).sum::<usize>()) as u32;
    let on_workers = config.cross_slot != CrossSlot::Thread;
    let colocated = on_workers && join_slots(&mut joined, &after, scan_count);
    let producers: Vec<&ExecutionTask> = (joined.iter())
        .filter(|task| matches!(task.program, TaskProgram::Scan(_)))
        .collect();
    check_stream_pool_layout(0, producers.len() as u32, "join side scan")?;
    check_stream_pool_layout(scan_count, 1, "join task")?;
    // Each scan on a slot of its own, after the graph's, or beside the lone join they feed.
    let used = (joined.iter().map(|task| task.slot))
        .filter(|&slot| slot != COORDINATOR_SLOT)
        .map(|slot| slot.0 + 1)
        .max()
        .unwrap_or(0);
    let mut tasks = scan_tasks(scans.into_iter().flatten().collect(), colocated);
    for (task, slot) in tasks.iter_mut().zip(used..).filter(|_| !colocated) {
        task.slot = SlotId(slot);
    }
    let mut edges = Vec::with_capacity(tasks.len() * producers.len() + after.len());
    for scan in &tasks {
        for (partition, task) in (0..).zip(&producers) {
            edges.push(ExecutionEdge {
                from: scan.id,
                to: scan_count + task.id,
                transport: edge_transport(scan.slot, task.slot, config),
                partition,
            });
        }
    }
    let slots: Vec<SlotId> = joined.iter().map(|task| task.slot).collect();
    edges.extend(after.into_iter().map(|edge| {
        let (from, to) = (slots[edge.from as usize], slots[edge.to as usize]);
        ExecutionEdge {
            from: scan_count + edge.from,
            to: scan_count + edge.to,
            transport: match on_workers {
                true => edge_transport(from, to, config),
                false => edge.transport,
            },
            ..edge
        }
    }));
    for task in joined {
        let program = match task.program {
            TaskProgram::Scan(program) => {
                let program = join(program);
                // Refused here, not once its task opens.
                program.keys()?;
                TaskProgram::Join(program)
            }
            program => program,
        };
        tasks.push(ExecutionTask {
            id: scan_count + task.id,
            program,
            ..task
        });
    }
    Ok(execution_graph(
        tasks,
        edges,
        scan_count + root_task_id,
        root_output,
    ))
}
