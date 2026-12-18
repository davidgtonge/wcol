//! Execution graphs per plan shape: aggregate, hash, row, Parquet parts and range sort.

use super::*;
use crate::plan::refusal::Refusal;
use wcol_aggregate::{CountBound, Cut};
use wcol_exec::program::types::{AddMultiple, AggExpr, AggKind, SortKey, SortTarget};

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

fn root_output(steps: &[CoordinatorStep]) -> RootOutputKind {
    if exports_parquet(steps) {
        RootOutputKind::Parquet
    } else {
        RootOutputKind::Rows
    }
}

/// Node partials stream into one finalizer task, which merges them and runs `steps`, the
/// plan's sort and limit over the result rows; with a Parquet step it writes the file instead.
pub(crate) fn build_aggregate_graph(
    programs: Vec<NodeProgram>,
    plan: &WcolPhysicalPlan,
    config: &PhysicalPlannerConfig,
    steps: Vec<CoordinatorStep>,
) -> Result<ExecutionPlan, String> {
    let Some(first) = programs.first() else {
        return Err("aggregate graph has no worker programs".into());
    };
    let producer_count = programs.len() as u32;
    check_stream_pool_layout(0, 1, "gather scan")?;
    check_stream_pool_layout(producer_count, 1, "gather finalizer")?;
    let root_output = root_output(&steps);
    // A gather's scans send their partials straight to the finaliser.
    let (group_by, aggregates) = final_aggregate(plan)?;
    let catalog = first.program.catalog.clone();
    let reduce_slot = root_slot(&programs);
    let mut tasks = scan_tasks(programs, producer_count == 1);
    // Scans flush when their tables fill, so even one scan can send a group twice. Its table is
    // sized as a reducer's, spilling to the session a lone reducer's would use.
    let input = FinaliseInput::Merge {
        spill_target: SpillTarget::Bytes(config.hash_aggregate.target_group_bytes),
        partition: 0,
        having: final_having(plan),
    };
    let computed = plan.final_computed().to_vec();
    let program = finaliser_program(
        producer_count,
        input,
        catalog,
        group_by,
        aggregates,
        computed,
        steps,
    )
    .map_err(|refusal| refusal.to_string())?;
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
    Ok(execution_graph(tasks, edges, reduce_id, root_output))
}

pub(crate) fn plan_hash(plan: &WcolPhysicalPlan) -> Option<(Vec<u32>, u32)> {
    plan.operators.iter().find_map(|op| match &op.kind {
        OpKind::HashExchange {
            keys, partitions, ..
        } => Some((keys.clone(), *partitions)),
        _ => None,
    })
}

/// Computations the scans actually combine. The graph follows the scan program: each
/// `Combine` of its scans, or the aggregate's one.
fn scan_families(
    programs: &[NodeProgram],
    aggregate: &(Vec<u32>, Vec<AggExpr>),
) -> Vec<(Vec<u32>, Vec<AggExpr>)> {
    let combines = programs
        .first()
        .map_or(&[][..], |scan| scan.program.output.combines());
    if combines.is_empty() {
        return vec![aggregate.clone()];
    }
    combines
        .iter()
        .map(|c| (c.group_by.clone(), c.aggregates.clone()))
        .collect()
}

/// The plan's final aggregate: its group by and aggregates.
fn final_aggregate(plan: &WcolPhysicalPlan) -> Result<(Vec<u32>, Vec<AggExpr>), String> {
    plan.operators
        .iter()
        .find_map(|op| match &op.kind {
            OpKind::FinalAggregate {
                group_by,
                aggregates,
                ..
            } => Some((group_by.clone(), aggregates.clone())),
            _ => None,
        })
        .ok_or_else(|| "aggregate graph has no final aggregate".into())
}

/// The groups the plan's final aggregate keeps.
fn final_having(plan: &WcolPhysicalPlan) -> Option<CountBound> {
    plan.operators.iter().find_map(|op| match op.kind {
        OpKind::FinalAggregate { having, .. } => having,
        _ => None,
    })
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
    computed: Vec<AddMultiple>,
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

/// The reducer's rank holds `skip + fetch` groups' counts and records
/// ([`wcol_aggregate::Reducer::rank_bytes`]); past this the planner gives the reducer no rank,
/// and the finalizer cuts the same rows from more groups (`limit-and-rank.md`, decision 3).
const RANK_BYTES: usize = 1 << 20;

/// Whether the rank of `config`, a reducer's, holds at most [`RANK_BYTES`].
pub(super) fn rank_fits(config: &wcol_aggregate::Config) -> bool {
    wcol_aggregate::Reducer::rank_bytes(config).is_ok_and(|bytes| bytes <= RANK_BYTES)
}

/// Every scan sends its partial aggregate's states, not rows: the reducer reads only partials.
fn scans_send_partials(plan: &WcolPhysicalPlan, programs: &[NodeProgram]) -> bool {
    programs.iter().all(|scan| {
        plan.operators.iter().any(|op| {
            op.node == Some(scan.node) && matches!(op.kind, OpKind::PartialAggregate { .. })
        })
    })
}

/// A hash graph's reducer settings: the reducer's, refused where it cannot run them. Decided
/// once per plan, so every reducer of a job runs the same.
pub(super) fn hash_reducer(
    reducer: HashReducerProgram,
    scans_send_partials: bool,
) -> Result<HashReducerProgram, Refusal> {
    if !scans_send_partials {
        return Err(Refusal::ScansSendRows);
    }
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

/// Scan tasks emit hash-partitioned rows. One reducer task owns each partition.
/// The finalizer merges reducer partials, then runs `steps`; it does not see the scan rows.
pub(crate) fn build_hash_graph(
    programs: Vec<NodeProgram>,
    plan: &WcolPhysicalPlan,
    config: &PhysicalPlannerConfig,
    steps: Vec<CoordinatorStep>,
) -> Result<ExecutionPlan, String> {
    let (keys, partitions) = plan_hash(plan).ok_or("hash graph without a hash exchange")?;
    let Some(first) = programs.first() else {
        return Err("hash graph has no scans or reducers".into());
    };
    if partitions == 0 {
        return Err("hash graph has no scans or reducers".into());
    }
    let scan_count = programs.len() as u32;
    let catalog = first.program.catalog.clone();
    let aggregate = final_aggregate(plan)?;
    // A COUNT(DISTINCT) partitions on (group, value), or on the group alone when there are
    // enough groups or the result goes out as shards (`hash_exchange_for`). The scans route its
    // pairs by the same keys.
    if keys != aggregate.0
        && keys != crate::plan::physical_plan::exchange_keys(&aggregate.0, &aggregate.1)
    {
        return Err("hash exchange keys are not the group by and distinct columns".into());
    }
    let families = scan_families(&programs, &aggregate);
    let family_count = families.len() as u32;
    let scan_ports = partitions.saturating_mul(family_count);
    check_stream_pool_layout(0, scan_ports, "hash scan")?;
    check_stream_pool_layout(scan_count, 1, "hash reducer")?;
    check_stream_pool_layout(scan_ports, 1, "hash finalizer")?;
    let mut skip = 0u64;
    let mut fetch = None;
    for op in plan.operators.iter().filter(|op| op.node.is_none()) {
        if let OpKind::Limit {
            skip: n,
            fetch: limit,
        } = &op.kind
        {
            skip = *n;
            fetch = *limit;
        }
    }
    // A reducer holds whole groups when one family's scans partition by the group keys, and
    // applies HAVING; otherwise the finaliser's merge does, and no reducer may rank what HAVING
    // has yet to drop. Complementary families each count part of a group: no reducer holds a
    // whole count. A reducer of whole groups cuts them to the LIMIT's `skip + fetch`: the top
    // by count, or any when nothing orders them. The finaliser applies the LIMIT to the rest.
    let having = final_having(plan);
    let whole = family_count == 1 && keys == aggregate.0;
    let (cut, ties) = match rank_count_aggregate(plan) {
        Some((aggregate, ties)) if family_count == 1 && (whole || having.is_none()) => {
            (Cut::Rank(aggregate as usize), ties)
        }
        None if whole && unordered_limit(plan) => (Cut::Any, Vec::new()),
        _ => (Cut::None, Vec::new()),
    };
    let target = crate::plan::physical_plan::reducer_target(&config.hash_aggregate);
    let spill = config.hash_aggregate.group_spill_enabled;
    let emit_aggregates =
        (family_count > 1).then(|| wcol_exec::tasks::reduce::folded(&aggregate.1));
    let send_partials = scans_send_partials(plan, &programs);
    let last_scan = programs.iter().map(|node| node.node.0).max().unwrap_or(0);
    let mut tasks = scan_tasks(programs, false);
    let reducer_base = scan_count;
    let mut reducer_catalog = catalog.clone();
    let mut reducer_group_by = aggregate.0.clone();
    for (family, (group_by, aggregates)) in families.iter().enumerate() {
        let reducer = hash_reducer(
            HashReducerProgram {
                producer_count: scan_count,
                catalog: catalog.clone(),
                group_by: group_by.clone(),
                aggregates: aggregates.clone(),
                skip,
                fetch,
                cut,
                ties: ties.clone(),
                having: having.filter(|_| whole),
                spill: spill.then_some((target, 0)),
                emit_aggregates: emit_aggregates.clone(),
            },
            send_partials,
        )
        .map_err(|refusal| refusal.to_string())?;
        reducer_catalog = reducer.catalog.clone();
        reducer_group_by = reducer.group_by.clone();
        for partition in 0..partitions {
            let global = family as u32 * partitions + partition;
            tasks.push(ExecutionTask {
                id: reducer_base + global,
                slot: SlotId(last_scan + 1 + global),
                program: hash_reducer_program(&reducer, global),
                request_count: 0,
                fetched_bytes: 0,
                work: None,
            });
        }
    }
    let root_output = root_output(&steps);
    let mut edges =
        Vec::with_capacity(scan_count as usize * scan_ports as usize + scan_ports as usize);
    for scan in &tasks[..scan_count as usize] {
        for global in 0..scan_ports {
            edges.push(ExecutionEdge {
                from: scan.id,
                to: reducer_base + global,
                transport: edge_transport(scan.slot, SlotId(last_scan + 1 + global), config),
                partition: global,
            });
        }
    }
    // The finalisers read the reducers' output, whose COUNT(DISTINCT)s are folded.
    // Complementary producers pad to this union schema; the scanner does not know why.
    let emit_folded = wcol_exec::tasks::reduce::folded(&aggregate.1);
    let computed = plan.final_computed().to_vec();
    let v2_finaliser = |producer_count, input| {
        finaliser_program(
            producer_count,
            input,
            reducer_catalog.clone(),
            reducer_group_by.clone(),
            emit_folded.clone(),
            computed.clone(),
            steps.clone(),
        )
        .map(TaskProgram::Finaliser)
        .map_err(|refusal| refusal.to_string())
    };
    // A shard per partition, written from that partition alone, needs whole groups there. An
    // ungrouped COUNT(DISTINCT)'s one count is spread over every partition: its counts are
    // added by the one merging finaliser below. So is a HAVING the reducers cannot apply, as
    // only that finaliser sees each group whole.
    let shards = keys == aggregate.0 && (whole || having.is_none());
    if hash_parquet_shard_export(&steps, root_output) && shards {
        let export_base = tasks.len() as u32;
        for partition in 0..partitions {
            let program = v2_finaliser(family_count, FinaliseInput::Stream)?;
            let export_slot = if family_count == 1 {
                SlotId(last_scan + 1 + partition)
            } else {
                SlotId(last_scan + 1 + scan_ports + partition)
            };
            tasks.push(ExecutionTask {
                id: export_base + partition,
                slot: export_slot,
                program,
                request_count: 0,
                fetched_bytes: 0,
                work: None,
            });
            for family in 0..family_count {
                let global = family * partitions + partition;
                let from_slot = SlotId(last_scan + 1 + global);
                edges.push(ExecutionEdge {
                    from: reducer_base + global,
                    to: export_base + partition,
                    transport: if from_slot == export_slot {
                        EdgeTransport::Colocated
                    } else {
                        edge_transport(from_slot, export_slot, config)
                    },
                    partition: WHOLE_STREAM,
                });
            }
        }
        return Ok(execution_graph(tasks, edges, export_base, root_output));
    }
    let reduce_id = tasks.len() as u32;
    let reduce_slot = COORDINATOR_SLOT;
    tasks.push(ExecutionTask {
        id: reduce_id,
        slot: reduce_slot,
        // Its table is sized as a reducer's, and its spill runs follow the reducers' sessions,
        // `0..scan_ports`.
        program: v2_finaliser(
            scan_ports,
            FinaliseInput::Merge {
                spill_target: target,
                partition: scan_ports,
                having: having.filter(|_| !whole),
            },
        )?,
        request_count: 0,
        fetched_bytes: 0,
        work: None,
    });
    for global in 0..scan_ports {
        edges.push(ExecutionEdge {
            from: reducer_base + global,
            to: reduce_id,
            transport: edge_transport(SlotId(last_scan + 1 + global), reduce_slot, config),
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
) -> Result<ExecutionPlan, String> {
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
/// aggregate nothing that orders or drops them. Not of a COUNT(DISTINCT), whose groups a reducer
/// folds from pairs only as it outputs them.
pub(super) fn unordered_limit(plan: &WcolPhysicalPlan) -> bool {
    let mut fetch = None;
    for op in plan.operators.iter().filter(|op| op.node.is_none()) {
        match &op.kind {
            OpKind::Limit { fetch: n, .. } => fetch = *n,
            OpKind::FinalAggregate { aggregates, .. } => {
                if aggregates
                    .iter()
                    .any(|agg| agg.kind == AggKind::CountDistinct)
                {
                    return false;
                }
            }
            OpKind::HashExchange { .. } | OpKind::Project { .. } | OpKind::Sink { .. } => {}
            _ => return false,
        }
    }
    fetch.is_some()
}

/// The count aggregate a final top-k orders by, and the group-by positions that order the
/// groups tied on it ([`tie_parts`]).
///
/// Only a descending `Count` or `CountStar` first, with a limit, its ties ordered by group
/// keys, and no `COUNT(DISTINCT)` hiding in the same aggregate. Anything else still emits every
/// group.
pub(super) fn rank_count_aggregate(plan: &WcolPhysicalPlan) -> Option<(u32, Vec<u32>)> {
    let mut sort_keys = None;
    let mut fetch = None;
    let mut aggregates = None;
    let mut group_by: &[u32] = &[];
    for op in plan.operators.iter().filter(|op| op.node.is_none()) {
        match &op.kind {
            OpKind::Limit { fetch: n, .. } => fetch = Some(*n),
            OpKind::Sort { keys } => sort_keys = Some(keys.as_slice()),
            OpKind::FinalAggregate {
                aggregates: aggs,
                group_by: groups,
                ..
            } => {
                aggregates = Some(aggs.as_slice());
                group_by = groups.as_slice();
            }
            _ => {}
        }
    }
    // A distinct count is final on a reducer only when the exchange kept each group whole.
    let groups_whole = !group_by.is_empty()
        && plan.operators.iter().any(|op| {
            matches!(&op.kind, OpKind::HashExchange { keys, .. } if keys.as_slice() == group_by)
        });
    let (first, ties) = sort_keys?.split_first()?;
    if fetch.flatten().is_none() || !first.descending {
        return None;
    }
    let ties = tie_parts(ties, group_by)?;
    let SortTarget::Aggregate(index) = first.target else {
        return None;
    };
    let aggregates = aggregates?;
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

pub(crate) fn build_parquet_parts(nodes: Vec<NodeProgram>) -> Result<ExecutionPlan, String> {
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

/// Range-partitioned global sort export (scan → range tasks, each running `steps`).
pub(crate) fn build_range_sort_graph(
    programs: Vec<NodeProgram>,
    config: &PhysicalPlannerConfig,
    steps: Vec<CoordinatorStep>,
    partitions: u32,
) -> Result<ExecutionPlan, String> {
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
