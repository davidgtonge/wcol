//! Execution graphs per plan shape: aggregate, hash, row, Parquet parts and range sort.

use super::*;
use crate::plan::host::V2Refusal;
use crate::program::types::{AggKind, SortTarget};
use crate::program::HashReducerProgram;
use wcol_engine_v2::finalise::FinaliseInput;

/// Node partials stream into one finalizer task, which merges them and runs the plan's sort
/// and limit over the result rows; with a Parquet step it writes the file instead of rows.
pub(super) fn build_aggregate_graph(
    programs: &[NodeProgram],
    plan: &WcolPhysicalPlan,
    config: &PhysicalPlannerConfig,
    finalize: Option<Vec<crate::program::CoordinatorStep>>,
) -> Result<ExecutionPlan, String> {
    if programs.is_empty() {
        return Err("aggregate graph has no worker programs".into());
    }
    let producer_count = programs.len() as u32;
    check_stream_pool_layout(0, 1, "gather scan")?;
    check_stream_pool_layout(producer_count, 1, "gather finalizer")?;
    let single = programs.len() == 1;
    let mut tasks = Vec::with_capacity(programs.len() + 1);
    for (index, node) in programs.iter().enumerate() {
        tasks.push(ExecutionTask {
            id: index as u32,
            slot: if single {
                COORDINATOR_SLOT
            } else {
                worker_slot(node.node)
            },
            program: node.program.clone(),
            request_count: node.request_count,
            fetched_bytes: node.fetched_bytes,
            work: node.work.clone(),
        });
    }
    let reduce_id = tasks.len() as u32;
    let exported = plan.operators.iter().any(|op| {
        op.node.is_none()
            && matches!(
                op.kind,
                crate::plan::physical_plan::OpKind::Sink {
                    kind: crate::plan::physical_plan::SinkKind::Parquet { .. }
                }
            )
    });
    let steps = match finalize {
        Some(steps) => steps,
        None if exported => {
            return Err("an aggregate export needs its finalizer export steps".into());
        }
        None => crate::plan::result::finalize_steps(plan)
            .ok_or("aggregate plan has no aggregate operator")??,
    };
    let root_output = if steps
        .iter()
        .any(|step| matches!(step, crate::program::CoordinatorStep::Parquet { .. }))
    {
        RootOutputKind::Parquet
    } else {
        RootOutputKind::Rows
    };
    // A gather's scans send their partials straight to the finaliser.
    let (group_by, aggregates) = final_aggregate(plan)?;
    let catalog = catalog_of(&programs[0].program)?;
    // Scans flush when their tables fill, so even one scan can send a group twice. Its table is
    // sized as a reducer's, spilling to the session a lone reducer's would use.
    let input = FinaliseInput::Merge {
        spill_target: config.hash_aggregate.target_group_bytes,
        partition: 0,
    };
    let program = v2_finaliser_program(producer_count, input, catalog, group_by, aggregates, steps)
        .map_err(|refusal| refusal.to_string())?;
    let reduce_slot = root_slot(programs);
    tasks.push(ExecutionTask {
        id: reduce_id,
        slot: reduce_slot,
        program,
        request_count: 0,
        fetched_bytes: 0,
        work: None,
    });
    let mut edges = Vec::with_capacity(programs.len());
    for (index, node) in programs.iter().enumerate() {
        let from_slot = if single {
            COORDINATOR_SLOT
        } else {
            worker_slot(node.node)
        };
        edges.push(ExecutionEdge {
            from: index as u32,
            to: reduce_id,
            transport: if single {
                EdgeTransport::Colocated
            } else {
                edge_transport(from_slot, reduce_slot, config)
            },
            partition: WHOLE_STREAM,
        });
    }
    Ok(execution_graph(tasks, edges, reduce_id, root_output))
}

pub(super) fn plan_hash(plan: &WcolPhysicalPlan) -> Option<(Vec<u32>, u32)> {
    plan.operators.iter().find_map(|op| match &op.kind {
        crate::plan::physical_plan::OpKind::HashExchange {
            keys, partitions, ..
        } => Some((keys.clone(), *partitions)),
        _ => None,
    })
}

pub(super) fn catalog_of(program: &[u8]) -> Result<Vec<crate::ir::CatalogColumn>, String> {
    let body = program.get(1..).ok_or("scan program is empty")?;
    let mut cur = crate::program::stream_program::PlanCursor::new(body);
    let _count = cur
        .u32()
        .map_err(|err| format!("scan program header: {err}"))?;
    let _opcode = cur
        .u8()
        .map_err(|err| format!("scan program opcode: {err}"))?;
    let _batch = cur
        .u32()
        .map_err(|err| format!("scan program batch: {err}"))?;
    cur.catalog()
        .map_err(|err| format!("scan program catalog: {err}"))
}

/// Computations the scans actually combine. The graph follows the scan program: each
/// `Combine` of its scans, or the aggregate's one.
fn scan_families(
    programs: &[NodeProgram],
    aggregate: &(Vec<u32>, Vec<crate::program::types::AggExpr>),
) -> Vec<(Vec<u32>, Vec<crate::program::types::AggExpr>)> {
    let one = || vec![(aggregate.0.clone(), aggregate.1.clone())];
    let Some(program) = programs.first() else {
        return one();
    };
    if program.program.get(5) != Some(&crate::program::stream_program::OP_SCAN_V2) {
        return one();
    }
    let mut cur = crate::program::PlanCursor::new(&program.program[6..]);
    match wcol_engine_v2::scan_task::program::decode_scan_program(&mut cur) {
        Ok(scan) => {
            let combines = scan.output.combines();
            if combines.is_empty() {
                one()
            } else {
                combines
                    .iter()
                    .map(|c| (c.group_by.clone(), c.aggregates.clone()))
                    .collect()
            }
        }
        Err(_) => one(),
    }
}

/// The plan's final aggregate: its group by and aggregates.
fn final_aggregate(
    plan: &WcolPhysicalPlan,
) -> Result<(Vec<u32>, Vec<crate::program::types::AggExpr>), String> {
    plan.operators
        .iter()
        .find_map(|op| match &op.kind {
            crate::plan::physical_plan::OpKind::FinalAggregate {
                group_by,
                aggregates,
            } => Some((group_by.clone(), aggregates.clone())),
            _ => None,
        })
        .ok_or_else(|| "aggregate graph has no final aggregate".into())
}

/// The task at the root of `producer_count` streams of row frames, a row query's, a late
/// read's or a range's, running `steps` over them: the row finaliser.
pub(crate) fn row_root_program(
    producer_count: u32,
    steps: Vec<crate::program::CoordinatorStep>,
) -> Vec<u8> {
    wcol_engine_v2::finalise::encode_finalise_program(&wcol_engine_v2::finalise::FinaliseProgram {
        producer_count,
        input: FinaliseInput::Rows,
        catalog: Vec::new(),
        group_by: Vec::new(),
        aggregates: Vec::new(),
        steps,
    })
}

/// The v2 finaliser reading `producer_count` streams of partials of `group_by` and
/// `aggregates`, then running `steps`; refused when v2 cannot derive their schema.
pub(super) fn v2_finaliser_program(
    producer_count: u32,
    input: FinaliseInput,
    catalog: Vec<crate::ir::CatalogColumn>,
    group_by: Vec<u32>,
    aggregates: Vec<crate::program::types::AggExpr>,
    steps: Vec<crate::program::CoordinatorStep>,
) -> Result<Vec<u8>, V2Refusal> {
    wcol_engine_v2::reducer_v2::schema(&group_by, &aggregates, &catalog)
        .map_err(V2Refusal::Finaliser)?;
    Ok(wcol_engine_v2::finalise::encode_finalise_program(
        &wcol_engine_v2::finalise::FinaliseProgram {
            producer_count,
            input,
            catalog,
            group_by,
            aggregates,
            steps,
        },
    ))
}

/// Reducer v2's rank holds `skip + fetch` counts of 8 bytes; past this the planner gives v2 no
/// rank, and the finalizer cuts the same rows from more groups (`limit-and-rank.md`,
/// decision 3).
const V2_RANK_BYTES: u64 = 1 << 20;

pub(super) fn v2_rank_fits(skip: u64, fetch: Option<u64>) -> bool {
    fetch.is_some_and(|fetch| skip.saturating_add(fetch).saturating_mul(8) <= V2_RANK_BYTES)
}

/// Every scan sends its partial aggregate's states, not rows: reducer v2 reads only partials.
fn scans_send_partials(plan: &WcolPhysicalPlan, programs: &[NodeProgram]) -> bool {
    programs.iter().all(|scan| {
        plan.operators.iter().any(|op| {
            op.node == Some(scan.node) && matches!(op.kind, OpKind::PartialAggregate { .. })
        })
    })
}

/// A hash graph's reducer settings: reducer v2's, refused where it cannot run them. Decided
/// once per plan, so every reducer of a job runs the same.
pub(super) fn hash_reducer(
    reducer: HashReducerProgram,
    scans_send_partials: bool,
) -> Result<HashReducerProgram, V2Refusal> {
    if !scans_send_partials {
        return Err(V2Refusal::ScansSendRows);
    }
    let reducer = HashReducerProgram {
        rank: reducer
            .rank
            .filter(|_| v2_rank_fits(reducer.skip, reducer.fetch)),
        ..reducer
    };
    wcol_engine_v2::reducer_v2::config(&reducer, 1).map_err(V2Refusal::Reducer)?;
    Ok(reducer)
}

/// The program of the reducer of `partition`.
pub(super) fn hash_reducer_program(reducer: &HashReducerProgram, partition: u32) -> Vec<u8> {
    wcol_engine_v2::reducer_v2::encode_program(&HashReducerProgram {
        spill: reducer.spill.map(|(target, _)| (target, partition)),
        ..reducer.clone()
    })
}

/// Scan tasks emit hash-partitioned rows. One reducer task owns each partition.
/// The finalizer merges reducer partials; it does not see the scan rows.
pub(super) fn build_hash_graph(
    programs: &[NodeProgram],
    plan: &WcolPhysicalPlan,
    config: &PhysicalPlannerConfig,
    finalize: Option<Vec<crate::program::CoordinatorStep>>,
) -> Result<ExecutionPlan, String> {
    let (keys, partitions) = plan_hash(plan).ok_or("hash graph without a hash exchange")?;
    if programs.is_empty() || partitions == 0 {
        return Err("hash graph has no scans or reducers".into());
    }
    let scan_count = programs.len() as u32;
    let catalog = catalog_of(&programs[0].program)?;
    let aggregate = final_aggregate(plan)?;
    // A COUNT(DISTINCT) partitions on (group, value), or on the group alone when there are
    // enough groups (`hash_exchange_for`).
    if keys != aggregate.0
        && keys != crate::plan::physical_plan::exchange_keys(&aggregate.0, &aggregate.1)
    {
        return Err("hash exchange keys are not the group by and distinct columns".into());
    }
    let families = scan_families(programs, &aggregate);
    let family_count = families.len() as u32;
    let scan_ports = partitions.saturating_mul(family_count);
    check_stream_pool_layout(0, scan_ports, "hash scan")?;
    check_stream_pool_layout(scan_count, 1, "hash reducer")?;
    check_stream_pool_layout(scan_ports, 1, "hash finalizer")?;
    let mut skip = 0u64;
    let mut fetch = None;
    for op in plan.operators.iter().filter(|op| op.node.is_none()) {
        if let crate::plan::physical_plan::OpKind::Limit {
            skip: n,
            fetch: limit,
        } = &op.kind
        {
            skip = *n;
            fetch = *limit;
        }
    }
    let rank = rank_count_aggregate(plan);
    let target = config.hash_aggregate.target_group_bytes;
    let hard = config.hash_aggregate.hard_group_bytes.max(target);
    let spill = config.hash_aggregate.group_spill_enabled;
    let emit_aggregates =
        (family_count > 1).then(|| wcol_engine_v2::reducer_v2::folded(&aggregate.1));
    let send_partials = scans_send_partials(plan, programs);
    let last_scan = programs.iter().map(|node| node.node.0).max().unwrap_or(0);
    let mut tasks = Vec::with_capacity(programs.len() + scan_ports as usize + 1);
    for (index, node) in programs.iter().enumerate() {
        tasks.push(ExecutionTask {
            id: index as u32,
            slot: worker_slot(node.node),
            program: node.program.clone(),
            request_count: node.request_count,
            fetched_bytes: node.fetched_bytes,
            work: node.work.clone(),
        });
    }
    let reducer_base = tasks.len() as u32;
    let mut reducer_catalog = catalog.clone();
    let mut reducer_group_by = aggregate.0.clone();
    for (family, (group_by, aggregates)) in families.iter().enumerate() {
        let reducer = hash_reducer(
            HashReducerProgram {
                producer_count: programs.len() as u32,
                catalog: catalog.clone(),
                group_by: group_by.clone(),
                aggregates: aggregates.clone(),
                skip,
                fetch,
                rank: if family_count > 1 { None } else { rank },
                group_budget: hard,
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
    let steps = match finalize {
        Some(steps) => steps,
        None => crate::plan::result::finalize_steps(plan)
            .ok_or("aggregate plan has no aggregate operator")??,
    };
    let root_output = if steps
        .iter()
        .any(|step| matches!(step, crate::program::CoordinatorStep::Parquet { .. }))
    {
        RootOutputKind::Parquet
    } else {
        RootOutputKind::Rows
    };
    let mut edges = Vec::with_capacity(programs.len() * scan_ports as usize + scan_ports as usize);
    for (index, node) in programs.iter().enumerate() {
        for global in 0..scan_ports {
            edges.push(ExecutionEdge {
                from: index as u32,
                to: reducer_base + global,
                transport: edge_transport(
                    worker_slot(node.node),
                    SlotId(last_scan + 1 + global),
                    config,
                ),
                partition: global,
            });
        }
    }
    // The v2 host's finalisers read the reducers' output, whose COUNT(DISTINCT)s are folded.
    // Complementary producers pad to this union schema; the scanner does not know why.
    let emit_folded = wcol_engine_v2::reducer_v2::folded(&aggregate.1);
    let v2_finaliser = |producer_count, input| {
        v2_finaliser_program(
            producer_count,
            input,
            reducer_catalog.clone(),
            reducer_group_by.clone(),
            emit_folded.clone(),
            steps.clone(),
        )
        .map_err(|refusal| refusal.to_string())
    };
    if hash_parquet_shard_export(&steps, root_output) {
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

/// `nodes`' scans streaming rows into the `coordinator` program, the root. With no scans the
/// root runs alone (a late read that picked no rows); it writes Parquet when its program does.
pub(crate) fn build_row_graph(
    nodes: &[NodeProgram],
    coordinator: &[u8],
    config: &PhysicalPlannerConfig,
) -> Result<ExecutionPlan, String> {
    let producer_count = nodes.len() as u32;
    check_stream_pool_layout(0, 1, "row scan")?;
    check_stream_pool_layout(producer_count, 1, "row coordinator")?;
    let single = nodes.len() == 1;
    let mut tasks = Vec::with_capacity(nodes.len() + 1);
    for (index, node) in nodes.iter().enumerate() {
        tasks.push(ExecutionTask {
            id: index as u32,
            slot: if single {
                COORDINATOR_SLOT
            } else {
                worker_slot(node.node)
            },
            program: node.program.clone(),
            request_count: node.request_count,
            fetched_bytes: node.fetched_bytes,
            work: node.work.clone(),
        });
    }
    let coord_id = tasks.len() as u32;
    let coord_slot = root_slot(nodes);
    tasks.push(ExecutionTask {
        id: coord_id,
        slot: coord_slot,
        program: coordinator.to_vec(),
        request_count: 0,
        fetched_bytes: 0,
        work: None,
    });
    let mut edges = Vec::with_capacity(nodes.len());
    for (index, node) in nodes.iter().enumerate() {
        let from_slot = if single {
            COORDINATOR_SLOT
        } else {
            worker_slot(node.node)
        };
        edges.push(ExecutionEdge {
            from: index as u32,
            to: coord_id,
            transport: if single {
                EdgeTransport::Colocated
            } else {
                edge_transport(from_slot, coord_slot, config)
            },
            partition: WHOLE_STREAM,
        });
    }
    let root_output = if writes_parquet_file(coordinator) {
        RootOutputKind::Parquet
    } else {
        RootOutputKind::Rows
    };
    Ok(execution_graph(tasks, edges, coord_id, root_output))
}

/// The count aggregate a final top-k orders by.
///
/// Only a single descending `Count` or `CountStar`, with a limit, and no `COUNT(DISTINCT)`
/// hiding in the same aggregate. Anything else still emits every group.
pub(super) fn rank_count_aggregate(plan: &WcolPhysicalPlan) -> Option<u32> {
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
    let keys = sort_keys?;
    if fetch.flatten().is_none() || keys.len() != 1 || !keys[0].descending {
        return None;
    }
    let SortTarget::Aggregate(index) = keys[0].target else {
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
    rankable.then_some(index)
}

pub(super) fn build_parquet_parts(nodes: &[NodeProgram]) -> Result<ExecutionPlan, String> {
    if nodes.is_empty() {
        return Err("parquet export has no parts".into());
    }
    let tasks = nodes
        .iter()
        .enumerate()
        .map(|(index, node)| ExecutionTask {
            id: index as u32,
            slot: if nodes.len() == 1 {
                COORDINATOR_SLOT
            } else {
                worker_slot(node.node)
            },
            program: node.program.clone(),
            request_count: node.request_count,
            fetched_bytes: node.fetched_bytes,
            work: node.work.clone(),
        })
        .collect();
    Ok(execution_graph(
        tasks,
        Vec::new(),
        0,
        RootOutputKind::Parquet,
    ))
}

/// Range-partitioned global sort export (scan → range tasks → concat finaliser).
pub fn build_range_sort_graph(
    programs: &[NodeProgram],
    _plan: &WcolPhysicalPlan,
    config: &PhysicalPlannerConfig,
    steps: Vec<crate::program::CoordinatorStep>,
    partitions: u32,
    _sort_keys: &[SortKey],
) -> Result<ExecutionPlan, String> {
    if programs.is_empty() || partitions < 2 {
        return Err("range sort graph requires scans and at least two partitions".into());
    }
    let scan_count = programs.len() as u32;
    check_stream_pool_layout(0, partitions, "range scan")?;
    check_stream_pool_layout(scan_count, 1, "range worker")?;
    let last_scan = programs.iter().map(|node| node.node.0).max().unwrap_or(0);
    let mut tasks = Vec::with_capacity(programs.len() + partitions as usize);
    for (index, node) in programs.iter().enumerate() {
        tasks.push(ExecutionTask {
            id: index as u32,
            slot: worker_slot(node.node),
            program: node.program.clone(),
            request_count: node.request_count,
            fetched_bytes: node.fetched_bytes,
            work: node.work.clone(),
        });
    }
    let worker_base = tasks.len() as u32;
    for partition in 0..partitions {
        tasks.push(ExecutionTask {
            id: worker_base + partition,
            slot: SlotId(last_scan + 1 + partition),
            // One input port per scan: each scan's stream stays its own (AGENTS.md, 6).
            program: row_root_program(scan_count, steps.clone()),
            request_count: 0,
            fetched_bytes: 0,
            work: None,
        });
    }
    let mut edges = Vec::with_capacity(programs.len() * partitions as usize);
    for (index, node) in programs.iter().enumerate() {
        for partition in 0..partitions {
            edges.push(ExecutionEdge {
                from: index as u32,
                to: worker_base + partition,
                transport: edge_transport(
                    worker_slot(node.node),
                    SlotId(last_scan + 1 + partition),
                    config,
                ),
                partition,
            });
        }
    }
    Ok(execution_graph(
        tasks,
        edges,
        worker_base,
        RootOutputKind::Parquet,
    ))
}
