//! Execution graphs per plan shape: aggregate, hash, row, Parquet parts and range sort.

use super::*;
use crate::plan::host::{Host, V2Refusal};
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
    let program = match config.host {
        Host::Engine => crate::program::encode_finalize_program(producer_count, &steps),
        // A gather's scans send their partials straight to the finaliser.
        Host::V2 => {
            let (group_by, aggregates) = final_aggregate(plan)?;
            let catalog = catalog_of(&programs[0].program)?;
            // Scans flush when their tables fill, so even one scan can send a group twice. Its
            // table is sized as a reducer's, spilling to the session a lone reducer's would use.
            let input = FinaliseInput::Merge {
                spill_target: config.hash_aggregate.target_group_bytes,
                partition: 0,
            };
            v2_finaliser_program(producer_count, input, catalog, group_by, aggregates, steps)
                .map_err(|refusal| refusal.to_string())?
        }
    };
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

/// A hash graph's reducer settings for its host: the engine's reducer on the engine's host,
/// reducer v2 on the v2 host, which refuses what v2 cannot run rather than handing it to the
/// engine's reducer. Decided once per plan, so every reducer of a job runs the same one.
pub(super) fn hash_reducer(
    host: Host,
    reducer: HashReducerProgram,
    scans_send_partials: bool,
) -> Result<HashReducerProgram, V2Refusal> {
    match host {
        Host::Engine => Ok(reducer),
        Host::V2 => {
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
    }
}

/// The program of the reducer of `partition`.
pub(super) fn hash_reducer_program(
    host: Host,
    reducer: &HashReducerProgram,
    partition: u32,
) -> Vec<u8> {
    let reducer = HashReducerProgram {
        spill: reducer.spill.map(|(target, _)| (target, partition)),
        ..reducer.clone()
    };
    match host {
        Host::Engine => crate::program::encode_hash_reducer_program(&reducer),
        Host::V2 => wcol_engine_v2::reducer_v2::encode_program(&reducer),
    }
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
    check_stream_pool_layout(0, partitions, "hash scan")?;
    check_stream_pool_layout(scan_count, 1, "hash reducer")?;
    check_stream_pool_layout(partitions, 1, "hash finalizer")?;
    let catalog = catalog_of(&programs[0].program)?;
    let aggregate = final_aggregate(plan)?;
    // A COUNT(DISTINCT) partitions on (group, value), or on the group alone when there are
    // enough groups (`hash_exchange_for`).
    if keys != aggregate.0
        && keys != crate::plan::physical_plan::exchange_keys(&aggregate.0, &aggregate.1)
    {
        return Err("hash exchange keys are not the group by and distinct columns".into());
    }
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
    let rank = crate::plan::node_fragment::rank_count_aggregate(plan);
    let target = config.hash_aggregate.target_group_bytes;
    let hard = config.hash_aggregate.hard_group_bytes.max(target);
    let spill = config.hash_aggregate.group_spill_enabled;
    let reducer = hash_reducer(
        config.host,
        HashReducerProgram {
            producer_count: programs.len() as u32,
            catalog,
            group_by: aggregate.0,
            aggregates: aggregate.1,
            skip,
            fetch,
            rank,
            group_budget: hard,
            spill: spill.then_some((target, 0)),
        },
        scans_send_partials(plan, programs),
    )
    .map_err(|refusal| refusal.to_string())?;
    let last_scan = programs.iter().map(|node| node.node.0).max().unwrap_or(0);
    let mut tasks = Vec::with_capacity(programs.len() + partitions as usize + 1);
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
    for partition in 0..partitions {
        tasks.push(ExecutionTask {
            id: reducer_base + partition,
            slot: SlotId(last_scan + 1 + partition),
            program: hash_reducer_program(config.host, &reducer, partition),
            request_count: 0,
            fetched_bytes: 0,
            work: None,
        });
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
    let mut edges = Vec::with_capacity(programs.len() * partitions as usize + partitions as usize);
    for (index, node) in programs.iter().enumerate() {
        for partition in 0..partitions {
            edges.push(ExecutionEdge {
                from: index as u32,
                to: reducer_base + partition,
                transport: edge_transport(
                    worker_slot(node.node),
                    SlotId(last_scan + 1 + partition),
                    config,
                ),
                partition,
            });
        }
    }
    // The v2 host's finalisers read the reducers' output, whose COUNT(DISTINCT)s are folded.
    let v2_finaliser = |producer_count, input| {
        v2_finaliser_program(
            producer_count,
            input,
            reducer.catalog.clone(),
            reducer.group_by.clone(),
            wcol_engine_v2::reducer_v2::folded(&reducer.aggregates),
            steps.clone(),
        )
        .map_err(|refusal| refusal.to_string())
    };
    if hash_parquet_shard_export(&steps, root_output) {
        let program = match config.host {
            Host::Engine => crate::program::coordinator::encode_shard_export_program(&steps),
            // One reducer's groups, each final: streamed, so a partition's size is unbounded.
            Host::V2 => v2_finaliser(1, FinaliseInput::Stream)?,
        };
        let export_base = tasks.len() as u32;
        for partition in 0..partitions {
            tasks.push(ExecutionTask {
                id: export_base + partition,
                slot: SlotId(last_scan + 1 + partition),
                program: program.clone(),
                request_count: 0,
                fetched_bytes: 0,
                work: None,
            });
            edges.push(ExecutionEdge {
                from: reducer_base + partition,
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
        program: match config.host {
            Host::Engine => crate::program::encode_finalize_program(partitions, &steps),
            // Its table is sized as a reducer's, and its spill runs follow the reducers'
            // sessions, `0..partitions`.
            Host::V2 => v2_finaliser(
                partitions,
                FinaliseInput::Merge {
                    spill_target: target,
                    partition: partitions,
                },
            )?,
        },
        request_count: 0,
        fetched_bytes: 0,
        work: None,
    });
    for partition in 0..partitions {
        edges.push(ExecutionEdge {
            from: reducer_base + partition,
            to: reduce_id,
            transport: edge_transport(SlotId(last_scan + 1 + partition), reduce_slot, config),
            partition: WHOLE_STREAM,
        });
    }
    Ok(execution_graph(tasks, edges, reduce_id, root_output))
}

pub(super) fn build_row_graph(
    nodes: &[NodeProgram],
    coordinator: &[u8],
    config: &PhysicalPlannerConfig,
    plan: &WcolPhysicalPlan,
) -> Result<ExecutionPlan, String> {
    if nodes.is_empty() {
        return Err("row graph has no worker programs".into());
    }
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
    let root_output = if plan.operators.iter().any(|op| {
        op.node.is_none()
            && matches!(
                op.kind,
                crate::plan::physical_plan::OpKind::Sink {
                    kind: crate::plan::physical_plan::SinkKind::Parquet { .. }
                }
            )
    }) {
        RootOutputKind::Parquet
    } else {
        RootOutputKind::Rows
    };
    Ok(execution_graph(tasks, edges, coord_id, root_output))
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
            program: crate::program::encode_coordinator_program(scan_count, &steps),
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
