//! Build the operator graph for a placed plan.

use super::*;

pub(super) fn build_ops(
    plan: &WcolLogicalPlan,
    units: &[Unit],
    nodes: &[NodeId],
    fetches: &[FetchRequest],
    config: &PhysicalPlannerConfig,
    estimated_groups: u64,
    metadata: &ParquetMetadataCatalog,
) -> Result<(Vec<Operator>, u32), PlanError> {
    let export_row_group_rows = config.parquet_row_group_rows;
    let partition_columns = config.partition_columns.as_slice();
    let hash = &config.hash_aggregate;
    let row_topk = row_topk_spec(plan);
    let (local_export, coordinator_export) =
        export_placement(plan, export_row_group_rows, !partition_columns.is_empty())?;
    let source_rows = units
        .iter()
        .fold(0u64, |sum, unit| sum.saturating_add(unit.rows));
    let estimated_row_bytes = source_rows.saturating_mul(16);
    // An aggregate written without ORDER BY or LIMIT goes out as a shard per partition.
    let shards = coordinator_export.is_some() && plan.sort.is_empty() && plan.limit.is_none();
    let hash_parts =
        hash_exchange_for(plan, hash, estimated_groups, source_rows, metadata, shards)?;
    let range_parts = range_exchange_for(
        plan,
        nodes.len(),
        coordinator_export.is_some(),
        estimated_row_bytes,
        metadata,
    )?;
    // Every scan of an aggregate combines, near-unique key or not: the reducer and the
    // finaliser read only partials. A combiner's table is bounded, so this costs scan CPU, not
    // memory.
    let mut operators = Vec::new();
    let mut producers = Vec::new();
    for node in nodes {
        let fetch_ids: Vec<u32> = fetches
            .iter()
            .filter(|fetch| fetch.node == *node)
            .map(|fetch| fetch.id)
            .collect();
        let fetch_op = if fetch_ids.is_empty() {
            None
        } else {
            Some(push(
                &mut operators,
                Some(*node),
                OpKind::R2Fetch { fetch_ids },
                Vec::new(),
            ))
        };
        let groups = decode_groups(units, *node);
        if groups.is_empty() {
            continue;
        }
        let output = lower_fragment(
            &mut operators,
            *node,
            fetch_op,
            groups,
            plan,
            row_topk.as_ref(),
            local_export.is_some(),
        )?;
        producers.push(output);
    }
    if producers.is_empty() {
        if !plan.columns.is_empty() {
            return Err(PlanError::Inconsistent);
        }
        let output = lower_fragment(
            &mut operators,
            nodes[0],
            None,
            Vec::new(),
            plan,
            row_topk.as_ref(),
            local_export.is_some(),
        )?;
        producers.push(output);
    }

    if let Some(row_group_rows) = local_export {
        let mut root = 0;
        for output in producers {
            let node = operators[output as usize].node;
            root = push(
                &mut operators,
                node,
                OpKind::Sink {
                    kind: SinkKind::Parquet {
                        target_row_group_rows: row_group_rows,
                        partition_columns: partition_columns.to_vec(),
                    },
                },
                vec![output],
            );
        }
        return Ok((operators, root));
    }

    let gathered = if let Some((keys, partitions)) = &hash_parts {
        push(
            &mut operators,
            None,
            OpKind::HashExchange {
                keys: keys.clone(),
                partitions: *partitions,
            },
            producers,
        )
    } else if let Some((keys, partitions, splits)) = &range_parts {
        push(
            &mut operators,
            None,
            OpKind::RangeExchange {
                keys: keys.clone(),
                partitions: *partitions,
                splits: splits.clone(),
            },
            producers,
        )
    } else {
        gather(&mut operators, &producers)?
    };
    let mut current = if let Some(agg) = plan.aggregate() {
        push(
            &mut operators,
            None,
            OpKind::FinalAggregate {
                group_by: agg.group_by.clone(),
                aggregates: agg.aggregates.clone(),
                computed: agg.computed.clone(),
                having: agg.having,
            },
            vec![gathered],
        )
    } else {
        gathered
    };
    // Sort, then Limit and Project: on one root or on each range worker, whose sort keys need
    // not be printed.
    if !plan.sort.is_empty() {
        let keys = plan.sort.clone();
        current = push(&mut operators, None, OpKind::Sort { keys }, vec![current]);
    }
    if let Some(Limit { skip, fetch }) = plan.limit {
        current = push(
            &mut operators,
            None,
            OpKind::Limit { skip, fetch },
            vec![current],
        );
    }
    if plan.aggregate().is_none() {
        if let Some(columns) = plan.project() {
            let columns = columns.to_vec();
            current = push(
                &mut operators,
                None,
                OpKind::Project { columns },
                vec![current],
            );
        }
        let kind = match coordinator_export {
            Some(target_row_group_rows) => SinkKind::Parquet {
                target_row_group_rows,
                partition_columns: Vec::new(),
            },
            None => SinkKind::Rows,
        };
        current = push(&mut operators, None, OpKind::Sink { kind }, vec![current]);
    } else if let Some(target_row_group_rows) = coordinator_export {
        // Aggregate (and any sort or limit above it): the sink reads final rows.
        current = push(
            &mut operators,
            None,
            OpKind::Sink {
                kind: SinkKind::Parquet {
                    target_row_group_rows,
                    partition_columns: Vec::new(),
                },
            },
            vec![current],
        );
    }
    Ok((operators, current))
}

pub(super) fn decode_groups(units: &[Unit], node: NodeId) -> Vec<DecodeGroup> {
    units
        .iter()
        .filter(|unit| unit.node == node)
        .map(|unit| DecodeGroup {
            object_id: unit.object_id.clone(),
            row_group: unit.row_group,
            rows: unit.rows,
            columns: unit.columns.clone(),
            reads: unit.read_ids.clone(),
        })
        .collect()
}

/// Where a Parquet sink goes.
///
/// Scan, filter, and projection: one sink on each node, because those nodes already
/// emit final rows. Aggregate, `ORDER BY`, or `LIMIT`: one sink on the coordinator,
/// after the final reduction or global step. `partitionBy` is only legal on the
/// distributed shape.
pub(super) fn export_placement(
    plan: &WcolLogicalPlan,
    export_row_group_rows: Option<u32>,
    partitioned: bool,
) -> Result<(Option<u32>, Option<u32>), PlanError> {
    let Some(rows) = export_row_group_rows else {
        if partitioned {
            return Err(PlanError::Unsupported(
                "partitionBy requires a parquet sink",
            ));
        }
        return Ok((None, None));
    };
    let single_writer = plan.aggregate().is_some() || !plan.sort.is_empty() || plan.limit.is_some();
    if partitioned && single_writer {
        return Err(PlanError::Unsupported(
            "partitionBy is only supported on scan, filter, and projection",
        ));
    }
    if single_writer {
        Ok((None, Some(rows)))
    } else {
        Ok((Some(rows), None))
    }
}

pub(super) fn lower_fragment(
    operators: &mut Vec<Operator>,
    node: NodeId,
    fetch_op: Option<u32>,
    groups: Vec<DecodeGroup>,
    plan: &WcolLogicalPlan,
    row_topk: Option<&(Vec<SortKey>, u64)>,
    project_on_node: bool,
) -> Result<u32, PlanError> {
    let inputs = fetch_op.into_iter().collect();
    let mut current = push(operators, Some(node), OpKind::Decode { groups }, inputs);
    if !plan.filter.is_empty() {
        let predicates = plan.filter.clone();
        current = push(
            operators,
            Some(node),
            OpKind::Filter { predicates },
            vec![current],
        );
    }
    // Sort keys must survive the exchange, so a coordinator sort projects afterwards. A
    // per-node Parquet sink projects here: there is no later stage.
    if let Some(columns) = plan.project().filter(|_| project_on_node) {
        let columns = columns.to_vec();
        current = push(
            operators,
            Some(node),
            OpKind::Project { columns },
            vec![current],
        );
    }
    if let Some(agg) = plan.aggregate() {
        current = push(
            operators,
            Some(node),
            OpKind::PartialAggregate {
                group_by: agg.group_by.clone(),
                aggregates: agg.aggregates.clone(),
            },
            vec![current],
        );
    } else if let Some((keys, n)) = row_topk {
        current = push(
            operators,
            Some(node),
            OpKind::TopK {
                keys: keys.clone(),
                n: *n,
            },
            vec![current],
        );
    }
    Ok(current)
}
