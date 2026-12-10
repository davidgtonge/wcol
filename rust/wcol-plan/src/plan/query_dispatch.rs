//! SQL + a table's Parquet footers → the execution graph the coordinator runs: one scan program
//! per node slot and the tasks the plan's shape runs after them, or (for a footer-only count)
//! the finished answer. Placement, reads and operators all come from [`lower_to_physical`].

use crate::plan::execution_graph::{
    build_aggregate_graph, build_hash_graph, build_parquet_parts, build_range_sort_graph,
    build_row_graph, plan_hash, plan_range_exchange, row_root_program, ExecutionPlan, TaskWork,
};
use crate::plan::job_plan::{take_bytes, take_u32, take_u64};
use crate::plan::logical::WcolLogicalPlan;
use crate::plan::output_plan::plan_writes_parquet_parts;
use crate::plan::physical_plan::{
    lower_to_physical, row_id_column, OpKind, ParquetMetadataCatalog, PhysicalPlannerConfig,
    SinkKind, WcolPhysicalPlan,
};
use crate::plan::refusal::Refusal;
use crate::plan::result::{export_steps, finalize_steps, result_columns, row_frames};
use crate::plan::scans::{node_groups, node_scans, scan_output};
use crate::plan::sql_parser::{parse_sql_v0, plan_query, Column, OutputItem};
use wcol_data::catalog::CatalogColumn;
use wcol_data::catalog::ColumnKind;
use wcol_data::OwnedWcolBatch;
use wcol_exec::program::types::NodeId;
use wcol_exec::tasks::finalise::coordinator::{CoordinatorStep, ExportColumn};
use wcol_exec::tasks::finalise::json::{encode_result_columns, ResultColumn};
use wcol_exec::tasks::scan::program::ingest::IngestGroup;
use wcol_exec::tasks::scan::program::scanner::{
    groups_footer, size_scan, Reads, ScannerSettings, Unscannable, SCAN_BYTES_LIMIT,
};
use wcol_exec::tasks::scan::program::{ScanProgram, ScanSource};
use wcol_parquet::{plan_footer, Plan};

/// One worker slot's scan and the reads the plan expects it to make.
#[derive(Clone, Debug, PartialEq)]
pub struct NodeProgram {
    pub node: NodeId,
    pub program: ScanProgram,
    pub request_count: u32,
    pub fetched_bytes: u64,
    pub work: Option<TaskWork>,
}

/// Parquet leaves as the batch engine's catalog: BYTE_ARRAY and FIXED_LEN_BYTE_ARRAY are text.
pub fn catalog_from_footer(footer: &Plan) -> Vec<CatalogColumn> {
    footer
        .leaves
        .iter()
        .map(|leaf| CatalogColumn {
            name: leaf.name.clone(),
            kind: if wcol_parquet::physical_type::is_bytes(leaf.physical) {
                ColumnKind::Text
            } else {
                ColumnKind::Number
            },
            physical: leaf.physical,
            type_length: leaf.type_length.unwrap_or(-1),
            max_def: leaf.max_def,
            max_rep: leaf.max_rep,
        })
        .collect()
}

/// The catalog entry of a scan's row-id column (an INT64 with no nulls).
fn row_id_catalog_column() -> CatalogColumn {
    CatalogColumn {
        name: "__row_id".to_string(),
        kind: ColumnKind::Number,
        physical: wcol_parquet::physical_type::INT64,
        type_length: 0,
        max_def: 0,
        max_rep: 0,
    }
}

/// Plan `sql` over one Parquet object for `node_count` slots.
pub fn plan_query_graph(
    sql: &str,
    object_id: &str,
    footer: &Plan,
    node_count: u32,
    batch_rows: u32,
    config: &PhysicalPlannerConfig,
) -> Result<(ExecutionPlan, WcolPhysicalPlan), String> {
    plan_query_job(sql, &[(object_id, footer)], node_count, batch_rows, config)
        .map(|(exec, plan, _)| (exec, plan))
}

/// [`plan_query_graph`] plus the result columns: each output name and the row-frame column
/// of the graph's root that holds it.
/// `objects` are one table's Parquet objects in job-source order (an object's index is its
/// ReadAt source). They share one schema; the first footer gives it to the SQL frontend.
pub fn plan_query_job(
    sql: &str,
    objects: &[(&str, &Plan)],
    node_count: u32,
    batch_rows: u32,
    config: &PhysicalPlannerConfig,
) -> Result<(ExecutionPlan, WcolPhysicalPlan, Vec<ResultColumn>), String> {
    if node_count == 0 {
        return Err("query needs at least one node slot".to_string());
    }
    let footer = same_schema(objects)?;
    let (logical, output) = plan_sql(sql, footer).map_err(|err| format!("sql: {err}"))?;
    let plan = lower(&logical, objects, node_count, config)?;
    let names: Vec<String> = footer.leaves.iter().map(|leaf| leaf.name.clone()).collect();
    let columns = result_columns(&plan, Some(output.as_slice()), &names)?;
    let exec = plan_graph(&plan, objects, batch_rows, config, &columns)?;
    Ok((exec, plan, columns))
}

/// `logical` placed on slots `0..node_count` over `objects`.
pub(crate) fn lower(
    logical: &WcolLogicalPlan,
    objects: &[(&str, &Plan)],
    node_count: u32,
    config: &PhysicalPlannerConfig,
) -> Result<WcolPhysicalPlan, String> {
    let metadata = ParquetMetadataCatalog::from_footers(&logical.table, objects);
    let nodes: Vec<NodeId> = (0..node_count).map(NodeId).collect();
    lower_to_physical(logical, &metadata, &nodes, config).map_err(|err| err.to_string())
}

/// `sql` planned against `footer`'s columns: what it asks of its table, and its result columns.
pub fn plan_sql(sql: &str, footer: &Plan) -> Result<(WcolLogicalPlan, Vec<OutputItem>), String> {
    let unsupported = |err: String| format!("sql is not supported by the planner: {err}");
    let query =
        parse_sql_v0(sql).map_err(|err| unsupported(format!("{} at {}", err.msg, err.at)))?;
    let columns: Vec<Column<'_>> = footer
        .leaves
        .iter()
        .map(|leaf| Column {
            name: leaf.name.as_str(),
            kind: if wcol_parquet::physical_type::is_bytes(leaf.physical) {
                ColumnKind::Text
            } else {
                ColumnKind::Number
            },
        })
        .collect();
    plan_query(&query, &columns).map_err(|err| unsupported(err.to_string()))
}

/// The schema every object shares: the first footer's, once each object's columns match it.
pub(crate) fn same_schema<'a>(objects: &[(&str, &'a Plan)]) -> Result<&'a Plan, String> {
    let [(_, first), rest @ ..] = objects else {
        return Err("a table needs at least one object".to_string());
    };
    if let Some((id, _)) = rest
        .iter()
        .find(|(_, footer)| footer.leaves != first.leaves)
    {
        return Err(format!(
            "object {id} has a different schema from the table's first object"
        ));
    }
    Ok(first)
}

/// The planner's fetch settings, as the scanner takes them.
fn scan_reads(config: &PhysicalPlannerConfig) -> Result<Reads, String> {
    Ok(Reads {
        window: u32::try_from(config.fetch_depth).map_err(|_| "fetch depth is too large")?,
        read_bytes: config.max_request_bytes,
        gap_bytes: config.max_gap_bytes,
    })
}

/// The scan of `groups`, sized from their chunks in at most `limit` bytes.
fn size_groups(
    groups: &[IngestGroup],
    row_id: Option<u32>,
    catalog: &[CatalogColumn],
    reads: Reads,
    batch_rows: u32,
    limit: usize,
) -> Result<ScannerSettings, Unscannable> {
    let footer = groups_footer(groups, row_id, catalog)?;
    size_scan(&footer, reads, batch_rows as usize, limit)
}

/// Whether the scanner scans `logical` in one pass with room for each page and dictionary
/// bound: whether one node scanning every row group it reads gets the footer's bounds within
/// the limit. A plan over more nodes needs no more on any node, and the node holding the row
/// group that needs the most needs as much. `false` too when the scanner cannot scan it, which
/// planning the scan reports.
pub(crate) fn scans_whole(
    logical: &WcolLogicalPlan,
    objects: &[(&str, &Plan)],
    batch_rows: u32,
    config: &PhysicalPlannerConfig,
) -> Result<bool, String> {
    let catalog = catalog_from_footer(same_schema(objects)?);
    let plan = lower(logical, objects, 1, config)?;
    let reads = scan_reads(config)?;
    Ok(node_groups(&plan)?.iter().all(|groups| {
        let sized = |limit| size_groups(groups, None, &catalog, reads, batch_rows, limit);
        matches!((sized(SCAN_BYTES_LIMIT), sized(usize::MAX)), (Ok(scan), Ok(bounds)) if scan == bounds)
    }))
}

/// The bytes a scan's combiner holds before it sends its groups on. Linear memory never
/// shrinks, so a flush's peak is the scan's: at 16 MiB, scans combining URLs ran out of memory
/// beside their pipes.
pub(crate) const COMBINER_BYTES: u64 = 4 * 1024 * 1024;

/// The scan task program for `source`, `node`'s scan of `plan`, or why the task cannot run it.
/// A job it cannot run fails here, before its graph is built.
fn scan_program(
    plan: &WcolPhysicalPlan,
    node: NodeId,
    source: ScanSource,
    catalog: &[CatalogColumn],
    batch_rows: u32,
) -> Result<ScanProgram, Refusal> {
    let (filter, output) = scan_output(&plan.operators, node, &source, COMBINER_BYTES)?;
    let program = ScanProgram {
        batch_rows,
        catalog: catalog.to_vec(),
        source,
        filter,
        output,
    };
    wcol_exec::tasks::scan::task::check(&program).map_err(Refusal::ScanTask)?;
    Ok(program)
}

/// The graph that runs `plan` over `objects`: the footer's answer, or its scans and what the
/// plan's shape runs after them. `columns` are its result columns, which an aggregate export
/// writes.
pub(crate) fn plan_graph(
    plan: &WcolPhysicalPlan,
    objects: &[(&str, &Plan)],
    batch_rows: u32,
    config: &PhysicalPlannerConfig,
    columns: &[ResultColumn],
) -> Result<ExecutionPlan, String> {
    if let Some(values) = plan.operators.iter().find_map(|op| match &op.kind {
        OpKind::MetadataAggregate { values, .. } => Some(values),
        _ => None,
    }) {
        return Ok(ExecutionPlan::Footer(row_frames(footer_row(values)?)?));
    }
    let programs = node_programs(plan, objects, batch_rows, config)?;
    graph(plan, programs, config, columns)
}

/// The graph that runs `programs`, `plan`'s scans, then what the plan's shape runs after them:
/// nothing for an unordered export, range workers for a sorted one, reducers and a finaliser
/// for an aggregate, a root for a row query.
fn graph(
    plan: &WcolPhysicalPlan,
    programs: Vec<NodeProgram>,
    config: &PhysicalPlannerConfig,
    columns: &[ResultColumn],
) -> Result<ExecutionPlan, String> {
    if plan_writes_parquet_parts(plan) {
        return build_parquet_parts(programs);
    }
    let catalog = programs
        .first()
        .map_or(&[][..], |scan| scan.program.catalog.as_slice());
    if let Some((keys, partitions)) = plan_range_exchange(plan) {
        // Each range worker sorts the rows its range holds, then writes them.
        let mut steps = crate::plan::coordinator_steps(plan);
        if !steps
            .iter()
            .any(|step| matches!(step, CoordinatorStep::Sort { .. }))
        {
            steps.push(CoordinatorStep::Sort(keys));
        }
        let parquet = parquet_step(plan, catalog)?;
        steps.push(parquet.ok_or("range-sort parquet export needs export steps")?);
        return build_range_sort_graph(programs, config, steps, partitions);
    }
    if plan
        .operators
        .iter()
        .any(|op| matches!(op.kind, OpKind::FinalAggregate { .. }))
    {
        let steps = match coordinator_parquet_rows(plan) {
            Some(rows) => export_steps(plan, columns, catalog, rows)?,
            None => finalize_steps(plan).ok_or("aggregate plan has no aggregate operator")??,
        };
        return if plan_hash(plan).is_some() {
            build_hash_graph(programs, plan, config, steps)
        } else {
            build_aggregate_graph(programs, plan, config, steps)
        };
    }
    let row_sink = plan.operators.iter().any(|op| {
        matches!(
            op.kind,
            OpKind::Sink {
                kind: SinkKind::Rows
            }
        )
    });
    if row_sink || coordinator_parquet_rows(plan).is_some() {
        let mut steps = crate::plan::coordinator_steps(plan);
        steps.extend(parquet_step(plan, catalog)?);
        let root = row_root_program(programs.len() as u32, steps);
        return build_row_graph(programs, root, config);
    }
    Err("plan has no aggregate, row sink or export".into())
}

/// The Parquet export a row query's root writes, when the plan exports one at the coordinator.
fn parquet_step(
    plan: &WcolPhysicalPlan,
    catalog: &[CatalogColumn],
) -> Result<Option<CoordinatorStep>, String> {
    coordinator_parquet_rows(plan)
        .map(|target_row_group_rows| {
            Ok(CoordinatorStep::Parquet {
                target_row_group_rows,
                columns: export_columns(plan, catalog)?,
            })
        })
        .transpose()
}

/// The scan program of each node of `plan` over `objects`, sized for the scanner.
pub(crate) fn node_programs(
    plan: &WcolPhysicalPlan,
    objects: &[(&str, &Plan)],
    batch_rows: u32,
    config: &PhysicalPlannerConfig,
) -> Result<Vec<NodeProgram>, String> {
    let mut catalog = catalog_from_footer(same_schema(objects)?);
    let row_id = row_id_column(catalog.len()).filter(|column| {
        plan.operators.iter().any(|op| match &op.kind {
            OpKind::Decode { groups } => groups.iter().any(|group| group.columns.contains(column)),
            _ => false,
        })
    });
    if row_id.is_some() {
        catalog.push(row_id_catalog_column());
    }
    let object_ids: Vec<&str> = objects.iter().map(|(id, _)| *id).collect();
    // Uncompressed bytes are the decode work; compressed sizes hide dense string columns.
    let uncompressed: std::collections::HashMap<(&str, u32, u32), u64> = objects
        .iter()
        .flat_map(|(id, footer)| {
            footer
                .chunks
                .iter()
                .map(move |chunk| ((*id, chunk.row_group, chunk.leaf), chunk.pages.uncompressed))
        })
        .collect();
    let scans = node_scans(plan, &object_ids, &|object, row_group, leaf| {
        uncompressed
            .get(&(object, row_group, leaf))
            .copied()
            .unwrap_or(0)
    })?;
    let reads = scan_reads(config)?;
    scans
        .into_iter()
        .map(|scan| {
            let node = scan.node;
            let sized = size_groups(
                &scan.groups,
                row_id,
                &catalog,
                reads,
                batch_rows,
                SCAN_BYTES_LIMIT,
            )
            .map_err(|err| format!("node {}: {err}", node.0))?;
            let work = (!scan.own_units.is_empty()).then(|| TaskWork {
                group: u32::from(scan.source),
                own_units: scan.own_units,
            });
            let source = ScanSource {
                source: scan.source,
                groups: scan.groups,
                row_id,
                scan: sized,
                claim_units: scan.claim_units,
            };
            let program = scan_program(plan, node, source, &catalog, batch_rows)
                .map_err(|refusal| refusal.to_string())?;
            let metrics = plan.metrics.nodes.iter().find(|m| m.node == node);
            Ok(NodeProgram {
                node,
                program,
                request_count: metrics.map_or(0, |m| m.request_count),
                fetched_bytes: metrics.map_or(0, |m| m.fetched_bytes),
                work,
            })
        })
        .collect()
}

/// The footer's answer as one row: aggregate `i`'s value is column `i`, as in a finaliser's
/// result row.
fn footer_row(values: &[i64]) -> Result<OwnedWcolBatch, String> {
    let mut row = OwnedWcolBatch::empty();
    for (column, &value) in values.iter().enumerate() {
        row.push_i64_column(column as u32, vec![value], vec![1]);
    }
    row.set_row_count(1).map_err(|err| err.to_string())?;
    Ok(row)
}

fn coordinator_parquet_rows(plan: &WcolPhysicalPlan) -> Option<u32> {
    plan.operators.iter().find_map(|op| match &op.kind {
        OpKind::Sink {
            kind:
                SinkKind::Parquet {
                    target_row_group_rows,
                    ..
                },
        } if op.node.is_none() => Some(*target_row_group_rows),
        _ => None,
    })
}

fn export_columns(
    plan: &WcolPhysicalPlan,
    catalog: &[CatalogColumn],
) -> Result<Vec<ExportColumn>, String> {
    let ids = plan
        .operators
        .iter()
        .find_map(|op| match &op.kind {
            OpKind::Project { columns } if op.node.is_none() => Some(columns.clone()),
            _ => None,
        })
        .or_else(|| {
            plan.operators.iter().find_map(|op| match &op.kind {
                OpKind::Decode { groups } => groups.first().map(|group| group.columns.clone()),
                _ => None,
            })
        })
        .ok_or_else(|| "parquet export has no output columns".to_string())?;
    export_columns_of(&ids, catalog)
}

/// The Parquet columns of catalog columns `ids`, in order, under their catalog names.
pub(crate) fn export_columns_of(
    ids: &[u32],
    catalog: &[CatalogColumn],
) -> Result<Vec<ExportColumn>, String> {
    ids.iter()
        .map(|id| {
            let column = catalog
                .get(*id as usize)
                .ok_or_else(|| format!("export column {id} is not in the catalog"))?;
            Ok(ExportColumn {
                name: column.name.clone(),
                optional: column.max_def > 0,
                physical: column.physical,
                type_length: column.type_length,
            })
        })
        .collect()
}

/// Wire form for hosts: the execution plan, then `u32`-length result columns. Input: `u32
/// batch_rows, u32 max_nodes, u32 max_row_groups (0 = all), str object_id, u64 file_size, bytes
/// footer, str sql` (strings and bytes are `u32` length + data).
pub fn plan_query_dispatch_wire(input: &[u8]) -> Result<Vec<u8>, String> {
    let mut cur = input;
    let batch_rows = take_u32(&mut cur)?;
    let max_nodes = take_u32(&mut cur)?;
    let max_row_groups = take_u32(&mut cur)?;
    let object_id =
        std::str::from_utf8(take_bytes(&mut cur)?).map_err(|_| "object id is not UTF-8")?;
    let file_size = take_u64(&mut cur)?;
    let footer_bytes = take_bytes(&mut cur)?;
    let sql = std::str::from_utf8(take_bytes(&mut cur)?).map_err(|_| "sql is not UTF-8")?;
    if !cur.is_empty() {
        return Err("trailing bytes after plan request".to_string());
    }
    let mut footer =
        plan_footer(footer_bytes, file_size).map_err(|err| format!("parquet footer: {err:?}"))?;
    if max_row_groups > 0 {
        // Plan over the first row groups only (tests and benchmarks on a prefix of a large file).
        footer
            .chunks
            .retain(|chunk| chunk.row_group < max_row_groups);
    }
    let config = PhysicalPlannerConfig::for_coordinator(max_nodes);
    let (exec, _, columns) = plan_query_job(
        sql,
        &[(object_id, &footer)],
        config.max_nodes,
        batch_rows,
        &config,
    )?;
    let mut out = crate::plan::encode_execution_plan_wire(&exec);
    // Trailer: `u32` length + result columns. Only the coordinator reads it, to print JSON.
    let columns = encode_result_columns(&columns);
    out.extend_from_slice(&(columns.len() as u32).to_le_bytes());
    out.extend_from_slice(&columns);
    Ok(out)
}
