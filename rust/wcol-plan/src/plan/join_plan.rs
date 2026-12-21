//! A JOIN's graph (`docs/hash-join-plan.md`, steps 1b and 2): each side's scans send the
//! columns the join reads by their key's hash to the join's tasks, which join each partition
//! and run the rest of the query over the joined rows through a scan's output stage, into the
//! shape a scan's rows would feed. An INNER JOIN builds its smaller side; a LEFT, SEMI or ANTI
//! JOIN its right side, and probes with the left, whose rows it keeps. Only the native host
//! runs a join's tasks.

use std::collections::BTreeSet;

use crate::plan::execution_graph::{build_join_graph, ExecutionPlan};
use crate::plan::logical::{Body, WcolLogicalPlan};
use crate::plan::physical_plan::{
    join_shape, join_task_count, row_id_column, CrossSlot, ParquetMetadataCatalog,
    PhysicalPlannerConfig, ScanPlan, Shape, WcolPhysicalPlan,
};
use crate::plan::query_dispatch::{
    computed_catalog_column, footer_columns, lower_rows, node_programs, row_id_catalog_column,
    shape_graph, sql_error, NodeProgram, Table, COMBINER_BYTES,
};
use crate::plan::result::result_columns;
use crate::plan::scans::scan_output;
use crate::plan::sql_parser::{
    break_ties_at_limit, plan_lowered_join, Column, JoinKind as Kind, JoinOn, Query, Reads,
    SelectItem,
};
use crate::plan::subquery::Sources;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_exec::program::compute::{ColumnExpr, Computed};
use wcol_exec::program::types::{NodeId, SortTarget, Window};
use wcol_exec::tasks::finalise::json::ResultColumn;
use wcol_exec::tasks::join::{JoinKind, JoinProgram, KeyPair, Renamed};
use wcol_exec::tasks::scan::program::scanner::ScannerSettings;
use wcol_exec::tasks::scan::program::{RowSend, Rows, ScanOutput, ScanProgram, ScanSource};
use wcol_parquet::Plan;
use wcol_predicate::{CmpOp, Literal, Predicate};

/// The graph of `query`, a JOIN of two of `sources`' tables, whose result columns
/// `written` names; its downstream's physical plan; and its result columns.
pub(crate) fn plan_join(
    query: &Query<'_>,
    written: &[SelectItem<'_>],
    sources: &Sources,
    batch_rows: u32,
    config: &PhysicalPlannerConfig,
) -> WcolResult<(ExecutionPlan, WcolPhysicalPlan, Vec<ResultColumn>)> {
    let Reads::Join(join) = &query.from else {
        return Err("a join's plan of a query of one table".into());
    };
    let (kind, sides) = (join.kind, join.sides);
    if config.cross_slot != CrossSlot::Thread {
        return Err(refused("a JOIN, which only the native host runs"));
    }
    let places = [sources.read(sides[0].0 .0)?, sources.read(sides[1].0 .0)?];
    let objects = places.clone().map(|places| sources.objects(places));
    let tables = [
        Table::new(sides[0].0 .0, &objects[0])?,
        Table::new(sides[1].0 .0, &objects[1])?,
    ];
    let columns: Vec<Column<'_>> = (sides.iter().zip(&objects))
        .flat_map(|((_, name), objects)| {
            let named = |column| Column {
                side: Some(name.0),
                ..column
            };
            footer_columns(objects[0].1).into_iter().map(named)
        })
        .collect();
    let (logical, output, on) = plan_lowered_join(query, written, &columns).map_err(sql_error)?;
    let logical = break_ties_at_limit(logical, &output).map_err(sql_error)?;
    let widths = tables.each_ref().map(|table| table.catalog.len() as u32);
    let split = split(&logical, &on, kind, widths, sides.map(|(table, _)| table.0))?;
    for (side, objects) in split.sides.iter().zip(&objects) {
        crate::plan::column_types::check_read(&side.columns, objects)?;
    }
    let bytes = [0, 1].map(|at| sent_bytes(&objects[at], &split.sides[at]));
    let rows = objects.each_ref().map(|objects| table_rows(objects));
    // The join holds its build side's rows: an INNER JOIN's smaller side, else the right,
    // whose rows match or not, while the left's are kept either way.
    let build = match kind {
        Kind::Inner => usize::from(bytes[1] < bytes[0]),
        Kind::Left | Kind::Semi | Kind::Anti => 1,
    };
    let probe = 1 - build;
    let tasks = join_task_count(bytes[build], rows[probe], &config.hash_aggregate);

    let mut catalog = [&tables[0].catalog[..], &tables[1].catalog[..]].concat();
    if kind == Kind::Left {
        // The right side's columns are NULL in a left row of no match.
        for column in &mut catalog[widths[0] as usize..] {
            column.max_def = column.max_def.max(1);
            column.null_free = false;
        }
    }
    catalog.push(row_id_catalog_column());
    for column in &logical.computed {
        let entry = computed_catalog_column(column, &catalog)?;
        catalog.push(entry);
    }
    let metadata = joined_metadata(&tables, widths);
    let joined = &split.joined;
    let (shape, group_bytes) = join_shape(joined, &metadata, tasks as usize, rows[probe], config)?;
    if matches!(
        shape,
        Shape::Parts { .. } | Shape::HashWindows { .. } | Shape::RangeSort { .. }
    ) {
        return Err(refused(
            "a JOIN whose rows are written as Parquet, or windowed or sorted by partition",
        ));
    }
    let plan = ScanPlan {
        shape,
        scans: Default::default(),
        columns: joined.columns.clone(),
        filter: joined.filter.clone(),
        computed: joined.computed.clone(),
        estimated_group_bytes: group_bytes,
    };
    let result = result_columns(&WcolPhysicalPlan::Scans(plan.clone()), &output)?;
    let lent: Vec<u32> = (joined.columns.iter().copied())
        .chain(joined.computed.iter().map(|column| column.id))
        .collect();
    let stage = scan_output(
        &plan.shape,
        &lent,
        &joined.computed,
        &catalog,
        COMBINER_BYTES,
    );
    let producers = (0..tasks)
        .map(|task| producer(task, batch_rows, &catalog, joined, stage.clone()))
        .collect();
    let exec = shape_graph(&plan, producers, config, &result)?;

    // Each side's scans, which share the memory of a table's scans.
    let mut side_scans = [Vec::new(), Vec::new()];
    for at in [build, probe] {
        let config = PhysicalPlannerConfig {
            max_nodes: sources.nodes(&places[at], config.max_nodes),
            scans_memory: config.scans_memory.map(|memory| memory / 2),
            parquet_row_group_rows: None,
            partition_columns: Vec::new(),
            ..config.clone()
        };
        let side = &split.sides[at];
        let planned = lower_rows(side, &tables[at], config.max_nodes, &config)?;
        let mut programs = node_programs(&planned, &tables[at], batch_rows, &config)?;
        for program in &mut programs {
            let sent = side
                .project()
                .ok_or("a join side's scan sends its columns")?;
            sent_by_key(
                program,
                sent,
                &split.hashed[at],
                tasks,
                places[at].start,
                at,
            )?;
        }
        side_scans[usize::from(at == probe)] = programs;
    }
    let ports = side_scans.each_ref().map(|scans| scans.len() as u32);
    let join = |scan: ScanProgram| JoinProgram {
        kind: match kind {
            Kind::Inner => JoinKind::Inner,
            Kind::Left => JoinKind::Left,
            Kind::Semi => JoinKind::Semi,
            Kind::Anti => JoinKind::Anti,
        },
        build_ports: ports[0],
        probe_ports: ports[1],
        sides: [split.renamed[build].clone(), split.renamed[probe].clone()],
        keys: (split.keys.iter())
            .map(|&(columns, null_safe)| KeyPair {
                build: columns[build],
                probe: columns[probe],
                null_safe,
            })
            .collect(),
        residual: split.residual.clone(),
        batch_rows: scan.batch_rows,
        catalog: scan.catalog,
        computed: scan.computed,
        filter: scan.filter,
        output: scan.output,
    };
    let exec = build_join_graph(exec, side_scans, join, config)?;
    Ok((exec, WcolPhysicalPlan::Scans(plan), result))
}

/// A JOIN's plan split where it runs.
struct Split {
    /// Each side's scan, in its own numbering: the predicates of its columns alone, its key's
    /// computed columns, and the columns it sends, its key first.
    sides: [WcolLogicalPlan; 2],
    /// Each part of the key: its column of each side, in the joined rows' numbering, and
    /// whether two NULLs are equal.
    keys: Vec<([u32; 2], bool)>,
    /// Each side's key parts, the columns its scan hashes, in its own numbering.
    hashed: [Vec<u32>; 2],
    /// The columns each side sends, in the joined rows' numbering.
    renamed: [Vec<Renamed>; 2],
    /// What a pair of equal keys must pass to match, of a join that keeps unmatched rows: its
    /// ON's predicates of both sides, or of the left side's alone but in a SEMI JOIN.
    residual: Vec<Predicate>,
    /// What the join's tasks run over the joined rows: the rest of the query.
    joined: WcolLogicalPlan,
}

/// Which side's columns a column of a join's plan is made of: none (a constant), one, or both.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Of {
    Neither,
    Side(usize),
    Both,
}

impl Of {
    fn and(self, other: Self) -> Self {
        match (self, other) {
            (Self::Neither, of) | (of, Self::Neither) => of,
            (Self::Side(a), Self::Side(b)) if a == b => Self::Side(a),
            _ => Self::Both,
        }
    }
}

/// `logical`, a query of the columns of two sides, tables `tables` `widths` wide, left then
/// right, joined by `kind` on `on`, split: its key, each equality of a column of each side
/// in its ON (or WHERE, of an INNER JOIN); each predicate of one side's column alone run by
/// that side's scan where it keeps the same rows (`pushed`); its ON's other predicates its
/// residual; the rest run over the joined rows.
fn split(
    logical: &WcolLogicalPlan,
    on: &JoinOn,
    kind: Kind,
    widths: [u32; 2],
    tables: [&str; 2],
) -> WcolResult<Split> {
    let base = widths[0] + widths[1];
    let computed = |id: u32| logical.computed.iter().find(|column| column.id == id);
    let mut of: Vec<(u32, Of)> = (0..base)
        .map(|id| (id, Of::Side(usize::from(id >= widths[0]))))
        .collect();
    for column in &logical.computed {
        let side = |id| {
            of.iter()
                .find(|(own, _)| *own == id)
                .map_or(Of::Both, |&(_, of)| of)
        };
        let side = column.expr.inputs().map(side).fold(Of::Neither, Of::and);
        of.push((column.id, side));
    }
    let of = |id: u32| {
        of.iter()
            .find(|(own, _)| *own == id)
            .map_or(Of::Both, |&(_, of)| of)
    };
    let pair = |predicate: &Predicate| {
        let Predicate::Compare {
            column,
            op: CmpOp::Eq,
            value: Literal::Int(1),
        } = *predicate
        else {
            return None;
        };
        let ColumnExpr::Compare {
            op: CmpOp::Eq,
            left,
            right,
        } = computed(column)?.expr
        else {
            return None;
        };
        match (of(left), of(right)) {
            (Of::Side(0), Of::Side(1)) => Some([left, right]),
            (Of::Side(1), Of::Side(0)) => Some([right, left]),
            _ => None,
        }
    };
    // An INNER JOIN's ON keeps rows as its WHERE does.
    let ons = match kind {
        Kind::Inner => [&on.predicates[..], &logical.filter[..]].concat(),
        Kind::Left | Kind::Semi | Kind::Anti => on.predicates.clone(),
    };
    let wheres = match kind {
        Kind::Inner => &[][..],
        Kind::Left | Kind::Semi | Kind::Anti => &logical.filter[..],
    };
    let oriented = |[a, b]: [u32; 2]| match of(a) {
        Of::Side(0) => [a, b],
        _ => [b, a],
    };
    let keys: Vec<([u32; 2], bool)> = (on.keys.iter())
        .map(|key| (oriented(key.columns), key.null_safe))
        .chain(ons.iter().filter_map(pair).map(|columns| (columns, false)))
        .collect();
    if keys.is_empty() {
        return Err(refused(
            "a JOIN but on an equality of a column of each side",
        ));
    }
    let key_columns: Vec<u32> = keys.iter().flat_map(|(columns, _)| *columns).collect();
    let mut side_filters = [Vec::new(), Vec::new()];
    let (mut residual, mut filter) = (Vec::new(), Vec::new());
    let ons = ons.iter().filter(|p| pair(p).is_none());
    let tagged = (ons.map(|p| (true, p))).chain(wheres.iter().map(|p| (false, p)));
    for (in_on, predicate) in tagged {
        let column = predicate.column();
        let alone = column < base && predicate.columns().all(|other| other == column);
        let side = match (alone, of(column)) {
            (true, Of::Side(side)) => Some(side),
            _ => None,
        };
        match (kind, in_on, side) {
            (Kind::Inner, _, Some(side)) => side_filters[side].push(predicate.clone()),
            (Kind::Inner, ..) => filter.push(predicate.clone()),
            // The right side's ON predicates choose which of its rows pair; a left row they
            // all fail keeps no pair, as a SEMI JOIN's left ON predicate would.
            (_, true, Some(1)) => side_filters[1].push(predicate.clone()),
            (Kind::Semi, true, Some(0)) => side_filters[0].push(predicate.clone()),
            (_, true, _) => residual.push(predicate.clone()),
            (_, false, Some(0)) => side_filters[0].push(predicate.clone()),
            (_, false, _) => filter.push(predicate.clone()),
        }
    }

    // What the joined rows need: the columns the rest of the query reads, and the inputs of
    // those it computes, but for the keys, which the sides compute.
    let mut used: BTreeSet<u32> = (filter.iter().flat_map(Predicate::columns))
        .chain(body_reads(logical))
        .collect();
    let closed = |used: &mut BTreeSet<u32>| {
        for column in logical.computed.iter().rev() {
            if used.contains(&column.id) && !key_columns.contains(&column.id) {
                used.extend(column.expr.inputs());
            }
        }
    };
    closed(&mut used);
    let right = |id: &u32| of(*id) != Of::Side(0) && of(*id) != Of::Neither;
    if matches!(kind, Kind::Semi | Kind::Anti) && used.iter().any(right) {
        return Err(refused(
            "a column of a SEMI or ANTI JOIN's right side after the join",
        ));
    }
    used.extend(residual.iter().flat_map(Predicate::columns));
    closed(&mut used);
    let joined_computed: Vec<Computed> = (logical.computed.iter())
        .filter(|column| used.contains(&column.id) && !key_columns.contains(&column.id))
        .cloned()
        .collect();
    let joined_columns: Vec<u32> = used.iter().copied().filter(|&id| id < base).collect();

    let mut sides = Vec::with_capacity(2);
    let mut renamed = [Vec::new(), Vec::new()];
    let mut hashed = [Vec::new(), Vec::new()];
    for side in 0..2 {
        let offset = if side == 0 { 0 } else { widths[0] };
        // The key's computed columns, its inputs' first.
        let side_keys: Vec<u32> = keys.iter().map(|(columns, _)| columns[side]).collect();
        let mut own: BTreeSet<u32> = side_keys.iter().copied().collect();
        for column in logical.computed.iter().rev() {
            if own.contains(&column.id) {
                own.extend(column.expr.inputs());
            }
        }
        let own_computed: Vec<&Computed> = (logical.computed.iter())
            .filter(|column| own.contains(&column.id))
            .collect();
        let local = |id: u32| match id < base {
            true => id - offset,
            false => {
                let at = own_computed.iter().position(|column| column.id == id);
                widths[side] + 1 + at.unwrap_or(usize::MAX) as u32
            }
        };
        let side_computed = (own_computed.iter())
            .map(|column| {
                let expr = (column.expr.renumbered(local))
                    .ok_or_else(|| refused("a JOIN key of a CASE of several columns"))?;
                Ok(Computed {
                    id: local(column.id),
                    expr,
                })
            })
            .collect::<WcolResult<Vec<_>>>()?;
        hashed[side] = side_keys.iter().map(|&id| local(id)).collect();
        let sent: Vec<u32> = (side_keys.iter().copied())
            .chain((joined_columns.iter().copied()).filter(|&id| of(id) == Of::Side(side)))
            .collect::<Vec<_>>();
        let mut sent_local: Vec<u32> = Vec::with_capacity(sent.len());
        for &id in &sent {
            if !sent_local.contains(&local(id)) {
                sent_local.push(local(id));
                renamed[side].push(Renamed {
                    from: local(id),
                    to: id,
                });
            }
        }
        let side_filter: Vec<Predicate> = (side_filters[side].iter())
            .map(|predicate| {
                let mut predicate = predicate.clone();
                predicate.set_column(local(predicate.column()));
                predicate
            })
            .collect();
        let mut read: Vec<u32> = (sent_local.iter().copied())
            .chain(side_filter.iter().map(Predicate::column))
            .chain((own.iter().copied()).filter(|&id| id < base).map(local))
            .filter(|&id| id < widths[side])
            .collect();
        read.sort_unstable();
        read.dedup();
        sides.push(WcolLogicalPlan {
            table: tables[side].to_string(),
            columns: read,
            computed: side_computed,
            filter: side_filter,
            body: Body::Rows {
                project: Some(sent_local),
                windows: Vec::new(),
            },
            sort: Vec::new(),
            limit: None,
        });
    }
    let joined = WcolLogicalPlan {
        table: String::new(),
        columns: joined_columns,
        computed: joined_computed,
        filter,
        ..logical.clone()
    };
    let [left, right] = <[WcolLogicalPlan; 2]>::try_from(sides).map_err(|_| "two sides")?;
    Ok(Split {
        sides: [left, right],
        keys,
        hashed,
        renamed,
        residual,
        joined,
    })
}

/// The columns `logical` reads after its filter: its projection (its columns without one) and
/// windows', or its keys and aggregates'; and those it sorts by.
fn body_reads(logical: &WcolLogicalPlan) -> Vec<u32> {
    let mut reads = Vec::new();
    match &logical.body {
        Body::Rows { project, windows } => {
            reads.extend(project.as_deref().unwrap_or(&logical.columns));
            reads.extend(windows.iter().flat_map(Window::inputs));
        }
        Body::Aggregate(aggregate) => {
            reads.extend(&aggregate.group_by);
            reads.extend(aggregate.aggregates.iter().filter_map(|agg| agg.column));
        }
    }
    reads.extend(logical.sort.iter().filter_map(|key| match key.target {
        SortTarget::Column(column) => Some(column),
        SortTarget::Aggregate(_) => None,
    }));
    reads
}

/// What a side's scan of `objects` sends, `side`: its columns' bytes once decompressed, and
/// eight bytes a row of each it computes.
fn sent_bytes(objects: &[(&str, &Plan)], side: &WcolLogicalPlan) -> u64 {
    let sent = side.project().unwrap_or(&[]);
    let computed = (side.computed.iter())
        .filter(|column| sent.contains(&column.id))
        .count() as u64;
    let rows = table_rows(objects);
    let chunks = objects.iter().flat_map(|(_, footer)| &footer.chunks);
    (chunks.filter(|chunk| sent.contains(&{ chunk.leaf })))
        .fold(rows.saturating_mul(8 * computed), |sum, chunk| {
            sum.saturating_add(chunk.pages.uncompressed)
        })
}

fn table_rows(objects: &[(&str, &Plan)]) -> u64 {
    objects.iter().map(|(_, footer)| footer.rows).sum()
}

/// The statistics of a join's columns, each side's after the other's, `widths` wide.
fn joined_metadata(tables: &[Table<'_>; 2], widths: [u32; 2]) -> ParquetMetadataCatalog {
    fn append<T: Clone>(to: &mut Vec<T>, from: &[T], width: u32, unknown: T) {
        let start = to.len();
        to.extend(from.iter().take(width as usize).cloned());
        to.resize(start + width as usize, unknown);
    }
    let mut out = ParquetMetadataCatalog::default();
    for (table, width) in tables.iter().zip(widths) {
        let from = &table.metadata;
        append(&mut out.leaf_physical, &from.leaf_physical, width, -1);
        append(
            &mut out.leaf_distinct_upper,
            &from.leaf_distinct_upper,
            width,
            None,
        );
        append(
            &mut out.leaf_dictionary_bytes,
            &from.leaf_dictionary_bytes,
            width,
            None,
        );
        append(&mut out.leaf_min_i64, &from.leaf_min_i64, width, None);
        append(&mut out.leaf_max_i64, &from.leaf_max_i64, width, None);
        append(&mut out.leaf_min_bytes, &from.leaf_min_bytes, width, None);
        append(&mut out.leaf_max_bytes, &from.leaf_max_bytes, width, None);
    }
    out.row_id = row_id_column((widths[0] + widths[1]) as usize);
    out
}

/// Join task `task`'s output stage, in a scan's program for the shape's graph builders to
/// place as they place a scan; [`build_join_graph`] makes it the join's program.
fn producer(
    task: u32,
    batch_rows: u32,
    catalog: &[wcol_data::catalog::CatalogColumn],
    joined: &WcolLogicalPlan,
    output: ScanOutput,
) -> NodeProgram {
    let source = ScanSource {
        source: 0,
        groups: Vec::new(),
        scan: ScannerSettings {
            page_bytes: 0,
            dictionary_bytes: 0,
            string_bytes: 0,
            window: 0,
            reads: 0,
            read_bytes: 0,
            gap_bytes: 0,
        },
        claim_units: Vec::new(),
    };
    NodeProgram {
        node: NodeId(task),
        program: ScanProgram {
            batch_rows,
            catalog: catalog.to_vec(),
            source,
            computed: joined.computed.clone(),
            filter: joined.filter.clone(),
            output,
        },
        request_count: 0,
        fetched_bytes: 0,
        work: None,
    }
}

/// `scan`, side `side`'s, sending `sent`, its key first, to `tasks` join tasks by the key's
/// hash, reading its objects where they stand among the job's, from `start`. Its units are
/// claimed apart from the other side's, which may read the same objects.
fn sent_by_key(
    scan: &mut NodeProgram,
    sent: &[u32],
    keys: &[u32],
    tasks: u32,
    start: usize,
    side: usize,
) -> WcolResult<()> {
    let ScanOutput::Rows(rows) = &mut scan.program.output else {
        return Err("a join side's scan sends rows".into());
    };
    *rows = Rows {
        columns: sent.to_vec(),
        top_k: None,
        send: RowSend::Hash {
            keys: keys.to_vec(),
            partitions: tasks,
        },
    };
    let start = u16::try_from(start).map_err(|_| "more than 65536 source objects")?;
    let source = scan.program.source.source.checked_add(start);
    scan.program.source.source = source.ok_or("more than 65536 source objects")?;
    if let Some(work) = &mut scan.work {
        work.group = ((side as u32) << 16) | (work.group + u32::from(start));
    }
    Ok(())
}

fn refused(why: &'static str) -> WcolError {
    WcolError::new(ErrorClass::Refused, why)
}

#[cfg(test)]
mod tests;
