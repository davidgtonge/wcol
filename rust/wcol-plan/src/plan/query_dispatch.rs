//! SQL + a table's Parquet footers → the execution graph the coordinator runs: one scan program
//! per node slot and the tasks the plan's shape runs after them, or (for a footer-only count)
//! the finished answer. Placement, reads and the shape all come from [`lower_to_physical`].

use crate::plan::column_types::{check_read, narrowest, print};
use crate::plan::derived_keys::derive_keys;
use crate::plan::execution_graph::{
    build_aggregate_graph, build_hash_graph, build_hash_window_graph, build_parquet_parts,
    build_range_sort_graph, build_row_graph, row_root_program, ExecutionPlan, TaskWork,
};
use crate::plan::logical::WcolLogicalPlan;
#[cfg(feature = "csv")]
use crate::plan::physical_plan::lower_splits;
use crate::plan::physical_plan::{
    lower_to_physical, row_id_column, rows_kept, Merge, ParquetMetadataCatalog,
    PhysicalPlannerConfig, ScanPlan, Shape, Sink, WcolPhysicalPlan, WINDOW_BUFFERS,
};
use crate::plan::refusal::refused;
use crate::plan::refusal::Refusal;
use crate::plan::result::{
    export_steps, finalize_steps, result_columns, row_export, row_file, row_frames, row_steps,
    window_task_steps,
};
use crate::plan::scans::{best_units_first, node_scans, scan_output, top_k_ranges};
use crate::plan::sql_parser::{
    arrange, break_ties_at_limit, inline, parse_query, plan_lowered, unnest, Column, Names,
    NumberKind, OutputItem, PlanError, Query, SelectItem, TableShape, Written,
};
use crate::plan::table_files::TableFiles;
use wcol_data::catalog::{CatalogColumn, ColumnKind, Logical};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::OwnedWcolBatch;
use wcol_exec::program::compute::{ArithOp, ColumnExpr, Computed, Type};
use wcol_exec::program::result_columns::ResultColumn;
use wcol_exec::program::types::{GroupValue, NodeId, Num, Operand};
use wcol_exec::tasks::finalise::coordinator::CoordinatorStep;
use wcol_exec::tasks::reduce::aggregate_class;
#[cfg(feature = "csv")]
use wcol_exec::tasks::scan::program::csv;
use wcol_exec::tasks::scan::program::ingest::IngestGroup;
use wcol_exec::tasks::scan::program::scanner::{
    chunk_columns, groups_footer, size_scan, Dictionaries, Reads, ScannerSettings, Unscannable,
    SCAN_BYTES_LIMIT,
};
use wcol_exec::tasks::scan::program::{
    lent_columns, Keep, RowGroups, RowSend, ScanInput, ScanOutput, ScanProgram, ScanSource,
};
use wcol_exec::tasks::scan::task::task_bytes;
use wcol_exec::transport::port_budget::Slots;
use wcol_parquet::footer_plan::Leaf;
use wcol_parquet::Plan;

/// One worker slot's scan and the reads the plan expects it to make.
#[derive(Clone, Debug, PartialEq)]
pub struct NodeProgram {
    pub node: NodeId,
    pub program: ScanProgram,
    pub request_count: u32,
    pub fetched_bytes: u64,
    pub work: Option<TaskWork>,
}

/// A table's files and what planning reads of them, derived once and lent to every plan over
/// them: the physical planner's metadata and the tasks' catalog. A late read
/// plans a scan for each column group it tries; deriving both for each cost more than the
/// plans did.
pub(crate) struct Table<'a> {
    pub files: TableFiles<'a>,
    pub metadata: ParquetMetadataCatalog,
    pub catalog: Vec<CatalogColumn>,
}

impl<'a> Table<'a> {
    /// Table `name`, backed by `files`, which share one schema.
    pub fn new(name: &str, files: TableFiles<'a>) -> WcolResult<Self> {
        Ok(Self {
            catalog: files.catalog()?,
            metadata: files.statistics(name),
            files,
        })
    }
}

/// The catalog entry of a scan's row-id column (an INT64 with no nulls).
pub(crate) fn row_id_catalog_column() -> CatalogColumn {
    CatalogColumn {
        name: "__row_id".to_string(),
        kind: ColumnKind::Number,
        physical: wcol_parquet::physical_type::INT64,
        type_length: 0,
        logical: Logical::None,
        max_def: 0,
        max_rep: 0,
        null_free: true,
    }
}

/// The catalog entry of `computed`, after `catalog`'s: text a BYTE_ARRAY, floats a DOUBLE and
/// the rest INT64 ([`ColumnExpr::ty`]), NULL where its input is, so the reducer proves nothing
/// of it that its input's entry does not prove. Two numbers' arithmetic or comparison is NULL
/// where either may be; a `CASE`, a remainder (by zero) and a float's arithmetic (past f64)
/// may be NULL anywhere. It has no logical type: what its integer means is for its result
/// column's print to say, as an answer and an export read it
/// ([`row_export`](super::result::row_export)).
pub(crate) fn computed_catalog_column(
    computed: &Computed,
    catalog: &[CatalogColumn],
) -> WcolResult<CatalogColumn> {
    let read = |id: u32| {
        (catalog.get(id as usize)).ok_or_else(|| {
            WcolError::from(format!(
                "computed column {} reads no column {id}",
                computed.id
            ))
        })
    };
    let expr = &computed.expr;
    let int64 = row_id_catalog_column();
    let physical = match expr.ty() {
        Type::Text => wcol_parquet::physical_type::BYTE_ARRAY,
        Type::Int => int64.physical,
        Type::Float => wcol_parquet::physical_type::DOUBLE,
    };
    let column = CatalogColumn {
        name: "__computed".to_string(),
        kind: expr.kind(),
        physical,
        type_length: 0,
        logical: Logical::None,
        ..expr
            .input()
            .map(read)
            .transpose()?
            .cloned()
            .unwrap_or(int64)
    };
    let may_be_null = match *expr {
        ColumnExpr::Case { .. }
        | ColumnExpr::Arith {
            op: ArithOp::Rem, ..
        }
        | ColumnExpr::Arith {
            of: Type::Float, ..
        } => true,
        ColumnExpr::Arith { left, right, .. } | ColumnExpr::Compare { left, right, .. } => {
            read(left)?.may_be_null() || read(right)?.may_be_null()
        }
        ColumnExpr::Concat { ref parts } => (parts.iter()).try_fold(false, |any, &part| {
            Ok::<_, WcolError>(any || read(part)?.may_be_null())
        })?,
        _ => false,
    };
    Ok(match may_be_null {
        true => CatalogColumn {
            max_def: 1,
            null_free: false,
            ..column
        },
        false => column,
    })
}

/// Plan `sql` over one Parquet object for `node_count` slots.
pub fn plan_query_graph(
    sql: &str,
    object_id: &str,
    footer: &Plan,
    node_count: u32,
    batch_rows: u32,
    config: &PhysicalPlannerConfig,
) -> WcolResult<(ExecutionPlan, WcolPhysicalPlan)> {
    plan_query_job(sql, &[(object_id, footer)], node_count, batch_rows, config)
        .map(|(exec, plan, _)| (exec, plan))
}

/// [`plan_query_graph`] plus the result columns: each output name and the row-frame column
/// of the graph's root that holds it.
/// `objects` are one table's Parquet objects in job-source order (an object's index is its
/// ReadAt source). They share one schema; the first footer gives it to the SQL frontend.
/// A LIMIT's ties are broken by the result columns ([`break_ties_at_limit`]), and keys the
/// other keys decide are computed after aggregation ([`derive_keys`]). A late read
/// (`late_rows`) picks its rows by the query's own keys, then by row id: tied rows go by file
/// position there, as the pick reads no printed column.
pub fn plan_query_job(
    sql: &str,
    objects: &[(&str, &Plan)],
    node_count: u32,
    batch_rows: u32,
    config: &PhysicalPlannerConfig,
) -> WcolResult<(ExecutionPlan, WcolPhysicalPlan, Vec<ResultColumn>)> {
    let files = TableFiles::Parquet(objects.to_vec());
    let planned = plan_leaves(sql, files.leaves()?).map_err(|err| err.context("sql"))?;
    plan_logical_job(planned, files, node_count, batch_rows, config)
}

/// [`plan_query_job`] of a query already planned.
pub(crate) fn plan_logical_job(
    (mut logical, output): PlannedQuery,
    files: TableFiles<'_>,
    node_count: u32,
    batch_rows: u32,
    config: &PhysicalPlannerConfig,
) -> WcolResult<(ExecutionPlan, WcolPhysicalPlan, Vec<ResultColumn>)> {
    if node_count == 0 {
        return Err("query needs at least one node slot".into());
    }
    // The footer counts the rows of a client's one group, and does nothing else without a column.
    // Any other plan has a scan, whose scanner reads one.
    let one_group = logical.aggregate().is_some_and(|a| a.group_by.is_empty());
    let counted = one_group && logical.computed.is_empty() && config.parquet.is_none();
    if logical.columns.is_empty() && !counted {
        logical.columns.extend(narrowest(&files));
    }
    check_read(&logical.columns, &files)?;
    let logical =
        break_ties_at_limit(logical, &output).map_err(|err| WcolError::from(err).context("sql"))?;
    let table = Table::new(&logical.table, files)?;
    let (logical, output) = derive_keys(logical, output, &table.metadata);
    let plan = lower(&logical, &table, node_count, config)?;
    let columns = result_columns(&plan, &output)?;
    let exec = plan_graph(&plan, &table, batch_rows, config, &columns)?;
    Ok((exec, plan, columns))
}

/// `logical` placed on slots `0..node_count` over `table`.
pub(crate) fn lower(
    logical: &WcolLogicalPlan,
    table: &Table<'_>,
    node_count: u32,
    config: &PhysicalPlannerConfig,
) -> WcolResult<WcolPhysicalPlan> {
    let nodes: Vec<NodeId> = (0..node_count).map(NodeId).collect();
    let metadata = &table.metadata;
    Ok(match &table.files {
        TableFiles::Parquet(_) => lower_to_physical(logical, metadata, &nodes, config)?,
        #[cfg(feature = "csv")]
        TableFiles::Csv(csv) => WcolPhysicalPlan::Scans(lower_splits(
            logical,
            csv.splits(),
            metadata,
            &nodes,
            config,
        )?),
    })
}

/// `logical`, a row query, placed as [`lower`] places it: the footer answers no row query.
pub(crate) fn lower_rows(
    logical: &WcolLogicalPlan,
    table: &Table<'_>,
    node_count: u32,
    config: &PhysicalPlannerConfig,
) -> WcolResult<ScanPlan> {
    match lower(logical, table, node_count, config)? {
        WcolPhysicalPlan::Scans(plan) => Ok(plan),
        WcolPhysicalPlan::Footer { .. } => Err("a row query has no footer answer".into()),
    }
}

const UNSUPPORTED: &str = "sql is not supported by the planner";

/// [`parse_arranged`], its joins, set operations and EXISTS rewritten ([`unnest`]); the names
/// the rewrites make up kept in `names`.
pub(crate) fn parse_sql<'s>(
    sql: &'s str,
    tables: &[TableShape<'_>],
    names: &'s Names,
) -> WcolResult<Written<'s>> {
    unnest(parse_arranged(sql, tables, names)?, names).map_err(sql_error)
}

/// `sql`, of `tables`, parsed, its columns named and joins ordered ([`arrange`]).
pub(crate) fn parse_arranged<'s>(
    sql: &'s str,
    tables: &[TableShape<'_>],
    names: &'s Names,
) -> WcolResult<Written<'s>> {
    let mut written = parse_query(sql)
        .map_err(|err| refused(format!("{UNSUPPORTED}: {} at {}", err.msg, err.at)))?;
    arrange(&mut written, tables, names).map_err(sql_error)?;
    Ok(written)
}

/// A planning error as a job reports it: only what the planner does not run is unsupported; a
/// column the table lacks is the request's.
pub(crate) fn sql_error(err: PlanError) -> WcolError {
    let error = WcolError::from(err);
    match error.class() {
        ErrorClass::Refused => error.context(UNSUPPORTED),
        ErrorClass::BadInput | ErrorClass::Retryable | ErrorClass::Bug => error,
    }
}

/// What a query asks of its table, and its result columns.
pub type PlannedQuery = (WcolLogicalPlan, Vec<OutputItem>);

/// `sql`, none of whose nested queries runs first, planned against `footer`'s columns.
pub fn plan_sql(sql: &str, footer: &Plan) -> WcolResult<PlannedQuery> {
    plan_leaves(sql, &footer.leaves)
}

fn plan_leaves(sql: &str, leaves: &[Leaf]) -> WcolResult<PlannedQuery> {
    let names = Names::default();
    let (query, written) = inline(&parse_sql(sql, &[], &names)?, &[]).map_err(sql_error)?;
    plan_inlined(query, &written, leaves, &[])
}

/// [`plan_sql`] of `query`, inlined, its SELECT list as `written`, of a table of columns
/// `leaves`, whose numbers are `numbers` ([`leaf_columns`]).
pub(crate) fn plan_inlined(
    query: Query<'_>,
    written: &[SelectItem<'_>],
    leaves: &[Leaf],
    numbers: &[NumberKind],
) -> WcolResult<PlannedQuery> {
    plan_lowered(query, written, &leaf_columns(leaves, numbers)).map_err(sql_error)
}

/// What the SQL frontend knows of a file's columns, `leaves`: of a step's, `numbers` too, what
/// DuckDB computes each as, for a file says of a DECIMAL held in a double only that it is one. A
/// file's own doubles are DOUBLEs.
pub(crate) fn leaf_columns<'a>(leaves: &'a [Leaf], numbers: &[NumberKind]) -> Vec<Column<'a>> {
    let number = |at: usize| numbers.get(at).copied().unwrap_or(NumberKind::Double);
    (leaves.iter().enumerate())
        .map(|(at, leaf)| Column {
            name: leaf.name.as_str(),
            kind: if wcol_parquet::physical_type::is_bytes(leaf.physical) {
                ColumnKind::Text
            } else {
                ColumnKind::Number
            },
            integer: wcol_parquet::physical_type::is_integer(leaf.physical),
            narrow: leaf.physical == wcol_parquet::physical_type::INT32,
            float: wcol_parquet::physical_type::is_float(leaf.physical).then(|| number(at)),
            print: print(leaf.logical),
            side: None,
        })
        .collect()
}

/// The planner's fetch settings for a scan of `groups`, as the scanner takes them: its window,
/// split into a buffer for each column it reads and the reads ahead where the host reads
/// ahead so ([`PhysicalPlannerConfig::reads_ahead`]), at most [`WINDOW_BUFFERS`].
fn scan_reads(config: &PhysicalPlannerConfig, groups: &[IngestGroup]) -> Reads {
    // One buffer asks for no split: the window's own reads.
    let buffers =
        (config.reads_ahead).map_or(1, |ahead| chunk_columns(groups).len().saturating_add(ahead));
    Reads {
        window: u32::try_from(config.fetch_depth).unwrap_or(u32::MAX),
        read_bytes: config.max_request_bytes,
        gap_bytes: config.max_gap_bytes,
        buffers: buffers.min(WINDOW_BUFFERS) as u32,
    }
}

/// The scan of `groups`, holding its dictionaries as `held`, sized from their chunks in at
/// most `limit` bytes.
fn size_groups(
    groups: &[IngestGroup],
    row_id: Option<u32>,
    catalog: &[CatalogColumn],
    reads: Reads,
    batch_rows: u32,
    held: Dictionaries,
    limit: usize,
) -> Result<ScannerSettings, Unscannable> {
    let footer = groups_footer(groups, row_id, catalog)?;
    size_scan(&footer, reads, batch_rows as usize, held, limit)
}

/// Whether the scanner scans `logical`, a row query, in one pass with room for each page and
/// dictionary bound: whether one node scanning every row group it reads gets the footer's bounds
/// within the limit. A plan over more nodes needs no more on any node, and the node holding the row
/// group that needs the most needs as much. `false` too when the scanner cannot scan it, which
/// planning the scan reports.
pub(crate) fn scans_whole(
    logical: &WcolLogicalPlan,
    table: &Table<'_>,
    batch_rows: u32,
    config: &PhysicalPlannerConfig,
) -> WcolResult<bool> {
    let plan = lower_rows(logical, table, 1, config)?;
    // One pass returns rows, and a rows scan copies its dictionaries.
    let held = Dictionaries::Copied;
    let batch_rows = batch_kept(&plan, batch_rows);
    Ok(plan.scans.values().all(|scan| {
        let groups = &scan.groups;
        let reads = scan_reads(config, groups);
        let sized =
            |limit| size_groups(groups, None, &table.catalog, reads, batch_rows, held, limit);
        matches!((sized(SCAN_BYTES_LIMIT), sized(usize::MAX)), (Ok(scan), Ok(bounds)) if scan == bounds)
    }))
}

/// The bytes a scan's combiner holds before it sends its groups on. Linear memory never
/// shrinks, so a flush's peak is the scan's: at 16 MiB, scans combining URLs ran out of memory
/// beside their pipes.
pub(crate) const COMBINER_BYTES: u64 = 4 * 1024 * 1024;

/// Rows in the batches of `plan`'s scans, at most `most`: few where a scan ends after a few rows,
/// all of which pass, as it holds a batch of every column it reads.
fn batch_kept(plan: &ScanPlan, most: u32) -> u32 {
    const FEWEST: u64 = 1024;
    let keep = match &plan.shape {
        Shape::Rows {
            windows,
            sort,
            limit,
            ..
        } if plan.filter.is_empty() => rows_kept(windows, sort, *limit),
        _ => Keep::All,
    };
    match keep {
        Keep::Any(n) => u32::try_from(n.max(FEWEST)).map_or(most, |rows| rows.min(most)),
        Keep::All | Keep::Top(_) => most,
    }
}

/// The scan task program for `source`, `node`'s scan of `plan`, or why the task cannot run it.
/// A job it cannot run fails here, before its graph is built. A scanner is sized here
/// ([`size_scanner`]): its output says how it holds its dictionaries, and the output reads the
/// source's columns.
#[allow(clippy::too_many_arguments)]
fn scan_program(
    plan: &ScanPlan,
    node: NodeId,
    source: ScanSource,
    computed: &[Computed],
    catalog: &[CatalogColumn],
    batch_rows: u32,
    config: &PhysicalPlannerConfig,
    memory: Option<usize>,
) -> WcolResult<ScanProgram> {
    let lent = lent_columns(source.input.columns(), computed);
    let output = scan_output(&plan.shape, &lent, computed, catalog, COMBINER_BYTES)?;
    let batch_rows = batch_kept(plan, batch_rows);
    let mut program = ScanProgram {
        batch_rows,
        catalog: catalog.to_vec(),
        source,
        computed: computed.to_vec(),
        filter: plan.filter.clone(),
        output,
    };
    let scan = match &program.source.input {
        ScanInput::Parquet(parquet) => size_scanner(&program, &parquet.groups, config, memory),
        #[cfg(feature = "csv")]
        ScanInput::Csv(input) => {
            program.batch_rows = csv::batch_rows(input.columns.len(), batch_rows);
            Ok(ScannerSettings::default())
        }
    };
    let scan = scan.map_err(|err| {
        // The planner sized the scan from footers it checked: what is left is what the scanner
        // cannot scan.
        let class = match err {
            Unscannable::Scanner(_) | Unscannable::TooLarge { .. } | Unscannable::TooFar { .. } => {
                ErrorClass::Refused
            }
            Unscannable::MissingChunk { .. }
            | Unscannable::UnknownColumn(_)
            | Unscannable::Footer(_) => ErrorClass::Bug,
        };
        WcolError::new(class, format!("node {}: {err}", node.0))
    })?;
    if let Some(parquet) = program.source.input.parquet_mut() {
        parquet.scan = scan;
    }
    wcol_exec::tasks::scan::task::check(&program).map_err(Refusal::ScanTask)?;
    Ok(program)
}

/// The settings of `program`'s scanner of `groups`: it holds at most [`SCAN_BYTES_LIMIT`], or
/// less if the scan's floor must fit `memory` ([`fit_scan`]), its read window shrinking with its
/// limit.
fn size_scanner(
    program: &ScanProgram,
    groups: &[IngestGroup],
    config: &PhysicalPlannerConfig,
    memory: Option<usize>,
) -> Result<ScannerSettings, Unscannable> {
    let reads = scan_reads(config, groups);
    let size = |limit: usize| {
        // At most the window given, so it fits in a u32.
        let window = (reads.window as usize * limit / SCAN_BYTES_LIMIT).max(1) as u32;
        size_groups(
            groups,
            program.row_id(),
            &program.catalog,
            Reads { window, ..reads },
            program.batch_rows,
            program.output.dictionaries(),
            limit,
        )
    };
    let limit = memory.map_or(SCAN_BYTES_LIMIT, |memory| {
        fit_scan(memory, |limit| {
            let mut sized = program.clone();
            sized.source.input.parquet_mut()?.scan = size(limit).ok()?;
            Some(scan_floor(&sized))
        })
    });
    size(limit)
}

/// The floor a host reserves for `program` ([`task_bytes`]), or `usize::MAX` if that is past
/// counting.
fn scan_floor(program: &ScanProgram) -> usize {
    // A host reserves a slot for each of the scan's outputs.
    let outputs = match &program.output {
        ScanOutput::Combine(combines) => combines.iter().map(|c| c.partitions as usize).sum(),
        ScanOutput::Rows(_) => 1,
    };
    task_bytes(program, Slots::for_ports(0, outputs), outputs).unwrap_or(usize::MAX)
}

/// The largest scanner limit, in whole MiB up to [`SCAN_BYTES_LIMIT`], at which a scan's
/// `floor` is within `memory`. A limit the scanner cannot scan within (`None`) counts as
/// fitting, as a floor only grows with its limit. If none fits, the scanner keeps its own
/// limit, and the host refuses the floors.
fn fit_scan(memory: usize, floor: impl Fn(usize) -> Option<usize>) -> usize {
    const MIB: usize = 1 << 20;
    let fits = |mib: usize| floor(mib * MIB).is_none_or(|floor| floor <= memory);
    let most = SCAN_BYTES_LIMIT / MIB;
    if fits(most) {
        return SCAN_BYTES_LIMIT;
    }
    // `fits(low)` (a limit of nothing scans nothing) and not `fits(high)`.
    let (mut low, mut high) = (0, most);
    while high - low > 1 {
        let mid = low + (high - low) / 2;
        if fits(mid) {
            low = mid;
        } else {
            high = mid;
        }
    }
    match low {
        0 => SCAN_BYTES_LIMIT,
        mib => mib * MIB,
    }
}

/// The graph that runs `plan` over `table`: the footer's answer, or its [`scan_graph`].
/// `columns` are its result columns, which an aggregate export writes.
fn plan_graph(
    plan: &WcolPhysicalPlan,
    table: &Table<'_>,
    batch_rows: u32,
    config: &PhysicalPlannerConfig,
    columns: &[ResultColumn],
) -> WcolResult<ExecutionPlan> {
    match plan {
        WcolPhysicalPlan::Footer {
            values,
            computed,
            limit,
        } => {
            // The aggregate's one row, unless its limit drops it.
            let rows = limit.map_or(1, |limit| limit.kept(1)) as usize;
            Ok(ExecutionPlan::Footer(row_frames(footer_rows(
                values, computed, rows,
            )?)?))
        }
        WcolPhysicalPlan::Scans(plan) => scan_graph(plan, table, batch_rows, config, columns),
    }
}

/// The graph that runs `plan`'s scans over `table`, then what its shape runs after them:
/// nothing for an unordered export, range workers for a sorted one, reducers and a finaliser
/// for an aggregate, a root for a row query. `columns` are its result columns, which an
/// aggregate export writes.
pub(crate) fn scan_graph(
    plan: &ScanPlan,
    table: &Table<'_>,
    batch_rows: u32,
    config: &PhysicalPlannerConfig,
    columns: &[ResultColumn],
) -> WcolResult<ExecutionPlan> {
    let programs = node_programs(plan, table, batch_rows, config)?;
    shape_graph(plan, programs, config, columns)
}

/// The graph that runs what `plan`'s shape runs after its producers, `programs`: scans, or a
/// join's tasks in scans' place ([`crate::plan::join_plan`]).
pub(crate) fn shape_graph(
    plan: &ScanPlan,
    mut programs: Vec<NodeProgram>,
    config: &PhysicalPlannerConfig,
    columns: &[ResultColumn],
) -> WcolResult<ExecutionPlan> {
    match &plan.shape {
        Shape::Parts { .. } => {
            for scan in &mut programs {
                part_columns(&mut scan.program, columns)?;
            }
            build_parquet_parts(programs)
        }
        // Each range worker sorts the rows its range holds, projects them, then writes them.
        Shape::RangeSort {
            sort,
            splits,
            project,
            format,
        } => {
            let sink = Sink::Parquet(*format);
            let project = root_project(sink, project, columns);
            let file = row_file(sink, catalog(&programs), &[], columns)?;
            let steps = row_steps(&[], sort, None, project.as_deref(), file);
            build_range_sort_graph(programs, config, steps, splits.len() as u32 + 1)
        }
        Shape::Rows {
            windows,
            sort,
            limit,
            project,
            sink,
        } => {
            // An answer's reader finds each column by its id, so rows that hold just those it has
            // need no projection, and with no other step their frames pass on whole.
            let project = root_project(*sink, project, columns)
                .filter(|project| *sink != Sink::Rows || !send_just(&programs, project));
            let file = row_file(*sink, catalog(&programs), windows, columns)?;
            let steps = row_steps(windows, sort, *limit, project.as_deref(), file);
            let root = row_root_program(programs.len() as u32, steps);
            build_row_graph(programs, root, config)
        }
        // Each window task computes the windows of the partitions it holds, then the root
        // orders, limits, projects and sinks their rows.
        Shape::HashWindows {
            partitioning,
            windows,
            sort,
            limit,
            project,
            sink,
        } => {
            let window = window_task_steps(windows, sort, *limit, project.as_deref());
            let project = root_project(*sink, project, columns);
            let file = row_file(*sink, catalog(&programs), windows, columns)?;
            let root = row_steps(&[], sort, *limit, project.as_deref(), file);
            build_hash_window_graph(programs, config, window, root, partitioning.partitions)
        }
        Shape::Gather(merge) => {
            let steps = merge_steps(merge, columns, catalog(&programs))?;
            build_aggregate_graph(programs, merge, config, steps)
        }
        Shape::Hash {
            partitioning,
            merge,
        } => {
            let steps = merge_steps(merge, columns, catalog(&programs))?;
            let keys = partitioning.partial_keys(&merge.aggregate.group_by);
            build_hash_graph(
                programs,
                keys,
                partitioning.partitions,
                merge,
                config,
                steps,
            )
        }
    }
}

/// Whether every one of `programs` sends rows of just `columns`, in any order.
fn send_just(programs: &[NodeProgram], columns: &[u32]) -> bool {
    programs.iter().all(|node| match &node.program.output {
        ScanOutput::Rows(rows) => {
            rows.columns.iter().all(|column| columns.contains(column))
                && columns.iter().all(|column| rows.columns.contains(column))
        }
        ScanOutput::Combine(_) => false,
    })
}

/// What a row query's root projects its rows to, in the order of `columns`: a file has every
/// result column, though two be one column of the rows, which an answer holds once.
fn root_project(
    sink: Sink,
    project: &Option<Vec<u32>>,
    columns: &[ResultColumn],
) -> Option<Vec<u32>> {
    match sink {
        Sink::Parquet { .. } => Some(columns.iter().map(|column| column.column).collect()),
        Sink::Rows => project.clone(),
    }
}

/// `program`, a scan that writes its rows as Parquet, writing the result columns `columns`.
fn part_columns(program: &mut ScanProgram, columns: &[ResultColumn]) -> WcolResult<()> {
    let ScanOutput::Rows(rows) = &mut program.output else {
        return Ok(());
    };
    if let RowSend::Parquet { columns: file, .. } = &mut rows.send {
        rows.columns = columns.iter().map(|column| column.column).collect();
        *file = row_export(&program.catalog, &[], columns)?;
    }
    Ok(())
}

/// The catalog the scans read, with their row id and computed columns.
fn catalog(programs: &[NodeProgram]) -> &[CatalogColumn] {
    programs
        .first()
        .map_or(&[][..], |scan| scan.program.catalog.as_slice())
}

/// An aggregate finaliser's steps: its order and limit, then any Parquet file of `columns` it
/// writes.
fn merge_steps(
    merge: &Merge,
    columns: &[ResultColumn],
    catalog: &[CatalogColumn],
) -> WcolResult<Vec<CoordinatorStep>> {
    match merge.sink {
        Sink::Rows => Ok(finalize_steps(merge)?),
        Sink::Parquet(format) => export_steps(merge, columns, catalog, format),
    }
}

/// The scan program of each node of `plan` over `table`, sized for the scanner.
pub(crate) fn node_programs(
    plan: &ScanPlan,
    table: &Table<'_>,
    batch_rows: u32,
    config: &PhysicalPlannerConfig,
) -> WcolResult<Vec<NodeProgram>> {
    let objects = table.files.objects();
    let mut catalog = table.catalog.clone();
    let row_id = row_id_column(catalog.len()).filter(|column| plan.columns.contains(column));
    // Computed columns are numbered after the row id, which keeps its place without them.
    if row_id.is_some() || !plan.computed.is_empty() {
        catalog.push(row_id_catalog_column());
    }
    for column in &plan.computed {
        let entry = computed_catalog_column(column, &catalog)?;
        catalog.push(entry);
    }
    let computed: Vec<Computed> = row_id
        .map(|id| Computed {
            id,
            expr: ColumnExpr::RowId,
        })
        .into_iter()
        .chain(plan.computed.iter().cloned())
        .collect();
    // Uncompressed bytes are the decode work; compressed sizes hide dense string columns. Found
    // by search, as a footer's chunks are in row group and leaf order: only the scanned chunks
    // are looked up, where a map of every chunk took most of a small query's plan.
    let scans = node_scans(&plan.scans, &|source, row_group, leaf| {
        let Some((_, footer)) = objects.get(usize::from(source)) else {
            return 0;
        };
        footer
            .chunks
            .binary_search_by_key(&(row_group, leaf), |chunk| (chunk.row_group, chunk.leaf))
            .map_or(0, |at| footer.chunks[at].pages.uncompressed)
    })?;
    let memory = match plan.shape {
        Shape::Parts { .. } => config.row_scan_memory(),
        _ => config
            .scans_memory
            .map(|memory| memory / scans.len().max(1)),
    };
    scans
        .into_iter()
        .map(|scan| {
            let node = scan.node;
            let mut own_units = scan.own_units;
            let source = ScanSource {
                input: match &table.files {
                    // Unsized until `scan_program` decides the scan's output.
                    TableFiles::Parquet(_) => ScanInput::Parquet(RowGroups {
                        groups: scan.groups,
                        scan: ScannerSettings::default(),
                    }),
                    #[cfg(feature = "csv")]
                    TableFiles::Csv(csv) => ScanInput::Csv(csv.input(&plan.columns)),
                },
                claim_units: scan.claim_units,
            };
            let mut program = scan_program(
                plan, node, source, &computed, &catalog, batch_rows, config, memory,
            )?;
            let table_objects = table.metadata.tables.first();
            top_k_ranges(
                &mut program,
                table_objects.map_or(&[], |table| &table.objects),
            );
            best_units_first(&mut own_units, &program);
            // Units are of one object, whose scans share them.
            let source = program.source.input.source();
            let work = source
                .filter(|_| !own_units.is_empty())
                .map(|source| TaskWork {
                    group: u32::from(source),
                    own_units,
                });
            Ok(NodeProgram {
                node,
                program,
                request_count: scan.request_count,
                fetched_bytes: scan.fetched_bytes,
                work,
            })
        })
        .collect()
}

/// The footer's answer as `rows` rows, its one or none: aggregate `i`'s value is column `i`, then
/// the values `computed` from them, as in a finaliser's result row.
fn footer_rows(values: &[i64], computed: &[GroupValue], rows: usize) -> WcolResult<OwnedWcolBatch> {
    let mut numbers: Vec<Option<Num>> = values.iter().map(|&v| Some(Num::Int(v.into()))).collect();
    for value in computed {
        let read = |operand| match operand {
            Operand::Aggregate(at) => numbers.get(at as usize).copied().flatten(),
            Operand::Computed(at) => numbers.get(values.len() + at as usize).copied().flatten(),
            Operand::Key(_) | Operand::Int(_) | Operand::Float(_) => None,
        };
        let number = match value {
            GroupValue::Constant(value) => Some(Num::Int((*value).into())),
            // Classed as a finaliser's is, which computes the same of a table that is scanned.
            GroupValue::Apply(apply) => apply
                .eval(read)
                .map_err(|err| WcolError::new(aggregate_class(&err), format!("{err:?}")))?,
            _ => return Err(format!("a footer answer computes {value:?}").into()),
        };
        numbers.push(number);
    }
    let mut batch = OwnedWcolBatch::empty();
    for (column, number) in (0..).zip(numbers) {
        match number {
            None => batch.push_i64_column(column, vec![0; rows], vec![0; rows]),
            Some(Num::Float(value)) => {
                batch.push_f64_column(column, vec![value; rows], vec![1; rows])
            }
            Some(Num::Int(value)) => match i64::try_from(value) {
                Ok(value) => batch.push_i64_column(column, vec![value; rows], vec![1; rows]),
                // Exact decimal text past `i64`, as a finaliser writes a sum that outgrew it.
                Err(_) => {
                    let text = value.to_string().into_bytes();
                    let offsets = (0..=rows).map(|row| (row * text.len()) as u32).collect();
                    batch.push_utf8_column(column, offsets, text.repeat(rows), vec![1; rows]);
                }
            },
        }
    }
    batch.set_row_count(rows)?;
    Ok(batch)
}

#[cfg(test)]
mod tests {
    use super::*;
    use wcol_exec::tasks::scan::program::ingest::IngestGroupChunk;

    const MIB: usize = 1 << 20;

    /// As a finaliser classes it: the query's own arithmetic on its table's values.
    #[test]
    fn a_footer_answer_past_i128_is_bad_input() {
        use wcol_exec::program::types::{Apply, ValueOp};
        let times = |left, right| {
            GroupValue::Apply(Apply {
                op: ValueOp::Mul,
                left,
                right,
            })
        };
        let squared = times(Operand::Aggregate(0), Operand::Aggregate(0));
        let cubed = times(Operand::Computed(0), Operand::Aggregate(0));
        assert!(footer_rows(&[i64::MAX], &[squared], 1).is_ok());
        let err = footer_rows(&[i64::MAX], &[squared, cubed], 1)
            .err()
            .expect("an overflow");
        assert_eq!(err.class(), ErrorClass::BadInput);
        assert_eq!(err.as_str(), "Overflow");
    }

    #[test]
    fn a_scan_keeps_the_largest_limit_whose_floor_fits() {
        // A floor of its limit and 10 MiB besides fits 40 MiB at 30.
        assert_eq!(fit_scan(40 * MIB, |limit| Some(limit + 10 * MIB)), 30 * MIB);
        // Its own limit, when that fits.
        assert_eq!(fit_scan(usize::MAX, Some), SCAN_BYTES_LIMIT);
        // Limits the scanner cannot scan within fit: 20 MiB is the largest of twice its limit.
        let floor = |limit: usize| (limit >= 5 * MIB).then_some(2 * limit);
        assert_eq!(fit_scan(40 * MIB, floor), 20 * MIB);
        // None fits: its own limit, for the host to refuse.
        assert_eq!(fit_scan(MIB, |limit| Some(limit + MIB)), SCAN_BYTES_LIMIT);
    }

    /// A scan's window holds `fetch_depth` reads' bytes, split into a buffer for each column it
    /// reads and the reads ahead: on the native host two reads, on R2 eight.
    #[test]
    fn a_scan_splits_its_window_into_a_buffer_a_column_and_its_reads_ahead() {
        let chunk = |column| IngestGroupChunk {
            column,
            offset: 0,
            codec: 0,
            length: 1,
            dict_encoded: false,
            uncompressed: 1,
            encodings: None,
            dictionary_bytes: None,
            int_range: None,
        };
        let window = |columns: u32, fetch_depth, reads_ahead| {
            let groups = [IngestGroup {
                source: 0,
                row_group: 0,
                rows: 1,
                chunks: (0..columns).map(chunk).collect(),
                deleted: Default::default(),
            }];
            let config = PhysicalPlannerConfig {
                fetch_depth,
                reads_ahead,
                ..PhysicalPlannerConfig::default()
            };
            let reads = scan_reads(&config, &groups);
            (reads.window, reads.buffers)
        };
        // Native: two reads' bytes, in a buffer a column and one ahead.
        assert_eq!(window(1, 2, Some(1)), (2, 2));
        assert_eq!(window(3, 2, Some(1)), (2, 4));
        assert_eq!(window(105, 2, Some(1)), (2, 8));
        // R2, and a read-back: the window's own reads, unsplit.
        assert_eq!((window(1, 8, None), window(105, 8, None)), ((8, 1), (8, 1)));
        assert_eq!(window(105, 2, None), (2, 1));
    }
}
