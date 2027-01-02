//! SQL + a table's Parquet footers → the execution graph the coordinator runs: one scan program
//! per node slot and the tasks the plan's shape runs after them, or (for a footer-only count)
//! the finished answer. Placement, reads and the shape all come from [`lower_to_physical`].

use crate::plan::column_types::{check_read, is_read, narrowest, print};
use crate::plan::derived_keys::derive_keys;
use crate::plan::execution_graph::{
    build_aggregate_graph, build_hash_graph, build_hash_window_graph, build_parquet_parts,
    build_range_sort_graph, build_row_graph, row_root_program, ExecutionGraph, ExecutionPlan,
    TaskWork,
};
use crate::plan::logical::WcolLogicalPlan;
#[cfg(any(feature = "csv", feature = "native", feature = "vortex"))]
use crate::plan::physical_plan::lower_splits;
#[cfg(feature = "csv")]
use crate::plan::physical_plan::split_nodes;
use crate::plan::physical_plan::{
    lower_to_physical, Merge, ParquetMetadataCatalog, PhysicalPlannerConfig, ScanPlan, Shape, Sink,
    WcolPhysicalPlan,
};
use crate::plan::refusal::UNSUPPORTED;
use crate::plan::result::{
    export_tail, finalize_steps, result_columns, row_frames, row_sink, row_steps, window_root_rows,
    window_task_steps,
};
#[cfg(feature = "trino")]
use crate::plan::sql_parser::from_trino;
use crate::plan::sql_parser::{
    arrange, bind, break_ties_at_limit, check_names, name_unnested, parse_of, plan_lowered,
    set_clock, set_params, unnest, Column, Dialect, Names, NumberKind, Numbers, OutputItem,
    PlanError, Query, SelectItem, Sql, TableShape, Written,
};
use crate::plan::table_files::TableFiles;
use std::borrow::Cow;
use wcol_data::catalog::PhysicalType;
use wcol_data::catalog::{CatalogColumn, Logical};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::{OwnedColumn, OwnedWcolBatch};
use wcol_exec::program::compute::{ArithOp, CastTo, ColumnExpr, Computed, Ticks, Type};
use wcol_exec::program::result_columns::ResultColumn;
use wcol_exec::program::types::{GroupValue, NodeId, Num, Operand};
use wcol_exec::tasks::finalise::coordinator::{CoordinatorStep, TailProgram};
use wcol_exec::tasks::finalise::RowsInput;
use wcol_exec::tasks::reduce::aggregate_error;
use wcol_exec::tasks::scan::program::{ScanOutput, ScanProgram};
use wcol_parquet::footer_plan::Leaf;

mod scan_programs;
pub(crate) use scan_programs::{node_programs, scans_whole, COMBINER_BYTES};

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
    pub metadata: Cow<'a, ParquetMetadataCatalog>,
    pub catalog: Vec<CatalogColumn>,
    /// Where its first object stands among the sources of the job that reads it, which its
    /// scans read it from: planning numbers its objects from 0.
    pub first_source: usize,
}

impl<'a> Table<'a> {
    /// The table of `files`, which share one schema, the first of them `first_source` among its
    /// job's sources.
    pub fn new(files: TableFiles<'a>, first_source: usize) -> WcolResult<Self> {
        let metadata = Cow::Owned(files.statistics());
        Self::known(files, metadata, first_source)
    }

    /// [`Self::new`], where `metadata` is [`TableFiles::statistics`] of `files`.
    pub fn known(
        files: TableFiles<'a>,
        metadata: Cow<'a, ParquetMetadataCatalog>,
        first_source: usize,
    ) -> WcolResult<Self> {
        Ok(Self {
            catalog: files.catalog()?,
            metadata,
            files,
            first_source,
        })
    }
}

/// The catalog entry of a scan's row-id column (an INT64 with no nulls).
pub(crate) fn row_id_catalog_column() -> CatalogColumn {
    CatalogColumn {
        name: "__row_id".to_string(),
        physical: PhysicalType::Int64,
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
/// may be NULL anywhere, as a `TRY_CAST` may, and a `DATE_SUB` or a field where a date or
/// time it reads may be `infinite`. It has no logical type: what its integer means is
/// for its result column's print to say, as an answer and an export read it
/// ([`row_export`](super::result::row_export)). A looked-up column keeps its own file's types.
pub(crate) fn computed_catalog_column(
    computed: &Computed,
    catalog: &[CatalogColumn],
    infinite: impl Fn(u32, Ticks) -> bool,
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
    if let ColumnExpr::Found { of, column, .. } = expr {
        let found = (of.column(*column)).ok_or("a column that its lookup does not have")?;
        return Ok(CatalogColumn {
            null_free: found.present.is_none(),
            ..found.typed.clone()
        });
    }
    let int64 = row_id_catalog_column();
    let physical = match expr.ty() {
        Type::Text => PhysicalType::ByteArray,
        Type::Int => int64.physical,
        Type::Float => PhysicalType::Double,
    };
    let input = match expr {
        // The rows that find none are dropped before what they find is read.
        ColumnExpr::Place { .. } => None,
        expr => expr.input(),
    };
    let column = CatalogColumn {
        name: "__computed".to_string(),
        physical,
        type_length: 0,
        logical: Logical::None,
        ..input.map(read).transpose()?.cloned().unwrap_or(int64)
    };
    let may_be_null = match *expr {
        ColumnExpr::Case { .. }
        | ColumnExpr::Cast {
            to: CastTo::TryInt32 | CastTo::TryInt64 | CastTo::TryFloat | CastTo::TryDigits(_),
            ..
        }
        | ColumnExpr::Arith {
            op: ArithOp::Rem, ..
        }
        | ColumnExpr::Arith {
            of: Type::Float, ..
        } => true,
        ColumnExpr::Arith { left, right, .. }
        | ColumnExpr::Compare { left, right, .. }
        | ColumnExpr::Like {
            text: left,
            pattern: right,
        }
        | ColumnExpr::AddDays {
            column: left,
            days: right,
        } => read(left)?.may_be_null() || read(right)?.may_be_null(),
        ColumnExpr::DateSub {
            from, to, ticks, ..
        } => {
            let [from_ticks, to_ticks] = ticks;
            read(from)?.may_be_null()
                || read(to)?.may_be_null()
                || infinite(from, from_ticks)
                || infinite(to, to_ticks)
        }
        ColumnExpr::DatePart { column, ticks, .. } => {
            read(column)?.may_be_null() || infinite(column, ticks)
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

/// The graph of a query already planned, over `table`, the one it names; its physical plan; and its
/// result columns: each output name and the row-frame column of the graph's root that holds it.
pub(crate) fn plan_logical_job(
    planned: PlannedQuery,
    table: &Table<'_>,
    batch_rows: u32,
    config: &PhysicalPlannerConfig,
) -> WcolResult<(ExecutionPlan, WcolPhysicalPlan, Vec<ResultColumn>)> {
    let (plan, columns) = place_logical_job(planned, table, config)?;
    let exec = plan_graph(&plan, table, batch_rows, config, &columns)?;
    Ok((exec, plan, columns))
}

/// [`plan_logical_job`] up to its graph, which takes longest to build: its physical plan and its
/// result columns.
/// A LIMIT's ties are broken by the result columns ([`break_ties_at_limit`]), and keys the
/// other keys decide are computed after aggregation ([`derive_keys`]). A late read
/// (`late_rows`) picks its rows by the query's own keys, then by row id: tied rows go by file
/// position there, as the pick reads no printed column.
pub(crate) fn place_logical_job(
    (mut logical, output): PlannedQuery,
    table: &Table<'_>,
    config: &PhysicalPlannerConfig,
) -> WcolResult<(WcolPhysicalPlan, Vec<ResultColumn>)> {
    // The footer counts the rows of a client's one group, and does nothing else without a column.
    // Any other plan has a scan, whose scanner reads one.
    let one_group = logical.aggregate().is_some_and(|a| a.group_by.is_empty());
    let counted = one_group && logical.computed.is_empty() && config.sink.format().is_none();
    if logical.columns.is_empty() && !counted {
        logical.columns.extend(narrowest(&table.files)?);
    }
    check_read(&logical.columns, &table.files)?;
    let logical =
        break_ties_at_limit(logical, &output).map_err(|err| WcolError::from(err).context("sql"))?;
    let (logical, output) = derive_keys(logical, output, &table.metadata);
    let plan = lower(&logical, table, config)?;
    let columns = result_columns(&plan, &output)?;
    Ok((plan, columns))
}

/// `logical` placed over `table`.
pub(crate) fn lower(
    logical: &WcolLogicalPlan,
    table: &Table<'_>,
    config: &PhysicalPlannerConfig,
) -> WcolResult<WcolPhysicalPlan> {
    let metadata = &table.metadata;
    Ok(match &table.files {
        TableFiles::Parquet(_) => lower_to_physical(logical, metadata, config)?,
        #[cfg(feature = "csv")]
        TableFiles::Csv(csv) => WcolPhysicalPlan::Scans(lower_splits(
            logical,
            csv.splits(),
            metadata,
            &PhysicalPlannerConfig {
                max_nodes: split_nodes(logical, config.max_nodes),
                ..config.clone()
            },
        )?),
        #[cfg(feature = "native")]
        TableFiles::Held(held) => {
            WcolPhysicalPlan::Scans(lower_splits(logical, held.splits(), metadata, config)?)
        }
        #[cfg(feature = "vortex")]
        TableFiles::Vortex(vortex) => {
            let splits = vortex.splits(&logical.columns)?;
            WcolPhysicalPlan::Scans(lower_splits(logical, splits, metadata, config)?)
        }
    })
}

/// `logical`, a row query, placed as [`lower`] places it: the footer answers no row query.
pub(crate) fn lower_rows(
    logical: &WcolLogicalPlan,
    table: &Table<'_>,
    config: &PhysicalPlannerConfig,
) -> WcolResult<ScanPlan> {
    match lower(logical, table, config)? {
        WcolPhysicalPlan::Scans(plan) => Ok(plan),
        WcolPhysicalPlan::Footer { .. } => Err("a row query has no footer answer".into()),
    }
}

/// [`parse_arranged`], its joins, set operations and EXISTS rewritten ([`unnest`]); the names
/// the rewrites make up kept in `names`.
pub(crate) fn parse_sql<'s>(
    sql: Sql<'s>,
    tables: &[TableShape<'_>],
    names: &'s Names,
    graph_rows: Option<u64>,
) -> WcolResult<Written<'s>> {
    unnest(
        parse_arranged(sql, tables, names, graph_rows)?,
        tables,
        names,
    )
    .map_err(sql_error)
}

/// `sql`, of `tables`, parsed, of either dialect one tree, its columns named and joins ordered
/// ([`arrange`]).
pub(crate) fn parse_arranged<'s>(
    sql: Sql<'s>,
    tables: &[TableShape<'_>],
    names: &'s Names,
    graph_rows: Option<u64>,
) -> WcolResult<Written<'s>> {
    let params = bind(sql, names)?;
    let mut written = parse_of(sql.text, sql.home, tables, params, names)?;
    check_names(sql.text)?;
    // Trino names a column without an alias by its place.
    let named = (sql.dialect == Dialect::DuckDb).then_some(names);
    set_params(&mut written, named);
    set_clock(&mut written, tables, sql.now, named).map_err(sql_error)?;
    name_unnested(&mut written, names);
    match sql.dialect {
        Dialect::DuckDb => {}
        #[cfg(feature = "trino")]
        Dialect::Trino => from_trino(&mut written, sql.text, tables, names)
            .map_err(|err| sql_error(err).context("Trino's SQL may mean another thing here"))?,
    }
    arrange(&mut written, tables, names, graph_rows).map_err(sql_error)?;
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
pub(crate) type PlannedQuery = (WcolLogicalPlan, Vec<OutputItem>);

/// `query`, inlined, its SELECT list as `written`, planned against a table of columns `leaves`,
/// whose numbers are `numbers` ([`leaf_columns`]).
pub(crate) fn plan_inlined(
    query: Query<'_>,
    written: &[SelectItem<'_>],
    leaves: &[Leaf],
    numbers: &[Option<NumberKind>],
) -> WcolResult<PlannedQuery> {
    plan_lowered(query, written, &leaf_columns(leaves, numbers)).map_err(sql_error)
}

/// What the SQL frontend knows of a file's columns, `leaves`: of a step's, `numbers` too, what
/// DuckDB computes each as, for a file says of a DECIMAL held in a double only that it is one. A
/// file's own floats are FLOATs and DOUBLEs.
pub(crate) fn leaf_columns<'a>(
    leaves: &'a [Leaf],
    numbers: &[Option<NumberKind>],
) -> Vec<Column<'a>> {
    let number = |at: usize, leaf: &Leaf| {
        let known = numbers.get(at).copied().flatten();
        known.unwrap_or(match leaf.physical {
            PhysicalType::Float => NumberKind::Single,
            _ => NumberKind::Double,
        })
    };
    (leaves.iter().enumerate())
        .map(|(at, leaf)| Column {
            name: leaf.name.as_str(),
            kind: leaf.physical.kind(),
            numbers: Numbers::of(leaf.physical, number(at, leaf)),
            print: print(leaf.logical, leaf.physical),
            side: None,
            read: is_read(leaf),
        })
        .collect()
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
        WcolPhysicalPlan::Scans(plan) => {
            scan_graph(plan, table, batch_rows, config, columns).map(ExecutionPlan::Graph)
        }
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
) -> WcolResult<ExecutionGraph> {
    let programs = node_programs(plan, table, batch_rows, config, columns)?;
    shape_graph(plan, programs, config, columns)
}

/// The graph that runs what `plan`'s shape runs after its producers, `programs`: scans, or a
/// join's tasks in scans' place ([`crate::plan::join_plan`]).
pub(crate) fn shape_graph(
    plan: &ScanPlan,
    programs: Vec<NodeProgram>,
    config: &PhysicalPlannerConfig,
    columns: &[ResultColumn],
) -> WcolResult<ExecutionGraph> {
    match &plan.shape {
        Shape::Parts { .. } => build_parquet_parts(programs),
        // Each range worker sorts the rows its range holds, projects them, then writes them.
        Shape::RangeSort {
            sort,
            splits,
            project,
            format,
        } => {
            let sink = Sink::Parquet(*format);
            let project = root_project(sink, project, columns);
            let tail = TailProgram {
                steps: row_steps(&[], sort, None, project.as_deref()),
                sink: row_sink(sink, catalog(&programs), &[], columns)?,
            };
            build_range_sort_graph(programs, config, tail, splits.len() as u32 + 1)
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
                .filter(|project| sink.format().is_some() || !send_just(&programs, project));
            let steps = row_steps(windows, sort, *limit, project.as_deref());
            let tail = TailProgram {
                steps: fetched(*sink, steps),
                sink: row_sink(*sink, catalog(&programs), windows, columns)?,
            };
            let root = row_root_program(programs.len() as u32, RowsInput::PLAIN, tail);
            build_row_graph(programs, root, config)
        }
        // Each window task computes the windows of the partitions it holds, then a root orders,
        // limits, projects and sinks their rows.
        Shape::HashWindows {
            partitioning,
            windows,
            sort,
            limit,
            project,
            sink,
            writers,
        } => {
            let window = window_task_steps(windows, sort, *limit, project.as_deref());
            let project = root_project(*sink, project, columns);
            let project = project.as_deref();
            let rows = window_root_rows(windows, catalog(&programs))?;
            let steps = row_steps(&[], sort, *limit, project);
            let root = TailProgram {
                steps: fetched(*sink, steps),
                sink: row_sink(*sink, catalog(&programs), windows, columns)?,
            };
            let tasks = (partitioning.partitions, *writers);
            build_hash_window_graph(programs, config, window, (rows, root), tasks)
        }
        Shape::Gather(merge) => {
            let tail = merge_tail(merge, columns, catalog(&programs))?;
            build_aggregate_graph(programs, merge, config, tail)
        }
        Shape::Hash {
            keys,
            partitions,
            merge,
        } => {
            let tail = merge_tail(merge, columns, catalog(&programs))?;
            build_hash_graph(programs, *keys, *partitions, merge, config, tail)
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
pub(crate) fn root_project(
    sink: Sink,
    project: &Option<Vec<u32>>,
    columns: &[ResultColumn],
) -> Option<Vec<u32>> {
    match sink {
        Sink::Parquet { .. } => Some(columns.iter().map(|column| column.column).collect()),
        Sink::Rows { .. } => project.clone(),
    }
}

/// The catalog the scans read, with their row id and computed columns.
fn catalog(programs: &[NodeProgram]) -> &[CatalogColumn] {
    programs
        .first()
        .map_or(&[][..], |scan| scan.program.catalog.as_slice())
}

/// An aggregate finaliser's tail: its order and limit, into row frames or a Parquet file of
/// `columns`.
fn merge_tail(
    merge: &Merge,
    columns: &[ResultColumn],
    catalog: &[CatalogColumn],
) -> WcolResult<TailProgram> {
    match merge.sink {
        Sink::Rows { .. } => {
            let steps = fetched(merge.sink, finalize_steps(merge)?);
            Ok(TailProgram::rows(steps))
        }
        Sink::Parquet(format) => export_tail(merge, columns, catalog, format),
    }
}

/// `steps`, a root's, fetching no more rows than `sink` takes: one past a capped answer's cap,
/// by which its printer sees that the cap hid rows. A smaller SQL limit stays: each limit
/// fetches the lesser, after the query's own ORDER BY and OFFSET; steps without one gain one.
fn fetched(sink: Sink, mut steps: Vec<CoordinatorStep>) -> Vec<CoordinatorStep> {
    let Sink::Rows { cap: Some(cap) } = sink else {
        return steps;
    };
    let want = u64::from(cap.get()) + 1;
    let mut found = false;
    for step in steps.iter_mut() {
        if let CoordinatorStep::Limit { fetch, .. } = step {
            found = true;
            *fetch = Some(fetch.unwrap_or(want).min(want));
        }
    }
    if !found {
        steps.push(CoordinatorStep::Limit {
            skip: 0,
            fetch: Some(want),
        });
    }
    steps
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
            GroupValue::Apply(apply) => apply.eval(read).map_err(aggregate_error)?,
            _ => return Err(format!("a footer answer computes {value:?}").into()),
        };
        numbers.push(number);
    }
    let present = || vec![1; rows];
    let columns = (0..).zip(numbers).map(|(column, number)| match number {
        None => OwnedColumn::i64(column, vec![0; rows], vec![0; rows]),
        Some(Num::Float(value)) => OwnedColumn::f64(column, vec![value; rows], present()),
        Some(Num::Int(value)) => match i64::try_from(value) {
            Ok(value) => OwnedColumn::i64(column, vec![value; rows], present()),
            // Exact decimal text past `i64`, as a finaliser writes a sum that outgrew it.
            Err(_) => {
                let text = value.to_string().into_bytes();
                let offsets = (0..=rows).map(|row| (row * text.len()) as u32).collect();
                OwnedColumn::utf8(column, offsets, text.repeat(rows), present())
            }
        },
    });
    OwnedWcolBatch::of_columns(columns.collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The day is the same there, but the time has fewer digits.
    #[cfg(feature = "trino")]
    #[test]
    fn trino_reads_the_day_and_no_time() {
        let parsed = |text| {
            let sql = Sql {
                text,
                dialect: Dialect::Trino,
                home: &[],
                now: crate::plan::job::JobTime::of_micros(1_798_478_022_194_122),
                params: None,
            };
            let names = Names::default();
            parse_arranged(sql, &[], &names, None)
                .map(|query| query.select[0].alias.map(|name| name.0.to_owned()))
        };
        assert_eq!(
            parsed("SELECT CURRENT_DATE").unwrap().as_deref(),
            Some("_col0")
        );
        for time in [
            "SELECT CURRENT_TIMESTAMP",
            "SELECT now()",
            "SELECT LOCALTIMESTAMP",
        ] {
            assert!(parsed(time).is_err(), "{time}");
        }
    }

    /// It would read what a rewrite holds under that name. Another of `#` is a query's to write.
    #[test]
    fn a_name_the_rewrites_make_up_is_refused_in_a_query() {
        let parsed = |sql: &str| parse_arranged(sql.into(), &[], &Names::default(), None).map(drop);
        for name in [
            "#0", "#k0", "#K12", "#s1.2", "#side", "#between", "#high", "#v",
        ] {
            for sql in [
                format!("SELECT a AS \"{name}\" FROM t"),
                format!("SELECT a FROM t \"{name}\""),
                format!("WITH \"{name}\" AS (SELECT a FROM t) SELECT 1 FROM t"),
                format!("SELECT MAX(a) FROM t HAVING \"{name}\"(MAX(a), 1, 2) > 0"),
            ] {
                let refused = parsed(&sql).expect_err(&sql).to_string();
                assert!(refused.contains("which WCOL gives a column"), "{refused}");
            }
        }
        for name in ["#", "# of rows", "#chrom", "#id 1", "a#1", "k0"] {
            let sql = format!("SELECT a AS \"{name}\" FROM t");
            assert!(parsed(&sql).is_ok(), "{sql}");
        }
    }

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
        assert!(err.as_str().contains("does not fit in 128 bits"), "{err}");
    }

    #[test]
    fn a_capped_answers_root_caps_its_fetch() {
        let capped = Sink::Rows {
            cap: core::num::NonZeroU32::new(10),
        };
        let limit = |skip, fetch| CoordinatorStep::Limit {
            skip,
            fetch: Some(fetch),
        };
        assert_eq!(
            fetched(capped, vec![limit(3, 100)]),
            vec![limit(3, 11)],
            "one row past the cap"
        );
        assert_eq!(
            fetched(capped, vec![limit(3, 5)]),
            vec![limit(3, 5)],
            "a smaller SQL limit stays"
        );
        let project = CoordinatorStep::Project(vec![1, 0]);
        assert_eq!(
            fetched(capped, vec![project.clone()]),
            vec![project.clone(), limit(0, 11)]
        );
        // An answer without a cap, and a file, take every row.
        let format = wcol_exec::tasks::finalise::coordinator::ExportFormat::plain(8);
        for sink in [Sink::ROWS, Sink::Parquet(format)] {
            assert_eq!(fetched(sink, vec![project.clone()]), vec![project.clone()]);
        }
    }
}
