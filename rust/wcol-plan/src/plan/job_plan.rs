//! Plan a `POST /jobs` request (see `docs/job-api.md`) on the coordinator.
//!
//! The host asks [`job_sources`] which objects to read footers from, fetches them, and calls
//! [`plan_next`]. A `json` or `parquet` job becomes one execution graph: its root prints rows,
//! or every task (or the root) writes a Parquet object. No SQL reaches a node. Some jobs run
//! steps first, graphs whose root rows the host hands back to it for the next.

mod export;
#[cfg(feature = "kmeans")]
mod model;
mod tables;
mod wire;

pub(crate) use wire::take_footers;
pub(crate) use wire::{concat_program_wire, plan_job_wire};
#[cfg(feature = "iceberg")]
pub(crate) use wire::{take_byte_list, take_job, take_u32};

use crate::plan::refusal::{bad_input, refused};
use core::num::NonZeroU32;
use export::plan_export;
pub(crate) use export::table_format;
#[cfg(feature = "kmeans")]
use model::plan_model;
use tables::job_tables;
pub use tables::table_statistics;

#[cfg(feature = "native")]
use crate::plan::column_types::stored_type;
use crate::plan::execution_graph::{write_json_at_root, ExecutionPlan};
use crate::plan::fingerprint_keys::{fingerprint_query, has_row_ids, top_counts};
use crate::plan::iceberg_append::AppendTarget;
use crate::plan::iceberg_table::IcebergTable;
use crate::plan::job::{
    parse_job, ExportTo, Host, Job, JobRequest, ObjectLocation, PlannerHints, TableLocation,
};
use crate::plan::join_plan::{plan_join, PlannedJoin};
use crate::plan::late_rows::{plan_late_pick, plan_late_read};
pub use crate::plan::made::{Made, Make, Nulls};
use crate::plan::made_rows::one_row;
use crate::plan::output_plan::OutputDestination;
use crate::plan::physical_plan::{
    CrossSlot, GroupBytes, ParquetMetadataCatalog, PhysicalPlannerConfig, ReadWindow, Reducers,
    Sink, WcolPhysicalPlan, NATIVE_GATHER_GROUP_BYTES,
};
#[cfg(feature = "native")]
use crate::plan::query_dispatch::{parse_arranged, place_logical_job};
use crate::plan::query_dispatch::{
    parse_sql, plan_inlined, plan_logical_job, sql_error, PlannedQuery, Table,
};
use crate::plan::result::check_exported;
use crate::plan::sources::{SourceTable, Sources};
use crate::plan::sql_parser::{
    inline, ExtraSteps, KMeansOptions, Names, OutputItem, Query, Reads, Sql,
};
#[cfg(feature = "native")]
use crate::plan::sql_parser::{result_types, ResultType};
pub use crate::plan::subquery::Gave;
use crate::plan::subquery::{answer_subqueries, Answered};
use crate::plan::table_files::TableFile;
use std::sync::Arc;
use wcol_data::error::{WcolError, WcolResult};
use wcol_exec::program::native::NativeHost;
use wcol_exec::program::result_columns::ResultColumn;
use wcol_exec::program::row_id::MAX_SOURCES;
use wcol_exec::tasks::reduce::program::SpillTarget;

pub enum JobPlan {
    /// Iterative training over a row-producing query graph. The host retains each worker's
    /// partition while the coordinator runs versioned kernel rounds. Only a build with the
    /// `kmeans` feature plans one; without it [`plan_next`] refuses `CREATE MODEL`.
    CreateModel {
        exec: ExecutionPlan,
        columns: Vec<ResultColumn>,
        name: String,
        options: KMeansOptions,
    },
    /// A graph of a JSON job.
    Json(Stage, JsonGraph),
    /// A graph of a Parquet export.
    Parquet(Stage, ParquetGraph),
    /// A step of either whose root's rows the host makes this, for the plans after it to read.
    Made(ExecutionPlan, Make),
}

impl JobPlan {
    /// The graph it runs, or the footers' answer.
    pub fn exec(&self) -> &ExecutionPlan {
        match self {
            Self::CreateModel { exec, .. }
            | Self::Json(_, JsonGraph { exec, .. })
            | Self::Parquet(_, ParquetGraph { exec, .. })
            | Self::Made(exec, _) => exec,
        }
    }
}

/// Where a graph comes among its job's.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Stage {
    /// Before the last: from what it gives, [`plan_next`] plans the job's next graph. Its root
    /// prints rows, under its columns, a subquery's values ([`crate::plan::subquery`]) or the
    /// ids of the rows a late read picks ([`crate::plan::late_rows`]); or it writes Parquet
    /// (`RootOutputKind::Parquet`), a CTE's or derived table's rows, which the host keeps as
    /// sources after the job's and hands back as their footers.
    Step,
    /// The one that gives the job's result.
    Last,
}

/// Rows back to the caller, from the job's last graph.
pub struct JsonGraph {
    pub exec: ExecutionPlan,
    pub columns: Vec<ResultColumn>,
    /// The job's bound on the response.
    pub row_cap: u32,
    /// What the aggregate's groups take ([`WcolPhysicalPlan::estimated_group_bytes`]).
    pub group_bytes: GroupBytes,
}

/// Parquet objects `to` where they go, from the job's last graph: with no edges every task writes
/// one object, otherwise the root writes the only one. A late read's pick, a step, carries the
/// export's output plan.
pub struct ParquetGraph {
    pub exec: ExecutionPlan,
    pub columns: Vec<ResultColumn>,
    pub to: OutputDestination,
    pub group_bytes: GroupBytes,
}

/// The parsed job and the objects whose footers [`plan_next`] needs, in order. An Iceberg table's
/// are its data files, which its metadata names (`iceberg_table`): none here.
pub fn job_sources(body: &str) -> WcolResult<(Job, Vec<ObjectLocation>)> {
    let job = parse_job(body)?;
    #[cfg(not(feature = "iceberg"))]
    if needs_iceberg(&job.request) {
        return Err(crate::plan::iceberg_table::not_built());
    }
    let mut sources = Vec::new();
    for source in job.request.sources() {
        match &source.location {
            TableLocation::Objects(objects) => sources.extend_from_slice(objects),
            TableLocation::Iceberg(_) => {}
            TableLocation::Host { .. } => return Err(no_location(&source.table)),
        }
    }
    Ok((job, sources))
}

/// Why there is nowhere to say that `table` is, whose files the host holds: a bug of what asks.
fn no_location(table: &str) -> WcolError {
    format!("table {table} is of the host's own files, which have no location").into()
}

/// Whether `request` reads or appends to an Iceberg table.
#[cfg(not(feature = "iceberg"))]
fn needs_iceberg(request: &JobRequest) -> bool {
    let appends = matches!(
        request,
        JobRequest::Parquet {
            to: ExportTo::Append(_),
            ..
        }
    );
    let mut locations = request.sources().iter().map(|source| &source.location);
    appends || locations.any(|location| matches!(location, TableLocation::Iceberg(_)))
}

/// The graph of the job `host` asks for that runs after `steps`, what its step graphs
/// ([`Stage::Step`]) gave in the order they ran: root rows, or a table's footers. Planned again
/// from the job alone, as each was: a new attempt runs every step again.
pub fn plan_next(host: &PlanRequest, steps: &[&[u8]]) -> WcolResult<JobPlan> {
    let steps: Vec<_> = steps.iter().map(|step| Gave::Bytes(step)).collect();
    plan_next_within(host, &steps, Savings::default())
}

/// What a host without the memory for a graph has it planned again with.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Savings {
    /// The most tasks in each stage of the graph but its scans. A count that the job fixes stays.
    pub most_tasks: Option<u32>,
    pub extras: Extras,
}

/// The steps that only make a job faster ([`fewer_extras`]): those that find the sets its joins
/// imply, read the tables its scans look up, group rows before a join, and find the groups that a
/// LIMIT keeps. Which of them run is known only by planning with them, so each of a job's graphs is
/// planned with the same. In order, from the most of them to none.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub enum Extras {
    /// Those that repay their graphs.
    #[default]
    Planned,
    /// Those, but for one that finds the groups that a LIMIT keeps.
    NoTop,
    LeftOut,
}

impl Extras {
    /// The steps that a job of `hints` may have.
    fn of(self, hints: &PlannerHints) -> Option<ExtraSteps> {
        let find_top = match self {
            Self::Planned => NativeHost::HERE,
            Self::NoTop => None,
            Self::LeftOut => return None,
        };
        (hints.graph_rows).map(|graph_rows| ExtraSteps {
            graph_rows,
            find_top,
        })
    }
}

/// [`plan_next`], with `savings`.
pub fn plan_next_within(
    host: &PlanRequest,
    steps: &[Gave<'_>],
    savings: Savings,
) -> WcolResult<JobPlan> {
    json_at_root(plan_graph(host, steps, savings)?, host.job.hints.host)
}

/// The next of the [`Extras`] after `extras` with which the job `host` asks for has fewer steps:
/// `None` where it has none to leave out.
#[cfg(feature = "native")]
pub fn fewer_extras(host: &PlanRequest, extras: Extras) -> WcolResult<Option<Extras>> {
    let job = &host.job;
    let (JobRequest::Json { sql, .. } | JobRequest::Parquet { sql: Some(sql), .. }) = &job.request
    else {
        return Ok(None);
    };
    let sources = job_tables(host)?;
    let (shapes, names) = (sources.shapes(), [(); 3].map(|()| Names::default()));
    let arranged = |names, extras: Extras| {
        parse_arranged(job.written(sql), &shapes, names, extras.of(&job.hints))
    };
    let now = arranged(&names[0], extras)?;
    for (names, fewer) in names[1..].iter().zip([Extras::NoTop, Extras::LeftOut]) {
        if fewer > extras && arranged(names, fewer)? != now {
            return Ok(Some(fewer));
        }
    }
    Ok(None)
}

/// `plan`, a JSON job's last graph made to write the client JSON where its root can.
fn json_at_root(mut plan: JobPlan, host: Host) -> WcolResult<JobPlan> {
    if let JobPlan::Json(Stage::Last, graph) = &mut plan {
        write_json_at_root(&mut graph.exec, &graph.columns, graph.row_cap, host)?;
    }
    Ok(plan)
}

/// The type of each of `columns`, the answer to the JSON job `host` asks for, as its last graph
/// has them: by its query, its files' schemas and how the graph prints them.
#[cfg(feature = "native")]
pub fn answer_types(host: &PlanRequest, columns: &[ResultColumn]) -> WcolResult<Vec<ResultType>> {
    let JobRequest::Json { sql, .. } = &host.job.request else {
        return Err("only a JSON job's answer has typed columns".into());
    };
    let sources = job_tables(host)?;
    let mut tables = Vec::new();
    for source in host.job.request.sources() {
        let table = &source.table;
        let leaves = sources.table(table)?.files().leaves()?;
        let columns = leaves
            .iter()
            .map(|leaf| (leaf.name.as_str(), stored_type(leaf)));
        tables.push((table.as_str(), columns.collect()));
    }
    let names = Names::default();
    let written = parse_arranged(host.job.written(sql), &sources.shapes(), &names, None)?;
    let types = result_types(&written, tables).map_err(sql_error)?;
    if types.len() != columns.len() {
        return Err(format!("{} types for {} columns", types.len(), columns.len()).into());
    }
    let printed = types.into_iter().zip(columns);
    Ok(printed
        .map(|(ty, column)| ty.printed(column.print))
        .collect())
}

/// [`plan_next_within`] for a host that hands a JSON job's rows on, typed ([`answer_types`]):
/// every sink of its last graph sends some of them as row frames, one if they are in order.
#[cfg(feature = "native")]
pub fn plan_rows(host: &PlanRequest, steps: &[Gave<'_>], savings: Savings) -> WcolResult<JobPlan> {
    let mut plan = plan_graph(host, steps, savings)?;
    if let JobPlan::Json(Stage::Last, graph) = &mut plan {
        crate::plan::execution_graph::write_rows_at_producers(&mut graph.exec);
    }
    Ok(plan)
}

/// The columns that [`plan_rows`] of `host`'s JSON job ends with, by planning alone: as one graph,
/// though it may run as two. `None` where a subquery runs before the rest can be planned. What only
/// building that graph refuses is not refused here ([`Planned::columns`]).
#[cfg(feature = "native")]
pub fn answer_columns(host: &PlanRequest) -> WcolResult<Option<Vec<ResultColumn>>> {
    let job = &host.job;
    let JobRequest::Json { sql, .. } = &job.request else {
        return Err("only a JSON job's answer has columns".into());
    };
    let batch_rows = host.batch_rows;
    // What a join implies changes no column.
    let config = PhysicalPlannerConfig {
        extra_steps: None,
        ..job_config(host)?
    };
    let mut sources = job_tables(host)?;
    let sql = job.written(sql);
    match next_graph(sql, &mut sources, &[], batch_rows, &config, None)? {
        Next::Subquery(..) | Next::Made(..) => Ok(None),
        Next::OneRow(_, columns) => Ok(Some(columns)),
        Next::Query(planned) => Ok(Some(planned.columns(batch_rows, &config)?)),
        Next::Pick(..) | Next::Groups(..) | Next::ReadBack(..) => {
            Err("a query planned as one graph runs as two".into())
        }
    }
}

/// The next graph of [`plan_next_within`], a JSON job's last with a root that sends row frames.
fn plan_graph(host: &PlanRequest, steps: &[Gave<'_>], savings: Savings) -> WcolResult<JobPlan> {
    let &PlanRequest {
        max_nodes, ref job, ..
    } = host;
    let host_stream_cap = wcol_exec::transport::ports::MAX_STREAM_INPUT_PORTS as u32;
    if max_nodes > host_stream_cap {
        return Err(bad_input(format!(
            "max_nodes {max_nodes} exceeds host limit of {host_stream_cap} input streams per node"
        )));
    }
    let mut config = job_config(host)?;
    if let Some(tasks) = savings.most_tasks {
        config.at_most(tasks);
    }
    config.extra_steps = savings.extras.of(&job.hints);
    match &job.request {
        #[cfg(not(feature = "kmeans"))]
        JobRequest::CreateModel { .. } => Err(refused(
            "CREATE MODEL needs k-means, and this WCOL was built without the kmeans feature",
        )),
        #[cfg(feature = "kmeans")]
        JobRequest::CreateModel {
            query_sql,
            name,
            options,
            ..
        } => plan_model(host, &config, query_sql, name, options),
        JobRequest::Json { sql, row_cap, .. } => plan_json(host, steps, config, sql, *row_cap),
        JobRequest::Parquet { .. } => plan_export(host, steps, config),
    }
}

/// The next graph of a JSON job of `sql`, its answer capped at `row_cap` rows.
fn plan_json(
    host: &PlanRequest,
    steps: &[Gave<'_>],
    config: PhysicalPlannerConfig,
    sql: &str,
    row_cap: u32,
) -> WcolResult<JobPlan> {
    let batch_rows = host.batch_rows;
    let mut sources = job_tables(host)?;
    // Each graph that sends its root's rows on to the answer fetches no more than it takes.
    let cap = NonZeroU32::new(row_cap);
    let config = PhysicalPlannerConfig {
        sink: Sink::Rows { cap },
        ..config
    };
    let late = Some(config.sink);
    let graph = |exec, columns, group_bytes| JsonGraph {
        exec,
        columns,
        row_cap,
        group_bytes,
    };
    match next_graph(
        host.job.written(sql),
        &mut sources,
        steps,
        batch_rows,
        &config,
        late,
    )? {
        Next::Subquery(exec, columns, group_bytes)
        | Next::Groups(exec, columns, group_bytes)
        | Next::Pick(exec, columns, group_bytes) => Ok(JobPlan::Json(
            Stage::Step,
            graph(exec, columns, group_bytes),
        )),
        Next::Made(exec, make) => Ok(JobPlan::Made(exec, make)),
        Next::ReadBack(exec, columns) | Next::OneRow(exec, columns) => {
            let last = graph(exec, columns, GroupBytes::NONE);
            Ok(JobPlan::Json(Stage::Last, last))
        }
        Next::Query(planned) => {
            let (exec, plan, columns) = planned.place(batch_rows, &config)?;
            let last = graph(exec, columns, plan.estimated_group_bytes());
            Ok(JobPlan::Json(Stage::Last, last))
        }
    }
}

/// The graph of a query job that runs next, after `steps`.
enum Next<'s> {
    /// A nested query's step, of its estimated group bytes.
    Subquery(ExecutionPlan, Vec<ResultColumn>, GroupBytes),
    /// A step whose rows are made this.
    Made(ExecutionPlan, Make),
    /// A late read's first step, which picks its rows.
    Pick(ExecutionPlan, Vec<ResultColumn>, GroupBytes),
    /// A fingerprint query's first step, which picks its groups ([`fingerprint_query`]). Its
    /// rows come back whole: a row cap would hide a tie past it.
    Groups(ExecutionPlan, Vec<ResultColumn>, GroupBytes),
    /// A late read's last graph, which reads the picked rows back.
    ReadBack(ExecutionPlan, Vec<ResultColumn>),
    /// The one row of a query without FROM, which reads nothing ([`one_row`]).
    OneRow(ExecutionPlan, Vec<ResultColumn>),
    /// The query, its nested queries answered, for the caller to place in one graph.
    Query(Planned<'s>),
}

impl<'s> Next<'s> {
    /// `planned`, a query of `table` alone, for one graph over what planning `read` of its files.
    fn whole(planned: PlannedQuery, read: Table<'s>, table: &'s SourceTable) -> Self {
        Self::Query(Planned::Table(Box::new(planned), Box::new(read), table))
    }
}

/// A query of the tables a job reads, planned but for where it runs and what takes its rows.
enum Planned<'s> {
    /// A query of one table, and what planning reads of that table's files, derived once: a
    /// rule that judged the query by them hands them on, and each placing plans over them.
    Table(Box<PlannedQuery>, Box<Table<'s>>, &'s SourceTable),
    Join(Box<PlannedJoin<'s>>),
}

impl Planned<'_> {
    /// Its graph over the job's objects, its physical plan, and its result columns.
    fn place(
        &self,
        batch_rows: u32,
        config: &PhysicalPlannerConfig,
    ) -> WcolResult<(ExecutionPlan, WcolPhysicalPlan, Vec<ResultColumn>)> {
        match self {
            Self::Table(planned, read, _) => {
                let planned = PlannedQuery::clone(planned);
                plan_logical_job(planned, read, batch_rows, config)
            }
            Self::Join(join) => {
                let (exec, plan, columns) = join.place(batch_rows, config)?;
                Ok((exec, plan, columns.results))
            }
        }
    }

    /// The result columns of [`Self::place`], without its graph, but for a join, whose columns are
    /// known only once its graph is built.
    #[cfg(feature = "native")]
    fn columns(
        &self,
        batch_rows: u32,
        config: &PhysicalPlannerConfig,
    ) -> WcolResult<Vec<ResultColumn>> {
        match self {
            Self::Table(planned, read, _) => {
                let planned = PlannedQuery::clone(planned);
                Ok(place_logical_job(planned, read, config)?.1)
            }
            Self::Join(_) => Ok(self.place(batch_rows, config)?.2),
        }
    }

    fn output(&self) -> &[OutputItem] {
        match self {
            Self::Table(planned, ..) => &planned.1,
            Self::Join(join) => &join.output,
        }
    }

    /// Its result's bytes, taken to be those of all it reads.
    fn estimated_bytes(&self) -> WcolResult<u64> {
        let read = match self {
            Self::Table(.., table) => &[*table][..],
            Self::Join(join) => &join.read[..],
        };
        read.iter().try_fold(0u64, |bytes, table| {
            let files = table.files();
            let bytes_per_row = 16u64.saturating_mul(files.leaves()?.len().max(1) as u64);
            let read = files.rows().saturating_mul(bytes_per_row);
            Ok(bytes.saturating_add(read))
        })
    }
}

/// What of a query job of `sql` over `sources` runs after `steps`: each nested query that runs
/// first, in order ([`answer_subqueries`]), then a late read's two graphs where `late` says
/// where its rows go and the query reads late, else the query's one graph. A JSON job's query
/// of a few of a text key's most counted groups runs as its two graphs ([`fingerprint_query`]).
fn next_graph<'s>(
    sql: Sql<'_>,
    sources: &'s mut Sources,
    steps: &[Gave<'_>],
    batch_rows: u32,
    config: &PhysicalPlannerConfig,
    late: Option<Sink>,
) -> WcolResult<Next<'s>> {
    let names = Names::default();
    let written = parse_sql(sql, &sources.shapes(), &names, config.extra_steps)?;
    let answered = answer_subqueries(written, sources, steps, batch_rows, config)?;
    let (written, answers, steps) = match answered {
        Answered::All(written, answers, steps) => (written, answers, steps),
        Answered::Next(exec, .., Some(make)) => return Ok(Next::Made(exec, make)),
        Answered::Next(exec, columns, group_bytes, None) => {
            return Ok(Next::Subquery(exec, columns, group_bytes))
        }
    };
    if let Some((exec, columns)) = one_row(&written, &answers)? {
        return last(Next::OneRow(exec, columns), steps);
    }
    let (query, items) = inline(&written, &answers).map_err(sql_error)?;
    if let Reads::Join(_) = query.from {
        let join = plan_join(query, &items, sources)?;
        return last(Next::Query(Planned::Join(Box::new(join))), steps);
    }
    let table = sources.table(one_table(&query)?)?;
    let files = table.files();
    let objects = files.objects();
    // A late read reads one of the job's own tables back, by the row ids of Parquet objects, which
    // name its sources.
    let late = late.filter(|_| {
        !objects.is_empty() && table.is_own() && table.places().end <= MAX_SOURCES as usize
    });
    let planned =
        plan_inlined(query, &items, files.leaves()?, table.numbers()).map_err(
            |err| match late {
                Some(_) => err,
                None => err.context("sql"),
            },
        )?;
    // Before the pick runs, not once its rows are to be written.
    if let Some(Sink::Parquet(_)) = late {
        check_exported(&planned.1)?;
    }
    let read = table.planned()?;
    // A few of a column's most counted groups, as far as the query says, are an aggregate's, so
    // no late read picks its rows. The table's statistics judge the rest.
    if let (Some(Sink::Rows { .. }), Some(_)) = (late, top_counts(&planned.0)) {
        return next_of_top_counts(planned, read, table, steps, batch_rows, config);
    }
    // A step left after the nested queries' is the pick's: only a late read runs one.
    match (late, steps) {
        (Some(_), []) => match plan_late_pick(&planned, &read, batch_rows, config)? {
            Some((exec, plan, columns)) => {
                Ok(Next::Pick(exec, columns, plan.estimated_group_bytes))
            }
            None => Ok(Next::whole(planned, read, table)),
        },
        (Some(sink), [picked]) => {
            let (exec, columns) =
                plan_late_read(&planned, &read, picked.bytes()?, batch_rows, config, sink)?;
            Ok(Next::ReadBack(exec, columns))
        }
        (_, left) => last(Next::whole(planned, read, table), left),
    }
}

/// `next`, the job's last graph, which no result of a step is `left` for.
fn last<'s>(next: Next<'s>, left: &[Gave<'_>]) -> WcolResult<Next<'s>> {
    match left {
        [] => Ok(next),
        _ => Err("more step results than the job has steps".into()),
    }
}

/// The one graph of `sql` over `file`, the only one of table `table`, with its physical plan and
/// result columns: planned as a job's is, but by a `config` that no job's body gives, for a test
/// of what the planner does under it. A query whose nested queries run first has no one graph.
#[cfg(feature = "test-support")]
pub fn plan_with(
    sql: &str,
    (table, file): (&str, &wcol_parquet::Plan),
    batch_rows: u32,
    config: &PhysicalPlannerConfig,
) -> WcolResult<(ExecutionPlan, WcolPhysicalPlan, Vec<ResultColumn>)> {
    let mut sources = Sources::default();
    let file = TableFile::Parquet(Arc::new(file.clone()));
    sources.add_own(table, vec![(table.to_string(), file)], None);
    match next_graph(sql.into(), &mut sources, &[], batch_rows, config, None)? {
        Next::Query(planned) => planned.place(batch_rows, config),
        _ => Err("the query has no one graph over the table".into()),
    }
}

/// The next graph of `planned`, a query of `table`'s few most counted groups: the pick of its
/// groups by fingerprint, then their texts read back by the row ids `steps` hold; or its one
/// graph, where the statistics `read` holds are against a fingerprint, or groups tie at the cut.
fn next_of_top_counts<'s>(
    planned: PlannedQuery,
    read: Table<'s>,
    table: &'s SourceTable,
    steps: &[Gave<'_>],
    batch_rows: u32,
    config: &PhysicalPlannerConfig,
) -> WcolResult<Next<'s>> {
    let fewest_rows = config.fingerprint_rows;
    let query = fingerprint_query(&planned, &read.catalog, &read.metadata, fewest_rows)?
        .filter(|_| has_row_ids(&read));
    match (query, steps) {
        (Some(query), []) => {
            // Its groups come back whole: a row cap would hide a tie past it.
            let config = &PhysicalPlannerConfig {
                sink: Sink::ROWS,
                ..config.clone()
            };
            let (exec, plan, columns) = plan_logical_job(query.pick, &read, batch_rows, config)?;
            Ok(Next::Groups(exec, columns, plan.estimated_group_bytes()))
        }
        (Some(query), [picked]) => {
            match query.read_back(&read, picked.bytes()?, batch_rows, config)? {
                Some((exec, columns)) => Ok(Next::ReadBack(exec, columns)),
                // Groups tie at the cut: the query's one graph orders them by text.
                None => Ok(Next::whole(planned, read, table)),
            }
        }
        (_, left) => last(Next::whole(planned, read, table), left),
    }
}

/// The planner config of the job `host` asks for: its hints, then what the host overrides.
fn job_config(host: &PlanRequest) -> WcolResult<PhysicalPlannerConfig> {
    let mut config = PhysicalPlannerConfig::for_coordinator(host.max_nodes);
    apply_planner_hints(&mut config, &host.job.hints)?;
    if let Some(bytes) = host.min_bytes_per_node {
        if bytes == 0 {
            return Err(bad_input("min_bytes_per_node must be at least 1"));
        }
        config.min_bytes_per_node = bytes;
    }
    if let Some(reducers) = host.hash_reducers {
        config.hash_aggregate.reducers = Reducers::fixed(reducers)?;
    }
    Ok(config)
}

/// The one table `query` reads.
fn one_table<'a>(query: &Query<'a>) -> WcolResult<&'a str> {
    match query.from {
        Reads::Table(table) => Ok(table.0),
        Reads::Join(_) => Err(refused("a model of a JOIN")),
        Reads::Made(_) => Err("rows of no table read by no query".into()),
    }
}

/// `{"kind":..,"sources":[{"bucket":..,"key":..} | {"url":..} | {"iceberg":..}]}` for the host, in
/// the tables' order: where a catalog names a table, its data files are the sources there.
pub(crate) fn job_sources_json(request: &JobRequest) -> WcolResult<String> {
    let kind = match request {
        JobRequest::Json { .. } => "json",
        JobRequest::Parquet { .. } => "parquet",
        JobRequest::CreateModel { .. } => "model",
    };
    let object = |location: &ObjectLocation| match location {
        ObjectLocation::Bucket { bucket, key } => {
            serde_json::json!({ "bucket": bucket, "key": key })
        }
        ObjectLocation::Url(url) => serde_json::json!({ "url": url }),
    };
    let mut sources = Vec::new();
    for source in request.sources() {
        match &source.location {
            TableLocation::Objects(objects) => sources.extend(objects.iter().map(object)),
            TableLocation::Iceberg(name) => sources.push(serde_json::json!({ "iceberg": {
                "catalog": name.catalog,
                "namespace": name.namespace,
                "table": name.table,
            } })),
            TableLocation::Host { .. } => return Err(no_location(&source.table)),
        }
    }
    let mut value = serde_json::json!({ "kind": kind, "sources": sources });
    if let JobRequest::CreateModel { name, options, .. } = request {
        value["modelName"] = serde_json::Value::from(name.clone());
        value["modelOptions"] = serde_json::json!({
            "numClusters": options.clusters,
            "maxIterations": options.max_iterations,
            "seed": options.seed,
            "tolerance": options.tolerance,
        });
    }
    if let JobRequest::Parquet {
        to: ExportTo::Append(name),
        ..
    } = request
    {
        value["appendTo"] = serde_json::json!({
            "catalog": name.catalog,
            "namespace": name.namespace,
            "table": name.table,
        });
    }
    if let Some(key) = request.idempotency_key() {
        value["idempotencyKey"] = serde_json::Value::from(key);
    }
    Ok(value.to_string())
}

/// A host planning request: the job, its files, and the host's planner overrides.
pub struct PlanRequest {
    /// The most scans a graph runs at once.
    pub max_nodes: u32,
    pub batch_rows: u32,
    pub job: Job,
    /// One file per object of the job's tables, in their order.
    pub files: Vec<TableFile>,
    /// [`table_statistics`] of each of the job's tables, in their order, as far as the host keeps
    /// them. Planning derives the rest.
    pub statistics: Vec<Option<Arc<ParquetMetadataCatalog>>>,
    /// The job's Iceberg tables, in the order it names them: their data files are among those
    /// objects, where the job names the table.
    pub iceberg: Vec<IcebergTable>,
    /// The Iceberg table the job appends to, if it does.
    pub append: Option<AppendTarget>,
    /// The planned bytes a scan is worth, in place of the planner's own.
    pub min_bytes_per_node: Option<u64>,
    /// The reducers of a hash exchange: the host knows what it runs them on, so its count wins
    /// over the job's own hint ([`PlannerHints::hash_reducers`]).
    pub hash_reducers: Option<u32>,
}

fn apply_planner_hints(config: &mut PhysicalPlannerConfig, hints: &PlannerHints) -> WcolResult<()> {
    if let Some(enabled) = hints.group_spill {
        config.hash_aggregate.group_spill_enabled = enabled;
    }
    // A job planned for the native host moves its cross-slot edges between threads. Workers
    // refuse the plan (the coordinator does not know the transport), so nothing runs it there.
    if hints.host == Host::Native {
        config.cross_slot = CrossSlot::Thread;
        config.read_window = ReadWindow::NATIVE;
        config.hash_aggregate.gather_bytes = NATIVE_GATHER_GROUP_BYTES;
        // It sizes its reducers' tables when it opens the graph, unless the job fixes their target.
        config.hash_aggregate.spill_target = SpillTarget::HostShare;
    }
    if let Some(bytes) = hints.target_group_bytes {
        config.hash_aggregate.spill_target = SpillTarget::Bytes(bytes);
        // On Workers, what one table holds needs no exchange.
        if hints.host == Host::Wasm {
            let gathered = &mut config.hash_aggregate.gather_bytes;
            *gathered = bytes.max(*gathered);
        }
    }
    config.hash_aggregate.reducers = match (hints.hash_reducers, hints.preferred_reducers) {
        (Some(count), _) => Reducers::fixed(count)?,
        (None, Some(count)) => Reducers::preferred(count)?,
        (None, None) => Reducers::Planned,
    };
    if let Some(most) = hints.host_reducers {
        config.hash_aggregate.host_reducers = most;
    }
    // Past the threads, a join's tasks only take turns.
    config.hash_aggregate.join_tasks_for_speed = hints.threads;
    if let Some(memory) = hints.memory_bytes {
        config.within(memory);
    }
    config.extra_steps = Extras::Planned.of(hints);
    if let Some(rows) = hints.fingerprint_rows {
        config.fingerprint_rows = rows;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
