//! Plan a `POST /jobs` request (see `docs/job-api.md`) on the coordinator.
//!
//! The host asks [`job_sources`] which objects to read footers from, fetches them, and calls
//! [`plan_job`]. A `json` or `parquet` job becomes one execution graph: its root prints rows,
//! or every task (or the root) writes a Parquet object. No SQL reaches a node. Some jobs run
//! steps first, graphs whose root rows the host hands back to [`plan_next`] for the next.

use crate::plan::refusal::{bad_input, refused};
use std::sync::Arc;

#[cfg(feature = "native")]
use crate::plan::column_types::stored_type;
#[cfg(feature = "csv")]
use crate::plan::csv::CsvFile;
use crate::plan::distributed::{estimate_output_bytes, workers_for_target_file};
use crate::plan::execution_graph::{
    attach_output_plan, encode_execution_plan_wire, write_json_at_root, ExecutionPlan,
    RootOutputKind, TaskProgram,
};
use crate::plan::fingerprint_keys::{fingerprint_query, has_row_ids, top_counts};
use crate::plan::iceberg_append::AppendTarget;
use crate::plan::iceberg_table::IcebergTable;
use crate::plan::job::{
    parse_job, ExportTo, Host, Job, JobRequest, NamedObject, ObjectLocation, PlannerHints,
    TableLocation,
};
use crate::plan::join_plan::{plan_join, PlannedJoin};
use crate::plan::late_rows::{plan_late_pick, plan_late_read, LateOutput};
use crate::plan::output_plan::{
    concat_finalizer_for_graph_tasks, default_layout_for_parquet_job, OutputFinalizer,
    OutputLayout, OutputPlan,
};
use crate::plan::physical_plan::{
    CrossSlot, GroupBytes, PhysicalPlannerConfig, Tables, WcolPhysicalPlan, NATIVE_FETCH_DEPTH,
    NATIVE_READS_AHEAD,
};
#[cfg(feature = "native")]
use crate::plan::query_dispatch::parse_arranged;
use crate::plan::query_dispatch::{
    parse_sql, plan_inlined, plan_logical_job, sql_error, PlannedQuery, Table,
};
use crate::plan::result::check_exported;
use crate::plan::sql_parser::{inline, KMeansOptions, Names, OutputItem, Query, Reads};
#[cfg(feature = "native")]
use crate::plan::sql_parser::{result_types, ResultType};
use crate::plan::subquery::{answer_subqueries, one_row, Answered, SourceTable, Sources};
use crate::plan::table_files::TableFile;
use wcol_data::catalog::Logical;
use wcol_data::error::{WcolError, WcolResult};
use wcol_exec::program::result_columns::{encode_result_columns, Print, ResultColumn};
use wcol_exec::program::row_id::MAX_SOURCES;
use wcol_exec::tasks::finalise::coordinator::{CoordinatorStep, ExportFormat};
#[cfg(feature = "csv")]
use wcol_exec::tasks::scan::csv::values::Kind;
use wcol_parquet::codec::Codec;
use wcol_parquet::footer_plan::Leaf;
use wcol_parquet::physical_type::{INT32, INT64};
use wcol_parquet::Plan;

pub enum JobPlan {
    /// Iterative training over a row-producing query graph. The host retains each worker's
    /// partition while the coordinator runs versioned kernel rounds. Only a build with the
    /// `kmeans` feature plans one; without it [`plan_job`] refuses `CREATE MODEL`.
    CreateModel {
        exec: ExecutionPlan,
        columns: Vec<ResultColumn>,
        name: String,
        options: KMeansOptions,
    },
    /// Rows back to the caller. `row_cap` bounds the response.
    Json {
        exec: ExecutionPlan,
        columns: Vec<ResultColumn>,
        row_cap: u32,
        /// What the aggregate's groups take ([`WcolPhysicalPlan::estimated_group_bytes`]).
        group_bytes: GroupBytes,
    },
    /// A step of a JSON job, from which [`plan_next`] plans the job's next graph: a graph whose
    /// root prints rows, under `columns`, a subquery's values ([`crate::plan::subquery`]) or the
    /// ids of the rows a late read picks ([`crate::plan::late_rows`]); or one that writes
    /// Parquet (`RootOutputKind::Parquet`), a CTE's or derived table's rows, which the host keeps
    /// as sources after the job's and hands back as their footers. `row_cap` is the job's.
    StepJson {
        exec: ExecutionPlan,
        columns: Vec<ResultColumn>,
        row_cap: u32,
        group_bytes: GroupBytes,
    },
    /// Parquet objects under `prefix`. With no edges every task writes one object; otherwise
    /// the root writes the only object.
    Parquet {
        exec: ExecutionPlan,
        columns: Vec<ResultColumn>,
        bucket: String,
        prefix: String,
        group_bytes: GroupBytes,
    },
    /// A step of a Parquet export to `prefix`, as [`JobPlan::StepJson`] is of a JSON job. A
    /// late read's pick carries the export's output plan.
    StepParquet {
        exec: ExecutionPlan,
        columns: Vec<ResultColumn>,
        bucket: String,
        prefix: String,
        group_bytes: GroupBytes,
    },
}

/// The parsed job and the objects whose footers [`plan_job`] needs, in order. An Iceberg table's
/// are its data files, which its metadata names (`iceberg_table`): none here.
pub fn job_sources(body: &str) -> WcolResult<(Job, Vec<ObjectLocation>)> {
    let job = parse_job(body)?;
    #[cfg(not(feature = "iceberg"))]
    if needs_iceberg(&job.request) {
        return Err(crate::plan::iceberg_table::not_built());
    }
    let locations = |source: &NamedObject| match &source.location {
        TableLocation::Objects(objects) => objects.clone(),
        TableLocation::Iceberg(_) => Vec::new(),
    };
    let sources = job.request.sources().iter().flat_map(locations).collect();
    Ok((job, sources))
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
    let reads = |source: &NamedObject| matches!(source.location, TableLocation::Iceberg(_));
    appends || request.sources().iter().any(reads)
}

/// The first graph of `job`, over `footers`, one per [`job_sources`] entry.
pub fn plan_job(
    job: &Job,
    footers: &[Arc<Plan>],
    max_nodes: u32,
    batch_rows: u32,
    min_bytes_per_node: Option<u64>,
    hash_reducers: Option<u32>,
) -> WcolResult<JobPlan> {
    let host = PlanRequest {
        max_nodes,
        batch_rows,
        job: job.clone(),
        files: footers.iter().cloned().map(TableFile::Parquet).collect(),
        iceberg: Vec::new(),
        append: None,
        min_bytes_per_node,
        hash_reducers,
    };
    plan_next(&host, &[])
}

/// The graph of the job `host` asks for that runs after `steps`, what its step graphs
/// ([`JobPlan::StepJson`], [`JobPlan::StepParquet`]) gave in the order they ran: root rows, or
/// a table's footers. Planned again from the job alone, as each was: a new attempt runs every
/// step again.
pub fn plan_next(host: &PlanRequest, steps: &[&[u8]]) -> WcolResult<JobPlan> {
    json_at_root(plan_graph(host, steps)?)
}

/// `plan`, a JSON job's last graph made to write the client JSON where its root can.
fn json_at_root(mut plan: JobPlan) -> WcolResult<JobPlan> {
    if let JobPlan::Json {
        exec,
        columns,
        row_cap,
        ..
    } = &mut plan
    {
        write_json_at_root(exec, columns, *row_cap)?;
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
    let sources = job_tables(&host.job.request, &host.files, &host.iceberg)?;
    let mut tables = Vec::new();
    for NamedObject { table, .. } in host.job.request.sources() {
        let leaves = sources.table(table)?.files().leaves()?;
        let columns = leaves
            .iter()
            .map(|leaf| (leaf.name.as_str(), stored_type(leaf)));
        tables.push((table.as_str(), columns.collect()));
    }
    let names = Names::default();
    let written = parse_arranged(sql, &sources.shapes(), &names)?;
    let types = result_types(&written, tables).map_err(sql_error)?;
    if types.len() != columns.len() {
        return Err(format!("{} types for {} columns", types.len(), columns.len()).into());
    }
    let printed = types.into_iter().zip(columns);
    Ok(printed
        .map(|(ty, column)| ty.printed(column.print))
        .collect())
}

/// [`plan_next`] for a host that hands a JSON job's rows on, typed ([`answer_types`]): every sink
/// of its last graph sends some of them as row frames, one if they are in order.
#[cfg(feature = "native")]
pub fn plan_rows(host: &PlanRequest, steps: &[&[u8]]) -> WcolResult<JobPlan> {
    let mut plan = plan_graph(host, steps)?;
    if let JobPlan::Json { exec, .. } = &mut plan {
        crate::plan::execution_graph::write_rows_at_producers(exec);
    }
    Ok(plan)
}

/// The next graph of [`plan_next`], a JSON job's last with a root that sends row frames.
fn plan_graph(host: &PlanRequest, steps: &[&[u8]]) -> WcolResult<JobPlan> {
    let &PlanRequest {
        max_nodes,
        ref job,
        min_bytes_per_node,
        hash_reducers,
        ..
    } = host;
    let host_stream_cap = wcol_exec::transport::ports::MAX_STREAM_INPUT_PORTS as u32;
    if max_nodes > host_stream_cap {
        return Err(bad_input(format!(
            "max_nodes {max_nodes} exceeds host limit of {host_stream_cap} input streams per node"
        )));
    }
    if let Some(reducers) = hash_reducers {
        if reducers > host_stream_cap {
            return Err(bad_input(format!(
                "hashReducers {reducers} exceeds host limit of {host_stream_cap}"
            )));
        }
    }
    let config = job_config(max_nodes, min_bytes_per_node, hash_reducers, &job.hints)?;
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

/// A CREATE MODEL's one graph: scans that keep the rows of `query_sql` for k-means.
#[cfg(feature = "kmeans")]
fn plan_model(
    host: &PlanRequest,
    config: &PhysicalPlannerConfig,
    query_sql: &str,
    name: &str,
    options: &KMeansOptions,
) -> WcolResult<JobPlan> {
    use crate::plan::physical_plan::Shape;
    let sources = job_tables(&host.job.request, &host.files, &host.iceberg)?;
    let names = Names::default();
    let written = parse_sql(query_sql, &sources.shapes(), &names)?;
    let (query, items) = inline(&written, &[]).map_err(sql_error)?;
    let files = sources.table(one_table(&query)?)?.files();
    let planned =
        plan_inlined(query, &items, files.leaves()?, &[]).map_err(|err| err.context("sql"))?;
    let (mut exec, plan, columns) =
        plan_logical_job(planned, files, config.max_nodes, host.batch_rows, config)?;
    let WcolPhysicalPlan::Scans(plan) = &plan else {
        return Err(refused("CREATE MODEL query must produce rows"));
    };
    // K-means reads each feature's stored integer as its value.
    if let Some(typed) = columns.iter().find(|column| column.print != Print::Plain) {
        return Err(refused(format!(
            "CREATE MODEL takes plain numbers, and {} is a DATE, TIME, TIMESTAMP, DECIMAL or UUID",
            typed.name
        )));
    }
    let unordered_rows = matches!(&plan.shape, Shape::Rows { windows, sort, limit: None, .. }
            if windows.is_empty() && sort.is_empty());
    if !unordered_rows {
        return Err(refused(
            "CREATE MODEL requires an unordered, unaggregated row query without LIMIT",
        ));
    }
    let kmeans = wcol_exec::kernels::kmeans::KMeansConfig {
        dimensions: columns.len(),
        clusters: options.clusters as usize,
        max_iterations: options.max_iterations,
        tolerance: options.tolerance,
    };
    keep_scans_resident(&mut exec, kmeans)?;
    Ok(JobPlan::CreateModel {
        exec,
        columns,
        name: name.to_string(),
        options: options.clone(),
    })
}

/// The next graph of a JSON job of `sql`, its answer capped at `row_cap` rows.
fn plan_json(
    host: &PlanRequest,
    steps: &[&[u8]],
    config: PhysicalPlannerConfig,
    sql: &str,
    row_cap: u32,
) -> WcolResult<JobPlan> {
    let batch_rows = host.batch_rows;
    let mut sources = job_tables(&host.job.request, &host.files, &host.iceberg)?;
    let late = Some(LateOutput::Rows);
    let step = |exec, columns, group_bytes| JobPlan::StepJson {
        exec,
        columns,
        row_cap,
        group_bytes,
    };
    let answer = |exec, columns, group_bytes| JobPlan::Json {
        exec,
        columns,
        row_cap,
        group_bytes,
    };
    match next_graph(sql, &mut sources, steps, batch_rows, &config, late)? {
        Next::Subquery(exec, columns, group_bytes) | Next::Groups(exec, columns, group_bytes) => {
            Ok(step(exec, columns, group_bytes))
        }
        Next::Pick(mut exec, columns, group_bytes) => {
            tighten_root_row_cap(&mut exec, row_cap)?;
            Ok(step(exec, columns, group_bytes))
        }
        Next::ReadBack(exec, columns) | Next::OneRow(exec, columns) => {
            Ok(answer(exec, columns, GroupBytes::NONE))
        }
        Next::Query(planned) => {
            let (mut exec, plan, columns) = planned.place(batch_rows, &config)?;
            // One extra row lets the JSON formatter see that the cap hid more rows.
            // A smaller SQL limit stays in place: the root fetch is min(limit, rowCap + 1).
            tighten_root_row_cap(&mut exec, row_cap)?;
            Ok(answer(exec, columns, plan.estimated_group_bytes()))
        }
    }
}

/// The next graph of a Parquet export.
fn plan_export(
    host: &PlanRequest,
    steps: &[&[u8]],
    config: PhysicalPlannerConfig,
) -> WcolResult<JobPlan> {
    let request = &host.job.request;
    let JobRequest::Parquet {
        sql,
        to,
        partition_by,
        layout,
        target_file_bytes,
        target_row_group_rows,
        ..
    } = request
    else {
        return Err("only a Parquet job plans an export".into());
    };
    let destination = Destination::of(to, layout, host.append.as_ref())?;
    let batch_rows = host.batch_rows;
    let mut sources = job_tables(request, &host.files, &host.iceberg)?;
    let sql = export_sql(sql, &request.sources()[0].table);
    // A top-k a JSON answer reads late is exported from the same two graphs. A
    // partitioned export of a top-k is refused below, as one pass refuses it.
    let format = export_format(*target_row_group_rows, !partition_by.is_empty(), &config);
    let late = (partition_by.is_empty()).then_some(LateOutput::Parquet(format));
    let planned = match next_graph(&sql, &mut sources, steps, batch_rows, &config, late)? {
        Next::Subquery(exec, columns, group_bytes) => {
            return Ok(destination.step(exec, columns, group_bytes))
        }
        // The pick carries the export's output plan, as the read-back does.
        Next::Pick(exec, columns, group_bytes) => {
            return Ok(destination.step(destination.late(exec)?, columns, group_bytes))
        }
        Next::ReadBack(mut exec, columns) => {
            destination.written_as(&mut exec)?;
            return Ok(destination.export(destination.late(exec)?, columns, GroupBytes::NONE));
        }
        Next::OneRow(..) => return Err(refused("a SELECT without FROM has no Parquet export")),
        Next::Groups(..) => return Err("a fingerprint query's groups for an export".into()),
        Next::Query(planned) => planned,
    };
    check_exported(planned.output())?;
    let estimated = planned.estimated_bytes()?;
    let max_nodes = match &planned {
        // Each scan writes its own files.
        Planned::Table(..) => {
            workers_for_target_file(estimated, *target_file_bytes, host.max_nodes as usize) as u32
        }
        // Its join tasks write them, however many scans they read from.
        Planned::Join(_) => config.max_nodes,
    };
    let mut config = PhysicalPlannerConfig {
        max_nodes: max_nodes.max(1),
        parquet: Some(format),
        ..config
    };
    let mut placed = planned.place(batch_rows, &config)?;
    if !partition_by.is_empty() {
        // `partitionBy` names output columns, which only the plan knows: plan once to
        // learn them, then again with the sink told which ordinals split the files.
        config.partition_columns = partition_columns(request, &placed.2)?;
        placed = planned.place(batch_rows, &config)?;
    }
    let (exec, plan, columns) = placed;
    let WcolPhysicalPlan::Scans(plan) = &plan else {
        return Err("a Parquet export the footer answers".into());
    };
    let layout = if partition_by.is_empty() {
        destination.layout.clone().unwrap_or_else(|| {
            default_layout_for_parquet_job(&plan.shape, estimated, *target_file_bytes)
        })
    } else {
        OutputLayout::Hive
    };
    let finalizer = finalizer_for_single_file_layout(&exec, &layout);
    let mut exec = attach_output_plan(exec, destination.output(layout), finalizer)?;
    destination.written_as(&mut exec)?;
    Ok(destination.export(exec, columns, plan.estimated_group_bytes))
}

/// Where a Parquet export's files go.
struct Destination<'h> {
    bucket: String,
    prefix: String,
    /// The Iceberg table they are appended to, if they are.
    append: Option<&'h AppendTarget>,
    /// How they are laid out, where that is decided before the export is planned.
    layout: Option<OutputLayout>,
}

impl<'h> Destination<'h> {
    /// A job's files go under its prefix, laid out as it asks with `layout`. An append's go
    /// where the table says, which the host knows (`append`); its steps' tables go to the
    /// job's bucket, as every job's do. Iceberg takes any number of files, so they are not
    /// joined into one.
    fn of(
        to: &ExportTo,
        layout: &Option<OutputLayout>,
        append: Option<&'h AppendTarget>,
    ) -> WcolResult<Self> {
        match to {
            ExportTo::Prefix { bucket, prefix } => Ok(Self {
                bucket: bucket.clone(),
                prefix: prefix.clone(),
                append: None,
                layout: layout.clone(),
            }),
            ExportTo::Append(_) => Ok(Self {
                bucket: "output".to_owned(),
                prefix: String::new(),
                append: Some(append.ok_or("an append without the table it appends to")?),
                layout: Some(OutputLayout::Partitioned),
            }),
        }
    }

    fn output(&self, layout: OutputLayout) -> OutputPlan {
        OutputPlan::parquet(self.bucket.clone(), self.prefix.clone(), layout)
    }

    /// `exec` with the output plan of a late read's graph, which no task finalises: its one
    /// object laid out as the job asks, else as a single file, as an ordered export's is.
    fn late(&self, exec: ExecutionPlan) -> WcolResult<ExecutionPlan> {
        let layout = self.layout.clone().unwrap_or(OutputLayout::SingleFile);
        attach_output_plan(exec, self.output(layout), OutputFinalizer::None)
    }

    /// Make the files `exec` writes the table's, of an append.
    fn written_as(&self, exec: &mut ExecutionPlan) -> WcolResult<()> {
        match self.append {
            Some(target) => target.write_as(exec),
            None => Ok(()),
        }
    }

    /// A step of the export: a graph whose result a later one reads.
    fn step(
        &self,
        exec: ExecutionPlan,
        columns: Vec<ResultColumn>,
        group_bytes: GroupBytes,
    ) -> JobPlan {
        JobPlan::StepParquet {
            exec,
            columns,
            bucket: self.bucket.clone(),
            prefix: self.prefix.clone(),
            group_bytes,
        }
    }

    /// The export's last graph, which writes its files.
    fn export(
        &self,
        exec: ExecutionPlan,
        columns: Vec<ResultColumn>,
        group_bytes: GroupBytes,
    ) -> JobPlan {
        JobPlan::Parquet {
            exec,
            columns,
            bucket: self.bucket.clone(),
            prefix: self.prefix.clone(),
            group_bytes,
        }
    }
}

/// Which of an export's output `columns` its `partitionBy` splits the files by.
fn partition_columns(request: &JobRequest, columns: &[ResultColumn]) -> WcolResult<Vec<u32>> {
    let names: Vec<String> = columns.iter().map(|col| col.name.clone()).collect();
    let split = request.bind_partition_by(&names)?;
    // A path holds a stored integer or text, not a typed column's printed value.
    let typed = (split.iter())
        .filter_map(|&index| columns.get(index as usize))
        .find(|column| column.print != Print::Plain);
    if let Some(typed) = typed {
        return Err(refused(format!(
                "partitionBy {} is a DATE, TIME, TIMESTAMP, DECIMAL or UUID, which a path does not print",
                typed.name
            ),
        ));
    }
    Ok(split)
}

/// An export's SQL. No SQL is the identity transform: every column, every row. The table's name
/// is quoted, as it may be a keyword or hold a hyphen.
fn export_sql(sql: &Option<String>, table: &str) -> String {
    sql.clone()
        .unwrap_or_else(|| format!("SELECT * FROM \"{table}\""))
}

/// The graph of a query job that runs next, after `steps`.
enum Next<'s> {
    /// A nested query's step, of its estimated group bytes.
    Subquery(ExecutionPlan, Vec<ResultColumn>, GroupBytes),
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

/// A query of the tables a job reads, planned but for where it runs and what takes its rows.
enum Planned<'s> {
    Table(Box<PlannedQuery>, &'s SourceTable),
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
            Self::Table(planned, table) => {
                let (planned, files) = (PlannedQuery::clone(planned), table.files());
                let (mut exec, plan, columns) =
                    plan_logical_job(planned, files, config.max_nodes, batch_rows, config)?;
                table.place(&mut exec)?;
                Ok((exec, plan, columns))
            }
            Self::Join(join) => {
                let (exec, plan, columns) = join.place(batch_rows, config)?;
                Ok((exec, plan, columns.results))
            }
        }
    }

    fn output(&self) -> &[OutputItem] {
        match self {
            Self::Table(planned, _) => &planned.1,
            Self::Join(join) => &join.output,
        }
    }

    /// Its result's bytes, taken to be those of all it reads.
    fn estimated_bytes(&self) -> WcolResult<u64> {
        let read = match self {
            Self::Table(_, table) => &[*table][..],
            Self::Join(join) => &join.read[..],
        };
        read.iter().try_fold(0u64, |bytes, table| {
            let files = table.files();
            let bytes_per_row = 16u64.saturating_mul(files.leaves()?.len().max(1) as u64);
            let read = estimate_output_bytes(files.rows(), 1_000_000, bytes_per_row);
            Ok(bytes.saturating_add(read))
        })
    }
}

/// What of a query job of `sql` over `sources` runs after `steps`: each nested query that runs
/// first, in order ([`answer_subqueries`]), then a late read's two graphs where `late` says
/// where its rows go and the query reads late, else the query's one graph. A JSON job's query
/// of a few of a text key's most counted groups runs as its two graphs ([`fingerprint_query`]).
fn next_graph<'s>(
    sql: &str,
    sources: &'s mut Sources,
    steps: &[&[u8]],
    batch_rows: u32,
    config: &PhysicalPlannerConfig,
    late: Option<LateOutput>,
) -> WcolResult<Next<'s>> {
    let names = Names::default();
    let written = parse_sql(sql, &sources.shapes(), &names)?;
    let answered = answer_subqueries(written, sources, steps, batch_rows, config)?;
    let (written, answers, steps) = match answered {
        Answered::All(written, answers, steps) => (written, answers, steps),
        Answered::Next(exec, columns, group_bytes) => {
            return Ok(Next::Subquery(exec, columns, group_bytes))
        }
    };
    if let Some((exec, columns)) = one_row(&written, &answers)? {
        return Ok(Next::OneRow(exec, columns));
    }
    let (query, items) = inline(&written, &answers).map_err(sql_error)?;
    if let Reads::Join(_) = query.from {
        let join = plan_join(query, &items, sources)?;
        return Ok(Next::Query(Planned::Join(Box::new(join))));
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
    if let Some(LateOutput::Parquet(_)) = late {
        check_exported(&planned.1)?;
    }
    // The cheap test first: the rest reads the table's catalog.
    let by_fingerprint = match late {
        Some(LateOutput::Rows) if top_counts(&planned.0).is_some() => {
            let read = Table::new(&planned.0.table, table.files())?;
            Some(read)
                .filter(has_row_ids)
                .and_then(|read| fingerprint_query(&planned, &read.catalog, &read.metadata))
        }
        _ => None,
    };
    if let Some(query) = by_fingerprint {
        return match steps {
            [] => {
                let pick = query.pick.clone();
                let (mut exec, plan, columns) =
                    plan_logical_job(pick, table.files(), config.max_nodes, batch_rows, config)?;
                table.place(&mut exec)?;
                Ok(Next::Groups(exec, columns, plan.estimated_group_bytes()))
            }
            [picked] => {
                let start = table.places().start;
                match query.read_back(objects, start, picked, batch_rows, config)? {
                    Some((mut exec, columns)) => {
                        table.place(&mut exec)?;
                        Ok(Next::ReadBack(exec, columns))
                    }
                    // Groups tie at the cut: the query's one graph orders them by text.
                    None => Ok(Next::Query(Planned::Table(Box::new(planned), table))),
                }
            }
            _ => Err("more step results than the job has steps".into()),
        };
    }
    // A step left after the nested queries' is the pick's: only a late read runs one.
    match (late, steps) {
        (Some(_), []) => match plan_late_pick(&planned, objects, batch_rows, config)? {
            Some((mut exec, plan, columns)) => {
                table.place(&mut exec)?;
                Ok(Next::Pick(exec, columns, plan.estimated_group_bytes))
            }
            None => Ok(Next::Query(Planned::Table(Box::new(planned), table))),
        },
        (Some(output), [picked]) => {
            let start = table.places().start;
            let (mut exec, columns) =
                plan_late_read(&planned, objects, start, picked, batch_rows, config, output)?;
            table.place(&mut exec)?;
            Ok(Next::ReadBack(exec, columns))
        }
        (None, []) => Ok(Next::Query(Planned::Table(Box::new(planned), table))),
        _ => Err("more step results than the job has steps".into()),
    }
}

/// Cut a model's graph down to its scans, each keeping its rows for k-means.
#[cfg(feature = "kmeans")]
fn keep_scans_resident(
    exec: &mut ExecutionPlan,
    kmeans: wcol_exec::kernels::kmeans::KMeansConfig,
) -> WcolResult<()> {
    let ExecutionPlan::Graph {
        tasks,
        edges,
        root_task_id,
        ..
    } = exec
    else {
        return Ok(());
    };
    tasks.retain(|task| !edges.iter().any(|edge| edge.to == task.id));
    for task in tasks.iter_mut() {
        keep_resident(&mut task.program, kmeans.clone())?;
    }
    edges.clear();
    *root_task_id = tasks.first().ok_or("model has no resident tasks")?.id;
    Ok(())
}

/// Make `program`, a scan of a model's rows, keep them for its k-means instead of sending them.
#[cfg(feature = "kmeans")]
fn keep_resident(
    program: &mut TaskProgram,
    kmeans: wcol_exec::kernels::kmeans::KMeansConfig,
) -> WcolResult<()> {
    use wcol_exec::tasks::scan::program::{Keep, RowSend, Rows, ScanOutput};
    let TaskProgram::Scan(scan) = program else {
        return Err("a model reads its rows with scan tasks".into());
    };
    let ScanOutput::Rows(Rows {
        keep: Keep::All,
        send: send @ RowSend::Coordinator,
        ..
    }) = &mut scan.output
    else {
        return Err("resident input must be a row projection".into());
    };
    *send = RowSend::Resident(kmeans);
    Ok(())
}

/// The planner config of a job on at most `max_nodes` scans.
fn job_config(
    max_nodes: u32,
    min_bytes_per_node: Option<u64>,
    hash_reducers: Option<u32>,
    hints: &PlannerHints,
) -> WcolResult<PhysicalPlannerConfig> {
    let mut config = PhysicalPlannerConfig::for_coordinator(max_nodes);
    apply_planner_hints(&mut config, hints);
    if let Some(bytes) = min_bytes_per_node {
        if bytes == 0 {
            return Err(bad_input("min_bytes_per_node must be at least 1"));
        }
        config.min_bytes_per_node = bytes;
    }
    if let Some(reducers) = hash_reducers {
        config.hash_aggregate.reducers = Some(reducers);
    }
    Ok(config)
}

fn finalizer_for_single_file_layout(
    exec: &ExecutionPlan,
    layout: &OutputLayout,
) -> OutputFinalizer {
    if !matches!(layout, OutputLayout::SingleFile) {
        return OutputFinalizer::None;
    }
    let ExecutionPlan::Graph {
        tasks,
        edges,
        root_output,
        ..
    } = exec
    else {
        return OutputFinalizer::None;
    };
    if !matches!(root_output, RootOutputKind::Parquet) {
        return OutputFinalizer::None;
    }
    let shard_ids = crate::plan::execution_graph::parquet_export_shard_task_ids(tasks, edges);
    if shard_ids.len() > 1 {
        return concat_finalizer_for_graph_tasks(&shard_ids);
    }
    OutputFinalizer::None
}

/// Planner ids of a table's `objects`, in its order. One object keeps the table's name.
fn object_ids(table: &str, objects: usize) -> Vec<String> {
    match objects {
        1 => vec![table.to_string()],
        n => (0..n).map(|index| format!("{table}#{index}")).collect(),
    }
}

/// The tables of `request`, their objects `files` in the tables' order, each table's columns
/// read as it types them, before any table step's. An Iceberg table's objects are the data files
/// of its own of `iceberg`, which are in the tables' order too.
fn job_tables(
    request: &JobRequest,
    files: &[TableFile],
    iceberg: &[IcebergTable],
) -> WcolResult<Sources> {
    let mut sources = Sources::default();
    let (mut rest, mut iceberg) = (files, iceberg.iter());
    let mut take = |files: usize| {
        let (own, after) = rest
            .split_at_checked(files)
            .ok_or("fewer files than the job has source objects")?;
        rest = after;
        WcolResult::Ok(own)
    };
    for source in request.sources() {
        let table = &source.table;
        let read: Vec<_> = match &source.location {
            TableLocation::Objects(objects) => {
                let own = take(objects.len())?;
                #[cfg(feature = "csv")]
                if own.len() > 1 && own.iter().any(|file| matches!(file, TableFile::Csv(_))) {
                    return Err(refused(format!(
                        "table {table} has several files: a table of CSV has one"
                    )));
                }
                (own.iter().map(|file| typed_file(file, &source.types)))
                    .collect::<WcolResult<_>>()?
            }
            TableLocation::Iceberg(_) => {
                let iceberg = iceberg
                    .next()
                    .ok_or("an Iceberg table without its metadata")?;
                if iceberg.file_count() == 0 {
                    sources.add_empty(table, iceberg.without_rows());
                    continue;
                }
                iceberg.data_files(take(iceberg.file_count())?)?
            }
        };
        let ids = object_ids(table, read.len());
        sources.add_own(table, ids.into_iter().zip(read).collect());
    }
    if !rest.is_empty() || iceberg.next().is_some() {
        return Err("more files or Iceberg tables than the job has".into());
    }
    Ok(sources)
}

/// `file` with each column `types` names read as its type.
fn typed_file(file: &TableFile, types: &[(String, Logical)]) -> WcolResult<TableFile> {
    Ok(match file {
        TableFile::Parquet(footer) => TableFile::Parquet(typed_footer(footer, types)?),
        #[cfg(feature = "csv")]
        TableFile::Csv(csv) => TableFile::Csv(typed_csv(csv, types)?),
    })
}

/// `footer` with each column `types` names read as its type: a DATE of an INT32, a TIMESTAMP
/// of an INT64, each of a column the file declares a plain integer.
fn typed_footer(footer: &Arc<Plan>, types: &[(String, Logical)]) -> WcolResult<Arc<Plan>> {
    if types.is_empty() {
        return Ok(Arc::clone(footer));
    }
    let mut typed = Plan::clone(footer);
    for (name, logical) in types {
        let leaf = leaf_to_type(&mut typed.leaves, name)?;
        let physical = match logical {
            Logical::Date => Some(INT32),
            Logical::Timestamp { .. } => Some(INT64),
            _ => None,
        };
        if Some(leaf.physical) != physical
            || !matches!(leaf.logical, Logical::None | Logical::Integer { .. })
        {
            let message = format!("{name} is not a plain integer to read as {logical}");
            return Err(bad_input(message));
        }
        leaf.logical = *logical;
    }
    Ok(Arc::new(typed))
}

/// `csv` with each column `types` names read as text, whatever its samples hold.
#[cfg(feature = "csv")]
fn typed_csv(csv: &Arc<CsvFile>, types: &[(String, Logical)]) -> WcolResult<Arc<CsvFile>> {
    let mut typed = Arc::clone(csv);
    for (name, logical) in types {
        let leaf = leaf_to_type(&mut Arc::make_mut(&mut typed).leaves, name)?;
        if *logical != Logical::String {
            let message = format!("{name} of a CSV file can be typed VARCHAR alone");
            return Err(refused(message));
        }
        (leaf.physical, leaf.logical) = Kind::Text.types();
    }
    Ok(typed)
}

/// The column of `leaves` that a source's `types` call `name`.
fn leaf_to_type<'a>(leaves: &'a mut [Leaf], name: &str) -> WcolResult<&'a mut Leaf> {
    let unknown = || bad_input(format!("no column {name} to type"));
    (leaves.iter_mut().find(|leaf| leaf.name == name)).ok_or_else(unknown)
}

/// The one table `query` reads.
fn one_table<'a>(query: &Query<'a>) -> WcolResult<&'a str> {
    match query.from {
        Reads::Table(table) => Ok(table.0),
        Reads::Join(_) => Err(refused("a model of a JOIN")),
    }
}

/// `{"kind":..,"sources":[{"bucket":..,"key":..} | {"url":..} | {"iceberg":..}]}` for the host, in
/// the tables' order: where a catalog names a table, its data files are the sources there.
pub fn job_sources_json(request: &JobRequest) -> String {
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
    let sources: Vec<serde_json::Value> = (request.sources().iter())
        .flat_map(|source| match &source.location {
            TableLocation::Objects(objects) => objects.iter().map(object).collect(),
            TableLocation::Iceberg(name) => vec![serde_json::json!({ "iceberg": {
                "catalog": name.catalog,
                "namespace": name.namespace,
                "table": name.table,
            } })],
        })
        .collect();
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
    value.to_string()
}

/// After SQL `ORDER BY`, `LIMIT`, and offset, ask the root for `row_cap + 1` rows.
/// `row_cap == 0` leaves the plan unchanged. A footer-only answer has no root program.
fn tighten_root_row_cap(exec: &mut ExecutionPlan, row_cap: u32) -> WcolResult<()> {
    if row_cap == 0 {
        return Ok(());
    }
    let ExecutionPlan::Graph {
        tasks,
        root_task_id,
        ..
    } = exec
    else {
        return Ok(());
    };
    let want = u64::from(row_cap) + 1;
    let root = tasks
        .iter_mut()
        .find(|task| task.id == *root_task_id)
        .ok_or("json graph has no root task")?;
    let TaskProgram::Finaliser(finaliser) = &mut root.program else {
        return Err("json root is not a finaliser".into());
    };
    cap_steps(&mut finaliser.steps, want);
    Ok(())
}

/// Fetch at most `want` rows: the steps' limit, or a new one.
fn cap_steps(steps: &mut Vec<CoordinatorStep>, want: u64) {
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
}

/// Execution graph wire plus its result-column trailer.
pub fn encode_graph_with_columns(exec: &ExecutionPlan, columns: &[ResultColumn]) -> Vec<u8> {
    let mut out = encode_execution_plan_wire(exec);
    let columns = encode_result_columns(columns);
    out.extend_from_slice(&(columns.len() as u32).to_le_bytes());
    out.extend_from_slice(&columns);
    out
}

fn push_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
    out.extend_from_slice(bytes);
}

fn push_group_bytes(out: &mut Vec<u8>, groups: GroupBytes) {
    let (kind, bytes) = match groups {
        GroupBytes::Estimate(bytes) => (0, bytes),
        GroupBytes::UpperBound(bytes) => (1, bytes),
    };
    out.push(kind);
    out.extend_from_slice(&bytes.to_le_bytes());
}

/// Host wire: `u8` kind, then
/// - `0` json: `u32` row cap, bytes graph;
/// - `1` parquet: str bucket, str prefix, bytes graph;
/// - `3` model: str name, options, bytes graph;
/// - `4` json step: `u32` row cap, bytes graph (a step, [`JobPlan::StepJson`]);
/// - `5` parquet step: as `1`, its graph a step.
///
/// Kinds `0`, `1`, `4` and `5` end with the group state's bytes ([`GroupBytes`]), a `u8`, `0` an
/// estimate or `1` an upper bound, then the `u64`: the host uses them to pick where reducers
/// run, and to refuse a query that would not fit.
pub fn encode_job_plan(plan: &JobPlan) -> Vec<u8> {
    let mut out = Vec::new();
    match plan {
        JobPlan::Json {
            exec,
            columns,
            row_cap,
            group_bytes,
        } => {
            out.push(0);
            out.extend_from_slice(&row_cap.to_le_bytes());
            push_bytes(&mut out, &encode_graph_with_columns(exec, columns));
            push_group_bytes(&mut out, *group_bytes);
        }
        JobPlan::StepJson {
            exec,
            columns,
            row_cap,
            group_bytes,
        } => {
            out.push(4);
            out.extend_from_slice(&row_cap.to_le_bytes());
            push_bytes(&mut out, &encode_graph_with_columns(exec, columns));
            push_group_bytes(&mut out, *group_bytes);
        }
        JobPlan::Parquet {
            exec,
            columns,
            bucket,
            prefix,
            group_bytes,
        }
        | JobPlan::StepParquet {
            exec,
            columns,
            bucket,
            prefix,
            group_bytes,
        } => {
            out.push(if matches!(plan, JobPlan::Parquet { .. }) {
                1
            } else {
                5
            });
            push_bytes(&mut out, bucket.as_bytes());
            push_bytes(&mut out, prefix.as_bytes());
            push_bytes(&mut out, &encode_graph_with_columns(exec, columns));
            push_group_bytes(&mut out, *group_bytes);
        }
        JobPlan::CreateModel {
            exec,
            columns,
            name,
            options,
        } => {
            out.push(3);
            push_bytes(&mut out, name.as_bytes());
            out.extend_from_slice(&options.clusters.to_le_bytes());
            out.extend_from_slice(&options.max_iterations.to_le_bytes());
            out.extend_from_slice(&options.seed.to_le_bytes());
            out.extend_from_slice(&options.tolerance.to_le_bytes());
            push_bytes(&mut out, &encode_graph_with_columns(exec, columns));
        }
    }
    out
}

/// A host planning request: the job, its files, and the host's planner overrides.
pub struct PlanRequest {
    pub max_nodes: u32,
    pub batch_rows: u32,
    pub job: Job,
    /// One file per object of the job's tables, in their order.
    pub files: Vec<TableFile>,
    /// The job's Iceberg tables, in the order it names them: their data files are among those
    /// objects, where the job names the table.
    pub iceberg: Vec<IcebergTable>,
    /// The Iceberg table the job appends to, if it does.
    pub append: Option<AppendTarget>,
    pub min_bytes_per_node: Option<u64>,
    pub hash_reducers: Option<u32>,
}

/// Host input: `u32` max nodes, `u32` batch rows, bytes job JSON, `u32` footer count, then
/// per footer `u64` file size and bytes footer (each table's in the job's order), then `u32`
/// table count and bytes per table: its Iceberg ones, as
/// `iceberg_table` gave them, then bytes: the table it appends to, as `iceberg_append` gave it,
/// or none. Optional trailing `u32` min
/// bytes per node; a second trailing `u32` is a hash-reducer override (`0` omits).
fn parse_plan_request(input: &[u8]) -> WcolResult<PlanRequest> {
    let mut cur = input;
    let max_nodes = take_u32(&mut cur)?;
    let batch_rows = take_u32(&mut cur)?;
    let job = take_job(&mut cur)?;
    let files = take_footers(&mut cur)?.into_iter().map(TableFile::Parquet);
    let files = files.collect();
    let iceberg = (take_byte_list(&mut cur)?.into_iter())
        .map(IcebergTable::parse)
        .collect::<WcolResult<_>>()?;
    let append = take_bytes(&mut cur)?;
    let append = (!append.is_empty())
        .then(|| AppendTarget::parse(append))
        .transpose()?;
    let min_raw = if cur.is_empty() {
        None
    } else {
        Some(take_u32(&mut cur)?)
    };
    let hash_raw = if cur.is_empty() {
        None
    } else {
        Some(take_u32(&mut cur)?)
    };
    if !cur.is_empty() {
        return Err("trailing bytes after job plan request".into());
    }
    let min_bytes_per_node = match (min_raw, hash_raw) {
        (None, None) => None,
        (Some(0), Some(_)) => None,
        (Some(0), None) => return Err(bad_input("min_bytes_per_node must be at least 1")),
        (Some(bytes), _) => Some(u64::from(bytes)),
        (None, Some(_)) => None,
    };
    Ok(PlanRequest {
        max_nodes,
        batch_rows,
        job,
        files,
        iceberg,
        append,
        min_bytes_per_node,
        hash_reducers: hash_raw.filter(|&count| count > 0),
    })
}

/// Host input: `u32` step count, then each step's root row frames as bytes, in the order the
/// steps ran ([`plan_next`]); then [`parse_plan_request`] input. Output: [`encode_job_plan`].
pub fn plan_job_wire(input: &[u8]) -> WcolResult<Vec<u8>> {
    let mut cur = input;
    let steps = take_byte_list(&mut cur)?;
    Ok(encode_job_plan(&plan_next(
        &parse_plan_request(cur)?,
        &steps,
    )?))
}

/// How a job writes its files. On Workers they stay as they were. The native host writes them to a
/// disk, where Snappy makes ClickBench's hits a third of the size or less, and in fewer row groups:
/// the file's footer grows by each of them, and is held until the end. A row group gathers there,
/// in pages of the rows held, up to an eighth of the memory. A partitioned export's scan has
/// several files open, so theirs end with each write.
fn export_format(rows: u32, partitioned: bool, config: &PhysicalPlannerConfig) -> ExportFormat {
    let plain = ExportFormat::plain(rows);
    match config.cross_slot {
        CrossSlot::DoRpcWcs | CrossSlot::DoFetchWcs => plain,
        CrossSlot::Thread if partitioned => ExportFormat {
            codec: Codec::Snappy,
            ..plain
        },
        CrossSlot::Thread => {
            let share = config.memory.unwrap_or(usize::MAX) / 8;
            let row_group_bytes = share.clamp(2 << 20, 16 << 20) as u32;
            ExportFormat {
                row_group_rows: rows,
                row_group_bytes,
                held_bytes: row_group_bytes / 4,
                codec: Codec::Snappy,
            }
        }
    }
}

fn apply_planner_hints(config: &mut PhysicalPlannerConfig, hints: &PlannerHints) {
    if let Some(enabled) = hints.group_spill {
        config.hash_aggregate.group_spill_enabled = enabled;
    }
    if let Some(bytes) = hints.target_group_bytes {
        config.hash_aggregate.target_group_bytes = bytes;
    }
    // A job planned for the native host moves its cross-slot edges between threads. Workers
    // refuse the plan (the coordinator does not know the transport), so nothing runs it there.
    if hints.host == Host::Native {
        config.cross_slot = CrossSlot::Thread;
        config.fetch_depth = NATIVE_FETCH_DEPTH;
        config.reads_ahead = Some(NATIVE_READS_AHEAD);
        // It sizes its reducers' tables when it opens the graph, unless the job fixes their target.
        if hints.target_group_bytes.is_none() {
            config.hash_aggregate.tables = Tables::HostShare;
        }
    }
    if let Some(reducers) = hints.hash_reducers {
        config.hash_aggregate.reducers = Some(reducers);
    }
    if let Some(memory) = hints.memory_bytes {
        config.within(memory);
    }
}

/// Host input: `u32` footer count, then per footer `u64` file_size + bytes thrift footer.
/// Page copy reads only the footers, and each file's size places its footer.
pub fn concat_program_wire(input: &[u8]) -> WcolResult<Vec<u8>> {
    let mut cur = input;
    let count = take_u32(&mut cur)? as usize;
    let mut footers = Vec::with_capacity(count);
    for _ in 0..count {
        let file_size = take_u64(&mut cur)?;
        let footer_bytes = take_bytes(&mut cur)?;
        let plan = wcol_parquet::plan_footer(footer_bytes, file_size)
            .map_err(|err| WcolError::from(err).context("footer"))?;
        footers.push(plan);
    }
    crate::plan::parquet_concat::concat_program_from_footers(&footers)
}

/// Host requests' fields: little-endian integers, and bytes after their `u32` length. A request
/// cut short is its host's bug.
fn take<'a>(cur: &mut &'a [u8], len: usize) -> WcolResult<&'a [u8]> {
    if cur.len() < len {
        return Err("plan request is truncated".into());
    }
    let (head, tail) = cur.split_at(len);
    *cur = tail;
    Ok(head)
}

/// A `u32` count, then each one's bytes.
pub(crate) fn take_byte_list<'a>(cur: &mut &'a [u8]) -> WcolResult<Vec<&'a [u8]>> {
    let count = take_u32(cur)?;
    (0..count).map(|_| take_bytes(cur)).collect()
}

/// Objects' footers as a host lists them: their count, then each one's size and footer bytes.
pub(crate) fn take_footers(cur: &mut &[u8]) -> WcolResult<Vec<Arc<Plan>>> {
    let count = take_u32(cur)? as usize;
    let mut footers = Vec::with_capacity(count.min(1024));
    for _ in 0..count {
        let file_size = take_u64(cur)?;
        let footer = take_bytes(cur)?;
        let plan = wcol_parquet::plan_footer(footer, file_size)
            .map_err(|err| WcolError::from(err).context("parquet footer"))?;
        footers.push(Arc::new(plan));
    }
    Ok(footers)
}

pub(crate) fn take_u64(cur: &mut &[u8]) -> WcolResult<u64> {
    let bytes = take(cur, 8)?;
    Ok(u64::from_le_bytes(bytes.try_into().expect("8 bytes")))
}

pub(crate) fn take_u32(cur: &mut &[u8]) -> WcolResult<u32> {
    let bytes = take(cur, 4)?;
    Ok(u32::from_le_bytes(bytes.try_into().expect("4 bytes")))
}

/// A host request's job: the bytes of its JSON.
pub(crate) fn take_job(cur: &mut &[u8]) -> WcolResult<Job> {
    let body = std::str::from_utf8(take_bytes(cur)?).map_err(|_| bad_input("job is not UTF-8"))?;
    Ok(job_sources(body)?.0)
}

pub(crate) fn take_bytes<'a>(cur: &mut &'a [u8]) -> WcolResult<&'a [u8]> {
    let len = take_u32(cur)? as usize;
    take(cur, len)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::job::parse_hints;
    use wcol_data::error::ErrorClass;

    /// A job's files go to its prefix as it lays them out; an append needs its table.
    #[test]
    fn an_export_goes_to_its_prefix_or_its_table() {
        let to = ExportTo::Prefix {
            bucket: "b".into(),
            prefix: "p/".into(),
        };
        let layout = Some(OutputLayout::SingleFile);
        let destination = Destination::of(&to, &layout, None).unwrap();
        assert_eq!(destination.bucket, "b");
        assert_eq!(destination.prefix, "p/");
        assert!(destination.append.is_none());
        assert_eq!(destination.layout, layout);

        let table = crate::plan::job::IcebergName {
            catalog: "c".into(),
            namespace: vec!["n".into()],
            table: "t".into(),
        };
        let unknown = Destination::of(&ExportTo::Append(table), &layout, None);
        assert!(unknown.is_err(), "an append the host gave no table for");
    }

    fn hint(config: &mut PhysicalPlannerConfig, body: &str) -> WcolResult<()> {
        let hints = parse_hints(&serde_json::from_str(body).unwrap())?;
        apply_planner_hints(config, &hints);
        Ok(())
    }

    fn hinted(body: &str) -> WcolResult<crate::plan::physical_plan::HashAggregateConfig> {
        let mut config = PhysicalPlannerConfig::default();
        hint(&mut config, body)?;
        Ok(config.hash_aggregate)
    }

    fn spill_after(body: &str) -> bool {
        hinted(body).unwrap().group_spill_enabled
    }

    /// Without the `kmeans` feature, CREATE MODEL is refused at planning, saying why.
    #[cfg(not(feature = "kmeans"))]
    #[test]
    fn create_model_without_kmeans_is_refused() {
        let body = r#"{"sources":{"t":{"key":"http://x/t.parquet"}},"sql":"CREATE MODEL m OPTIONS (model_type='kmeans', num_clusters=2) AS SELECT d, p FROM t"}"#;
        let (job, _) = job_sources(body).unwrap();
        let Err(error) = plan_job(&job, &[], 4, 1024, None, None) else {
            panic!("CREATE MODEL planned without the kmeans feature");
        };
        assert_eq!(error.class(), ErrorClass::Refused);
        assert!(error.to_string().contains("kmeans feature"), "{error}");
    }

    #[test]
    fn group_spill_defaults_on_and_job_can_turn_it_off() {
        assert!(spill_after(r#"{"sql":"SELECT 1"}"#));
        assert!(spill_after(r#"{"groupSpill":true}"#));
        assert!(!spill_after(r#"{"groupSpill":false}"#));
    }

    #[test]
    fn a_mistyped_hint_is_refused_by_name() {
        for (field, value) in [
            ("groupSpill", r#""false""#),
            ("targetGroupBytes", "1.5"),
            ("hashReducers", r#""8""#),
            ("hashReducers", "4294967304"),
            ("memoryBytes", "-1"),
        ] {
            let error = hinted(&format!(r#"{{"{field}":{value}}}"#)).unwrap_err();
            assert_eq!(error.class(), ErrorClass::BadInput, "{field}: {value}");
            assert!(error.as_str().contains(field), "{field}: {value}: {error}");
        }
        let unset = r#"{"groupSpill":null,"targetGroupBytes":null,"hashReducers":0}"#;
        assert_eq!(hinted(unset), hinted("{}"));
    }

    #[test]
    fn a_native_host_sizes_its_reducers_tables_unless_the_job_fixes_their_target() {
        let tables = |body: &str| hinted(body).unwrap().tables;
        assert_eq!(tables(r#"{"sql":"SELECT 1"}"#), Tables::Planned);
        assert_eq!(tables(r#"{"host":"native"}"#), Tables::HostShare);
        let fixed = r#"{"host":"native","targetGroupBytes":2048}"#;
        assert_eq!(tables(fixed), Tables::Planned);
    }

    /// Workers' files stay as they are, uncompressed.
    #[test]
    fn only_a_native_hosts_export_is_compressed_and_gathers_its_row_groups() {
        let format = |body: &str, partitioned| {
            let mut config = PhysicalPlannerConfig::default();
            hint(&mut config, body).unwrap();
            export_format(1000, partitioned, &config)
        };
        let plain = ExportFormat::plain(1000);
        assert_eq!(format("{}", false), plain);
        assert_eq!(format(r#"{"memoryBytes":67108864}"#, false), plain);
        let gathered = |memory: &str| {
            let format = format(memory, false);
            assert_eq!((format.row_group_rows, format.codec), (1000, Codec::Snappy));
            (format.row_group_bytes >> 20, format.held_bytes >> 20)
        };
        assert_eq!(gathered(r#"{"host":"native"}"#), (16, 4));
        assert_eq!(
            gathered(r#"{"host":"native","memoryBytes":67108864}"#),
            (8, 2)
        );
        let snappy = ExportFormat {
            codec: Codec::Snappy,
            ..plain
        };
        assert_eq!(format(r#"{"host":"native"}"#, true), snappy);
    }

    #[test]
    fn a_native_host_reads_one_buffer_ahead() {
        let window = |body: &str| {
            let mut config = PhysicalPlannerConfig::default();
            hint(&mut config, body).unwrap();
            (config.fetch_depth, config.reads_ahead)
        };
        assert_eq!(window(r#"{"sql":"SELECT 1"}"#), (8, None));
        assert_eq!(
            window(r#"{"host":"native"}"#),
            (NATIVE_FETCH_DEPTH, Some(NATIVE_READS_AHEAD))
        );
    }

    #[test]
    fn a_hosts_memory_sizes_the_plan_to_it() {
        let config = |body: &str| {
            let mut config = PhysicalPlannerConfig::for_coordinator(4);
            hint(&mut config, body).unwrap();
            config
        };
        let mut within = PhysicalPlannerConfig::for_coordinator(4);
        within.within(256 << 20);
        assert_eq!(config(r#"{"memoryBytes":268435456}"#), within);
        let unbounded = PhysicalPlannerConfig::for_coordinator(4);
        assert_eq!(config(r#"{"sql":"SELECT 1"}"#), unbounded);
        assert_eq!(config(r#"{"memoryBytes":0}"#), unbounded);
    }

    /// SQL that does not parse is refused where it stops, whether the job is planned or its
    /// answer typed.
    #[cfg(feature = "native")]
    #[test]
    fn typing_an_answer_refuses_sql_that_does_not_parse_as_planning_does() {
        let body = r#"{"sources":{"t":{"key":"http://x/t.parquet"}},"sql":"SELECT FROM t","output":{"format":"json"}}"#;
        let footer = Plan {
            rows: 0,
            leaves: Vec::new(),
            field_ids: Vec::new(),
            row_groups: Vec::new(),
            deleted: Vec::new(),
            chunks: Vec::new(),
            min_bytes: Vec::new(),
            max_bytes: Vec::new(),
        };
        let host = PlanRequest {
            max_nodes: 1,
            batch_rows: 1024,
            job: job_sources(body).unwrap().0,
            files: vec![TableFile::Parquet(Arc::new(footer))],
            iceberg: Vec::new(),
            append: None,
            min_bytes_per_node: None,
            hash_reducers: None,
        };
        let typed = answer_types(&host, &[]).unwrap_err();
        assert_eq!(typed.class(), ErrorClass::Refused);
        assert!(typed.as_str().ends_with(" at 7"), "{typed}");
        assert_eq!(Some(typed), plan_rows(&host, &[]).err());
    }

    #[test]
    fn a_json_root_caps_its_fetch() {
        let capped = |mut steps: Vec<CoordinatorStep>| {
            cap_steps(&mut steps, 11);
            steps
        };
        let limited = capped(vec![CoordinatorStep::Limit {
            skip: 3,
            fetch: Some(100),
        }]);
        assert_eq!(
            limited,
            vec![CoordinatorStep::Limit {
                skip: 3,
                fetch: Some(11)
            }]
        );
        let unlimited = capped(vec![CoordinatorStep::Project(vec![1, 0])]);
        assert_eq!(
            unlimited,
            vec![
                CoordinatorStep::Project(vec![1, 0]),
                CoordinatorStep::Limit {
                    skip: 0,
                    fetch: Some(11)
                }
            ]
        );
    }
}
