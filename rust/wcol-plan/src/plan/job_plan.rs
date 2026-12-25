//! Plan a `POST /jobs` request (see `docs/job-api.md`) on the coordinator.
//!
//! The host asks [`job_sources`] which objects to read footers from, fetches them, and calls
//! [`plan_job`]. A `json` or `parquet` job becomes one execution graph: its root prints rows,
//! or every task (or the root) writes a Parquet object. No SQL reaches a node. Some jobs run
//! steps first, graphs whose root rows the host hands back to [`plan_next`] for the next.

mod export;
#[cfg(feature = "kmeans")]
mod model;
mod tables;
mod wire;

pub(crate) use wire::take_footers;
pub use wire::{concat_program_wire, encode_graph_with_columns, encode_job_plan, plan_job_wire};
#[cfg(feature = "iceberg")]
pub(crate) use wire::{take_byte_list, take_job, take_u32};

use crate::plan::refusal::{bad_input, refused};
use export::plan_export;
#[cfg(feature = "kmeans")]
use model::plan_model;
use std::sync::Arc;
use tables::job_tables;

#[cfg(feature = "native")]
use crate::plan::column_types::stored_type;
use crate::plan::distributed::estimate_output_bytes;
use crate::plan::execution_graph::{write_json_at_root, ExecutionPlan, TaskProgram};
use crate::plan::fingerprint_keys::{fingerprint_query, has_row_ids, top_counts};
use crate::plan::iceberg_append::AppendTarget;
use crate::plan::iceberg_table::IcebergTable;
use crate::plan::job::{
    parse_job, ExportTo, Host, Job, JobRequest, NamedObject, ObjectLocation, PlannerHints,
    TableLocation,
};
use crate::plan::join_plan::{plan_join, PlannedJoin};
use crate::plan::late_rows::{plan_late_pick, plan_late_read, LateOutput};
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
use wcol_data::error::WcolResult;
use wcol_exec::program::result_columns::ResultColumn;
use wcol_exec::program::row_id::MAX_SOURCES;
use wcol_exec::tasks::finalise::coordinator::CoordinatorStep;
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
            Self::Table(planned, read, table) => {
                let planned = PlannedQuery::clone(planned);
                let (mut exec, plan, columns) =
                    plan_logical_job(planned, read, config.max_nodes, batch_rows, config)?;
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
    // What planning reads of the table's files, and the query's one graph over that.
    let derive = || Table::new(&planned.0.table, table.files());
    let whole =
        |read, planned| Next::Query(Planned::Table(Box::new(planned), Box::new(read), table));
    // A few of a column's most counted groups, as far as the query says, are an aggregate's, so
    // no late read picks its rows. The table's statistics judge the rest, and are derived once:
    // the graph that runs next is planned over the same ones.
    if let (Some(LateOutput::Rows), Some(_)) = (late, top_counts(&planned.0)) {
        let read = derive()?;
        let fewest_rows = config.fingerprint_rows;
        let query = fingerprint_query(&planned, &read.catalog, &read.metadata, fewest_rows)
            .filter(|_| has_row_ids(&read));
        return match (query, steps) {
            (None, []) => Ok(whole(read, planned)),
            (Some(query), []) => {
                let (mut exec, plan, columns) =
                    plan_logical_job(query.pick, &read, config.max_nodes, batch_rows, config)?;
                table.place(&mut exec)?;
                Ok(Next::Groups(exec, columns, plan.estimated_group_bytes()))
            }
            (Some(query), [picked]) => {
                let start = table.places().start;
                match query.read_back(objects, start, picked, batch_rows, config)? {
                    Some((mut exec, columns)) => {
                        table.place(&mut exec)?;
                        Ok(Next::ReadBack(exec, columns))
                    }
                    // Groups tie at the cut: the query's one graph orders them by text.
                    None => Ok(whole(read, planned)),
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
            None => Ok(whole(derive()?, planned)),
        },
        (Some(output), [picked]) => {
            let start = table.places().start;
            let (mut exec, columns) =
                plan_late_read(&planned, objects, start, picked, batch_rows, config, output)?;
            table.place(&mut exec)?;
            Ok(Next::ReadBack(exec, columns))
        }
        (None, []) => Ok(whole(derive()?, planned)),
        _ => Err("more step results than the job has steps".into()),
    }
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
    if let Some(rows) = hints.fingerprint_rows {
        config.fingerprint_rows = rows;
    }
}

#[cfg(test)]
mod tests;
