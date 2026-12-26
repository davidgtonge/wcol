//! A `CREATE MODEL` job's one graph: scans that keep their rows for k-means.

use super::tables::job_tables;
use super::{one_table, JobPlan, PlanRequest};
use crate::plan::execution_graph::{ExecutionPlan, TaskProgram};
use crate::plan::physical_plan::{PhysicalPlannerConfig, WcolPhysicalPlan};
use crate::plan::query_dispatch::{parse_sql, plan_inlined, plan_logical_job, sql_error};
use crate::plan::refusal::refused;
use crate::plan::sql_parser::{inline, KMeansOptions, Names};
use wcol_data::error::WcolResult;
use wcol_exec::program::result_columns::Print;

/// A CREATE MODEL's one graph: scans that keep the rows of `query_sql` for k-means.
#[cfg(feature = "kmeans")]
pub(super) fn plan_model(
    host: &PlanRequest,
    config: &PhysicalPlannerConfig,
    query_sql: &str,
    name: &str,
    options: &KMeansOptions,
) -> WcolResult<JobPlan> {
    use crate::plan::physical_plan::Shape;
    let sources = job_tables(&host.job.request, &host.files, &host.iceberg)?;
    let names = Names::default();
    let written = parse_sql(host.job.written(query_sql), &sources.shapes(), &names)?;
    let (query, items) = inline(&written, &[]).map_err(sql_error)?;
    let table = sources.table(one_table(&query)?)?;
    let leaves = table.files().leaves()?;
    let planned = plan_inlined(query, &items, leaves, &[]).map_err(|err| err.context("sql"))?;
    let table = table.planned(&planned.0.table)?;
    let (mut exec, plan, columns) =
        plan_logical_job(planned, &table, config.max_nodes, host.batch_rows, config)?;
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
