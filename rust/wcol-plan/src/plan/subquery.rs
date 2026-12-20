//! Uncorrelated subqueries in expressions, `x [NOT] IN (SELECT ...)` and `(SELECT ...)`. Each
//! runs before the query that reads it, as a step of the job ([`crate::plan::job_plan`]): a
//! graph of its own, whose root prints its rows for the host to hand back to the planner. Its
//! values then stand in its place as literals ([`inline`]). One the footer answers runs no graph.
//!
//! [`inline`]: crate::plan::sql_parser::inline

use crate::plan::execution_graph::ExecutionPlan;
use crate::plan::physical_plan::{PhysicalPlannerConfig, WcolPhysicalPlan};
use crate::plan::query_dispatch::{
    check_table, footer_columns, parse_sql, plan_logical_job, same_schema, sql_error,
};
use crate::plan::sql_parser::{plan_lowered, subquery, Answer, Inlined, Value, Written};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::{Entry, RowBatchWcsIngress};
use wcol_exec::tasks::finalise::json::{cell, Print, ResultColumn};
use wcol_parquet::Plan;

/// Values a subquery gives at most, and bytes of their text: an IN list is a filter's literals,
/// which each scan's program holds.
const MAX_VALUES: u64 = 10_000;
const MAX_TEXT_BYTES: usize = 1 << 20;

/// What a query job's subqueries answered, from the steps run so far.
pub enum Answered<'s> {
    /// Each one's values, by id, and the steps after theirs.
    All(Vec<Answer>, &'s [&'s [u8]]),
    /// The graph of the next to run, which prints its one result column, and its estimated
    /// group-state bytes.
    Next(ExecutionPlan, Vec<ResultColumn>, u64),
}

/// The subqueries of `sql`, a query of `table` over `objects`, answered in id order: from the
/// footer where it answers one, else from the next of `steps`, the root rows of the step graphs
/// run so far. The first left without an answer is the graph to run next.
pub fn answer_subqueries<'s>(
    sql: &str,
    table: &str,
    objects: &[(&str, &Plan)],
    steps: &'s [&'s [u8]],
    batch_rows: u32,
    config: &PhysicalPlannerConfig,
) -> WcolResult<Answered<'s>> {
    let written = parse_sql(sql)?;
    let mut answers: Vec<Answer> = Vec::new();
    let mut ran = 0;
    loop {
        let id = answers.len();
        let planned = plan_subquery(&written, id, &answers, table, objects, batch_rows, config)?;
        let Some((exec, plan, columns)) = planned else {
            return Ok(Answered::All(answers, &steps[ran..]));
        };
        let rows = match (&exec, steps.get(ran)) {
            (ExecutionPlan::Footer(rows), _) => rows.as_slice(),
            (ExecutionPlan::Graph { .. }, Some(rows)) => {
                ran += 1;
                rows
            }
            (ExecutionPlan::Graph { .. }, None) => {
                let group_bytes = plan.estimated_group_bytes();
                return Ok(Answered::Next(exec, columns, group_bytes));
            }
        };
        answers.push(values(rows, &columns[0])?);
    }
}

/// The graph of subquery `id` of `written`, a query of `table` over `objects`, the subqueries
/// before it answered by `answers`, or `None` when it has none of that id. Its root prints its
/// one column, at most one row past what is taken: past [`MAX_VALUES`] for IN, past one for a
/// value, so that more are refused.
fn plan_subquery(
    written: &Written<'_>,
    id: usize,
    answers: &[Answer],
    table: &str,
    objects: &[(&str, &Plan)],
    batch_rows: u32,
    config: &PhysicalPlannerConfig,
) -> WcolResult<Option<(ExecutionPlan, WcolPhysicalPlan, Vec<ResultColumn>)>> {
    let Some(Inlined {
        mut query,
        written,
        listed,
    }) = subquery(written, id, answers).map_err(sql_error)?
    else {
        return Ok(None);
    };
    check_table(query.from.0, table)?;
    let cap = if listed { MAX_VALUES + 1 } else { 2 };
    query.limit = Some(query.limit.map_or(cap, |limit| limit.min(cap)));
    let footer = same_schema(objects)?;
    let (logical, output) =
        plan_lowered(&query, &written, &footer_columns(footer)).map_err(sql_error)?;
    if output.len() != 1 {
        return Err(WcolError::new(
            ErrorClass::BadInput,
            format!("a subquery of {} columns, not one", output.len()),
        ));
    }
    let planned = plan_logical_job(
        logical,
        output,
        objects,
        config.max_nodes,
        batch_rows,
        config,
    )?;
    Ok(Some(planned))
}

/// The values of `column` in row frames `rows`, as literals, at most [`MAX_VALUES`] of them.
fn values(rows: &[u8], column: &ResultColumn) -> WcolResult<Answer> {
    if column.print != Print::Plain {
        return Err(refused(
            "a subquery of a DATE, TIME, TIMESTAMP, DECIMAL or UUID column",
        ));
    }
    let mut ingress = RowBatchWcsIngress::new();
    ingress.feed(rows)?;
    ingress.finish_feed()?;
    let (mut values, mut text) = (Vec::new(), 0);
    for batch in ingress.take_batches() {
        let mut storage = Vec::new();
        let view = batch.view_with(&mut storage);
        let found = (view.columns.iter())
            .find(|found| found.column() == column.column)
            .ok_or("a subquery's rows lack its column")?;
        let mask = batch.effective_selection_mask();
        for row in (0..view.row_count).filter(|&row| mask.is_selected(row)) {
            values.push(match cell(found, row)? {
                None => Value::Null,
                Some(Entry::Int(value)) => Value::Int(value),
                Some(Entry::Float(value)) => {
                    Value::float(value).ok_or_else(|| refused("a subquery's NaN or infinity"))?
                }
                Some(Entry::Bytes(bytes)) => {
                    text += bytes.len();
                    let text = std::str::from_utf8(bytes)
                        .map_err(|_| refused("a subquery's text that is not UTF-8"))?;
                    Value::Text(text.to_owned())
                }
            });
        }
    }
    if values.len() as u64 > MAX_VALUES || text > MAX_TEXT_BYTES {
        return Err(refused(format!(
            "a subquery of more than {MAX_VALUES} rows or {MAX_TEXT_BYTES} bytes of text"
        )));
    }
    Ok(values)
}

fn refused(why: impl Into<String>) -> WcolError {
    WcolError::new(ErrorClass::Refused, why.into())
}
