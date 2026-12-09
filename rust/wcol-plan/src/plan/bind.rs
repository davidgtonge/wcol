//! SQL text → engine IR: the columns a query reads and the shapes the planner accepts.
//! The engine does not parse SQL.

use crate::ir::{AggExpr, CatalogColumn};
use crate::plan::sql_parser::{parse_sql_v0, plan_query, Aggregate, Column, Filter, QueryPlan};

pub struct Needed {
    pub columns: Vec<u32>,
    pub grouped: bool,
}

struct Bound {
    aggregates: Vec<AggExpr>,
    group_by: Vec<u32>,
    select: Vec<u32>,
    referenced: Vec<u32>,
}

pub fn columns_for_sql(sql: &str, catalog: &[CatalogColumn]) -> Result<Needed, String> {
    let bound = bind(sql, catalog)?;
    reject_aggregate(&bound, catalog)?;
    Ok(Needed {
        columns: bound.referenced,
        grouped: !bound.group_by.is_empty(),
    })
}

fn bind(sql: &str, catalog: &[CatalogColumn]) -> Result<Bound, String> {
    let query =
        parse_sql_v0(sql).map_err(|err| format!("sql parse error at {}: {}", err.at, err.msg))?;
    let columns: Vec<Column<'_>> = catalog
        .iter()
        .map(|column| Column {
            name: &column.name,
            kind: column.kind,
        })
        .collect();
    let plan = plan_query(&query, &columns).map_err(|err| err.to_string())?;
    let referenced = referenced(&plan);
    Ok(Bound {
        aggregates: plan
            .aggregates
            .iter()
            .copied()
            .map(agg_from_parser)
            .collect(),
        group_by: plan.group_by,
        select: plan.select,
        referenced,
    })
}

fn agg_from_parser(aggregate: Aggregate) -> AggExpr {
    AggExpr {
        column: aggregate.column,
        kind: aggregate.kind,
        offset: aggregate.offset,
    }
}

fn referenced(plan: &QueryPlan<'_>) -> Vec<u32> {
    let mut ids = Vec::new();
    let mut push = |id: u32| {
        if !ids.contains(&id) {
            ids.push(id);
        }
    };
    for filter in &plan.filters {
        match filter {
            Filter::Compare { column, .. }
            | Filter::In { column, .. }
            | Filter::Like { column, .. } => push(*column),
        }
    }
    for column in &plan.group_by {
        push(*column);
    }
    for aggregate in &plan.aggregates {
        if let Some(column) = aggregate.column {
            push(column);
        }
    }
    ids
}

fn reject_aggregate(bound: &Bound, catalog: &[CatalogColumn]) -> Result<(), String> {
    if !bound.select.is_empty() {
        return Err("row projection is not supported".to_string());
    }
    if bound.aggregates.is_empty() {
        return Err("query has no aggregates".to_string());
    }
    crate::ops::query::validate_aggregate(&bound.group_by, &bound.aggregates, catalog)
}

#[cfg(test)]
mod tests;
