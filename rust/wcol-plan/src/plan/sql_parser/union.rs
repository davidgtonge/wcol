//! A UNION as planning runs it: a UNION ALL, whose reader takes each row once if the duplicates
//! go. Each operand is a step of the job that writes its rows to the one table all of them write
//! ([`super::Nesting::Operand`]), in no order, which the UNION's reader reads as it reads any
//! table. A pure rewrite of the syntax tree, which [`super::unnest`] applies.

use super::inline::{grouped, has_window};
use super::lower::same_name;
use super::plan::output_name;
use super::unnest::Ctes;
use super::{Expr, Ident, Names, PlanError, SelectItem, SetOp, SetOpKind, Source, Written};

/// `SELECT * FROM (operand UNION operand ...)` reading its columns by name, which an ORDER BY's
/// ordinals and a DISTINCT need, where the first operand's are known without its table. Those of
/// a UNION ALL that are not stay a `*`.
pub(super) fn union<'a>(
    query: &mut Written<'a>,
    ctes: &Ctes<'a>,
    names: &'a Names,
) -> Result<(), PlanError> {
    let Source::SetOp(SetOp { op, operands }) = &mut query.from.source else {
        return Ok(());
    };
    let distinct = match op {
        SetOpKind::Union => true,
        SetOpKind::UnionAll => false,
        SetOpKind::Intersect | SetOpKind::Except => return Ok(()),
    };
    match column_names(&operands[0].query, ctes, names) {
        Some(columns) => query.select = columns.into_iter().map(named).collect(),
        None if distinct => {
            return Err(PlanError::Unsupported(
                "a UNION whose columns only its table names, or two of one name",
            ))
        }
        None => {}
    }
    for operand in operands {
        let operand = &mut *operand.query;
        while let Some(read) = only_read(operand) {
            *operand = read;
        }
        if operand.limit.is_none() && operand.offset.is_none() {
            operand.order_by.clear();
        }
        // Fewer rows to write, and the reader drops the rest of the duplicates.
        operand.distinct |= distinct && only_filters(operand);
    }
    *op = SetOpKind::UnionAll;
    query.distinct = distinct;
    Ok(())
}

fn named(name: Ident<'_>) -> SelectItem<'_> {
    SelectItem {
        expr: Expr::Ident(name),
        alias: None,
    }
}

/// The names of `query`'s result columns, `ctes` the WITH queries around it: `None` where only
/// its table knows them, or two are alike.
fn column_names<'a>(
    query: &Written<'a>,
    ctes: &Ctes<'a>,
    names: &'a Names,
) -> Option<Vec<Ident<'a>>> {
    let own = query.from.with.iter().map(|cte| {
        let plain = cte.columns.is_empty();
        (cte.name, plain.then(|| cte.query.clone()))
    });
    let ctes: Ctes<'a> = ctes.iter().cloned().chain(own).collect();
    let mut columns = Vec::new();
    for item in &query.select {
        match (&item.expr, item.name()) {
            (Expr::Star, _) => columns.extend(source_names(&query.from.source, &ctes, names)?),
            (_, Some(name)) => columns.push(name),
            (expr, None) => columns.push(names.add(output_name(expr))),
        }
    }
    let twice = |(at, name): (usize, &Ident<'a>)| {
        columns[..at].iter().any(|before| same_name(*before, *name))
    };
    (!columns.iter().enumerate().any(twice)).then_some(columns)
}

/// The names of the columns `source` gives a `*`.
fn source_names<'a>(
    source: &Source<'a>,
    ctes: &Ctes<'a>,
    names: &'a Names,
) -> Option<Vec<Ident<'a>>> {
    match source {
        // A WITH query reads those before it.
        Source::Named(name) => {
            let at = ctes.iter().rposition(|(cte, _)| same_name(*cte, *name))?;
            column_names(ctes[at].1.as_ref()?, &ctes[..at].to_vec(), names)
        }
        Source::Nested { query, columns, .. } => {
            let mut own = column_names(query, ctes, names)?;
            for (own, renamed) in own.iter_mut().zip(columns) {
                *own = *renamed;
            }
            Some(own)
        }
        Source::SetOp(set_op) => column_names(&set_op.operands[0].query, ctes, names),
        Source::Join(_) | Source::OneRow => None,
    }
}

/// The query that `query` only reads: `SELECT * FROM (read)`.
fn only_read<'a>(query: &Written<'a>) -> Option<Written<'a>> {
    let Source::Nested {
        query: read,
        columns,
        ..
    } = &query.from.source
    else {
        return None;
    };
    let plain = Written {
        alias: query.alias,
        order_by: query.order_by.clone(),
        ..Written::plain(vec![Expr::Star], query.from.source.clone())
    };
    let cut = query.limit.is_some() || query.offset.is_some();
    (columns.is_empty() && !cut && *query == plain).then(|| (**read).clone())
}

/// Whether `query`'s rows are its source's that pass its filter, each its SELECT list.
fn only_filters(query: &Written<'_>) -> bool {
    let whole = |item: &SelectItem<'_>| has_window(&item.expr) || item.expr == Expr::Star;
    let cut = query.limit.is_some() || query.offset.is_some();
    !grouped(query) && !cut && !query.select.iter().any(whole)
}
