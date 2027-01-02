//! A set operation as planning runs it: a UNION ALL, whose reader takes each row once if the
//! duplicates go, or the groups that are on the sides an INTERSECT or EXCEPT asks for. Each
//! operand is a step of the job that writes its rows to the one table all of them write
//! ([`super::Nesting::Operand`]), in no order, which the reader reads as it reads any table. A pure
//! rewrite of the syntax tree, which [`super::unnest`] applies.

use super::inline::{grouped, has_window};
use super::lower::same_name;
use super::plan::output_name;
use super::unnest::Ctes;
use super::{
    AggFn, Expr, Ident, Name, Names, PlanError, SelectItem, SetOp, SetOpKind, Source, Stem, Written,
};
use wcol_predicate::CmpOp;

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
        unwrap(operand);
        // Fewer rows to write, and the reader drops the rest of the duplicates.
        operand.distinct |= distinct && only_filters(operand);
    }
    *op = SetOpKind::UnionAll;
    query.distinct = distinct;
    Ok(())
}

/// `SELECT * FROM (left op right)` of an INTERSECT or EXCEPT as the groups of both queries' rows,
/// each row beside the side it is of, 0 or 1: those of rows of both, or of the left alone. GROUP
/// BY takes a NULL as equal to another, as a set operation does.
pub(super) fn sides<'a>(
    query: &mut Written<'a>,
    ctes: &Ctes<'a>,
    names: &'a Names,
) -> Result<(), PlanError> {
    let Source::SetOp(SetOp { op, operands }) = &mut query.from.source else {
        return Ok(());
    };
    let columns = column_names(&operands[0].query, ctes, names).ok_or(PlanError::Unsupported(
        "an INTERSECT or EXCEPT whose columns only its table names, or two of one name",
    ))?;
    let side = Stem::Side.name();
    for (at, operand) in (0i64..).zip(operands) {
        let operand = &mut *operand.query;
        // Fewer rows to write, each of which counts once.
        operand.distinct |= only_filters(operand);
        operand.select.push(SelectItem {
            expr: Expr::Int(at),
            alias: Some(side),
        });
    }
    let is = |func, at| {
        Expr::compare(
            CmpOp::Eq,
            Expr::aggregate(func, Expr::Name(Name::Bare(side))),
            Expr::Int(at),
        )
    };
    query.having = Some(match op {
        SetOpKind::Intersect => Expr::And(Box::new(is(AggFn::Min, 0)), Box::new(is(AggFn::Max, 1))),
        _ => is(AggFn::Max, 0),
    });
    *op = SetOpKind::UnionAll;
    query.group_by = columns.iter().copied().map(Expr::bare).collect();
    query.select = columns.into_iter().map(named).collect();
    Ok(())
}

/// `query`, which only filters its rows, as the groups of the columns it selects: what a set
/// operation takes of it.
pub(super) fn each_once<'a>(query: &Written<'a>) -> Option<Written<'a>> {
    let rows = Written {
        distinct: false,
        order_by: Vec::new(),
        ..query.clone()
    };
    only_filters(&rows).then(|| Written {
        group_by: rows.select.iter().map(|item| item.expr.clone()).collect(),
        ..rows
    })
}

/// Reads through each `SELECT * FROM (query)` that `operand` is, and drops an ORDER BY that keeps
/// no rows.
pub(super) fn unwrap(operand: &mut Written<'_>) {
    while let Some(read) = only_read(operand) {
        *operand = read;
    }
    if operand.limit.is_none() && operand.offset.is_none() {
        operand.order_by.clear();
    }
}

pub(super) fn named(name: Ident<'_>) -> SelectItem<'_> {
    SelectItem {
        expr: Expr::Name(Name::Bare(name)),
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
            (star, _) if star.is_star() => {
                let own = source_names(&query.from.source, &ctes, names)?;
                columns.extend(star.star_of(&own)?);
            }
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
        Source::Made(made) => {
            let own = made.names().into_iter();
            Some(own.map(|name| names.add(name)).collect())
        }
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
    let whole = |item: &SelectItem<'_>| has_window(&item.expr) || item.expr.is_star();
    let cut = query.limit.is_some() || query.offset.is_some();
    !grouped(query) && !cut && !query.select.iter().any(whole)
}
