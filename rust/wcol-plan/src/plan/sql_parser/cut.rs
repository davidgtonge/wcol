//! `SELECT ... FROM (SELECT ..., ROW_NUMBER() OVER (...) AS rn FROM ...) WHERE rn <= 3`: a rank
//! told the most its one reader keeps of it ([`Window::at_most`]), so that the step which ranks
//! the rows holds the first of each partition, not all of them. The reader still filters them. A
//! pure rewrite of the syntax tree, after [`super::unnest`]'s others.
//!
//! The rows a limit drops are those of a greater rank, with every row after them in the
//! window's order. So it is right only where nothing else in the query reads them: each of its
//! windows is a ROW_NUMBER, RANK or DENSE_RANK of the same partition and order, which counts the
//! rows before a row alone, and it has no LIMIT or OFFSET, which would count them.

use super::fuse::conjuncts;
use super::lower::same_name;
use super::unnest::source_name;
use super::walk::{nested_mut, visit_all};
use super::{Expr, Ident, Join, Query, Source, Window, Written};
use wcol_predicate::CmpOp;

/// The most a WHERE lets a column be, and the table it names it with.
#[derive(Clone, Copy)]
struct Bound<'a> {
    table: Option<Ident<'a>>,
    column: Ident<'a>,
    most: u64,
}

/// Limits each rank in `query`'s nested queries that its one reader bounds.
pub(super) fn cut_ranks(query: &mut Written<'_>) {
    let mut reads = Vec::new();
    named_reads(query, &mut reads);
    cut_nested(query, &reads);
}

/// Each name `query`, and each query in it, reads in its FROM, with what its WHERE bounds of it.
fn named_reads<'a>(query: &mut Written<'a>, reads: &mut Vec<(Ident<'a>, Vec<Bound<'a>>)>) {
    for (source, bounds) in sources(query) {
        if let Source::Named(name) = source {
            reads.push((*name, bounds));
        }
    }
    for (_, nested) in nested_mut(query) {
        named_reads(nested, reads);
    }
}

/// A WITH query has one reader where one FROM of the statement names it, whatever a WITH nearer
/// that FROM hides: a name it hides is read by none.
fn cut_nested<'a>(query: &mut Written<'a>, reads: &[(Ident<'a>, Vec<Bound<'a>>)]) {
    for cte in &mut query.from.with {
        let mut named = reads.iter().filter(|(name, _)| same_name(*name, cte.name));
        if let (Some((_, bounds)), None) = (named.next(), named.next()) {
            cut(&mut cte.query, &cte.columns, bounds);
        }
    }
    for (source, bounds) in sources(query) {
        if let Source::Nested { query, columns, .. } = source {
            cut(query, columns, &bounds);
        }
    }
    for (_, nested) in nested_mut(query) {
        cut_nested(nested, reads);
    }
}

/// Limits a rank of `query`, whose columns its reader names `columns` and bounds by `bounds`.
fn cut<'a>(query: &mut Written<'a>, columns: &[Ident<'a>], bounds: &[Bound<'a>]) {
    let Query {
        // Over the whole items, of which the rank is one: it drops no row of a lesser one.
        distinct: _,
        select,
        // Before the windows: the rows they read.
        from: _,
        where_: _,
        group_by: _,
        sets: _,
        having: _,
        qualify: _,
        alias: _,
        // Only an order, whatever rows it is of.
        order_by: _,
        offset,
        limit,
    } = &*query;
    // A `*` is as many columns as its table has, so past one a place does not say which of
    // `columns` an item takes, if any. (The planner refuses two columns of one name.)
    let star = select.iter().position(|item| item.expr.is_star());
    let name = |at: usize, alias| match star {
        Some(star) if at > star && !columns.is_empty() => None,
        _ => columns.get(at).copied().or(alias),
    };
    // By now a window is a whole item ([`super::lift`]), or the planner refuses it.
    let items = select.iter().enumerate();
    let windows: Vec<_> = items
        .filter_map(|(at, item)| match &item.expr {
            Expr::Window(window) => Some((name(at, item.alias), &**window)),
            _ => None,
        })
        .collect();
    let bounded = windows.iter().find_map(|&(name, window)| {
        let name = name?;
        let bound = bounds.iter().find(|bound| same_name(bound.column, name))?;
        Some((window.clone(), bound.most))
    });
    let Some((rank, most)) = bounded else {
        return;
    };
    let alike = |window: &Window<'a>| {
        is_rank(window) && window.partition == rank.partition && window.order == rank.order
    };
    if limit.is_some() || offset.is_some() || !windows.iter().all(|(_, window)| alike(window)) {
        return;
    }
    // Everywhere the query writes it: its ORDER BY names a SELECT item by its expression.
    visit_all(query, &mut |expr| {
        if let Expr::Window(window) = expr {
            if **window == rank {
                window.at_most = Some(most);
            }
        }
        true
    });
}

fn is_rank(window: &Window<'_>) -> bool {
    let Expr::Call { name, args } = &window.function else {
        return false;
    };
    let ranks = ["row_number", "rank", "dense_rank"];
    args.is_empty() && ranks.iter().any(|rank| name.0.eq_ignore_ascii_case(rank))
}

/// Each source `query`'s FROM reads, with the columns its WHERE bounds of it: those it names with
/// the source's name, and, where it is the one source, with none. A name of another is an outer
/// query's column. The WHERE keeps no joined row where such a column is NULL, so a JOIN side's row
/// past the bound leaves none, whether or not the join finds it a match.
fn sources<'q, 'a>(query: &'q mut Written<'a>) -> Vec<(&'q mut Source<'a>, Vec<Bound<'a>>)> {
    let conjuncts = query.where_.clone().map_or_else(Vec::new, conjuncts);
    let bounds: Vec<_> = conjuncts.iter().filter_map(bound).collect();
    let of = |source: &'q mut Source<'a>, alias: Option<Ident<'a>>, one: bool| {
        let name = alias.or(source_name(source));
        let of_it = |bound: &&Bound<'a>| match bound.table {
            Some(table) => name.is_some_and(|name| same_name(table, name)),
            None => one,
        };
        let own = bounds.iter().filter(of_it).copied().collect();
        (source, own)
    };
    match &mut query.from.source {
        Source::Join(join) => {
            let Join { left, right, .. } = &mut **join;
            [left, right]
                .map(|side| of(&mut side.source, side.alias, false))
                .into()
        }
        source => vec![of(source, query.alias, true)],
    }
}

/// `conjunct` as a column's bound: `rn <= 3`, `rn < 4`, `rn = 3`, either way round, or `rn
/// BETWEEN 2 AND 3`. At least 1, which a partition's first row has.
fn bound<'a>(conjunct: &Expr<'a>) -> Option<Bound<'a>> {
    let (left, op, right) = match conjunct {
        Expr::Compare { op, left, right } if matches!(**left, Expr::Int(_)) => {
            (right, op.mirror(), left)
        }
        Expr::Compare { op, left, right } => (left, *op, right),
        Expr::Between {
            left,
            high,
            negated: false,
            ..
        } => (left, CmpOp::LtEq, high),
        _ => return None,
    };
    let (table, column, value) = match (&**left, &**right) {
        (Expr::Ident(column), Expr::Int(value)) => (None, *column, *value),
        (Expr::Qualified { table, column }, Expr::Int(value)) => (Some(*table), *column, *value),
        _ => return None,
    };
    let most = match op {
        CmpOp::Lt => value.saturating_sub(1),
        CmpOp::LtEq | CmpOp::Eq => value,
        CmpOp::Gt | CmpOp::GtEq | CmpOp::NotEq => return None,
    };
    Some(Bound {
        table,
        column,
        most: most.max(1).unsigned_abs(),
    })
}

#[cfg(test)]
mod tests;
