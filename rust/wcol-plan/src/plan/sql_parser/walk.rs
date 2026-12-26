//! The syntax tree's parts: the expressions an expression holds, and, to change in place, the
//! queries a query nests, in the order the parser numbers them.

#[cfg(feature = "iceberg")]
use super::Ident;
use super::{Expr, Join, Query, Source, Subquery, Written};

/// Calls `visit` on `expr` and, where it returns true, on each expression in it, its nested
/// queries aside.
pub(super) fn visit_mut<'a>(expr: &mut Expr<'a>, visit: &mut impl FnMut(&mut Expr<'a>) -> bool) {
    if visit(expr) {
        for child in children_mut(expr) {
            visit_mut(child, visit);
        }
    }
}

/// Visits each expression of `query`'s own clauses, as [`visit_mut`] does.
pub(super) fn visit_all<'a, From>(
    query: &mut Query<'a, From>,
    visit: &mut impl FnMut(&mut Expr<'a>) -> bool,
) {
    let exprs = (query.select.iter_mut().map(|item| &mut item.expr))
        .chain(&mut query.where_)
        .chain(&mut query.group_by)
        .chain(&mut query.having)
        .chain(&mut query.qualify)
        .chain(query.order_by.iter_mut().map(|item| &mut item.expr));
    for expr in exprs {
        visit_mut(expr, visit);
    }
}

/// The expressions of `query`'s own clauses, the ON of each of its JOINs among them, to change in
/// place.
pub(super) fn exprs_mut<'q, 'a>(query: &'q mut Written<'a>) -> Vec<&'q mut Expr<'a>> {
    (ons_mut(&mut query.from.source).into_iter())
        .chain(query.select.iter_mut().map(|item| &mut item.expr))
        .chain(&mut query.where_)
        .chain(&mut query.group_by)
        .chain(&mut query.having)
        .chain(&mut query.qualify)
        .chain(query.order_by.iter_mut().map(|item| &mut item.expr))
        .collect()
}

/// The ON of `source`, a JOIN, and of each JOIN that is a side of it.
pub(super) fn ons_mut<'q, 'a>(source: &'q mut Source<'a>) -> Vec<&'q mut Expr<'a>> {
    let Source::Join(join) = source else {
        return Vec::new();
    };
    let Join {
        left, right, on, ..
    } = &mut **join;
    (on.iter_mut())
        .chain(ons_mut(&mut left.source))
        .chain(ons_mut(&mut right.source))
        .collect()
}

/// The ON of `source`, a JOIN, and of each JOIN that is a side of it, as [`ons_mut`] gives them.
fn ons<'q, 'a>(source: &'q Source<'a>) -> Vec<&'q Expr<'a>> {
    let Source::Join(join) = source else {
        return Vec::new();
    };
    (join.on.iter())
        .chain(ons(&join.left.source))
        .chain(ons(&join.right.source))
        .collect()
}

/// The expressions of `query`'s own clauses, the ON of each of its JOINs among them, as
/// [`exprs_mut`] gives them: a JOIN that is a side of another has its ON until it is nested
/// apart ([`super::nest_join`]), and a rewrite before that reads it too.
pub(super) fn exprs<'q, 'a>(query: &'q Written<'a>) -> Vec<&'q Expr<'a>> {
    (query.select.iter().map(|item| &item.expr))
        .chain(ons(&query.from.source))
        .chain(&query.where_)
        .chain(&query.group_by)
        .chain(&query.having)
        .chain(&query.qualify)
        .chain(query.order_by.iter().map(|item| &item.expr))
        .collect()
}

/// The expressions `expr` holds, its subquery's aside.
pub(super) fn children<'e, 'a>(expr: &'e Expr<'a>) -> Vec<&'e Expr<'a>> {
    match expr {
        Expr::Binary { left, right, .. }
        | Expr::Compare { left, right, .. }
        | Expr::NotDistinct { left, right }
        | Expr::Like {
            left,
            pattern: right,
            ..
        }
        | Expr::And(left, right)
        | Expr::Or(left, right)
        | Expr::ColumnOr {
            column: left,
            otherwise: right,
        } => vec![left, right],
        Expr::Agg { arg: one, .. }
        | Expr::Not(one)
        | Expr::IsNull { left: one, .. }
        | Expr::Cast { expr: one, .. }
        | Expr::InQuery { left: one, .. } => vec![one],
        Expr::Between {
            left, low, high, ..
        } => vec![left, low, high],
        Expr::In { left, values, .. } => std::iter::once(&**left).chain(values).collect(),
        Expr::Call { args, .. } => args.iter().collect(),
        Expr::Case {
            branches,
            otherwise,
        } => (branches.iter().flat_map(|(when, then)| [when, then]))
            .chain(otherwise.as_deref())
            .collect(),
        Expr::Window(window) => std::iter::once(&window.function)
            .chain(&window.partition)
            .chain(window.order.iter().map(|item| &item.expr))
            .collect(),
        Expr::Star
        | Expr::StarBut(_)
        | Expr::StarOf(_)
        | Expr::Ident(_)
        | Expr::Qualified { .. }
        | Expr::Int(_)
        | Expr::Number(_)
        | Expr::Str(_)
        | Expr::Subquery(_)
        | Expr::Exists { .. }
        | Expr::Null => Vec::new(),
    }
}

/// How many expressions `expr` is, itself among them.
pub(super) fn size(expr: &Expr<'_>) -> usize {
    1 + children(expr).into_iter().map(size).sum::<usize>()
}

/// [`children`], to change in place.
pub(super) fn children_mut<'e, 'a>(expr: &'e mut Expr<'a>) -> Vec<&'e mut Expr<'a>> {
    match expr {
        Expr::Binary { left, right, .. }
        | Expr::Compare { left, right, .. }
        | Expr::NotDistinct { left, right }
        | Expr::Like {
            left,
            pattern: right,
            ..
        }
        | Expr::And(left, right)
        | Expr::Or(left, right)
        | Expr::ColumnOr {
            column: left,
            otherwise: right,
        } => vec![left, right],
        Expr::Agg { arg: one, .. }
        | Expr::Not(one)
        | Expr::IsNull { left: one, .. }
        | Expr::Cast { expr: one, .. }
        | Expr::InQuery { left: one, .. } => vec![one],
        Expr::Between {
            left, low, high, ..
        } => vec![left, low, high],
        Expr::In { left, values, .. } => std::iter::once(&mut **left).chain(values).collect(),
        Expr::Call { args, .. } => args.iter_mut().collect(),
        Expr::Case {
            branches,
            otherwise,
        } => (branches.iter_mut().flat_map(|(when, then)| [when, then]))
            .chain(otherwise.as_deref_mut())
            .collect(),
        Expr::Window(window) => std::iter::once(&mut window.function)
            .chain(&mut window.partition)
            .chain(window.order.iter_mut().map(|item| &mut item.expr))
            .collect(),
        Expr::Star
        | Expr::StarBut(_)
        | Expr::StarOf(_)
        | Expr::Ident(_)
        | Expr::Qualified { .. }
        | Expr::Int(_)
        | Expr::Number(_)
        | Expr::Str(_)
        | Expr::Subquery(_)
        | Expr::Exists { .. }
        | Expr::Null => Vec::new(),
    }
}

/// The queries `query` nests directly, those of each JOIN that is a side of another among them.
pub(super) fn nested<'q, 'a>(query: &'q Written<'a>) -> Vec<&'q Written<'a>> {
    let mut found: Vec<_> = query.from.with.iter().map(|cte| &cte.query).collect();
    let mut sources = vec![&query.from.source];
    while let Some(source) = sources.pop() {
        match source {
            Source::Nested { query, .. } => found.push(query),
            Source::SetOp(set_op) => found.extend(set_op.operands.iter().map(|one| &*one.query)),
            Source::Join(join) => sources.extend([&join.left.source, &join.right.source]),
            Source::Named(_) | Source::OneRow => {}
        }
    }
    let mut exprs = exprs(query);
    while let Some(expr) = exprs.pop() {
        if let Expr::Subquery(query) | Expr::InQuery { query, .. } | Expr::Exists { query, .. } =
            expr
        {
            found.push(&query.query);
        }
        exprs.extend(children(expr));
    }
    found
}

/// A query nested in another, with its number: `None` for a set operation's operand.
pub(super) type Nested<'s, 'a> = (Option<&'s mut usize>, &'s mut Written<'a>);

/// The queries `query` nests directly, as [`nested`] finds them, in the order the parser closes
/// them: its WITH's, then those of its SELECT list, FROM, WHERE, GROUP BY, HAVING, QUALIFY and
/// ORDER BY.
pub(super) fn nested_mut<'s, 'a>(query: &'s mut Written<'a>) -> Vec<Nested<'s, 'a>> {
    let Query {
        distinct: _,
        select,
        from,
        alias: _,
        where_,
        group_by,
        sets: _,
        having,
        qualify,
        order_by,
        offset: _,
        limit: _,
    } = query;
    let mut found: Vec<Nested<'s, 'a>> = (from.with.iter_mut())
        .map(|cte| (Some(&mut cte.id), &mut cte.query))
        .collect();
    for item in select {
        subqueries(&mut item.expr, &mut found);
    }
    sourced(&mut from.source, &mut found);
    let clauses = (where_.iter_mut())
        .chain(group_by)
        .chain(having)
        .chain(qualify);
    for expr in clauses.chain(order_by.iter_mut().map(|item| &mut item.expr)) {
        subqueries(expr, &mut found);
    }
    found
}

/// The names each FROM in `query` reads, as parsed, and in every query nested in it: tables, and
/// the queries of a WITH.
#[cfg(feature = "iceberg")]
pub(super) fn sources_named<'a>(query: &mut Written<'a>) -> Vec<Ident<'a>> {
    let mut found = Vec::new();
    visit_queries(query, &mut |query| {
        let mut sources = vec![&query.from.source];
        while let Some(source) = sources.pop() {
            match source {
                Source::Named(name) => found.push(*name),
                Source::Join(join) => sources.extend([&join.left.source, &join.right.source]),
                Source::Nested { .. } | Source::SetOp(_) | Source::OneRow => {}
            }
        }
    });
    found
}

/// Calls `visit` on `query`, as parsed, and on every query nested in it, at any depth.
#[cfg(any(feature = "iceberg", feature = "trino"))]
pub(super) fn visit_queries<'a>(query: &mut Written<'a>, visit: &mut impl FnMut(&mut Written<'a>)) {
    visit(query);
    let mut nested = Vec::new();
    for expr in exprs_mut(query) {
        subqueries(expr, &mut nested);
    }
    for (_, query) in nested {
        visit_queries(query, visit);
    }
    for cte in &mut query.from.with {
        visit_queries(&mut cte.query, visit);
    }
    let mut sources = vec![&mut query.from.source];
    while let Some(source) = sources.pop() {
        match source {
            Source::Nested { query, .. } => visit_queries(query, visit),
            Source::SetOp(set_op) => {
                for operand in &mut set_op.operands {
                    visit_queries(&mut operand.query, visit);
                }
            }
            Source::Join(join) => {
                let Join { left, right, .. } = &mut **join;
                sources.extend([&mut left.source, &mut right.source]);
            }
            Source::Named(_) | Source::OneRow => {}
        }
    }
}

/// The queries `source` nests, in order, onto `found`: a JOIN's are those of its left side, its
/// right side and then its ON.
fn sourced<'s, 'a>(source: &'s mut Source<'a>, found: &mut Vec<Nested<'s, 'a>>) {
    match source {
        Source::Named(_) | Source::OneRow => {}
        Source::Nested { id, query, .. } => found.push((Some(id), query)),
        Source::Join(join) => {
            let Join {
                left, right, on, ..
            } = &mut **join;
            sourced(&mut left.source, found);
            sourced(&mut right.source, found);
            on.iter_mut().for_each(|on| subqueries(on, found));
        }
        Source::SetOp(set_op) => {
            let operands = set_op.operands.iter_mut();
            found.extend(operands.map(|operand| (None, &mut *operand.query)))
        }
    }
}

/// The queries `expr` nests, in order, onto `found`.
fn subqueries<'s, 'a>(expr: &'s mut Expr<'a>, found: &mut Vec<Nested<'s, 'a>>) {
    match expr {
        Expr::Subquery(Subquery { id, query })
        | Expr::Exists {
            query: Subquery { id, query },
            ..
        } => found.push((Some(id), query)),
        Expr::InQuery {
            left,
            query: Subquery { id, query },
            ..
        } => {
            subqueries(left, found);
            found.push((Some(id), query));
        }
        _ => (children_mut(expr).into_iter()).for_each(|child| subqueries(child, found)),
    }
}

#[cfg(test)]
mod tests;
