//! Counts of the rows before a row, `(SELECT COUNT(*) FROM r i WHERE i.k = o.k AND i.x > o.x)`
//! in a query that reads `r` by the name `o`, as the ranks they are: one less than `RANK() OVER
//! (PARTITION BY k ORDER BY x DESC)`. A pure rewrite, which [`super::unnest`] applies before a
//! correlated subquery is joined.

use super::exists::{correlate, outer_column, sided};
use super::fuse::conjuncts;
use super::inline::has_window;
use super::scalar::{correlated, is_null, named};
use super::unnest::{column_of, derived, nests, resolve, source_name, Ctes};
use super::walk::{visit_all, visit_mut};
use super::{AggFn, BinOp, Expr, Ident, Names, OrderItem, SelectItem, Window, Written};
use wcol_predicate::CmpOp;

/// Each correlated subquery of `query` that counts the rows of a WITH query before one of the
/// rows `query` reads of it, as that row's rank, which a query nested in `query` computes.
pub(super) fn ranks<'a>(query: &mut Written<'a>, ctes: &Ctes<'a>, names: &'a Names) {
    let Some(own) = resolve(&query.from.source, ctes).map(|read| &read.select[..]) else {
        return;
    };
    let columns = own.iter().map(|item| item.name().map(Expr::Ident));
    let outer = query.alias.or(source_name(&query.from.source));
    let Some((outer, columns)) = outer.zip(columns.collect::<Option<Vec<_>>>()) else {
        return;
    };
    let Ok(select) = named(&query.select, Some(own), outer, names) else {
        return;
    };
    let read = query.from.source.clone();
    let mut reader = Written {
        select,
        ..query.clone()
    };
    let mut ranked = Vec::new();
    visit_all(&mut reader, &mut |expr| {
        let rank = correlated(expr, outer)
            .filter(|counted| counted.from.source == read && !columns.is_empty())
            .and_then(|counted| rank(counted, outer, &mut ranked, names));
        let found = rank.is_some();
        if let Some(rank) = rank {
            *expr = rank;
        }
        !found
    });
    if ranked.is_empty() {
        return;
    }
    let mut windowed = Written::plain(columns, read);
    windowed.select.append(&mut ranked);
    (reader.from.source, reader.alias) = (derived(windowed), Some(outer));
    *query = reader;
}

/// The value of `counted`, a subquery of rows of what the query named `outer` reads too, where it
/// counts those before one, or their distinct values, its [`place`] in `ranked`.
fn rank<'a>(
    counted: &Written<'a>,
    outer: Ident<'a>,
    ranked: &mut Vec<SelectItem<'a>>,
    names: &'a Names,
) -> Option<Expr<'a>> {
    let split = correlate(counted, outer);
    let ([item], [before]) = (&counted.select[..], &split.residual[..]) else {
        return None;
    };
    let cut = counted.offset.is_some_and(|rows| rows > 0) || counted.limit == Some(0);
    let clauses = !counted.group_by.is_empty() || counted.having.is_some() || counted.distinct;
    if cut || clauses || split.query.where_.is_some() {
        return None;
    }
    let inner = counted.alias.or(source_name(&counted.from.source))?;
    let same = |(of_outer, own): (&Expr<'a>, &Expr<'a>)| {
        column_of(own, inner).filter(|own| column_of(of_outer, outer) == Some(*own))
    };
    let partition = (split.outer.iter().zip(&split.keys)).map(same);
    let partition = partition.collect::<Option<Vec<_>>>()?;
    let order = order_before(counted, outer, inner, before)?;
    let function = |count: &Expr<'a>| match count {
        Expr::Agg {
            func: AggFn::Count,
            distinct: false,
            arg,
        } => matches!(**arg, Expr::Star | Expr::Int(_)).then_some("rank"),
        Expr::Agg {
            func: AggFn::Count,
            distinct: true,
            arg,
        } => {
            (order.len() == 1 && column_of(arg, inner) == Some(order[0].0)).then_some("dense_rank")
        }
        _ => None,
    };
    let mut value = item.expr.clone();
    let mut counts = true;
    visit_mut(&mut value, &mut |expr| {
        let own = matches!(expr, Expr::Ident(_) | Expr::Qualified { .. })
            && outer_column(counted, outer, expr).is_none();
        let aggregate = matches!(expr, Expr::Agg { .. });
        match function(expr) {
            Some(function) => *expr = place(function, outer, &partition, &order, ranked, names),
            None => counts &= !own && !aggregate && !nests(expr) && !has_window(expr),
        }
        !aggregate
    });
    counts.then_some(value)
}

/// How many rows of its `partition` come before a row, named `outer`, in `order`: one less than
/// its rank by `function`, a column of `ranked`. Where a part of the order is NULL, which no
/// comparison holds of, it is the rank by the parts before it, and where the first is, or a key
/// of the partition, 0.
fn place<'a>(
    function: &'static str,
    outer: Ident<'a>,
    partition: &[Ident<'a>],
    order: &[(Ident<'a>, bool)],
    ranked: &mut Vec<SelectItem<'a>>,
    names: &'a Names,
) -> Expr<'a> {
    let null = |column| {
        is_null(Expr::Qualified {
            table: outer,
            column,
        })
    };
    let mut by = |upto: usize| {
        let name = names.add(format!("#r{}", ranked.len()));
        let part = |&(own, desc): &(Ident<'a>, bool)| OrderItem {
            expr: Expr::Ident(own),
            desc,
            nulls_first: false,
        };
        let window = Window {
            function: Expr::Call {
                name: Ident(function),
                args: Vec::new(),
            },
            partition: partition.iter().copied().map(Expr::Ident).collect(),
            order: order[..upto].iter().map(part).collect(),
            frame: None,
            at_most: None,
            alias: None,
        };
        ranked.push(SelectItem {
            expr: Expr::Window(Box::new(window)),
            alias: Some(name),
        });
        Expr::Binary {
            op: BinOp::Sub,
            left: Box::new(Expr::Ident(name)),
            right: Box::new(Expr::Int(1)),
        }
    };
    let none = (partition.iter().copied())
        .chain(order.first().map(|&(first, _)| first))
        .map(|own| (null(own), Expr::Int(0)))
        .collect();
    let ties = (1..order.len()).map(|upto| (null(order[upto].0), by(upto)));
    let branches = [none, ties.collect::<Vec<_>>()].concat();
    Expr::Case {
        branches,
        otherwise: Some(Box::new(by(order.len()))),
    }
}

/// The order in which `before`, of the rows of `counted`, named `inner`, and one of the query
/// named `outer`, holds of the rows before that one, each column and whether it descends:
/// `i.x > o.x`, or `i.x > o.x OR (i.x = o.x AND ...)`, the rest such a predicate too.
fn order_before<'a>(
    counted: &Written<'a>,
    outer: Ident<'a>,
    inner: Ident<'a>,
    before: &Expr<'a>,
) -> Option<Vec<(Ident<'a>, bool)>> {
    let compared = |expr: &Expr<'a>| {
        let (op, own, other) = sided(counted, outer, expr)?;
        let column = column_of(own, inner)?;
        (column_of(other, outer) == Some(column)).then_some((op, column))
    };
    match compared(before) {
        Some((CmpOp::Gt, column)) => return Some(vec![(column, true)]),
        Some((CmpOp::Lt, column)) => return Some(vec![(column, false)]),
        _ => {}
    }
    let Expr::Or(left, right) = before else {
        return None;
    };
    let ties = |first: &Expr<'a>, rest: &Expr<'a>| {
        let [first] = order_before(counted, outer, inner, first)?[..] else {
            return None;
        };
        let mut rest = conjuncts(rest.clone());
        let tied = Some((CmpOp::Eq, first.0));
        let at = rest
            .iter()
            .position(|conjunct| compared(conjunct) == tied)?;
        rest.remove(at);
        let [rest] = rest.as_slice() else {
            return None;
        };
        let rest = order_before(counted, outer, inner, rest)?;
        Some([vec![first], rest].concat())
    };
    ties(left, right).or_else(|| ties(right, left))
}

#[cfg(test)]
mod tests;
