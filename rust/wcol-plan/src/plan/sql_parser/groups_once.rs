//! A value over all the rows that its reader groups, added up from the groups. Of `SELECT k, SUM(x)
//! FROM a JOIN b ON ... GROUP BY k HAVING SUM(x) > (SELECT SUM(x) / 1000 FROM a JOIN b ON ...)` the
//! groups are made once, by a WITH query that the value and the rows are both read of, and the join
//! runs once. A pure rewrite of the syntax tree, once [`super::qualify`] has named each column's
//! table, so that two queries of the same rows are written alike.

use super::group_first::added_up;
use super::inline::has_window;
use super::nest_join::{nests_reader, tables_of};
use super::over_groups::{ungrouped_ordinals, Groups};
use super::unnest::{keep_names, reads};
use super::walk::{exprs, visit_mut};
use super::{Cte, Expr, Name, Names, Source, Stem, Subquery, Written};

/// `query`, with its groups in a WITH query, where a value in it is over the rows of its own join.
/// `None` where none is, or one of them is not what groups add up to.
pub(super) fn groups_once<'a>(query: &Written<'a>, names: &'a Names) -> Option<Written<'a>> {
    let is_joined = matches!(query.from.source, Source::Join(_));
    let is_grouped = !query.group_by.is_empty() && query.sets.is_empty();
    let is_total =
        |expr: &Expr<'a>| matches!(expr, Expr::Subquery(value) if is_of_rows(&value.query, query));
    let has_total = exprs(query).into_iter().any(|expr| reads(expr, &is_total));
    if !is_joined || !is_grouped || !has_total || query.distinct || query.qualify.is_some() {
        return None;
    }
    let mut groups = Groups::of(query, names)?;
    let mut read = query.clone();
    keep_names(&mut read.select, names);
    read.having = read.having.map(|having| groups.spelled_out(having));
    for item in &mut read.order_by {
        item.expr = groups.spelled_out(item.expr.clone());
    }

    let made = names.fresh(Stem::Table);
    let tables = tables_of(&query.from.source, query.alias);
    let mut are_all = true;
    let clauses = (read.select.iter_mut().map(|item| &mut item.expr))
        .chain(&mut read.having)
        .chain(read.order_by.iter_mut().map(|item| &mut item.expr));
    for clause in clauses {
        visit_mut(clause, &mut |expr| {
            if let Expr::Subquery(value) = expr {
                if is_of_rows(&value.query, query) {
                    let mut total = value.query.select[0].expr.clone();
                    are_all &= add_up(&mut total, &mut groups).is_some();
                    let over = Written::plain(vec![total], Source::Named(made));
                    *expr = Expr::Subquery(Subquery::made(over));
                }
            }
            true
        });
        if has_window(clause) || nests_reader(clause, &tables) {
            return None;
        }
        groups.read(clause)?;
    }
    if !are_all {
        return None;
    }
    let grouped = Written {
        select: groups.inner,
        alias: query.alias,
        where_: query.where_.clone(),
        group_by: ungrouped_ordinals(query),
        ..Written::plain(Vec::new(), query.from.source.clone())
    };
    read.from.source = Source::Named(made);
    read.from.with.push(Cte {
        id: 0,
        name: made,
        columns: Vec::new(),
        query: grouped,
    });
    (read.alias, read.group_by) = (None, Vec::new());
    read.where_ = read.having.take();
    Some(read)
}

/// Whether `value` is one aggregated value of all the rows that `grouped` groups.
fn is_of_rows<'a>(value: &Written<'a>, grouped: &Written<'a>) -> bool {
    let of_all = Written {
        select: value.select.clone(),
        ..Written::plain(Vec::new(), grouped.from.source.clone())
    };
    let of_rows = Written {
        alias: grouped.alias,
        where_: grouped.where_.clone(),
        ..of_all
    };
    value.select.len() == 1 && *value == of_rows
}

/// `value`, each of its aggregates as what the groups' own add up to; `None` where one is not that.
fn add_up<'a>(value: &mut Expr<'a>, groups: &mut Groups<'_, 'a>) -> Option<()> {
    let mut are_all = true;
    visit_mut(value, &mut |expr| {
        let &mut Expr::Agg { func, distinct, .. } = expr else {
            return true;
        };
        let column = groups.column(expr).filter(|_| !distinct);
        match column.and_then(|column| added_up(func, Expr::Name(Name::Bare(column)))) {
            Some(over) => *expr = over,
            None => are_all = false,
        }
        false
    });
    are_all.then_some(())
}

#[cfg(test)]
mod tests;
