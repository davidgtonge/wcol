//! A JOIN of a JOIN as a JOIN of a query: the JOIN that is a side of another becomes a query
//! nested there, and so on inward, so a JOIN joins two tables or queries, and a job runs an inner
//! one as a step before.

use super::fuse::{conjunction, conjuncts};
use super::lower::same_name;
use super::unnest::{derived, keep_names, source_name};
use super::walk::{children, visit_mut};
use super::{Expr, Ident, Join, Joined, Names, PlanError, Query, SelectItem, Source, Written};

/// `query`'s FROM, where it is a JOIN of a JOIN, with that side a nested query `#j`, its columns
/// `#j0`, `#j1`... in `names`: each column of its tables that `query` reads. A conjunct of the
/// WHERE that reads those tables alone goes into it, unless the outer JOIN keeps rows with that
/// side's columns NULL.
///
/// [`super::qualify`] has named each column of a JOIN as written with its table. A name still
/// without one may be a column's or an alias's, so it is refused, but for an ORDER BY key that is
/// an alias, which it names first.
pub(super) fn nest_join<'a>(query: &mut Written<'a>, names: &'a Names) -> Result<(), PlanError> {
    let Query {
        select,
        from,
        where_,
        group_by,
        having,
        order_by,
        ..
    } = query;
    let Source::Join(join) = &mut from.source else {
        return Ok(());
    };
    let Join {
        kind,
        left,
        right,
        on,
    } = &mut **join;
    let sides = [left, right];
    let is_join = |side: &&mut Joined<'a>| matches!(side.source, Source::Join(_));
    let Some(at) = sides.iter().position(is_join) else {
        return Ok(());
    };
    let inner = tables(&*sides[at]);
    let all = [&inner[..], &tables(&*sides[1 - at])].concat();
    let twice = |(at, name): (usize, &Ident<'a>)| all[..at].iter().any(|n| same_name(*n, *name));
    if all.iter().enumerate().any(twice) {
        return Err(PlanError::Invalid("two tables of one name in a JOIN"));
    }

    let (own, rest): (Vec<_>, Vec<_>) = (where_.take().map_or_else(Vec::new, conjuncts))
        .into_iter()
        .partition(|conjunct| !kind.pads()[at] && reads_only(conjunct, &inner));
    *where_ = conjunction(rest);

    let nested = names.add("#j".into());
    let aliases: Vec<_> = select.iter().filter_map(|item| item.alias).collect();
    let aliased = |expr: &Expr<'a>| matches!(expr, Expr::Ident(name) if named(*name, &aliases));
    keep_names(select, names);
    let mut columns: Vec<(Expr<'a>, Ident<'a>)> = Vec::new();
    let mut unnamed = false;
    let exprs = (select.iter_mut().map(|item| &mut item.expr))
        .chain(on)
        .chain(where_)
        .chain(group_by)
        .chain(having)
        .chain((order_by.iter_mut().map(|item| &mut item.expr)).filter(|expr| !aliased(expr)));
    for expr in exprs {
        visit_mut(expr, &mut |expr| {
            match *expr {
                Expr::Ident(_) => unnamed = true,
                Expr::Qualified { table, .. } if named(table, &inner) => {
                    let read = columns.iter().find(|(own, _)| own == expr);
                    let column = read.map(|(_, name)| *name).unwrap_or_else(|| {
                        let name = names.add(format!("#j{}", columns.len()));
                        columns.push((expr.clone(), name));
                        name
                    });
                    *expr = Expr::Qualified {
                        table: nested,
                        column,
                    };
                }
                _ => return true,
            }
            false
        });
    }
    if unnamed {
        return Err(PlanError::Unsupported(
            "a column named without its table in a JOIN of a JOIN",
        ));
    }
    if columns.is_empty() {
        return Err(PlanError::Unsupported("a JOIN on no column of a JOIN"));
    }
    let [left, right] = sides;
    let side = if at == 0 { left } else { right };
    let source = std::mem::replace(&mut side.source, Source::OneRow);
    let mut apart = Written::plain(Vec::new(), source);
    let selected = columns.into_iter().map(|(expr, name)| SelectItem {
        expr,
        alias: Some(name),
    });
    (apart.select, apart.where_) = (selected.collect(), conjunction(own));
    nest_join(&mut apart, names)?;
    (side.source, side.alias) = (derived(apart), Some(nested));
    Ok(())
}

/// The names of the tables and queries `side` joins, or its own.
pub(super) fn tables<'a>(side: &Joined<'a>) -> Vec<Ident<'a>> {
    match &side.source {
        Source::Join(join) => [tables(&join.left), tables(&join.right)].concat(),
        source => side.alias.or(source_name(source)).into_iter().collect(),
    }
}

pub(super) fn named(name: Ident<'_>, names: &[Ident<'_>]) -> bool {
    names.iter().any(|own| same_name(*own, name))
}

/// Whether each name in `expr` is of a column of `tables`, and it reads no subquery.
pub(super) fn reads_only(expr: &Expr<'_>, tables: &[Ident<'_>]) -> bool {
    match expr {
        Expr::Qualified { table, .. } => named(*table, tables),
        Expr::Ident(_) | Expr::Subquery(_) | Expr::Exists { .. } | Expr::InQuery { .. } => false,
        expr => children(expr)
            .into_iter()
            .all(|child| reads_only(child, tables)),
    }
}
