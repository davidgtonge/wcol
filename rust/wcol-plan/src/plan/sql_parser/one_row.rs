//! A JOIN to a query of one row, `hourly h CROSS JOIN (SELECT AVG(c) AS base FROM hourly) b`, as
//! its other side read alone: each column of the row is a value beside every row, which a
//! subquery reads, so no row is sent to a join. A pure rewrite of the syntax tree, which
//! [`super::unnest`] applies before the rest, so that they see one source.

use super::fuse::conjunction;
use super::inline::grouped;
use super::nest_join::{named, tables};
use super::no_from::is_made;
use super::unnest::{keep_names, resolve, Ctes};
use super::walk::{visit_all, visit_mut};
use super::{
    Cte, Expr, Ident, JoinKind, Joined, Name, Names, PlanError, SelectItem, Source, Stem, Subquery,
    Written,
};

/// `query`, while its FROM is an INNER or CROSS JOIN with a side of one row, reading the other
/// side alone, the JOIN's ON in its WHERE. A side nested in the FROM becomes a WITH query, `#r0`,
/// `#r1`... in `names`, so that it runs once however many of its columns are read.
///
/// A column named without its table is the row's where the row has one of its name. It is refused
/// where the other side has one too, or may: only planning knows a table's columns.
pub(super) fn one_row<'a>(
    query: &mut Written<'a>,
    outer: &Ctes<'a>,
    names: &'a Names,
) -> Result<(), PlanError> {
    while let Some((row, other, on)) = one_row_side(query, outer) {
        let table = row.name();
        let columns = columns(&row.source, query, outer).unwrap_or_default();
        let others = self::columns(&other.source, query, outer);
        let source = match row.source {
            Source::Nested { query: nested, .. } => {
                let name = names.made_up(Stem::Row, query.from.with.len());
                query.from.with.push(Cte {
                    id: 0,
                    name,
                    columns: Vec::new(),
                    query: *nested,
                });
                Source::Named(name)
            }
            source => source,
        };
        keep_names(&mut query.select, names);
        (query.from.source, query.alias) = (other.source, other.alias);
        query.where_ = conjunction(query.where_.take().into_iter().chain(on).collect());

        let mut either = false;
        let mut value = |expr: &mut Expr<'a>| {
            let column = match *expr {
                Expr::Name(Name::Column { table: own, column }) if named(own, table.as_slice()) => {
                    column
                }
                Expr::Name(Name::Bare(name)) if named(name, &columns) => {
                    either |= others.as_ref().is_none_or(|others| named(name, others));
                    name
                }
                _ => return true,
            };
            let query = Written::plain(vec![Expr::Name(Name::Bare(column))], source.clone());
            *expr = Expr::Subquery(Subquery::made(query));
            false
        };
        // An ORDER BY key that names a SELECT item is that item, whatever else has its name.
        let selected: Vec<_> = query.select.iter().filter_map(SelectItem::name).collect();
        let mut order_by = std::mem::take(&mut query.order_by);
        for item in &mut order_by {
            if !matches!(item.expr, Expr::Name(Name::Bare(name)) if named(name, &selected)) {
                visit_mut(&mut item.expr, &mut value);
            }
        }
        visit_all(query, &mut value);
        query.order_by = order_by;
        if either {
            return Err(PlanError::Unsupported(
                "a column named without its table that both sides of a JOIN may have",
            ));
        }
    }
    Ok(())
}

/// The sides of `query`'s JOIN, where one is one row: that one, the right if both are, the other
/// and the JOIN's ON.
fn one_row_side<'a>(
    query: &Written<'a>,
    outer: &Ctes<'a>,
) -> Option<(Joined<'a>, Joined<'a>, Option<Expr<'a>>)> {
    let Source::Join(join) = &query.from.source else {
        return None;
    };
    if join.kind != JoinKind::Inner || query.select.iter().any(|item| item.expr.is_star()) {
        return None;
    }
    let (left, right) = (&join.left, &join.right);
    let (row, other) = [(right, left), (left, right)]
        .into_iter()
        .find(|(side, _)| read(&side.source, query, outer).is_some_and(is_one_row))?;
    let names = tables(other);
    let twice = tables(row).iter().any(|name| named(*name, &names));
    (!twice).then(|| (row.clone(), other.clone(), join.on.clone()))
}

/// Whether `query` gives one row whatever it reads: aggregates of all its rows, or no FROM.
fn is_one_row(query: &Written<'_>) -> bool {
    let cut = query.having.is_some() || query.may_skip_all();
    let made = is_made(query) && query.where_.is_none() && query.qualify.is_none();
    (grouped(query) || made) && query.group_by.is_empty() && !cut
}

/// The names of the columns of `source`, which `query` reads, but where a table gives them.
fn columns<'a>(
    source: &Source<'a>,
    query: &Written<'a>,
    outer: &Ctes<'a>,
) -> Option<Vec<Ident<'a>>> {
    let select = &read(source, query, outer)?.select;
    let known = !select.iter().any(|item| item.expr.is_star());
    known.then(|| select.iter().filter_map(SelectItem::name).collect())
}

/// The query `source` names or nests, in `query`, whose WITH hides one of a name in `outer`.
fn read<'s, 'a>(
    source: &'s Source<'a>,
    query: &'s Written<'a>,
    outer: &'s Ctes<'a>,
) -> Option<&'s Written<'a>> {
    if let Source::Named(name) = source {
        let own = |cte: &&Cte<'a>| named(*name, &[cte.name]);
        if let Some(cte) = query.from.with.iter().rfind(own) {
            return cte.columns.is_empty().then_some(&cte.query);
        }
    }
    resolve(source, outer)
}

#[cfg(test)]
mod tests;
