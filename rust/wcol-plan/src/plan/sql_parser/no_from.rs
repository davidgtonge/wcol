//! `SELECT DATE '2024-03-01' - DATE '2024-02-01' AS days`, a SELECT without FROM, as one of a row
//! that the query makes. A pure rewrite of the syntax tree, which [`super::unnest`] applies before
//! the rest, so that they see a source.

use super::walk::visit_queries;
use super::{Cte, Expr, Ident, MadeRows, Name, SelectItem, Source, Stem, Written};

/// `query`, each SELECT without FROM in it reading one row of a WITH query, `#one`: one step makes
/// it, however many read it. No query can write the name of its column.
///
/// `query` itself is left as it is where it only gives subqueries' values: they are its answer, with
/// no graph to run once they are known.
pub(super) fn no_from(query: &mut Written<'_>) {
    let answered = gives_subqueries(query);
    let one = Stem::One.name();
    let mut read = false;
    visit_queries(query, &mut |query| {
        if query.from.source == Source::OneRow {
            query.from.source = Source::Named(one);
            read = true;
        }
    });
    if answered {
        query.from.source = Source::OneRow;
    }
    if read {
        query.from.with.insert(0, one_row(one));
    }
}

/// Whether `query` reads the one row that [`no_from`] gives it.
pub(super) fn is_made(query: &Written<'_>) -> bool {
    query.from.source == Source::Named(Stem::One.name())
}

fn gives_subqueries(query: &Written<'_>) -> bool {
    let clauses = query.where_.is_some() || !query.group_by.is_empty() || query.having.is_some();
    let cut = query.limit.is_some() || query.offset.is_some();
    let subqueries = |item: &SelectItem<'_>| matches!(item.expr, Expr::Subquery(_));
    query.from.source == Source::OneRow
        && !(clauses || cut || query.qualify.is_some())
        && query.select.iter().all(subqueries)
}

/// `name AS (VALUES (0))`, its column named so too.
fn one_row(name: Ident<'static>) -> Cte<'static> {
    let rows = MadeRows::Values(vec![vec![Expr::Int(0)]]);
    let mut query = Written::plain(
        vec![Expr::Name(Name::Bare(Ident("col0")))],
        Source::Made(rows),
    );
    query.select[0].alias = Some(name);
    Cte {
        id: 0,
        name,
        columns: Vec::new(),
        query,
    }
}

#[cfg(test)]
mod tests;
