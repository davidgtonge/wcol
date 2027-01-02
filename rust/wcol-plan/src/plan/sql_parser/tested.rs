//! What is tested by IN of a nested query, for its reader to take the values of that as what they
//! are to it.

use super::lower::same_name;
use super::walk::{children, exprs, nested};
use super::{Expr, Ident, Joined, Name, Source, Written};

/// The column of a table, and that table, that `query`, or a query in it, tests by IN of nested query
/// `id`: `None` where it tests anything else, or what it reads may be a WITH's.
pub fn tested<'a>(query: &Written<'a>, id: usize) -> Option<(Ident<'a>, Ident<'a>)> {
    tested_in(query, id, &[])
}

fn tested_in<'a>(
    query: &Written<'a>,
    id: usize,
    around: &[Ident<'a>],
) -> Option<(Ident<'a>, Ident<'a>)> {
    let with = query.from.with.iter().map(|cte| cte.name);
    let ctes: Vec<_> = around.iter().copied().chain(with).collect();
    let mut own = exprs(query);
    while let Some(expr) = own.pop() {
        match expr {
            Expr::InQuery {
                left, query: set, ..
            } if set.id == id => {
                let (table, column) = column_of(query, left)?;
                let is_cte = ctes.iter().any(|cte| same_name(*cte, table));
                return (!is_cte).then_some((table, column));
            }
            _ => own.extend(children(expr)),
        }
    }
    (nested(query).into_iter()).find_map(|nested| tested_in(nested, id, &ctes))
}

/// The table that `query` reads by name, and the column of it that `expr` is.
fn column_of<'a>(query: &Written<'a>, expr: &Expr<'a>) -> Option<(Ident<'a>, Ident<'a>)> {
    let is_alias = |name| {
        let mut aliases = query.select.iter().filter_map(|item| item.alias);
        aliases.any(|alias| same_name(alias, name))
    };
    let (of, column) = match *expr {
        Expr::Name(Name::Column { table, column }) => (Some(table), column),
        Expr::Name(Name::Bare(column)) if !is_alias(column) => (None, column),
        _ => return None,
    };
    let own = |source: &Source<'a>, alias: Option<Ident<'a>>| {
        let Source::Named(named) = *source else {
            return None;
        };
        let is_it = of.is_none_or(|of| same_name(alias.unwrap_or(named), of));
        is_it.then_some((named, column))
    };
    let side = |side: &Joined<'a>| own(&side.source, side.alias);
    match &query.from.source {
        // Either side may have a column that names no table.
        Source::Join(join) => of.and(side(&join.left).or_else(|| side(&join.right))),
        source => own(source, query.alias),
    }
}

#[cfg(test)]
mod tests {
    use super::super::parse_query;
    use super::*;

    /// The first IN's nested query, once every one is numbered as the parser does.
    fn of_first(sql: &str) -> Option<String> {
        let (table, column) = tested(&parse_query(sql).expect(sql), 0)?;
        Some(format!("{}.{}", table.0, column.0))
    }

    #[test]
    fn a_tables_column_is_known_by_the_name_its_reader_gives_it() {
        let tested =
            |sql, column: Option<&str>| assert_eq!(of_first(sql).as_deref(), column, "{sql}");
        tested(
            "SELECT 1 FROM t WHERE t.a IN (SELECT b FROM u)",
            Some("t.a"),
        );
        tested(
            "SELECT 1 FROM t AS x WHERE x.a = 2 OR NOT x.a IN (SELECT b FROM u)",
            Some("t.a"),
        );
        tested(
            "SELECT 1 FROM v JOIN t AS x ON v.k = x.k WHERE x.a IN (SELECT b FROM u)",
            Some("t.a"),
        );
        tested("SELECT 1 FROM t WHERE a IN (SELECT b FROM u)", Some("t.a"));
        tested("SELECT b AS a FROM t WHERE a IN (SELECT b FROM u)", None);
        tested("SELECT 1 FROM t WHERE t.a + 1 IN (SELECT b FROM u)", None);
        tested(
            "SELECT 1 FROM (SELECT a FROM u) AS t WHERE t.a IN (SELECT b FROM u)",
            None,
        );
    }

    /// A WITH's query has its table's name, and other columns.
    #[test]
    fn a_withs_column_is_no_tables() {
        let sql = "WITH t AS (SELECT a FROM u) SELECT 1 FROM t WHERE t.a IN (SELECT b FROM u)";
        assert_eq!(tested(&parse_query(sql).unwrap(), 0), None);
        assert_eq!(tested(&parse_query(sql).unwrap(), 1), None);
    }
}
