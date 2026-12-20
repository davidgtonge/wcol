//! A query as written made a query of one table: each query of its WITH or nested in its FROM
//! is merged into its reader where that is exactly what the reader asked, and refused where it
//! is not. A pure rewrite of the syntax tree, before any planning.

use super::lower::{lower, same_name, Nested, Read};
use super::plan::has_aggregate;
use super::{Cte, Expr, Ident, PlanError, Query, SelectItem, Source, Written};

/// Queries read through one another, by FROM or WITH, at most: each is merged by recursion.
const MAX_DEPTH: usize = 32;

/// `query` as a query of one table, each query it reads merged into it ([`lower`]), and its
/// SELECT list as written, which names its result columns.
pub fn inline<'a>(query: &Written<'a>) -> Result<(Query<'a>, Vec<SelectItem<'a>>), PlanError> {
    inline_in(query, &[], 0)
}

/// [`inline`] of `query`, `depth` queries deep, where the queries of WITHs around it, `outer`,
/// are in scope: a later one hides an earlier of its name.
fn inline_in<'s, 'a>(
    query: &'s Written<'a>,
    outer: &[&'s Cte<'a>],
    depth: usize,
) -> Result<(Query<'a>, Vec<SelectItem<'a>>), PlanError> {
    if depth > MAX_DEPTH {
        return Err(PlanError::Unsupported(
            "queries read through more than 32 others",
        ));
    }
    let with = &query.from.with;
    for (at, cte) in with.iter().enumerate() {
        if with[..at]
            .iter()
            .any(|before| same_name(before.name, cte.name))
        {
            return Err(PlanError::Invalid("a WITH names two queries alike"));
        }
    }
    let scope: Vec<&Cte<'a>> = outer.iter().copied().chain(with).collect();
    let nested = |query, scope, columns| {
        let (query, written) = inline_in(query, scope, depth + 1)?;
        merged(query, written, columns)
    };
    let (name, nested) = match &query.from.source {
        Source::Named(name) => {
            let Some(at) = scope.iter().rposition(|cte| same_name(cte.name, *name)) else {
                let table = Read::Table {
                    table: *name,
                    name: query.alias.unwrap_or(*name),
                };
                return lower(query, &table);
            };
            let cte = scope[at];
            let nested = nested(&cte.query, &scope[..at], &cte.columns)?;
            (Some(query.alias.unwrap_or(*name)), nested)
        }
        Source::Nested {
            query: inner,
            columns,
        } => (query.alias, nested(inner, &scope, columns)?),
    };
    lower(
        query,
        &Read::Nested {
            name,
            nested: &nested,
        },
    )
}

/// `query`, lowered, as a query its reader merges into itself, its columns renamed `columns`:
/// refused where merging would not be what the reader asked, as when it groups its rows or
/// keeps some of them. Without LIMIT its ORDER BY orders nothing its reader sees.
fn merged<'a>(
    query: Query<'a>,
    written: Vec<SelectItem<'a>>,
    columns: &[Ident<'a>],
) -> Result<Nested<'a>, PlanError> {
    let aggregates = query.select.iter().any(|item| has_aggregate(&item.expr));
    if !query.group_by.is_empty() || query.having.is_some() || aggregates {
        return Err(PlanError::Unsupported(
            "a CTE or derived table that groups its rows (GROUP BY, DISTINCT or an aggregate)",
        ));
    }
    if query.limit.is_some() || query.offset.is_some() {
        return Err(PlanError::Unsupported(
            "a CTE or derived table with LIMIT or OFFSET",
        ));
    }
    let star = query
        .select
        .iter()
        .any(|item| matches!(item.expr, Expr::Star));
    if star && !columns.is_empty() {
        return Err(PlanError::Unsupported(
            "names for the columns of a query of *",
        ));
    }
    if columns.len() > written.len() {
        return Err(PlanError::Invalid("more names than the query has columns"));
    }
    let renamed = written
        .into_iter()
        .enumerate()
        .map(|(at, item)| match columns.get(at) {
            Some(name) => SelectItem {
                alias: Some(*name),
                ..item
            },
            None => item,
        });
    let written: Vec<SelectItem<'a>> = renamed.collect();
    let names = written.iter().map(|item| match (item.alias, &item.expr) {
        (Some(alias), _) => Some(alias),
        (None, Expr::Ident(name) | Expr::Qualified { column: name, .. }) => Some(*name),
        (None, _) => None,
    });
    Ok(Nested {
        names: names.collect(),
        query,
        written,
        star,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::sql_parser::parse_sql_v0;

    fn inlined(sql: &str) -> Result<(Query<'_>, Vec<SelectItem<'_>>), PlanError> {
        inline(&parse_sql_v0(sql).unwrap_or_else(|err| panic!("{sql}: {err:?}")))
    }

    fn query(sql: &str) -> Query<'_> {
        inlined(sql)
            .unwrap_or_else(|err| panic!("{sql}: {err:?}"))
            .0
    }

    /// A query that filters, projects or computes columns is merged into its reader: its
    /// filter joins the reader's, and its expressions stand for the names the reader reads.
    #[test]
    fn a_query_that_only_filters_and_projects_is_merged_into_its_reader() {
        for (sql, merged) in [
            (
                "SELECT COUNT(*) FROM (SELECT * FROM hits WHERE AdvEngineID <> 0) t",
                "SELECT COUNT(*) FROM hits WHERE AdvEngineID <> 0",
            ),
            (
                "SELECT c, COUNT(*) FROM (SELECT URL AS c, CounterID FROM hits WHERE CounterID = 1) \
                 WHERE c <> '' GROUP BY c ORDER BY 2 DESC",
                "SELECT URL, COUNT(*) FROM hits WHERE CounterID = 1 AND URL <> '' GROUP BY URL \
                 ORDER BY 2 DESC",
            ),
            (
                "WITH t AS (SELECT URL, CounterID + 1 AS n FROM hits h WHERE h.CounterID > 1) \
                 SELECT t.URL, SUM(n) FROM t WHERE NOT n BETWEEN 2 AND 3 GROUP BY URL",
                "SELECT URL, SUM(CounterID + 1) FROM hits h WHERE CounterID > 1 \
                 AND (CounterID + 1 < 2 OR CounterID + 1 > 3) GROUP BY URL",
            ),
            (
                "SELECT x FROM (SELECT a, b FROM hits ORDER BY b) AS t (x, y) WHERE t.y = 1",
                "SELECT a FROM hits WHERE b = 1",
            ),
            (
                "SELECT DISTINCT x FROM (SELECT a AS x FROM hits) LIMIT 3",
                "SELECT DISTINCT a FROM hits LIMIT 3",
            ),
        ] {
            assert_eq!(query(sql), query(merged), "{sql}");
        }
    }

    /// Each query of a WITH reads those before it, and a later one hides an earlier of its name,
    /// as one nested in a FROM hides the WITH's around it; none reads itself, so a query named
    /// as its table reads the table.
    #[test]
    fn a_with_query_reads_those_before_it() {
        for (sql, merged) in [
            (
                "WITH a AS (SELECT * FROM hits WHERE x = 1), b AS (SELECT x, y AS z FROM a WHERE \
                 y = 2) SELECT z FROM b",
                "SELECT y FROM hits WHERE x = 1 AND y = 2",
            ),
            (
                "WITH hits AS (SELECT * FROM hits WHERE x = 1) SELECT COUNT(*) FROM HITS",
                "SELECT COUNT(*) FROM hits WHERE x = 1",
            ),
            (
                "WITH t AS (SELECT a FROM hits) SELECT * FROM (WITH t AS (SELECT b FROM hits) \
                 SELECT * FROM t)",
                "SELECT b FROM hits",
            ),
            (
                "WITH t AS (SELECT a FROM hits) SELECT * FROM (WITH u AS (SELECT * FROM t) \
                 SELECT * FROM u)",
                "SELECT a FROM hits",
            ),
        ] {
            assert_eq!(query(sql), query(merged), "{sql}");
        }
    }

    /// In ORDER BY and HAVING a SELECT alias comes before a column of what the query reads, and
    /// is left for the planner; in GROUP BY a column comes first, and a name no column has is the
    /// item it aliases.
    #[test]
    fn aliases_and_columns_take_their_clauses_precedence() {
        for (sql, merged) in [
            (
                "SELECT b AS a FROM (SELECT a, b FROM hits) ORDER BY a",
                "SELECT b AS a FROM hits ORDER BY a",
            ),
            (
                "SELECT a AS b, COUNT(*) FROM (SELECT a, c AS b FROM hits) GROUP BY b",
                "SELECT a AS b, COUNT(*) FROM hits GROUP BY c",
            ),
            (
                "SELECT a + 1 AS k, COUNT(*) AS c FROM (SELECT a FROM hits) GROUP BY k \
                 HAVING c > 2",
                "SELECT a + 1 AS k, COUNT(*) AS c FROM hits GROUP BY a + 1 HAVING c > 2",
            ),
        ] {
            assert_eq!(query(sql), query(merged), "{sql}");
        }
    }

    /// Result columns are named as the query they come from names them, unless aliased; its
    /// `*` is its own SELECT list.
    #[test]
    fn result_columns_keep_their_names() {
        let written = |sql| inlined(sql).unwrap().1;
        let plain = |sql| parse_sql_v0(sql).unwrap().select;
        for (sql, names) in [
            (
                "SELECT * FROM (SELECT URL AS u, CounterID, a + 1 FROM hits)",
                "SELECT URL AS u, CounterID, a + 1 FROM hits",
            ),
            (
                "SELECT x, y AS z, SUM(x) FROM (SELECT a, b FROM hits) t(x, y)",
                "SELECT a AS x, y AS z, SUM(x) FROM hits",
            ),
            (
                "SELECT u FROM (SELECT URL AS u FROM hits)",
                "SELECT URL AS u FROM hits",
            ),
        ] {
            assert_eq!(written(sql), plain(names), "{sql}");
        }
    }

    /// A name what a query reads lacks, or qualifies by another name, is the request's mistake;
    /// so is a WITH naming two queries alike, or more names than a query has columns. Of two
    /// columns of one name, the first is read.
    #[test]
    fn names_are_scoped() {
        for (sql, error) in [
            (
                "SELECT b FROM (SELECT a FROM hits)",
                PlanError::UnknownColumn,
            ),
            (
                "SELECT COUNT(*) FROM (SELECT a FROM hits) WHERE b = 1",
                PlanError::UnknownColumn,
            ),
            (
                "SELECT u.a FROM (SELECT a FROM hits) t",
                PlanError::UnknownTable,
            ),
            (
                "SELECT hits.a FROM (SELECT a FROM hits) t",
                PlanError::UnknownTable,
            ),
            (
                "SELECT t.a FROM (SELECT a FROM hits)",
                PlanError::UnknownTable,
            ),
            ("SELECT t.a FROM t AS u", PlanError::UnknownTable),
            (
                "WITH t AS (SELECT a FROM hits) SELECT t.a FROM t u",
                PlanError::UnknownTable,
            ),
            (
                "WITH t AS (SELECT a FROM hits), T AS (SELECT a FROM hits) SELECT a FROM t",
                PlanError::Invalid("a WITH names two queries alike"),
            ),
            (
                "SELECT x FROM (SELECT a FROM hits) t(x, y)",
                PlanError::Invalid("more names than the query has columns"),
            ),
        ] {
            assert_eq!(inlined(sql).map(|_| ()), Err(error), "{sql}");
        }
        let first = "SELECT a FROM (SELECT b AS a, a FROM hits)";
        assert_eq!(query(first), query("SELECT b FROM hits"));
        // A query of `*` passes on any column of its table, which planning checks.
        assert_eq!(
            query("SELECT b FROM (SELECT * FROM hits)"),
            query("SELECT b FROM hits")
        );
    }

    /// A query that groups its rows or keeps some of them is not merged into its reader.
    #[test]
    fn a_query_that_groups_or_limits_is_refused() {
        for sql in [
            "SELECT AVG(c) FROM (SELECT UserID, COUNT(*) c FROM hits GROUP BY UserID)",
            "WITH t AS (SELECT DISTINCT a FROM hits) SELECT COUNT(*) FROM t",
            "SELECT * FROM (SELECT MAX(a) AS m FROM hits)",
            "SELECT * FROM (SELECT a FROM hits ORDER BY a LIMIT 3)",
            "SELECT * FROM (SELECT a FROM hits OFFSET 3)",
            "SELECT x FROM (SELECT * FROM hits) t(x)",
        ] {
            assert!(
                matches!(inlined(sql), Err(PlanError::Unsupported(_))),
                "{sql}: {:?}",
                inlined(sql)
            );
        }
        let deep = (0..40).fold("SELECT a FROM hits".to_string(), |sql, at| {
            format!("WITH q{at} AS ({sql}) SELECT a FROM q{at}")
        });
        assert_eq!(
            inlined(&deep).map(|_| ()),
            Err(PlanError::Unsupported(
                "queries read through more than 32 others"
            ))
        );
    }
}
