//! A query as written made a query of one table: each query of its WITH or nested in its FROM
//! is merged into its reader where that is exactly what the reader asked, else read as the
//! table a step of the job wrote of its rows. A pure rewrite of the syntax tree, before any
//! planning.

use std::borrow::Cow;

use super::lower::{lower, same_name, Nested, Read};
use super::plan::has_aggregate;
use super::walk::{children, exprs, nested};
use super::{
    BinOp, Cte, Expr, Ident, JoinKind, NumberKind, PlanError, Query, SelectItem, SetOp, Source,
    Subquery, Written,
};

/// What a nested query gave, by its id, once the steps before it ran.
#[derive(Debug, Clone, PartialEq)]
pub enum Answer {
    /// A subquery's values: of its one column, in each of its rows.
    Values(Vec<Value>),
    /// The name of the table a step wrote a CTE's or derived table's rows to ([`merges`]), or a
    /// UNION ALL's operand its own.
    Table(String),
    /// A CTE or derived table its readers merge into themselves.
    Merged,
}

/// A value a subquery answered, which stands in its place as a literal.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Int(i64),
    /// A finite float: its magnitude, printed exactly, a DOUBLE's with an exponent and a
    /// DECIMAL's without, as DuckDB reads each, and its sign.
    Float {
        text: String,
        negative: bool,
    },
    /// A DECIMAL: its magnitude's digits, `scale` of them after the point, and its sign.
    Decimal {
        text: String,
        scale: u8,
        negative: bool,
    },
    Text(String),
    /// A day, as `YYYY-MM-DD`.
    Date(String),
    Null,
}

impl Value {
    /// The finite `value`, a `number` in DuckDB.
    pub fn float(value: f64, number: NumberKind) -> Option<Self> {
        let text = match number {
            NumberKind::Integer | NumberKind::Double => format!("{:e}", value.abs()),
            NumberKind::Scaled | NumberKind::Decimal | NumberKind::Nearest | NumberKind::Near => {
                value.abs().to_string()
            }
        };
        let negative = value.is_sign_negative();
        value.is_finite().then_some(Self::Float { text, negative })
    }

    /// The DECIMAL of `units` of 10^-`scale`.
    pub fn decimal(units: i128, scale: u8) -> Self {
        let places = usize::from(scale);
        let digits = format!("{:0>1$}", units.unsigned_abs(), places + 1);
        let (whole, fraction) = digits.split_at(digits.len() - places);
        let text = match places {
            0 => format!("{whole}."),
            _ => format!("{whole}.{fraction}"),
        };
        Self::Decimal {
            text,
            scale,
            negative: units < 0,
        }
    }

    /// The literal the parser reads for it.
    pub(super) fn expr(&self) -> Expr<'_> {
        match self {
            Self::Int(value) => Expr::Int(*value),
            Self::Float { text, negative } | Self::Decimal { text, negative, .. } => match negative
            {
                false => Expr::Number(text),
                true => Expr::Binary {
                    op: BinOp::Sub,
                    left: Box::new(Expr::Int(0)),
                    right: Box::new(Expr::Number(text)),
                },
            },
            Self::Text(text) => Expr::Str(Cow::Borrowed(text)),
            Self::Date(day) => Expr::Cast {
                expr: Box::new(Expr::Str(Cow::Borrowed(day))),
                to: Ident("date"),
            },
            Self::Null => Expr::Null,
        }
    }
}

/// `query` as a query of one table, each query it reads merged into it ([`lower`]), and its
/// SELECT list as written, which names its result columns. A query nested in it whose answer
/// is in `answers`, by its id ([`super::Subquery::id`]), is its literals or its table.
pub fn inline<'a>(
    query: &Written<'a>,
    answers: &'a [Answer],
) -> Result<(Query<'a>, Vec<SelectItem<'a>>), PlanError> {
    inline_in(query, &[], answers)
}

/// A nested query made a query of one table, as [`inline`] makes one.
#[derive(Clone)]
pub struct Inlined<'a> {
    pub query: Query<'a>,
    /// Its SELECT list as written, renamed by a CTE's or derived table's column names: it names
    /// its result columns.
    pub written: Vec<SelectItem<'a>>,
    pub nesting: Nesting,
}

/// Where a nested query stands, and what it gives its reader.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Nesting {
    /// A subquery `IN` reads, as a set of values.
    Listed,
    /// A subquery read as one value.
    Value,
    /// A CTE or derived table that a step writes as a table ([`merges`]).
    Table,
    /// A CTE or derived table its readers merge into themselves.
    Merged,
    /// An operand of a UNION ALL, `count` of them numbered from `first`, each a step that writes
    /// its rows to the one table their reader reads.
    Operand { first: usize, count: usize },
}

/// Nested query `id` of `query` made a query of one table where it stands, the WITHs around it
/// in scope; `None` when `query` has none of that id. The queries it reads come before it, and
/// `answers` has them. Of the queries around it, it reads none: a name of one is refused.
pub fn subquery<'a>(
    query: &Written<'a>,
    id: usize,
    answers: &'a [Answer],
) -> Result<Option<Inlined<'a>>, PlanError> {
    let outermost = query;
    let Some((found, stands, scope)) = find(query, id, &[]) else {
        return Ok(None);
    };
    let (mut query, written) = inline_in(found, &scope, answers).map_err(|err| match err {
        PlanError::UnknownTable => PlanError::Unsupported(
            "a subquery that names a table it does not read, as a correlated subquery does",
        ),
        err => err,
    })?;
    // A JOIN reads a table on each side. One that pads this side reads what it computes from a
    // step's table ([`computes`]), and a FULL one the rows it keeps: a filter in the WHERE would
    // drop the other side's rows of no match, and one in the ON keep the rows it fails.
    let apart = |name| {
        let joins = joined(outermost, id, name);
        let padded = joins.iter().any(|(_, padded)| *padded);
        let full = joins.iter().any(|(kind, _)| *kind == JoinKind::Full);
        padded && computes(&query)
            || full && query.where_.is_some()
            || !joins.is_empty() && query.from.table().is_none()
    };
    let (nesting, written) = match stands {
        Found::Value { listed: true } => (Nesting::Listed, written),
        Found::Value { listed: false } => (Nesting::Value, written),
        Found::Operand(operands) => {
            let (first, count) = (operands[0].id, operands.len());
            (Nesting::Operand { first, count }, written)
        }
        Found::Table { name, .. } if merges(&query) && !apart(name) => (Nesting::Merged, written),
        Found::Table { columns, .. } => (Nesting::Table, renamed(&query, written, columns)?),
    };
    // IN reads a set: a query of one column's rows, none grouped or cut, gives each value once,
    // grouped by it as `lower` groups a DISTINCT.
    let one_column = matches!(query.select.as_slice(), [item] if !matches!(item.expr, Expr::Star));
    if nesting == Nesting::Listed && one_column && merges(&query) {
        query.group_by = vec![query.select[0].expr.clone()];
        query.order_by.clear();
    }
    Ok(Some(Inlined {
        query,
        written,
        nesting,
    }))
}

/// What a nested query is where it stands: a subquery in an expression, a CTE or derived table
/// with names for its columns, or one of a UNION ALL's operands.
#[derive(Clone, Copy)]
enum Found<'s, 'a> {
    Value {
        listed: bool,
    },
    Table {
        columns: &'s [Ident<'a>],
        /// A CTE's name.
        name: Option<Ident<'a>>,
    },
    Operand(&'s [Subquery<'a>]),
}

/// Nested query `id` in `query`, what it is, and the WITH queries in scope where it stands,
/// `outer` around `query`.
fn find<'s, 'a>(
    query: &'s Written<'a>,
    id: usize,
    outer: &[&'s Cte<'a>],
) -> Option<(&'s Written<'a>, Found<'s, 'a>, Vec<&'s Cte<'a>>)> {
    let with = &query.from.with;
    let scope = |count| {
        outer
            .iter()
            .copied()
            .chain(&with[..count])
            .collect::<Vec<_>>()
    };
    for (at, cte) in with.iter().enumerate() {
        if cte.id == id {
            let table = Found::Table {
                columns: &cte.columns,
                name: Some(cte.name),
            };
            return Some((&cte.query, table, scope(at)));
        }
        if let Some(found) = find(&cte.query, id, &scope(at)) {
            return Some(found);
        }
    }
    let scope = scope(with.len());
    let sources = match &query.from.source {
        Source::Join(join) => vec![&join.left.source, &join.right.source],
        source => vec![source],
    };
    for source in sources {
        let Source::Nested {
            id: nested,
            query,
            columns,
        } = source
        else {
            continue;
        };
        if *nested == id {
            let name = None;
            return Some((query, Found::Table { columns, name }, scope));
        }
        if let Some(found) = find(query, id, &scope) {
            return Some(found);
        }
    }
    if let Source::SetOp(SetOp { operands, .. }) = &query.from.source {
        for operand in operands {
            if operand.id == id {
                return Some((&operand.query, Found::Operand(operands), scope));
            }
            if let Some(found) = find(&operand.query, id, &scope) {
                return Some(found);
            }
        }
    }
    let mut exprs = exprs(query);
    while let Some(expr) = exprs.pop() {
        let (subquery, listed) = match expr {
            Expr::Subquery(subquery) => (subquery, false),
            Expr::InQuery { query, .. } => (query, true),
            _ => {
                exprs.extend(children(expr));
                continue;
            }
        };
        if subquery.id == id {
            return Some((&subquery.query, Found::Value { listed }, scope));
        }
        if let Some(found) = find(&subquery.query, id, &scope) {
            return Some(found);
        }
        exprs.extend(children(expr));
    }
    None
}

/// How the JOINs in `query`, and in the queries in it, read nested query `id`, or a WITH's query
/// by the `name` of that one: each one's kind, and whether it pads that side ([`JoinKind::pads`]).
fn joined(query: &Written<'_>, id: usize, name: Option<Ident<'_>>) -> Vec<(JoinKind, bool)> {
    let of_it = |source: &Source<'_>| match source {
        Source::Nested { id: own, .. } => *own == id,
        Source::Named(own) => name.is_some_and(|name| same_name(*own, name)),
        _ => false,
    };
    let own = match &query.from.source {
        Source::Join(join) => (join.kind.pads().into_iter())
            .zip([&join.left, &join.right])
            .filter(|(_, side)| of_it(&side.source))
            .map(|(padded, _)| (join.kind, padded))
            .collect(),
        _ => Vec::new(),
    };
    let nested = nested(query).into_iter();
    own.into_iter()
        .chain(nested.flat_map(|nested| joined(nested, id, name)))
        .collect()
}

/// [`inline`] of `query`, where the queries of WITHs around it, `outer`, are in scope: a later
/// one hides an earlier of its name. Nesting is bounded by the parser's count of nested queries.
fn inline_in<'s, 'a>(
    query: &'s Written<'a>,
    outer: &[&'s Cte<'a>],
    answers: &'a [Answer],
) -> Result<(Query<'a>, Vec<SelectItem<'a>>), PlanError> {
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
    let Source::Join(join) = &query.from.source else {
        let side = side(&query.from.source, query.alias, &scope, answers)?;
        return lower(query, &side.read(), answers);
    };
    let [left, right] = [&join.left, &join.right].map(|joined| {
        let side = side(&joined.source, joined.alias, &scope, answers)?;
        let name = side.name().ok_or(PlanError::Unsupported(
            "a JOIN of a derived table without a name",
        ))?;
        Ok::<_, PlanError>((name, side))
    });
    let (left, right) = (left?, right?);
    let sides = [(left.0, left.1.read()), (right.0, right.1.read())];
    let read = Read::Join {
        sides: &sides,
        kind: join.kind,
        on: join.on.as_ref(),
    };
    lower(query, &read, answers)
}

/// What a query reads of `source`, named `alias`, the WITHs `scope` around it: a table, the
/// table a step wrote of a nested query, or a nested query merged into its reader.
fn side<'s, 'a>(
    source: &'s Source<'a>,
    alias: Option<Ident<'a>>,
    scope: &[&'s Cte<'a>],
    answers: &'a [Answer],
) -> Result<Side<'a>, PlanError> {
    let (id, name, inner, scope, columns) = match source {
        Source::Named(name) => {
            let Some(at) = scope.iter().rposition(|cte| same_name(cte.name, *name)) else {
                let table = *name;
                let name = alias.unwrap_or(table);
                return Ok(Side::Table { table, name });
            };
            let cte = scope[at];
            let name = Some(alias.unwrap_or(*name));
            (cte.id, name, &cte.query, &scope[..at], &cte.columns)
        }
        Source::Nested {
            id,
            query: inner,
            columns,
        } => (*id, alias, &**inner, scope, columns),
        Source::Join(_) => return Err(PlanError::Unsupported("a JOIN of a JOIN")),
        // The table its operands' steps wrote, under the first's number.
        Source::SetOp(SetOp { operands, .. }) => match answers.get(operands[0].id) {
            Some(Answer::Table(table)) => {
                let table = Ident(table);
                return Ok(Side::Table { table, name: table });
            }
            _ => {
                return Err(PlanError::Unsupported(
                    "a UNION, INTERSECT or EXCEPT outside a query job",
                ))
            }
        },
        Source::OneRow => {
            return Err(PlanError::Unsupported(
                "a SELECT without FROM, but of subqueries' values in the query a job answers",
            ))
        }
    };
    if let Some(Answer::Table(table)) = answers.get(id) {
        let table = Ident(table);
        let name = name.unwrap_or(table);
        return Ok(Side::Table { table, name });
    }
    let (inner, written) = inline_in(inner, scope, answers)?;
    let nested = merged(inner, written, columns)?;
    Ok(Side::Nested {
        name,
        nested: Box::new(nested),
    })
}

/// What [`side`] found, which a [`Read`] borrows.
enum Side<'a> {
    Table {
        table: Ident<'a>,
        name: Ident<'a>,
    },
    Nested {
        name: Option<Ident<'a>>,
        nested: Box<Nested<'a>>,
    },
}

impl<'a> Side<'a> {
    fn read(&self) -> Read<'_, 'a> {
        match self {
            Self::Table { table, name } => Read::Table {
                table: *table,
                name: *name,
            },
            Self::Nested { name, nested } => Read::Nested {
                name: *name,
                nested,
            },
        }
    }

    fn name(&self) -> Option<Ident<'a>> {
        match self {
            Self::Table { name, .. } => Some(*name),
            Self::Nested { name, .. } => *name,
        }
    }
}

/// Whether `query`, lowered, is merged into its reader, a join too: not where it groups its rows,
/// keeps some of them or computes windows over them, which would not be what the reader asked:
/// its filter would run first. A step writes such a query's rows as a table first
/// ([`Nesting::Table`]).
fn merges(query: &Query<'_>) -> bool {
    let windowed = query.select.iter().any(|item| has_window(&item.expr));
    let cut = query.limit.is_some() || query.offset.is_some();
    !grouped(query) && !windowed && !cut
}

/// Whether `query` selects anything but plain columns. A JOIN that pads it gives such a value as
/// NULL in a row of no match, where the same expression of that row's NULLs may not be: a
/// constant, a COALESCE. So its reader reads it from a step's table.
fn computes(query: &Query<'_>) -> bool {
    let plain = |item: &SelectItem<'_>| matches!(item.expr, Expr::Star | Expr::Ident(_));
    !query.select.iter().all(plain)
}

/// Whether `query` groups its rows: by its keys, or into one group of its aggregates.
pub(super) fn grouped<From>(query: &Query<'_, From>) -> bool {
    let aggregates = query.select.iter().any(|item| has_aggregate(&item.expr));
    !query.group_by.is_empty() || query.having.is_some() || aggregates
}

/// Whether `expr` holds a window function.
pub(super) fn has_window(expr: &Expr<'_>) -> bool {
    matches!(expr, Expr::Window(_)) || children(expr).into_iter().any(has_window)
}

/// `query`, lowered, as a query its reader merges into itself, its columns renamed `columns`:
/// refused where it does not merge, outside a job that runs it as a step. Without LIMIT its
/// ORDER BY orders nothing its reader sees.
fn merged<'a>(
    query: Query<'a>,
    written: Vec<SelectItem<'a>>,
    columns: &[Ident<'a>],
) -> Result<Nested<'a>, PlanError> {
    if !merges(&query) {
        return Err(PlanError::Unsupported(
            "a CTE or derived table that groups, cuts or windows its rows, outside a query job",
        ));
    }
    let written = renamed(&query, written, columns)?;
    Ok(Nested {
        names: written.iter().map(SelectItem::name).collect(),
        star: query
            .select
            .iter()
            .position(|item| matches!(item.expr, Expr::Star)),
        query,
        written,
    })
}

/// The SELECT list as written of `query`, lowered, its columns renamed `columns` in order.
fn renamed<'a>(
    query: &Query<'a>,
    written: Vec<SelectItem<'a>>,
    columns: &[Ident<'a>],
) -> Result<Vec<SelectItem<'a>>, PlanError> {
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
    Ok(renamed.collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::sql_parser::{parse_sql_v0, Reads};

    fn inlined(sql: &str) -> Result<(Query<'_>, Vec<SelectItem<'_>>), PlanError> {
        inline(
            &parse_sql_v0(sql).unwrap_or_else(|err| panic!("{sql}: {err:?}")),
            &[],
        )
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

    /// A query that groups its rows or keeps some of them is not merged into its reader: only a
    /// job's step runs it. A statement nests at most 16 queries.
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
        let deep = |count| {
            (0..count).fold("SELECT a FROM hits".to_string(), |sql, at| {
                format!("WITH q{at} AS ({sql}) SELECT a FROM q{at}")
            })
        };
        assert_eq!(query(&deep(16)), query("SELECT a FROM hits"));
        assert!(parse_sql_v0(&deep(17)).is_err());
    }

    /// Queries nested in a statement are numbered as they close, so one a query reads comes
    /// before it. Each is a query of one table where it stands, the WITHs around it in scope,
    /// with the answers of those it reads: a CTE or derived table that groups its rows is a
    /// table step's, under its column names, and its readers read that table; IN reads a set,
    /// so of plain rows it takes each value once.
    #[test]
    fn a_nested_query_is_a_query_of_one_table_where_it_stands() {
        let written = parse_sql_v0(
            "WITH t AS (SELECT * FROM hits WHERE a = 1), g (k, n) AS (SELECT a, COUNT(*) FROM t \
             GROUP BY a) SELECT COUNT(*) FROM hits WHERE b IN (SELECT b FROM t WHERE c > \
             (SELECT AVG(c) FROM hits) ORDER BY b) AND d = (SELECT MAX(n) FROM g)",
        )
        .unwrap();
        let answers = [
            Answer::Merged,
            Answer::Table("#1".into()),
            Answer::Values(vec![Value::Int(5)]),
        ];
        let found = |id| subquery(&written, id, &answers).unwrap();
        let nested = |id| found(id).map(|inlined| (inlined.query, inlined.nesting));
        let filtered = "SELECT * FROM hits WHERE a = 1";
        assert_eq!(nested(0), Some((query(filtered), Nesting::Merged)));
        let grouped = "SELECT a, COUNT(*) FROM hits WHERE a = 1 GROUP BY a";
        assert_eq!(nested(1), Some((query(grouped), Nesting::Table)));
        let names = found(1).map(|inlined| inlined.written.iter().map(|item| item.alias).collect());
        assert_eq!(names, Some(vec![Some(Ident("k")), Some(Ident("n"))]));
        assert_eq!(
            nested(2),
            Some((query("SELECT AVG(c) FROM hits"), Nesting::Value))
        );
        let distinct = "SELECT DISTINCT b FROM hits WHERE a = 1 AND c > 5";
        assert_eq!(nested(3), Some((query(distinct), Nesting::Listed)));
        let read = nested(4).map(|(query, nesting)| (query.from, nesting));
        assert_eq!(read, Some((Reads::Table(Ident("#1")), Nesting::Value)));
        assert_eq!(nested(5), None);
    }

    /// What a LEFT JOIN's right side computes is NULL in a row of no match, so a step writes it,
    /// whether the join reads it nested or by name; the left side, whose rows are all kept, and an
    /// INNER JOIN's merge, as a right side of plain columns does.
    #[test]
    fn a_left_join_reads_what_its_right_side_computes_from_a_step() {
        let nesting = |sql: &str| {
            let written = parse_sql_v0(sql).unwrap();
            subquery(&written, 0, &[]).unwrap().unwrap().nesting
        };
        let (plain, computed) = (
            "SELECT k, n FROM hits",
            "SELECT k, COALESCE(n, 0) AS n FROM hits",
        );
        for (kind, side, step) in [
            ("LEFT", computed, Nesting::Table),
            ("LEFT", plain, Nesting::Merged),
            ("INNER", computed, Nesting::Merged),
        ] {
            let nested = format!("SELECT r.n FROM hits l {kind} JOIN ({side}) r ON l.k = r.k");
            assert_eq!(nesting(&nested), step, "{nested}");
            let named =
                format!("WITH q AS ({side}) SELECT r.n FROM hits {kind} JOIN q r ON r.k = 1");
            assert_eq!(nesting(&named), step, "{named}");
        }
        let left = format!("SELECT r.k FROM ({computed}) l LEFT JOIN hits r ON l.k = r.k");
        assert_eq!(nesting(&left), Nesting::Merged);
    }

    /// Either side of a FULL JOIN is so read, and one with a filter too, which neither its WHERE
    /// nor its ON would apply to that side's rows alone.
    #[test]
    fn a_full_join_reads_a_filtered_side_from_a_step() {
        for (side, step) in [
            ("SELECT k FROM hits", Nesting::Merged),
            ("SELECT k, 1 AS n FROM hits", Nesting::Table),
            ("SELECT k FROM hits WHERE n > 1", Nesting::Table),
        ] {
            for sql in [
                format!("SELECT l.k FROM ({side}) l FULL JOIN hits r ON l.k = r.k"),
                format!("SELECT l.k FROM hits l FULL JOIN ({side}) r ON l.k = r.k"),
            ] {
                let written = parse_sql_v0(&sql).unwrap();
                let inlined = subquery(&written, 0, &[]).unwrap().unwrap();
                assert_eq!(inlined.nesting, step, "{sql}");
            }
        }
    }

    /// Of a subquery's own rows IN takes the ones it keeps or groups as it keeps them; one that
    /// names its reader's table, as a correlated subquery does, is refused; and a statement
    /// nests at most 16 queries.
    #[test]
    fn a_subquery_reads_only_its_own_table() {
        for sql in [
            "SELECT b FROM hits ORDER BY b LIMIT 3",
            "SELECT b FROM hits GROUP BY b HAVING COUNT(*) > 1",
            "SELECT MAX(b) FROM hits",
        ] {
            let outer = format!("SELECT COUNT(*) FROM hits WHERE b IN ({sql})");
            let written = parse_sql_v0(&outer).unwrap();
            let inlined = subquery(&written, 0, &[]).unwrap().unwrap();
            assert_eq!(inlined.query, query(sql), "{sql}");
        }
        let correlated = parse_sql_v0(
            "SELECT COUNT(*) FROM hits a WHERE x > (SELECT AVG(x) FROM hits b WHERE b.r = a.r)",
        )
        .unwrap();
        assert!(matches!(
            subquery(&correlated, 0, &[]).map(|_| ()),
            Err(PlanError::Unsupported(_))
        ));
        let many = |count| {
            let terms = vec!["x IN (SELECT x FROM hits)"; count].join(" OR ");
            parse_sql_v0(&format!("SELECT COUNT(*) FROM hits WHERE {terms}")).map(|_| ())
        };
        assert!(many(16).is_ok());
        assert!(many(17).is_err());
    }
}
