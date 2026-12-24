//! Which queries mean in Trino's SQL, and so in Athena's, what they mean here, so that either
//! engine may answer them. What is not known to mean the same differs. A query is taken to be one
//! that Trino accepts: of any other, this says nothing.
//!
//! Sums and averages of doubles may differ in their last digits, as they do from run to run.

use super::walk::{children, exprs_mut, visit_queries};
use super::{
    parse_query, AggFn, BinOp, Expr, Ident, Join, JoinKind, PResult, Query, SelectItem, Source,
    Written,
};

/// A column's type, as far as Trino differs in it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Alike {
    /// In every use that [`unnamed_in_trino`] allows.
    Yes,
    /// Trino's DATE_TRUNC of a DATE is a DATE, and here a TIMESTAMP.
    Date,
    /// A NaN is unequal to itself in Trino, and here equal and the greatest.
    Double,
    /// It is computed or printed in another way.
    No,
}

/// Which columns of the answer to `sql` it leaves without a name; or why it may mean another
/// thing in Trino. `columns` are those of the tables it reads.
pub fn unnamed_in_trino(
    sql: &str,
    columns: &[(&str, Alike)],
) -> PResult<Result<Vec<usize>, &'static str>> {
    let mut query = parse_query(sql)?;
    Ok(Names::of(&mut query, columns)
        .and_then(|names| {
            let mut found = Ok(());
            visit_queries(&mut query, &mut |query| {
                if found.is_ok() {
                    found = names.check_query(query);
                }
            });
            found
        })
        .and_then(|()| unnamed(&query, &[])))
}

type Check = Result<(), &'static str>;

/// What the names in a query stand for. No alias is a column's name, nor of two expressions.
struct Names<'a> {
    columns: &'a [(&'a str, Alike)],
    /// The aliases of what may be, or is computed from, a column of a kind but `Yes`.
    aliases: Vec<(&'a str, Alike)>,
}

impl<'a> Names<'a> {
    fn of(query: &mut Written<'a>, columns: &'a [(&'a str, Alike)]) -> Result<Self, &'static str> {
        let mut aliased: Vec<SelectItem<'a>> = Vec::new();
        visit_queries(query, &mut |query| {
            aliased.extend(
                (query.select.iter())
                    .filter(|item| item.alias.is_some())
                    .cloned(),
            );
        });
        let mut names = Self {
            columns,
            aliases: Vec::new(),
        };
        for (at, SelectItem { expr, alias }) in aliased.iter().enumerate() {
            let Some(Ident(alias)) = alias else { continue };
            let itself = matches!(expr, Expr::Ident(Ident(name))
                | Expr::Qualified { column: Ident(name), .. } if name.eq_ignore_ascii_case(alias));
            let others = (aliased.iter().take(at)).filter_map(|item| Some(item.alias?.0));
            let mut names = columns.iter().map(|(name, _)| *name).chain(others);
            if !itself && names.any(|name| name.eq_ignore_ascii_case(alias)) {
                // The two choose between them by different rules.
                return Err("an alias that is another column's name");
            }
        }
        // An alias may be of an expression of another: until none is found to be more.
        loop {
            let before = names.aliases.len();
            for SelectItem { expr, alias } in &aliased {
                let Some(Ident(alias)) = alias else { continue };
                for kind in [Alike::Date, Alike::Double] {
                    if names.may_be(expr, kind) && !names.is(alias, kind) {
                        names.aliases.push((alias, kind));
                    }
                }
            }
            if names.aliases.len() == before {
                return Ok(names);
            }
        }
    }

    fn is(&self, name: &str, kind: Alike) -> bool {
        (self.columns.iter().chain(&self.aliases))
            .any(|(own, own_kind)| own.eq_ignore_ascii_case(name) && *own_kind == kind)
    }

    /// Whether a value of `expr` may be one of a column of `kind`, or computed from one.
    fn may_be(&self, expr: &Expr<'_>, kind: Alike) -> bool {
        match expr {
            Expr::Ident(name) | Expr::Qualified { column: name, .. } => self.is(name.0, kind),
            Expr::Agg {
                func: AggFn::Count, ..
            } => false,
            Expr::Subquery(nested) => self.any_item_may_be(&nested.query, kind),
            _ => children(expr)
                .into_iter()
                .any(|child| self.may_be(child, kind)),
        }
    }

    fn any_item_may_be(&self, query: &Written<'_>, kind: Alike) -> bool {
        (query.select.iter()).any(|item| self.may_be(&item.expr, kind))
    }

    /// Whether `expr` is a DOUBLE for certain.
    fn is_double(&self, expr: &Expr<'_>) -> bool {
        match expr {
            Expr::Ident(Ident(name))
            | Expr::Qualified {
                column: Ident(name),
                ..
            } => {
                let mut named = (self.columns.iter())
                    .filter(|(own, _)| own.eq_ignore_ascii_case(name))
                    .peekable();
                named.peek().is_some() && named.all(|(_, kind)| *kind == Alike::Double)
            }
            Expr::Number(number) => number.is_double(),
            Expr::Cast { to, .. } => to.0.eq_ignore_ascii_case("double"),
            Expr::Agg {
                func: AggFn::Avg, ..
            } => true,
            Expr::Agg {
                func: AggFn::Sum,
                arg,
                ..
            } => self.is_double(arg),
            Expr::Binary { left, right, .. } => self.is_double(left) || self.is_double(right),
            _ => false,
        }
    }

    fn check_query(&self, query: &mut Written<'_>) -> Check {
        let Query {
            from,
            qualify,
            sets,
            ..
        } = &*query;
        if qualify.is_some() {
            return Err("QUALIFY");
        }
        if !sets.is_empty() {
            return Err("GROUPING SETS, a ROLLUP or a CUBE");
        }
        let mut sources = vec![&from.source];
        while let Some(source) = sources.pop() {
            match source {
                Source::Join(join) => {
                    let Join {
                        kind,
                        left,
                        right,
                        using,
                        ..
                    } = &**join;
                    if !using.is_empty() {
                        // There the table's own column of that name is no more.
                        return Err("a JOIN with USING");
                    }
                    if matches!(kind, JoinKind::Semi | JoinKind::Anti) {
                        // There the word is the table's alias.
                        return Err("a SEMI or ANTI JOIN");
                    }
                    sources.extend([&left.source, &right.source]);
                }
                Source::SetOp(_) if self.columns.iter().any(|(_, kind)| *kind != Alike::Yes) => {
                    // Its columns are matched by place, and these names are not.
                    return Err("a set operation over a table with a column of an unlike type");
                }
                Source::Nested { columns, .. } if !columns.is_empty() => {
                    return Err("a list of column names");
                }
                Source::Named(_) | Source::Nested { .. } | Source::SetOp(_) | Source::OneRow => {}
            }
        }
        if from.with.iter().any(|cte| !cte.columns.is_empty()) {
            return Err("a list of column names");
        }
        exprs_mut(query)
            .into_iter()
            .try_for_each(|expr| self.check(expr))
    }

    fn check(&self, expr: &Expr<'_>) -> Check {
        match expr {
            Expr::Ident(name) | Expr::Qualified { column: name, .. } => {
                if self.is(name.0, Alike::No) {
                    return Err("a column of an unlike type");
                }
            }
            Expr::Star => {
                if self.columns.iter().any(|(_, kind)| *kind == Alike::No) {
                    return Err("a column of an unlike type");
                }
            }
            Expr::Number(number) if !number.is_double() => {
                return Err("arithmetic of decimals");
            }
            Expr::Agg {
                func,
                arg,
                distinct,
                ..
            } => match func {
                AggFn::Count if !distinct && arg.is_star() => return Ok(()),
                AggFn::Count | AggFn::Sum | AggFn::Avg => {}
                AggFn::Min | AggFn::Max if self.may_be(arg, Alike::Double) => {
                    return Err("the least or greatest of doubles");
                }
                AggFn::Min | AggFn::Max => {}
                AggFn::ApproxDistinct => return Err("an approximate count"),
                AggFn::Spread(_) | AggFn::Quantile(_) => {
                    return Err("a variance, a correlation or a quantile");
                }
            },
            Expr::Binary { op, left, right } => self.check_binary(*op, left, right)?,
            Expr::Compare { .. }
            | Expr::NotDistinct { .. }
            | Expr::Between { .. }
            | Expr::In { .. } => return self.check_compared(children(expr)),
            Expr::InQuery { left, query, .. } => {
                if self.any_item_may_be(&query.query, Alike::Double) {
                    return Err("a comparison of doubles");
                }
                return self.check_compared(vec![left]);
            }
            Expr::Cast { expr, to } => return self.check_cast(expr, to.0),
            Expr::Call { name, args } => {
                self.check_call(&name.0.to_ascii_lowercase(), args)?;
            }
            // No query as written has one.
            Expr::StarBut(_) | Expr::ColumnOr { .. } => return Err("a rewritten query"),
            Expr::StarOf(_) => return Err("a * of one table"),
            Expr::Int(_)
            | Expr::Number(_)
            | Expr::Str(_)
            | Expr::Null
            | Expr::Like { .. }
            | Expr::And(..)
            | Expr::Or(..)
            | Expr::Not(_)
            | Expr::IsNull { .. }
            | Expr::Case { .. }
            | Expr::Window(_)
            | Expr::Subquery(_)
            | Expr::Exists { .. } => {}
        }
        children(expr)
            .into_iter()
            .try_for_each(|child| self.check(child))
    }

    fn check_binary(&self, op: BinOp, left: &Expr<'_>, right: &Expr<'_>) -> Check {
        let by_a_number = match right {
            Expr::Int(by) => *by != 0,
            Expr::Number(by) => by.double().is_some_and(|by| by != 0.0),
            _ => false,
        };
        match op {
            BinOp::Add | BinOp::Sub | BinOp::Mul | BinOp::Concat => Ok(()),
            // There of integers it is an integer, and by 0 an error or an infinity.
            BinOp::Div if by_a_number && (self.is_double(left) || self.is_double(right)) => Ok(()),
            BinOp::Div => Err("a division that may be of integers or by 0"),
            BinOp::Rem if by_a_number && !self.may_be(left, Alike::Double) => Ok(()),
            BinOp::Rem => Err("a remainder of doubles or that may be by 0"),
            BinOp::Pair => Err("an aggregate of pairs"),
        }
    }

    /// Of values compared with each other, where a decimal literal is its exact value or the
    /// other's double.
    fn check_compared(&self, operands: Vec<&Expr<'_>>) -> Check {
        for operand in operands {
            if self.may_be(operand, Alike::Double) {
                return Err("a comparison of doubles");
            }
            if !matches!(operand, Expr::Number(_)) {
                self.check(operand)?;
            }
        }
        Ok(())
    }

    fn check_cast(&self, expr: &Expr<'_>, to: &str) -> Check {
        let to = to.to_ascii_lowercase();
        match (to.as_str(), expr) {
            ("double", Expr::Number(_)) => Ok(()),
            ("double" | "varchar" | "date" | "timestamp", _) => self.check(expr),
            // They round halves by different rules.
            _ => Err("a cast but to DOUBLE, VARCHAR, DATE or TIMESTAMP"),
        }
    }

    /// Of a call, its arguments' own expressions aside.
    fn check_call(&self, name: &str, args: &[Expr<'_>]) -> Check {
        const UNITS: [&str; 8] = [
            "year", "quarter", "month", "week", "day", "hour", "minute", "second",
        ];
        let unit = |unit: &str| UNITS.iter().any(|own| own.eq_ignore_ascii_case(unit));
        let same = match (name, args) {
            (
                "abs" | "floor" | "ceil" | "ceiling" | "length" | "lower" | "upper" | "coalesce"
                | "starts_with" | "row_number" | "rank" | "dense_rank" | "lag" | "lead"
                | "first_value" | "last_value",
                _,
            ) => true,
            ("nullif", args) => return self.check_compared(args.iter().collect()),
            // From 0 there is no text there, and here from 1.
            ("substring" | "substr", [_, Expr::Int(from), length @ ..]) => {
                *from > 0 && matches!(length, [] | [Expr::Int(_)])
            }
            ("replace", [_, Expr::Str(found), _]) | ("strpos", [_, Expr::Str(found)]) => {
                !found.is_empty()
            }
            ("extract", [Expr::Str(field), _]) => unit(field),
            ("date_trunc", [Expr::Str(field), time]) => {
                unit(field) && !self.may_be(time, Alike::Date)
            }
            (name, [_]) => unit(name),
            _ => false,
        };
        match same {
            true => Ok(()),
            false => Err("a function that may differ"),
        }
    }
}

/// The places in `query`'s answer of columns with neither an alias nor a column's name. `with`
/// names the queries of a WITH around it.
fn unnamed(query: &Written<'_>, with: &[&str]) -> Result<Vec<usize>, &'static str> {
    if !query.select.iter().any(|item| item.expr.is_star()) {
        return Ok((query.select.iter().enumerate())
            .filter(|(_, item)| item.name().is_none())
            .map(|(at, _)| at)
            .collect());
    }
    let own = query.from.with.iter().map(|cte| cte.name.0);
    let with: Vec<&str> = with.iter().copied().chain(own).collect();
    let of_with = |name: &str| with.iter().any(|own| own.eq_ignore_ascii_case(name));
    match (&query.select[..], &query.from.source) {
        ([_], Source::Named(name)) if !of_with(name.0) => Ok(Vec::new()),
        ([_], Source::Nested { query, .. }) => unnamed(query, &with),
        ([_], Source::SetOp(set_op)) => unnamed(&set_op.operands[0].query, &with),
        _ => Err("a * of a WITH's query or a join, or beside other columns"),
    }
}

#[cfg(test)]
mod tests {
    use super::{unnamed_in_trino, Alike};

    const COLUMNS: [(&str, Alike); 6] = [
        ("id", Alike::Yes),
        ("url", Alike::Yes),
        ("at", Alike::Yes),
        ("day", Alike::Date),
        ("price", Alike::Double),
        ("total", Alike::No),
    ];

    fn checked(sql: &str) -> Result<Vec<usize>, &'static str> {
        unnamed_in_trino(sql, &COLUMNS).unwrap()
    }

    #[test]
    fn finds_queries_that_mean_the_same() {
        for sql in [
            "SELECT url, COUNT(*) AS n FROM t WHERE id > 1.5 GROUP BY url ORDER BY n DESC LIMIT 10",
            "SELECT url FROM t WHERE url LIKE '%a%' AND day >= DATE '2020-01-01'",
            "SELECT date_trunc('hour', at) AS h, SUM(price) AS s FROM t GROUP BY 1 ORDER BY 1",
            "SELECT AVG(id) / 100 AS a, price / 2 AS b, id % 10 AS c FROM t",
            "SELECT day, EXTRACT(YEAR FROM day) AS y, month(at) AS m FROM t",
            "SELECT COUNT(DISTINCT url) AS n, MAX(at) AS last, MIN(id) AS first FROM t",
            "WITH w AS (SELECT url, COUNT(price) AS n FROM t GROUP BY url) SELECT url FROM w WHERE n > 5",
            "SELECT a.id AS id FROM t a LEFT JOIN t b ON a.id = b.id WHERE b.url IS NULL",
            "SELECT id, ROW_NUMBER() OVER (PARTITION BY url ORDER BY at) AS r FROM t",
            "SELECT CASE id WHEN 1 THEN 'one' ELSE url END AS name FROM t",
        ] {
            assert_eq!(checked(sql), Ok(Vec::new()), "{sql}");
        }
        let sql = "SELECT url, COUNT(*), id + 1 FROM t GROUP BY url, id + 1";
        assert_eq!(checked(sql), Ok(vec![1, 2]));
        let sql = "SELECT * FROM (SELECT COUNT(*) FROM t)";
        let id = [("id", Alike::Yes)];
        assert_eq!(unnamed_in_trino(sql, &id).unwrap(), Ok(vec![0]));
    }

    #[test]
    fn says_what_may_differ() {
        for (sql, why) in [
            ("SELECT id / 2 AS h FROM t", "a division"),
            ("SELECT price / id AS h FROM t", "a division"),
            ("SELECT SUM(id) / 0 AS h FROM t", "a division"),
            ("SELECT id % id AS h FROM t", "a remainder"),
            ("SELECT id * 1.1 AS x FROM t", "decimals"),
            ("SELECT id FROM t WHERE price > 5", "comparison of doubles"),
            ("SELECT MAX(price) AS m FROM t", "greatest of doubles"),
            ("SELECT EXTRACT(DOW FROM at) AS d FROM t", "a function"),
            ("SELECT date_trunc('month', day) AS m FROM t", "a function"),
            ("SELECT GREATEST(id, 1) AS g FROM t", "a function"),
            ("SELECT CONCAT(url, 'a') AS c FROM t", "a function"),
            ("SELECT TRIM(url) AS c FROM t", "a function"),
            ("SELECT STDDEV(id) AS s FROM t", "a variance"),
            ("SELECT CORR(id, id) AS s FROM t", "a variance"),
            ("SELECT MEDIAN(id) AS m FROM t", "a variance"),
            (
                "SELECT url, COUNT(*) AS n FROM t GROUP BY ROLLUP (url)",
                "GROUPING SETS",
            ),
            (
                "SELECT id FROM t a JOIN t b USING (id)",
                "a JOIN with USING",
            ),
            ("SELECT a.* FROM t a", "a * of one table"),
            (
                "SELECT id FROM t WHERE regexp_matches(url, 'a')",
                "a function",
            ),
            ("SELECT CAST(price AS BIGINT) AS c FROM t", "a cast"),
            ("SELECT SUM(total) AS s FROM t", "unlike type"),
            ("SELECT * FROM t", "unlike type"),
            ("SELECT lower(url) AS url FROM t", "an alias"),
            (
                "SELECT n + 1 AS n FROM (SELECT COUNT(*) AS n FROM t) AS s ORDER BY n + 1",
                "an alias",
            ),
            (
                "SELECT n AS n, id AS n FROM (SELECT COUNT(*) AS n FROM t) AS s",
                "an alias",
            ),
            ("SELECT id FROM t semi JOIN t b ON t.id = b.id", "SEMI"),
            ("SELECT id FROM t UNION SELECT id FROM t", "set operation"),
            (
                "SELECT x FROM (SELECT id FROM t) AS s (x)",
                "list of column names",
            ),
            // Through an alias, a subquery's value and a list of them.
            (
                "SELECT p FROM (SELECT price * 2 AS p FROM t) AS s WHERE p > 5",
                "comparison of doubles",
            ),
            (
                "SELECT date_trunc('year', d) AS y FROM (SELECT day AS d FROM t) AS s",
                "a function",
            ),
            (
                "SELECT id FROM t WHERE id < (SELECT SUM(price) FROM t)",
                "comparison of doubles",
            ),
            (
                "SELECT id FROM t WHERE id IN (SELECT price FROM t)",
                "comparison of doubles",
            ),
            // In every place a query may be.
            (
                "SELECT id FROM t WHERE EXISTS (SELECT id / 2 AS h FROM t)",
                "a division",
            ),
            (
                "SELECT 1 AS o FROM t a JOIN t b ON a.id = b.id / 2 JOIN t c ON a.id = c.id",
                "a division",
            ),
            (
                "WITH w AS (SELECT id / 2 AS h FROM t) SELECT h FROM w",
                "a division",
            ),
            (
                "WITH w AS (SELECT COUNT(*) FROM t) SELECT * FROM (SELECT * FROM w) AS s",
                "unlike type",
            ),
        ] {
            let found = checked(sql);
            assert!(
                found.as_ref().is_err_and(|found| found.contains(why)),
                "{sql}: {found:?}"
            );
        }
        let of = [("id", Alike::Yes)];
        let sql = "WITH w AS (SELECT COUNT(*) FROM t) SELECT * FROM (SELECT * FROM w) AS s";
        assert!(unnamed_in_trino(sql, &of).unwrap().is_err());
    }
}
