//! The parsed query in the forms the planner runs, before it plans: one pass over its
//! syntax, which knows nothing of the table's columns. Each rewrite gives what the query asked,
//! NULLs included, in a form the planner already runs: no rewrite adds work per row.

use super::{AggFn, BinOp, Expr, Ident, OrderItem, PlanError, Query, SelectItem};
use wcol_predicate::CmpOp;

/// `query` rewritten:
/// - a column named with its table is the column alone;
/// - `COUNT` of a constant that is not NULL is `COUNT(*)`;
/// - `x BETWEEN a AND b` is `x >= a AND x <= b`, and `NOT BETWEEN` its negation;
/// - `NOT p` is pushed into `p` ([`negate`]);
/// - `SELECT DISTINCT` groups by each item of the SELECT list ([`distinct_keys`]).
pub(super) fn lower<'a>(query: &Query<'a>) -> Result<Query<'a>, PlanError> {
    let table = query.alias.unwrap_or(query.from);
    let expr = |expr: &Expr<'a>| lower_expr(expr, table);
    let exprs = |exprs: &[Expr<'a>]| exprs.iter().map(expr).collect::<Result<Vec<_>, _>>();
    let select = query.select.iter().map(|item| {
        Ok(SelectItem {
            expr: expr(&item.expr)?,
            alias: item.alias,
        })
    });
    let order_by = query.order_by.iter().map(|item| {
        Ok(OrderItem {
            expr: expr(&item.expr)?,
            desc: item.desc,
        })
    });
    let group_by = match query.distinct {
        true => distinct_keys(query)?,
        false => exprs(&query.group_by)?,
    };
    Ok(Query {
        distinct: false,
        select: select.collect::<Result<_, PlanError>>()?,
        from: query.from,
        alias: query.alias,
        where_: query.where_.as_ref().map(expr).transpose()?,
        group_by,
        having: query.having.as_ref().map(expr).transpose()?,
        order_by: order_by.collect::<Result<_, PlanError>>()?,
        offset: query.offset,
        limit: query.limit,
    })
}

/// The GROUP BY of a `SELECT DISTINCT`: each SELECT item, by its ordinal, so that a group is
/// a distinct row, with ORDER BY and LIMIT as written. DISTINCT of aggregates, of `*`, or with
/// GROUP BY or HAVING of its own is not a grouping by the list, and is refused.
fn distinct_keys<'a>(query: &Query<'a>) -> Result<Vec<Expr<'a>>, PlanError> {
    let refused = |what| Err(PlanError::Unsupported(what));
    if !query.group_by.is_empty() || query.having.is_some() {
        return refused("SELECT DISTINCT with GROUP BY or HAVING");
    }
    for item in &query.select {
        match item.expr {
            Expr::Agg { .. } => return refused("SELECT DISTINCT of an aggregate"),
            Expr::Star => return refused("SELECT DISTINCT *"),
            _ => {}
        }
    }
    Ok((1..=query.select.len() as i64).map(Expr::Int).collect())
}

/// `expr` rewritten, in a query whose table is named `table`. The parser builds AND, OR and
/// arithmetic left-deep, a link for each node it reads: their left sides are walked in a loop,
/// so a long chain takes the stack of its deepest term rather than a frame a link.
fn lower_expr<'a>(expr: &Expr<'a>, table: Ident<'a>) -> Result<Expr<'a>, PlanError> {
    let lower = |right: &Expr<'a>| lower_expr(right, table).map(Box::new);
    let mut links = Vec::new();
    let mut first = expr;
    while let Some((link, left)) = link(first) {
        links.push(link);
        first = left;
    }
    let first = lower_term(first, table)?;
    links.into_iter().rev().try_fold(first, |left, link| {
        let left = Box::new(left);
        Ok(match link {
            Link::And(right) => Expr::And(left, lower(right)?),
            Link::Or(right) => Expr::Or(left, lower(right)?),
            Link::Binary(op, right) => Expr::Binary {
                op,
                left,
                right: lower(right)?,
            },
        })
    })
}

/// A link of a left-deep chain: its operation, with its right side.
enum Link<'e, 'a> {
    And(&'e Expr<'a>),
    Or(&'e Expr<'a>),
    Binary(BinOp, &'e Expr<'a>),
}

/// `expr` as a link of a chain, with the left side it continues to; `None` for a term.
fn link<'e, 'a>(expr: &'e Expr<'a>) -> Option<(Link<'e, 'a>, &'e Expr<'a>)> {
    match expr {
        Expr::And(left, right) => Some((Link::And(right), left)),
        Expr::Or(left, right) => Some((Link::Or(right), left)),
        Expr::Binary { op, left, right } => Some((Link::Binary(*op, right), left)),
        _ => None,
    }
}

/// [`lower_expr`] of what is not a link of a chain.
fn lower_term<'a>(expr: &Expr<'a>, table: Ident<'a>) -> Result<Expr<'a>, PlanError> {
    let lower = |expr: &Expr<'a>| lower_expr(expr, table);
    let boxed = |expr: &Expr<'a>| lower(expr).map(Box::new);
    let all = |exprs: &[Expr<'a>]| exprs.iter().map(lower).collect::<Result<Vec<_>, _>>();
    Ok(match expr {
        Expr::Qualified {
            table: named,
            column,
        } if named.0.eq_ignore_ascii_case(table.0) => Expr::Ident(*column),
        Expr::Qualified { .. } => return Err(PlanError::UnknownTable),
        Expr::Star | Expr::Ident(_) | Expr::Int(_) | Expr::Number(_) | Expr::Str(_) => expr.clone(),
        Expr::Agg {
            func: AggFn::Count,
            distinct: false,
            arg,
        } if matches!(**arg, Expr::Int(_) | Expr::Number(_) | Expr::Str(_)) => Expr::Agg {
            func: AggFn::Count,
            distinct: false,
            arg: Box::new(Expr::Star),
        },
        Expr::Agg {
            func,
            distinct,
            arg,
        } => Expr::Agg {
            func: *func,
            distinct: *distinct,
            arg: boxed(arg)?,
        },
        Expr::And(..) | Expr::Or(..) | Expr::Binary { .. } => lower(expr)?,
        Expr::Compare { op, left, right } => Expr::Compare {
            op: *op,
            left: boxed(left)?,
            right: boxed(right)?,
        },
        Expr::Like {
            left,
            pattern,
            negated,
        } => Expr::Like {
            left: boxed(left)?,
            pattern: boxed(pattern)?,
            negated: *negated,
        },
        Expr::IsNull { left, negated } => Expr::IsNull {
            left: boxed(left)?,
            negated: *negated,
        },
        Expr::Between {
            left,
            low,
            high,
            negated,
        } => between(lower(left)?, lower(low)?, lower(high)?, *negated),
        Expr::Not(negated) => negate(lower(negated)?),
        Expr::Call { name, args } => Expr::Call {
            name: *name,
            args: all(args)?,
        },
        Expr::In {
            left,
            values,
            negated,
        } => Expr::In {
            left: boxed(left)?,
            values: all(values)?,
            negated: *negated,
        },
        Expr::Case {
            branches,
            otherwise,
        } => Expr::Case {
            branches: (branches.iter())
                .map(|(when, then)| Ok((lower(when)?, lower(then)?)))
                .collect::<Result<_, PlanError>>()?,
            otherwise: otherwise.as_deref().map(boxed).transpose()?,
        },
    })
}

/// `left BETWEEN low AND high`, its two bounds, negated by [`negate`] for `NOT BETWEEN`.
fn between<'a>(left: Expr<'a>, low: Expr<'a>, high: Expr<'a>, negated: bool) -> Expr<'a> {
    let bound = |op, right| Expr::Compare {
        op,
        left: Box::new(left.clone()),
        right: Box::new(right),
    };
    let between = Expr::And(
        Box::new(bound(CmpOp::GtEq, low)),
        Box::new(bound(CmpOp::LtEq, high)),
    );
    match negated {
        true => negate(between),
        false => between,
    }
}

/// `NOT predicate`, pushed into it as far as SQL's three-valued logic lets it go: a comparison
/// is its opposite, LIKE, IN and IS NULL are negated, and De Morgan's laws turn AND into OR and
/// back, as they hold for NULL as for TRUE and FALSE. Any other stays `NOT`, for the planner:
/// of a pattern's function, such as `regexp_matches`, it plans the match negated.
fn negate<'a>(predicate: Expr<'a>) -> Expr<'a> {
    let not = |predicate: Box<Expr<'a>>| Box::new(negate(*predicate));
    match predicate {
        Expr::Compare { op, left, right } => Expr::Compare {
            op: op.negated(),
            left,
            right,
        },
        Expr::Like {
            left,
            pattern,
            negated,
        } => Expr::Like {
            left,
            pattern,
            negated: !negated,
        },
        Expr::In {
            left,
            values,
            negated,
        } => Expr::In {
            left,
            values,
            negated: !negated,
        },
        Expr::IsNull { left, negated } => Expr::IsNull {
            left,
            negated: !negated,
        },
        Expr::And(left, right) => Expr::Or(not(left), not(right)),
        Expr::Or(left, right) => Expr::And(not(left), not(right)),
        Expr::Not(predicate) => *predicate,
        other => Expr::Not(Box::new(other)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::sql_parser::parse_sql_v0;

    fn lowered(sql: &str) -> Result<Query<'_>, PlanError> {
        lower(&parse_sql_v0(sql).unwrap())
    }

    /// A column named with the table, or with its alias once it has one, in any case, is the
    /// column; any other table is the request's mistake.
    #[test]
    fn a_column_named_with_its_table_is_the_column() {
        for (sql, plain) in [
            (
                "SELECT hits.URL, COUNT(*) FROM hits WHERE hits.CounterID = 38 GROUP BY hits.URL \
                 ORDER BY HITS.URL",
                "SELECT URL, COUNT(*) FROM hits WHERE CounterID = 38 GROUP BY URL ORDER BY URL",
            ),
            (
                "SELECT COUNT(*) FROM hits h WHERE h.AdvEngineID <> 0",
                "SELECT COUNT(*) FROM hits h WHERE AdvEngineID <> 0",
            ),
            (
                "SELECT SUM(\"h\".\"Income\") FROM hits AS h",
                "SELECT SUM(Income) FROM hits AS h",
            ),
        ] {
            assert_eq!(lowered(sql), lowered(plain), "{sql}");
        }
        for sql in [
            "SELECT COUNT(*) FROM hits WHERE users.CounterID = 38",
            "SELECT hits.URL FROM hits h",
            "SELECT COUNT(*) FROM hits h HAVING COUNT(x.a) > 1",
        ] {
            assert_eq!(lowered(sql), Err(PlanError::UnknownTable), "{sql}");
        }
    }

    /// NOT goes into the predicate it negates, through AND and OR by De Morgan's laws.
    #[test]
    fn not_is_pushed_into_its_predicate() {
        for (sql, pushed) in [
            ("NOT a = 1", "a <> 1"),
            ("NOT (a <> 1)", "a = 1"),
            ("NOT a < 1 AND NOT a <= 2", "a >= 1 AND a > 2"),
            ("NOT (a > 1)", "a <= 1"),
            ("NOT a >= 1", "a < 1"),
            ("NOT NOT a = 1", "a = 1"),
            ("NOT (a = 1 AND b LIKE 'x%')", "a <> 1 OR b NOT LIKE 'x%'"),
            (
                "NOT (a IN (1, 2) OR b NOT IN (3))",
                "a NOT IN (1, 2) AND b IN (3)",
            ),
            (
                "NOT a IS NULL AND NOT b IS NOT NULL",
                "a IS NOT NULL AND b IS NULL",
            ),
            (
                "NOT (a = 1 AND (b = 2 OR NOT c = 3))",
                "a <> 1 OR (b <> 2 AND c = 3)",
            ),
        ] {
            let query = |predicate| format!("SELECT COUNT(*) FROM t WHERE {predicate}");
            let (sql, pushed) = (query(sql), query(pushed));
            assert_eq!(lowered(&sql), lowered(&pushed), "{sql}");
        }
    }

    /// BETWEEN is its two bounds, and NOT BETWEEN either bound's opposite.
    #[test]
    fn between_is_its_bounds() {
        for (sql, bounds) in [
            ("a BETWEEN 1 AND 2", "a >= 1 AND a <= 2"),
            ("a NOT BETWEEN 1 AND 2", "a < 1 OR a > 2"),
            ("NOT a BETWEEN -1 AND b + 1", "a < -1 OR a > b + 1"),
            ("NOT a NOT BETWEEN 'x' AND 'y'", "a >= 'x' AND a <= 'y'"),
            (
                "a BETWEEN 1 AND 2 AND b = 3",
                "(a >= 1 AND a <= 2) AND b = 3",
            ),
        ] {
            let query = |predicate| format!("SELECT COUNT(*) FROM t WHERE {predicate}");
            let (sql, bounds) = (query(sql), query(bounds));
            assert_eq!(lowered(&sql), lowered(&bounds), "{sql}");
        }
    }

    /// SELECT DISTINCT groups by its list, by ordinal, keeping ORDER BY and LIMIT; one that is
    /// no grouping by its list is refused.
    #[test]
    fn distinct_groups_by_the_select_list() {
        assert_eq!(
            lowered("SELECT DISTINCT a, b + 1 AS c FROM t WHERE d = 1 ORDER BY c DESC LIMIT 5"),
            lowered(
                "SELECT a, b + 1 AS c FROM t WHERE d = 1 GROUP BY 1, 2 ORDER BY c DESC LIMIT 5"
            ),
        );
        for sql in [
            "SELECT DISTINCT COUNT(*) FROM t",
            "SELECT DISTINCT a, SUM(b) FROM t",
            "SELECT DISTINCT * FROM t",
            "SELECT DISTINCT a FROM t GROUP BY a",
            "SELECT DISTINCT a FROM t HAVING COUNT(*) > 1",
        ] {
            assert!(
                matches!(lowered(sql), Err(PlanError::Unsupported(_))),
                "{sql}"
            );
        }
    }

    /// `COUNT` of a constant counts every row, as `COUNT(*)` does; `COUNT(DISTINCT 1)` is 1 and
    /// stays as written, as does a count of a column or an expression.
    #[test]
    fn a_count_of_a_constant_counts_rows() {
        let star = lowered("SELECT COUNT(*) FROM t WHERE a = 1 GROUP BY b HAVING COUNT(*) > 2");
        for sql in [
            "SELECT COUNT(1) FROM t WHERE a = 1 GROUP BY b HAVING COUNT(1) > 2",
            "SELECT COUNT('x') FROM t WHERE a = 1 GROUP BY b HAVING COUNT(2.5) > 2",
        ] {
            assert_eq!(lowered(sql), star, "{sql}");
        }
        for sql in [
            "SELECT COUNT(DISTINCT 1) FROM t",
            "SELECT COUNT(a) FROM t",
            "SELECT COUNT(a + 1) FROM t",
            "SELECT SUM(1) FROM t",
        ] {
            assert_eq!(lowered(sql), Ok(parse_sql_v0(sql).unwrap()), "{sql}");
        }
    }
}
