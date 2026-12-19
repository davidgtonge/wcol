//! The parsed query in the forms the planner runs, before it plans: one pass over its
//! syntax, which knows nothing of the table's columns.

use super::{Expr, Ident, OrderItem, PlanError, Query, SelectItem};

/// `query` rewritten: each column named with its table is the column alone.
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
    Ok(Query {
        select: select.collect::<Result<_, PlanError>>()?,
        from: query.from,
        alias: query.alias,
        where_: query.where_.as_ref().map(expr).transpose()?,
        group_by: exprs(&query.group_by)?,
        having: query.having.as_ref().map(expr).transpose()?,
        order_by: order_by.collect::<Result<_, PlanError>>()?,
        offset: query.offset,
        limit: query.limit,
    })
}

/// `expr` rewritten, in a query whose table is named `table`.
fn lower_expr<'a>(expr: &Expr<'a>, table: Ident<'a>) -> Result<Expr<'a>, PlanError> {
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
            func,
            distinct,
            arg,
        } => Expr::Agg {
            func: *func,
            distinct: *distinct,
            arg: boxed(arg)?,
        },
        Expr::Binary { op, left, right } => Expr::Binary {
            op: *op,
            left: boxed(left)?,
            right: boxed(right)?,
        },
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
        Expr::And(left, right) => Expr::And(boxed(left)?, boxed(right)?),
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
}
