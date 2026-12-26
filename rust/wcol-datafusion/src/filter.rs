//! A filter of DataFusion's in WCOL's SQL.

use arrow_array::types::Date32Type;
use arrow_schema::{DataType, Schema};
use datafusion_common::ScalarValue;
use datafusion_expr::expr::InList;
use datafusion_expr::{Between, BinaryExpr, Expr, Like, Operator};

/// `filter`, over a table of `schema`, in WCOL's SQL: `None` if a part of it is not among those
/// known to keep the same rows in both. Those are comparisons of a column of integers, text or
/// dates with a constant of its own type, and what `AND`, `OR` and `NOT` make of them.
pub fn sql(filter: &Expr, schema: &Schema) -> Option<String> {
    let of = |filter: &Expr| sql(filter, schema);
    let not = |negated: bool| if negated { "NOT " } else { "" };
    Some(match filter {
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => match op {
            Operator::And => format!("({} AND {})", of(left)?, of(right)?),
            Operator::Or => format!("({} OR {})", of(left)?, of(right)?),
            _ => {
                let (column, op, constant) = match &**left {
                    Expr::Column(_) => (left, *op, right),
                    _ => (right, op.swap()?, left),
                };
                let (name, ty) = column_of(column, schema)?;
                let constant = literal(constant, ty)?;
                let op = match op {
                    Operator::Eq => "=",
                    Operator::NotEq => "<>",
                    Operator::Lt => "<",
                    Operator::LtEq => "<=",
                    Operator::Gt => ">",
                    Operator::GtEq => ">=",
                    _ => return None,
                };
                format!("({name} {op} {constant})")
            }
        },
        Expr::Not(filter) => format!("(NOT {})", of(filter)?),
        Expr::IsNull(column) => format!("({} IS NULL)", column_of(column, schema)?.0),
        Expr::IsNotNull(column) => format!("({} IS NOT NULL)", column_of(column, schema)?.0),
        Expr::Between(Between {
            expr,
            negated,
            low,
            high,
        }) => {
            let (name, ty) = column_of(expr, schema)?;
            let (low, high) = (literal(low, ty)?, literal(high, ty)?);
            format!("({name} {}BETWEEN {low} AND {high})", not(*negated))
        }
        Expr::InList(InList {
            expr,
            list,
            negated,
        }) => {
            let (name, ty) = column_of(expr, schema)?;
            let list: Option<Vec<String>> = list.iter().map(|one| literal(one, ty)).collect();
            let list = list.filter(|list| !list.is_empty())?.join(", ");
            format!("({name} {}IN ({list}))", not(*negated))
        }
        Expr::Like(Like {
            negated,
            expr,
            pattern,
            escape_char: None,
            case_insensitive: false,
        }) => {
            let (name, ty) = column_of(expr, schema)?;
            // To DataFusion a backslash escapes what follows it.
            let pattern = literal(pattern, ty).filter(|pattern| !pattern.contains('\\'))?;
            if *ty != DataType::Utf8 {
                return None;
            }
            format!("({name} {}LIKE {pattern})", not(*negated))
        }
        _ => return None,
    })
}

/// `name` as SQL's name of a column.
pub fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn column_of<'a>(expr: &Expr, schema: &'a Schema) -> Option<(String, &'a DataType)> {
    let Expr::Column(column) = expr else {
        return None;
    };
    let field = schema.field_with_name(&column.name).ok()?;
    Some((quoted(field.name()), field.data_type()))
}

/// A constant to compare a column of type `ty` with: `None` of another type, or NULL.
fn literal(expr: &Expr, ty: &DataType) -> Option<String> {
    let Expr::Literal(value, _) = expr else {
        return None;
    };
    match (ty, value) {
        (DataType::Int32, ScalarValue::Int32(Some(value))) => Some(value.to_string()),
        (DataType::Int64, ScalarValue::Int64(Some(value))) => Some(value.to_string()),
        (DataType::Utf8, value) => {
            let text = value.try_as_str().flatten()?;
            Some(format!("'{}'", text.replace('\'', "''")))
        }
        (DataType::Date32, ScalarValue::Date32(Some(days))) => {
            let day = Date32Type::to_naive_date_opt(*days)?.to_string();
            // Four digits of a year, and no sign before them.
            (day.len() == 10).then(|| format!("DATE '{day}'"))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_schema::Field;
    use datafusion_expr::{col, lit};

    fn over(filter: Expr) -> Option<String> {
        let schema = Schema::new(vec![
            Field::new("n", DataType::Int64, true),
            Field::new("a \"b\"", DataType::Utf8, true),
            Field::new("day", DataType::Date32, true),
            Field::new("x", DataType::Float64, true),
        ]);
        sql(&filter, &schema)
    }

    fn text() -> Expr {
        Expr::Column(datafusion_common::Column::from_name("a \"b\""))
    }

    #[test]
    fn a_filter_is_the_same_in_wcols_sql() {
        let day = |days| Expr::Literal(ScalarValue::Date32(Some(days)), None);
        for (filter, expected) in [
            (col("n").gt(lit(5_i64)), r#"("n" > 5)"#),
            (lit(5_i64).gt(col("n")), r#"("n" < 5)"#),
            (text().eq(lit("it's")), r#"("a ""b""" = 'it''s')"#),
            (text().not_like(lit("a%")), r#"("a ""b""" NOT LIKE 'a%')"#),
            (
                col("day").lt_eq(day(15_900)),
                r#"("day" <= DATE '2013-07-14')"#,
            ),
            (
                col("n")
                    .is_null()
                    .or(!col("n").in_list(vec![lit(1_i64), lit(2_i64)], true)),
                r#"(("n" IS NULL) OR ("n" IN (1, 2)))"#,
            ),
            (
                col("n")
                    .between(lit(-1_i64), lit(1_i64))
                    .and(col("x").is_not_null()),
                r#"(("n" BETWEEN -1 AND 1) AND ("x" IS NOT NULL))"#,
            ),
        ] {
            assert_eq!(over(filter).as_deref(), Some(expected));
        }
    }

    #[test]
    fn a_filter_that_may_mean_something_else_is_left_to_datafusion() {
        for filter in [
            col("x").gt(lit(1.5)),
            col("n").gt(lit(5_i32)),
            col("n").eq(Expr::Literal(ScalarValue::Int64(None), None)),
            (col("n") + lit(1_i64)).gt(lit(5_i64)),
            col("n").eq(col("n")),
            text().like(lit(r"a\%")),
            text().ilike(lit("a%")),
            col("day").eq(Expr::Literal(ScalarValue::Date32(Some(i32::MAX)), None)),
            // Of an OR both sides are needed.
            col("n").gt(lit(5_i64)).or(col("x").gt(lit(1.5))),
        ] {
            assert_eq!(over(filter.clone()), None, "{filter}");
        }
    }
}
