//! A filter of DataFusion's in WCOL's SQL.

use arrow_array::types::Date32Type;
use arrow_schema::{DataType, Schema};
use datafusion_common::{Column, ScalarValue};
use datafusion_expr::expr::InList;
use datafusion_expr::{Between, BinaryExpr, Expr, Like, Operator};

/// The most bytes of SQL that a scan's filters are, and levels one is nested. Both are far within
/// what WCOL's parser takes, 64 KiB and 64, as the query they are put around has a part of it too.
pub const MAX_BYTES: usize = 4 << 10;
const MAX_DEPTH: usize = 16;

/// A column's SQL and its type, of one that a filter may be over.
pub type Columns<'a> = &'a dyn Fn(&Column) -> Option<(String, DataType)>;

/// Each of `filters`, over a table of `columns`, in WCOL's SQL: `None` of one that has a part not
/// known to keep the same rows in both, or that is too large beside those before it.
pub fn each<'a>(
    filters: impl IntoIterator<Item = &'a Expr>,
    columns: Columns<'_>,
) -> Vec<Option<String>> {
    let mut room = MAX_BYTES;
    let each = filters.into_iter().map(|filter| {
        let sql = sql(filter, columns, MAX_DEPTH)?;
        room = room.checked_sub(sql.len())?;
        Some(sql)
    });
    each.collect()
}

/// `filter` in WCOL's SQL, if it is nested no more than `depth` levels. What keeps the same rows in
/// both are comparisons of a column of integers, text or dates with a constant of its own type, and
/// what `AND`, `OR` and `NOT` make of them.
fn sql(filter: &Expr, columns: Columns<'_>, depth: usize) -> Option<String> {
    let depth = depth.checked_sub(1)?;
    let of = |filter: &Expr| sql(filter, columns, depth);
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
                let (name, ty) = column_of(column, columns)?;
                let constant = literal(constant, &ty)?;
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
        Expr::IsNull(column) => format!("({} IS NULL)", column_of(column, columns)?.0),
        Expr::IsNotNull(column) => format!("({} IS NOT NULL)", column_of(column, columns)?.0),
        Expr::Between(Between {
            expr,
            negated,
            low,
            high,
        }) => {
            let (name, ty) = column_of(expr, columns)?;
            let (low, high) = (literal(low, &ty)?, literal(high, &ty)?);
            format!("({name} {}BETWEEN {low} AND {high})", not(*negated))
        }
        Expr::InList(InList {
            expr,
            list,
            negated,
        }) => {
            let (name, ty) = column_of(expr, columns)?;
            let list: Option<Vec<String>> = list.iter().map(|one| literal(one, &ty)).collect();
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
            let (name, ty) = column_of(expr, columns)?;
            // To DataFusion a backslash escapes what follows it.
            let pattern = literal(pattern, &ty).filter(|pattern| !pattern.contains('\\'))?;
            if !is_text(&ty) {
                return None;
            }
            format!("({name} {}LIKE {pattern})", not(*negated))
        }
        _ => return None,
    })
}

/// The columns of a table of `schema`.
pub fn columns_of(schema: &Schema) -> impl Fn(&Column) -> Option<(String, DataType)> + '_ {
    |column| {
        let field = schema.field_with_name(&column.name).ok()?;
        Some((quoted(field.name()), field.data_type().clone()))
    }
}

/// `name` as SQL's name of a column.
pub fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn column_of(expr: &Expr, columns: Columns<'_>) -> Option<(String, DataType)> {
    match expr {
        Expr::Column(column) => columns(column),
        _ => None,
    }
}

/// Whether a column of type `ty` is text, as Arrow's two usual types of it are.
pub fn is_text(ty: &DataType) -> bool {
    matches!(ty, DataType::Utf8 | DataType::Utf8View)
}

/// A constant to compare a column of type `ty` with: `None` of another type, or NULL.
pub fn literal(expr: &Expr, ty: &DataType) -> Option<String> {
    let Expr::Literal(value, _) = expr else {
        return None;
    };
    match (ty, value) {
        (DataType::Int8, ScalarValue::Int8(Some(value))) => Some(value.to_string()),
        (DataType::Int16, ScalarValue::Int16(Some(value))) => Some(value.to_string()),
        (DataType::Int32, ScalarValue::Int32(Some(value))) => Some(value.to_string()),
        (DataType::Int64, ScalarValue::Int64(Some(value))) => Some(value.to_string()),
        (ty, value) if is_text(ty) => {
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
        let columns = columns_of(&schema);
        each([&filter], &columns).remove(0)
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
    fn a_filter_too_large_for_wcol_is_left_to_datafusion() {
        let many = |count: i64| col("n").in_list((0..count).map(lit).collect(), false);
        assert!(over(many(500)).is_some());
        assert_eq!(over(many(20_000)), None);
        assert_eq!(over(text().eq(lit("x".repeat(70_000)))), None);
        let schema = Schema::new(vec![Field::new("n", DataType::Int64, true)]);
        let some = each([&many(500), &many(700), &many(5)], &columns_of(&schema));
        assert_eq!(
            some.iter().map(Option::is_some).collect::<Vec<_>>(),
            [true, false, true]
        );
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
