//! The rows a query makes without a table: their columns' names, and what each value a VALUES
//! writes is.

use super::plan::{decimal_literal, expr_to_literal};
use super::{fold, CastKind, Expr, MadeRows, NumberKind, PlanError, Value};
use wcol_data::date::civil_from_days;
use wcol_predicate::Literal;

const UNWRITTEN: PlanError =
    PlanError::Unsupported("a VALUES of anything but values written in the query");

impl<'a> MadeRows<'a> {
    /// What DuckDB names their columns.
    pub fn names(&self) -> Vec<String> {
        match self {
            Self::Values(rows) => {
                let columns = rows.first().map_or(0, Vec::len);
                (0..columns).map(|at| format!("col{at}")).collect()
            }
            Self::Series(series) => vec![series.name.0.to_string()],
        }
    }

    /// The expressions they are written with.
    pub(super) fn exprs(&self) -> Vec<&Expr<'a>> {
        match self {
            Self::Values(rows) => rows.iter().flatten().collect(),
            Self::Series(series) => series.exprs().collect(),
        }
    }

    /// [`Self::exprs`], to change in place.
    pub(super) fn exprs_mut(&mut self) -> Vec<&mut Expr<'a>> {
        match self {
            Self::Values(rows) => rows.iter_mut().flatten().collect(),
            Self::Series(series) => series.exprs_mut().collect(),
        }
    }
}

/// The value `expr` writes: a number, a text, a truth, a DATE, a TIMESTAMP or a NULL, or such a
/// one cast or moved by an INTERVAL.
pub fn written(expr: &Expr<'_>) -> Result<Value, PlanError> {
    if let Some(value) = number(expr) {
        return Ok(value);
    }
    if let Some(days) = fold::date(expr) {
        let (year, month, day) = civil_from_days(days);
        return Ok(Value::Date(format!("{year:04}-{month:02}-{day:02}")));
    }
    for utc in [false, true] {
        if let Some(micros) = fold::time(expr, utc).and_then(|time| time.micros()) {
            return Ok(Value::Timestamp { micros, utc });
        }
    }
    match expr {
        Expr::Null => Ok(Value::Null(CastKind::Other)),
        Expr::Str(text) => Ok(Value::Text(text.to_string())),
        Expr::Cast { expr, to } => cast(expr, to.kind).ok_or(UNWRITTEN),
        _ => Err(UNWRITTEN),
    }
}

/// The number `expr` writes, negated or not: one with a point is a DECIMAL, with an exponent a
/// DOUBLE. `None` of one past 64 bits.
fn number(expr: &Expr<'_>) -> Option<Value> {
    match expr_to_literal(expr)? {
        Literal::Int(value) => Some(Value::Int(value)),
        Literal::Float(bits) if fold::is_double(expr) => double(f64::from_bits(bits)),
        Literal::Float(_) => {
            let (units, scale) = decimal_literal(expr)?;
            let units = units.into();
            Some(Value::Decimal { units, scale })
        }
        Literal::Text(_) | Literal::Ints(_) => None,
    }
}

fn double(value: f64) -> Option<Value> {
    Value::float(value, NumberKind::Double)
}

/// `value` cast `to` a type, where that takes no rounding and no reading of a text.
fn cast(value: &Expr<'_>, to: CastKind) -> Option<Value> {
    if matches!(value, Expr::Null) {
        return Some(Value::Null(to));
    }
    match (to, expr_to_literal(value)?) {
        (CastKind::Boolean, Literal::Int(truth @ (0 | 1))) => Some(Value::Truth(truth == 1)),
        (CastKind::Int64, Literal::Int(value)) => Some(Value::Int(value)),
        (CastKind::Int32, Literal::Int(value)) => i32::try_from(value)
            .ok()
            .map(|value| Value::Int(value.into())),
        (CastKind::Double, Literal::Int(value)) => double(value as f64),
        (CastKind::Double, Literal::Float(bits)) => double(f64::from_bits(bits)),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan::sql_parser::parse_query;

    #[test]
    fn a_value_is_what_the_query_writes() {
        let of = |sql: &str| {
            let sql = format!("SELECT {sql}");
            written(&parse_query(&sql).unwrap().select[0].expr)
        };
        let decimal = |units, scale| Value::Decimal { units, scale };
        let double = |value| Value::Float(value, NumberKind::Double);
        for (sql, value) in [
            ("-3", Value::Int(-3)),
            ("0.10", decimal(10, 2)),
            ("-1.5", decimal(-15, 1)),
            ("1e3", double(1000.0)),
            ("CAST(0.1 AS DOUBLE)", double(0.1)),
            ("CAST(7 AS INTEGER)", Value::Int(7)),
            ("1 + 1", Value::Int(2)),
            ("FALSE", Value::Truth(false)),
            ("'it''s'", Value::Text("it's".into())),
            ("DATE '2024-02-29'", Value::Date("2024-02-29".into())),
            ("CAST(NULL AS DATE)", Value::Null(CastKind::Date)),
            ("NULL", Value::Null(CastKind::Other)),
        ] {
            assert_eq!(of(sql), Ok(value), "{sql}");
        }
        for sql in [
            "a",
            "2147483647 + 1",
            "(SELECT 1)",
            "CAST('7' AS INTEGER)",
            "CAST(1.5 AS INTEGER)",
            "CAST(5000000000 AS INTEGER)",
            "DATE '2024-02-30'",
        ] {
            assert_eq!(of(sql), Err(UNWRITTEN), "{sql}");
        }
    }
}
