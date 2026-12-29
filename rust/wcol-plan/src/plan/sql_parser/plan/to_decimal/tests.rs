use super::super::{plan_query, Column, Numbers};
use super::*;
use crate::plan::sql_parser::parse_query;
use wcol_data::catalog::ColumnKind;

/// What `value` prints as and the columns computing it, of a DECIMAL(15, 2), an integer, a DOUBLE
/// and a FLOAT.
fn value(value: &str) -> Result<(Print, Vec<ColumnExpr>), PlanError> {
    let column = |name, numbers, print| Column {
        name,
        kind: ColumnKind::Number,
        numbers: Some(numbers),
        print,
        side: None,
        read: true,
    };
    let columns = [
        column("m", Numbers::Int64, Print::Decimal { scale: 2 }),
        column("n", Numbers::Int64, Print::Plain),
        column("x", Numbers::Float(NumberKind::Double), Print::Plain),
        column("f", Numbers::Float(NumberKind::Single), Print::Plain),
    ];
    let sql = format!("SELECT {value} AS v FROM t");
    let query = parse_query(&sql).unwrap();
    let (plan, output) = plan_query(&query, &columns)?;
    let exprs = plan.computed.into_iter().map(|column| column.expr);
    Ok((output[0].print, exprs.collect()))
}

fn int(value: i64) -> ColumnExpr {
    ColumnExpr::Constant(Value::Int(value))
}

fn cast(column: u32, to: CastTo) -> ColumnExpr {
    ColumnExpr::Cast { column, to }
}

/// A number written in the query is rounded by its digits, where a double of 1.005 lies below it.
#[test]
fn a_written_number_is_cast_by_its_digits() {
    let written = |sql: &str, digits, scale| {
        assert_eq!(
            value(sql),
            Ok((Print::Decimal { scale }, vec![int(digits)])),
            "{sql}"
        );
    };
    written("CAST(1.005 AS DECIMAL(10, 2))", 101, 2);
    written("CAST(-1.005 AS DECIMAL(10, 2))", -101, 2);
    written("CAST(1.0049999 AS DECIMAL(10, 2))", 100, 2);
    written("5::DECIMAL", 5000, 3);
    written("CAST(2.5 AS NUMERIC(2))", 3, 0);
    written("TRY_CAST(99.994 AS DECIMAL(4, 2))", 9999, 2);
    written(
        "CAST(1.5 AS DECIMAL(38, 18))",
        1_500_000_000_000_000_000,
        18,
    );
    let null = (
        Print::Decimal { scale: 2 },
        vec![ColumnExpr::null(Type::Int)],
    );
    assert_eq!(value("TRY_CAST(-99.995 AS DECIMAL(4, 2))"), Ok(null));
    let past = value("CAST(99.995 AS DECIMAL(4, 2))");
    assert!(matches!(past, Err(PlanError::Invalid(_))));
    // It fits the type and not 64 bits, which is no NULL.
    for cast in ["CAST", "TRY_CAST"] {
        let long = value(&format!("{cast}(10.5 AS DECIMAL(38, 18))"));
        assert_eq!(long, Err(PAST));
    }
    assert_eq!(value("CAST(n AS DECIMAL(38, 19))"), Err(PAST));
}

/// A quotient of written numbers is a DOUBLE, and the scan computes a remainder: the planner has
/// neither by its digits.
#[test]
fn arithmetic_of_written_numbers_that_keeps_no_digits_is_computed() {
    for of in ["1 / 3", "7 % 4", "2 / 3 + 1"] {
        let (print, exprs) = value(&format!("CAST({of} AS DECIMAL(5, 2))")).unwrap();
        assert_eq!(print, Print::Decimal { scale: 2 }, "{of}");
        assert!(exprs.len() > 1, "{of}: {exprs:?}");
    }
}

/// An integer's digits are checked before it is multiplied, which then passes 64 bits only as a
/// value of more than 18 digits.
#[test]
fn a_whole_number_is_checked_and_then_multiplied() {
    let expected = |check| {
        let times = ColumnExpr::Arith {
            op: ArithOp::Mul,
            left: 5,
            right: 6,
            of: Type::Int,
        };
        let print = Print::Decimal { scale: 2 };
        Ok((print, vec![cast(1, check), int(100), times]))
    };
    assert_eq!(
        value("CAST(n AS DECIMAL(10, 2))"),
        expected(CastTo::Digits(8))
    );
    assert_eq!(
        value("TRY_CAST(n AS DECIMAL(10, 2))"),
        expected(CastTo::TryDigits(8))
    );
    let fewer = vec![cast(0, CastTo::Shortened(1)), cast(5, CastTo::Digits(9))];
    let fewer = (Print::Decimal { scale: 1 }, fewer);
    assert_eq!(value("CAST(m AS DECIMAL(9, 1))"), Ok(fewer));
}

/// `n * 0.35` in a double may lie to the other side of a tie, so its digits are computed.
#[test]
fn a_decimal_no_double_holds_is_cast_by_its_digits() {
    let (print, exprs) = value("CAST(n * 0.35 AS DECIMAL(10, 1))").unwrap();
    assert_eq!(print, Print::Decimal { scale: 1 });
    assert!(exprs.iter().all(|expr| expr.ty() == Type::Int));
    assert!(exprs.contains(&int(35)));
    // One divided, or beside a DOUBLE, is a double in DuckDB too.
    assert!(value("CAST(n / 0.35 AS DECIMAL(10, 1))").is_ok());
    assert!(value("CAST(x * 0.35 AS DECIMAL(10, 1))").is_ok());
    for refused in [
        "ABS(n * 0.35)",
        "f * 2",
        "CASE WHEN n > 0 THEN n * 0.35 END",
    ] {
        let cast = value(&format!("CAST({refused} AS DECIMAL(10, 1))"));
        assert!(matches!(cast, Err(PlanError::Unsupported(_))), "{refused}");
    }
}

/// A `TRY_CAST` of a DOUBLE to more than 18 digits is NULL past the type, and fails past 64 bits.
#[test]
fn a_long_decimal_fails_where_64_bits_end() {
    let (_, exprs) = value("TRY_CAST(x AS DECIMAL(38, 2))").unwrap();
    assert_eq!(exprs.last(), Some(&cast(8, CastTo::Int64)));
    assert!(matches!(exprs[exprs.len() - 2], ColumnExpr::Case { .. }));
    let (_, exprs) = value("TRY_CAST(x AS DECIMAL(18, 2))").unwrap();
    assert_eq!(exprs.last(), Some(&cast(7, CastTo::TryDigits(18))));
}
