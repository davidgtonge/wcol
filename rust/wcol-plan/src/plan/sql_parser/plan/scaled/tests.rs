use super::super::{plan_lowered, plan_query, Column, Numbers, OutputItem, Predicate};
use super::*;
use crate::plan::logical::WcolLogicalPlan;
use crate::plan::sql_parser::{self, inline, parse_query, Answer, NumberKind};
use wcol_exec::program::types;
use wcol_predicate::{CmpOp, Literal};

/// A DECIMAL(15, 2), a DECIMAL(9, 1) of 32 bits, an integer and a DOUBLE; a row id follows.
fn columns() -> Vec<Column<'static>> {
    let column = |name, print, narrow, float: bool| Column {
        name,
        kind: ColumnKind::Number,
        numbers: Some(match (float, narrow) {
            (true, _) => Numbers::Float(NumberKind::Double),
            (false, true) => Numbers::Int32,
            (false, false) => Numbers::Int64,
        }),
        print,
        side: None,
        read: true,
    };
    vec![
        column("m", Print::Decimal { scale: 2 }, false, false),
        column("s", Print::Decimal { scale: 1 }, true, false),
        column("n", Print::Plain, false, false),
        column("x", Print::Plain, false, true),
    ]
}

fn plan(sql: &str) -> Result<(WcolLogicalPlan, Vec<OutputItem>), PlanError> {
    plan_query(&parse_query(sql).unwrap(), &columns())
}

/// What `value` prints as, and the columns computing it.
fn value(value: &str) -> (Print, Vec<ColumnExpr>) {
    let (plan, output) = plan(&format!("SELECT {value} AS v FROM t")).expect(value);
    let exprs = plan.computed.into_iter().map(|column| column.expr);
    (output[0].print, exprs.collect())
}

fn int(value: i64) -> ColumnExpr {
    ColumnExpr::Constant(Value::Int(value))
}

fn arith(op: ArithOp, left: u32, right: u32, of: Type) -> ColumnExpr {
    ColumnExpr::Arith {
        op,
        left,
        right,
        of,
    }
}

/// Sums are in the smaller unit, a product's scales add, and a literal is its digits.
#[test]
fn decimals_are_computed_by_their_digits() {
    use ArithOp::{Add, Mul, Sub};
    let decimal = |scale| Print::Decimal { scale };
    let of = Type::Int;
    assert_eq!(value("m + m"), (decimal(2), vec![arith(Add, 0, 0, of)]));
    assert_eq!(value("m * n"), (decimal(2), vec![arith(Mul, 0, 2, of)]));
    assert_eq!(
        value("1 - m"),
        (decimal(2), vec![int(1), int(100), arith(Sub, 6, 0, of)])
    );
    assert_eq!(
        value("m * 0.05"),
        (decimal(4), vec![int(5), arith(Mul, 0, 5, of)])
    );
    assert_eq!(value("m * (1 - m) * (1 + m)").0, decimal(6));
    assert_eq!(value("m % 0.125").0, decimal(3));
}

/// Two INT32s are computed in 64 bits, as their digits need not fit 32.
#[test]
fn a_decimal_of_32_bits_is_widened() {
    let cast = ColumnExpr::Cast {
        column: 1,
        to: CastTo::Int64,
    };
    let product = arith(ArithOp::Mul, 5, 1, Type::Int);
    let decimal = Print::Decimal { scale: 2 };
    assert_eq!(value("s * s"), (decimal, vec![cast, product]));
}

/// Divided, cast, or beside a DOUBLE, a DECIMAL is the double nearest it.
#[test]
fn a_decimal_beside_a_double_is_one() {
    let float = |op| arith(op, 0, 5, Type::Float);
    let nearest = float(ArithOp::Div);
    assert_eq!(
        value("CAST(m AS DOUBLE)"),
        (Print::Plain, vec![int(100), nearest])
    );
    for of in [
        "m / 2",
        "m / m",
        "m * x",
        "x - m",
        "m * 1e0",
        "CASE WHEN n > 1 THEN m ELSE x END",
    ] {
        let (print, exprs) = value(of);
        assert_eq!(print, Print::Plain, "{of}");
        assert_eq!(exprs.last().map(ColumnExpr::ty), Some(Type::Float), "{of}");
    }
}

/// A literal's digits are its own number again where a double is asked of them.
#[test]
fn a_literal_beside_a_decimal_made_a_double_keeps_its_point() {
    for (of, literal) in [
        ("m / 2.5", 2.5f64),
        ("23.4 / m", 23.4),
        ("m / 12", 12.0),
        ("COALESCE(m, x, 0.25)", 0.25),
    ] {
        let literal = ColumnExpr::Constant(Value::Float(literal.to_bits()));
        assert!(value(of).1.contains(&literal), "{of}");
    }
}

/// The values of a `CASE`, GREATEST and ABS are DECIMALs of one unit, a literal's too.
#[test]
fn values_beside_a_decimal_are_of_its_unit() {
    let decimal = |scale| Print::Decimal { scale };
    for (of, scale) in [
        ("CASE WHEN n > 1 THEN m ELSE 0 END", 2),
        ("CASE WHEN n > 1 THEN 0.125 ELSE m END", 3),
        ("CASE WHEN n > 1 THEN n ELSE s END", 1),
        ("COALESCE(m * m, 0.0)", 4),
        ("GREATEST(m, s)", 2),
        ("ABS(m)", 2),
        ("ROUND(m, 2)", 2),
    ] {
        assert_eq!(value(of).0, decimal(scale), "{of}");
    }
}

/// A comparison with a number, arithmetic of literals too, is one of integers a row group's
/// statistics may answer; one of two DECIMALs is in the smaller unit.
#[test]
fn a_decimal_is_compared_by_its_digits() {
    let filter = |filter: &str| {
        let (plan, _) = plan(&format!("SELECT COUNT(*) FROM t WHERE {filter}")).expect(filter);
        (plan.filter, plan.computed)
    };
    let compare = |op, value| Predicate::Compare {
        column: 0,
        op,
        value: Literal::Int(value),
    };
    assert_eq!(filter("m <= 0.06 + 0.01").0, [compare(CmpOp::LtEq, 7)]);
    assert_eq!(filter("0.06 - 0.01 <= m").0, [compare(CmpOp::GtEq, 5)]);
    let (_, computed) = filter("m > s");
    let exprs: Vec<_> = computed.into_iter().map(|column| column.expr).collect();
    assert_eq!(exprs[0], int(10));
    assert!(
        matches!(exprs.last(), Some(ColumnExpr::Compare { left: 0, .. })),
        "{exprs:?}"
    );
}

/// Of groups too: a sum compared in HAVING, a ratio of sums, and an average, a double.
#[test]
fn a_groups_decimals_are_computed_by_their_digits() {
    let (planned, output) = plan(
        "SELECT n, SUM(m) * 0.5 AS a, 100.00 * SUM(m) / SUM(s) AS b, AVG(m) AS c, ROUND(SUM(m), 2) \
         AS d FROM t GROUP BY n HAVING SUM(m) > 300",
    )
    .unwrap();
    let prints: Vec<_> = output.iter().map(|item| item.print).collect();
    let decimal = |scale| Print::Decimal { scale };
    assert_eq!(
        prints,
        [
            Print::Plain,
            decimal(3),
            Print::Plain,
            Print::Plain,
            decimal(2)
        ]
    );
    let agg = planned.aggregate().unwrap();
    let Some(GroupValue::Apply(kept)) = agg.having.truth().map(|at| agg.computed[at as usize])
    else {
        panic!("{agg:?}");
    };
    assert_eq!(kept.right, Operand::Int(30_000));
}

/// How `sql`, whose one subquery gave `answer`, prints its first column, and as what number.
fn answered(
    sql: &str,
    answer: sql_parser::Value,
) -> Result<(Print, Option<NumberKind>), PlanError> {
    let answers = [Answer::Values(vec![answer])];
    let written = parse_query(sql).unwrap();
    let (query, items) = inline(&written, &answers).unwrap();
    plan_lowered(query, &items, &columns()).map(|(_, output)| (output[0].print, output[0].number))
}

/// A subquery's number goes on as it is held: a DECIMAL by its digits, alone too, and one that
/// a double holds as that double, still known as a DECIMAL.
#[test]
fn a_subquerys_number_keeps_how_it_is_held() {
    let scaled = |units| sql_parser::Value::Decimal { units, scale: 2 };
    let near = || sql_parser::Value::Float(23.400000000000002, NumberKind::Near);
    let decimal = |scale| Ok((Print::Decimal { scale }, Some(NumberKind::Scaled)));
    let max = "(SELECT MAX(m) FROM t)";
    for (sql, expected) in [
        (format!("SELECT {max} FROM t"), decimal(2)),
        (format!("SELECT -{max} FROM t"), decimal(2)),
        (format!("SELECT n * {max} FROM t"), decimal(2)),
        (format!("SELECT s * {max} FROM t"), decimal(3)),
        (format!("SELECT {max}, COUNT(*) FROM t"), decimal(2)),
        (
            format!("SELECT SUM(n) * {max} FROM t GROUP BY n"),
            decimal(2),
        ),
        (
            format!("SELECT x * {max} FROM t"),
            Ok((Print::Plain, Some(NumberKind::Double))),
        ),
    ] {
        assert_eq!(answered(&sql, scaled(-361)), expected, "{sql}");
    }
    for sql in [
        format!("SELECT {max} FROM t"),
        format!("SELECT m * {max} FROM t"),
        format!("SELECT SUM(m) * {max} FROM t"),
    ] {
        assert_eq!(
            answered(&sql, near()),
            Ok((Print::Plain, Some(NumberKind::Near))),
            "{sql}"
        );
    }
    for sql in [
        format!("SELECT FLOOR({max}) FROM t"),
        format!("SELECT ROUND(n * {max}, 1) FROM t"),
    ] {
        let refused = answered(&sql, near());
        assert!(
            matches!(refused, Err(PlanError::Unsupported(_))),
            "{sql}: {refused:?}"
        );
    }
}

/// A SUM past 64 bits divides as the double nearest it, but is no row's DECIMAL.
#[test]
fn a_subquerys_decimal_past_64_bits_is_a_double_or_refused() {
    let past = || sql_parser::Value::Decimal {
        units: i128::from(i64::MAX) + 1,
        scale: 2,
    };
    let (print, _) = answered("SELECT m / (SELECT SUM(m) FROM t) FROM t", past()).unwrap();
    assert_eq!(print, Print::Plain);
    assert_eq!(
        answered("SELECT (SELECT SUM(m) FROM t) FROM t", past()),
        Err(PAST)
    );
}

/// An integer SUM past 64 bits is a number, not the text its digits come as: in arithmetic of a row
/// the double nearest it, of a group exact, and those digits as a result column alone.
#[test]
fn a_subquerys_integer_sum_past_64_bits_is_a_number() {
    let past = i128::from(i64::MAX) + 5;
    let sum = "(SELECT SUM(n) FROM t)";
    let planned = |sql: &str| {
        let answers = [Answer::Values(vec![sql_parser::Value::Sum(past)])];
        let written = parse_query(sql).unwrap();
        let (query, items) = inline(&written, &answers).unwrap();
        plan_lowered(query, &items, &columns()).map(|(plan, _)| plan)
    };
    let computed = |value: &str| -> Vec<ColumnExpr> {
        let plan = planned(&format!("SELECT {value} FROM t")).unwrap();
        (plan.computed.into_iter().map(|column| column.expr)).collect()
    };
    let digits = ColumnExpr::Constant(Value::Text(past.to_string()));
    assert_eq!(computed(sum), [digits]);
    for value in [
        format!("n + {sum}"),
        format!("GREATEST(n, {sum})"),
        format!("COALESCE({sum}, 0)"),
    ] {
        let double = ColumnExpr::Constant(Value::Float((past as f64).to_bits()));
        assert!(computed(&value).contains(&double), "{value}");
    }
    assert!(planned(&format!("SELECT n FROM t WHERE n < {sum}")).is_ok());

    let plan = planned(&format!("SELECT SUM(n) - {sum} FROM t")).unwrap();
    assert_eq!(of_zeros(plan.aggregate().unwrap()), -past);
}

/// The last value `agg` computes of a group whose keys and aggregates are 0, an integer.
fn of_zeros(agg: &Aggregate) -> i128 {
    let mut values: Vec<i128> = Vec::new();
    for value in &agg.computed {
        let int = |value| Some(types::Num::Int(value));
        let read = |operand| match operand {
            Operand::Computed(at) => int(values[at as usize]),
            _ => int(0),
        };
        values.push(match value {
            GroupValue::Constant(value) => (*value).into(),
            GroupValue::Apply(apply) => match apply.eval(read) {
                Ok(Some(types::Num::Int(value))) => value,
                other => panic!("{other:?}"),
            },
            other => panic!("{other:?}"),
        });
    }
    values.pop().unwrap()
}

/// A group's DECIMAL is computed exactly with another past 64 bits, a subquery's or one written, in
/// the smaller of their units; with more than 18 digits after its point it is refused.
#[test]
fn a_groups_decimal_is_exact_beside_one_past_64_bits() {
    let past = i128::from(i64::MAX) + 5;
    let computed = |sql: &str, scale| {
        let answers = [Answer::Values(vec![sql_parser::Value::Decimal {
            units: past,
            scale,
        }])];
        let (query, items) = inline(&parse_query(sql).unwrap(), &answers).unwrap();
        let (plan, _) = plan_lowered(query, &items, &columns())?;
        Ok::<_, PlanError>(of_zeros(plan.aggregate().unwrap()))
    };
    let subquery = "SELECT SUM(m) - (SELECT SUM(m) FROM t) FROM t";
    assert_eq!(computed(subquery, 2), Ok(-past));
    assert_eq!(computed(subquery, 0), Ok(-past * 100));
    assert_eq!(computed(subquery, 4), Ok(-past));
    let written = "SELECT SUM(m) - 92233720368547758.12 FROM t";
    assert_eq!(computed(written, 2), Ok(-past));
    let fits = "SELECT SUM(m) - 92233720368547758 FROM t";
    assert_eq!(computed(fits, 2), Ok(-9_223_372_036_854_775_800));
    let product = "SELECT SUM(m) * (SELECT SUM(m) FROM t) FROM t";
    assert_eq!(computed(product, 17), Err(PAST));
}

/// `-x` gives a DOUBLE's zero the other sign, which `0 - x` does not; no other number's has one.
#[test]
fn a_double_is_negated_by_its_sign() {
    use ArithOp::{Mul, Sub};
    assert_eq!(value("-x").1, [int(-1), arith(Mul, 3, 5, Type::Float)]);
    assert_eq!(value("0 - x").1, [int(0), arith(Sub, 5, 3, Type::Float)]);
    assert_eq!(value("-n").1, value("0 - n").1);
    assert_eq!(value("-m"), value("0 - m"));
    let zero = |value: f64| ColumnExpr::Constant(Value::Float(value.to_bits()));
    assert_eq!(value("-0e0").1, [zero(-0.0)]);
    assert_eq!(value("0 - 0e0").1, [zero(0.0)]);
    assert_eq!(value("-0.0").1, [zero(0.0)]);
}

/// The remainder by 0 of a DECIMAL that a double holds is NULL, as NULLIF makes the divisor.
#[test]
fn a_remainder_by_zero_of_a_decimal_in_a_double_is_null() {
    let null_if = |exprs: &[ColumnExpr]| {
        let case = |expr: &ColumnExpr| matches!(expr, ColumnExpr::Case { .. });
        exprs.iter().any(case)
    };
    assert!(null_if(&value("2.5 % n").1));
    assert!(!null_if(&value("x % n").1));
}

/// What no kernel computes by its digits is refused, not answered in a double.
#[test]
fn a_decimal_is_never_rounded_in_a_double() {
    for sql in [
        "SELECT ROUND(m, 1) FROM t",
        "SELECT FLOOR(m) FROM t",
        "SELECT CAST(m AS INTEGER) FROM t",
        "SELECT ROUND(SUM(m), 1) FROM t",
        "SELECT m * 0.0000000001 * 0.0000000001 FROM t",
    ] {
        assert!(matches!(plan(sql), Err(PlanError::Unsupported(_))), "{sql}");
    }
}

#[test]
fn nested_arithmetic_plans_on_half_the_wasm_stack() {
    let nested = format!("{}m{}", "(1 + ".repeat(30), ")".repeat(30));
    for value in [
        nested.clone(),
        format!("SUM({nested})"),
        nested.replace('m', "SUM(m)"),
    ] {
        let sql = format!("SELECT {value} AS v FROM t");
        let small = std::thread::Builder::new().stack_size(512 << 10);
        let planned = small.spawn(move || plan(&sql).map(|_| ()));
        assert_eq!(planned.unwrap().join().unwrap(), Ok(()));
    }
}

/// An operand over groups that names no column is the planner's own mistake, not the query's.
#[test]
fn an_operand_without_a_column_is_the_planners_bug() {
    use wcol_data::error::{ErrorClass, WcolError};
    let table = columns();
    let no_key = Groups::new().held(Operand::Key(0), &Columns::new(&table));
    let error = WcolError::from(no_key.unwrap_err());
    assert_eq!(error.class(), ErrorClass::Bug);
    assert_eq!(
        error.as_str(),
        "the planner: a group's operand has no column"
    );
}

/// One DATE less another is their days, in 64 bits, and of nothing else is a DATE a number.
#[test]
fn the_days_between_two_dates_are_computed_in_64_bits() {
    let days = |first| {
        let wide = ColumnExpr::Cast {
            column: 5,
            to: CastTo::Int64,
        };
        let less = arith(ArithOp::Sub, 7, 6, Type::Int);
        (Print::Plain, vec![int(first), int(0), wide, less])
    };
    assert_eq!(value("DATE '1970-01-03' - DATE '1970-01-01'"), days(2));
    for refused in [
        "DATE '1970-01-03' - '1970-01-01'",
        "DATE '1970-01-03' - NULL",
        "DATE '1970-01-03' - CAST(NULL AS INTEGER)",
        "DATE '1970-01-03' - n",
        "DATE '1970-01-03' + DATE '1970-01-01'",
        "TIMESTAMP '1970-01-03' - TIMESTAMP '1970-01-01'",
        "TIMESTAMP '1970-01-03' - DATE '1970-01-01'",
        "DATE '1970-01-03' - TIMESTAMP '1970-01-01'",
    ] {
        let planned = plan(&format!("SELECT {refused} AS v FROM t"));
        assert!(
            matches!(planned, Err(PlanError::Unsupported(_))),
            "{refused}"
        );
    }
}
