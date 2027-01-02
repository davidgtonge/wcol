use super::super::{plan_query, Column, NumberKind, Numbers, PlanError};
use crate::plan::logical::WcolLogicalPlan;
use crate::plan::sql_parser::parse_query;
use wcol_data::catalog::{ColumnKind, TimeUnit};
use wcol_exec::program::compute::{ArithOp, ColumnExpr, DateField, Ticks, Type};
use wcol_exec::program::result_columns::Print;

/// The plan of `SELECT expr` over an integer `n`, a float `f`, two texts, a DATE and a TIMESTAMP.
fn plan(expr: &str) -> Result<WcolLogicalPlan, PlanError> {
    let column = |name, kind, float: bool, print| Column {
        name,
        kind,
        numbers: match (kind, float) {
            (_, true) => Some(Numbers::Float(NumberKind::Double)),
            (ColumnKind::Number, false) => Some(Numbers::Int64),
            _ => None,
        },
        print,
        side: None,
        read: true,
    };
    let (number, text) = (ColumnKind::Number, ColumnKind::Text);
    let time = Print::Timestamp {
        unit: TimeUnit::Micros,
        utc: false,
    };
    let columns = [
        column("n", number, false, Print::Plain),
        column("f", number, true, Print::Plain),
        column("a", text, false, Print::Plain),
        column("b", text, false, Print::Plain),
        column("d", number, false, Print::Date),
        column("ts", number, false, time),
    ];
    let sql = format!("SELECT {expr} FROM t");
    plan_query(&parse_query(&sql).unwrap(), &columns).map(|(plan, _)| plan)
}

/// A function that is another expression by name plans as that expression, NULLs and all.
#[test]
fn a_function_plans_as_the_expression_it_is() {
    for (function, expression) in [
        ("YEAR(ts)", "EXTRACT(YEAR FROM ts)"),
        ("WeekOfYear(d)", "EXTRACT(WEEK FROM d)"),
        ("DATE_PART('dow', d)", "EXTRACT(DAYOFWEEK FROM d)"),
        ("DATETRUNC('quarter', d)", "DATE_TRUNC('quarter', d)"),
        ("IFNULL(n, 0)", "COALESCE(n, 0)"),
        ("TRY_CAST(n AS DOUBLE)", "CAST(n AS DOUBLE)"),
        ("TRY_CAST(n AS VARCHAR)", "CAST(n AS VARCHAR)"),
        ("POW(n, f)", "POWER(n, f)"),
        ("LOG(n)", "LOG10(n)"),
        ("LOG(2, n)", "LOG10(n) / LOG10(2)"),
        ("ABS(n)", "CASE WHEN n <= 0 THEN 0 - n ELSE n END"),
        ("CEIL(n)", "n"),
        ("GREATEST(n, NULL, n)", "GREATEST(n)"),
        ("IF(n > 1, a, b)", "CASE WHEN n > 1 THEN a ELSE b END"),
        ("LEFT(a, 3)", "SUBSTRING(a, 1, 3)"),
        ("SUBSTRING(a FROM 2 FOR 3)", "SUBSTRING(a, 2, 3)"),
        ("SUBSTR(a, -3)", "RIGHT(a, 3)"),
        ("SUBSTR(a, 0)", "SUBSTR(a, 1)"),
        ("SUBSTR(a, 0, 3)", "SUBSTR(a, 1, 2)"),
        ("SUBSTR(a, 4, -2)", "SUBSTR(a, 2, 2)"),
        ("SUBSTR(a, 2, -5)", "SUBSTR(a, 1, 1)"),
        ("SUBSTR(a, 0, -1)", "SUBSTR(a, 1, 0)"),
        ("POSITION('x' IN a)", "STRPOS(a, 'x')"),
        ("CONCAT('x', 'y')", "'xy'"),
        (
            "CONCAT(a, 'x')",
            "CASE WHEN a IS NOT NULL THEN a ELSE '' END || 'x'",
        ),
        ("TRIM(BOTH 'x' FROM a)", "TRIM(a, 'x')"),
        ("TRIM(LEADING 'x' FROM a)", "LTRIM(a, 'x')"),
        ("TRIM(TRAILING FROM a)", "RTRIM(a)"),
        ("TRIM(FROM a)", "TRIM(a)"),
        ("DATESUB('Month', d, ts)", "DATE_SUB('month', d, ts)"),
        (
            "DATE_DIFF('Second', d, ts)",
            "DATE_SUB('second', d, DATE_TRUNC('second', ts))",
        ),
    ] {
        let (function_plan, expected) = (plan(function), plan(expression));
        assert!(expected.is_ok(), "{expression}: {expected:?}");
        assert_eq!(function_plan, expected, "{function}");
    }
}

/// The starts of a month, quarter or year between two times are one number less another, each of
/// one part of its time.
#[test]
fn a_date_diff_reads_one_part_of_each_side() {
    for (unit, field) in [
        ("month", DateField::MonthNumber),
        ("Quarter", DateField::QuarterNumber),
        ("year", DateField::Year),
    ] {
        let part = |column, ticks| ColumnExpr::DatePart {
            column,
            field,
            ticks,
        };
        let less = ColumnExpr::Arith {
            op: ArithOp::Sub,
            left: 7,
            right: 8,
            of: Type::Int,
        };
        let computed = plan(&format!("DATE_DIFF('{unit}', d, ts)"))
            .unwrap()
            .computed;
        let exprs: Vec<_> = computed.into_iter().map(|column| column.expr).collect();
        let (to, from) = (part(5, Ticks::Of(TimeUnit::Micros)), part(4, Ticks::Days));
        assert_eq!(exprs, [to, from, less], "{unit}");
    }
}

/// What a function does not take as DuckDB does is refused as planned.
#[test]
fn a_function_of_what_it_does_not_take_is_refused() {
    for expr in [
        "ABS(a)",
        "CEIL(d)",
        "SIGN(ts)",
        "GREATEST(n, a)",
        "GREATEST(n, d)",
        "CONCAT(f, 'x')",
        "d || 'x'",
        "CONCAT_WS(a, b)",
        "LEFT(a, 0 - 1)",
        "RIGHT(a, 100000)",
        "RIGHT(n, 2)",
        "SUBSTR(a, n)",
        "SUBSTR(a, 1, n)",
        "SUBSTR(a, -3, 2)",
        "SUBSTR(a, 1, 2, 3)",
        "SUBSTR(a, 5000000000)",
        "STRPOS(a, b)",
        "YEAR(n)",
        "DATE_DIFF('week', d, d)",
        "DATE_DIFF('day', n, d)",
        "DATE_SUB('day', n, d)",
        "DATE_SUB('epoch', d, d)",
        "TRIM(a, b)",
        "TRIM(a, 'x', 'y')",
        "SQRT(a)",
        "POWER(n, d)",
        "LOG(a)",
    ] {
        let refused = plan(expr);
        assert!(
            matches!(refused, Err(PlanError::Unsupported(_))),
            "{expr}: {refused:?}"
        );
    }
}

/// Each level of a nested expression is planned once: twice each would be 2^30 steps here.
#[test]
fn a_nested_expression_plans_in_a_step_a_level() {
    for (open, close) in [
        ("CAST(", " AS BIGINT)"),
        ("CAST(", " AS DOUBLE)"),
        ("TRY_CAST(", " AS INTEGER)"),
        ("SQRT(", ")"),
        ("LOG(", ")"),
        ("LOG(2, ", ")"),
        ("LOG(", ", 2)"),
        ("ROUND(", ")"),
        ("ABS(", ")"),
        ("GREATEST(", ", 1)"),
        ("CASE WHEN n > 1 THEN ", " END"),
        ("(", " + 1)"),
        ("(-", ")"),
    ] {
        let nested = format!("{}f{}", open.repeat(30), close.repeat(30));
        assert!(plan(&nested).is_ok(), "{open}{close}");
    }
    let lengths = format!(
        "{}n{}",
        "LENGTH(CAST(".repeat(20),
        " AS VARCHAR))".repeat(20)
    );
    assert!(plan(&lengths).is_ok());
}

/// So is an operand read more than once: thrice each would be 3^30 steps here.
#[test]
fn an_operand_read_twice_is_planned_once() {
    for (levels, open, close) in [
        (30, "COALESCE(", ", 1)"),
        (30, "COALESCE(f, ", ", 1)"),
        (30, "IFNULL(", ", 1)"),
        (30, "NULLIF(", ", 1)"),
        (30, "NULLIF(n, ", ")"),
        (20, "LENGTH(CONCAT(", ", 'x'))"),
        (20, "LENGTH(CONCAT_WS('-', 'x', ", "))"),
        (20, "STRPOS(CONCAT('x', ", "), 'x')"),
        (30, "(0.5 * n % ", ")"),
        (20, "CASE WHEN ", " > n THEN 1 END"),
        (30, "CASE WHEN ", " BETWEEN 1 AND 2 THEN 1 END"),
        (30, "CASE WHEN NOT ", " NOT BETWEEN n AND 2 THEN 1 END"),
        (20, "CASE WHEN 1 + 1.5 < ", " THEN 1 END"),
        (20, "LENGTH(CASE WHEN CONCAT(", ", '') > 'a' THEN 'b' END)"),
    ] {
        let nested = format!("{}n{}", open.repeat(levels), close.repeat(levels));
        let planned = plan(&nested);
        assert!(planned.is_ok(), "{open}{close}: {planned:?}");
    }
    // Of dates, which no number is.
    for (levels, open, close) in [
        (26, "CASE WHEN DATE_DIFF('month', d, ", ") > 1 THEN d END"),
        (20, "CASE WHEN DATE_SUB('month', d, ", ") > 1 THEN d END"),
        (20, "CASE WHEN DATE_SUB('month', ", ", d) > 1 THEN d END"),
    ] {
        let nested = format!("{}d{}", open.repeat(levels), close.repeat(levels));
        let planned = plan(&nested);
        assert!(planned.is_ok(), "{open}{close}: {planned:?}");
    }
    // Of texts.
    for (open, close) in [
        ("TRIM(", ", '/.')"),
        ("LTRIM(", ")"),
        ("REGEXP_REPLACE(", ", 'b+', 'c', 'g')"),
        ("REGEXP_REPLACE(CONCAT(", ", 'x'), 'b+', 'c')"),
    ] {
        let nested = format!("{}a{}", open.repeat(20), close.repeat(20));
        let planned = plan(&nested);
        assert!(planned.is_ok(), "{open}{close}: {planned:?}");
    }
}

/// The separator is joined with the texts of a `||`, not to the text they make.
#[test]
fn a_joined_argument_of_concat_ws_is_joined_with_the_rest() {
    for (arg, part) in [("a || b", "a || b"), ("CAST(n AS VARCHAR)", "n || ''")] {
        let joined = plan(&format!("CONCAT_WS('-', 'x', {arg})"));
        let written = format!(
            "SUBSTRING('-x' || CASE WHEN ({arg}) IS NOT NULL THEN '-' || {part} ELSE '' END, 2)"
        );
        assert!(joined.is_ok(), "{arg}: {joined:?}");
        assert_eq!(joined, plan(&written), "{arg}");
    }
}

/// A BETWEEN in another's value, which lowering leaves whole, plans as its comparisons do.
#[test]
fn a_nested_between_is_its_two_comparisons() {
    let nested = |inner: &str| {
        plan(&format!(
            "CASE WHEN CASE WHEN {inner} THEN 1 END BETWEEN 1 AND 1 THEN 2 END"
        ))
    };
    let compared = |inner: &str| {
        plan(&format!(
            "CASE WHEN CASE WHEN {inner} THEN 1 END >= 1 \
             AND CASE WHEN {inner} THEN 1 END <= 1 THEN 2 END"
        ))
    };
    for (between, comparisons) in [
        ("f * 2 BETWEEN n AND 3", "f * 2 >= n AND f * 2 <= 3"),
        ("a NOT BETWEEN 'a' AND b", "a < 'a' OR a > b"),
        ("NOT n BETWEEN 1 AND 2", "n < 1 OR n > 2"),
        ("NOT n NOT BETWEEN 1 AND 2", "n >= 1 AND n <= 2"),
        (
            "d BETWEEN DATE '2020-01-01' AND ts",
            "d >= DATE '2020-01-01' AND d <= ts",
        ),
        ("1 BETWEEN n AND 2", "1 >= n AND 1 <= 2"),
    ] {
        let planned = nested(between);
        assert!(planned.is_ok(), "{between}: {planned:?}");
        assert_eq!(planned, compared(comparisons), "{between}");
    }
}
