use super::super::{plan_query, Column, Numbers, WcolLogicalPlan};
use super::*;
use crate::plan::sql_parser::{parse_query, OutputItem};
use wcol_data::catalog::ColumnKind;

const N: u32 = 0;
const B: u32 = 1;

/// Integers `n`, BOOLEANs `b` and texts `s`.
fn columns() -> Vec<Column<'static>> {
    let column = |name, kind, print| Column {
        name,
        kind,
        numbers: (kind == ColumnKind::Number).then_some(Numbers::Int64),
        print,
        side: None,
        read: true,
    };
    vec![
        column("n", ColumnKind::Number, Print::Plain),
        column("b", ColumnKind::Number, Print::Boolean),
        column("s", ColumnKind::Text, Print::Plain),
    ]
}

fn plan(sql: &str) -> Result<(WcolLogicalPlan, Vec<OutputItem>), PlanError> {
    plan_query(&parse_query(sql).unwrap(), &columns())
}

fn compare(column: u32, op: CmpOp, value: i64) -> Predicate {
    Predicate::Compare {
        column,
        op,
        value: Literal::Int(value),
    }
}

/// A condition is 1 where it holds and 0 where its opposite does, so NULL where neither does, and
/// prints as a BOOLEAN. A BOOLEAN column is its own.
#[test]
fn a_condition_is_a_column_of_truths() {
    let (planned, items) = plan("SELECT n > 5 AS big, b, b = TRUE AS same FROM t").unwrap();
    assert!(items.iter().all(|item| item.print == Print::Boolean));
    let computed: Vec<_> = planned.computed.iter().map(|c| &c.expr).collect();
    let [ColumnExpr::Constant(Value::Int(1)), ColumnExpr::Constant(Value::Int(0)), ColumnExpr::Case {
        branches,
        otherwise: None,
        of: Type::Int,
    }] = computed[..]
    else {
        panic!("{computed:?}")
    };
    let whens: Vec<_> = branches.iter().map(|branch| &branch.when[..]).collect();
    let holds = [compare(N, CmpOp::Gt, 5)];
    let fails = [compare(N, CmpOp::LtEq, 5)];
    assert_eq!(whens, [&holds[..], &fails[..]]);
}

/// A condition is read twice, with its negation, but one within it once: nested ones take a few
/// columns a level, not twice as many.
#[test]
fn nested_conditions_grow_by_the_level() {
    let nested = |levels| {
        let sql = (0..levels).fold("n = 1".to_string(), |inner, level| {
            format!("(CASE WHEN {inner} THEN n ELSE {level} END) = 2")
        });
        let (planned, _) = plan(&format!("SELECT {sql} AS x FROM t")).unwrap();
        planned.computed.len()
    };
    assert_eq!(nested(12) - nested(11), nested(3) - nested(2));
}

/// The longest chain the parser reads is a column on half of Wasm's 1 MiB stack.
#[test]
fn the_longest_condition_is_a_column_on_half_the_wasm_stack() {
    let terms = vec!["n = 1 OR b"; 500].join(" AND ");
    let sql = format!("SELECT {terms} AS x FROM t");
    let small = std::thread::Builder::new().stack_size(512 << 10);
    let planned = small.spawn(move || plan(&sql).map(|_| ()));
    assert_eq!(planned.unwrap().join().unwrap(), Ok(()));
}

/// Beside a number a BOOLEAN is one, and else compares as it is stored.
#[test]
fn a_truth_beside_a_number_is_a_number() {
    let filter = |sql: &str| plan(&format!("SELECT n FROM t WHERE {sql}")).unwrap().0;
    for (sql, want) in [
        ("b", compare(B, CmpOp::NotEq, 0)),
        ("NOT b", compare(B, CmpOp::Eq, 0)),
        ("b = TRUE", compare(B, CmpOp::Eq, 1)),
        ("b = 2", compare(B, CmpOp::Eq, 2)),
    ] {
        assert_eq!(filter(sql).filter, [want], "{sql}");
    }
    for (value, print) in [
        ("COALESCE(b, FALSE)", Print::Boolean),
        ("COALESCE(b, 7)", Print::Plain),
        ("CASE WHEN n > 1 THEN b END", Print::Boolean),
        ("CAST(b AS INTEGER)", Print::Plain),
        ("CAST(b AS VARCHAR)", Print::Plain),
        ("CAST(n AS BOOLEAN)", Print::Boolean),
        ("MAX(b)", Print::Boolean),
        ("SUM(b)", Print::Plain),
        ("COUNT(n > 1)", Print::Plain),
        ("MAX(b) + 1", Print::Plain),
        ("(COUNT(*) > 1) + 1", Print::Plain),
        ("COUNT(*) > 1", Print::Boolean),
        ("BOOL_OR(n > 1)", Print::Boolean),
        ("COUNT_IF(b)", Print::Plain),
    ] {
        let (_, items) = plan(&format!("SELECT {value} AS v FROM t")).unwrap();
        assert_eq!(items[0].print, print, "{value}");
    }
}

/// DuckDB refuses these. A truth is 1 or 0 in each, as it is in the AVG of a BOOLEAN column.
#[test]
fn a_truth_is_a_number_to_avg_and_beside_a_fraction() {
    for value in [
        "AVG(b)",
        "AVG(n > 1)",
        "MAX(b) + 1",
        "MAX(TRUE) + 1",
        "COALESCE(b, 0.5)",
        "CASE WHEN n > 1 THEN TRUE ELSE 2.5e0 END",
    ] {
        let (_, items) = plan(&format!("SELECT {value} AS v FROM t")).unwrap();
        assert_ne!(items[0].print, Print::Boolean, "{value}");
    }
}

/// And says what to write instead, of a subquery's truth, which lands as TRUE or FALSE, too.
#[test]
fn arithmetic_of_a_truth_is_refused() {
    for value in ["b + 1", "TRUE + 1", "n * FALSE", "SUM(n) / TRUE", "ABS(b)"] {
        let error = plan(&format!("SELECT {value} AS v FROM t")).unwrap_err();
        assert!(
            error.to_string().contains("CAST(.. AS INTEGER)"),
            "{value}: {error}"
        );
    }
}

#[test]
fn what_no_truth_takes_is_refused() {
    for value in [
        "(n = 1) + 1",
        "COALESCE(b, 'x')",
        "CAST(s AS BOOLEAN)",
        "MEDIAN(b)",
        "s AND b",
        "BOOL_AND(n)",
        "COUNT_IF(n) OVER ()",
    ] {
        let sql = format!("SELECT {value} AS v FROM t");
        assert!(plan(&sql).is_err(), "{value}");
    }
}

/// An aggregate of conditions is one of their 1s and 0s, which skips a NULL as it does.
#[test]
fn an_aggregate_of_conditions_is_one_of_numbers() {
    let aggregates = |sql: &str| {
        let (plan, _) = plan(&format!("SELECT {sql} FROM t")).unwrap();
        plan.aggregate().unwrap().aggregates.clone()
    };
    for (written, plain) in [
        ("BOOL_OR(n > 1)", "MAX(n > 1)"),
        ("BOOL_AND(b)", "MIN(b)"),
        ("COUNT_IF(n > 1)", "SUM(n > 1)"),
        (
            "COUNTIF(b) FILTER (WHERE n > 1)",
            "SUM(b) FILTER (WHERE n > 1)",
        ),
    ] {
        assert_eq!(aggregates(written), aggregates(plain), "{written}");
    }
}
