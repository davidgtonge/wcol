use super::*;
use crate::plan::sql_parser::{inline, parse_query, CastKind};

fn lowered(sql: &str) -> Result<Query<'_>, PlanError> {
    inline(&parse_query(sql).unwrap(), &[]).map(|(query, _)| query)
}

/// A subquery answered is its literals: IN's its values, a value's its one row, and NULL
/// without one; a number's says how it is held. More than one row for a value is the
/// request's mistake, as DuckDB has it.
#[test]
fn a_subquery_answered_is_its_literals() {
    use crate::plan::sql_parser::{Answer, Number, NumberKind, Value};
    let answers_of = |values: [Vec<Value>; 2]| values.map(Answer::Values);
    let written = parse_query(
        "SELECT COUNT(*) FROM hits WHERE x IN (SELECT x FROM hits WHERE y > 0) AND y > \
         (SELECT AVG(y) FROM hits)",
    )
    .unwrap();
    let text = Value::Text("a'b".into());
    let answers = answers_of([
        vec![Value::Int(1), text],
        vec![Value::Float(-2.5, NumberKind::Double)],
    ]);
    let mut literals =
        lowered("SELECT COUNT(*) FROM hits WHERE x IN (1, 'a''b') AND y > 0").unwrap();
    if let Some(Expr::And(_, compared)) = &mut literals.where_ {
        if let Expr::Compare { right, .. } = &mut **compared {
            **right = Expr::Number(Number::Double(-2.5, NumberKind::Double));
        }
    }
    let answered = inline(&written, &answers).map(|(query, _)| query);
    assert_eq!(answered, Ok(literals));
    let answers = answers_of([vec![Value::Null(CastKind::Int64)], vec![]]);
    let (query, _) = inline(&written, &answers).unwrap();
    let Some(Expr::And(listed, value)) = query.where_ else {
        panic!("{query:?}");
    };
    assert!(
        matches!(*listed, Expr::In { ref values, .. } if values == &[Expr::null_of(CastKind::Int64)])
    );
    assert!(matches!(*value, Expr::Compare { ref right, .. } if **right == Expr::Null));
    let answers = answers_of([vec![], vec![Value::Int(1), Value::Int(2)]]);
    assert_eq!(
        inline(&written, &answers).map(|_| ()),
        Err(PlanError::Invalid(
            "a subquery used as a value has more than one row"
        ))
    );
}

/// To the microsecond, before 1970 too.
#[test]
fn a_subquerys_timestamp_is_its_literal() {
    use crate::plan::sql_parser::{Answer, Value};
    let written = parse_query("SELECT a FROM t WHERE b > (SELECT MAX(b) FROM t)").unwrap();
    for (micros, utc, literal) in [
        (0, false, "timestamp '1970-01-01 00:00:00.000000'"),
        (-1, false, "timestamp '1969-12-31 23:59:59.999999'"),
        (
            1_767_259_805_000_042,
            true,
            "timestamptz '2026-01-01 09:30:05.000042'",
        ),
    ] {
        let answers = [Answer::Values(vec![Value::Timestamp { micros, utc }])];
        let answered = inline(&written, &answers).map(|(query, _)| query);
        let expected = format!("SELECT a FROM t WHERE b > {literal}");
        assert_eq!(answered, lowered(&expected), "{literal}");
    }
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
    for (sql, table) in [
        (
            "SELECT COUNT(*) FROM hits WHERE users.CounterID = 38",
            "users",
        ),
        ("SELECT hits.URL FROM hits h", "hits"),
        ("SELECT COUNT(*) FROM hits h HAVING COUNT(x.a) > 1", "x"),
    ] {
        let unknown = PlanError::UnknownTable(table.into());
        assert_eq!(lowered(sql), Err(unknown), "{sql}");
    }
}

/// NOT goes into the predicate it negates, through AND and OR by De Morgan's laws, and a
/// number is a condition that is its comparison with 0.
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
        (
            "NOT a AND NOT (b OR a - 1)",
            "a = 0 AND (b = 0 AND a - 1 = 0)",
        ),
        ("a = TRUE OR FALSE <> b", "a = 1 OR 0 <> b"),
        ("NOT TRUE", "1 = 0"),
        ("a AND (b + 1 OR c = 2)", "a <> 0 AND (b + 1 <> 0 OR c = 2)"),
        (
            "a = 1 GROUP BY a HAVING MAX(b) AND a",
            "a = 1 GROUP BY a HAVING MAX(b) <> 0 AND a <> 0",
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
        lowered("SELECT a, b + 1 AS c FROM t WHERE d = 1 GROUP BY 1, 2 ORDER BY c DESC LIMIT 5"),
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
        let select = parse_query(sql).unwrap().select;
        assert_eq!(lowered(sql).unwrap().select, select, "{sql}");
    }
}
