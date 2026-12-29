use super::super::unnest::tests::unnested;
use super::super::{parse_query, Expr, Source, Written};
use super::is_made;

/// How many WITH queries of one row `query` has, and whether it reads one.
fn made(query: &Written<'_>) -> (usize, bool) {
    let made = |query: &Written<'_>| matches!(query.from.source, Source::Made(_));
    let with = query.from.with.iter().filter(|cte| made(&cte.query));
    (with.count(), is_made(query))
}

#[test]
fn queries_without_from_read_one_row_that_one_step_makes() {
    for (sql, expected) in [
        ("SELECT 1 AS a, 'x' AS b", (1, true)),
        ("SELECT (SELECT MAX(x) FROM t) AS a, 1 AS b", (1, true)),
        ("SELECT (SELECT MAX(x) FROM t) AS a WHERE 1 = 2", (1, true)),
        (
            "SELECT 1 AS a UNION ALL SELECT 2 UNION ALL SELECT 3",
            (1, false),
        ),
        (
            "SELECT x FROM t WHERE x IN (SELECT 3 UNION ALL SELECT 4)",
            (1, false),
        ),
        ("SELECT x FROM t", (0, false)),
    ] {
        assert_eq!(made(&unnested(sql).expect(sql)), expected, "{sql}");
    }
}

/// Their answers are the row: nothing is left to run.
#[test]
fn subqueries_values_alone_read_no_row() {
    let query =
        unnested("SELECT (SELECT MAX(x) FROM t) AS a, (SELECT MIN(x) FROM u) AS b").unwrap();
    assert_eq!(query.from.source, Source::OneRow);
    assert_eq!(made(&query), (0, false));
}

/// Each column of one is a value beside every row, as those of aggregates are.
#[test]
fn a_cross_join_with_one_reads_its_values() {
    let query = unnested(
        "WITH p AS (SELECT 5 AS low, 'x' AS tag) SELECT t.x, p.tag FROM t CROSS JOIN p WHERE t.x > p.low",
    )
    .unwrap();
    assert!(matches!(query.from.source, Source::Named(name) if name.0 == "t"));
    assert!(matches!(query.select[1].expr, Expr::Subquery(_)));
}

#[test]
fn a_star_without_from_is_refused() {
    for sql in [
        "SELECT *",
        "SELECT 1 UNION ALL SELECT *",
        "SELECT *, UNNEST(range(3))",
    ] {
        let error = parse_query(sql).unwrap_err();
        assert!(
            error.msg.contains("a * without FROM"),
            "{sql}: {}",
            error.msg
        );
    }
}
