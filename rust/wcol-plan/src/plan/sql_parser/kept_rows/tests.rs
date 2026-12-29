use super::super::{parse_query, unnest, walk::nested_mut, Expr, PlanError, Written};

fn rewritten(sql: &str) -> Result<Written<'_>, PlanError> {
    let query = parse_query(sql).unwrap_or_else(|err| panic!("{sql}: {err:?}"));
    unnest(query, &[], Box::leak(Box::default()))
}

/// A QUALIFY is the WHERE of a query that reads its rows, each window, aggregate and column it
/// reads selected there once: a rank it bounds is cut as that WHERE cuts one.
#[test]
fn a_qualify_is_its_readers_where() {
    for (qualify, nested) in [
        (
            "SELECT a, b AS c FROM t WHERE b > 1 QUALIFY RANK() OVER (ORDER BY b) <= 3 ORDER BY c",
            "SELECT a, c FROM (SELECT a, b AS c, RANK() OVER (ORDER BY b) AS \"#q0\" FROM t \
             WHERE b > 1) WHERE \"#q0\" <= 3 ORDER BY c",
        ),
        (
            "SELECT a FROM t QUALIFY SUM(b) OVER () > c AND a = 1 ORDER BY d LIMIT 2",
            "SELECT a FROM (SELECT a, SUM(b) OVER () AS \"#q0\", c AS \"#q1\", d AS \"#q2\" \
             FROM t) WHERE \"#q0\" > \"#q1\" AND a = 1 ORDER BY \"#q2\" LIMIT 2",
        ),
        (
            "SELECT a, b + 1 FROM t QUALIFY ROW_NUMBER() OVER (ORDER BY b) = 1 ORDER BY 2",
            "SELECT a, \"(b + 1)\" FROM (SELECT a, b + 1 AS \"(b + 1)\", \
             ROW_NUMBER() OVER (ORDER BY b) AS \"#q0\" FROM t) WHERE \"#q0\" = 1 \
             ORDER BY \"(b + 1)\"",
        ),
        (
            "SELECT x.a, y.a, x.b FROM x JOIN y ON x.k = y.k \
             QUALIFY RANK() OVER (ORDER BY y.a) = 1 ORDER BY x.a",
            "SELECT \"#s0\" AS a, \"#s1\" AS a, b FROM (SELECT x.a AS \"#s0\", y.a AS \"#s1\", \
             x.b, RANK() OVER (ORDER BY y.a) AS \"#q0\" FROM x JOIN y ON x.k = y.k) \
             WHERE \"#q0\" = 1 ORDER BY \"#s0\"",
        ),
        (
            "SELECT DISTINCT a FROM t GROUP BY a \
             QUALIFY ROW_NUMBER() OVER (ORDER BY COUNT(*)) = 1 AND COUNT(*) > 1",
            "SELECT DISTINCT a FROM (SELECT a, ROW_NUMBER() OVER (ORDER BY COUNT(*)) AS \"#q0\", \
             COUNT(*) AS \"#q1\" FROM t GROUP BY a) WHERE \"#q0\" = 1 AND \"#q1\" > 1",
        ),
    ] {
        assert_eq!(rewritten(qualify), rewritten(nested), "{qualify}");
    }
}

/// A DISTINCT of windows is that of a query that reads their rows, by what it selects alone.
#[test]
fn a_distinct_of_windows_is_its_readers() {
    for (distinct, nested) in [
        (
            "SELECT DISTINCT a, MAX(b) OVER (PARTITION BY a) AS m FROM t \
             ORDER BY MAX(b) OVER (PARTITION BY a), 1 LIMIT 3",
            "SELECT DISTINCT a, m FROM (SELECT a, MAX(b) OVER (PARTITION BY a) AS m FROM t) \
             ORDER BY m, a LIMIT 3",
        ),
        (
            "SELECT DISTINCT RANK() OVER (ORDER BY COUNT(*)) + 1 AS r FROM t GROUP BY a",
            "SELECT DISTINCT r FROM (SELECT RANK() OVER (ORDER BY COUNT(*)) + 1 AS r FROM t \
             GROUP BY a)",
        ),
    ] {
        assert_eq!(rewritten(distinct), rewritten(nested), "{distinct}");
    }
    // One inside an expression over rows is lifted, in as many steps as before.
    assert_eq!(
        rewritten("SELECT DISTINCT RANK() OVER (ORDER BY b) + 1 AS r FROM t"),
        rewritten(
            "SELECT DISTINCT \"#w0\" + 1 AS r FROM (SELECT RANK() OVER (ORDER BY b) AS \"#w0\" \
             FROM t)"
        ),
    );
    let plain = "SELECT DISTINCT a FROM t";
    assert_eq!(rewritten(plain), Ok(parse_query(plain).expect("parses")));
}

/// Over a `*`, the reader's leaves out what the QUALIFY added, and only that; the rank is cut.
#[test]
fn a_star_leaves_out_the_columns_a_qualify_added() {
    for (sql, added, most) in [
        (
            "SELECT * FROM t QUALIFY ROW_NUMBER() OVER (ORDER BY a) = 1",
            1,
            Some(1),
        ),
        (
            "SELECT *, ROW_NUMBER() OVER (ORDER BY a) AS r FROM t QUALIFY r <= 2",
            0,
            Some(2),
        ),
        (
            "SELECT * FROM t QUALIFY ROW_NUMBER() OVER (ORDER BY a) > b",
            2,
            None,
        ),
    ] {
        let mut query = rewritten(sql).unwrap();
        assert_eq!(query.select.len(), 1);
        assert_eq!(query.select[0].expr, Expr::StarBut(added), "{sql}");
        let (_, rows) = nested_mut(&mut query).remove(0);
        let window = rows.select.iter().find_map(|item| match &item.expr {
            Expr::Window(window) => Some(window.at_most),
            _ => None,
        });
        assert_eq!(window, Some(most), "{sql}");
    }
}

/// DuckDB reads a column before an alias, so an alias that may be a column's name is refused.
#[test]
fn a_qualify_by_an_alias_that_may_hide_a_column_is_refused() {
    for sql in [
        "SELECT a AS k FROM t QUALIFY k > 2 AND ROW_NUMBER() OVER (ORDER BY a) = 1",
        "SELECT COUNT(*) AS a, ROW_NUMBER() OVER (ORDER BY COUNT(*)) AS r FROM t GROUP BY a \
         QUALIFY a = 1",
    ] {
        let refused = rewritten(sql);
        assert!(
            matches!(refused, Err(PlanError::Unsupported(_))),
            "{sql}: {refused:?}"
        );
    }
    let windowless = rewritten("SELECT a FROM t QUALIFY a = 1");
    assert!(matches!(windowless, Err(PlanError::Invalid(_))));
}
