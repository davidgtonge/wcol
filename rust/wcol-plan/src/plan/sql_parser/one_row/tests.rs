use super::super::unnest::tests::{refuses, rewrites, unnested};
use super::super::{PlanError, Source};

/// Each column of the row is a subquery's value where it is read, named with its query or
/// without, and what names a SELECT item in ORDER BY is still that item.
#[test]
fn reads_a_query_of_one_row_as_values_beside_the_other_side_s_rows() {
    let with = "WITH h AS (SELECT d, COUNT(*) AS c FROM t GROUP BY d), b AS (SELECT AVG(c) AS \
                base, MAX(c) AS top FROM h)";
    rewrites(
        &format!(
            "{with} SELECT h.d, c / base, c + b.top AS top FROM h CROSS JOIN b WHERE h.c > b.base \
             ORDER BY top, h.c - base"
        ),
        &format!(
            "{with} SELECT h.d AS d, c / (SELECT base FROM b) AS \"(c / base)\", c + (SELECT top \
             FROM b) AS top FROM h WHERE h.c > (SELECT base FROM b) ORDER BY top, h.c - (SELECT \
             base FROM b)"
        ),
    );
}

/// On either side of a JOIN, whose ON joins the WHERE; and one nested in the FROM is named, to
/// run once.
#[test]
fn reads_a_nested_query_of_one_row_as_a_with_query() {
    rewrites(
        "SELECT t.a, m.low FROM (SELECT MIN(x) AS low, MAX(x) AS top FROM u) m JOIN t ON t.x = \
         m.top WHERE t.y = 1",
        "WITH \"#r0\" AS (SELECT MIN(x) AS low, MAX(x) AS top FROM u) SELECT t.a AS a, (SELECT low \
         FROM \"#r0\") AS low FROM t WHERE t.y = 1 AND t.x = (SELECT top FROM \"#r0\")",
    );
    rewrites(
        "SELECT t.a, u.b, m.top FROM t JOIN u ON t.k = u.k CROSS JOIN (SELECT MAX(x) AS top FROM \
         v) m",
        "WITH \"#r0\" AS (SELECT MAX(x) AS top FROM v) SELECT t.a AS a, u.b AS b, (SELECT top FROM \
         \"#r0\") AS top FROM t JOIN u ON t.k = u.k",
    );
    // An OFFSET of none skips none.
    rewrites(
        "SELECT t.a, m.top FROM t CROSS JOIN (SELECT MAX(x) AS top FROM u OFFSET 0) m",
        "WITH \"#r0\" AS (SELECT MAX(x) AS top FROM u OFFSET 0) SELECT t.a AS a, (SELECT top FROM \
         \"#r0\") AS top FROM t",
    );
}

/// A query that may give no row or several stays a side of the JOIN, as does one a LEFT JOIN pads.
#[test]
fn leaves_a_join_to_a_query_of_other_than_one_row() {
    for (join, side) in [
        ("CROSS JOIN", "SELECT MAX(x) AS m FROM u GROUP BY y"),
        (
            "CROSS JOIN",
            "SELECT MAX(x) AS m FROM u HAVING COUNT(*) > 1",
        ),
        ("CROSS JOIN", "SELECT MAX(x) AS m FROM u LIMIT 0"),
        ("CROSS JOIN", "SELECT MAX(x) AS m FROM u OFFSET 1"),
        ("CROSS JOIN", "SELECT x AS m FROM u LIMIT 1"),
        ("CROSS JOIN", "SELECT MAX(x) OVER () AS m FROM u"),
        ("CROSS JOIN", "SELECT 1 AS m WHERE 1 = 2"),
        ("CROSS JOIN", "SELECT 1 AS m LIMIT 0"),
    ] {
        let sql = format!("SELECT t.a, b.m FROM t {join} ({side}) b");
        let query = unnested(&sql).expect("rewrites");
        assert!(matches!(query.from.source, Source::Join(_)), "{sql}");
    }
    let left = "SELECT t.a, b.m FROM t LEFT JOIN (SELECT MAX(x) AS m FROM u) b ON t.a = b.m";
    rewrites(left, left);
}

/// A column named without its table is the row's only where no other can have it.
#[test]
fn refuses_a_column_that_both_sides_may_have() {
    let row = "(SELECT MAX(x) AS m FROM u) b";
    for other in ["t", "(SELECT m FROM t) a", "(SELECT * FROM t) a"] {
        refuses(
            &format!("SELECT m FROM {other} CROSS JOIN {row}"),
            "both sides of a JOIN may have",
        );
    }
    let twice = unnested("SELECT b.m FROM u b CROSS JOIN (SELECT MAX(x) AS m FROM u) b");
    assert!(
        !matches!(twice, Err(PlanError::Unsupported(_))),
        "{twice:?}"
    );
}
