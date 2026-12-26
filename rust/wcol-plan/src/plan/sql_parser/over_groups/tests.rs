use super::super::{parse_query, unnest};

/// Whether `sql` rewrites to what `expected` parses to, its nested queries numbered alike.
fn rewrites(sql: &str, expected: &str) {
    let names = Box::leak(Box::default());
    let rewritten = unnest(parse_query(sql).expect("parses"), &[], names).expect("rewrites");
    let expected = parse_query(expected).expect("expected parses");
    assert_eq!(rewritten, expected, "{sql}");
}

#[test]
fn an_expression_over_groups_reads_them_from_a_nested_query() {
    rewrites(
        "SELECT k, CASE WHEN COUNT(*) > 1 THEN k || 'x' END AS r, MAX(b) AS m FROM t \
         WHERE a = 1 GROUP BY k HAVING COUNT(*) > 0",
        "SELECT k, CASE WHEN \"#k1\" > 1 THEN k || 'x' END AS r, m AS m FROM (SELECT k, \
         COUNT(*) AS \"#k1\", MAX(b) AS m FROM t WHERE a = 1 GROUP BY k HAVING COUNT(*) > 0)",
    );
    // An aggregate without GROUP BY is of one group.
    rewrites(
        "SELECT COUNT(*) % 2 AS odd FROM t",
        "SELECT \"#k0\" % 2 AS odd FROM (SELECT COUNT(*) AS \"#k0\" FROM t)",
    );
}

#[test]
fn an_unnamed_result_keeps_its_name() {
    rewrites(
        "SELECT t.k, length(t.k), COUNT(*) FROM t GROUP BY t.k",
        "SELECT k, length(k) AS \"length(t.k)\", \"#k1\" AS \"count_star()\" FROM (SELECT t.k, \
         COUNT(*) AS \"#k1\" FROM t GROUP BY t.k)",
    );
}

#[test]
fn a_limit_cuts_the_groups_that_an_order_of_every_key_ranks() {
    let grouped = "SELECT a || 'x' AS p, length(a || 'x') AS n, SUM(b) AS s FROM t";
    let row =
        "SELECT p AS p, length(p) AS n, s AS s FROM (SELECT a || 'x' AS p, SUM(b) AS s FROM t";
    rewrites(
        &format!("{grouped} GROUP BY 1 ORDER BY s DESC, 1 LIMIT 3 OFFSET 2"),
        &format!(
            "{row} GROUP BY a || 'x' ORDER BY SUM(b) DESC, a || 'x' LIMIT 3 OFFSET 2) \
             ORDER BY s DESC, 1"
        ),
    );
    rewrites(
        &format!("{grouped} GROUP BY 1 ORDER BY s DESC, n LIMIT 3"),
        &format!("{row} GROUP BY a || 'x') ORDER BY s DESC, n LIMIT 3"),
    );
}

#[test]
fn a_having_the_finaliser_does_not_compute_filters_the_groups_rows() {
    rewrites(
        "SELECT k, COUNT(*) AS c FROM t GROUP BY k HAVING MIN(s) LIKE 'a%' AND c > 1 ORDER BY k \
         LIMIT 2",
        "SELECT k, c AS c FROM (SELECT k, COUNT(*) AS c, MIN(s) AS \"#k2\" FROM t GROUP BY k) \
         WHERE \"#k2\" LIKE 'a%' AND c > 1 ORDER BY k LIMIT 2",
    );
}

/// What the finaliser computes, and a query that reads more than its groups or whose names only
/// the table settles, which the planner refuses.
#[test]
fn other_queries_are_left_as_written() {
    for sql in [
        "SELECT k, ROUND(CAST(SUM(a) AS DOUBLE) / NULLIF(COUNT(*), 0), 2) AS r, COALESCE(k, 1) \
         FROM t GROUP BY k HAVING COUNT(*) > 1 AND NOT SUM(a) BETWEEN 1 AND 2 ORDER BY r + 1 \
         LIMIT 5",
        "SELECT length(s) AS n, COUNT(*) AS c FROM t GROUP BY n ORDER BY length(s)",
        "SELECT k, length(s) FROM t GROUP BY k",
        "SELECT upper(k) AS k, length(k) AS n, COUNT(*) FROM t GROUP BY k",
        "SELECT MAX(a) AS k, COUNT(*) FROM t GROUP BY t.k ORDER BY length(k)",
        "SELECT DISTINCT length(k) FROM t GROUP BY k",
        "SELECT length('a') FROM t GROUP BY k",
    ] {
        rewrites(sql, sql);
    }
}

/// One group has no key for the finaliser to keep it by.
#[test]
fn a_having_without_a_key_filters_the_one_row() {
    rewrites(
        "SELECT SUM(a) AS s FROM t HAVING COUNT(*) > 1",
        "SELECT s AS s FROM (SELECT SUM(a) AS s, COUNT(*) AS \"#k1\" FROM t) WHERE \"#k1\" > 1",
    );
}
