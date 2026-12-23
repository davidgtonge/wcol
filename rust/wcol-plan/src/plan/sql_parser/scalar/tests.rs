use crate::plan::sql_parser::unnest::tests::{refuses, rewrites, unnested};

/// The table's groups and a subquery's rows of each are one grouped query, a NULL key's group
/// having none of them.
#[test]
fn a_subquery_of_the_table_its_reader_groups_is_fused_with_the_groups() {
    rewrites(
        "SELECT o.k, (SELECT COUNT(DISTINCT i.u) FROM t i WHERE i.k = o.k AND i.a = 1) AS d, 1 + \
         (SELECT SUM(v) + COUNT(*) FROM t i WHERE i.k = o.k) AS s FROM (SELECT k, COUNT(*) AS n \
         FROM t WHERE b = 2 GROUP BY k) o WHERE o.n > 3 ORDER BY o.n",
        "SELECT o.k, \"#s0.0\" AS d, 1 + (\"#s1.0\" + \"#s1.1\") AS s FROM (SELECT k, \
         COUNT(CASE WHEN b = 2 THEN 1 END) AS n, COUNT(DISTINCT CASE WHEN a = 1 AND k IS NOT NULL \
         THEN u END) AS \"#s0.0\", SUM(CASE WHEN k IS NOT NULL THEN v END) AS \"#s1.0\", \
         COUNT(CASE WHEN k IS NOT NULL THEN 1 END) AS \"#s1.1\" FROM t WHERE b = 2 OR (a = 1 AND \
         k IS NOT NULL) OR k IS NOT NULL GROUP BY k HAVING COUNT(CASE WHEN b = 2 THEN 1 END) > 0) \
         o WHERE o.n > 3 ORDER BY o.n",
    );
}

/// Only the first groups are aggregated: the subquery's rows are those of their keys, and of a
/// NULL key, which IN would drop though it may be among the first.
#[test]
fn a_subquery_of_the_first_groups_reads_their_keys_alone() {
    let fused = |select: &str, end: &str| {
        format!(
            "SELECT {select} FROM (SELECT k, COUNT(*) AS n, COUNT(CASE WHEN a = 1 AND k IS NOT \
             NULL THEN 1 END) AS \"#s0.0\" FROM t WHERE k IN (SELECT k FROM t GROUP BY k ORDER BY \
             COUNT(*) DESC, k LIMIT 7) OR k IS NULL GROUP BY k{end}"
        )
    };
    let subquery = "(SELECT COUNT(*) FROM t i WHERE i.k = o.k AND i.a = 1)";
    rewrites(
        &format!(
            "SELECT o.k, {subquery} AS c FROM (SELECT k, COUNT(*) AS n FROM t GROUP BY k ORDER BY \
             n DESC, 1 LIMIT 5 OFFSET 2) o"
        ),
        &fused(
            "o.k, \"#s0.0\" AS c",
            " ORDER BY n DESC, 1 LIMIT 5 OFFSET 2) o",
        ),
    );
    // As they are where their reader cuts them, by an order they hold.
    let reader = |order: &str| {
        format!(
            "SELECT o.k, o.n AS m, {subquery} AS c FROM (SELECT k, COUNT(*) AS n FROM t GROUP BY \
             k) o ORDER BY {order} LIMIT 7"
        )
    };
    rewrites(
        &reader("m DESC, o.k"),
        &fused(
            "o.k, o.n AS m, \"#s0.0\" AS c",
            ") o ORDER BY m DESC, o.k LIMIT 7",
        ),
    );
    // By the subquery's value, every group is read.
    let all = format!("{:?}", unnested(&reader("c DESC, m")).expect("rewrites"));
    assert!(!all.contains("InQuery"), "{all}");
}

/// A grouped query's subqueries read its groups, wherever they stand but in an aggregate, whose
/// rows they read.
#[test]
fn a_grouped_query_s_subqueries_are_computed_over_its_groups() {
    let sum = "(SELECT SUM(v) FROM t i WHERE i.k = o.k AND i.a = 1)";
    let column = "SUM(CASE WHEN a = 1 AND k IS NOT NULL THEN v END) AS \"#s0.0\"";
    rewrites(
        &format!("SELECT o.k, COUNT(*), {sum} FROM t o GROUP BY o.k"),
        &format!(
            "SELECT k AS k, \"count_star()\" AS \"count_star()\", \"#s0.0\" AS \"?column?\" FROM \
             (SELECT k AS k, COUNT(*) AS \"count_star()\", {column} FROM t GROUP BY k) o"
        ),
    );
    rewrites(
        &format!(
            "SELECT COUNT(*) AS n FROM t o GROUP BY k HAVING COUNT(*) > 1 AND MAX(v) < {sum} \
             ORDER BY {sum} DESC, n"
        ),
        &format!(
            "SELECT n AS n FROM (SELECT COUNT(*) AS n, k AS k, MAX(v) AS \"#g2\", {column} FROM t \
             GROUP BY k HAVING COUNT(*) > 1) o WHERE \"#g2\" < \"#s0.0\" ORDER BY \"#s0.0\" DESC, n"
        ),
    );
    refuses(
        &format!("SELECT k AS j, v AS k, {sum} AS s FROM t o GROUP BY k, v"),
        "a grouped query's correlated subquery",
    );
    // Constants stay above, and each part of HAVING where it can run: this EXISTS on the key.
    rewrites(
        "SELECT o.k, COALESCE(SUM(v), 0 - 1) AS s FROM t o GROUP BY o.k HAVING EXISTS (SELECT 1 \
         FROM t i WHERE i.k = o.k AND i.v > 6)",
        "SELECT k AS k, s AS s FROM (SELECT k AS k, COALESCE(SUM(v), 0 - 1) AS s FROM t WHERE k \
         IS NOT NULL GROUP BY k HAVING COUNT(CASE WHEN v > 6 THEN 1 END) > 0) o",
    );
}

/// The most of the rows an EXISTS reads passes its inequality if any does. Of no row, or
/// against a NULL, none does, so NOT EXISTS holds.
#[test]
fn an_exists_on_an_inequality_compares_the_most_or_least_of_its_rows() {
    let exists = |not: &str, op: &str| {
        format!(
            "SELECT s.k FROM (SELECT k, MIN(v) AS m FROM t GROUP BY k) s WHERE {not} EXISTS \
             (SELECT * FROM t i WHERE i.k = s.k AND i.a = 1 AND s.m {op} i.w + 1)"
        )
    };
    let compared = |func: &str, where_: &str| {
        format!(
            "SELECT s.k FROM (SELECT k, MIN(v) AS m, {func}(CASE WHEN a = 1 AND k IS NOT NULL \
             THEN w + 1 END) AS \"#s0.0\" FROM t GROUP BY k) s WHERE {where_}"
        )
    };
    rewrites(&exists("", "<"), &compared("MAX", "\"#s0.0\" > s.m"));
    rewrites(&exists("", ">="), &compared("MIN", "\"#s0.0\" <= s.m"));
    rewrites(
        &exists("NOT", "<="),
        &compared("MAX", "\"#s0.0\" IS NULL OR s.m IS NULL OR \"#s0.0\" < s.m"),
    );
    // With no equality, the most of all the rows is one value.
    rewrites(
        "SELECT k FROM t o WHERE EXISTS (SELECT 1 FROM t i WHERE i.v > o.v)",
        "SELECT k FROM t o WHERE (SELECT MAX(i.v) FROM t i) > o.v",
    );
    refuses(
        "SELECT k FROM t o WHERE NOT EXISTS (SELECT 1 FROM t i WHERE i.v > o.v)",
        "but on an equality",
    );
}

/// A subquery that may give other than one row, or a value WCOL does not compute so, is refused.
#[test]
fn refuses_a_correlated_subquery_it_does_not_rewrite_by_name() {
    let of = |subquery: &str| {
        format!("SELECT o.k, ({subquery}) AS s FROM (SELECT k, SUM(v) AS n FROM t GROUP BY k) o")
    };
    let one_row = "may give more than one row";
    let clauses = "with WITH, DISTINCT, GROUP BY, HAVING, OFFSET or LIMIT 0";
    for (subquery, construct) in [
        ("SELECT i.v FROM t i WHERE i.k = o.k", one_row),
        ("SELECT i.v FROM t i WHERE i.k = o.k LIMIT 1", one_row),
        ("SELECT MAX(i.v) + i.k FROM t i WHERE i.k = o.k", one_row),
        (
            "SELECT COUNT(*) FROM t i WHERE i.k = o.k GROUP BY i.k",
            clauses,
        ),
        (
            "SELECT COUNT(*) FROM t i WHERE i.k = o.k HAVING COUNT(*) > 1",
            clauses,
        ),
        ("SELECT COUNT(*) FROM t i WHERE i.k = o.k OFFSET 1", clauses),
        (
            "SELECT COUNT(*) FROM t i WHERE i.k = o.k AND i.v < o.n",
            "but on equalities",
        ),
        (
            "SELECT SUM(i.v * o.n) FROM t i WHERE i.k = o.k",
            "whose aggregate reads the outer",
        ),
    ] {
        refuses(&of(subquery), construct);
    }
    // The reader's columns may stand beside the aggregates, and a LIMIT over the one row.
    assert!(unnested(&of(
        "SELECT SUM(i.v) / o.n FROM t i WHERE i.k = o.k LIMIT 1"
    ))
    .is_ok());
}

/// IN of rows that its reader's choose is an EXISTS on one equality more; NOT IN holds only where
/// neither side of it may be NULL.
#[test]
fn a_correlated_in_is_the_exists_it_is() {
    for (listed, exists) in [
        (
            "o.v IN (SELECT DISTINCT i.w FROM t i WHERE i.k = o.k)",
            "EXISTS (SELECT 1 FROM t i WHERE i.k = o.k AND i.w = o.v)",
        ),
        (
            "v NOT IN (SELECT i.w FROM t i WHERE i.k = o.k)",
            "NOT EXISTS (SELECT 1 FROM t i WHERE i.k = o.k AND (i.w = o.v OR i.w IS NULL OR o.v \
             IS NULL))",
        ),
    ] {
        let of = |predicate: &str| format!("SELECT id FROM t o WHERE {predicate}");
        assert_eq!(unnested(&of(listed)), unnested(&of(exists)), "{listed}");
    }
}
