use super::super::{parse_query, unnest, Written};

fn rewritten(sql: &str) -> Written<'_> {
    let query = parse_query(sql).unwrap_or_else(|err| panic!("{sql}: {err:?}"));
    unnest(query, &[], Box::leak(Box::default())).unwrap_or_else(|err| panic!("{sql}: {err:?}"))
}

fn unions(query: &Written<'_>) -> usize {
    format!("{query:?}").matches("UnionAll").count()
}

/// Each value has a grouping, with what is counted of its different values, and the other
/// aggregates one more, all of them brought together by the keys.
#[test]
fn quantiles_of_several_values_are_a_union_of_a_grouping_each() {
    for (query, union) in [
        (
            "SELECT a, MEDIAN(b) AS m, COUNT(DISTINCT c) AS n FROM t WHERE d > 0 GROUP BY a \
             HAVING MEDIAN(b) > 1 ORDER BY n LIMIT 3",
            "SELECT a AS a, MAX(m) AS m, MAX(n) AS n FROM (\
             SELECT a, MEDIAN(b) AS m, NULL AS n FROM t WHERE d > 0 GROUP BY a UNION ALL \
             SELECT a, NULL AS m, COUNT(DISTINCT c) AS n FROM t WHERE d > 0 GROUP BY a) \
             GROUP BY a HAVING MAX(m) > 1 ORDER BY n LIMIT 3",
        ),
        (
            "SELECT MEDIAN(b) AS m, QUANTILE_DISC(b, 0.9) AS q, COUNT(DISTINCT b) AS n, \
             MEDIAN(c) AS o, MIN(c) AS l FROM t",
            "SELECT MAX(m) AS m, MAX(q) AS q, MAX(n) AS n, MAX(o) AS o, MIN(l) AS l FROM (\
             SELECT MEDIAN(b) AS m, QUANTILE_DISC(b, 0.9) AS q, COUNT(DISTINCT b) AS n, \
             NULL AS o, NULL AS l FROM t UNION ALL \
             SELECT NULL AS m, NULL AS q, NULL AS n, MEDIAN(c) AS o, NULL AS l FROM t UNION ALL \
             SELECT NULL AS m, NULL AS q, NULL AS n, NULL AS o, MIN(c) AS l FROM t)",
        ),
    ] {
        assert_eq!(rewritten(query), rewritten(union), "{query}");
    }
}

/// One value's quantiles, with aggregates that its counted groups have too, are of one grouping.
/// So are those of a join, here or in what the query reads, and beside a subquery, which each
/// grouping would run again.
#[test]
fn one_grouping_has_what_it_can_and_what_would_run_twice() {
    for query in [
        "SELECT a, MEDIAN(b), QUANTILE_CONT(b, 0.9), COUNT(DISTINCT b), COUNT(DISTINCT a), SUM(c), \
         AVG(c), COUNT(*) FROM t GROUP BY a",
        "SELECT MEDIAN(t.b), MEDIAN(u.c) FROM t JOIN u ON t.a = u.a",
        "WITH j AS (SELECT t.b, u.c FROM t JOIN u ON t.a = u.a), k AS (SELECT b, c FROM j) \
         SELECT MEDIAN(b), MEDIAN(c) FROM k",
        "SELECT MEDIAN(b), MEDIAN(c) FROM t WHERE a > (SELECT MAX(a) FROM u)",
    ] {
        assert_eq!(unions(&rewritten(query)), 0, "{query}");
    }
}

/// What a grouping reads of a nested query, one step runs: its groups, or a join's.
#[test]
fn a_query_that_several_groupings_read_runs_once() {
    for query in [
        "SELECT MEDIAN(b), MEDIAN(c) FROM (SELECT DISTINCT b, c FROM t) d",
        "SELECT MEDIAN(b), MEDIAN(c) FROM (SELECT t.b, SUM(u.c) AS c FROM t JOIN u ON t.a = u.a \
         GROUP BY t.b) d",
        "SELECT MEDIAN(b), MEDIAN(c) FROM (SELECT t.b, u.c FROM t JOIN u ON t.a = u.a LIMIT 9) d",
    ] {
        let query = rewritten(query);
        assert_eq!((unions(&query), query.from.with.len()), (1, 1), "{query:?}");
    }
}
