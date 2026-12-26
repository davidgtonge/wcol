use super::super::{parse_query, unnest, PlanError, Written};

fn rewritten(sql: &str) -> Result<Written<'_>, PlanError> {
    let query = parse_query(sql).unwrap_or_else(|err| panic!("{sql}: {err:?}"));
    unnest(query, &[], Box::leak(Box::default()))
}

const NULL_A: &str = "MIN(CASE WHEN 0 = 1 THEN a END)";
const NULL_B: &str = "MIN(CASE WHEN 0 = 1 THEN b END)";

/// Each set is a grouped query of a UNION ALL, a key it lacks NULL but in an aggregate, GROUPING a
/// number; what the ORDER BY reads besides is a column more.
#[test]
fn each_set_is_a_query_of_a_union() {
    for (sets, union) in [
        (
            "SELECT a, b + 1 AS c, SUM(b) FROM t WHERE d > 0 GROUP BY ROLLUP (a, b) \
             ORDER BY COUNT(*), c, 1 LIMIT 3"
                .to_string(),
            format!(
                "SELECT \"#r0\" AS a, \"#r1\" AS c, \"#r2\" AS \"sum(b)\" FROM (\
                 SELECT a AS \"#r0\", b + 1 AS \"#r1\", SUM(b) AS \"#r2\", COUNT(*) AS \"#r3\" \
                 FROM t WHERE d > 0 GROUP BY a, b UNION ALL \
                 SELECT a AS \"#r0\", {NULL_B} + 1 AS \"#r1\", SUM(b) AS \"#r2\", \
                 COUNT(*) AS \"#r3\" FROM t WHERE d > 0 GROUP BY a UNION ALL \
                 SELECT {NULL_A} AS \"#r0\", {NULL_B} + 1 AS \"#r1\", SUM(b) AS \"#r2\", \
                 COUNT(*) AS \"#r3\" FROM t WHERE d > 0) \
                 ORDER BY \"#r3\", c, 1 LIMIT 3"
            ),
        ),
        (
            "SELECT GROUPING(a, b) AS g, COUNT(*) AS n FROM t GROUP BY GROUPING SETS (a, b) \
             HAVING n > GROUPING(b)"
                .to_string(),
            "SELECT \"#r0\" AS g, \"#r1\" AS n FROM (\
             SELECT 1 AS \"#r0\", COUNT(*) AS \"#r1\" FROM t GROUP BY a HAVING COUNT(*) > 1 \
             UNION ALL \
             SELECT 2 AS \"#r0\", COUNT(*) AS \"#r1\" FROM t GROUP BY b HAVING COUNT(*) > 0)"
                .to_string(),
        ),
        // A set alone needs no UNION.
        (
            "SELECT a, COUNT(*) AS n FROM t GROUP BY GROUPING SETS ((a, t.a))".to_string(),
            "SELECT \"#r0\" AS a, \"#r1\" AS n FROM \
             (SELECT a AS \"#r0\", COUNT(*) AS \"#r1\" FROM t GROUP BY a)"
                .to_string(),
        ),
        // The query it reads runs once.
        (
            "SELECT a, COUNT(*) AS n FROM (SELECT DISTINCT a, b FROM t) d GROUP BY ROLLUP (a)"
                .to_string(),
            format!(
                "WITH \"#s2\" AS (SELECT DISTINCT a, b FROM t) \
                 SELECT \"#r0\" AS a, \"#r1\" AS n FROM (\
                 SELECT a AS \"#r0\", COUNT(*) AS \"#r1\" FROM \"#s2\" d GROUP BY a UNION ALL \
                 SELECT {NULL_A} AS \"#r0\", COUNT(*) AS \"#r1\" FROM \"#s2\" d)"
            ),
        ),
    ] {
        assert_eq!(rewritten(&sets), rewritten(&union), "{sets}");
    }
}

#[test]
fn what_no_set_can_say_is_refused() {
    let refused = rewritten("SELECT GROUPING(c) FROM t GROUP BY ROLLUP (a)");
    assert!(matches!(refused, Err(PlanError::Invalid(_))), "{refused:?}");
    let refused =
        rewritten("SELECT DISTINCT RANK() OVER (ORDER BY a) AS r FROM t GROUP BY ROLLUP (a)");
    assert!(
        matches!(refused, Err(PlanError::Unsupported(_))),
        "{refused:?}"
    );
}
