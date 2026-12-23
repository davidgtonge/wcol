use super::{excluded, set_joined};
use crate::plan::sql_parser::unnest::tests::{refuses, rewrites, unnested};

/// Rows have a value each, of the groups they find: a COUNT of 0 where they find none. Two
/// subqueries on one key are columns of one grouping.
#[test]
fn a_row_query_s_subqueries_are_columns_of_one_left_join() {
    rewrites(
        "SELECT o.id, (SELECT COUNT(*) FROM t i WHERE i.k = o.k AND i.a = 1) AS n FROM t o WHERE \
         o.b > (SELECT MAX(v) - COUNT(v) FROM t j WHERE o.k = j.k)",
        "SELECT o.id, coalesce(\"#s0.0\", 0) AS n FROM t o LEFT JOIN (SELECT k AS \"#k0\", \
         COUNT(CASE WHEN a = 1 THEN 1 END) AS \"#s0.0\", MAX(v) AS \"#s1.0\", COUNT(v) AS \
         \"#s1.1\" FROM t GROUP BY k) \"#s\" ON o.k = \"#s\".\"#k0\" WHERE o.b > \"#s1.0\" - \
         coalesce(\"#s1.1\", 0)",
    );
    refuses(
        "SELECT (SELECT COUNT(*) FROM t i WHERE i.k = o.k), (SELECT COUNT(*) FROM t i WHERE i.j \
         = o.j) FROM t o",
        "on several keys",
    );
}

/// A subquery on some of the groups' keys is joined to them. Where they are few, it groups the
/// rows of theirs alone.
#[test]
fn a_subquery_on_part_of_its_reader_s_keys_groups_the_rows_of_those_it_reads() {
    let groups = "(SELECT k, j, COUNT(*) AS n FROM t GROUP BY k, j ORDER BY n DESC LIMIT 5) o";
    rewrites(
        &format!("SELECT o.j, (SELECT AVG(v) FROM t i WHERE i.k = o.k) AS a FROM {groups}"),
        &format!(
            "SELECT o.j, \"#s0.0\" AS a FROM {groups} LEFT JOIN (SELECT i.k AS \"#k0\", AVG(v) AS \
             \"#s0.0\" FROM t i WHERE i.k IN (SELECT o.k FROM {groups}) GROUP BY i.k) \"#s\" ON \
             o.k = \"#s\".\"#k0\""
        ),
    );
}

/// A subquery of groups, all of whose keys it is correlated on or equates with a constant, reads
/// one at most, which is the MAX of itself.
#[test]
fn a_subquery_that_finds_at_most_one_group_is_its_value() {
    let with = "WITH r AS (SELECT k, j, SUM(v) AS s FROM t GROUP BY k, j)";
    rewrites(
        &format!(
            "{with} SELECT a.k, (SELECT b.s FROM r b WHERE b.k = a.k AND b.j = 1) AS s FROM r a \
             WHERE a.j = 0"
        ),
        &format!(
            "{with} SELECT a.k, \"#s0.0\" AS s FROM r a LEFT JOIN (SELECT b.k AS \"#k0\", \
             MAX(b.s) AS \"#s0.0\" FROM r b WHERE b.j = 1 GROUP BY b.k) \"#s\" ON a.k = \
             \"#s\".\"#k0\" WHERE a.j = 0"
        ),
    );
    refuses(
        &format!("{with} SELECT (SELECT b.s FROM r b WHERE b.k = a.k) AS s FROM r a"),
        "may give more than one row",
    );
}

#[test]
fn an_exists_on_several_columns_is_a_semi_join_of_their_distinct_values() {
    rewrites(
        "SELECT id FROM t o WHERE o.a = 1 AND EXISTS (SELECT 1 FROM t i WHERE i.k = o.k AND i.j = \
         o.j AND i.b = 2)",
        "SELECT id FROM t o SEMI JOIN (SELECT i.k AS \"#k0\", i.j AS \"#k1\" FROM t i WHERE i.b = \
         2 GROUP BY i.k, i.j) \"#s\" ON o.k = \"#s\".\"#k0\" AND o.j = \"#s\".\"#k1\" WHERE o.a = 1",
    );
    // What else its rows must pass with a row of the reader's is in the ON.
    rewrites(
        "SELECT id FROM t o WHERE NOT EXISTS (SELECT 1 FROM t i WHERE i.k = o.k AND i.d < o.d AND \
         i.v >= o.v + i.k)",
        "SELECT id FROM t o ANTI JOIN (SELECT i.k AS \"#k0\", i.d AS \"#k1\", i.v AS \"#k2\" FROM \
         t i GROUP BY i.k, i.d, i.v) \"#s\" ON o.k = \"#s\".\"#k0\" AND \"#s\".\"#k1\" < o.d AND \
         \"#s\".\"#k2\" >= o.v + \"#s\".\"#k0\"",
    );
    let on = "SELECT 1 FROM t i WHERE i.k = o.k AND i.j = o.j";
    refuses(
        &format!("SELECT id FROM t o WHERE EXISTS ({on}) AND NOT EXISTS ({on} AND i.a = 1)"),
        "several EXISTS",
    );
}

/// NOT IN of a set too large to list holds of no NULL; as NOT EXISTS is written, it does.
#[test]
fn a_set_too_large_to_list_is_joined() {
    let set = "SELECT u FROM t WHERE b = 1";
    let table = format!("({set}) AS \"#s\" (\"#v\") ON");
    for (listed, expected) in [
        (
            format!("SELECT k FROM t WHERE a = 1 AND u IN ({set})"),
            format!("SELECT k FROM t t SEMI JOIN {table} u = \"#s\".\"#v\" WHERE a = 1"),
        ),
        (
            format!("SELECT k FROM t o WHERE u NOT IN ({set}) AND a = 1"),
            format!(
                "SELECT k FROM t o ANTI JOIN {table} u = \"#s\".\"#v\" WHERE a = 1 AND u IS NOT NULL"
            ),
        ),
        (
            format!("SELECT k FROM t o WHERE u IS NULL OR u NOT IN ({set})"),
            format!("SELECT k FROM t o ANTI JOIN {table} u = \"#s\".\"#v\""),
        ),
    ] {
        let mut expected = unnested(&expected).expect("parses");
        let super::Source::Join(join) = &mut expected.from.source else {
            panic!("{expected:?}");
        };
        let super::Source::Nested { query, .. } = &mut join.right.source else {
            panic!("{join:?}");
        };
        query.distinct = true;
        let read = unnested(&listed).expect("parses");
        assert_eq!(set_joined(&read, 0), Some(expected.clone()), "{listed}");
        assert_eq!(excluded(&expected, 0), listed.contains("NOT IN"));
    }
}

/// A test in a condition that is no conjunct asks whether a LEFT JOIN found the value, once.
#[test]
fn a_set_tested_within_a_condition_is_left_joined() {
    let rows = "SELECT u AS w FROM t GROUP BY u HAVING COUNT(*) > 1";
    let on = format!("LEFT JOIN ({rows}) AS \"#s\" (\"#v\") ON u = \"#s\".\"#v\"");
    for (listed, expected) in [
        (
            format!("SELECT SUM(CASE WHEN u IN ({rows}) AND a = 1 THEN 1 ELSE 0 END) AS n FROM t"),
            format!("SELECT SUM(CASE WHEN \"#s\".\"#v\" IS NOT NULL AND a = 1 THEN 1 ELSE 0 END) AS n FROM t t {on}"),
        ),
        (
            format!("SELECT k FROM t o WHERE a = 1 OR u IN ({rows})"),
            format!("SELECT k FROM t o {on} WHERE a = 1 OR \"#s\".\"#v\" IS NOT NULL"),
        ),
        (
            format!("SELECT CASE WHEN u NOT IN ({rows}) THEN 1 END AS n FROM t"),
            format!("SELECT CASE WHEN u IS NOT NULL AND \"#s\".\"#v\" IS NULL THEN 1 END AS n FROM t t {on}"),
        ),
    ] {
        let expected = unnested(&expected).expect("parses");
        let read = unnested(&listed).expect("parses");
        assert_eq!(set_joined(&read, 0), Some(expected.clone()), "{listed}");
        assert_eq!(excluded(&expected, 0), listed.contains("NOT IN"));
    }
    for elsewhere in [
        "SELECT CASE WHEN NOT (u IN (SELECT u FROM t)) THEN 1 END AS n FROM t",
        "SELECT CASE WHEN u IN (SELECT u FROM t GROUP BY u, k) THEN 1 END AS n FROM t",
        "SELECT CASE WHEN u IN (SELECT u FROM t LIMIT 9) THEN 1 END AS n FROM t",
        "SELECT CASE WHEN o.u IN (SELECT u FROM t) THEN 1 END AS n FROM t o JOIN t p ON o.k = p.k",
    ] {
        let read = unnested(elsewhere).expect("parses");
        assert_eq!(set_joined(&read, 0), None, "{elsewhere}");
    }
}
