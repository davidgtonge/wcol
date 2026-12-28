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
}

/// Joins past the first read a query of those before, which has what the rest reads of it. An
/// ORDER BY key that is an alias stays one; in GROUP BY it may be a column, and is refused.
#[test]
fn a_query_joined_twice_reads_the_first_join_as_a_query() {
    let exists = "EXISTS (SELECT 1 FROM t i WHERE i.k = o.k AND i.j = o.j)";
    let pairs = "(SELECT i.k AS \"#k0\", i.j AS \"#k1\" FROM t i GROUP BY i.k, i.j)";
    rewrites(
        &format!(
            "SELECT id, a + 1 AS b, (SELECT MAX(v) FROM t j WHERE j.k = o.k) AS m FROM t o WHERE c \
             = 1 AND {exists} ORDER BY b, d"
        ),
        &format!(
            "SELECT \"#j5\".\"#j6\" AS id, \"#j5\".\"#j7\" + 1 AS b, \"#j5\".\"#j8\" AS m FROM (SELECT \
             o.id AS \"#j6\", o.a AS \"#j7\", \"#s\".\"#s0.0\" AS \"#j8\", o.k AS \"#j9\", o.j AS \
             \"#j10\", o.d AS \"#j11\" FROM t o LEFT JOIN (SELECT j.k AS \"#k0\", MAX(v) AS \"#s0.0\" \
             FROM t j GROUP BY j.k) \"#s\" ON o.k = \"#s\".\"#k0\" WHERE o.c = 1) \"#j5\" SEMI JOIN \
             {pairs} \"#s1\" ON \"#j5\".\"#j9\" = \"#s1\".\"#k0\" AND \"#j5\".\"#j10\" = \
             \"#s1\".\"#k1\" ORDER BY b, \"#j5\".\"#j11\""
        ),
    );
    refuses(
        &format!("SELECT a + 1 AS b, COUNT(*) FROM t o WHERE {exists} AND NOT {exists} GROUP BY b"),
        "named without its table",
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

/// A query of a JOIN tests a set in a query of the side it tests, with that side's other conjuncts,
/// so that the set meets that table's rows before the JOIN does. A conjunct that asks a set numbered
/// later stays: its answer comes after the side is read.
#[test]
fn a_set_too_large_to_list_is_joined_to_the_side_of_a_join_it_tests() {
    let set = "SELECT u FROM t GROUP BY u";
    let on = "JOIN t p ON o.k = p.k";
    for (listed, side, rest) in [
        (
            format!("SELECT p.a FROM t o {on} WHERE o.a = 1 AND p.b = 2 AND o.u IN ({set})"),
            format!(
                "SELECT o.k AS k, o.u AS u, o.a AS a FROM t o WHERE o.a = 1 AND o.u IN ({set})"
            ),
            "p.b = 2",
        ),
        (
            format!("SELECT p.a FROM t o {on} WHERE o.u IN ({set}) AND o.a IN (SELECT k FROM t)"),
            format!("SELECT o.k AS k, o.u AS u, o.a AS a FROM t o WHERE o.u IN ({set})"),
            "o.a IN (SELECT k FROM t)",
        ),
    ] {
        let read = unnested(&listed).expect("parses");
        let joined = set_joined(&read, 0).expect(&listed);
        let super::Source::Join(join) = &joined.from.source else {
            panic!("{joined:?}");
        };
        let super::Source::Nested { id: 1, query, .. } = &join.left.source else {
            panic!("{join:?}");
        };
        let mut query = (**query).clone();
        query
            .select
            .sort_by_key(|item| item.alias.map(|name| name.0));
        let mut alone = unnested(&side).expect("parses");
        alone
            .select
            .sort_by_key(|item| item.alias.map(|name| name.0));
        assert_eq!(Some(query), set_joined(&alone, 0), "{listed}");
        let rest = format!("SELECT p.a FROM t o {on} WHERE {rest}");
        let mut rest = unnested(&rest).unwrap();
        for (id, _) in super::nested_mut(&mut rest) {
            id.into_iter().for_each(|id| *id = 2);
        }
        assert_eq!(joined.where_, rest.where_, "{listed}");
    }
    for refused in [
        // The JOIN gives rows with `o`'s columns NULL, which the test must see.
        "SELECT p.a FROM t p LEFT JOIN t o ON o.k = p.k WHERE o.u IN (SELECT u FROM t)",
        // Both sides are tested.
        "SELECT p.a FROM t o JOIN t p ON o.k = p.k WHERE o.u + p.u IN (SELECT u FROM t)",
    ] {
        let read = unnested(refused).expect("parses");
        assert_eq!(set_joined(&read, 0), None, "{refused}");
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
