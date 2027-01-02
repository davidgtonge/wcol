use super::super::plan::output_name;
use super::super::walk::nested;
use super::super::{
    parse_query, unnest, Expr, Ident, Join, Joined, KeyKind, Name, PlanError, SelectItem,
    SetOpKind, Source, TableShape, Written,
};
use wcol_data::catalog::PhysicalType;

/// `sql` of a table `t`, parsed and rewritten, no name a rewrite makes up among its result's
/// columns.
pub fn unnested(sql: &str) -> Result<Written<'_>, PlanError> {
    let names = Box::leak(Box::default());
    let table = TableShape {
        name: "t",
        columns: vec!["k", "f", "s"],
        #[cfg(feature = "trino")]
        alike: Vec::new(),
        key: Box::new(|at| [Some(KeyKind::Integer), None, Some(KeyKind::Text)][at]),
        stored: vec![
            PhysicalType::Int64,
            PhysicalType::Double,
            PhysicalType::ByteArray,
        ],
        rows: 1,
        values: Box::new(|_| None),
    };
    let query = unnest(parse_query(sql).expect("parses"), &[table], names)?;
    for SelectItem { expr, alias } in &query.select {
        let name = alias.map_or_else(|| output_name(expr), |alias| alias.0.to_string());
        assert!(!name.contains('#'), "{sql}: a column named {name}");
    }
    Ok(query)
}

/// Whether `sql` rewrites to what `expected` parses to, its nested queries numbered alike.
pub fn rewrites(sql: &str, expected: &str) {
    let expected = parse_query(expected).expect("expected parses");
    assert_eq!(unnested(sql).expect("rewrites"), expected, "{sql}");
}

/// Whether `sql`'s JOIN is fused.
fn fuses(sql: &str) -> bool {
    let query = unnested(sql).expect("rewrites");
    !matches!(query.from.source, Source::Join(_))
}

/// Whether `sql` is refused, naming `construct`.
pub fn refuses(sql: &str, construct: &str) {
    match unnested(sql) {
        Err(PlanError::Unsupported(message)) => assert!(message.contains(construct), "{message}"),
        other => panic!("{sql}: {other:?}"),
    }
}

#[test]
fn leaves_queries_it_does_not_rewrite_as_parsed() {
    let sqls = [
        "SELECT a, COUNT(*) FROM t WHERE b IN (SELECT b FROM t WHERE c = 1) GROUP BY a",
        "WITH s AS (SELECT a FROM t), u AS (SELECT a FROM s) SELECT (SELECT MAX(a) FROM u), \
         a FROM (SELECT a FROM s WHERE a > (SELECT MIN(a) FROM t)) x WHERE a IN (SELECT a FROM \
         s) ORDER BY (SELECT MAX(b) FROM t)",
        // An INNER JOIN it does not fuse, which a hash join runs.
        "SELECT a.k FROM (SELECT k FROM t GROUP BY k) a JOIN (SELECT j FROM t GROUP BY j) b ON \
         a.k = b.j",
        // LEFT JOINs it does not fuse: COUNT(DISTINCT) of no row is 0, and of a NULL key's
        // group no aggregate gives NULL; a right side with a HAVING, which would drop the left
        // side's groups.
        "SELECT l.k, r.d FROM (SELECT k FROM t GROUP BY k) l LEFT JOIN (SELECT k, \
         COUNT(DISTINCT u) AS d FROM t GROUP BY k) r ON r.k = l.k",
        "SELECT l.k FROM (SELECT k FROM t GROUP BY k) l LEFT JOIN (SELECT k FROM t WHERE a = 1 \
         GROUP BY k HAVING COUNT(*) > 1) r ON l.k = r.k",
        // SEMI and ANTI JOINs, never fused.
        "SELECT l.k FROM (SELECT k FROM t GROUP BY k) l SEMI JOIN (SELECT k FROM t GROUP BY k) \
         r ON l.k = r.k",
        "SELECT l.k FROM (SELECT k FROM t GROUP BY k) l ANTI JOIN (SELECT k FROM t GROUP BY k) \
         r ON l.k = r.k",
    ];
    for sql in sqls {
        rewrites(sql, sql);
    }
}

#[test]
fn drops_a_with_query_no_longer_read() {
    rewrites(
        "WITH s AS (SELECT a FROM t), u AS (SELECT a FROM s) SELECT a FROM t",
        "SELECT a FROM t",
    );
}

#[test]
fn fuses_intersect_and_except_matching_null_keys() {
    let (both, absent) = (
        "COUNT(CASE WHEN a = 1 THEN 1 END) > 0 AND COUNT(CASE WHEN b = 1 THEN 1 END) > 0",
        "COUNT(CASE WHEN a = 1 THEN 1 END) > 0 AND NOT (COUNT(CASE WHEN b = 1 THEN 1 END) > 0)",
    );
    for (op, having) in [("INTERSECT", both), ("EXCEPT", absent)] {
        rewrites(
            &format!(
                "SELECT k FROM t WHERE c = 0 AND a = 1 GROUP BY k {op} SELECT k FROM t WHERE \
                 c = 0 AND b = 1 GROUP BY k ORDER BY k LIMIT 5"
            ),
            &format!(
                "SELECT k FROM t WHERE c = 0 AND (a = 1 OR b = 1) GROUP BY k HAVING {having} \
                 ORDER BY k LIMIT 5"
            ),
        );
    }
}

/// Rows count once each, so a query of them is as good as their groups.
#[test]
fn fuses_a_set_operation_of_rows_of_one_table() {
    rewrites(
        "SELECT k, v + 1 FROM t WHERE a = 1 EXCEPT (SELECT DISTINCT k, v + 1 FROM t WHERE b = 1 \
         ORDER BY k)",
        "SELECT k, v + 1 FROM t WHERE a = 1 OR b = 1 GROUP BY k, v + 1 HAVING COUNT(CASE WHEN a = 1 \
         THEN 1 END) > 0 AND NOT (COUNT(CASE WHEN b = 1 THEN 1 END) > 0)",
    );
}

/// Queries that do not fuse are read as one table, each row beside its side: of two columns; one
/// cut; one grouped by position; one kept where absent whose HAVING may be NULL, which NOT would
/// not keep.
#[test]
fn groups_the_rows_of_an_intersect_or_except_by_their_sides() {
    let both = "MIN(\"#side\") = 0 AND MAX(\"#side\") = 1";
    let left_alone = "MAX(\"#side\") = 0";
    for (left, op, right, having, sides) in [
        (
            "SELECT a AS k FROM t",
            "INTERSECT",
            "SELECT b FROM t",
            both,
            [
                "SELECT DISTINCT a AS k, 0 AS \"#side\" FROM t",
                "SELECT DISTINCT b, 1 AS \"#side\" FROM t",
            ],
        ),
        (
            "(SELECT k FROM t ORDER BY a LIMIT 5)",
            "INTERSECT",
            "SELECT k FROM t GROUP BY 1",
            both,
            [
                "SELECT k, 0 AS \"#side\" FROM t ORDER BY a LIMIT 5",
                "SELECT k, 1 AS \"#side\" FROM t GROUP BY 1, 2",
            ],
        ),
        (
            "SELECT k FROM t GROUP BY k",
            "EXCEPT",
            "SELECT k FROM t WHERE a = 2 GROUP BY k HAVING SUM(v) > 1",
            left_alone,
            [
                "SELECT k, 0 AS \"#side\" FROM t GROUP BY k, 2",
                "SELECT k, 1 AS \"#side\" FROM t WHERE a = 2 GROUP BY k, 2 HAVING SUM(v) > 1",
            ],
        ),
    ] {
        let sql = format!("{left} {op} {right} ORDER BY k LIMIT 3");
        let mut found = unnested(&sql).expect("rewrites");
        let read = Source::Named(Ident("sides"));
        let Source::SetOp(set_op) = std::mem::replace(&mut found.from.source, read) else {
            panic!("{sql} reads no set operation");
        };
        assert_eq!(set_op.op, SetOpKind::UnionAll, "{sql}");
        let reader = format!("SELECT k FROM sides GROUP BY k HAVING {having} ORDER BY k LIMIT 3");
        assert_eq!(found, parse_query(&reader).expect("parses"), "{sql}");
        let operands = set_op.operands.into_iter().map(|operand| *operand.query);
        let sides = sides.map(|side| parse_query(side).expect("parses"));
        assert_eq!(operands.collect::<Vec<_>>(), sides, "{sql}");
    }
}

#[test]
fn fuses_a_set_operation_of_with_queries_and_their_having() {
    rewrites(
        "WITH m AS (SELECT k FROM t WHERE a = 1 GROUP BY k HAVING COUNT(*) >= 3), d AS (SELECT \
         k FROM t WHERE a = 0 GROUP BY k) SELECT COUNT(*) FROM (SELECT k FROM m EXCEPT SELECT \
         k FROM d) x",
        "SELECT COUNT(*) FROM (SELECT k FROM t WHERE a = 1 OR a = 0 GROUP BY k HAVING \
         COUNT(CASE WHEN a = 1 THEN 1 END) > 0 AND COUNT(CASE WHEN a = 1 THEN 1 END) >= 3 AND \
         NOT (COUNT(CASE WHEN a = 0 THEN 1 END) > 0)) x",
    );
}

#[test]
fn fuses_a_join_of_grouped_queries_unmatched_on_null_keys() {
    rewrites(
        "WITH l AS (SELECT k, COUNT(*) AS c, SUM(v) AS s FROM t WHERE a = 1 GROUP BY k), r AS \
         (SELECT k, MIN(v) AS m FROM t WHERE a = 2 GROUP BY k) SELECT l.k, c, r.m, c + 1 AS d \
         FROM l JOIN r ON l.k = r.k ORDER BY d, k",
        "SELECT \"#0\" AS k, \"#1\" AS c, \"#4\" AS m, \"#1\" + 1 AS d FROM (SELECT k AS \"#0\", \
         COUNT(CASE WHEN a = 1 THEN 1 END) AS \"#1\", SUM(CASE WHEN a = 1 THEN v END) AS \
         \"#2\", k AS \"#3\", MIN(CASE WHEN a = 2 THEN v END) AS \"#4\" FROM t WHERE (a = 1 OR \
         a = 2) AND k IS NOT NULL GROUP BY k HAVING COUNT(CASE WHEN a = 1 THEN 1 END) > 0 AND \
         COUNT(CASE WHEN a = 2 THEN 1 END) > 0) ORDER BY d, k",
    );
}

#[test]
fn fuses_two_distinct_counts() {
    rewrites(
        "SELECT l.k, l.d, r.d AS e FROM (SELECT k, COUNT(DISTINCT u) AS d FROM t GROUP BY k) l \
         JOIN (SELECT k, COUNT(DISTINCT v) AS d FROM t GROUP BY k) r ON l.k = r.k",
        "SELECT \"#0\" AS k, \"#1\" AS d, \"#3\" AS e FROM (SELECT k AS \"#0\", COUNT(DISTINCT u) \
         AS \"#1\", k AS \"#2\", COUNT(DISTINCT v) AS \"#3\" FROM t WHERE k IS NOT NULL GROUP BY \
         k)",
    );
}

#[test]
fn a_left_join_gives_null_not_zero_counts_where_the_right_side_is_absent() {
    rewrites(
        "SELECT l.k, l.c, r.c AS rc FROM (SELECT k, COUNT(*) AS c FROM t GROUP BY k) l LEFT \
         JOIN (SELECT k, COUNT(*) AS c FROM t GROUP BY k) r ON r.k = l.k",
        "SELECT \"#0\" AS k, \"#1\" AS c, \"#3\" AS rc FROM (SELECT k AS \"#0\", COUNT(*) AS \
         \"#1\", k AS \"#2\", SUM(CASE WHEN k IS NOT NULL THEN 1 END) AS \"#3\" FROM t GROUP \
         BY k)",
    );
}

#[test]
fn a_left_join_gives_what_is_null_where_the_right_side_is_absent() {
    let read = |select: &str| {
        format!(
            "SELECT {select} FROM (SELECT k FROM t WHERE a = 1 GROUP BY k) l LEFT JOIN (SELECT k, \
             COUNT(DISTINCT u) AS d, COALESCE(SUM(v), 0) AS z, round(COUNT(u) + SUM(v), 1) AS s \
             FROM t WHERE b = 1 GROUP BY k) r ON r.k = l.k"
        )
    };
    assert!(fuses(&read("l.k, r.s, COALESCE(s, 0) AS o")));
    assert!(fuses(&read("l.k + 1, COALESCE(r.s, 0)")));
    // A key is the left side's; a count of no row is 0, and so is this COALESCE: a hash join
    // gives them.
    for column in [
        "r.k",
        "r.d",
        "r.z",
        "l.k, MAX(z)",
        "CASE WHEN r.k IS NULL THEN 1 END",
    ] {
        rewrites(&read(column), &read(column));
    }
    // Each group of the left is one of the right, but for a NULL key's, whose key is NULL.
    let matched = "SELECT r.k FROM (SELECT k FROM t WHERE a = 1 AND b = 1 GROUP BY k) l LEFT JOIN \
                   (SELECT k FROM t WHERE b = 1 GROUP BY k) r ON r.k = l.k";
    assert!(fuses(matched));
}

#[test]
fn fuses_exists_on_the_keys_the_outer_query_groups_by() {
    rewrites(
        "SELECT h.k, COUNT(*) AS n, COUNT(DISTINCT h.u) FROM t h WHERE h.a = 1 AND NOT EXISTS \
         (SELECT 1 FROM t e WHERE e.k = h.k AND e.b <> 0) GROUP BY h.k ORDER BY n DESC LIMIT 3",
        "SELECT k, COUNT(CASE WHEN a = 1 THEN 1 END) AS n, COUNT(DISTINCT CASE WHEN a = 1 THEN \
         u END) FROM t WHERE a = 1 OR b <> 0 AND k IS NOT NULL GROUP BY k HAVING COUNT(CASE \
         WHEN a = 1 THEN 1 END) > 0 AND NOT (COUNT(CASE WHEN b <> 0 AND k IS NOT NULL THEN 1 \
         END) > 0) ORDER BY n DESC LIMIT 3",
    );
}

#[test]
fn fuses_exists_of_a_grouped_query_the_outer_query_reads() {
    rewrites(
        "WITH n AS (SELECT k, COUNT(*) AS c FROM t GROUP BY k HAVING COUNT(*) >= 5), g AS \
         (SELECT k FROM t WHERE a = 1 GROUP BY k) SELECT n.k, n.c FROM n WHERE EXISTS (SELECT \
         1 FROM g WHERE g.k = n.k) ORDER BY n.c",
        "SELECT n.k, n.c FROM (SELECT k, COUNT(*) AS c FROM t WHERE k IS NOT NULL GROUP BY k \
         HAVING COUNT(*) >= 5 AND COUNT(CASE WHEN a = 1 THEN 1 END) > 0) n ORDER BY n.c",
    );
}

/// Where the outer query groups by other columns than the EXISTS is on, and where the grouped
/// query it reads is a DISTINCT, which groups by what it selects.
#[test]
fn fuses_exists_with_the_grouped_query_a_grouped_query_reads() {
    let having = "HAVING COUNT(CASE WHEN a = 1 THEN 1 END) > 0 AND NOT (COUNT(CASE WHEN b = 1 AND \
                  j IS NOT NULL AND k IS NOT NULL THEN 1 END) > 0)";
    rewrites(
        "WITH s AS (SELECT DISTINCT j, k FROM t WHERE a = 1) SELECT j, COUNT(*) FROM s WHERE NOT \
         EXISTS (SELECT 1 FROM t WHERE t.k = s.k AND t.j = s.j AND b = 1) GROUP BY j",
        &format!(
            "SELECT j, COUNT(*) FROM (SELECT j, k FROM t WHERE a = 1 OR (b = 1 AND j IS NOT NULL \
             AND k IS NOT NULL) GROUP BY j, k {having}) s GROUP BY j"
        ),
    );
}

#[test]
fn fuses_in_of_the_outer_query_s_one_key() {
    rewrites(
        "SELECT h.k, COUNT(*) AS c FROM t h WHERE h.k IN (SELECT k FROM t WHERE a = 1 GROUP BY \
         k INTERSECT SELECT k FROM t WHERE a = 0 GROUP BY k) GROUP BY h.k",
        "SELECT k, COUNT(*) AS c FROM t WHERE k IS NOT NULL GROUP BY k HAVING COUNT(CASE WHEN \
         a = 1 OR a = 0 THEN 1 END) > 0 AND COUNT(CASE WHEN (a = 1 OR a = 0) AND a = 1 THEN 1 \
         END) > 0 AND COUNT(CASE WHEN (a = 1 OR a = 0) AND a = 0 THEN 1 END) > 0",
    );
}

#[test]
fn a_key_of_a_step_that_may_be_null_is_one_key() {
    let key = "CASE WHEN a > 0 THEN a END";
    rewrites(
        &format!(
            "SELECT {key} AS k FROM t WHERE b = 1 GROUP BY {key} INTERSECT SELECT {key} AS k FROM \
             t WHERE b = 2 GROUP BY {key}"
        ),
        &format!(
            "SELECT {key} AS k FROM t WHERE b = 1 OR b = 2 GROUP BY {key} HAVING COUNT(CASE \
             WHEN b = 1 THEN 1 END) > 0 AND COUNT(CASE WHEN b = 2 THEN 1 END) > 0"
        ),
    );
}

#[test]
fn filters_an_aggregate_of_case_in_one_case() {
    rewrites(
        "SELECT k, SUM(CASE WHEN v > 0 THEN u END) AS s FROM t WHERE a = 1 AND EXISTS (SELECT 1 \
         FROM t e WHERE e.k = t.k AND e.a = 2) GROUP BY k",
        "SELECT k, SUM(CASE WHEN a = 1 AND v > 0 THEN u END) AS s FROM t WHERE (a = 1 OR a = 2) \
         AND k IS NOT NULL GROUP BY k HAVING COUNT(CASE WHEN a = 1 THEN 1 END) > 0 AND \
         COUNT(CASE WHEN a = 2 THEN 1 END) > 0",
    );
}

/// A part that a group must have rows of keeps no group whose keys fail its filter, so that every
/// part reads only the rows of those that pass; one a group must not have rows of says nothing of
/// the rest.
#[test]
fn a_filter_on_the_keys_of_a_part_that_must_match_is_the_fused_querys() {
    rewrites(
        "SELECT h.k, SUM(h.v) FROM t h WHERE h.k IN (SELECT k FROM t WHERE k <> '' AND a = 1 GROUP \
         BY k) GROUP BY h.k",
        "SELECT k, SUM(v) FROM t WHERE k <> '' AND k IS NOT NULL GROUP BY k HAVING COUNT(CASE \
         WHEN a = 1 THEN 1 END) > 0",
    );
    rewrites(
        "SELECT k FROM t WHERE a = 1 GROUP BY k EXCEPT SELECT k FROM t WHERE k <> '' GROUP BY k",
        "SELECT k FROM t WHERE a = 1 OR k <> '' GROUP BY k HAVING COUNT(CASE WHEN a = 1 THEN 1 \
         END) > 0 AND NOT (COUNT(CASE WHEN k <> '' THEN 1 END) > 0)",
    );
}

/// Fused, a query that holds each value of its groups would hold those of every group. One is
/// fused still with a set that keeps every group of it, and by a key no join takes, as a float.
#[test]
fn counts_distinct_values_only_of_the_groups_a_set_keeps() {
    let read = |key: &str, value: &str, set: &str| {
        format!(
            "SELECT {key}, {value} AS d FROM t WHERE b = 1 AND {key} IN (SELECT {key} FROM t \
             WHERE {set} GROUP BY {key}) GROUP BY {key}"
        )
    };
    let (some, every) = ("a = 1", "b = 1 AND k > 0");
    let apart = |sql: &str| !nested(&unnested(sql).expect("rewrites")).is_empty();
    for value in ["COUNT(DISTINCT u)", "MEDIAN(u)"] {
        assert!(apart(&read("k", value, some)), "{value}");
    }
    assert!(!apart(&read("k", "COUNT(DISTINCT u)", every)));
    assert!(!apart(&read("f", "COUNT(DISTINCT u)", some)));
    assert!(!apart(&read("k", "COUNT(u)", some)));
    let hidden = "WITH t AS (SELECT f AS k, u, a FROM v) SELECT k, COUNT(DISTINCT u) FROM t \
                  WHERE k IN (SELECT k FROM t WHERE a = 1 GROUP BY k) GROUP BY k";
    let query = unnested(hidden).expect("rewrites");
    assert_eq!(nested(&query).len(), 1, "but for the WITH query");
}

/// A conjunct of the WHERE is a join's, as any other EXISTS is not: how many rows it has, as the
/// query that counts them is written.
#[test]
fn an_exists_that_is_a_value_counts_its_rows() {
    let rows = "FROM t i WHERE i.k = s.k AND i.f = 2";
    let from = "FROM (SELECT k, COUNT(*) AS c FROM t GROUP BY k ORDER BY c DESC LIMIT 5) s";
    for (written, counted) in [
        (
            "SELECT s.k, CASE WHEN EXISTS (SELECT 1 {rows} ORDER BY i.f LIMIT 3) THEN 1 END AS e {from}",
            "SELECT s.k, CASE WHEN (SELECT COUNT(*) {rows}) > 0 THEN 1 END AS e {from}",
        ),
        (
            "SELECT s.k {from} WHERE s.c > 9 OR NOT EXISTS (SELECT i.f {rows})",
            "SELECT s.k {from} WHERE s.c > 9 OR (SELECT COUNT(*) {rows}) = 0",
        ),
    ] {
        let of = |sql: &str| sql.replace("{rows}", rows).replace("{from}", from);
        let (written, counted) = (of(written), of(counted));
        assert_eq!(unnested(&written), unnested(&counted), "{written}");
    }
    for refused in [
        "SELECT MAX(i.f) FROM t i WHERE i.k = s.k",
        "SELECT i.f FROM t i WHERE i.k = s.k LIMIT 0",
        "SELECT i.f FROM t i WHERE i.k > s.k",
    ] {
        let sql = format!("SELECT s.k {from} WHERE s.c > 9 OR EXISTS ({refused})");
        assert!(
            matches!(unnested(&sql), Err(PlanError::Unsupported(_))),
            "{sql}"
        );
    }
}

#[test]
fn rewrites_exists_as_in_of_the_keys_both_sides_have() {
    rewrites(
        "SELECT a, COUNT(*) FROM t h WHERE h.b = 1 AND EXISTS (SELECT 1 FROM t i WHERE i.k = h.k \
         AND i.c = 2) GROUP BY a",
        "SELECT a, COUNT(*) FROM t h WHERE h.b = 1 AND h.k IN (SELECT k FROM t WHERE (b = 1 OR \
         c = 2) AND k IS NOT NULL GROUP BY k HAVING COUNT(CASE WHEN b = 1 THEN 1 END) > 0 AND \
         COUNT(CASE WHEN c = 2 THEN 1 END) > 0) GROUP BY a",
    );
}

#[test]
fn rewrites_not_exists_as_not_in_keeping_a_null_key() {
    let with = "WITH s AS (SELECT k, COUNT(*) AS c FROM t GROUP BY k ORDER BY c DESC LIMIT 5)";
    rewrites(
        &format!(
            "{with} SELECT s.k FROM s WHERE NOT EXISTS (SELECT 1 FROM t i WHERE i.k = s.k AND \
             i.a = 2 LIMIT 1)"
        ),
        &format!(
            "{with} SELECT s.k FROM s WHERE s.k IS NULL OR s.k NOT IN (SELECT i.k FROM t i \
             WHERE i.a = 2 AND i.k IS NOT NULL GROUP BY i.k)"
        ),
    );
}

#[test]
fn rewrites_a_join_to_a_query_of_one_key_as_in() {
    let with = "WITH d AS (SELECT k AS u FROM t WHERE a = 1 GROUP BY k HAVING COUNT(*) > 2)";
    rewrites(
        &format!(
            "{with} SELECT h.b, d.u, COUNT(*) FROM t h JOIN d ON h.k = d.u WHERE h.c = 0 GROUP BY \
             h.b, d.u"
        ),
        &format!(
            "{with} SELECT h.b AS b, h.k AS u, COUNT(*) AS \"count_star()\" FROM t h WHERE h.k IN \
             (SELECT u FROM d) AND h.c = 0 GROUP BY h.b, h.k"
        ),
    );
}

#[test]
fn refuses_what_it_does_not_rewrite_by_name() {
    for (clauses, refused) in [
        (
            "SELECT COUNT(*) FROM t e WHERE e.k = h.k",
            "groups or aggregates",
        ),
        (
            "SELECT CASE WHEN MAX(a) > 1 THEN 1 END FROM t e WHERE e.k = h.k",
            "groups or aggregates",
        ),
        (
            "SELECT 1 FROM t e WHERE e.k = h.k GROUP BY e.a",
            "groups or aggregates",
        ),
        (
            "SELECT 1 FROM t e WHERE e.k = h.k OFFSET 1",
            "OFFSET or LIMIT 0",
        ),
        (
            "SELECT 1 FROM t e WHERE e.k = h.k LIMIT 0",
            "OFFSET or LIMIT 0",
        ),
    ] {
        for exists in ["EXISTS", "NOT EXISTS"] {
            for grouped in ["", "GROUP BY k"] {
                refuses(
                    &format!("SELECT k FROM t h WHERE {exists} ({clauses}) {grouped}"),
                    refused,
                );
            }
        }
    }
    refuses(
        "SELECT k FROM t h WHERE EXISTS (SELECT 1 FROM t e WHERE e.s <> h.s) GROUP BY k",
        "but on an equality",
    );
    refuses(
        "SELECT * FROM t EXCEPT SELECT * FROM t",
        "INTERSECT or EXCEPT",
    );
}

/// One whose query reads nothing of the queries around it is one value, wherever it stands; one that
/// does, however far out, is not.
#[test]
fn an_exists_of_its_own_tables_alone_is_whether_its_first_row_is() {
    let value = |rows: &str| format!("(SELECT 1 FROM ({rows}) LIMIT 1) IS");
    for rows in [
        "SELECT 1 FROM t WHERE a = 1",
        "SELECT COUNT(*) FROM t e LIMIT 0",
        "SELECT e.k FROM t e WHERE e.a = 1 GROUP BY e.k HAVING MAX(e.b) > 2 OFFSET 2",
    ] {
        let is = value(rows);
        for (exists, there) in [("EXISTS", "NOT NULL"), ("NOT EXISTS", "NULL")] {
            rewrites(
                &format!(
                    "SELECT k, {exists} ({rows}) AS e FROM t h WHERE a = 1 OR {exists} ({rows})"
                ),
                &format!("SELECT k, {is} {there} AS e FROM t h WHERE a = 1 OR {is} {there}"),
            );
        }
    }
    for outer in [
        "SELECT 1 FROM t e WHERE e.k > 1 OR e.a = h.a",
        "SELECT 1 FROM t e WHERE e.k IN (SELECT u.k FROM u WHERE u.a = h.a)",
    ] {
        refuses(
            &format!("SELECT k FROM t h WHERE EXISTS ({outer})"),
            "but on an equality",
        );
    }
}

/// A WITH query's body stays where its table is not another WITH query: a JOIN reads it by name.
#[test]
fn a_with_query_reads_the_table_its_name_was() {
    let later =
        "WITH a AS (SELECT k, COUNT(*) AS c FROM t GROUP BY k), t AS (SELECT k FROM t WHERE \
                 b = 1)";
    let own = "WITH t AS (SELECT k, COUNT(*) AS c FROM t GROUP BY k), a AS (SELECT * FROM t)";
    for (with, left) in [(later, "a"), (own, "t")] {
        let read = format!(
            "{with} SELECT l.k, l.c, r.d FROM {left} l JOIN (SELECT k, COUNT(*) AS d FROM t \
             GROUP BY k) r ON l.k = r.k"
        );
        assert!(!fuses(&read));
    }
    let read = format!("{later} SELECT k, COUNT(*) FROM t WHERE k IN (SELECT k FROM a) GROUP BY k");
    rewrites(&read, &read);
}

/// An EXISTS with a WITH of its own reads that WITH's query, not what its name is around it: a
/// WITH query, or the table.
#[test]
fn an_exists_reads_its_own_with() {
    for (around, own, from) in [
        (
            "WITH g AS (SELECT k FROM t WHERE a = 1 GROUP BY k)",
            "WITH g AS (SELECT k FROM t WHERE a = 2 GROUP BY k)",
            "g",
        ),
        (
            "",
            "WITH t AS (SELECT k FROM t WHERE a = 2)",
            "(SELECT k FROM t GROUP BY k) g",
        ),
    ] {
        let reader = format!("{around} SELECT k, COUNT(*) FROM t h WHERE");
        rewrites(
            &format!("{reader} EXISTS ({own} SELECT 1 FROM {from} WHERE g.k = h.k) GROUP BY k"),
            &format!(
                "{reader} h.k IN ({own} SELECT g.k FROM {from} WHERE g.k IS NOT NULL GROUP BY \
                 g.k) GROUP BY k"
            ),
        );
    }
}

#[test]
fn numbers_nested_queries_as_the_parser_does() {
    // The joined queries were 0 and 1, the scalar subquery 2; the fused join is now 0.
    rewrites(
        "SELECT l.k FROM (SELECT k FROM t GROUP BY k) l JOIN (SELECT k FROM t WHERE a = 1 GROUP \
         BY k) r ON l.k = r.k WHERE l.k > (SELECT MIN(k) FROM t)",
        "SELECT \"#0\" AS k FROM (SELECT k AS \"#0\", k AS \"#1\" FROM t WHERE k IS NOT NULL \
         GROUP BY k HAVING COUNT(CASE WHEN a = 1 THEN 1 END) > 0) WHERE \"#0\" > (SELECT \
         MIN(k) FROM t)",
    );
}

/// `sql`'s top-level UNION as rewritten: whether its reader drops duplicates, the names it
/// selects its columns by, and its operands.
fn united(sql: &str) -> Result<(bool, Vec<&str>, Vec<Written<'_>>), PlanError> {
    let query = unnested(sql)?;
    let Source::SetOp(set_op) = query.from.source else {
        panic!("{sql} reads no set operation");
    };
    assert_eq!(set_op.op, SetOpKind::UnionAll, "{sql}");
    let names = query.select.iter().map(|item| match item.expr {
        Expr::Name(Name::Bare(Ident(name))) => name,
        _ => "*",
    });
    let operands = set_op.operands.into_iter().map(|operand| *operand.query);
    Ok((query.distinct, names.collect(), operands.collect()))
}

/// A UNION is a UNION ALL whose reader takes each row once, its columns named by the first
/// query, whose plain operands drop their own duplicates first.
#[test]
fn rewrites_a_union_as_a_distinct_union_all() {
    for (sql, distinct, names, operands) in [
        (
            "SELECT a, COUNT(*) FROM t GROUP BY a UNION ALL SELECT b AS x, c FROM t ORDER BY 2",
            false,
            vec!["a", "count_star()"],
            [
                "SELECT a, COUNT(*) FROM t GROUP BY a",
                "SELECT b AS x, c FROM t",
            ],
        ),
        (
            "SELECT a FROM t UNION SELECT MAX(b) FROM t",
            true,
            vec!["a"],
            ["SELECT DISTINCT a FROM t", "SELECT MAX(b) FROM t"],
        ),
        // An order that cuts nothing goes, and a query that only reads another is that one.
        (
            "(SELECT a FROM t ORDER BY b) UNION ALL SELECT * FROM (SELECT b FROM t ORDER BY b \
             LIMIT 2) x",
            false,
            vec!["a"],
            ["SELECT a FROM t", "SELECT b FROM t ORDER BY b LIMIT 2"],
        ),
        // Only the table names a `*`'s columns, and two of one name are read by place.
        (
            "SELECT * FROM t UNION ALL SELECT a, a FROM t",
            false,
            vec!["*"],
            ["SELECT * FROM t", "SELECT a, a FROM t"],
        ),
    ] {
        let found = united(sql).expect("rewrites");
        let operands = operands.map(|operand| parse_query(operand).expect("parses"));
        assert_eq!(found, (distinct, names, operands.to_vec()), "{sql}");
    }
    refuses(
        "SELECT * FROM t UNION SELECT * FROM t",
        "a UNION whose columns only its table names",
    );
}

/// The operands of a UNION are numbered in a row, as they write one table, after every query
/// nested in any of them.
#[test]
fn numbers_a_unions_operands_in_a_row() {
    let query = unnested(
        "SELECT a FROM t WHERE a IN (SELECT a FROM t) UNION ALL SELECT a FROM t UNION ALL \
         SELECT a FROM t WHERE a IN (SELECT b FROM t)",
    )
    .expect("rewrites");
    let Source::SetOp(set_op) = &query.from.source else {
        panic!("no set operation");
    };
    let ids: Vec<_> = set_op.operands.iter().map(|operand| operand.id).collect();
    assert_eq!(ids, [2, 3, 4]);
}

/// A constant beside a query's keys is one more key, by its place, unless that is one already.
#[test]
fn a_constant_beside_keys_is_a_key() {
    rewrites(
        "SELECT 'x' AS label, a, COUNT(*) AS c, 2.5 FROM t GROUP BY a ORDER BY c DESC LIMIT 5",
        "SELECT 'x' AS label, a, COUNT(*) AS c, 2.5 FROM t GROUP BY a, 1, 4 ORDER BY c DESC \
         LIMIT 5",
    );
    rewrites(
        "SELECT (SELECT MAX(a) FROM t) AS top, a FROM t GROUP BY 2",
        "SELECT (SELECT MAX(a) FROM t) AS top, a FROM t GROUP BY 2, 1",
    );
    // Else a second graph would select the typed NULL.
    rewrites(
        "SELECT a, CAST(NULL AS VARCHAR) AS b, NULL AS c, COUNT(*) FROM t GROUP BY a",
        "SELECT a, CAST(NULL AS VARCHAR) AS b, NULL AS c, COUNT(*) FROM t GROUP BY a, 2, 3",
    );
    // Of the table's column `a`, if it has one, else of the constant.
    rewrites(
        "SELECT 1 AS a, COUNT(*) AS c FROM t GROUP BY a",
        "SELECT 1 AS a, COUNT(*) AS c FROM t GROUP BY a, 1",
    );
    for sql in [
        "SELECT 1, a, COUNT(*) AS c FROM t GROUP BY 1, a ORDER BY c DESC LIMIT 10",
        "SELECT 'x' AS label, a FROM t",
    ] {
        rewrites(sql, sql);
    }
}

/// Without a key, constants are selected beside the one group there is, of no rows too.
#[test]
fn a_constant_beside_aggregates_alone_is_selected_from_their_group() {
    rewrites(
        "SELECT 'x' AS label, COUNT(*), 2 AS two, MAX(a) AS top FROM t WHERE a > 1 ORDER BY 1",
        "SELECT 'x' AS label, \"#k0\" AS \"count_star()\", 2 AS two, top AS top FROM (SELECT \
         COUNT(*) AS \"#k0\", MAX(a) AS top FROM t WHERE a > 1) ORDER BY 1",
    );
    let plain = "SELECT COUNT(*), MAX(a) AS top FROM t ORDER BY 1";
    rewrites(plain, plain);
}

/// A JOIN that is a side of another is nested as that side, selecting each column the rest reads of
/// its tables once, the SELECT list keeping its names, an expression's too; so inward, for three;
/// and the WHERE's conjuncts of its tables alone go with it, but where the outer JOIN pads them.
#[test]
fn nests_a_join_of_a_join() {
    rewrites(
        "SELECT a.x, b.y AS z, COUNT(*) FROM t a JOIN u b ON a.k = b.k LEFT JOIN v c ON c.x = \
         a.x AND b.k > 1 WHERE a.w = 1 AND b.w IN (1, 2) AND c.w = a.w AND a.w < 5 GROUP BY a.x, \
         b.y ORDER BY z, a.x",
        "SELECT \"#j0\".\"#j2\" AS x, \"#j0\".\"#j3\" AS z, COUNT(*) AS \"count_star()\" FROM (SELECT a.x AS \"#j2\", \
         b.y AS \"#j3\", b.k AS \"#j4\", a.w AS \"#j5\" FROM t a JOIN u b ON a.k = b.k WHERE \
         a.w = 1 AND b.w IN (1, 2) AND a.w < 5) \"#j0\" LEFT JOIN v c ON c.x = \"#j0\".\"#j2\" AND \
         \"#j0\".\"#j4\" > 1 WHERE c.w = \"#j0\".\"#j5\" GROUP BY \"#j0\".\"#j2\", \"#j0\".\"#j3\" \
         ORDER BY z, \"#j0\".\"#j2\"",
    );
    rewrites(
        "SELECT d.x + a.i FROM t a JOIN u b ON a.k = b.k JOIN v c ON c.k = b.j JOIN w d ON d.k = \
         a.i",
        "SELECT d.x + \"#j0\".\"#j2\" AS \"(d.x + a.i)\" FROM (SELECT \"#j3\".\"#j4\" AS \"#j2\" FROM (SELECT a.i AS \"#j4\", b.j \
         AS \"#j5\" FROM t a JOIN u b ON a.k = b.k) \"#j3\" JOIN v c ON c.k = \"#j3\".\"#j5\") \
         \"#j0\" JOIN w d ON d.k = \"#j0\".\"#j2\"",
    );
    rewrites(
        "SELECT a.x FROM t a JOIN u b ON a.k = b.k RIGHT JOIN v c ON c.x = a.x WHERE a.w = 1",
        "SELECT \"#j0\".\"#j1\" AS x FROM (SELECT a.x AS \"#j1\", a.w AS \"#j2\" FROM t a JOIN u b \
         ON a.k = b.k) \"#j0\" RIGHT JOIN v c ON c.x = \"#j0\".\"#j1\" WHERE \"#j0\".\"#j2\" = 1",
    );
}

/// An IN of a query that reads no table around it goes with the JOIN whose tables it tests, NOT IN
/// and one in it too; one of the other side's column stays.
#[test]
fn nests_an_in_with_the_join_it_tests() {
    let nested_with = |within: &str, after: &str| {
        let sql = format!(
            "SELECT a.x FROM t a JOIN u b ON a.k = b.k JOIN v c ON c.k = b.k WHERE {within}{after}"
        );
        let query = unnested(&sql).expect("rewrites");
        let Source::Join(join) = &query.from.source else {
            panic!("{sql}: no JOIN");
        };
        let Source::Nested { query: inner, .. } = &join.left.source else {
            panic!("{sql}: no nested JOIN");
        };
        (inner.where_.is_some(), query.where_.is_some())
    };
    for within in [
        "a.x IN (SELECT y FROM w)",
        "b.x NOT IN (SELECT y FROM w GROUP BY y HAVING COUNT(*) > 1)",
        "a.x IN (SELECT d.y FROM w d WHERE d.z IN (SELECT e.z FROM w e))",
    ] {
        assert_eq!(nested_with(within, ""), (true, false), "{within}");
        assert_eq!(
            nested_with(within, " AND c.x = 1"),
            (true, true),
            "{within}"
        );
    }
    assert_eq!(nested_with("c.x IN (SELECT y FROM w)", ""), (false, true));
}

/// Where both sides of a JOIN are JOINs, each is nested, the WHERE's conjuncts of its tables with it.
#[test]
fn nests_both_sides_of_a_join_of_two_joins() {
    rewrites(
        "SELECT a.x, d.w FROM t a LEFT JOIN u b ON a.k = b.k, v c LEFT JOIN w d ON c.j = d.j WHERE \
         a.i = c.i AND a.x > 1 AND c.y = 2",
        "SELECT \"#j0\".\"#j1\" AS x, \"#j3\".\"#j4\" AS w FROM (SELECT a.x AS \"#j1\", a.i AS \"#j2\" \
         FROM t a LEFT JOIN u b ON a.k = b.k WHERE a.x > 1) \"#j0\", (SELECT d.w AS \"#j4\", c.i AS \
         \"#j5\" FROM v c LEFT JOIN w d ON c.j = d.j WHERE c.y = 2) \"#j3\" WHERE \"#j0\".\"#j2\" = \
         \"#j3\".\"#j5\"",
    );
}

/// No two JOINs nested apart have one name, nor two of their columns: neither the two sides of a
/// JOIN, nor a query's and that of a subquery in it, which would read its own for its reader's.
#[test]
fn names_each_nested_join_and_its_columns_once() {
    fn made<'a>(query: &Written<'a>) -> Vec<&'a str> {
        let sides = match &query.from.source {
            Source::Join(join) => vec![join.left.alias, join.right.alias],
            _ => vec![query.alias],
        };
        let columns = query.select.iter().map(|item| item.alias);
        let own = (sides.into_iter().chain(columns).flatten()).map(|name| name.0);
        let inner = nested(query).into_iter().flat_map(made);
        own.chain(inner)
            .filter(|name| name.starts_with('#'))
            .collect()
    }
    let joins = "t a LEFT JOIN u b ON a.k = b.k, v c LEFT JOIN w d ON c.j = d.j";
    let in_two =
        "SELECT e.x FROM t e WHERE e.k IN (SELECT f.k FROM t f JOIN u g ON f.k = g.k JOIN \
                  v h ON h.k = g.k WHERE f.w = a.w)";
    for sql in [
        format!("SELECT a.x, e.y FROM {joins}, p e WHERE a.i = c.i AND e.i = c.i"),
        format!("SELECT a.x, c.y FROM {joins} WHERE a.i = c.i AND a.x IN ({in_two})"),
    ] {
        let query = unnested(sql.leak()).expect("rewrites");
        let mut names = made(&query);
        let all = names.len();
        assert!(all > 6, "three JOINs, and a column of each: {names:?}");
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), all, "{names:?}");
    }
}

/// A JOIN of a JOIN on no equality of its sides is refused here, before a step has run. One with a
/// side of one row is no JOIN by then.
#[test]
fn refuses_a_join_of_a_join_on_no_equality() {
    let joins =
        "SELECT a.x, c.y FROM t a LEFT JOIN u b ON a.k = b.k, v c LEFT JOIN w d ON c.j = d.j";
    for rest in ["", " WHERE a.i > c.i", " WHERE a.i = b.i AND c.i = 2"] {
        refuses(format!("{joins}{rest}").leak(), "on an equality");
    }
    let one = "SELECT a.x, r.m FROM t a LEFT JOIN u b ON a.k = b.k CROSS JOIN (SELECT MAX(z) AS m \
               FROM v) r LEFT JOIN w d ON d.k = a.k";
    let equated = [
        " WHERE NOT a.i <> c.i",
        " WHERE a.i IS NOT DISTINCT FROM c.i",
    ];
    for sql in equated
        .map(|rest| format!("{joins}{rest}"))
        .iter()
        .map(String::as_str)
        .chain([one])
    {
        assert!(unnested(sql.to_string().leak()).is_ok(), "{sql}");
    }
}

#[test]
fn refuses_a_join_of_a_join_it_cannot_name_the_columns_of() {
    let joins = "FROM t a JOIN u b ON a.k = b.k JOIN v c ON c.k = a.k";
    for rest in [
        "x {joins}",
        "a.x {joins} WHERE x = 1",
        // An alias, or a column of any of them, which GROUP BY names first.
        "a.x AS y, COUNT(*) {joins} GROUP BY y",
        "a.x AS y {joins} ORDER BY x",
    ] {
        let sql = format!("SELECT {}", rest.replace("{joins}", joins));
        refuses(&sql, "named without its table");
    }
    let twice = "SELECT a.x FROM t a JOIN u b ON a.k = b.k JOIN v a ON a.k = b.k";
    assert!(matches!(unnested(twice), Err(PlanError::Invalid(_))));
}

/// The rows of a JOIN that a subquery reads are a query of their own, which has the predicates
/// that read them alone: the subquery is then rewritten as one of a query of one table.
#[test]
fn nests_a_join_whose_rows_a_subquery_reads() {
    let joined =
        "(SELECT a.x AS \"#j1\", a.k AS \"#j2\" FROM t a JOIN u b ON a.k = b.k WHERE b.w = 1) \
                  \"#a0\"";
    rewrites(
        "SELECT a.x FROM t a JOIN u b ON a.k = b.k WHERE b.w = 1 AND EXISTS (SELECT 1 FROM v c \
         WHERE c.k = a.k)",
        &format!(
            "SELECT \"#a0\".\"#j1\" AS x FROM {joined} WHERE \"#a0\".\"#j2\" IN (SELECT c.k FROM v c \
             WHERE c.k IS NOT NULL GROUP BY c.k)"
        ),
    );
}

/// A subquery reads its reader's JOIN wherever it names one of its tables: in the ON of a JOIN
/// that is a side of another as in the outermost one's.
#[test]
fn nests_a_join_whose_rows_a_subquery_reads_in_the_on_of_an_inner_join() {
    let reads = |inner: &str, outer: &str| {
        format!(
            "SELECT a.x FROM t a JOIN u b ON a.k = b.k WHERE a.y IN (SELECT d.y FROM p d LEFT \
             JOIN v e ON e.k = d.k{inner} LEFT JOIN w f ON f.k = d.k{outer})"
        )
    };
    for sql in [reads(" AND e.z = a.z", ""), reads("", " AND f.z = a.z")] {
        let query = unnested(&sql).expect("rewrites");
        let tables = |join: &Join<'_>| {
            let named = |side: &Joined<'_>| matches!(side.source, Source::Named(_));
            named(&join.left) && named(&join.right)
        };
        let as_written = matches!(&query.from.source, Source::Join(join) if tables(join));
        assert!(!as_written, "{sql}: its JOIN's rows are not nested apart");
    }
}

/// A subquery's own table hides its reader's of the same name.
#[test]
fn a_subquery_of_a_joined_table_reads_its_own_rows() {
    let sql = "SELECT a.x FROM t a JOIN u b ON a.k = b.k WHERE a.x IN (SELECT a.x FROM u a WHERE \
               a.k = 1)";
    rewrites(sql, sql);
}
