use super::super::{parse_query, unnest, walk::nested_mut, Expr, Written};

/// The limit of each window of `sql` once rewritten, those of the queries it nests first.
fn limits(sql: &str) -> Vec<Option<u64>> {
    fn collect(query: &mut Written<'_>, found: &mut Vec<Option<u64>>) {
        for (_, nested) in nested_mut(query) {
            collect(nested, found);
        }
        found.extend(query.select.iter().filter_map(|item| match &item.expr {
            Expr::Window(window) => Some(window.at_most),
            _ => None,
        }));
    }
    let names = Box::leak(Box::default());
    let query = parse_query(sql).unwrap_or_else(|err| panic!("{sql}: {err:?}"));
    let mut found = Vec::new();
    collect(&mut unnest(query, &[], names).expect(sql), &mut found);
    found
}

const RANK: &str = "OVER (PARTITION BY a ORDER BY b DESC)";

/// The limit `where_` gives a ROW_NUMBER `rn` its one reader filters by.
fn limit(where_: &str) -> Option<u64> {
    let sql = format!(
        "SELECT a, rn FROM (SELECT a, c, ROW_NUMBER() {RANK} AS rn FROM t) r WHERE {where_}"
    );
    let found = limits(&sql);
    assert_eq!(found.len(), 1);
    found[0]
}

/// Only an upper bound on the rank that every row the reader keeps is under: a conjunct that
/// compares it with a whole number, never less than the first row, which a step must write.
#[test]
fn a_reader_bounds_a_rank_from_above() {
    for (where_, most) in [
        ("rn <= 3", Some(3)),
        ("rn < 4", Some(3)),
        ("rn = 1", Some(1)),
        ("3 >= rn", Some(3)),
        ("4 > r.RN", Some(3)),
        // An outer query's column, where this one is a subquery's.
        ("o.rn <= 3", None),
        ("c > 5 AND (rn <= 2 AND a <> 0)", Some(2)),
        ("rn BETWEEN 2 AND 4", Some(4)),
        ("rn <= 0", Some(1)),
        ("rn < -9223372036854775807", None),
        ("rn >= 3", None),
        ("3 <= rn", None),
        ("rn <> 1", None),
        ("rn NOT BETWEEN 2 AND 4", None),
        ("rn <= 3 OR a = 1", None),
        ("NOT rn <= 3", None),
        ("rn <= c", None),
        ("rn + 1 <= 3", None),
        ("c <= 3", None),
    ] {
        assert_eq!(limit(where_), most, "{where_}");
    }
}

/// Each rank function, wherever its query is nested: in a FROM or a WITH, whose column names it
/// takes, over groups, and beside other ranks of the same partition and order.
#[test]
fn a_rank_is_limited_where_its_one_reader_bounds_it() {
    for (sql, found) in [
        (
            format!("WITH r AS (SELECT *, RANK() {RANK} AS k FROM t) SELECT * FROM r WHERE k <= 3"),
            vec![Some(3)],
        ),
        (
            format!(
                "WITH r (x, k) AS (SELECT a, DENSE_RANK() {RANK} FROM t), s AS (SELECT x FROM r \
                 WHERE k <= 2) SELECT x, COUNT(*) FROM s GROUP BY x"
            ),
            vec![Some(2)],
        ),
        (
            "SELECT a FROM (SELECT a, ROW_NUMBER() OVER (PARTITION BY a ORDER BY COUNT(*) DESC) \
             AS rn FROM t GROUP BY a, b) r WHERE rn <= 3 ORDER BY a LIMIT 5"
                .into(),
            vec![Some(3)],
        ),
        (
            format!(
                "SELECT a FROM (SELECT a, RANK() {RANK} AS k, ROW_NUMBER() {RANK} AS rn FROM t \
                 ORDER BY ROW_NUMBER() {RANK}) r WHERE rn <= 3"
            ),
            vec![None, Some(3)],
        ),
        // Of two that are bounded only one, so no step has two limits that differ.
        (
            format!(
                "SELECT a FROM (SELECT a, RANK() {RANK} AS k, ROW_NUMBER() {RANK} AS rn FROM t) \
                 r WHERE rn <= 3 AND k <= 5"
            ),
            vec![Some(5), None],
        ),
        (
            format!(
                "SELECT a FROM (SELECT a, RANK() {RANK} AS k, RANK() {RANK} AS l FROM t) r WHERE \
                 k <= 3 AND l <= 5"
            ),
            vec![Some(3), Some(3)],
        ),
    ] {
        assert_eq!(limits(&sql), found, "{sql}");
    }
}

/// Not where the rows past the limit are still read: by a window over the whole partition, of
/// another partition or order, or by a LIMIT that counts them; by another reader of the query;
/// or where what is bounded is not a rank.
#[test]
fn a_window_whose_later_rows_are_read_has_no_limit() {
    let nested = |select: &str, rest: &str| {
        format!("SELECT a FROM (SELECT a, {select} FROM t{rest}) r WHERE rn <= 3")
    };
    for (sql, windows) in [
        (
            nested(
                &format!("ROW_NUMBER() {RANK} AS rn, SUM(c) OVER (PARTITION BY a) AS s"),
                "",
            ),
            2,
        ),
        (
            nested(
                &format!("ROW_NUMBER() {RANK} AS rn, RANK() OVER (PARTITION BY a ORDER BY b) AS k"),
                "",
            ),
            2,
        ),
        (
            nested(
                &format!("ROW_NUMBER() {RANK} AS rn, RANK() OVER (ORDER BY b DESC) AS k"),
                "",
            ),
            2,
        ),
        (
            nested(&format!("ROW_NUMBER() {RANK} AS rn"), " ORDER BY c LIMIT 9"),
            1,
        ),
        (
            nested(&format!("ROW_NUMBER() {RANK} AS rn"), " OFFSET 9"),
            1,
        ),
        (nested(&format!("COUNT(*) {RANK} AS rn"), ""), 1),
        (
            format!(
                "WITH r AS (SELECT a, ROW_NUMBER() {RANK} AS rn FROM t) SELECT a FROM r WHERE rn \
                 <= 3 AND a IN (SELECT a FROM r WHERE rn = 9)"
            ),
            1,
        ),
        (
            format!("SELECT a, ROW_NUMBER() {RANK} AS rn FROM t WHERE rn <= 3"),
            1,
        ),
    ] {
        assert_eq!(limits(&sql), vec![None; windows], "{sql}");
    }
}

/// A `*` stands for columns it does not say, so past one no place says which name a rank takes:
/// by it a bound on another column would cut the rank. Before one, and where the query names its
/// own columns, a rank's name is known.
#[test]
fn a_rank_past_a_star_takes_no_name_by_its_place() {
    let inner = "FROM (SELECT a, b FROM t) q";
    let after = format!("SELECT *, ROW_NUMBER() {RANK} AS rn {inner}");
    let before = format!("SELECT ROW_NUMBER() {RANK} AS rn, * {inner}");
    for (sql, most) in [
        (
            format!("WITH r (x, y, k) AS ({after}) SELECT x FROM r WHERE y <= 3"),
            None,
        ),
        (
            format!("SELECT x FROM ({after}) r (x, y, k) WHERE y <= 3"),
            None,
        ),
        (
            format!("SELECT x FROM ({after}) r (x, y) WHERE rn <= 3"),
            None,
        ),
        (
            format!("SELECT x FROM ({before}) r (k, x, y) WHERE k <= 3"),
            Some(3),
        ),
        (format!("SELECT a FROM ({after}) r WHERE rn <= 3"), Some(3)),
    ] {
        assert_eq!(limits(&sql), vec![most], "{sql}");
    }
}

/// A JOIN reads each side: a WHERE bounds the rank of the side it names, and a rank a JOIN's
/// side and another query read has two readers.
#[test]
fn a_join_bounds_the_rank_of_the_side_it_names() {
    let rank = format!("SELECT a, ROW_NUMBER() {RANK} AS rn FROM t");
    for (sql, found) in [
        (
            format!("WITH r AS ({rank}) SELECT l.a FROM t l JOIN r ON l.a = r.a WHERE r.rn = 1"),
            vec![Some(1)],
        ),
        (
            format!("SELECT l.a FROM ({rank}) l LEFT JOIN ({rank}) r ON l.a = r.a WHERE r.rn < 3"),
            vec![None, Some(2)],
        ),
        (
            format!("SELECT l.a FROM t l JOIN ({rank}) r ON l.a = r.a WHERE rn = 1"),
            vec![None],
        ),
        (
            format!(
                "WITH r AS ({rank}) SELECT l.a FROM (SELECT a FROM r WHERE rn = 1) l JOIN r ON \
                 l.a = r.a"
            ),
            vec![None],
        ),
    ] {
        assert_eq!(limits(&sql), found, "{sql}");
    }
}
