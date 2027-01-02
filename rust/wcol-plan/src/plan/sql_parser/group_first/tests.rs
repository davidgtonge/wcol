use super::super::order_joins::tests::{arranged, arranged_with};
use super::super::unnest::reads;
use super::super::walk::nested;
use super::*;

/// Whether the groups of `sql`, over TPC-H's shapes, are made before its join.
fn groups_first(sql: &str) -> bool {
    let names = Names::default();
    let query = arranged(sql, &names);
    let is_grouped = |query: &&Written<'_>| !query.group_by.is_empty();
    let made = nested(&query).iter().any(is_grouped);
    made
}

/// `sql` is planned as `as_if` is, on a host that makes no step to be faster.
fn assert_as_if(sql: &str, as_if: &str) {
    let names = Names::default();
    assert_eq!(
        arranged(sql, &names),
        arranged_with(as_if, &names, None),
        "{sql}"
    );
}

#[test]
fn a_joins_rows_are_grouped_by_its_key_first() {
    assert_as_if(
        "SELECT cn, COUNT(*) AS c, SUM(od) AS s, MIN(od) AS l, MAX(od + ow) AS m \
         FROM orders, customer WHERE ck = oc AND od > 7 GROUP BY cn HAVING SUM(od) > 9 ORDER BY s",
        r##"SELECT customer.cn AS cn, CAST(SUM("#side0"."#g1") AS BIGINT) AS c,
                SUM("#side0"."#g2") AS s, MIN("#side0"."#g3") AS l, MAX("#side0"."#g4") AS m
            FROM customer JOIN (
                SELECT COUNT(*) AS "#g1", SUM(orders.od) AS "#g2", MIN(orders.od) AS "#g3",
                    MAX(orders.od + orders.ow) AS "#g4", orders.oc AS "#g5"
                FROM orders WHERE orders.od > 7 GROUP BY orders.oc
            ) AS "#side0" ON customer.ck = "#side0"."#g5"
            GROUP BY customer.cn HAVING SUM("#side0"."#g2") > 9 ORDER BY s"##,
    );
}

/// A row padded with NULLs is of no group, and is counted as none.
#[test]
fn a_left_joins_rows_of_no_group_are_counted_as_none() {
    assert_as_if(
        "SELECT ck, COUNT(od) AS c, MAX(od) AS m \
         FROM customer LEFT JOIN orders ON ck = oc AND od > 7 GROUP BY ck",
        r##"SELECT customer.ck AS ck, CAST(SUM(coalesce("#side0"."#g1", 0)) AS BIGINT) AS c,
                MAX("#side0"."#g2") AS m
            FROM customer LEFT JOIN (
                SELECT COUNT(orders.od) AS "#g1", MAX(orders.od) AS "#g2", orders.oc AS "#g3"
                FROM orders WHERE orders.od > 7 GROUP BY orders.oc
            ) AS "#side0" ON customer.ck = "#side0"."#g3"
            GROUP BY customer.ck"##,
    );
}

/// TPC-H's tenth and thirteenth questions: a side of several tables, and a query within another.
#[test]
fn groups_are_of_as_many_tables_as_only_aggregates_read() {
    for sql in [
        "SELECT ck, n_name.nr, SUM(lw) FROM customer, orders, lineitem, nation AS n_name \
         WHERE ck = oc AND ok = lo AND od < 7 AND cn = nk GROUP BY ck, n_name.nr",
        "SELECT cn, SUM(od) FROM orders JOIN customer ON ck = oc GROUP BY cn",
        "SELECT ck, COUNT(od) FROM customer JOIN nation ON cn = nk LEFT JOIN orders ON ck = oc GROUP BY ck",
    ] {
        assert!(groups_first(sql), "{sql}");
    }
    let names = Names::default();
    let of_counts = "SELECT c, COUNT(*) FROM \
                     (SELECT ck, COUNT(ok) AS c FROM customer LEFT JOIN orders ON ck = oc GROUP BY ck) \
                     GROUP BY c";
    let Source::Nested { query, .. } = arranged(of_counts, &names).from.source else {
        panic!("a nested query");
    };
    let sums = |expr: &Expr<'_>| {
        matches!(
            expr,
            Expr::Agg {
                func: AggFn::Sum,
                ..
            }
        )
    };
    assert!(query.select.iter().any(|item| reads(&item.expr, &sums)));
}

#[test]
fn groups_stay_after_a_join_they_do_not_add_up_over_or_spare_little() {
    for sql in [
        // An aggregate that no aggregate of groups' own is.
        "SELECT cn, AVG(od) FROM orders, customer WHERE ck = oc GROUP BY cn",
        "SELECT cn, COUNT(DISTINCT od) FROM orders, customer WHERE ck = oc GROUP BY cn",
        // One that counts a padded row, or may.
        "SELECT ck, COUNT(*) FROM customer LEFT JOIN orders ON ck = oc GROUP BY ck",
        "SELECT ck, SUM(COALESCE(od, 1)) FROM customer LEFT JOIN orders ON ck = oc GROUP BY ck",
        // One of both sides.
        "SELECT cn, SUM(od * ck) FROM orders, customer WHERE ck = oc GROUP BY cn",
        // A customer that fails the ON's test of its own side is padded, whatever its orders are.
        "SELECT ck, COUNT(od) FROM customer JOIN nation ON cn = nk \
         LEFT JOIN orders ON ck = oc AND cn = nr GROUP BY ck",
        // Both sides have their own columns in a group's name, or the grouped one alone has.
        "SELECT ow, COUNT(od) FROM customer LEFT JOIN orders ON ck = oc GROUP BY ow",
        "SELECT cn, od, SUM(ow) FROM orders, customer WHERE ck = oc GROUP BY cn, od",
        // A test drops the groups of most customers, or reads padded rows.
        "SELECT cn, SUM(od) FROM orders, customer WHERE ck = oc AND cn = 7 GROUP BY cn",
        "SELECT ck, SUM(od) FROM customer LEFT JOIN orders ON ck = oc WHERE od IS NULL GROUP BY ck",
        // Two columns equate the sides, or none.
        "SELECT cn, SUM(od) FROM orders, customer WHERE ck = oc AND cn = ow GROUP BY cn",
        "SELECT cn, SUM(od) FROM orders, customer WHERE ck = oc + 1 GROUP BY cn",
        // Each key comes about once.
        "SELECT od, SUM(lw) FROM orders, lineitem WHERE ok = lo GROUP BY od",
        // The few suppliers are looked up where the rows are read.
        "SELECT sn, SUM(lw) FROM supplier, lineitem WHERE sk = ls GROUP BY sn",
        // One group, there of no rows too.
        "SELECT COUNT(od) FROM customer LEFT JOIN orders ON ck = oc",
    ] {
        assert!(!groups_first(sql), "{sql}");
    }
}
