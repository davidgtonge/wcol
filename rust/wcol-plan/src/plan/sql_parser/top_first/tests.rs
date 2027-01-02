use super::super::order_joins::tests::{arranged, arranged_with};
use super::super::unnest::reads;
use super::*;

/// Whether the groups that the LIMIT of `sql`, over TPC-H's shapes, keeps are found by their key
/// first.
fn finds_first(sql: &str) -> bool {
    let names = Names::default();
    let query = arranged(sql, &names);
    // No query here has an OR of its own.
    let is_either = |expr: &Expr<'_>| matches!(expr, Expr::Or(..));
    query.where_.is_some_and(|expr| reads(&expr, &is_either))
}

/// The groups of customers by key and name, `SELECT`ed and ordered as `select` and `order` say.
fn of_customers(select: &str, order: &str) -> String {
    format!("SELECT {select} FROM customer JOIN orders ON ck = oc GROUP BY ck, ct ORDER BY {order}")
}

/// The query is the one written, with its grouped side a step's, and one more condition: that a row
/// is of one of the first keys with one row, or of a key with more.
#[test]
fn the_groups_a_limit_keeps_are_found_by_their_key() {
    let names = Names::default();
    let sql = "SELECT ck, ct, SUM(od) AS s FROM customer JOIN orders ON ck = oc AND od > 7 \
               GROUP BY ck, ct ORDER BY s DESC NULLS FIRST LIMIT 20 OFFSET 3";
    let as_if = r##"
        WITH "#t3" AS (SELECT SUM(orders.od) AS "#g1", orders.oc AS "#g2" FROM orders
                       WHERE orders.od > 7 GROUP BY orders.oc),
             "#t4" AS (SELECT customer.ck AS "#g5", SUM("#side0"."#g1") AS "#g6", COUNT(*) AS "#g7"
                       FROM customer JOIN "#t3" AS "#side0" ON customer.ck = "#side0"."#g2"
                       GROUP BY customer.ck)
        SELECT customer.ck AS ck, customer.ct AS ct, SUM("#side0"."#g1") AS s
        FROM customer JOIN "#t3" AS "#side0" ON customer.ck = "#side0"."#g2"
        WHERE customer.ck IN (SELECT "#t4"."#g5" FROM "#t4" WHERE "#t4"."#g7" = 1
                ORDER BY "#t4"."#g6" DESC NULLS FIRST, "#t4"."#g5" LIMIT 23)
            OR customer.ck IN (SELECT "#t4"."#g5" FROM "#t4" WHERE "#t4"."#g7" > 1)
        GROUP BY customer.ck, customer.ct ORDER BY s DESC NULLS FIRST LIMIT 20 OFFSET 3"##;
    // A query that a rewrite makes has no number yet.
    let unnumbered = |query: Written<'_>| {
        let tree = format!("{query:#?}");
        let numbered = |line: &&str| !line.trim_start().starts_with("id: ");
        tree.lines().filter(numbered).collect::<Vec<_>>().join("\n")
    };
    assert_eq!(
        unnumbered(arranged(sql, &names)),
        unnumbered(arranged_with(as_if, &names, None)),
    );
}

/// An order that says which of two groups of different keys comes first, by the groups' own values.
#[test]
fn an_order_by_the_groups_of_a_key_is_total() {
    for (select, order) in [
        ("ck, ct, SUM(od) AS s", "s DESC LIMIT 20"),
        ("ck, ct, SUM(od) AS s", "3 LIMIT 20"),
        ("ck, ct", "SUM(od) + 1, MAX(ow) LIMIT 20"),
        ("ct, ck, SUM(od) AS s", "s DESC, ck LIMIT 20"),
        ("ct, SUM(od) AS s", "s DESC, ck DESC LIMIT 20"),
        // What the order reads is alike where it is, so the key is the first to differ.
        ("SUM(od) AS s, ck, ct", "s DESC LIMIT 20"),
    ] {
        let sql = of_customers(select, order);
        assert!(finds_first(&sql), "{sql}");
    }
}

#[test]
fn groups_are_found_as_written_where_a_key_does_not_order_them() {
    for (select, order) in [
        // Of groups that tie, the one whose name is first.
        ("ct, ck, SUM(od) AS s", "s DESC LIMIT 20"),
        ("ct, SUM(od) AS s", "s DESC LIMIT 20"),
        ("SUM(ow), ck, ct", "SUM(od) LIMIT 20"),
        // An order by a name, by itself, its alias or its place.
        ("ck, ct, SUM(od) AS s", "ct, s LIMIT 20"),
        ("ck, ct AS name, SUM(od) AS s", "s, name LIMIT 20"),
        ("ck, ct, SUM(od) AS s", "s, 2 LIMIT 20"),
        // No order, or nothing cut, or what may be most groups.
        ("ck, ct, SUM(od) AS s", "s DESC"),
        ("ck, ct, SUM(od) AS s", "s DESC LIMIT 20 OFFSET 1981"),
        ("ck, ct, SUM(od) AS s", "s DESC LIMIT 2001"),
    ] {
        let sql = of_customers(select, order);
        assert!(!finds_first(&sql), "{sql}");
    }
    let grouped = |from: &str, by: &str, rest: &str| {
        format!("SELECT ck, SUM(od) AS s FROM {from} GROUP BY {by} {rest} ORDER BY s, ck LIMIT 20")
    };
    let joined = "customer JOIN orders ON ck = oc";
    assert!(finds_first(&grouped(joined, "ck, ct", "")));
    let of_nation = |by| format!("{joined} JOIN nation ON cn = {by}");
    assert!(finds_first(&grouped(&of_nation("nk"), "ck, ct, nr", "")));
    for sql in [
        // A customer has a row for each nation of its region.
        grouped(&of_nation("nr"), "ck, ct, nk", ""),
        grouped(joined, "ck, ct", "HAVING SUM(od) > 9"),
        grouped("customer LEFT JOIN orders ON ck = oc", "ck, ct", ""),
        // No text is read for the groups that are cut.
        grouped(joined, "ck, cn", ""),
        grouped(joined, "ck, ct", "").replace(" ORDER BY s, ck", ""),
    ] {
        assert!(!finds_first(&sql), "{sql}");
    }
}

/// The step that finds the keys joins the same tables by the same tests, each read as the query
/// reads it: a small one looked up.
#[test]
fn the_keys_are_found_in_the_join_of_the_query() {
    let names = Names::default();
    let sql = "SELECT ck, ct, nr, SUM(od) AS s FROM customer JOIN orders ON ck = oc \
               JOIN nation ON cn = nk GROUP BY ck, ct, nr ORDER BY s DESC LIMIT 20";
    let query = arranged(sql, &names);
    let found = query.from.with.last().unwrap();
    for query in [&query, &found.query] {
        let source = format!("{:?}", query.from.source);
        assert_eq!(source.matches("looked_up: true").count(), 1, "{source}");
    }
}
