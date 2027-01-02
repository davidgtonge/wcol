use super::super::order_joins::tests::{arranged, arranged_by_hash, arranged_with};
use super::super::{unnest, Names};
use super::*;

/// What the FROM of a query of TPC-H's shapes looks up where it is read, a table's own in brackets
/// after it, and what it joins as rows, after a `*`.
fn looks_up(query: &Written<'_>) -> String {
    fn of(source: &Source<'_>) -> String {
        match source {
            Source::Join(join) => {
                let [left, right] = [&join.left, &join.right].map(|side| of(&side.source));
                match join.looked_up {
                    true => format!("{left}[{right}]"),
                    false => format!("{left} * {right}"),
                }
            }
            Source::Named(name) => name.0.into(),
            _ => "?".into(),
        }
    }
    of(&query.from.source)
}

#[test]
fn a_tables_scan_looks_up_those_of_one_row_a_key() {
    for (from, tree) in [
        ("lineitem, supplier WHERE ls = sk", "lineitem[supplier]"),
        ("supplier JOIN lineitem ON sk = ls", "lineitem[supplier]"),
        // What is looked up looks up others, so that it holds only the rows that theirs keep.
        (
            "customer, orders, lineitem WHERE ck = oc AND ok = lo",
            "lineitem[orders[customer]]",
        ),
        // That of the fewest rows goes first, as the next is looked up for those alone.
        (
            "lineitem, orders, supplier WHERE lo = ok AND ls = sk AND sn = 7",
            "lineitem[supplier][orders]",
        ),
    ] {
        let names = Names::default();
        let sql = format!("SELECT COUNT(*) FROM {from}");
        assert_eq!(looks_up(&arranged(&sql, &names)), tree, "{sql}");
    }
}

/// The side that is looked up is nested, which takes each name that reads it to have its table.
#[test]
fn a_join_stays_where_a_name_has_no_table() {
    let names = Names::default();
    let sql = "SELECT sn, COUNT(*) AS c, (SELECT MAX(pk) FROM part) AS most \
               FROM lineitem, supplier WHERE ls = sk GROUP BY sn ORDER BY";
    for (key, tree) in [
        ("c + 1", "lineitem[supplier]"),
        ("c + most", "lineitem * supplier"),
    ] {
        let sql = format!("{sql} {key}");
        assert_eq!(looks_up(&arranged(&sql, &names)), tree, "{sql}");
    }
}

#[test]
fn a_join_stays_where_a_row_may_find_several() {
    let names = Names::default();
    for from in [
        // `pn` has fewer values than its table has rows.
        "lineitem, part WHERE lp = pn",
        // Values too far apart to tell, or to hold a place for each.
        "lineitem, orders WHERE lw = ow",
        // An expression, whose values nothing tells.
        "lineitem, supplier WHERE ls = sk + 1",
        // A narrower key, in whose type `sk * 100000` may have no room.
        "lineitem, supplier WHERE li = sk",
        "lineitem LEFT JOIN supplier ON ls = sk",
    ] {
        let sql = format!("SELECT COUNT(*) FROM {from}");
        let sql = names.add(sql).0;
        assert!(!looks_up(&arranged(sql, &names)).contains('['), "{sql}");
    }
    let sql = "SELECT COUNT(*) FROM lineitem, supplier WHERE ls = sk";
    let query = arranged_by_hash(sql, &names, Some(100_000));
    assert!(!looks_up(&query).contains('['));
}

/// A graph has to be worth the rows it spares the join, on a host that says what one is worth.
#[test]
fn a_small_table_looks_nothing_up() {
    let names = Names::default();
    let small = "SELECT COUNT(*) FROM supplier, nation WHERE sn = nk";
    assert_eq!(looks_up(&arranged(small, &names)), "supplier * nation");
    let sql = "SELECT COUNT(*) FROM lineitem, supplier WHERE ls = sk";
    let none = arranged_with(sql, &names, None);
    assert_eq!(looks_up(&none), "lineitem * supplier");
}

/// An equality of two tables that one scan has the rows of is asked of its rows.
#[test]
fn an_equality_of_two_looked_up_tables_is_a_test() {
    let names = Names::default();
    let sql = "SELECT COUNT(*) FROM lineitem, orders, customer, supplier \
               WHERE lo = ok AND oc = ck AND ls = sk AND cn = sn";
    let query = arranged(sql, &names);
    assert!(!looks_up(&query).contains('*'), "{}", looks_up(&query));
    let asked = conjuncts(query.where_.unwrap());
    assert!(matches!(&asked[..], [Expr::Compare { op: CmpOp::Eq, .. }]));
}

/// A step that finds two rows of a key leaves its JOIN to be joined, and every other as it was.
#[test]
fn a_join_found_to_repeat_a_key_is_joined() {
    let names = Names::default();
    let sql = "SELECT COUNT(*) FROM lineitem, orders, supplier WHERE lo = ok AND ls = sk";
    let mut query = unnest(arranged(sql, &names), &[], &names).unwrap();
    let looked_up = |query: &Written<'_>| {
        let ids = (0..8).filter(|&id| found_by(query, id).is_some());
        ids.collect::<Vec<_>>()
    };
    let before = looked_up(&query);
    assert_eq!(before.len(), 2);
    hashed(&mut query, before[0]);
    assert_eq!(looked_up(&query), before[1..]);
}
