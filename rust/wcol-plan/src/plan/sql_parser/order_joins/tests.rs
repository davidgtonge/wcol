use super::super::{arrange, parse_query, Names, TableShape};
use super::*;

/// TPC-H's shapes, the rows of scale 1, each key's values those of the table it numbers.
fn tables() -> Vec<TableShape<'static>> {
    let table = |name, rows, columns: &[(&'static str, u64)]| {
        let values: Vec<u64> = columns.iter().map(|(_, values)| *values).collect();
        TableShape {
            name,
            columns: columns.iter().map(|(name, _)| *name).collect(),
            rows,
            values: Box::new(move |at| Some(values[at])),
        }
    };
    vec![
        table(
            "lineitem",
            6_000_000,
            &[("lo", 6_000_000), ("ls", 10_000), ("lp", 200_000)],
        ),
        table(
            "orders",
            1_500_000,
            &[("ok", 6_000_000), ("oc", 150_000), ("od", 2_400)],
        ),
        table("customer", 150_000, &[("ck", 150_000), ("cn", 25)]),
        table("supplier", 10_000, &[("sk", 10_000), ("sn", 25)]),
        table("nation", 25, &[("nk", 25), ("nr", 5)]),
        table("region", 5, &[("rk", 5), ("rname", 5)]),
    ]
}

fn arranged<'a>(sql: &'a str, names: &'a Names) -> Written<'a> {
    let mut query = parse_query(sql).unwrap();
    arrange(&mut query, &tables(), names).expect(sql);
    query
}

/// The tables in the order they are joined, and whether every join has an ON.
fn sequence(source: &Source<'_>) -> (Vec<String>, bool) {
    match source {
        Source::Join(join) => {
            let (mut left, on) = sequence(&join.left.source);
            left.extend(sequence(&join.right.source).0);
            (left, on && join.on.is_some())
        }
        Source::Named(name) => (vec![name.0.to_string()], true),
        _ => (vec!["?".into()], true),
    }
}

/// TPC-H's query 5. Customers and suppliers share 25 nations, so joining them by nation alone
/// would have the most rows of all: lineitem must come between, however it is written.
#[test]
fn a_key_of_few_values_does_not_join_two_large_tables() {
    let predicates = "ck = oc AND lo = ok AND ls = sk AND cn = sn AND sn = nk AND nr = rk \
                      AND rname = 1 AND od < 5";
    for from in [
        "customer, orders, lineitem, supplier, nation, region",
        "region, nation, supplier, lineitem, orders, customer",
    ] {
        let names = Names::default();
        let sql = format!("SELECT COUNT(*) FROM {from} WHERE {predicates}");
        let query = arranged(&sql, &names);
        let (order, on) = sequence(&query.from.source);
        assert!(on, "{from}: {order:?}");
        let at = |name: &str| order.iter().position(|own| own == name).unwrap();
        assert!(at("region") < 2 && at("nation") < 2, "{from}: {order:?}");
        let apart = at("customer").abs_diff(at("supplier"));
        assert!(apart > 1, "{from}: {order:?}");
        // What is left of the WHERE is each table's own.
        assert_eq!(conjuncts(query.where_.unwrap()).len(), 2);
    }
}

/// The same tables and predicates, in any order, are as many: no predicate is lost.
#[test]
fn every_predicate_is_kept_once() {
    let names = Names::default();
    let sql = "SELECT COUNT(*) FROM customer JOIN orders ON ck = oc AND od < 5, lineitem \
               WHERE lo = ok AND (lp = 1 OR od = 2) AND cn = 3";
    let query = arranged(sql, &names);
    fn count(source: &Source<'_>) -> usize {
        match source {
            Source::Join(join) => {
                let on = join.on.clone().map_or(0, |on| conjuncts(on).len());
                on + count(&join.left.source) + count(&join.right.source)
            }
            _ => 0,
        }
    }
    assert_eq!(count(&query.from.source), 2);
    assert_eq!(conjuncts(query.where_.unwrap()).len(), 3);
}

/// Two tables, an outer join's sides, and a `*`, whose columns are in the FROM's order, stay as
/// written.
#[test]
fn other_joins_stay_as_written() {
    for sql in [
        "SELECT COUNT(*) FROM lineitem, orders WHERE lo = ok",
        "SELECT COUNT(*) FROM lineitem LEFT JOIN orders ON lo = ok LEFT JOIN customer ON oc = ck",
        "SELECT * FROM lineitem, orders, customer WHERE lo = ok AND oc = ck",
    ] {
        let names = Names::default();
        let written = parse_query(sql).unwrap();
        let (order, _) = sequence(&arranged(sql, &names).from.source);
        assert_eq!(order, sequence(&written.from.source).0, "{sql}");
    }
}

/// An outer join is the left side of the first join, however few rows another pair has.
#[test]
fn an_outer_join_comes_first() {
    let names = Names::default();
    let sql = "SELECT COUNT(*) FROM region JOIN nation ON nr = rk \
               JOIN (SELECT ck, cn FROM customer) c ON cn = nk, \
               lineitem LEFT JOIN orders ON lo = ok WHERE oc = ck";
    let query = arranged(sql, &names);
    let (order, on) = sequence(&query.from.source);
    assert_eq!(order[..2], ["lineitem", "orders"]);
    assert!(on, "{order:?}");
}

/// Joins with an ON each stay as written where another order would leave one without: here the
/// ON of `supplier` reads two tables.
#[test]
fn joins_by_an_expression_of_two_tables_stay_as_written() {
    let names = Names::default();
    let sql = "SELECT COUNT(*) FROM lineitem JOIN orders ON lo = ok \
               JOIN supplier ON lp + oc = sk JOIN nation ON nk = sn";
    let query = arranged(sql, &names);
    let (order, on) = sequence(&query.from.source);
    assert_eq!(order, ["lineitem", "orders", "supplier", "nation"]);
    assert!(on && query.where_.is_none());
}

/// A table that nothing equates with another comes last, joined on nothing.
#[test]
fn a_table_joined_by_nothing_comes_last() {
    let names = Names::default();
    let sql = "SELECT COUNT(*) FROM region, lineitem, orders WHERE lo = ok";
    let query = arranged(sql, &names);
    let (order, on) = sequence(&query.from.source);
    assert_eq!(order.last().map(String::as_str), Some("region"));
    assert!(!on);
}

/// What each branch of an OR has is taken out of it, however its branches order it: a branch of
/// that alone leaves nothing else, and an OR whose branches share nothing stays.
#[test]
fn what_each_branch_of_an_or_has_is_taken_out() {
    for (predicate, expected) in [
        (
            "(k = j AND a = 1) OR (b = 2 AND k = j)",
            "k = j AND (a = 1 OR b = 2)",
        ),
        ("(k = j AND a = 1) OR k = j", "k = j"),
        ("(k = j AND a = 1) OR k = i", "(k = j AND a = 1) OR k = i"),
    ] {
        let [sql, expected] =
            [predicate, expected].map(|predicate| format!("SELECT x FROM t WHERE {predicate}"));
        let mut query = parse_query(&sql).unwrap();
        query.where_.iter_mut().for_each(factor);
        assert_eq!(query, parse_query(&expected).unwrap(), "{sql}");
    }
}
