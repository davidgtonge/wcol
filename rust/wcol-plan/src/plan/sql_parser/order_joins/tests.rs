use super::super::{arrange, parse_query, KeyKind, Names, TableShape};
use super::*;
use wcol_data::catalog::PhysicalType;

/// TPC-H's shapes, the rows of scale 1, each key's values those of the table it numbers, and a key
/// drawn at random in `lineitem`, `orders` and `part`, and `ls` again as an INT32. Where keys are `repeated`, each has one value
/// fewer than the table it numbers has rows, so that no join looks those up.
fn tables(repeated: bool) -> Vec<TableShape<'static>> {
    let spread = |values: u64| match values {
        6_000_000 if repeated => 1_499_999,
        5 | 25 | 10_000 | 150_000 | 300_000 if repeated => values - 1,
        values => values,
    };
    let table = |name, rows, columns: &[(&'static str, u64)]| {
        let values: Vec<u64> = columns.iter().map(|(_, values)| spread(*values)).collect();
        TableShape {
            name,
            columns: columns.iter().map(|(name, _)| *name).collect(),
            #[cfg(feature = "trino")]
            alike: Vec::new(),
            key: Box::new(|_| Some(KeyKind::Integer)),
            stored: (columns.iter())
                .map(|(name, _)| match *name {
                    "li" => PhysicalType::Int32,
                    _ => PhysicalType::Int64,
                })
                .collect(),
            rows,
            values: Box::new(move |at| Some(values[at])),
        }
    };
    vec![
        table(
            "lineitem",
            6_000_000,
            &[
                ("lo", 6_000_000),
                ("ls", 10_000),
                ("lp", 300_000),
                ("lw", 1 << 62),
                ("li", 10_000),
            ],
        ),
        table(
            "orders",
            1_500_000,
            &[
                ("ok", 6_000_000),
                ("oc", 150_000),
                ("od", 2_400),
                ("ow", 1 << 62),
            ],
        ),
        table("customer", 150_000, &[("ck", 150_000), ("cn", 25)]),
        table("supplier", 10_000, &[("sk", 10_000), ("sn", 25)]),
        table(
            "part",
            300_000,
            &[("pk", 300_000), ("pn", 290_000), ("pw", 1 << 62)],
        ),
        table("nation", 25, &[("nk", 25), ("nr", 5)]),
        table("region", 5, &[("rk", 5), ("rname", 5)]),
    ]
}

pub(in super::super) fn arranged<'a>(sql: &'a str, names: &'a Names) -> Written<'a> {
    arranged_with(sql, names, Some(100_000))
}

/// [`arranged`] for a host to which one more graph is worth `graph_rows`.
pub(in super::super) fn arranged_with<'a>(
    sql: &'a str,
    names: &'a Names,
    graph_rows: Option<u64>,
) -> Written<'a> {
    arranged_of(sql, &tables(false), names, graph_rows)
}

/// [`arranged_with`] of tables whose keys are repeated ([`tables`]): each JOIN a hash join.
pub(in super::super) fn arranged_by_hash<'a>(
    sql: &'a str,
    names: &'a Names,
    graph_rows: Option<u64>,
) -> Written<'a> {
    arranged_of(sql, &tables(true), names, graph_rows)
}

fn arranged_of<'a>(
    sql: &'a str,
    tables: &[TableShape<'_>],
    names: &'a Names,
    graph_rows: Option<u64>,
) -> Written<'a> {
    let mut query = parse_query(sql).unwrap();
    arrange(&mut query, tables, names, graph_rows).expect(sql);
    query
}

/// The conjuncts of the WHERE of `query`, but for those that test for a set its joins imply.
fn asked(query: Written<'_>) -> Vec<Expr<'_>> {
    let mut all = query.where_.map_or_else(Vec::new, conjuncts);
    all.retain(|one| !matches!(one, Expr::InQuery { query, .. } if query.most.is_some()));
    all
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
        let query = arranged_by_hash(&sql, &names, Some(100_000));
        let (order, on) = sequence(&query.from.source);
        assert!(on, "{from}: {order:?}");
        let at = |name: &str| order.iter().position(|own| own == name).unwrap();
        assert!(at("region") < 2 && at("nation") < 2, "{from}: {order:?}");
        let apart = at("customer").abs_diff(at("supplier"));
        assert!(apart > 1, "{from}: {order:?}");
        // What is left of the WHERE is each table's own.
        assert_eq!(asked(query).len(), 2);
    }
}

/// TPC-H's query 9: nation and supplier make the fewest rows of any two, but every row of lineitem
/// comes next. Its few orders come first instead, and what drops none of its rows last.
#[test]
fn the_smallest_join_does_not_come_first_where_it_leads_to_a_large_one() {
    let names = Names::default();
    let sql = "SELECT COUNT(*) FROM nation, supplier, lineitem, orders \
               WHERE nk = sn AND sk = ls AND lo = ok AND od = 5";
    let (order, on) = sequence(&arranged(sql, &names).from.source);
    assert_eq!(order, ["lineitem", "orders", "supplier", "nation"]);
    assert!(on);
}

/// A query of one row that nothing equates with a table comes last, wherever it is written: before
/// them, it would be joined to every row of the first.
#[test]
fn what_nothing_equates_comes_last() {
    let one = "(SELECT MAX(od) AS top FROM orders) m";
    for from in [
        format!("{one}, lineitem, orders"),
        format!("lineitem, {one}, orders"),
        format!("lineitem, orders, {one}"),
    ] {
        let names = Names::default();
        let sql = format!("SELECT COUNT(*) FROM {from} WHERE lo = ok AND ls < m.top");
        let (order, _) = sequence(&arranged(&sql, &names).from.source);
        assert_eq!(order, ["lineitem", "orders", "?"], "{from}");
    }
}

/// Of orders that make as many rows, the one from the table written first is taken.
#[test]
fn a_tie_goes_to_the_table_written_first() {
    for from in [
        "nation n1, nation n2, nation n3",
        "nation n3, nation n1, nation n2",
    ] {
        let names = Names::default();
        let sql = format!(
            "SELECT COUNT(*) FROM {from} WHERE n1.nk = n2.nk AND n2.nk = n3.nk AND n1.nk = n3.nk"
        );
        let source = arranged(&sql, &names).from.source;
        let written: Vec<_> = from
            .split(", ")
            .map(|table| &table["nation ".len()..])
            .collect();
        let joined: Vec<_> = (tables_of(&source, None).into_iter())
            .map(|name| name.0)
            .collect();
        assert_eq!(joined, written);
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
    assert_eq!(asked(query).len(), 3);
}

/// Two tables, and an outer join's sides, stay as written.
#[test]
fn other_joins_stay_as_written() {
    for sql in [
        "SELECT COUNT(*) FROM lineitem, orders WHERE lo = ok",
        "SELECT COUNT(*) FROM lineitem LEFT JOIN orders ON lo = ok LEFT JOIN customer ON oc = ck",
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
        assert_factored(predicate, expected);
    }
}

/// TPC-DS's queries 13 and 48: an OR beside other conditions gives the equality that joins two
/// tables, and keeps a test of one table that its branches share too.
#[test]
fn an_or_beside_other_conditions_gives_the_equality_that_joins() {
    let either = "((t.k = u.k AND t.c = 1 AND u.b = 2) OR (u.b = 3 AND t.k = u.k AND t.c = 1))";
    let rest = "((t.c = 1 AND u.b = 2) OR (u.b = 3 AND t.c = 1))";
    for (predicate, expected) in [
        (
            format!("t.a = 1 AND {either}"),
            format!("t.a = 1 AND t.k = u.k AND {rest}"),
        ),
        // Each OR joins two tables of its own.
        (
            format!("{either} AND ((u.j = v.j AND v.a = 1) OR (u.j = v.j AND v.a = 2))"),
            format!("t.k = u.k AND {rest} AND u.j = v.j AND (v.a = 1 OR v.a = 2)"),
        ),
        // Both columns of a key of two.
        (
            "t.a = 1 AND ((t.k = u.k AND t.j = u.j AND u.b = 2) OR (t.k = u.k AND t.j = u.j))"
                .into(),
            "t.a = 1 AND t.k = u.k AND t.j = u.j".into(),
        ),
    ] {
        assert_factored(&predicate, &expected);
    }
}

/// TPC-DS's query 85, where `t` and `u` are each joined to `v`: an equality that a join does not
/// need stays in its OR, as does one of more than two columns.
#[test]
fn an_or_beside_other_conditions_keeps_what_joins_nothing_new() {
    for predicate in [
        "t.k = v.k AND u.k = v.k AND ((t.a = u.a AND t.b = 1) OR (t.a = u.a AND t.b = 2))",
        "t.k + 1 = u.k AND ((t.a = u.a AND t.b = 1) OR (t.a = u.a AND t.b = 2))",
        "t.c = 1 AND ((CAST(t.a AS BIGINT) = u.a AND t.b = 1) OR (CAST(t.a AS BIGINT) = u.a AND t.b = 2))",
        "t.c = 1 AND ((t.a = t.b AND u.b = 1) OR (t.a = t.b AND u.b = 2))",
        "t.c = 1 AND ((t.a = u.a AND t.b = 1) OR (t.a = u.b AND t.b = 2))",
        // `o` is a table of the query around this one.
        "t.c = 1 AND ((t.a = o.a AND t.b = 1) OR (t.a = o.a AND t.b = 2))",
    ] {
        assert_factored(predicate, predicate);
    }
}

/// An equality in the ON joins two tables for an OR of the WHERE too: the OR stays, beside what it
/// asks of `lineitem`.
#[test]
fn an_or_keeps_the_equality_of_tables_an_on_joins() {
    let either = "((lp = oc AND lw = 1) OR (lp = oc AND lw = 2))";
    let sql = format!("SELECT ow FROM lineitem JOIN orders ON lo = ok WHERE od = 1 AND {either}");
    let names = Names::default();
    let predicates = asked(arranged(&sql, &names));
    let ors = predicates.iter().filter(|one| matches!(one, Expr::Or(..)));
    assert_eq!((predicates.len(), ors.count()), (3, 2));
}

/// Asserts that [`factor`] makes `expected` of `predicate`, the WHERE of a query of three tables.
fn assert_factored(predicate: &str, expected: &str) {
    let [sql, expected] =
        [predicate, expected].map(|predicate| format!("SELECT x FROM t WHERE {predicate}"));
    let mut query = parse_query(&sql).unwrap();
    let tables = [Ident("t"), Ident("u"), Ident("v")];
    factor(query.where_.iter_mut().collect(), &tables);
    assert_eq!(query, parse_query(&expected).unwrap(), "{sql}");
}

/// An OR of two tables asks each for what every one of its branches does, and stays. One of which a
/// branch asks nothing may have any rows, and so may one read only beside another or a subquery.
#[test]
fn an_or_asks_each_table_what_every_branch_does() {
    let both = "(t.a = 1 AND u.b = 2) OR (u.b = 3 AND t.a = 4 AND t.c > u.d)";
    let asked = format!("({both}) AND (t.a = 1 OR t.a = 4) AND (u.b = 2 OR u.b = 3)");
    for (predicate, expected) in [
        (both, &asked[..]),
        (
            "(t.a = 1 AND u.b = 2) OR t.a = 3",
            "((t.a = 1 AND u.b = 2) OR t.a = 3) AND (t.a = 1 OR t.a = 3)",
        ),
        ("t.a = 1 OR u.b = 2", "t.a = 1 OR u.b = 2"),
        ("t.a = 1 OR t.c = 2", "t.a = 1 OR t.c = 2"),
        ("t.a = u.b OR t.a > u.d", "t.a = u.b OR t.a > u.d"),
        (
            "(1 = 1 AND u.b = 2) OR (t.a = 3 AND u.b > t.c)",
            "(1 = 1 AND u.b = 2) OR (t.a = 3 AND u.b > t.c)",
        ),
        // What might fail on a row is not asked of rows a join might have dropped.
        (
            "(6 / t.a = 1 AND u.b > t.c) OR (CAST(t.e AS BIGINT) = 3 AND u.b < t.c)",
            "(6 / t.a = 1 AND u.b > t.c) OR (CAST(t.e AS BIGINT) = 3 AND u.b < t.c)",
        ),
        (
            "(t.a IN (SELECT x FROM v) AND u.b > t.c) OR (t.a = 3 AND u.b < t.c)",
            "(t.a IN (SELECT x FROM v) AND u.b > t.c) OR (t.a = 3 AND u.b < t.c)",
        ),
    ] {
        let [sql, expected] =
            [predicate, expected].map(|predicate| format!("SELECT x FROM t WHERE {predicate}"));
        let mut query = parse_query(&sql).unwrap();
        let where_ = query.where_.as_mut().unwrap();
        ask_each_table(where_, &[Ident("t"), Ident("u")]);
        assert_eq!(query, parse_query(&expected).unwrap(), "{sql}");
    }
}

/// TPC-H's query 7: two nations, of which each branch of an OR names one of each, have each a
/// filter of their own.
#[test]
fn an_or_of_two_joined_tables_filters_both() {
    let names = Names::default();
    let sql = "SELECT COUNT(*) FROM supplier, lineitem, orders, customer, nation n1, nation n2 \
               WHERE sk = ls AND ok = lo AND ck = oc AND sn = n1.nk AND cn = n2.nk \
               AND ((n1.nr = 1 AND n2.nr = 2) OR (n1.nr = 2 AND n2.nr = 1))";
    let query = arranged(sql, &names);
    let (order, on) = sequence(&query.from.source);
    assert!(on, "{order:?}");
    let predicates = asked(query);
    let own = |table| (predicates.iter()).filter(move |p| reads_only(p, &[Ident(table)]));
    assert_eq!(predicates.len(), 3);
    assert_eq!((own("n1").count(), own("n2").count()), (1, 1));
}

/// What an OR asks of each table is not counted beside it: the join has the rows it had.
#[test]
fn what_an_or_asks_of_each_table_leaves_the_estimate() {
    let rows = |either: &str| {
        let sql = format!("SELECT ok FROM lineitem, orders WHERE lo = ok AND ({either})");
        let tables = tables(false);
        let known = (tables.iter())
            .map(|table| Known {
                name: Ident(table.name),
                rows: table.rows as f64,
                shape: Some(table),
            })
            .collect();
        let names = Names::default();
        let scope = Scope {
            names: &names,
            known,
            graph_rows: None,
        };
        order(&mut parse_query(&sql).unwrap(), &scope)
    };
    let asked = "(lineitem.ls = 1 AND orders.od = 2) OR (lineitem.ls = 3 AND orders.od = 4)";
    let not_asked = "(lineitem.ls = 1 AND orders.od = 2) OR lineitem.lp = orders.oc";
    assert_eq!(rows(asked), rows(not_asked));
}
