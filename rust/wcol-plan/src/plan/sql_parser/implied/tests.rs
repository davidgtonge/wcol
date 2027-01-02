use super::super::order_joins::tests::arranged_by_hash;
use super::super::{parse_query, Names};
use super::*;

fn arranged<'a>(sql: &'a str, names: &'a Names) -> Written<'a> {
    arranged_by_hash(sql, names, Some(100_000))
}

/// The tests the WHERE of `sql` gains, `sql` a query of TPC-H's shapes: each as SQL of its own.
fn implies(sql: &str, tests: &[&str]) {
    let names = Names::default();
    gains(sql, arranged(sql, &names), tests);
}

/// The same of the first value's subquery, or EXISTS, in the WHERE of `sql`.
fn implies_within(sql: &str, tests: &[&str]) {
    let names = Names::default();
    let mut query = arranged(sql, &names);
    let mut value = None;
    visit_mut(query.where_.as_mut().unwrap(), &mut |expr| {
        if let Expr::Subquery(found) | Expr::Exists { query: found, .. } = expr {
            value = Some((*found.query).clone());
        }
        value.is_none()
    });
    gains(sql, value.expect(sql), tests);
}

fn gains(sql: &str, query: Written<'_>, tests: &[&str]) {
    let mut found = query.where_.map_or_else(Vec::new, conjuncts);
    found.retain(|one| matches!(one, Expr::InQuery { query, .. } if query.most.is_some()));
    let sqls: Vec<_> = (tests.iter())
        .map(|test| format!("SELECT 1 FROM t WHERE {test}"))
        .collect();
    let mut expected: Vec<_> = (sqls.iter())
        .filter_map(|sql| parse_query(sql).expect(sql).where_)
        .collect();
    for test in found.iter_mut().chain(&mut expected) {
        plain(test);
    }
    assert_eq!(found, expected, "{sql}");
}

/// `test` as if no join implied it, and unnumbered.
fn plain(test: &mut Expr<'_>) {
    if let Expr::InQuery { query, .. } = test {
        (query.id, query.most) = (0, None);
        query.query.where_.iter_mut().for_each(|where_| {
            visit_mut(where_, &mut |expr| {
                plain(expr);
                true
            })
        });
    }
}

#[test]
fn a_large_tables_rows_are_tested_for_a_small_ones_keys() {
    let test = "lineitem.ls IN (SELECT supplier.sk FROM supplier WHERE supplier.sn = 7)";
    for from in [
        "lineitem JOIN supplier ON ls = sk WHERE sn = 7",
        "supplier JOIN lineitem ON sk = ls WHERE sn = 7",
        "lineitem, supplier WHERE sn = 7 AND ls = sk",
        "lineitem JOIN supplier ON ls = sk AND sn = 7",
    ] {
        implies(&format!("SELECT COUNT(*) FROM {from}"), &[test]);
    }
    implies(
        "SELECT COUNT(*) FROM lineitem AS l JOIN supplier AS s ON l.ls = s.sk WHERE s.sn = 7",
        &["l.ls IN (SELECT s.sk FROM supplier AS s WHERE s.sn = 7)"],
    );
}

/// TPC-H's query 5: suppliers are of the region's nations. So are customers, but testing every
/// order for theirs would keep too few of its rows from the join.
#[test]
fn a_small_table_has_sets_of_its_own() {
    implies(
        "SELECT COUNT(*) FROM lineitem, supplier, nation, region \
         WHERE ls = sk AND sn = nk AND nr = rk AND rname = 1",
        &[
            "lineitem.ls IN (SELECT supplier.sk FROM supplier WHERE supplier.sn IN \
           (SELECT nation.nk FROM nation WHERE nation.nr IN \
           (SELECT region.rk FROM region WHERE region.rname = 1)))",
        ],
    );
}

#[test]
fn no_set_is_tested_for_that_would_not_pay() {
    for from in [
        // Every supplier.
        "lineitem JOIN supplier ON ls = sk",
        // The large table's own predicates leave few rows.
        "lineitem JOIN supplier ON ls = sk WHERE sn = 7 AND lp = 3 AND lo = 5",
        // Both tables are small.
        "supplier JOIN nation ON sn = nk WHERE nr = 1",
    ] {
        implies(&format!("SELECT COUNT(*) FROM {from}"), &[]);
    }
}

/// A set of keys too far apart to be bits may prove too long a list, its step run for nothing: it
/// has to spare more rows for each that its step reads.
#[test]
fn a_set_of_keys_far_apart_has_more_to_spare() {
    for (from, set) in [
        ("orders ON lo = ok WHERE od = 1", Some(("lo", "ok"))),
        ("orders ON lw = ow WHERE od = 1", None),
        ("part ON lw = pw WHERE pn = 3", Some(("lw", "pw"))),
    ] {
        let (table, filter) = (&from[..from.find(' ').unwrap()], &from[from.len() - 6..]);
        let test = set.map(|(own, key)| {
            format!("lineitem.{own} IN (SELECT {table}.{key} FROM {table} WHERE {table}.{filter})")
        });
        let tests: Vec<&str> = test.iter().map(String::as_str).collect();
        implies(
            &format!("SELECT COUNT(*) FROM lineitem JOIN {from}"),
            &tests,
        );
    }
}

/// TPC-H's query 9: the lines and the parts' suppliers are both of a part, which makes them one
/// another's, so each is tested for the parts kept.
#[test]
fn a_set_is_tested_for_wherever_its_key_is_equated() {
    let of = |column: &str| format!("{column} IN (SELECT part.pk FROM part WHERE part.pn = 3)");
    implies(
        "SELECT COUNT(*) FROM lineitem JOIN orders ON lo = ok JOIN part ON pk = lp \
         WHERE pn = 3 AND lp = ow",
        &[&of("lineitem.lp"), &of("orders.ow")],
    );
}

/// TPC-H's query 8: of the lines of few parts, too few are left to read the orders for.
#[test]
fn a_set_spares_only_the_rows_that_cheaper_ones_keep() {
    let of_part = "lineitem.lp IN (SELECT part.pk FROM part WHERE part.pn = 3)";
    let of_order = "lineitem.lo IN (SELECT orders.ok FROM orders WHERE orders.od = 1)";
    for (tests, sets) in [
        ("pn = 3", &[of_part][..]),
        ("od = 1", &[of_order]),
        ("od = 1 AND pn = 3", &[of_part]),
    ] {
        let sql = format!(
            "SELECT COUNT(*) FROM lineitem JOIN orders ON lo = ok JOIN part ON lp = pk \
             WHERE {tests}"
        );
        implies(&sql, sets);
    }
}

/// Of a large table whose keys spread no wider than a small one's, a filter that keeps most of the
/// small one's keys keeps most rows. Of one whose keys spread wider, it may keep few.
#[test]
fn a_filter_that_keeps_most_keys_implies_no_set() {
    let names = Names::default();
    let most = |sql: &'static str| implied_most(&arranged(sql, &names), 0).unwrap().held;
    let orders = most("SELECT COUNT(*) FROM lineitem JOIN orders ON lo = ok WHERE od = 1");
    assert!(orders < 1_500_000, "{orders} of 1,500,000 orders");
    let nations = most("SELECT COUNT(*) FROM lineitem JOIN nation ON ls = nk WHERE nr = 1");
    assert!(nations > 25, "{nations} of 25 nations");
}

/// TPC-H's query 9: a LIKE is taken to keep 90,000 parts, though it may keep few. The step that
/// finds them counts them, and stops past what is worth testing for.
#[test]
fn a_guess_does_not_bound_a_set() {
    let sql = "SELECT COUNT(*) FROM lineitem JOIN part ON lp = pk WHERE pn > 7";
    implies(
        sql,
        &["lineitem.lp IN (SELECT part.pk FROM part WHERE part.pn > 7)"],
    );
    let names = Names::default();
    let most = conjuncts(arranged(sql, &names).where_.unwrap())
        .into_iter()
        .find_map(|one| match one {
            Expr::InQuery { query, .. } => query.most,
            _ => None,
        });
    assert!(most.as_ref().unwrap().held > 90_000, "{most:?}");
}

/// A VALUES has no footers to tell its keys' type and number by: no set is made of it, or tested on
/// it. The other tables' are.
#[test]
fn a_values_implies_no_set() {
    for from in [
        "lineitem JOIN (VALUES (1), (2)) AS v (k) ON ls = k WHERE k < 2",
        "lineitem JOIN supplier ON ls = sk JOIN (VALUES (1), (2)) AS v (k) ON sk = k WHERE k < 2",
        "lineitem JOIN range(1, 3) AS v (k) ON ls = k WHERE k < 2",
    ] {
        implies(&format!("SELECT COUNT(*) FROM {from}"), &[]);
    }
    implies(
        "WITH v (k) AS (VALUES (1), (2)) SELECT COUNT(*) FROM lineitem JOIN v ON ls = k WHERE k < 2",
        &[],
    );
    implies(
        "SELECT COUNT(*) FROM lineitem JOIN supplier ON ls = sk \
         JOIN (VALUES (1), (2)) AS v (k) ON sk = k WHERE k < 2 AND sn = 7",
        &["lineitem.ls IN (SELECT supplier.sk FROM supplier WHERE supplier.sn = 7)"],
    );
}

/// What waiting for a graph is worth is the host's to say, and a set of three steps waits thrice.
/// A host that says nothing waits for none.
#[test]
fn a_set_repays_each_graph_it_waits_for() {
    let one = "SELECT COUNT(*) FROM lineitem JOIN supplier ON ls = sk WHERE sn = 7";
    let three = "SELECT COUNT(*) FROM lineitem, supplier, nation, region \
                 WHERE ls = sk AND sn = nk AND nr = rk AND rname = 1";
    let tested = |sql: &str, graph_rows| {
        let names = Names::default();
        implied_most(&arranged_by_hash(sql, &names, graph_rows), 0).is_some()
    };
    // Each spares the join most of lineitem's 6,000,000 rows.
    for (graph_rows, repays) in [
        (Some(100_000), (true, true)),
        (Some(4_000_000), (true, false)),
        (Some(7_000_000), (false, false)),
        (None, (false, false)),
    ] {
        let found = (tested(one, graph_rows), tested(three, graph_rows));
        assert_eq!(found, repays, "{graph_rows:?}");
    }
}

/// A row that an outer join, or an ANTI JOIN, keeps for its lack of a match must reach the join.
#[test]
fn only_an_inner_join_implies_a_set() {
    for join in ["LEFT", "RIGHT", "FULL", "ANTI", "SEMI"] {
        let sql = format!(
            "SELECT COUNT(*) FROM lineitem {join} JOIN \
             (SELECT * FROM supplier WHERE sn = 7) AS s ON ls = s.sk"
        );
        implies(&sql, &[]);
    }
    for on in ["ls + 0 = sk", "ls IS NOT DISTINCT FROM sk", "ls < sk"] {
        let sql = format!("SELECT COUNT(*) FROM lineitem JOIN supplier ON {on} WHERE sn = 7");
        implies(&sql, &[]);
    }
}

#[test]
fn a_set_left_out_leaves_the_rest_as_it_was() {
    let sql = "SELECT COUNT(*) FROM lineitem JOIN supplier ON ls = sk WHERE sn = 7 AND lp <> 3";
    let names = Names::default();
    let mut query = arranged(sql, &names);
    let with = query.where_.clone().map_or_else(Vec::new, conjuncts);
    assert!(implied_most(&query, 0).is_some());
    left_out(&mut query, 0);
    assert_eq!(implied_most(&query, 0), None);
    let without = query.where_.map_or_else(Vec::new, conjuncts);
    assert_eq!(without, with[..with.len() - 1]);
}

/// TPC-H's query 17: the average is asked of the parts kept, and no other part's rows are grouped
/// for it, though both queries read `lineitem`.
#[test]
fn a_values_rows_are_tested_for_the_keys_it_is_asked_of() {
    let test = "lineitem.lp IN (SELECT \"#o3\".pk FROM part AS \"#o3\" WHERE \"#o3\".pn = 7)";
    let average = "(SELECT AVG(ls) FROM lineitem WHERE lp = pk)";
    for from in [
        "lineitem JOIN part ON lp = pk WHERE pn = 7",
        "lineitem, part WHERE lp = pk AND pn = 7",
    ] {
        let sql = format!("SELECT COUNT(*) FROM {from} AND ls < {average}");
        implies_within(&sql, &[test]);
        // It is worth no less where an OR reads it: a row that `pn = 7` drops asks for none.
        let sql = format!("SELECT COUNT(*) FROM {from} AND (lo = 1 OR ls < {average})");
        implies_within(&sql, &[test]);
    }
}

/// TPC-H's query 20: what the outer query tests its key for, the inner's equal key is in too.
#[test]
fn a_values_rows_are_tested_for_the_set_its_key_is_in() {
    let test = "lineitem.lp IN (SELECT \"#o3\".pk FROM part AS \"#o3\" WHERE \"#o3\".pn = 7)";
    let of = |set: &str| {
        format!(
            "SELECT COUNT(*) FROM customer WHERE ck IN (SELECT pk FROM part WHERE {set}) \
             AND cn > (SELECT SUM(ls) FROM lineitem WHERE lp = ck)"
        )
    };
    implies_within(&of("pn = 7"), &[test]);
    implies_within(&of("pn = 7 LIMIT 5"), &[]);
}

#[test]
fn a_value_gains_no_test_that_its_reader_does_not_make_of_every_row() {
    let average = "(SELECT AVG(ls) FROM lineitem WHERE lp = pk)";
    for sql in [
        // No key is dropped.
        format!("SELECT COUNT(*) FROM part WHERE pn < {average}"),
        // A part that `pn = 7` drops may be asked for.
        format!("SELECT COUNT(*) FROM part WHERE pn = 7 OR pn < {average}"),
        format!("SELECT COUNT(*) FROM part WHERE NOT (pn = 7 AND pn < {average})"),
        // The average is of every key.
        "SELECT COUNT(*) FROM part WHERE pn = 7 AND pn < (SELECT AVG(ls) FROM lineitem)".into(),
        "SELECT COUNT(*) FROM part WHERE pn = 7 AND pn < (SELECT AVG(ls) FROM lineitem WHERE lp <> pk)"
            .into(),
        // It reads a key of its own WITH.
        "SELECT COUNT(*) FROM part WHERE pn = 7 AND pn < \
         (WITH part AS (SELECT * FROM lineitem) SELECT AVG(ls) FROM part WHERE lp = pk)"
            .into(),
    ] {
        implies_within(&sql, &[]);
    }
}

/// TPC-H's query 4: only the orders of its dates are looked for among the lines.
#[test]
fn an_exists_rows_are_tested_for_the_keys_it_is_asked_of() {
    let test = "lineitem.lp IN (SELECT \"#o1\".pk FROM part AS \"#o1\" WHERE \"#o1\".pn = 7)";
    let lines = "EXISTS (SELECT * FROM lineitem WHERE lp = pk AND ls < lo)";
    for sql in [
        format!("SELECT COUNT(*) FROM part WHERE pn = 7 AND {lines}"),
        format!("SELECT COUNT(*) FROM part WHERE pn = 7 AND NOT {lines}"),
        format!("SELECT COUNT(*) FROM part WHERE pn = 7 AND (pk = 1 OR {lines})"),
        // Whatever else its rows are looked for by.
        "SELECT COUNT(*) FROM part WHERE pn = 7 AND EXISTS \
         (SELECT * FROM lineitem WHERE lp = pk AND ls <> pn)"
            .into(),
    ] {
        implies_within(&sql, &[test]);
    }
    let day = "DATE '1993-07-01'";
    let test =
        format!("lineitem.lp IN (SELECT \"#o1\".pk FROM part AS \"#o1\" WHERE \"#o1\".pn = {day})");
    let sql = format!("SELECT COUNT(*) FROM part WHERE pn = {day} AND {lines}");
    implies_within(&sql, &[&test]);
}

/// What a query asks of a table that is not INNER JOINed by its own name is not asked of the
/// subquery's table of that name.
#[test]
fn a_subquerys_table_is_not_the_outer_one_of_its_name() {
    let test = "lineitem.lp IN (SELECT \"#o5\".pk FROM part AS \"#o5\" WHERE \"#o5\".pn = 7)";
    for joined in [
        "part, (SELECT oc, od FROM orders) AS orders WHERE orders.oc = pk",
        "supplier LEFT JOIN orders ON oc = sk JOIN part ON pk = sk WHERE sn > 0",
    ] {
        let sql = format!(
            "SELECT COUNT(*) FROM {joined} AND orders.od = 1 AND pn = 7 \
             AND EXISTS (SELECT * FROM lineitem, orders WHERE lo = ok AND lp = pk)"
        );
        implies_within(&sql, &[test]);
    }
}

/// TPC-H's query 21: two EXISTS of one table gain the same test, names and all, as one read of it
/// then still finds both's rows.
#[test]
fn two_exists_of_a_table_gain_the_same_test() {
    let sql = "SELECT COUNT(*) FROM part WHERE pn = 7 \
               AND EXISTS (SELECT * FROM lineitem WHERE lp = pk AND ls <> pn) \
               AND NOT EXISTS (SELECT * FROM lineitem WHERE lp = pk AND ls <> pn AND lo = 1)";
    let names = Names::default();
    let mut query = arranged(sql, &names);
    let mut tests = Vec::new();
    visit_mut(query.where_.as_mut().unwrap(), &mut |expr| {
        if let Expr::Exists { query, .. } = expr {
            let asked = query.query.where_.clone().map_or_else(Vec::new, conjuncts);
            tests.extend(
                asked
                    .into_iter()
                    .filter(|one| matches!(one, Expr::InQuery { .. })),
            );
        }
        true
    });
    tests.iter_mut().for_each(plain);
    assert_eq!(tests.len(), 2);
    assert_eq!(tests[0], tests[1]);
}

#[test]
fn an_exists_gains_no_test_that_would_drop_an_answer_or_a_fused_read() {
    for sql in [
        // A part that `pn = 7` drops may be asked for.
        "SELECT COUNT(*) FROM part WHERE pn = 7 OR EXISTS (SELECT * FROM lineitem WHERE lp = pk)",
        // One read of the table finds both queries' rows.
        "SELECT COUNT(*) FROM lineitem AS a WHERE a.ls = 7 AND EXISTS \
         (SELECT * FROM lineitem AS b WHERE b.lp = a.lp AND b.lo = 1)",
    ] {
        implies_within(sql, &[]);
    }
}

/// The step that finds a set stops past what the rows it would spare repay.
#[test]
fn a_set_lists_no_more_values_than_its_rows_repay() {
    let most = |lines: &str| {
        let sql = format!(
            "SELECT COUNT(*) FROM orders WHERE od = 7 AND EXISTS \
             (SELECT * FROM lineitem WHERE lo = ok {lines})"
        );
        let names = Names::default();
        let query = arranged(&sql, &names);
        (0..4)
            .find_map(|id| implied_most(&query, id))
            .unwrap()
            .listed
    };
    let (every, some) = (most(""), most("AND ls < 9"));
    assert!(some < every, "{some} of {every}");
}

/// Nor is a set in another held to what its own small table's rows would repay: of 25 nations that
/// would be none.
#[test]
fn a_set_in_another_may_list_what_the_outermost_repays() {
    let sql = "SELECT COUNT(*) FROM lineitem, supplier, nation, region \
               WHERE ls = sk AND sn = nk AND nr = rk AND rname = 1";
    let names = Names::default();
    let query = arranged(sql, &names);
    let mosts: Vec<_> = (0..8)
        .filter_map(|id| implied_most(&query, id).map(|most| most.listed))
        .collect();
    assert!(!mosts.is_empty() && !mosts.contains(&0), "{mosts:?}");
}
