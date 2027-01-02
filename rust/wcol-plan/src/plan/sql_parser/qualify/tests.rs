use super::super::order_joins::tests::arranged;
use super::super::{parse_query, unnest, KeyKind, Names, TableShape};
use super::*;
use wcol_data::catalog::PhysicalType;

fn tables() -> Vec<TableShape<'static>> {
    let table = |name, columns: &[&'static str]| TableShape {
        name,
        columns: columns.to_vec(),
        #[cfg(feature = "trino")]
        alike: Vec::new(),
        key: Box::new(|_| Some(KeyKind::Integer)),
        stored: vec![PhysicalType::Int64; columns.len()],
        rows: 1,
        values: Box::new(|_| None),
    };
    vec![
        table("a", &["ak", "x", "both"]),
        table("b", &["bk", "y", "both"]),
        table("c", &["ck", "z"]),
    ]
}

/// `sql` qualified is `expected`, as written, but for the names `sql`'s results keep.
fn qualifies(sql: &str, expected: &str) {
    let names = Names::default();
    let mut query = parse_query(sql).unwrap();
    qualify(&mut query, &tables(), &names).expect(sql);
    assert_eq!(query, parse_query(expected).unwrap(), "{sql}");
}

#[test]
fn a_column_of_one_of_several_tables_is_named_with_it() {
    qualifies(
        "SELECT x, Y FROM a, b WHERE ak = bk AND a.both = 1 ORDER BY z",
        "SELECT a.x, b.Y FROM a, b WHERE a.ak = b.bk AND a.both = 1 ORDER BY z",
    );
    qualifies(
        "SELECT x FROM a t JOIN b ON ak = bk",
        "SELECT t.x FROM a t JOIN b ON t.ak = b.bk",
    );
    // One table's columns need no more than their names.
    let alone = "SELECT x FROM a WHERE ak = 1 ORDER BY x";
    qualifies(alone, alone);
}

#[test]
fn a_column_of_a_nested_query_is_named_with_it() {
    qualifies(
        "WITH w (n) AS (SELECT ak FROM a) SELECT n, m FROM w, (SELECT bk AS m, y FROM b) d",
        "WITH w (n) AS (SELECT ak FROM a) SELECT w.n, d.m FROM w, (SELECT bk AS m, y FROM b) d",
    );
    qualifies(
        "SELECT z, x FROM (SELECT * FROM a) d, c",
        "SELECT c.z, d.x FROM (SELECT * FROM a) d, c",
    );
}

#[test]
fn a_subquerys_column_of_an_outer_table_is_named_with_it() {
    qualifies(
        "SELECT x FROM a WHERE EXISTS (SELECT 1 FROM b WHERE bk = ak AND both = 2)",
        "SELECT x FROM a WHERE EXISTS (SELECT 1 FROM b WHERE bk = a.ak AND both = 2)",
    );
    // The nearest table of the name is the subquery's own.
    let own = "SELECT x FROM a WHERE x > (SELECT AVG(x) FROM a)";
    qualifies(own, own);
}

/// A query without a name that a subquery's column may be of is given one.
#[test]
fn a_subquerys_column_of_an_unnamed_query_is_named_with_it() {
    let sql =
        "SELECT COUNT(*) FROM (SELECT ak, x FROM a) WHERE EXISTS (SELECT 1 FROM c WHERE ck = ak)";
    let names = Names::default();
    let mut query = parse_query(sql).unwrap();
    qualify(&mut query, &tables(), &names).expect(sql);
    let name = query.alias.expect("a name").0;
    let expected = format!(
        "SELECT COUNT(*) FROM (SELECT ak, x FROM a) AS \"{name}\" \
         WHERE EXISTS (SELECT 1 FROM c WHERE ck = \"{name}\".ak)"
    );
    assert_eq!(query, parse_query(&expected).unwrap());
    qualifies(
        "SELECT x FROM (SELECT x FROM a)",
        "SELECT x FROM (SELECT x FROM a)",
    );
}

#[test]
fn an_alias_is_not_a_column() {
    qualifies(
        "SELECT x + 1 AS both, COUNT(*) AS n FROM a, b GROUP BY x ORDER BY both, n",
        "SELECT a.x + 1 AS both, COUNT(*) AS n FROM a, b GROUP BY a.x ORDER BY 1, 2",
    );
    // An aggregate reads columns alone.
    qualifies(
        "SELECT SUM(x) AS x FROM a, b HAVING SUM(x) > 1 AND x > 2 ORDER BY SUM(x), x",
        "SELECT SUM(a.x) AS x FROM a, b HAVING SUM(a.x) > 1 AND SUM(a.x) > 2 ORDER BY SUM(a.x), 1",
    );
    // GROUP BY names a column first, then an alias, which is its expression.
    qualifies(
        "SELECT x + 1 AS y, x + 2 AS n, COUNT(*) AS c FROM a, b GROUP BY y, n",
        "SELECT a.x + 1 AS y, a.x + 2 AS n, COUNT(*) AS c FROM a, b GROUP BY b.y, a.x + 2",
    );
}

/// An alias alone in ORDER BY is the place of its item, whatever else has its name, and as a part of
/// a key, in an aggregate or in a window it is none.
#[test]
fn an_alias_alone_in_order_by_is_its_place() {
    qualifies(
        "SELECT x, ak AS x FROM a ORDER BY X DESC NULLS FIRST, a.x, x + 0",
        "SELECT x, ak AS x FROM a ORDER BY 2 DESC NULLS FIRST, a.x, x + 0",
    );
    qualifies(
        "SELECT x, SUM(y) AS x, ROW_NUMBER() OVER (ORDER BY x) AS r FROM a, b GROUP BY x ORDER BY SUM(x), x",
        "SELECT a.x, SUM(b.y) AS x, ROW_NUMBER() OVER (ORDER BY a.x) AS r FROM a, b GROUP BY a.x \
         ORDER BY SUM(a.x), 2",
    );
    // In each query for itself.
    qualifies(
        "WITH w AS (SELECT x, ak AS n FROM a ORDER BY n LIMIT 1) \
         SELECT ak FROM a WHERE ak IN (SELECT bk AS y FROM b ORDER BY y LIMIT 2)",
        "WITH w AS (SELECT x, ak AS n FROM a ORDER BY 2 LIMIT 1) \
         SELECT ak FROM a WHERE ak IN (SELECT bk AS y FROM b ORDER BY 1 LIMIT 2)",
    );
}

/// Of two items of one alias, every clause names the last, as does DISTINCT ON, which reads its rows
/// in the order of ORDER BY. A group's key of that name goes before both in HAVING.
#[test]
fn an_alias_given_twice_is_the_last_ones() {
    qualifies(
        "SELECT ak AS n, x AS n, ak AS m FROM a ORDER BY n DESC, m",
        "SELECT ak AS n, x AS n, ak AS m FROM a ORDER BY 2 DESC, 3",
    );
    qualifies(
        "SELECT DISTINCT ON (n) ak AS n, x AS n FROM a ORDER BY n, ak",
        "SELECT ak AS n, x AS n FROM a \
         QUALIFY row_number() OVER (PARTITION BY x ORDER BY x, ak) = 1 ORDER BY 2, ak",
    );
    qualifies(
        "SELECT COUNT(*) AS n, SUM(x) AS n FROM a, b GROUP BY bk HAVING n > 1 ORDER BY n + 1",
        "SELECT COUNT(*) AS n, SUM(a.x) AS n FROM a, b GROUP BY b.bk HAVING SUM(a.x) > 1 \
         ORDER BY SUM(a.x) + 1",
    );
    // One table's too, but for a name that is a column's within a key of ORDER BY.
    qualifies(
        "SELECT ak AS n, -ak AS N, ak AS x, -ak AS x FROM a QUALIFY n > 1 ORDER BY n + x",
        "SELECT ak AS n, -ak AS N, ak AS x, -ak AS x FROM a QUALIFY -ak > 1 ORDER BY -ak + x",
    );
    qualifies(
        "SELECT COUNT(*) AS x, SUM(ak) AS x FROM a, b GROUP BY x HAVING x > 1",
        "SELECT COUNT(*) AS x, SUM(a.ak) AS x FROM a, b GROUP BY a.x HAVING a.x > 1",
    );
    qualifies(
        "SELECT ak + 1 AS n, x + 1 AS n, MAX(ak) AS n FROM a GROUP BY ROLLUP (n)",
        "SELECT ak + 1 AS n, x + 1 AS n, MAX(ak) AS n FROM a GROUP BY ROLLUP (x + 1)",
    );
}

/// The place counts the columns of a `*` before it, as the table has them.
#[test]
fn a_star_before_an_alias_is_counted_by_its_columns() {
    qualifies(
        "SELECT *, ak + 1 AS x FROM a ORDER BY x",
        "SELECT ak, x, both, ak + 1 AS x FROM a ORDER BY 4",
    );
    qualifies(
        "SELECT x, a.*, bk AS x FROM a, b ORDER BY x DESC",
        "SELECT a.x, a.ak, a.x, a.both, b.bk AS x FROM a, b ORDER BY 5 DESC",
    );
    qualifies(
        "SELECT * EXCLUDE (x), ak + 1 AS x FROM a ORDER BY x",
        "SELECT ak, both, ak + 1 AS x FROM a ORDER BY 3",
    );
    // Nothing tells how many columns this one has.
    let unknown = "SELECT *, k + 1 AS x FROM elsewhere ORDER BY x";
    qualifies(unknown, unknown);
}

/// Of a set operation's two columns of one name, ORDER BY names the first, and not the one that the
/// query it may be rewritten as has as an alias.
#[test]
fn a_name_of_a_set_operation_is_its_first_column_of_it() {
    for (op, order) in [
        ("INTERSECT", "1"),
        ("EXCEPT", "1"),
        ("UNION", "1"),
        ("UNION ALL", "x"),
    ] {
        let sql = format!("SELECT x, ak AS x FROM a {op} SELECT x, ak FROM a ORDER BY");
        qualifies(&format!("{sql} x"), &format!("{sql} {order}"));
    }
}

/// Each rewrite that gives the SELECT items their own names as aliases, and so may give an earlier
/// one the alias that ORDER BY has, leaves it the place of the item it had.
#[test]
fn no_rewrite_orders_by_another_result_of_the_same_name() {
    let given = "supplier, nation WHERE sn = nk AND nr = 7";
    let of_groups = format!(
        "SELECT sn, SUM(sk) AS {{}} FROM {given} GROUP BY sn \
         HAVING SUM(sk) > (SELECT SUM(sk) FROM {given}) ORDER BY {{}} LIMIT 9"
    );
    for (own, sql) in [
        // Joins' rows grouped first ([`super::super::group_first`]) and once
        // ([`super::super::groups_once`]).
        (
            "cn",
            "SELECT cn, SUM(od) AS {} FROM orders, customer WHERE ck = oc GROUP BY cn \
             ORDER BY {} DESC LIMIT 9",
        ),
        ("sn", &of_groups),
        // [`super::super::nest_join`]: of three tables, of one looked up and beside an EXISTS.
        (
            "nr",
            "SELECT nr, od AS {} FROM orders, customer, nation WHERE ck = oc AND cn = nk \
             ORDER BY {} LIMIT 9",
        ),
        (
            "cn",
            "SELECT cn, od AS {} FROM orders, customer WHERE ck = oc ORDER BY {} LIMIT 9",
        ),
        (
            "cn",
            "SELECT cn, EXISTS (SELECT 1 FROM supplier WHERE sk = ck) AS {} FROM orders, customer \
             WHERE ck = oc ORDER BY {} LIMIT 9",
        ),
        // [`super::super::one_row`], and a join of two queries' groups, which is one's.
        (
            "cn",
            "SELECT cn, top - ck AS {} FROM customer, (SELECT MAX(sk) AS top FROM supplier) m \
             ORDER BY {}",
        ),
        (
            "cn",
            "SELECT g.cn, h.n AS {} FROM (SELECT cn, COUNT(*) AS n FROM customer GROUP BY cn) g \
             JOIN (SELECT cn, MAX(ck) AS n FROM customer GROUP BY cn) h ON g.cn = h.cn ORDER BY {}",
        ),
        // One table's groups.
        (
            "cn",
            "SELECT cn, COUNT(*) AS {} FROM customer GROUP BY ROLLUP (cn) ORDER BY {} DESC",
        ),
        (
            "cn",
            "SELECT cn, MEDIAN(ck) AS {} FROM customer GROUP BY cn ORDER BY {}",
        ),
        (
            "cn",
            "SELECT t.cn, CASE WHEN COUNT(*) > 3 THEN SUM(ck) END AS {} FROM customer t \
             GROUP BY t.cn ORDER BY {}",
        ),
    ] {
        let (sql, names) = (sql.replace("{}", own), Names::default());
        let query = unnest(arranged(&sql, &names), &[], &names).expect(&sql);
        let named: Vec<_> = query.select.iter().map(|item| item.alias).collect();
        assert_eq!(named, [Some(Ident(own)); 2], "{sql}");
        assert_eq!(query.order_by[0].expr, Expr::Int(2), "{sql}");
    }
}

/// What nests a JOIN's sides could not tell an alias from a column of theirs.
#[test]
fn an_alias_read_after_a_joins_groups_is_its_expression() {
    // HAVING reads the alias before a column of its name, and a part of an ORDER BY key after.
    qualifies(
        "SELECT COUNT(*) AS n, SUM(x) AS y FROM a, b GROUP BY bk HAVING n > 1 AND y > 2 ORDER BY n + 1, -y",
        "SELECT COUNT(*) AS n, SUM(a.x) AS y FROM a, b GROUP BY b.bk HAVING COUNT(*) > 1 AND SUM(a.x) > 2 \
         ORDER BY COUNT(*) + 1, -b.y",
    );
    // A column that is a group's key is that key.
    qualifies(
        "SELECT COUNT(*) AS y FROM a, b GROUP BY b.y HAVING y > 1",
        "SELECT COUNT(*) AS y FROM a, b GROUP BY b.y HAVING b.y > 1",
    );
    qualifies(
        "SELECT COUNT(*) AS y, y FROM a, b GROUP BY 2 HAVING y > 1",
        "SELECT COUNT(*) AS y, b.y FROM a, b GROUP BY 2 HAVING b.y > 1",
    );
    // A query is run once.
    let query = "SELECT (SELECT MAX(z) FROM c) AS m FROM a, b ORDER BY m + 1, 1";
    qualifies(query, query);
}

/// A SEMI JOIN's right side gives its reader no columns, so a name both sides have is the left's.
#[test]
fn a_semi_joins_reader_sees_its_left_side() {
    qualifies(
        "SELECT both FROM a SEMI JOIN b ON ak = bk",
        "SELECT a.both FROM a SEMI JOIN b ON a.ak = b.bk",
    );
}

#[test]
fn a_column_two_tables_have_is_refused() {
    let names = Names::default();
    let mut query = parse_query("SELECT both FROM a, b WHERE ak = bk").unwrap();
    let err = qualify(&mut query, &tables(), &names).unwrap_err();
    assert!(err.to_string().contains("two tables"), "{err}");
}

/// A USING is the equality of its column on both sides, which is the left side's where the query
/// names it alone, a RIGHT JOIN's the side whose rows it keeps.
#[test]
fn a_using_is_an_equality_of_both_sides() {
    qualifies(
        "SELECT both, x FROM a JOIN b USING (both) WHERE both = 1",
        "SELECT a.both, a.x FROM a JOIN b ON a.both = b.both WHERE a.both = 1",
    );
    qualifies(
        "SELECT both FROM a RIGHT JOIN b USING (both)",
        "SELECT b.both FROM a RIGHT JOIN b ON b.both = a.both",
    );
    qualifies(
        "SELECT y FROM a JOIN b USING (both) JOIN (SELECT z AS both, ck FROM c) d USING (both)",
        "SELECT b.y FROM a JOIN b ON a.both = b.both \
         JOIN (SELECT z AS both, ck FROM c) d ON a.both = d.both",
    );
    // Beside another table that has it, it is still the one the USING joins.
    let on = "SELECT both FROM a JOIN b ON a.both = b.both JOIN (SELECT z AS both FROM c) d";
    for (using, named) in [
        (
            "SELECT both FROM a JOIN b USING (both) JOIN (SELECT z AS both FROM c) d \
             ON d.both = both ORDER BY both",
            format!("{on} ON d.both = a.both ORDER BY both"),
        ),
        (
            "SELECT both FROM a JOIN b USING (both) JOIN (SELECT z AS both FROM c) d ON x = 1 \
             JOIN (SELECT ck AS both FROM c) e USING (both)",
            format!("{on} ON a.x = 1 JOIN (SELECT ck AS both FROM c) e ON a.both = e.both"),
        ),
        (
            "SELECT both FROM a SEMI JOIN b USING (both) JOIN (SELECT z AS both FROM c) d ON x = 1",
            on.replacen("JOIN", "SEMI JOIN", 1) + " ON a.x = 1",
        ),
    ] {
        let named = named.replacen("SELECT both", "SELECT a.both", 1);
        let named = named.replace("ORDER BY both", "ORDER BY a.both");
        qualifies(using, &named);
    }
    // A later USING takes it over from those the first joined, and not from the other table.
    qualifies(
        "SELECT * FROM a JOIN b USING (both) JOIN (SELECT z AS both FROM c) d ON x = 1 \
         RIGHT JOIN (SELECT ck AS both FROM c) e USING (both)",
        "SELECT a.ak, a.x, e.both, b.bk, b.y, d.both FROM a JOIN b ON a.both = b.both \
         JOIN (SELECT z AS both FROM c) d ON a.x = 1 \
         RIGHT JOIN (SELECT ck AS both FROM c) e ON e.both = a.both",
    );
    // Either side's: DuckDB takes the one that is not NULL.
    for sql in [
        "SELECT both FROM a FULL JOIN b USING (both)",
        "SELECT z FROM a FULL JOIN b USING (both) JOIN (SELECT z, ck AS both FROM c) d USING (both)",
    ] {
        let mut query = parse_query(sql).unwrap();
        let refused = qualify(&mut query, &tables(), &Names::default());
        assert!(matches!(refused, Err(PlanError::Unsupported(_))), "{sql}");
    }
    for sql in [
        "SELECT x FROM a JOIN b USING (y)",
        "SELECT z FROM a JOIN b ON ak = bk JOIN c USING (both)",
        // Two USINGs that join it, and one after a table that has it.
        "SELECT both FROM a JOIN b USING (both), a c JOIN b d USING (both)",
        "SELECT both FROM a JOIN (SELECT z AS both FROM c) d ON x = 1 JOIN b USING (both)",
    ] {
        let mut query = parse_query(sql).unwrap();
        let refused = qualify(&mut query, &tables(), &Names::default());
        assert!(matches!(refused, Err(PlanError::Invalid(_))), "{sql}");
    }
}

/// A key of several sets is the item its position or alias names, but a column of the name first.
#[test]
fn a_key_of_a_grouping_set_is_what_it_names() {
    qualifies(
        "SELECT x + 1 AS n, ak AS x, COUNT(*) FROM a GROUP BY CUBE (n, 2, x)",
        "SELECT x + 1 AS n, ak AS x, COUNT(*) FROM a GROUP BY CUBE (x + 1, ak, x)",
    );
    let mut query = parse_query("SELECT x FROM a GROUP BY ROLLUP (2)").unwrap();
    let refused = qualify(&mut query, &tables(), &Names::default());
    assert!(matches!(refused, Err(PlanError::Invalid(_))));
}

/// A `*` of a JOIN is every column of its tables, in the order they are written, and `t.*` those
/// of `t`; of a SEMI JOIN, of its left side alone.
#[test]
fn a_star_of_a_join_is_its_columns() {
    for (stars, columns) in [
        (
            "* FROM a JOIN b ON ak = bk",
            "a.ak, a.x, a.both, b.bk, b.y, b.both FROM a JOIN b ON a.ak = b.bk",
        ),
        (
            "* FROM a RIGHT JOIN c ON ak = ck",
            "a.ak, a.x, a.both, c.ck, c.z FROM a RIGHT JOIN c ON a.ak = c.ck",
        ),
        (
            "* FROM a RIGHT JOIN c ON ak = ck JOIN (SELECT bk FROM b) d ON bk = ck",
            "a.ak, a.x, a.both, c.ck, c.z, d.bk FROM a RIGHT JOIN c ON a.ak = c.ck \
             JOIN (SELECT bk FROM b) d ON d.bk = c.ck",
        ),
        (
            "* FROM c SEMI JOIN b ON ck = bk",
            "c.ck, c.z FROM c SEMI JOIN b ON c.ck = b.bk",
        ),
        (
            "z, T.*, 1 AS one FROM a t, c",
            "c.z, t.ak, t.x, t.both, 1 AS one FROM a t, c",
        ),
        (
            "d.*, a.x FROM a JOIN (SELECT * FROM c) d (n) ON ak = n",
            "d.n, d.z, a.x FROM a JOIN (SELECT * FROM c) d (n) ON a.ak = d.n",
        ),
    ] {
        qualifies(&format!("SELECT {stars}"), &format!("SELECT {columns}"));
    }
}

/// A column that a USING joins is in a `*` once, where the first table has it, and is that of the
/// table whose rows the JOIN keeps; a `t.*` has the table's own.
#[test]
fn a_star_has_a_using_column_once() {
    for (stars, columns) in [
        (
            "* FROM a JOIN b USING (both)",
            "a.ak, a.x, a.both, b.bk, b.y FROM a JOIN b ON a.both = b.both",
        ),
        (
            "b.*, both FROM a LEFT JOIN b USING (both)",
            "b.bk, b.y, b.both, a.both FROM a LEFT JOIN b ON a.both = b.both",
        ),
        (
            "* FROM a RIGHT JOIN b USING (both)",
            "a.ak, a.x, b.both, b.bk, b.y FROM a RIGHT JOIN b ON b.both = a.both",
        ),
        (
            "a.* FROM a RIGHT JOIN b USING (both)",
            "a.ak, a.x, a.both FROM a RIGHT JOIN b ON b.both = a.both",
        ),
        (
            "* FROM a JOIN b USING (both) RIGHT JOIN (SELECT z AS BOTH FROM c) d USING (both)",
            "a.ak, a.x, d.BOTH, b.bk, b.y FROM a JOIN b ON a.both = b.both \
             RIGHT JOIN (SELECT z AS BOTH FROM c) d ON d.both = a.both",
        ),
        (
            "* FROM a SEMI JOIN b USING (both)",
            "a.ak, a.x, a.both FROM a SEMI JOIN b ON a.both = b.both",
        ),
        (
            "a.*, b.both FROM a FULL JOIN b USING (both)",
            "a.ak, a.x, a.both, b.both FROM a FULL JOIN b ON a.both = b.both",
        ),
    ] {
        qualifies(&format!("SELECT {stars}"), &format!("SELECT {columns}"));
    }
    let mut query = parse_query("SELECT * FROM a FULL JOIN b USING (both)").unwrap();
    let refused = qualify(&mut query, &tables(), &Names::default());
    assert!(matches!(refused, Err(PlanError::Unsupported(_))));
}

/// `t.*` of the one table a query reads is `*`, and either is its columns where the query groups
/// by them or counts to them.
#[test]
fn a_star_of_one_table_stays_one() {
    for (stars, columns) in [
        ("SELECT a.*, x + 1 FROM a", "SELECT *, x + 1 FROM a"),
        ("SELECT t.* FROM a t", "SELECT * FROM a t"),
        (
            "WITH w AS (SELECT x FROM a) SELECT w.* FROM w",
            "WITH w AS (SELECT x FROM a) SELECT * FROM w",
        ),
        ("SELECT DISTINCT * FROM c", "SELECT DISTINCT ck, z FROM c"),
        (
            "SELECT c.* FROM c ORDER BY 2",
            "SELECT ck, z FROM c ORDER BY 2",
        ),
        (
            "SELECT *, COUNT(*) FROM c GROUP BY ck, z",
            "SELECT ck, z, COUNT(*) FROM c GROUP BY ck, z",
        ),
    ] {
        qualifies(stars, columns);
    }
}

/// The columns that are left, however few tables are read; one a USING joins is there but once.
#[test]
fn a_star_leaves_out_what_exclude_names() {
    for (star, columns) in [
        ("* EXCLUDE (x) FROM a", "ak, both FROM a"),
        ("t.* EXCLUDE BOTH, x FROM a t", "ak, x, x FROM a t"),
        (
            "* EXCLUDE (both, z) FROM a JOIN b ON ak = bk JOIN c ON ak = ck",
            "a.ak, a.x, b.bk, b.y, c.ck FROM a JOIN b ON a.ak = b.bk JOIN c ON a.ak = c.ck",
        ),
        (
            "* EXCLUDE (both) FROM a JOIN b USING (both)",
            "a.ak, a.x, b.bk, b.y FROM a JOIN b ON a.both = b.both",
        ),
        (
            "* EXCLUDE (n) FROM (SELECT x, 1 AS n FROM a) d",
            "x FROM (SELECT x, 1 AS n FROM a) d",
        ),
    ] {
        qualifies(&format!("SELECT {star}"), &format!("SELECT {columns}"));
    }
}

/// A nested query's columns are named for its reader as DuckDB names them: an expression by its
/// text, and one of a name before it by a number too.
#[test]
fn a_nested_querys_columns_have_names_of_their_own() {
    let nested =
        "SELECT a.both, b.both AS both_1, a.x + 1 AS \"(a.x + 1)\" FROM a JOIN b ON a.ak = b.bk";
    qualifies(
        "SELECT d.*, z FROM (SELECT a.both, b.both, a.x + 1 FROM a JOIN b ON ak = bk) d, c",
        &format!("SELECT d.both, d.both_1, d.\"(a.x + 1)\", c.z FROM ({nested}) d, c"),
    );
    qualifies(
        "WITH w AS (SELECT x AS x_1, x, x, x + 1 FROM a) SELECT * FROM w, c",
        "WITH w AS (SELECT x AS x_1, x, x AS x_2, x + 1 AS \"(x + 1)\" FROM a) \
         SELECT w.x_1, w.x, w.x_2, w.\"(x + 1)\", c.ck, c.z FROM w, c",
    );
}

/// ORDER BY a name that one column of the SELECT list has is that one, though both tables have it.
#[test]
fn an_order_by_names_the_selected_column() {
    qualifies(
        "SELECT a.*, y FROM a JOIN b ON ak = bk ORDER BY both",
        "SELECT a.ak, a.x, a.both, b.y FROM a JOIN b ON a.ak = b.bk ORDER BY a.both",
    );
    let names = Names::default();
    let mut query = parse_query("SELECT * FROM a JOIN b ON ak = bk ORDER BY both").unwrap();
    assert!(qualify(&mut query, &tables(), &names).is_err());
}

#[test]
fn a_star_that_names_no_one_column_each_is_refused() {
    for (sql, why) in [
        ("SELECT b.* FROM a", "reads no table named \"b\""),
        ("SELECT a.* FROM a t", "reads no table named \"a\""),
        (
            "SELECT * FROM a JOIN a ON a.ak = a.x",
            "two tables of one name",
        ),
        (
            "SELECT * FROM c, (SELECT x AS y, *, x AS y FROM a) d",
            "two columns of one name",
        ),
        ("SELECT * EXCLUDE (ak, y) FROM a", "unknown column \"y\""),
        ("SELECT * EXCLUDE (ck, z) FROM c", "leaves no column"),
        (
            "SELECT * EXCLUDE (y) FROM (SELECT x AS y, *, x AS y FROM a) d",
            "does not know apart",
        ),
    ] {
        let mut query = parse_query(sql).unwrap();
        let err = qualify(&mut query, &tables(), &Names::default()).unwrap_err();
        assert!(err.to_string().contains(why), "{sql}: {err}");
    }
}
