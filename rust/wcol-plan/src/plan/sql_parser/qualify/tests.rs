use super::super::{parse_query, Names, TableShape};
use super::*;

fn tables() -> Vec<TableShape<'static>> {
    let table = |name, columns: &[&'static str]| TableShape {
        name,
        columns: columns.to_vec(),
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

#[test]
fn an_alias_is_not_a_column() {
    qualifies(
        "SELECT x + 1 AS both, COUNT(*) AS n FROM a, b GROUP BY x ORDER BY both, n",
        "SELECT a.x + 1 AS both, COUNT(*) AS n FROM a, b GROUP BY a.x ORDER BY both, n",
    );
    // An aggregate reads columns alone.
    qualifies(
        "SELECT SUM(x) AS x FROM a, b HAVING SUM(x) > 1 AND x > 2 ORDER BY SUM(x), x",
        "SELECT SUM(a.x) AS x FROM a, b HAVING SUM(a.x) > 1 AND x > 2 ORDER BY SUM(a.x), x",
    );
    // GROUP BY names a column first, then an alias, which is its expression.
    qualifies(
        "SELECT x + 1 AS y, x + 2 AS n, COUNT(*) AS c FROM a, b GROUP BY y, n",
        "SELECT a.x + 1 AS y, a.x + 2 AS n, COUNT(*) AS c FROM a, b GROUP BY b.y, a.x + 2",
    );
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
