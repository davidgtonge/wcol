use super::super::parse_query;
use super::*;

/// Whether the WHERE of `sql` asks something of the columns of `a` and `b` alone.
fn asks_only_a_and_b(sql: &str) -> bool {
    let query = parse_query(sql).unwrap();
    asks_only(&query.where_.unwrap(), &[Ident("a"), Ident("b")])
}

/// An IN whose query names a column of any table around it is asked where that table is in scope,
/// whether that is the one it would be joined to, one further out or one of those it tests.
#[test]
fn an_in_of_a_query_that_reads_a_table_around_it_stays() {
    let of = |inner: &str| format!("SELECT 1 FROM t a WHERE a.x IN (SELECT v.y FROM v {inner})");
    for alone in [
        "",
        "WHERE v.z = 1",
        "JOIN w ON w.k = v.k",
        "WHERE v.z IN (SELECT w.z FROM w WHERE w.k = v.k)",
    ] {
        assert!(asks_only_a_and_b(&of(alone)), "{alone}");
    }
    for outer in [
        "WHERE v.z = c.w",
        "WHERE v.z = b.w",
        "JOIN w ON w.k = c.k",
        "GROUP BY v.y HAVING MAX(v.z) > c.w",
        "WHERE v.z IN (SELECT w.z FROM w WHERE w.k = c.k)",
    ] {
        assert!(!asks_only_a_and_b(&of(outer)), "{outer}");
    }
    let of_c = "SELECT 1 FROM t c WHERE c.x IN (SELECT v.y FROM v)";
    assert!(!asks_only_a_and_b(of_c));
}
