use super::*;
use crate::plan::sql_parser::{at_home, bind, parse, parse_of, settle, Names};
use wcol_data::catalog::PhysicalType;

fn table(name: &'static str, columns: &[&'static str]) -> TableShape<'static> {
    TableShape {
        name,
        columns: columns.to_vec(),
        #[cfg(feature = "trino")]
        alike: Vec::new(),
        key: Box::new(|_| None),
        stored: vec![PhysicalType::Int64; columns.len()],
        rows: 0,
        values: Box::new(|_| None),
    }
}

fn tables() -> [TableShape<'static>; 2] {
    let in_schema = at_home(&["main".into()], "u").leak();
    [table("t", &["k", "a"]), table(in_schema, &["k", "b"])]
}

fn parsed<'a>(sql: &'a str, names: &'a Names) -> Written<'a> {
    let bound = bind(sql.into(), names).unwrap();
    let mut query = parse_of(sql, &[], &tables(), bound, names).expect(sql);
    settle(&mut query);
    query
}

/// Each query of `t (k, a)` and `main.u (k, b)`, and what it names that nothing in it gives.
#[test]
fn a_name_is_free_where_nothing_its_clause_reads_gives_it() {
    for (sql, free) in [
        ("SELECT a, t.K FROM t", vec![]),
        ("SELECT b, t.b, x.a FROM t", vec!["b", "t.b", "x.a"]),
        ("SELECT u.k, main.u.b FROM main.u", vec![]),
        // Nothing is known of this table's columns.
        ("SELECT z, other.z, t.z FROM other", vec!["t.z"]),
        // An alias is read after the SELECT list, and not by an aggregate.
        ("SELECT a AS z FROM t WHERE z = 1", vec!["z"]),
        (
            "SELECT k + 1 AS z, COUNT(*) AS n FROM t GROUP BY z HAVING n > 1 ORDER BY n + 1",
            vec![],
        ),
        (
            "SELECT k AS z FROM t GROUP BY k HAVING SUM(z) > 1",
            vec!["z"],
        ),
        // An ON reads its own JOIN's sides, and nothing reads the right one of a SEMI JOIN.
        (
            "SELECT o.a FROM t o JOIN (SELECT i.b FROM main.u i JOIN t j ON j.k = o.k) s ON o.a = s.b",
            vec!["o.k"],
        ),
        (
            "SELECT i.b FROM t o SEMI JOIN main.u i ON i.k = o.k",
            vec!["i.b"],
        ),
        // A query gives the columns it selects, by the names its reader has for them.
        (
            "SELECT s.z, s.n, s.a FROM (SELECT a AS z, COUNT(*) AS n FROM t GROUP BY a) s",
            vec!["s.a"],
        ),
        (
            "WITH w (p) AS (SELECT * FROM t) SELECT p, a, w.k FROM w",
            vec!["w.k"],
        ),
        (
            "SELECT k, a FROM (SELECT k FROM t UNION ALL SELECT a FROM t)",
            vec!["a"],
        ),
        // What a subquery leaves, the query around it gives, if it can.
        (
            "SELECT a FROM t o WHERE EXISTS (SELECT 1 FROM main.u i WHERE i.k = o.k AND a = b)",
            vec![],
        ),
        (
            "SELECT a FROM t WHERE k IN (SELECT i.k FROM main.u i WHERE i.b = o.a AND c = b)",
            vec!["o.a", "c"],
        ),
    ] {
        let (made_up, ctes) = (Names::default(), Vec::new());
        let query = parsed(sql, &made_up);
        let known = FreeNames::of(&query, &tables(), &ctes).known;
        let mut names: Vec<_> = (read(&query, &known).free.into_iter())
            .map(|name| output_name(&Expr::Name(name)))
            .collect();
        names.sort_by_key(|name| sql.find(name.as_str()));
        assert_eq!(names, free, "{sql}");
    }
}

/// A rewrite that puts a name where nothing gives it stops a build for debugging.
#[test]
#[should_panic(expected = "a rewrite: Some(Column { table: Ident(\"i\"), column: Ident(\"b\") })")]
fn a_rewrite_that_takes_a_name_from_what_gives_it_is_caught() {
    let (tables, ctes, names) = (tables(), Vec::new(), Names::default());
    let sql = "SELECT a FROM t o WHERE EXISTS (SELECT 1 FROM main.u i WHERE i.k = o.k AND i.b = 1)";
    let free = FreeNames::of(&parsed(sql, &names), &tables, &ctes);
    let moved =
        "SELECT a FROM t o WHERE EXISTS (SELECT 1 FROM main.u i WHERE i.k = o.k) AND i.b = 1";
    free.check(&parsed(moved, &names), "a rewrite");
}

/// So does one that leaves a name as the query wrote it, whatever gives it.
#[test]
#[should_panic(
    expected = "a rewrite: Some(AsWritten(AsWritten { table: None, column: Ident(\"k\") }))"
)]
fn a_rewrite_that_leaves_a_name_unsettled_is_caught() {
    let (tables, ctes, names) = (tables(), Vec::new(), Names::default());
    let free = FreeNames::of(&parsed("SELECT k FROM t", &names), &tables, &ctes);
    free.check(&parse("SELECT k FROM t").unwrap(), "a rewrite");
}

/// A query that names a column no table has is refused by planning, and not by this, as one is
/// whose alias a rewrite moves into its SELECT list.
#[test]
fn a_name_that_was_free_may_stay_so() {
    let (tables, ctes, names) = (tables(), Vec::new(), Names::default());
    let free = FreeNames::of(
        &parsed("SELECT o.c, k AS z FROM t o", &names),
        &tables,
        &ctes,
    );
    free.check(&parsed("SELECT c, z FROM t", &names), "a rewrite");
}
