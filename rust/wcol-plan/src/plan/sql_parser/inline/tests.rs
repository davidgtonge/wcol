use super::*;
use crate::plan::sql_parser::{parse_query, Reads};

fn inlined(sql: &str) -> Result<(Query<'_>, Vec<SelectItem<'_>>), PlanError> {
    inline(
        &parse_query(sql).unwrap_or_else(|err| panic!("{sql}: {err:?}")),
        &[],
    )
}

fn query(sql: &str) -> Query<'_> {
    inlined(sql)
        .unwrap_or_else(|err| panic!("{sql}: {err:?}"))
        .0
}

/// A query that filters, projects or computes columns is merged into its reader: its
/// filter joins the reader's, and its expressions stand for the names the reader reads.
#[test]
fn a_query_that_only_filters_and_projects_is_merged_into_its_reader() {
    for (sql, merged) in [
        (
            "SELECT COUNT(*) FROM (SELECT * FROM hits WHERE AdvEngineID <> 0) t",
            "SELECT COUNT(*) FROM hits WHERE AdvEngineID <> 0",
        ),
        (
            "SELECT c, COUNT(*) FROM (SELECT URL AS c, CounterID FROM hits WHERE CounterID = 1) \
             WHERE c <> '' GROUP BY c ORDER BY 2 DESC",
            "SELECT URL, COUNT(*) FROM hits WHERE CounterID = 1 AND URL <> '' GROUP BY URL \
             ORDER BY 2 DESC",
        ),
        (
            "WITH t AS (SELECT URL, CounterID + 1 AS n FROM hits h WHERE h.CounterID > 1) \
             SELECT t.URL, SUM(n) FROM t WHERE NOT n BETWEEN 2 AND 3 GROUP BY URL",
            "SELECT URL, SUM(CounterID + 1) FROM hits h WHERE CounterID > 1 \
             AND (CounterID + 1 < 2 OR CounterID + 1 > 3) GROUP BY URL",
        ),
        (
            "SELECT x FROM (SELECT a, b FROM hits ORDER BY b) AS t (x, y) WHERE t.y = 1",
            "SELECT a FROM hits WHERE b = 1",
        ),
        (
            "SELECT DISTINCT x FROM (SELECT a AS x FROM hits) LIMIT 3",
            "SELECT DISTINCT a FROM hits LIMIT 3",
        ),
    ] {
        assert_eq!(query(sql), query(merged), "{sql}");
    }
}

/// Each query of a WITH reads those before it, and a later one hides an earlier of its name,
/// as one nested in a FROM hides the WITH's around it; none reads itself, so a query named
/// as its table reads the table.
#[test]
fn a_with_query_reads_those_before_it() {
    for (sql, merged) in [
        (
            "WITH a AS (SELECT * FROM hits WHERE x = 1), b AS (SELECT x, y AS z FROM a WHERE \
             y = 2) SELECT z FROM b",
            "SELECT y FROM hits WHERE x = 1 AND y = 2",
        ),
        (
            "WITH hits AS (SELECT * FROM hits WHERE x = 1) SELECT COUNT(*) FROM HITS",
            "SELECT COUNT(*) FROM hits WHERE x = 1",
        ),
        (
            "WITH t AS (SELECT a FROM hits) SELECT * FROM (WITH t AS (SELECT b FROM hits) \
             SELECT * FROM t)",
            "SELECT b FROM hits",
        ),
        (
            "WITH t AS (SELECT a FROM hits) SELECT * FROM (WITH u AS (SELECT * FROM t) \
             SELECT * FROM u)",
            "SELECT a FROM hits",
        ),
    ] {
        assert_eq!(query(sql), query(merged), "{sql}");
    }
}

/// In ORDER BY and HAVING a SELECT alias comes before a column of what the query reads, and
/// is left for the planner; in GROUP BY a column comes first, and a name no column has is the
/// item it aliases.
#[test]
fn aliases_and_columns_take_their_clauses_precedence() {
    for (sql, merged) in [
        (
            "SELECT b AS a FROM (SELECT a, b FROM hits) ORDER BY a",
            "SELECT b AS a FROM hits ORDER BY a",
        ),
        (
            "SELECT a AS b, COUNT(*) FROM (SELECT a, c AS b FROM hits) GROUP BY b",
            "SELECT a AS b, COUNT(*) FROM hits GROUP BY c",
        ),
        (
            "SELECT a + 1 AS k, COUNT(*) AS c FROM (SELECT a FROM hits) GROUP BY k \
             HAVING c > 2",
            "SELECT a + 1 AS k, COUNT(*) AS c FROM hits GROUP BY a + 1 HAVING c > 2",
        ),
    ] {
        assert_eq!(query(sql), query(merged), "{sql}");
    }
}

/// Result columns are named as the query they come from names them, unless aliased; its
/// `*` is its own SELECT list.
#[test]
fn result_columns_keep_their_names() {
    let written = |sql| inlined(sql).unwrap().1;
    let plain = |sql| parse_query(sql).unwrap().select;
    for (sql, names) in [
        (
            "SELECT * FROM (SELECT URL AS u, CounterID, a + 1 FROM hits)",
            "SELECT URL AS u, CounterID, a + 1 FROM hits",
        ),
        (
            "SELECT x, y AS z, SUM(x) FROM (SELECT a, b FROM hits) t(x, y)",
            "SELECT a AS x, y AS z, SUM(x) FROM hits",
        ),
        (
            "SELECT u FROM (SELECT URL AS u FROM hits)",
            "SELECT URL AS u FROM hits",
        ),
    ] {
        assert_eq!(written(sql), plain(names), "{sql}");
    }
}

/// A name what a query reads lacks, or qualifies by another name, is the request's mistake;
/// so is a WITH naming two queries alike, or more names than a query has columns. Of two
/// columns of one name, the first is read.
#[test]
fn names_are_scoped() {
    for (sql, error) in [
        (
            "SELECT b FROM (SELECT a FROM hits)",
            PlanError::UnknownColumn("b".into()),
        ),
        (
            "SELECT COUNT(*) FROM (SELECT a FROM hits) WHERE b = 1",
            PlanError::UnknownColumn("b".into()),
        ),
        (
            "SELECT u.a FROM (SELECT a FROM hits) t",
            PlanError::UnknownTable("u".into()),
        ),
        (
            "SELECT hits.a FROM (SELECT a FROM hits) t",
            PlanError::UnknownTable("hits".into()),
        ),
        (
            "SELECT t.a FROM (SELECT a FROM hits)",
            PlanError::UnknownTable("t".into()),
        ),
        (
            "SELECT t.a FROM t AS u",
            PlanError::UnknownTable("t".into()),
        ),
        (
            "WITH t AS (SELECT a FROM hits) SELECT t.a FROM t u",
            PlanError::UnknownTable("t".into()),
        ),
        (
            "WITH t AS (SELECT a FROM hits), T AS (SELECT a FROM hits) SELECT a FROM t",
            PlanError::Invalid("a WITH names two queries alike"),
        ),
        (
            "SELECT x FROM (SELECT a FROM hits) t(x, y)",
            PlanError::Invalid("more names than the query has columns"),
        ),
    ] {
        assert_eq!(inlined(sql).map(|_| ()), Err(error), "{sql}");
    }
    let first = "SELECT a FROM (SELECT b AS a, a FROM hits)";
    assert_eq!(query(first), query("SELECT b FROM hits"));
    // A query of `*` passes on any column of its table, which planning checks.
    assert_eq!(
        query("SELECT b FROM (SELECT * FROM hits)"),
        query("SELECT b FROM hits")
    );
}

/// A query that groups its rows or keeps some of them is not merged into its reader: only a
/// job's step runs it. A statement nests at most 16 queries.
#[test]
fn a_query_that_groups_or_limits_is_refused() {
    for sql in [
        "SELECT AVG(c) FROM (SELECT UserID, COUNT(*) c FROM hits GROUP BY UserID)",
        "WITH t AS (SELECT DISTINCT a FROM hits) SELECT COUNT(*) FROM t",
        "SELECT * FROM (SELECT MAX(a) AS m FROM hits)",
        "SELECT * FROM (SELECT a FROM hits ORDER BY a LIMIT 3)",
        "SELECT * FROM (SELECT a FROM hits OFFSET 3)",
        "SELECT x FROM (SELECT * FROM hits) t(x)",
    ] {
        assert!(
            matches!(inlined(sql), Err(PlanError::Unsupported(_))),
            "{sql}: {:?}",
            inlined(sql)
        );
    }
    let deep = |count| {
        (0..count).fold("SELECT a FROM hits".to_string(), |sql, at| {
            format!("WITH q{at} AS ({sql}) SELECT a FROM q{at}")
        })
    };
    assert_eq!(query(&deep(16)), query("SELECT a FROM hits"));
    assert!(parse_query(&deep(17)).is_err());
}

/// Queries nested in a statement are numbered as they close, so one a query reads comes
/// before it. Each is a query of one table where it stands, the WITHs around it in scope,
/// with the answers of those it reads: a CTE or derived table that groups its rows is a
/// table step's, under its column names, and its readers read that table; IN reads a set,
/// so of plain rows it takes each value once.
#[test]
fn a_nested_query_is_a_query_of_one_table_where_it_stands() {
    let written = parse_query(
        "WITH t AS (SELECT * FROM hits WHERE a = 1), g (k, n) AS (SELECT a, COUNT(*) FROM t \
         GROUP BY a) SELECT COUNT(*) FROM hits WHERE b IN (SELECT b FROM t WHERE c > \
         (SELECT AVG(c) FROM hits) ORDER BY b) AND d = (SELECT MAX(n) FROM g)",
    )
    .unwrap();
    let answers = [
        Answer::Merged,
        Answer::Table("#1".into()),
        Answer::Values(vec![Value::Int(5)]),
    ];
    let found = |id| subquery(&written, id, &answers).unwrap();
    let nested = |id| found(id).map(|inlined| (inlined.query, inlined.nesting));
    let filtered = "SELECT * FROM hits WHERE a = 1";
    assert_eq!(nested(0), Some((query(filtered), Nesting::Merged)));
    let grouped = "SELECT a, COUNT(*) FROM hits WHERE a = 1 GROUP BY a";
    assert_eq!(nested(1), Some((query(grouped), Nesting::Table)));
    let names = found(1).map(|inlined| inlined.written.iter().map(|item| item.alias).collect());
    assert_eq!(names, Some(vec![Some(Ident("k")), Some(Ident("n"))]));
    assert_eq!(
        nested(2),
        Some((query("SELECT AVG(c) FROM hits"), Nesting::Value))
    );
    let distinct = "SELECT DISTINCT b FROM hits WHERE a = 1 AND c > 5";
    assert_eq!(nested(3), Some((query(distinct), Nesting::Listed)));
    let read = nested(4).map(|(query, nesting)| (query.from, nesting));
    assert_eq!(read, Some((Reads::Table(Ident("#1")), Nesting::Value)));
    assert_eq!(nested(5), None);
}

/// What a LEFT JOIN's right side computes is NULL in a row of no match, so a step writes it,
/// whether the join reads it nested or by name; the left side, whose rows are all kept, and an
/// INNER JOIN's merge, as a right side of plain columns does.
#[test]
fn a_left_join_reads_what_its_right_side_computes_from_a_step() {
    let nesting = |sql: &str| {
        let written = parse_query(sql).unwrap();
        subquery(&written, 0, &[]).unwrap().unwrap().nesting
    };
    let (plain, computed) = (
        "SELECT k, n FROM hits",
        "SELECT k, COALESCE(n, 0) AS n FROM hits",
    );
    for (kind, side, step) in [
        ("LEFT", computed, Nesting::Table),
        ("LEFT", plain, Nesting::Merged),
        ("INNER", computed, Nesting::Merged),
    ] {
        let nested = format!("SELECT r.n FROM hits l {kind} JOIN ({side}) r ON l.k = r.k");
        assert_eq!(nesting(&nested), step, "{nested}");
        let named = format!("WITH q AS ({side}) SELECT r.n FROM hits {kind} JOIN q r ON r.k = 1");
        assert_eq!(nesting(&named), step, "{named}");
    }
    let left = format!("SELECT r.k FROM ({computed}) l LEFT JOIN hits r ON l.k = r.k");
    assert_eq!(nesting(&left), Nesting::Merged);
}

/// Either side of a FULL JOIN is so read, and one with a filter too, which neither its WHERE
/// nor its ON would apply to that side's rows alone.
#[test]
fn a_full_join_reads_a_filtered_side_from_a_step() {
    for (side, step) in [
        ("SELECT k FROM hits", Nesting::Merged),
        ("SELECT k, 1 AS n FROM hits", Nesting::Table),
        ("SELECT k FROM hits WHERE n > 1", Nesting::Table),
    ] {
        for sql in [
            format!("SELECT l.k FROM ({side}) l FULL JOIN hits r ON l.k = r.k"),
            format!("SELECT l.k FROM hits l FULL JOIN ({side}) r ON l.k = r.k"),
        ] {
            let written = parse_query(&sql).unwrap();
            let inlined = subquery(&written, 0, &[]).unwrap().unwrap();
            assert_eq!(inlined.nesting, step, "{sql}");
        }
    }
}

/// Of a subquery's own rows IN takes the ones it keeps or groups as it keeps them; one that
/// names its reader's table, as a correlated subquery does, is refused; and a statement
/// nests at most 16 queries.
#[test]
fn a_subquery_reads_only_its_own_table() {
    for sql in [
        "SELECT b FROM hits ORDER BY b LIMIT 3",
        "SELECT b FROM hits GROUP BY b HAVING COUNT(*) > 1",
        "SELECT MAX(b) FROM hits",
    ] {
        let outer = format!("SELECT COUNT(*) FROM hits WHERE b IN ({sql})");
        let written = parse_query(&outer).unwrap();
        let inlined = subquery(&written, 0, &[]).unwrap().unwrap();
        assert_eq!(inlined.query, query(sql), "{sql}");
    }
    let correlated = parse_query(
        "SELECT COUNT(*) FROM hits a WHERE x > (SELECT AVG(x) FROM hits b WHERE b.r = a.r)",
    )
    .unwrap();
    assert!(matches!(
        subquery(&correlated, 0, &[]).map(|_| ()),
        Err(PlanError::Unsupported(_))
    ));
    let many = |count| {
        let terms = vec!["x IN (SELECT x FROM hits)"; count].join(" OR ");
        parse_query(&format!("SELECT COUNT(*) FROM hits WHERE {terms}")).map(|_| ())
    };
    assert!(many(16).is_ok());
    assert!(many(17).is_err());
}
