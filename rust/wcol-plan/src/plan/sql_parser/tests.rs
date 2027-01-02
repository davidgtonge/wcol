use super::*;
use wcol_predicate::CmpOp;

/// The table a query as written names in its FROM.
fn table<'a>(query: &Written<'a>) -> &'a str {
    match query.from.source {
        Source::Named(Ident(name)) => name,
        ref other => panic!("not a table: {other:?}"),
    }
}

#[test]
fn parse_simple_count() {
    let q = parse_query("SELECT COUNT(*) FROM hits;").unwrap();
    assert_eq!(table(&q), "hits");
    assert_eq!(q.select.len(), 1);
}

#[test]
fn parse_create_model_uses_select_parser_and_defaults() {
    let statement = parse_statement(
        "CREATE MODEL customer_segments OPTIONS (model_type = 'kmeans', num_clusters = 12) AS SELECT income, spending FROM customers WHERE income > 0;",
    ).unwrap();
    let Statement::CreateModel {
        name,
        options,
        query,
        query_sql,
    } = statement
    else {
        panic!("expected model statement")
    };
    assert_eq!(name, "customer_segments");
    assert_eq!(options.clusters, 12);
    assert_eq!(options.max_iterations, 100);
    assert_eq!(options.seed, 42);
    assert_eq!(options.tolerance, 1e-4);
    assert_eq!(table(&query), "customers");
    assert!(query_sql.starts_with("SELECT"));
    assert!(query.where_.is_some());
    assert_eq!(query.select.len(), 2);
}

#[test]
fn create_model_rejects_unknown_duplicate_and_invalid_options() {
    for sql in [
        "CREATE MODEL m OPTIONS (model_type='kmeans', mystery=2) AS SELECT x FROM t",
        "CREATE MODEL m OPTIONS (model_type='kmeans', seed=1, seed=2) AS SELECT x FROM t",
        "CREATE MODEL m OPTIONS (model_type='regression') AS SELECT x FROM t",
        "CREATE MODEL m OPTIONS (model_type='kmeans', num_clusters=0) AS SELECT x FROM t",
    ] {
        assert!(parse_statement(sql).is_err(), "accepted {sql}");
    }
}

#[test]
fn parse_where_group_order_limit() {
    let sql = "SELECT AdvEngineID, COUNT(*) AS c \
               FROM hits WHERE AdvEngineID <> 0 \
               GROUP BY AdvEngineID \
               ORDER BY c DESC LIMIT 10;";
    let q = parse_query(sql).unwrap();
    assert!(q.where_.is_some());
    assert_eq!(q.group_by.len(), 1);
    assert_eq!(q.order_by.len(), 1);
    assert_eq!(q.limit, Some(10));
}

#[test]
fn parse_like() {
    let sql = "SELECT COUNT(*) FROM hits WHERE URL LIKE '%google%';";
    let q = parse_query(sql).unwrap();
    assert!(q.where_.is_some());
}

#[test]
fn parse_count_distinct() {
    let sql = "SELECT COUNT(DISTINCT UserID) FROM hits;";
    let q = parse_query(sql).unwrap();
    assert_eq!(q.select.len(), 1);
    assert_eq!(table(&q), "hits");
}

#[test]
fn limit_and_offset_in_either_order() {
    for sql in [
        "SELECT COUNT(*) FROM hits LIMIT 10 OFFSET 100",
        "SELECT COUNT(*) FROM hits OFFSET 100 LIMIT 10",
        "SELECT COUNT(*) FROM hits OFFSET 100 ROWS FETCH FIRST 10 ROWS ONLY",
    ] {
        let query = parse_query(sql).unwrap();
        assert_eq!((query.limit, query.offset), (Some(10), Some(100)), "{sql}");
    }
    assert!(parse_query("SELECT COUNT(*) FROM hits LIMIT 1 LIMIT 2").is_err());
    let query = parse_query("SELECT a FROM hits FETCH FIRST 3 ROWS ONLY").unwrap();
    assert_eq!((query.limit, query.alias), (Some(3), None));
}

/// A word that goes on with a query, or in a TRIM, is a name in quotes.
#[test]
fn a_quoted_word_is_a_name() {
    let query = parse_query(r#"SELECT a FROM hits "fetch" LIMIT 1"#).unwrap();
    assert_eq!(query.alias, Some(Ident("fetch")));
    for word in ["both", "leading", "trailing"] {
        let sql = format!(r#"SELECT TRIM("{word}") FROM hits"#);
        let trimmed = Expr::call("TRIM", [Expr::Name(Name::Bare(Ident(word)))]);
        assert_eq!(parse_query(&sql).unwrap().select[0].expr, trimmed);
    }
}

#[test]
fn parse_approx_count_distinct() {
    let sql = "SELECT approx_count_distinct(UserID) FROM hits;";
    let q = parse_query(sql).unwrap();
    assert_eq!(q.select.len(), 1);
    assert_eq!(table(&q), "hits");
    match &q.select[0].expr {
        Expr::Agg { func, arg, .. } => {
            assert_eq!(*func, AggFn::ApproxDistinct);
            assert!(matches!(arg.as_ref(), Expr::Name(Name::Bare(_))));
        }
        _ => panic!("expected Agg"),
    }
}

#[test]
fn parse_approx_count_distinct_star_fails() {
    let sql = "SELECT approx_count_distinct(*) FROM hits;";
    let result = parse_query(sql);
    assert!(result.is_err(), "approx_count_distinct(*) should fail");
}

#[test]
fn parse_multiple_aggs_and_alias() {
    let sql = "SELECT RegionID, COUNT(DISTINCT UserID) AS u FROM hits GROUP BY RegionID ORDER BY u DESC LIMIT 10;";
    let q = parse_query(sql).unwrap();
    assert_eq!(q.select.len(), 2);
    assert_eq!(q.group_by.len(), 1);
    assert_eq!(q.order_by.len(), 1);
    assert_eq!(q.limit, Some(10));
}

#[test]
fn parse_offset_limit() {
    // Parser expects OFFSET then LIMIT
    let sql = "SELECT URL FROM hits ORDER BY EventTime OFFSET 1000 LIMIT 10;";
    let q = parse_query(sql).unwrap();
    assert_eq!(q.offset, Some(1000));
    assert_eq!(q.limit, Some(10));
}

#[test]
fn parse_having() {
    let sql = "SELECT CounterID, COUNT(*) AS c FROM hits GROUP BY CounterID HAVING COUNT(*) > 100000 ORDER BY c DESC LIMIT 25;";
    let q = parse_query(sql).unwrap();
    assert!(q.having.is_some());
    assert_eq!(q.limit, Some(25));
}

#[test]
fn parse_no_semicolon() {
    let q = parse_query("SELECT 1 FROM t").unwrap();
    assert_eq!(table(&q), "t");
}

#[test]
fn parse_star_select() {
    let q = parse_query("SELECT * FROM hits LIMIT 10").unwrap();
    assert_eq!(q.select.len(), 1);
    assert!(matches!(q.select[0].expr, Expr::Star));
}

#[test]
fn parse_function_call() {
    let q = parse_query("SELECT length(URL) FROM hits").unwrap();
    assert_eq!(q.select.len(), 1);
    match &q.select[0].expr {
        Expr::Call { name, args, .. } => {
            assert_eq!(name.0, "length");
            assert_eq!(args.len(), 1);
            assert!(matches!(args[0], Expr::Name(Name::Bare(_))));
        }
        _ => panic!("expected Call"),
    }
}

#[test]
fn parse_agg_of_call() {
    let q = parse_query("SELECT AVG(length(URL)) AS l FROM hits").unwrap();
    assert_eq!(q.select.len(), 1);
    match &q.select[0].expr {
        Expr::Agg { arg, .. } => match arg.as_ref() {
            Expr::Call { name, args, .. } => {
                assert_eq!(name.0, "length");
                assert_eq!(args.len(), 1);
            }
            _ => panic!("expected Call inside Agg"),
        },
        _ => panic!("expected Agg"),
    }
}

#[test]
fn parse_in() {
    let q = parse_query("SELECT 1 FROM hits WHERE TraficSourceID IN (-1, 6)").unwrap();
    assert!(q.where_.is_some());
    match q.where_.as_ref().unwrap() {
        Expr::In {
            left,
            values,
            negated,
        } => {
            assert!(!negated);
            assert!(matches!(left.as_ref(), Expr::Name(Name::Bare(_))));
            assert_eq!(values.len(), 2);
        }
        _ => panic!("expected In"),
    }
}

#[test]
fn parse_not_in() {
    let q = parse_query("SELECT 1 FROM hits WHERE col NOT IN (1, 2, 3)").unwrap();
    match q.where_.as_ref().unwrap() {
        Expr::In {
            negated, values, ..
        } => {
            assert!(*negated);
            assert_eq!(values.len(), 3);
        }
        _ => panic!("expected In"),
    }
}

/// Rewrites that avoid parser-unsupported syntax (see readme).
#[test]
fn parse_rewritten_extract_and_date() {
    // extract(minute FROM x) parses as extract('minute', x).
    let q = parse_query(
        "SELECT UserID, extract(minute FROM EventTime) AS m FROM hits GROUP BY UserID, m",
    )
    .unwrap();
    let rewritten = parse_query(
        "SELECT UserID, extract('minute', EventTime) AS m FROM hits GROUP BY UserID, m",
    )
    .unwrap();
    assert_eq!(q.select, rewritten.select);
    assert_eq!(q.group_by.len(), 2);
    // #37-style rewrite: DATE '...' → '...'
    let q2 = parse_query("SELECT URL, COUNT(*) AS c FROM hits WHERE CounterID = 62 AND EventDate >= '2013-07-01' AND EventDate <= '2013-07-31' GROUP BY URL").unwrap();
    assert!(q2.where_.is_some());
    assert_eq!(q2.group_by.len(), 1);
    // #41: IN is supported; with DATE→string rewrite the full query parses
    let q3 = parse_query("SELECT URLHash, EventDate, COUNT(*) AS PageViews FROM hits WHERE CounterID = 62 AND EventDate >= '2013-07-01' AND EventDate <= '2013-07-31' AND IsRefresh = 0 AND TraficSourceID IN (-1, 6) AND RefererHash = 3594120000172545465 GROUP BY URLHash, EventDate ORDER BY PageViews DESC OFFSET 100 LIMIT 10").unwrap();
    assert!(q3.where_.is_some());
    assert_eq!(q3.offset, Some(100));
    assert_eq!(q3.limit, Some(10));
}

/// All SELECT queries from readme.md (V1 target); v0 parser supports a subset.
const README_QUERIES: &[&str] = &[
    "SELECT COUNT(*) FROM hits;",
    "SELECT COUNT(*) FROM hits WHERE AdvEngineID <> 0;",
    "SELECT SUM(AdvEngineID), COUNT(*), AVG(ResolutionWidth) FROM hits;",
    "SELECT AVG(UserID) FROM hits;",
    "SELECT COUNT(DISTINCT UserID) FROM hits;",
    "SELECT COUNT(DISTINCT SearchPhrase) FROM hits;",
    "SELECT MIN(EventDate), MAX(EventDate) FROM hits;",
    "SELECT AdvEngineID, COUNT(*) FROM hits WHERE AdvEngineID <> 0 GROUP BY AdvEngineID ORDER BY COUNT(*) DESC;",
    "SELECT RegionID, COUNT(DISTINCT UserID) AS u FROM hits GROUP BY RegionID ORDER BY u DESC LIMIT 10;",
    "SELECT RegionID, SUM(AdvEngineID), COUNT(*) AS c, AVG(ResolutionWidth), COUNT(DISTINCT UserID) FROM hits GROUP BY RegionID ORDER BY c DESC LIMIT 10;",
    "SELECT MobilePhoneModel, COUNT(DISTINCT UserID) AS u FROM hits WHERE MobilePhoneModel <> '' GROUP BY MobilePhoneModel ORDER BY u DESC LIMIT 10;",
    "SELECT MobilePhone, MobilePhoneModel, COUNT(DISTINCT UserID) AS u FROM hits WHERE MobilePhoneModel <> '' GROUP BY MobilePhone, MobilePhoneModel ORDER BY u DESC LIMIT 10;",
    "SELECT SearchPhrase, COUNT(*) AS c FROM hits WHERE SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY c DESC LIMIT 10;",
    "SELECT SearchPhrase, COUNT(DISTINCT UserID) AS u FROM hits WHERE SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY u DESC LIMIT 10;",
    "SELECT SearchEngineID, SearchPhrase, COUNT(*) AS c FROM hits WHERE SearchPhrase <> '' GROUP BY SearchEngineID, SearchPhrase ORDER BY c DESC LIMIT 10;",
    "SELECT UserID, COUNT(*) FROM hits GROUP BY UserID ORDER BY COUNT(*) DESC LIMIT 10;",
    "SELECT UserID, SearchPhrase, COUNT(*) FROM hits GROUP BY UserID, SearchPhrase ORDER BY COUNT(*) DESC LIMIT 10;",
    "SELECT UserID, SearchPhrase, COUNT(*) FROM hits GROUP BY UserID, SearchPhrase LIMIT 10;",
    "SELECT UserID, extract('minute', EventTime) AS m, SearchPhrase, COUNT(*) FROM hits GROUP BY UserID, extract('minute', EventTime), SearchPhrase ORDER BY COUNT(*) DESC LIMIT 10;",
    "SELECT UserID FROM hits WHERE UserID = 435090932899640449;",
    "SELECT COUNT(*) FROM hits WHERE URL LIKE '%google%';",
    "SELECT SearchPhrase, MIN(URL), COUNT(*) AS c FROM hits WHERE URL LIKE '%google%' AND SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY c DESC LIMIT 10;",
    "SELECT SearchPhrase, MIN(URL), MIN(Title), COUNT(*) AS c, COUNT(DISTINCT UserID) FROM hits WHERE Title LIKE '%Google%' AND URL NOT LIKE '%.google.%' AND SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY c DESC LIMIT 10;",
    "SELECT * FROM hits WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10;",
    "SELECT SearchPhrase FROM hits WHERE SearchPhrase <> '' ORDER BY EventTime LIMIT 10;",
    "SELECT SearchPhrase FROM hits WHERE SearchPhrase <> '' ORDER BY SearchPhrase LIMIT 10;",
    "SELECT SearchPhrase FROM hits WHERE SearchPhrase <> '' ORDER BY EventTime, SearchPhrase LIMIT 10;",
    "SELECT CounterID, AVG(strlen(URL)) AS l, COUNT(*) AS c FROM hits WHERE URL <> '' GROUP BY CounterID HAVING COUNT(*) > 100000 ORDER BY l DESC LIMIT 25;",
    "SELECT REGEXP_REPLACE(Referer, '^https?://(?:www\\.)?([^/]+)/.*$', '\\1') AS k, AVG(strlen(Referer)) AS l, COUNT(*) AS c, MIN(Referer) FROM hits WHERE Referer <> '' GROUP BY REGEXP_REPLACE(Referer, '^https?://(?:www\\.)?([^/]+)/.*$', '\\1') HAVING COUNT(*) > 100000 ORDER BY l DESC LIMIT 25;",
    "SELECT SUM(ResolutionWidth), SUM(ResolutionWidth + 1), SUM(ResolutionWidth + 2), SUM(ResolutionWidth + 3), SUM(ResolutionWidth + 4), SUM(ResolutionWidth + 5), SUM(ResolutionWidth + 6), SUM(ResolutionWidth + 7), SUM(ResolutionWidth + 8), SUM(ResolutionWidth + 9), SUM(ResolutionWidth + 10), SUM(ResolutionWidth + 11), SUM(ResolutionWidth + 12), SUM(ResolutionWidth + 13), SUM(ResolutionWidth + 14), SUM(ResolutionWidth + 15), SUM(ResolutionWidth + 16), SUM(ResolutionWidth + 17), SUM(ResolutionWidth + 18), SUM(ResolutionWidth + 19), SUM(ResolutionWidth + 20), SUM(ResolutionWidth + 21), SUM(ResolutionWidth + 22), SUM(ResolutionWidth + 23), SUM(ResolutionWidth + 24), SUM(ResolutionWidth + 25), SUM(ResolutionWidth + 26), SUM(ResolutionWidth + 27), SUM(ResolutionWidth + 28), SUM(ResolutionWidth + 29), SUM(ResolutionWidth + 30), SUM(ResolutionWidth + 31), SUM(ResolutionWidth + 32), SUM(ResolutionWidth + 33), SUM(ResolutionWidth + 34), SUM(ResolutionWidth + 35), SUM(ResolutionWidth + 36), SUM(ResolutionWidth + 37), SUM(ResolutionWidth + 38), SUM(ResolutionWidth + 39), SUM(ResolutionWidth + 40), SUM(ResolutionWidth + 41), SUM(ResolutionWidth + 42), SUM(ResolutionWidth + 43), SUM(ResolutionWidth + 44), SUM(ResolutionWidth + 45), SUM(ResolutionWidth + 46), SUM(ResolutionWidth + 47), SUM(ResolutionWidth + 48), SUM(ResolutionWidth + 49), SUM(ResolutionWidth + 50), SUM(ResolutionWidth + 51), SUM(ResolutionWidth + 52), SUM(ResolutionWidth + 53), SUM(ResolutionWidth + 54), SUM(ResolutionWidth + 55), SUM(ResolutionWidth + 56), SUM(ResolutionWidth + 57), SUM(ResolutionWidth + 58), SUM(ResolutionWidth + 59), SUM(ResolutionWidth + 60), SUM(ResolutionWidth + 61), SUM(ResolutionWidth + 62), SUM(ResolutionWidth + 63), SUM(ResolutionWidth + 64), SUM(ResolutionWidth + 65), SUM(ResolutionWidth + 66), SUM(ResolutionWidth + 67), SUM(ResolutionWidth + 68), SUM(ResolutionWidth + 69), SUM(ResolutionWidth + 70), SUM(ResolutionWidth + 71), SUM(ResolutionWidth + 72), SUM(ResolutionWidth + 73), SUM(ResolutionWidth + 74), SUM(ResolutionWidth + 75), SUM(ResolutionWidth + 76), SUM(ResolutionWidth + 77), SUM(ResolutionWidth + 78), SUM(ResolutionWidth + 79), SUM(ResolutionWidth + 80), SUM(ResolutionWidth + 81), SUM(ResolutionWidth + 82), SUM(ResolutionWidth + 83), SUM(ResolutionWidth + 84), SUM(ResolutionWidth + 85), SUM(ResolutionWidth + 86), SUM(ResolutionWidth + 87), SUM(ResolutionWidth + 88), SUM(ResolutionWidth + 89) FROM hits;",
    "SELECT SearchEngineID, ClientIP, COUNT(*) AS c, SUM(IsRefresh), AVG(ResolutionWidth) FROM hits WHERE SearchPhrase <> '' GROUP BY SearchEngineID, ClientIP ORDER BY c DESC LIMIT 10;",
    "SELECT WatchID, ClientIP, COUNT(*) AS c, SUM(IsRefresh), AVG(ResolutionWidth) FROM hits WHERE SearchPhrase <> '' GROUP BY WatchID, ClientIP ORDER BY c DESC LIMIT 10;",
    "SELECT WatchID, ClientIP, COUNT(*) AS c, SUM(IsRefresh), AVG(ResolutionWidth) FROM hits GROUP BY WatchID, ClientIP ORDER BY c DESC LIMIT 10;",
    "SELECT URL, COUNT(*) AS c FROM hits GROUP BY URL ORDER BY c DESC LIMIT 10;",
    "SELECT 1, URL, COUNT(*) AS c FROM hits GROUP BY 1, URL ORDER BY c DESC LIMIT 10;",
    "SELECT ClientIP, ClientIP - 1, ClientIP - 2, ClientIP - 3, COUNT(*) AS c FROM hits GROUP BY ClientIP, ClientIP - 1, ClientIP - 2, ClientIP - 3 ORDER BY c DESC LIMIT 10;",
    "SELECT URL, COUNT(*) AS PageViews FROM hits WHERE CounterID = 62 AND EventDate >= '2013-07-01' AND EventDate <= '2013-07-31' AND DontCountHits = 0 AND IsRefresh = 0 AND URL <> '' GROUP BY URL ORDER BY PageViews DESC LIMIT 10;",
    "SELECT Title, COUNT(*) AS PageViews FROM hits WHERE CounterID = 62 AND EventDate >= '2013-07-01' AND EventDate <= '2013-07-31' AND DontCountHits = 0 AND IsRefresh = 0 AND Title <> '' GROUP BY Title ORDER BY PageViews DESC LIMIT 10;",
    "SELECT URL, COUNT(*) AS PageViews FROM hits WHERE CounterID = 62 AND EventDate >= '2013-07-01' AND EventDate <= '2013-07-31' AND IsRefresh = 0 AND IsLink <> 0 AND IsDownload = 0 GROUP BY URL ORDER BY PageViews DESC OFFSET 1000 LIMIT 10;",
    "SELECT TraficSourceID, SearchEngineID, AdvEngineID, CASE WHEN (SearchEngineID = 0 AND AdvEngineID = 0) THEN Referer ELSE '' END AS Src, URL AS Dst, COUNT(*) AS PageViews FROM hits WHERE CounterID = 62 AND EventDate >= DATE '2013-07-01' AND EventDate <= DATE '2013-07-31' AND IsRefresh = 0 GROUP BY TraficSourceID, SearchEngineID, AdvEngineID, CASE WHEN (SearchEngineID = 0 AND AdvEngineID = 0) THEN Referer ELSE '' END, URL ORDER BY PageViews DESC OFFSET 1000 LIMIT 10;",
    "SELECT URLHash, EventDate, COUNT(*) AS PageViews FROM hits WHERE CounterID = 62 AND EventDate >= '2013-07-01' AND EventDate <= '2013-07-31' AND IsRefresh = 0 AND TraficSourceID IN (-1, 6) AND RefererHash = 3594120000172545465 GROUP BY URLHash, EventDate ORDER BY PageViews DESC OFFSET 100 LIMIT 10;",
    "SELECT WindowClientWidth, WindowClientHeight, COUNT(*) AS PageViews FROM hits WHERE CounterID = 62 AND EventDate >= '2013-07-01' AND EventDate <= '2013-07-31' AND IsRefresh = 0 AND DontCountHits = 0 AND URLHash = 2868770270353813622 GROUP BY WindowClientWidth, WindowClientHeight ORDER BY PageViews DESC OFFSET 10000 LIMIT 10;",
    "SELECT DATE_TRUNC('minute', EventTime) AS M, COUNT(*) AS PageViews FROM hits WHERE CounterID = 62 AND EventDate >= '2013-07-14' AND EventDate <= '2013-07-15' AND IsRefresh = 0 AND DontCountHits = 0 GROUP BY DATE_TRUNC('minute', EventTime) ORDER BY DATE_TRUNC('minute', EventTime) OFFSET 1000 LIMIT 10;",
];

#[test]
fn readme_queries_parse_count() {
    let mut ok = 0;
    let mut fail = Vec::new();
    for (i, sql) in README_QUERIES.iter().enumerate() {
        match parse_query(sql) {
            Ok(_) => ok += 1,
            Err(e) => fail.push((i + 1, sql, e)),
        }
    }
    eprintln!(
        "readme: {} parsed, {} failed (of {})",
        ok,
        fail.len(),
        README_QUERIES.len()
    );
    for (idx, sql, e) in &fail {
        eprintln!(
            "  #{} at {}: {} ... {:?}",
            idx,
            e.at,
            e.msg,
            &sql[..sql.len().min(80)]
        );
    }
    assert_eq!(fail.len(), 0, "readme: every query parses");
    assert_eq!(ok, README_QUERIES.len());
}

/// No rewrite touches a standard ClickBench query, so none takes a step more than it is written
/// with.
#[test]
fn readme_queries_are_planned_as_written() {
    let names = Box::leak(Box::<Names>::default());
    for sql in README_QUERIES {
        let written = parse_query(sql).unwrap();
        assert_eq!(unnest(written.clone(), &[], names), Ok(written), "{sql}");
    }
}

#[test]
fn parse_case_when() {
    let q = parse_query(
        "SELECT CASE WHEN (SearchEngineID = 0 AND AdvEngineID = 0) THEN Referer ELSE '' END AS Src FROM hits",
    )
    .unwrap();
    let Expr::Case {
        branches,
        otherwise,
    } = &q.select[0].expr
    else {
        panic!("expected CASE, got {:?}", q.select[0].expr)
    };
    assert_eq!(branches.len(), 1);
    assert!(matches!(branches[0].0, Expr::And(..)));
    assert_eq!(branches[0].1, Expr::Name(Name::Bare(Ident("Referer"))));
    assert_eq!(otherwise.as_deref(), Some(&Expr::Str("".into())));
    assert_eq!(q.select[0].alias, Some(Ident("Src")));

    let q =
        parse_query("SELECT case when a = 1 then b when c LIKE '%x%' then d end FROM t").unwrap();
    let Expr::Case {
        branches,
        otherwise,
    } = &q.select[0].expr
    else {
        panic!("expected CASE")
    };
    assert_eq!((branches.len(), otherwise.is_none()), (2, true));
    assert!(matches!(branches[1].0, Expr::Like { .. }));

    for sql in [
        "SELECT CASE ELSE 1 END FROM t",
        "SELECT CASE END FROM t",
        "SELECT CASE WHEN a = 1 THEN b FROM t",
        "SELECT CASE WHEN a = 1 b END FROM t",
    ] {
        assert!(parse_query(sql).is_err(), "accepted {sql}");
    }
}

#[test]
fn parenthesised_predicates_and_expressions() {
    let q = parse_query("SELECT COUNT(*) FROM t WHERE (a = 1 AND b = 2) AND c = 3").unwrap();
    let Some(Expr::And(left, _)) = &q.where_ else {
        panic!("expected AND")
    };
    assert!(matches!(left.as_ref(), Expr::And(..)));

    let q = parse_query("SELECT COUNT(*) FROM t WHERE ((a = 1))").unwrap();
    assert!(matches!(q.where_, Some(Expr::Compare { .. })));

    // A parenthesis that opens an expression parses as one.
    for sql in [
        "SELECT COUNT(*) FROM t WHERE (a + 1) = 2",
        "SELECT COUNT(*) FROM t WHERE (a) = 2",
        "SELECT COUNT(*) FROM t WHERE ((a + 1)) = 2",
        "SELECT COUNT(*) FROM t WHERE (length(a)) = 2",
        "SELECT COUNT(*) FROM t WHERE (a = 1) = 2",
    ] {
        let q = parse_query(sql).unwrap();
        assert!(matches!(q.where_, Some(Expr::Compare { .. })), "{sql}");
    }
    for sql in [
        "SELECT COUNT(*) FROM t WHERE (a = 1",
        "SELECT COUNT(*) FROM t WHERE (a + 1) b",
    ] {
        assert!(parse_query(sql).is_err(), "accepted {sql}");
    }
    // A number that no operator follows is a condition, in as many parentheses as it has.
    let where_of = |sql| parse_query(sql).unwrap().where_;
    let number = where_of("SELECT COUNT(*) FROM t WHERE a + 1");
    assert!(matches!(number, Some(Expr::Binary { .. })));
    assert_eq!(where_of("SELECT COUNT(*) FROM t WHERE ((a + 1))"), number);
    let deep = format!(
        "SELECT COUNT(*) FROM t WHERE {}a = 1{}",
        "(".repeat(10_000),
        ")".repeat(10_000)
    );
    assert!(parse_query(&deep).is_err());
}

#[test]
fn casts_bind_tighter_than_arithmetic() {
    fn item(sql: &str) -> Expr<'_> {
        parse_query(sql).unwrap().select.remove(0).expr
    }
    let cast = |expr: Expr<'static>, to| Expr::cast(expr, to);
    let binary = |op, left, right| Expr::Binary {
        op,
        left: Box::new(left),
        right: Box::new(right),
    };
    let a = || Expr::Name(Name::Bare(Ident("a")));
    assert_eq!(
        item("SELECT CAST(a AS DOUBLE PRECISION) / 2 FROM t"),
        binary(BinOp::Div, cast(a(), "DOUBLE"), Expr::Int(2))
    );
    assert_eq!(
        item("SELECT -a::bigint % 3 FROM t"),
        binary(
            BinOp::Neg,
            Expr::Int(0),
            binary(BinOp::Rem, cast(a(), "bigint"), Expr::Int(3))
        )
    );
    assert_eq!(
        item("SELECT a::INTEGER::VARCHAR FROM t"),
        cast(cast(a(), "INTEGER"), "VARCHAR")
    );
    for sql in [
        "SELECT CAST(a) FROM t",
        "SELECT CAST(a AS) FROM t",
        "SELECT a: INTEGER FROM t",
    ] {
        assert!(parse_query(sql).is_err(), "accepted {sql}");
    }
}

#[test]
fn concat_binds_looser_than_arithmetic() {
    let q = parse_query("SELECT 'a' || b + 1 || -c FROM t").unwrap();
    let binary = |op, left, right| Expr::Binary {
        op,
        left: Box::new(left),
        right: Box::new(right),
    };
    let (b, c) = (
        Expr::Name(Name::Bare(Ident("b"))),
        Expr::Name(Name::Bare(Ident("c"))),
    );
    let joined = binary(
        BinOp::Concat,
        Expr::Str("a".into()),
        binary(BinOp::Add, b, Expr::Int(1)),
    );
    let negated = binary(BinOp::Neg, Expr::Int(0), c);
    assert_eq!(q.select[0].expr, binary(BinOp::Concat, joined, negated));
    assert!(parse_query("SELECT a | b FROM t").is_err());
}

#[test]
fn a_type_has_every_name_of_duckdb_s() {
    use CastKind::*;
    for (kind, names) in [
        (
            Int32,
            "INTEGER, int, Int4, INT32, INTEGRAL, SIGNED, \"integer\"",
        ),
        (Int64, "BIGINT, int8, INT64, LONG, OID, \"Long\""),
        (Double, "DOUBLE, double precision, FLOAT8, \"double\""),
        (Text, "VARCHAR, text, STRING, CHAR, BPCHAR, NVARCHAR"),
        (Boolean, "BOOLEAN, bool, LOGICAL"),
        (Date, "DATE, \"date\""),
        (
            Timestamp { utc: false },
            "TIMESTAMP, datetime, TIMESTAMP_US, timestamp without time zone",
        ),
        (
            Timestamp { utc: true },
            "TIMESTAMPTZ, TIMESTAMP WITH TIME ZONE, \"timestamp with time zone\"",
        ),
        (Interval, "INTERVAL"),
        (Other, "TINYINT, FLOAT, UUID, TIMESTAMP_S, nothing"),
    ] {
        for name in names.split(", ") {
            for sql in [
                format!("SELECT CAST(a AS {name}) FROM t"),
                format!("SELECT a::{name} FROM t"),
            ] {
                let query = parse_query(&sql).unwrap();
                let Expr::Cast { to, .. } = query.select[0].expr else {
                    panic!("expected a cast: {sql}")
                };
                assert_eq!(to.kind, kind, "{sql}");
            }
        }
    }
    assert!(parse_query("SELECT CAST(a AS TIMESTAMP WITH ZONE) FROM t").is_err());
}

#[test]
fn a_date_literal_is_its_string_cast() {
    let q = parse_query("SELECT COUNT(*) FROM t WHERE EventDate >= DATE '2013-07-01'").unwrap();
    let Some(Expr::Compare { right, .. }) = &q.where_ else {
        panic!("expected comparison")
    };
    let day = Expr::Str("2013-07-01".into());
    assert_eq!(right.as_ref(), &Expr::cast(day, "DATE"));
}

#[test]
fn rejects_malformed_string_literals() {
    for sql in [
        "SELECT COUNT(*) FROM hits WHERE URL = 'abc",
        "SELECT COUNT(*) FROM hits WHERE URL = 'é",
        "SELECT COUNT(*) FROM hits WHERE URL = '",
        "SELECT COUNT(*) FROM hits WHERE Title = 'it''s",
    ] {
        assert!(parse_query(sql).is_err(), "accepted {sql}");
    }
    let q = parse_query("SELECT COUNT(*) FROM hits WHERE URL = 'é'").unwrap();
    assert!(q.where_.is_some());
}

#[test]
fn a_doubled_quote_in_a_string_is_one_quote() {
    for (sql, value) in [
        ("SELECT COUNT(*) FROM t WHERE s = 'it''s'", "it's"),
        ("SELECT COUNT(*) FROM t WHERE s = ''''", "'"),
        ("SELECT COUNT(*) FROM t WHERE s = 'a''''b'", "a''b"),
        ("SELECT COUNT(*) FROM t WHERE s = ''", ""),
    ] {
        let q = parse_query(sql).unwrap();
        let Some(Expr::Compare { right, .. }) = &q.where_ else {
            panic!("{sql}: expected comparison")
        };
        assert_eq!(right.as_ref(), &Expr::Str(value.into()), "{sql}");
    }
}

#[test]
fn a_quoted_identifier_is_a_name_and_never_a_keyword() {
    let q = parse_query(
        "SELECT \"CounterID\", \"count\", \"Search Phrase\" AS \"from\" FROM \"hits\" \
         WHERE \"select\" = 1",
    )
    .unwrap();
    let names: Vec<_> = q.select.iter().map(|item| item.expr.clone()).collect();
    assert_eq!(
        names,
        ["CounterID", "count", "Search Phrase"].map(|name| Expr::Name(Name::Bare(Ident(name))))
    );
    assert_eq!(q.select[2].alias, Some(Ident("from")));
    assert_eq!(q.from.source, Source::Named(Ident("hits")));
    let Some(Expr::Compare { left, .. }) = &q.where_ else {
        panic!("expected comparison")
    };
    assert_eq!(left.as_ref(), &Expr::Name(Name::Bare(Ident("select"))));
    for sql in [
        "SELECT \"a FROM t",
        "SELECT \"\" FROM t",
        "SELECT \"a\"\"b\" FROM t",
    ] {
        assert!(parse_query(sql).is_err(), "accepted {sql}");
    }
}

/// Every word the parser reads as part of SQL is a name in quotes, wherever a name may stand, as
/// in DuckDB.
#[test]
fn every_word_of_sql_is_a_name_in_quotes() {
    let words = "all and anti approx_count_distinct as asc asof avg between both by case cast corr \
                 count create cross cube current date desc distinct else end escape except exists \
                 extract false fetch filter first following for from full glob group grouping \
                 having if ifnull ilike in inner intersect interval is join last leading left like \
                 limit max median min natural next not null nulls offset on only or order outer \
                 over partition position positional preceding precision qualify quantile_cont range \
                 recursive right rollup row rows select semi sets similar stddev substring sum then \
                 timestamp timestamptz to trailing trim true try_cast unbounded union using when \
                 where with within";
    for word in words.split_whitespace() {
        let column = Expr::Name(Name::Bare(Ident(word)));
        let sql = format!(
            r#"WITH "{word}" AS (SELECT 1 AS k)
               SELECT "{word}", COUNT(*) "{word}", SUM("{word}") OVER () "{word}", 'x' "{word}"
               FROM "{word}" "{word}" JOIN u "{word}" ON "{word}" = 1
               WHERE "{word}" = 1 AND ("{word}" + 1) = 2 AND a LIKE 'x' AND NOT "{word}" IN (1)
               GROUP BY "{word}", ("{word}")
               HAVING "{word}" > 1
               ORDER BY "{word}", "{word}".a"#
        );
        let query = parse_query(&sql).unwrap_or_else(|err| panic!("{sql}: {err:?}"));
        assert_eq!(query.from.with[0].name, Ident(word));
        assert_eq!(query.select[0].expr, column);
        for item in &query.select[1..] {
            assert_eq!(item.alias, Some(Ident(word)));
        }
        let Source::Join(join) = &query.from.source else {
            panic!("{word}: no join")
        };
        assert_eq!(join.left.source, Source::Named(Ident(word)));
        for side in [&join.left, &join.right] {
            assert_eq!(side.alias, Some(Ident(word)));
        }
        assert_eq!(query.group_by, [column.clone(), column]);
    }
}

/// An aggregate is a function, not a word of SQL: its name calls it in quotes too, and alone is
/// a column's, as in DuckDB.
#[test]
fn an_aggregate_is_called_by_its_name() {
    let query = parse_query(r#"SELECT "count"(*), "SUM"(a), max, "min" FROM t"#).unwrap();
    let items: Vec<_> = query.select.iter().map(|item| &item.expr).collect();
    assert_eq!(*items[0], Expr::aggregate(AggFn::Count, Expr::Star));
    let a = Expr::Name(Name::Bare(Ident("a")));
    assert_eq!(*items[1], Expr::aggregate(AggFn::Sum, a));
    assert_eq!(*items[2], Expr::Name(Name::Bare(Ident("max"))));
    assert_eq!(*items[3], Expr::Name(Name::Bare(Ident("min"))));
}

/// A set operation reaches no plan as written: it is refused by name ([`super::unnest`]
/// rewrites those it can first). An INNER JOIN reads both its tables, each by its name.
#[test]
fn plans_no_set_operation_as_written() {
    let sql = "SELECT UserID FROM hits EXCEPT SELECT UserID FROM users";
    let refused = inline(&parse_query(sql).unwrap(), &[]);
    assert!(
        matches!(refused, Err(PlanError::Unsupported(_))),
        "{sql}: {refused:?}"
    );
    let sql = "SELECT COUNT(*) FROM hits h JOIN users ON h.UserID = users.UserID";
    let (joined, _) = inline(&parse_query(sql).unwrap(), &[]).unwrap();
    let sides = [
        (Ident("hits"), Ident("h")),
        (Ident("users"), Ident("users")),
    ];
    let Reads::Join(join) = &joined.from else {
        panic!("{sql} reads {:?}", joined.from);
    };
    assert_eq!((join.kind, join.sides), (JoinKind::Inner, sides));
    // A comma is a CROSS JOIN, which binds less than a JOIN.
    let listed = parse_query("SELECT 1 FROM a, b JOIN c ON b.k = c.k").unwrap();
    let Source::Join(join) = &listed.from.source else {
        panic!("tables listed by commas are joined");
    };
    assert!(join.kind == JoinKind::Inner && join.on.is_none());
    assert!(matches!(join.right.source, Source::Join(_)));
}

/// A LEFT, SEMI or ANTI JOIN keeps its kind. A merged side's own filter applies where the join
/// keeps its rows: the right side's joins the ON, before rows pair, and the left side's the
/// WHERE.
#[test]
fn a_join_keeps_its_kind_and_each_side_s_own_filter() {
    for (word, kind) in [
        ("LEFT", JoinKind::Left),
        ("SEMI", JoinKind::Semi),
        ("ANTI", JoinKind::Anti),
    ] {
        let sql = format!(
            "SELECT a.x FROM (SELECT x, k FROM t WHERE x > 1) a {word} JOIN \
             (SELECT k FROM u WHERE k < 5) b ON a.k = b.k WHERE a.x < 9"
        );
        let (joined, _) = inline(&parse_query(&sql).unwrap(), &[]).unwrap();
        let Reads::Join(join) = &joined.from else {
            panic!("{sql} reads {:?}", joined.from);
        };
        assert_eq!(join.kind, kind, "{sql}");
        let printed = |expr: &Expr<'_>| format!("{expr:?}");
        let (on, where_) = (
            printed(join.on.as_ref().unwrap()),
            printed(joined.where_.as_ref().unwrap()),
        );
        assert!(
            on.contains("Int(5)") && !on.contains("Int(1)"),
            "{sql}: ON {on}"
        );
        assert!(
            where_.contains("Int(1)") && where_.contains("Int(9)"),
            "{sql}: {where_}"
        );
        assert!(!where_.contains("Int(5)"), "{sql}: WHERE {where_}");
    }
}

/// `DISTINCT ON` keeps the first row, in the query's order, of those alike in its keys.
#[test]
fn distinct_on_is_a_qualify() {
    let parsed = |sql: &str| format!("{:?}", parse_query(sql).unwrap());
    for (sql, same) in [
        (
            "SELECT DISTINCT ON (g, x + 1) g, y FROM t WHERE x > 1 ORDER BY g, y DESC LIMIT 2",
            "SELECT g, y FROM t WHERE x > 1
             QUALIFY row_number() OVER (PARTITION BY g, x + 1 ORDER BY g, y DESC) = 1
             ORDER BY g, y DESC LIMIT 2",
        ),
        // A place and a name are the SELECT item's.
        (
            "SELECT DISTINCT ON (1) a % 2 AS b, c FROM t ORDER BY b, 2",
            "SELECT a % 2 AS b, c FROM t
             QUALIFY row_number() OVER (PARTITION BY a % 2 ORDER BY a % 2, c) = 1 ORDER BY b, 2",
        ),
        (
            "SELECT x FROM (SELECT DISTINCT ON (g) x FROM t) UNION (SELECT DISTINCT ON (g) x FROM u ORDER BY x)",
            "SELECT x FROM (SELECT x FROM t QUALIFY row_number() OVER (PARTITION BY g) = 1)
             UNION (SELECT x FROM u QUALIFY row_number() OVER (PARTITION BY g ORDER BY x) = 1 ORDER BY x)",
        ),
    ] {
        assert_eq!(parsed(sql), parsed(same), "{sql}");
    }
    for sql in [
        "SELECT DISTINCT ON (g) x FROM t UNION SELECT x FROM u",
        "SELECT x FROM t UNION SELECT DISTINCT ON (g) x FROM u ORDER BY x",
        "SELECT DISTINCT ON (g) x FROM t UNION SELECT x FROM (SELECT x FROM u)",
        "SELECT DISTINCT ON (g) x FROM t QUALIFY RANK() OVER (ORDER BY x) = 1",
        "SELECT DISTINCT ON (3) x, y FROM t",
        "SELECT DISTINCT ON (1) * FROM t",
        "SELECT DISTINCT ON (y + 1) x AS y FROM t",
        "SELECT DISTINCT ON ((SELECT 1)) x FROM t",
    ] {
        assert!(parse_query(sql).is_err(), "{sql}");
    }
}

/// `OVER name` is the window that its query's own WINDOW clause names, as if written out.
#[test]
fn a_named_window_is_the_one_written() {
    let parsed = |sql: &str| format!("{:?}", parse_query(sql).unwrap());
    let over = "(PARTITION BY g ORDER BY x DESC)";
    let sql = |a: &str, b: &str, clause: &str| {
        format!(
            "SELECT SUM(x) OVER {a} AS s, COUNT(*) OVER {b} AS c FROM t WHERE x > 1 {clause}
             QUALIFY RANK() OVER {a} < 3 ORDER BY x"
        )
    };
    let clause = format!("WINDOW w AS {over}, \"V\" AS (ROWS 1 PRECEDING)");
    assert_eq!(
        parsed(&sql("w", "v", &clause)),
        parsed(&sql(over, "(ROWS 1 PRECEDING)", ""))
    );
    // A nested query has its own, and a name is still a column's.
    parsed("SELECT RANK() OVER w FROM (SELECT x, COUNT(*) OVER w AS c FROM t WINDOW w AS (PARTITION BY y)) WINDOW w AS (ORDER BY c)");
    parsed("SELECT window, x FROM t ORDER BY window");
    for sql in [
        "SELECT RANK() OVER w FROM t",
        "SELECT RANK() OVER w FROM (SELECT x FROM t WINDOW w AS (ORDER BY x))",
        "SELECT RANK() OVER w FROM t WINDOW w AS (ORDER BY x), w AS (ORDER BY y)",
        "SELECT RANK() OVER w FROM t WINDOW w AS (ORDER BY (SELECT 1))",
        "SELECT x FROM t WINDOW w AS (ORDER BY x) ORDER BY RANK() OVER w",
        "SELECT RANK() OVER w FROM t UNION SELECT 1 WINDOW w AS (ORDER BY x)",
    ] {
        assert!(parse_query(sql).is_err(), "{sql}");
    }
}

/// `IS [NOT] DISTINCT FROM` parses as its own comparison, and `IS TRUE` as one of it.
#[test]
fn is_distinct_from_parses() {
    let where_ = |sql: &str| {
        let query = format!("SELECT x FROM t WHERE {sql}");
        format!("{:?}", parse_query(&query).unwrap().where_.unwrap())
    };
    let distinct = "a IS DISTINCT FROM b + 1";
    let query = format!("SELECT x FROM t WHERE {distinct}");
    let query = parse_query(&query).unwrap();
    assert!(
        matches!(query.where_, Some(Expr::Distinct { ref right, negated: false, .. })
            if matches!(**right, Expr::Binary { .. })),
        "{:?}",
        query.where_
    );
    for (sql, same) in [
        ("a IS TRUE", "CAST(a AS BOOLEAN) IS NOT DISTINCT FROM TRUE"),
        (
            "a IS NOT FALSE",
            "CAST(a AS BOOLEAN) IS DISTINCT FROM FALSE",
        ),
    ] {
        assert_eq!(where_(sql), where_(same), "{sql}");
    }
    assert!(parse_query("SELECT x FROM t WHERE a IS DISTINCT b").is_err());
}

#[test]
fn rejects_oversized_and_deeply_nested_sql() {
    let deep = format!(
        "SELECT {}1{} FROM hits",
        "(".repeat(10_000),
        ")".repeat(10_000)
    );
    assert!(parse_query(&deep).is_err());
    let negations = format!("SELECT {}1 FROM hits", "-".repeat(10_000));
    assert!(parse_query(&negations).is_err());
    let sums = format!("SELECT 1{} FROM hits", "+1".repeat(5_000));
    assert!(parse_query(&sums).is_err());
    let ands = format!(
        "SELECT COUNT(*) FROM hits WHERE {}",
        vec!["a = 1"; 5_000].join(" AND ")
    );
    assert!(parse_query(&ands).is_err());
    let long = format!(
        "SELECT COUNT(*) FROM hits WHERE URL = '{}'",
        "x".repeat(70_000)
    );
    assert!(parse_query(&long).is_err());
}

#[test]
fn comments_are_whitespace() {
    for sql in [
        "SELECT COUNT(*) FROM hits -- every row",
        "SELECT COUNT(*) FROM hits WHERE CounterID = 38 --1",
        "SELECT /* all */ COUNT(*) FROM hits",
        "SELECT COUNT(*) /* a -- b */ FROM hits /**/",
        "-- leading\nSELECT COUNT(*)\n-- between\nFROM hits --",
    ] {
        let q = parse_query(sql).unwrap_or_else(|err| panic!("{sql}: {err:?}"));
        assert_eq!(table(&q), "hits", "{sql}");
    }
    // A comment ends a token, and `-` before a number is still a minus.
    let q = parse_query("SELECT SUM(ResolutionWidth --100\n) FROM hits").unwrap();
    assert!(
        matches!(&q.select[0].expr, Expr::Agg { arg, .. } if **arg == Expr::Name(Name::Bare(Ident("ResolutionWidth"))))
    );
    let q = parse_query("SELECT COUNT(*) FROM t WHERE a = - 1").unwrap();
    assert!(matches!(q.where_, Some(Expr::Compare { .. })));
    for sql in [
        "SELECT COUNT(*) FROM hits /* open",
        "SELECT COUNT(*) FROM hits /*/",
    ] {
        assert!(parse_query(sql).is_err(), "accepted {sql}");
    }
}

#[test]
fn bang_equals_is_not_equal() {
    for sql in [
        "SELECT COUNT(*) FROM t WHERE a != 0",
        "SELECT COUNT(*) FROM t WHERE a<>0",
    ] {
        let q = parse_query(sql).unwrap();
        assert!(
            matches!(
                q.where_,
                Some(Expr::Compare {
                    op: CmpOp::NotEq,
                    ..
                })
            ),
            "{sql}"
        );
    }
    for sql in [
        "SELECT COUNT(*) FROM t WHERE a ! = 0",
        "SELECT COUNT(*) FROM t WHERE !a",
    ] {
        assert!(parse_query(sql).is_err(), "accepted {sql}");
    }
}

/// A call stands as a predicate where no operator follows it; ILIKE, GLOB, SIMILAR TO, `~`
/// and `!~` are the calls DuckDB names them, NOT around a negation.
#[test]
fn pattern_operators_are_calls() {
    for (sql, function, negated) in [
        ("regexp_matches(a, 'x')", "regexp_matches", false),
        (
            "(regexp_full_match(a, 'x', 'i'))",
            "regexp_full_match",
            false,
        ),
        ("a ILIKE 'x'", "~~*", false),
        ("a not ilike 'x'", "~~*", true),
        ("a GLOB '*x'", "~~~", false),
        ("a SIMILAR TO 'x'", "regexp_full_match", false),
        ("a NOT SIMILAR TO 'x'", "regexp_full_match", true),
        ("a ~ 'x'", "regexp_matches", false),
        ("a!~'x'", "regexp_matches", true),
    ] {
        let sql = format!("SELECT COUNT(*) FROM t WHERE {sql}");
        let where_ = parse_query(&sql).unwrap().where_.unwrap();
        let call = match (where_, negated) {
            (Expr::Not(call), true) => *call,
            (call, false) => call,
            (other, _) => panic!("{sql}: {other:?}"),
        };
        assert!(
            matches!(&call, Expr::Call { name, args, .. } if name.0 == function && args.len() > 1),
            "{sql}"
        );
    }
    for sql in [
        "a NOT ~ 'x'",
        "a ~",
        "a SIMILAR 'x'",
        "a ! ~ 'x'",
        "a ~~ 'x'",
    ] {
        let sql = format!("SELECT COUNT(*) FROM t WHERE {sql}");
        assert!(parse_query(&sql).is_err(), "accepted {sql}");
    }
}

#[test]
fn a_table_alias_and_columns_named_with_a_table() {
    let q = parse_query("SELECT h.URL FROM hits AS h").unwrap();
    assert_eq!((table(&q), q.alias), ("hits", Some(Ident("h"))));
    assert_eq!(
        q.select[0].expr,
        Expr::Name(Name::Column {
            table: Ident("h"),
            column: Ident("URL")
        })
    );
    let q = parse_query("SELECT COUNT(*) FROM hits h WHERE \"h\".\"a\" = 1 LIMIT 1").unwrap();
    assert_eq!(q.alias, Some(Ident("h")));
    let q = parse_query("SELECT COUNT(*) FROM hits WHERE a = 1").unwrap();
    assert_eq!(q.alias, None);
    for sql in [
        "SELECT h. FROM hits h",
        "SELECT COUNT(*) FROM hits AS",
        "SELECT a.b.c FROM t",
        "SELECT COUNT(*) FROM hits h k",
        "SELECT h.* AS c FROM hits h",
        "SELECT * c FROM hits h",
        "SELECT main.h.* FROM hits h",
    ] {
        assert!(parse_query(sql).is_err(), "accepted {sql}");
    }
}

#[test]
fn or_binds_looser_than_and_and_not_tighter() {
    let q =
        parse_query("SELECT COUNT(*) FROM t WHERE a = 1 AND b = 2 OR NOT c = 3 AND d = 4").unwrap();
    let Some(Expr::Or(left, right)) = &q.where_ else {
        panic!("expected OR, got {:?}", q.where_)
    };
    assert!(matches!(left.as_ref(), Expr::And(..)));
    let Expr::And(not, _) = right.as_ref() else {
        panic!("expected AND, got {right:?}")
    };
    assert!(matches!(not.as_ref(), Expr::Not(_)));
    let q = parse_query("SELECT COUNT(*) FROM t WHERE NOT (a = 1 OR b = 2)").unwrap();
    assert!(matches!(&q.where_, Some(Expr::Not(inner)) if matches!(**inner, Expr::Or(..))));
    let q = parse_query("SELECT CASE WHEN a = 1 OR b = 2 THEN c END FROM t HAVING x = 1 OR y = 2")
        .unwrap();
    assert!(matches!(q.having, Some(Expr::Or(..))));
    let nots = format!(
        "SELECT COUNT(*) FROM t WHERE {}a = 1",
        "NOT ".repeat(10_000)
    );
    assert!(parse_query(&nots).is_err());
    for sql in [
        "SELECT COUNT(*) FROM t WHERE a = 1 OR",
        "SELECT COUNT(*) FROM t WHERE NOT",
        "SELECT COUNT(*) FROM t WHERE OR a = 1",
    ] {
        assert!(parse_query(sql).is_err(), "accepted {sql}");
    }
}

#[test]
fn between_takes_expressions_and_its_own_and() {
    let q = parse_query("SELECT COUNT(*) FROM t WHERE a NOT BETWEEN 1 + 1 AND b - 2 AND c = 3")
        .unwrap();
    let Some(Expr::And(between, _)) = &q.where_ else {
        panic!("expected AND, got {:?}", q.where_)
    };
    let Expr::Between { low, negated, .. } = between.as_ref() else {
        panic!("expected BETWEEN, got {between:?}")
    };
    assert!(*negated && matches!(low.as_ref(), Expr::Binary { .. }));
    for sql in [
        "SELECT COUNT(*) FROM t WHERE a BETWEEN 1",
        "SELECT COUNT(*) FROM t WHERE a BETWEEN 1 OR 2",
        "SELECT COUNT(*) FROM t WHERE a BETWEEN AND 2",
    ] {
        assert!(parse_query(sql).is_err(), "accepted {sql}");
    }
}

#[test]
fn is_null_and_is_not_null() {
    for (sql, negated) in [
        ("SELECT COUNT(*) FROM t WHERE a IS NULL", false),
        ("SELECT COUNT(*) FROM t WHERE a is not null", true),
    ] {
        let q = parse_query(sql).unwrap();
        assert!(
            matches!(&q.where_, Some(Expr::IsNull { negated: n, .. }) if *n == negated),
            "{sql}"
        );
    }
    for sql in [
        "SELECT COUNT(*) FROM t WHERE a IS",
        "SELECT COUNT(*) FROM t WHERE a IS NOT",
        "SELECT COUNT(*) FROM t WHERE a IS 1",
        "SELECT COUNT(*) FROM t WHERE a NOT IS NULL",
    ] {
        assert!(parse_query(sql).is_err(), "accepted {sql}");
    }
}

#[test]
fn select_distinct() {
    let q = parse_query("SELECT DISTINCT a, b FROM t").unwrap();
    assert!(q.distinct);
    assert_eq!(q.select.len(), 2);
    assert!(!parse_query("SELECT a FROM t").unwrap().distinct);
    // DISTINCT inside COUNT is the aggregate's.
    assert!(
        !parse_query("SELECT COUNT(DISTINCT a) FROM t")
            .unwrap()
            .distinct
    );
    assert!(parse_query("SELECT DISTINCT FROM t").is_err());
}

/// A `_` between two digits is no part of the number, in the whole, the fraction or the exponent.
/// What else follows a number at once is the next token, an alias here, as in DuckDB.
#[test]
fn a_numbers_digits_are_grouped_by_underscores() {
    let double = |expr: &Expr<'_>| match expr {
        Expr::Int(value) => Some(*value as f64),
        Expr::Number(number) => number.double(),
        _ => None,
    };
    for (number, value, alias) in [
        ("1_000", 1000.0, None),
        ("1_0.5", 10.5, None),
        ("1.2_5", 1.25, None),
        ("1e1_0", 1e10, None),
        ("1_0.5e+0_1", 105.0, None),
        ("1__0", 1.0, Some("__0")),
        ("1_", 1.0, Some("_")),
        ("1.5_", 1.5, Some("_")),
        ("1e1_", 10.0, Some("_")),
        ("1_000a", 1000.0, Some("a")),
        ("1 _000", 1.0, Some("_000")),
    ] {
        let sql = format!("SELECT {number} FROM t");
        let item = &parse_query(&sql).unwrap().select[0];
        let named = item.alias.map(|alias| alias.0);
        assert_eq!((double(&item.expr), named), (Some(value), alias), "{sql}");
    }
    let least = parse_query("SELECT -9_223_372_036_854_775_808 FROM t").unwrap();
    assert_eq!(least.select[0].expr, Expr::Int(i64::MIN));
    for sql in ["1_.5", "1._5", "1e-_1", "1.5.5"] {
        assert!(
            parse_query(&format!("SELECT {sql} FROM t")).is_err(),
            "{sql}"
        );
    }
    let query = parse_query("SELECT a FROM t LIMIT 1_0 OFFSET 2_0").unwrap();
    assert_eq!((query.limit, query.offset), (Some(10), Some(20)));
}

/// WITH names queries, each with its columns' names or none; a FROM nests a query, its alias
/// and the names of its columns after it; RECURSIVE is refused.
#[test]
fn parse_with_and_nested_queries() {
    let q = parse_query(
        "WITH a (x, y) AS (SELECT p, q FROM t), b AS (SELECT x FROM a) \
         SELECT n FROM (SELECT x n FROM b) AS c (n)",
    )
    .unwrap();
    let names: Vec<_> = q.from.with.iter().map(|cte| cte.name.0).collect();
    assert_eq!(names, ["a", "b"]);
    assert_eq!(q.from.with[0].columns, [Ident("x"), Ident("y")]);
    assert_eq!(table(&q.from.with[1].query), "a");
    assert_eq!(q.alias, Some(Ident("c")));
    let Source::Nested { query, columns, .. } = &q.from.source else {
        panic!("a nested query");
    };
    assert_eq!(columns, &[Ident("n")]);
    assert_eq!(query.select[0].alias, Some(Ident("n")));
    assert_eq!(table(query), "b");
    for sql in [
        "WITH RECURSIVE t AS (SELECT a FROM x) SELECT a FROM t",
        "WITH t AS SELECT a FROM x SELECT a FROM t",
        "WITH t AS (SELECT a FROM x) SELECT a FROM t u (b)",
        "SELECT a FROM (SELECT a FROM x",
    ] {
        assert!(parse_query(sql).is_err(), "accepted {sql}");
    }
}

/// `sql` parsed and rewritten.
fn rewritten(sql: &str) -> Written<'_> {
    unnest(parse_query(sql).unwrap(), &[], Box::leak(Box::default())).unwrap()
}

/// A grouped query's windows read its groups from the grouped query nested in it, each value a
/// window reads a column there: the query as if so written.
#[test]
fn windows_over_groups_are_split_from_them_into_a_nested_query() {
    let same = |split: &str, nested: &str| {
        assert_eq!(rewritten(split), parse_query(nested).unwrap(), "{split}");
    };
    same(
        "WITH t AS (SELECT * FROM hits) SELECT k, COUNT(*) AS c, ROW_NUMBER() OVER (PARTITION BY \
         k ORDER BY COUNT(*) DESC, SUM(x)) AS r FROM t WHERE x > 0 GROUP BY k HAVING COUNT(*) > 1 \
         ORDER BY k, r LIMIT 5",
        "WITH t AS (SELECT * FROM hits) SELECT k, c AS c, ROW_NUMBER() OVER (PARTITION BY k \
         ORDER BY c DESC, \"#g0\") AS r FROM (SELECT k, COUNT(*) AS c, SUM(x) AS \"#g0\" FROM t \
         WHERE x > 0 GROUP BY k HAVING COUNT(*) > 1) ORDER BY k, r LIMIT 5",
    );
    // A window or a value it cannot name stays where it is written, for the planner to refuse.
    for written in [
        "SELECT k, ROW_NUMBER() OVER (ORDER BY COUNT(*)) FROM t GROUP BY k",
        "SELECT COUNT(*), ROW_NUMBER() OVER () AS r FROM t GROUP BY k",
        "SELECT k, ROW_NUMBER() OVER () AS r FROM t GROUP BY 1",
    ] {
        assert_eq!(rewritten(written), parse_query(written).unwrap());
    }
}

/// A row query's windows inside expressions are lifted into a query nested in it, each column
/// its expressions read beside them, identical windows once: the query as if so written.
#[test]
fn windows_in_expressions_are_lifted_into_a_nested_query() {
    let same = |lifted: &str, nested: &str| {
        assert_eq!(rewritten(lifted), parse_query(nested).unwrap(), "{lifted}");
    };
    same(
        "SELECT a, a - ROW_NUMBER() OVER (PARTITION BY t ORDER BY b) AS d, SUM(b) OVER \
         (PARTITION BY t) AS s FROM x WHERE b > 0 ORDER BY t, a / SUM(b) OVER (PARTITION BY t) \
         LIMIT 3",
        "SELECT a, a - \"#w0\" AS d, \"#w1\" AS s FROM (SELECT a AS a, ROW_NUMBER() OVER \
         (PARTITION BY t ORDER BY b) AS \"#w0\", SUM(b) OVER (PARTITION BY t) AS \"#w1\", t AS t \
         FROM x WHERE b > 0) ORDER BY t, a / \"#w1\" LIMIT 3",
    );
    same(
        "SELECT DISTINCT a - RANK() OVER (ORDER BY b) AS d FROM x ORDER BY d",
        "SELECT DISTINCT a - \"#w0\" AS d FROM (SELECT a AS a, RANK() OVER (ORDER BY b) AS \
         \"#w0\" FROM x) ORDER BY d",
    );
    // A grouped query's windows are split from its groups, then lifted from the row query.
    same(
        "SELECT k, COUNT(*) / SUM(COUNT(*)) OVER () AS s FROM t GROUP BY k",
        "SELECT k, \"#g0\" / \"#w0\" AS s FROM (SELECT k AS k, \"#g0\" AS \"#g0\", \
         SUM(\"#g0\") OVER () AS \"#w0\" FROM (SELECT k, COUNT(*) AS \"#g0\" FROM t GROUP BY k))",
    );
    // No window inside an expression, or a column it cannot name, leaves the query as written.
    for written in [
        "SELECT a, RANK() OVER (ORDER BY b) AS r FROM x ORDER BY r",
        "SELECT a - RANK() OVER (ORDER BY b) FROM x",
        "SELECT *, a - RANK() OVER (ORDER BY b) AS d FROM x",
        "SELECT x.a - RANK() OVER (ORDER BY b) AS d, a AS e FROM x",
    ] {
        assert_eq!(rewritten(written), parse_query(written).unwrap());
    }
}

/// Only the queries written count towards the 16 a statement may nest, not those made for
/// their windows: each of these 16 is three.
#[test]
fn queries_made_for_windows_do_not_count_as_nested() {
    let nested = (0..16).fold("t".to_string(), |from, _| {
        let share = "SUM(c) / SUM(SUM(c)) OVER () AS c";
        format!("(SELECT k, {share} FROM {from} GROUP BY k)")
    });
    let sql = format!("SELECT k FROM {nested}");
    let source = rewritten(&sql).from.source;
    assert!(matches!(source, Source::Nested { id: 47, .. }));
}

/// Each window a lift adds and each column a split adds takes a name of its own, past eight.
#[test]
fn lifts_and_splits_name_as_many_columns_as_they_add() {
    let list = |item: &dyn Fn(usize) -> String| (0..10).map(item).collect::<Vec<_>>().join(", ");
    let lifted = format!(
        "SELECT {} FROM x",
        list(&|i| format!("a - RANK() OVER (ORDER BY b{i}) AS d{i}"))
    );
    let nested = format!(
        "SELECT {} FROM (SELECT a AS a, {} FROM x)",
        list(&|i| format!("a - \"#w{i}\" AS d{i}")),
        list(&|i| format!("RANK() OVER (ORDER BY b{i}) AS \"#w{i}\""))
    );
    assert_eq!(rewritten(&lifted), parse_query(&nested).unwrap());
    let split = format!(
        "SELECT k, RANK() OVER (ORDER BY {}) AS r FROM t GROUP BY k",
        list(&|i| format!("SUM(b{i})"))
    );
    let nested = format!(
        "SELECT k, RANK() OVER (ORDER BY {}) AS r FROM (SELECT k, {} FROM t GROUP BY k)",
        list(&|i| format!("\"#g{i}\"")),
        list(&|i| format!("SUM(b{i}) AS \"#g{i}\""))
    );
    assert_eq!(rewritten(&split), parse_query(&nested).unwrap());
}

/// A JOIN's sides keep their aliases; the words that go on with
/// a join alias nothing; other joins are refused by name.
#[test]
fn parse_joins() {
    let joined = |sql| match parse_query(sql).unwrap().from.source {
        Source::Join(join) => *join,
        other => panic!("{sql}: not a join: {other:?}"),
    };
    let join = joined("SELECT a.x FROM t a JOIN (SELECT k FROM u) AS b ON a.k = b.k WHERE a.x > 1");
    assert_eq!(join.kind, JoinKind::Inner);
    assert_eq!(join.left.source, Source::Named(Ident("t")));
    assert_eq!(join.left.alias, Some(Ident("a")));
    assert!(matches!(join.right.source, Source::Nested { .. }));
    assert_eq!(join.right.alias, Some(Ident("b")));
    let join = joined("SELECT x FROM t LEFT OUTER JOIN u ON t.k = u.k");
    assert_eq!((join.kind, join.left.alias), (JoinKind::Left, None));
    for (word, kind) in [("SEMI", JoinKind::Semi), ("ANTI", JoinKind::Anti)] {
        let sql = format!("SELECT x FROM t {word} JOIN u ON t.k = u.k");
        let Source::Join(join) = parse_query(&sql).unwrap().from.source else {
            panic!("{sql}: not a join");
        };
        assert_eq!((join.kind, join.left.alias), (kind, None));
    }
    // A RIGHT JOIN is a LEFT one, its sides swapped.
    let mut swapped = joined("SELECT x FROM u LEFT JOIN t a ON t.k = u.k");
    swapped.swapped = true;
    for word in ["RIGHT", "RIGHT OUTER"] {
        let sql = format!("SELECT x FROM t a {word} JOIN u ON t.k = u.k");
        let Source::Join(join) = parse_query(&sql).unwrap().from.source else {
            panic!("{sql}: not a join");
        };
        assert_eq!(*join, swapped, "{sql}");
    }
    let join = joined("SELECT x FROM t a FULL JOIN u ON t.k = u.k");
    assert_eq!(join.kind, JoinKind::Full);
    assert_eq!(join.left.alias, Some(Ident("a")));
    let join = joined("SELECT x FROM t INNER JOIN u ON t.k = u.k INNER JOIN v ON v.k = t.k");
    assert!(matches!(join.left.source, Source::Join(_)));
    let join = joined("SELECT x FROM t JOIN u USING (k, l)");
    assert_eq!((join.on, join.using), (None, vec![Ident("k"), Ident("l")]));
    let join = joined("SELECT x FROM t a CROSS JOIN u");
    assert_eq!((join.kind, join.on), (JoinKind::Inner, None));
    for (sql, refusal) in [
        ("SELECT x FROM t NATURAL JOIN u", "NATURAL JOIN"),
        ("SELECT x FROM t ASOF JOIN u ON t.k >= u.k", "ASOF JOIN"),
        ("SELECT x FROM t POSITIONAL JOIN u", "POSITIONAL JOIN"),
        ("SELECT x FROM t JOIN u", "without ON or USING"),
    ] {
        let err = parse_query(sql).unwrap_err();
        assert!(err.msg.contains(refusal), "{sql}: {}", err.msg);
    }
}

/// Each set of GROUPING SETS, ROLLUP and CUBE by its keys' places; several of them, or keys beside
/// one, make every pair of their sets. A plain list has none, and a bracket may open an expression.
#[test]
fn parse_grouping_sets() {
    let sets = |keys: &str| {
        let sql = format!("SELECT COUNT(*) FROM t GROUP BY {keys}");
        let query = parse_query(&sql).unwrap_or_else(|err| panic!("{sql}: {err:?}"));
        (query.group_by.len(), query.sets)
    };
    assert_eq!(sets("a, (b), rollup"), (3, vec![]));
    let rollup = vec![vec![0, 1], vec![0], vec![]];
    assert_eq!(sets("ROLLUP (a, b)"), (2, rollup));
    let cube = vec![vec![0, 1], vec![1], vec![0], vec![]];
    assert_eq!(sets("CUBE (a, b)"), (2, cube));
    let listed = vec![vec![0, 1], vec![2], vec![], vec![3], vec![]];
    assert_eq!(
        sets("GROUPING SETS ((a, b), c, (), ROLLUP (d))"),
        (4, listed)
    );
    assert_eq!(sets("ROLLUP ((a, b))"), (2, vec![vec![0, 1], vec![]]));
    assert_eq!(sets("ROLLUP ((a + b) * 2)"), (1, vec![vec![0], vec![]]));
    let pairs = vec![vec![0, 1, 2], vec![0, 1], vec![0, 2], vec![0]];
    assert_eq!(sets("a, ROLLUP (b), CUBE (c)"), (3, pairs));
    let past = [
        "CUBE (a, b, c, d, e, f)".to_string(),
        "CUBE (a, b, c), CUBE (d, e, f)".to_string(),
        format!("CUBE ({})", vec!["a"; 70].join(", ")),
    ];
    for keys in past {
        let sql = format!("SELECT COUNT(*) FROM t GROUP BY {keys}");
        let refused = parse_query(&sql).unwrap_err();
        assert!(refused.msg.contains("more than 32 sets"), "{sql}");
    }
}

/// A bracket tried as one thing, then read as another, counts the queries in it once.
#[test]
fn a_bracket_read_twice_counts_its_queries_once() {
    let largest = |queries: usize| {
        let union = vec!["SELECT x FROM u"; queries].join(" UNION ALL ");
        format!("(a + (SELECT MAX(x) FROM ({union})))")
    };
    let condition = |queries| format!("SELECT a FROM t WHERE {} > 1", largest(queries));
    // A ROLLUP of one key is two sets, each an operand too.
    let key = |queries| {
        let largest = largest(queries);
        format!("SELECT COUNT(*) FROM t GROUP BY ROLLUP ({largest} * 2)")
    };
    for sql in [condition(32), key(31)] {
        assert!(parse_query(&sql).is_ok(), "{sql}");
    }
    for sql in [condition(33), key(32)] {
        let refused = parse_query(&sql).map(|_| ()).map_err(|err| err.msg);
        assert!(
            refused.is_err_and(|msg| msg.contains("more than 32")),
            "{sql}"
        );
    }
}

/// INTERSECT binds tighter than UNION and EXCEPT, which group from the left; ORDER BY and LIMIT
/// after the last operand are the whole operation's, and a WITH before the first is too.
/// INTERSECT ALL and EXCEPT ALL are refused by name.
#[test]
fn parse_set_operations() {
    let q = parse_query(
        "WITH w AS (SELECT k FROM t) SELECT k FROM w EXCEPT SELECT k FROM u \
         INTERSECT DISTINCT SELECT k FROM v EXCEPT SELECT k FROM x ORDER BY k LIMIT 3",
    )
    .unwrap();
    assert_eq!(q.select[0].expr, Expr::Star);
    assert_eq!(
        (q.from.with.len(), q.order_by.len(), q.limit),
        (1, 1, Some(3))
    );
    assert_eq!(set_operation(&q), "((w EXCEPT (u INTERSECT v)) EXCEPT x)");
    for (sql, refusal) in [
        ("SELECT k FROM t EXCEPT ALL SELECT k FROM u", "EXCEPT ALL"),
        (
            "SELECT k FROM t INTERSECT ALL SELECT k FROM u",
            "INTERSECT ALL",
        ),
    ] {
        let err = parse_query(sql).unwrap_err();
        assert!(err.msg.contains(refusal), "{sql}: {}", err.msg);
    }
    // An operand's own ORDER BY or LIMIT is in parentheses.
    assert!(parse_query("SELECT k FROM t LIMIT 1 EXCEPT SELECT k FROM u").is_err());
}

/// The tables `query` reads, with its set operations between them.
fn set_operation(query: &Written<'_>) -> String {
    match &query.from.source {
        Source::SetOp(set_op) => {
            let op = match set_op.op {
                SetOpKind::UnionAll => " UNION ALL ",
                SetOpKind::Union => " UNION ",
                SetOpKind::Intersect => " INTERSECT ",
                SetOpKind::Except => " EXCEPT ",
            };
            let operands = set_op.operands.iter();
            let operands: Vec<_> = operands.map(|o| set_operation(&o.query)).collect();
            format!("({})", operands.join(op))
        }
        Source::Nested { query, .. } => format!("[{}]", set_operation(query)),
        _ => table(query).to_string(),
    }
}

/// Brackets around a query, or around the first of a set operation, leave it a query, which IN
/// takes as a set; around a value in an expression or a list they do not.
#[test]
fn a_query_in_brackets_is_still_a_query() {
    let of = |set: &str| format!("SELECT k FROM t WHERE k IN ({set})");
    for (query, expected) in [
        ("(SELECT k FROM a)", "a"),
        ("((SELECT k FROM a))", "a"),
        ("(SELECT k FROM a) EXCEPT SELECT k FROM b", "(a EXCEPT b)"),
        (
            "((SELECT k FROM a LIMIT 1) UNION SELECT f(k) FROM b) INTERSECT (SELECT k FROM c)",
            "(([a] UNION b) INTERSECT c)",
        ),
        ("(SELECT k FROM a) ORDER BY k LIMIT 1", "a"),
    ] {
        let sql = of(query);
        let Ok(Some(Expr::InQuery { query: set, .. })) = parse_query(&sql).map(|q| q.where_) else {
            panic!("{query} is not read as a query");
        };
        assert_eq!(set_operation(&set.query), expected, "{query}");
    }
    for list in [
        "(SELECT MIN(k) FROM a), 5",
        "((SELECT MIN(k) FROM a) + 1)",
        "(1 + 1)",
    ] {
        let sql = of(list);
        let filter = parse_query(&sql).map(|query| query.where_);
        assert!(matches!(filter, Ok(Some(Expr::In { .. }))), "{list}");
    }
}

/// A chain of one UNION is one operation: of UNION ALLs, and of what a UNION drops the
/// duplicates of anyway. An operand in parentheses is a nested query where it orders or cuts its
/// rows, or has a WITH.
#[test]
fn a_chain_of_unions_is_one_operation() {
    let select = |table: &str| format!("SELECT k FROM {table}");
    let [a, b, c] = ["a", "b", "c"].map(select);
    for (sql, expected) in [
        (
            format!("{a} UNION ALL {b} UNION ALL {c}"),
            "(a UNION ALL b UNION ALL c)",
        ),
        (
            format!("{a} UNION ALL {b} UNION {c}"),
            "(a UNION b UNION c)",
        ),
        (
            format!("{a} UNION {b} UNION ALL {c}"),
            "((a UNION b) UNION ALL c)",
        ),
        (
            format!("{a} UNION ALL ({b} UNION ALL {c})"),
            "(a UNION ALL b UNION ALL c)",
        ),
        (
            format!("{a} UNION ALL {b} INTERSECT {c}"),
            "(a UNION ALL (b INTERSECT c))",
        ),
        (
            format!("({a} LIMIT 1) UNION ALL ({b}) UNION ALL (WITH c AS ({b}) {c})"),
            "([a] UNION ALL b UNION ALL [c])",
        ),
    ] {
        let query = parse_query(&sql).unwrap_or_else(|e| panic!("{sql}: {}", e.msg));
        assert_eq!(set_operation(&query), expected, "{sql}");
    }
    let chain = |operands: usize| vec![a.as_str(); operands].join(" UNION ALL ");
    assert!(parse_query(&chain(32)).is_ok());
    let err = parse_query(&chain(33)).unwrap_err();
    assert!(err.msg.contains("32"), "{}", err.msg);
}

/// `[NOT] EXISTS (query)` is a predicate, NOT folded into it; a SELECT without FROM reads one row.
#[test]
fn parse_exists_and_one_row() {
    let q = parse_query(
        "SELECT k FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.k = t.k) \
         AND EXISTS (SELECT 1 FROM v)",
    )
    .unwrap();
    let Some(Expr::And(left, right)) = &q.where_ else {
        panic!("{:?}", q.where_);
    };
    assert!(matches!(**left, Expr::Exists { negated: true, .. }));
    assert!(matches!(**right, Expr::Exists { negated: false, .. }));
    assert!(parse_query("SELECT k FROM t WHERE EXISTS (1)").is_err());
    let q = parse_query("SELECT (SELECT COUNT(*) FROM t) AS n ORDER BY n").unwrap();
    assert_eq!(q.from.source, Source::OneRow);
    assert_eq!(q.select[0].alias, Some(Ident("n")));
}

/// After an expression, NOT takes only what is spelt in words: `~` and `=` have negations of their
/// own.
#[test]
fn a_not_before_an_operator_is_refused() {
    for operator in ["=", "<", "~", "!~", "IS NULL"] {
        let error = parse_query(&format!("SELECT a FROM t WHERE a NOT {operator} b")).unwrap_err();
        let msg = "expected LIKE, ILIKE, GLOB, SIMILAR TO, IN or BETWEEN after NOT";
        assert_eq!((error.msg, error.at), (msg, 28), "{operator}");
    }
}

/// `CASE x WHEN v` and `FILTER (WHERE p)` are other spellings of `CASE WHEN`.
#[test]
fn simple_case_and_filter_read_as_case_when() {
    for (written, same) in [
        (
            "CASE a + 1 WHEN 2 THEN b WHEN c THEN d ELSE e END",
            "CASE WHEN a + 1 = 2 THEN b WHEN a + 1 = c THEN d ELSE e END",
        ),
        (
            "COUNT(*) FILTER (WHERE a = 1 OR b = 2)",
            "COUNT(CASE WHEN a = 1 OR b = 2 THEN 1 END)",
        ),
        (
            "COUNT(DISTINCT c) FILTER (WHERE a = 1)",
            "COUNT(DISTINCT CASE WHEN a = 1 THEN c END)",
        ),
        (
            "SUM(c) FILTER (WHERE a = 1) OVER (ORDER BY b)",
            "SUM(CASE WHEN a = 1 THEN c END) OVER (ORDER BY b)",
        ),
    ] {
        let select = |expr: &str| {
            let sql = format!("SELECT {expr} FROM t");
            format!("{:?}", parse_query(&sql).unwrap().select)
        };
        assert_eq!(select(written), select(same), "{written}");
    }
}

/// Each `WHEN` holds a copy of the value its `CASE` tests, so the copies count toward the most
/// nodes an expression has: nested in one another, they would double at each level.
#[test]
fn a_simple_case_is_bounded_with_its_copies() {
    let mut nested = "a".to_string();
    for _ in 0..30 {
        nested = format!("CASE {nested} WHEN 1 THEN 1 WHEN 2 THEN 2 END");
    }
    let wide = format!(
        "CASE coalesce({}) {} END",
        vec!["a"; 500].join(", "),
        "WHEN 1 THEN 1 ".repeat(500)
    );
    for expr in [
        nested.as_str(),
        &wide,
        "CASE (SELECT 1) WHEN 1 THEN 1 END",
        "CASE a THEN 1 END",
    ] {
        assert!(parse_query(&format!("SELECT {expr} FROM t")).is_err());
    }
}

/// Any word names a SELECT item after AS, and an aggregate's name is a column's unless called.
#[test]
fn keywords_name_columns() {
    let q =
        parse_query("SELECT COUNT(*) AS count, a AS end, b sum, max FROM t ORDER BY min").unwrap();
    let aliases: Vec<_> = q.select.iter().map(|item| item.alias).collect();
    let named = |name| Some(Ident(name));
    assert_eq!(aliases, [named("count"), named("end"), named("sum"), None]);
    assert_eq!(q.select[3].expr, Expr::Name(Name::Bare(Ident("max"))));
    assert_eq!(q.order_by[0].expr, Expr::Name(Name::Bare(Ident("min"))));
    assert!(parse_query("SELECT a end FROM t").is_err());
    assert!(parse_query("SELECT a AS 1 FROM t").is_err());
}

#[test]
fn nulls_sort_last_unless_said() {
    let sql = "SELECT a FROM t ORDER BY a, b DESC, c NULLS FIRST, d DESC NULLS FIRST, e NULLS LAST";
    let q = parse_query(sql).unwrap();
    let order: Vec<_> = q
        .order_by
        .iter()
        .map(|item| (item.order.descending, item.order.nulls_first))
        .collect();
    let [last, first] = [false, true];
    assert_eq!(
        order,
        [
            (false, last),
            (true, last),
            (false, first),
            (true, first),
            (false, last)
        ]
    );
    assert!(parse_query("SELECT a FROM t ORDER BY a NULLS").is_err());
}

#[test]
#[cfg(feature = "iceberg")]
fn names_every_table_a_query_reads() {
    let named = |sql| {
        let mut names = super::names_read(sql, &[]).unwrap();
        names.sort_unstable();
        names.dedup();
        names.join(" ")
    };
    assert_eq!(named("SELECT a FROM t WHERE b = 'u'"), "t");
    assert_eq!(named("SELECT 1"), "");
    // `b` is read below the inner of two joins.
    let sql = "SELECT * FROM a JOIN (SELECT k FROM b) AS n ON a.k = n.k JOIN c ON c.k = a.k
               WHERE a.v > (SELECT AVG(v) FROM d) AND a.k IN (SELECT k FROM e)";
    assert_eq!(named(sql), "a b c d e");
    let sql = "WITH w AS (SELECT k FROM a) SELECT k FROM w UNION ALL SELECT k FROM b";
    assert_eq!(named(sql), "a b w");
}

/// Each once, however it is written, and one quoted name with a point in it apart from both.
#[test]
#[cfg(feature = "iceberg")]
fn names_every_table_with_its_schema() {
    let read = |sql| {
        let read = super::tables_read(sql).unwrap().into_iter();
        let mut read: Vec<_> = read
            .map(|parts| parts.join("|").to_ascii_lowercase())
            .collect();
        read.sort_unstable();
        read
    };
    let sql = r#"WITH orders AS (SELECT staging.orders.a FROM staging.orders)
                 SELECT * FROM orders JOIN "Staging"."Orders" AS s ON s.a = orders.a
                 JOIN cat . marts . b ON b.a > (SELECT MIN(a) FROM "staging.orders")"#;
    assert_eq!(
        read(sql),
        ["cat|marts|b", "staging.orders", "staging|orders"]
    );
    // A WITH query is seen by those after it and by what it is the WITH of, and by no other.
    let sql = "WITH a AS (SELECT k FROM a), b AS (SELECT k FROM a JOIN c ON true)
               SELECT k FROM b WHERE k IN (WITH d AS (SELECT 1 AS k) SELECT k FROM d JOIN a ON true)
               UNION ALL SELECT k FROM d";
    assert_eq!(read(sql), ["a", "c", "d"]);
    assert_eq!(
        read("WITH a AS (SELECT 1 AS k), b AS (SELECT k FROM a) SELECT k FROM b"),
        [""; 0]
    );
    assert_eq!(read("SELECT 'a.b', c.d FROM c"), ["c"]);
    assert!(super::tables_read("SELECT a FROM b.").is_err());
}

/// Each is called by its whole name, however much of it is said, and a WITH query by its own.
#[test]
fn a_table_may_be_named_with_as_much_of_its_home_as_a_query_likes() {
    let home = ["cat", "sales"].map(String::from);
    let parsed = |sql: &str| {
        let names = Names::default();
        let mut query = parse_at(sql, &home, Bound::default(), &names)?;
        let mut read = Vec::new();
        unnest::names_read(&mut query, &mut read);
        let mut read: Vec<_> = read.iter().map(|name| name.0.to_owned()).collect();
        read.sort_unstable();
        Ok::<_, ParseError>(read.join(" "))
    };
    let orders = r#""cat"."sales"."orders""#;
    for from in ["orders", "sales.orders", r#"CAT . "Sales"."orders" AS o"#] {
        assert_eq!(parsed(&format!("SELECT a FROM {from}")).unwrap(), orders);
    }
    let sql =
        "WITH orders AS (SELECT a FROM orders) SELECT a FROM orders JOIN sales.orders ON true";
    assert_eq!(parsed(sql).unwrap(), format!("{orders} {orders} orders"));
    for (sql, at) in [
        ("SELECT a FROM hr.orders", 14),
        ("SELECT a FROM other.sales.orders", 14),
        ("SELECT a FROM x.cat.sales.orders", 14),
        ("SELECT a FROM cat.orders", 14),
        ("SELECT hr.orders.a FROM orders", 7),
        (
            "SELECT a FROM orders JOIN hr.orders AS o ON orders.a = o.a",
            26,
        ),
    ] {
        let why = parsed(sql).unwrap_err();
        assert_eq!(
            (why.msg, why.at),
            ("a table of another database is not supported", at),
            "{sql}"
        );
    }
    // Without a home that is known, none is taken for another.
    let why = parse_query("SELECT a FROM sales.orders").unwrap_err();
    assert_eq!(why.at, 14);
}

/// The lexer gives the parser a number's digits alone, so an integer that does not parse is
/// past its 64 bits, and the refusal says so. A number with a point or an exponent is any
/// digits: none is refused here.
#[test]
fn an_integer_past_64_bits_is_said_to_be() {
    let said = |sql: &str| parse_query(sql).map(drop).map_err(|e| (e.msg, e.at));
    assert_eq!(
        said("SELECT 9223372036854775808 FROM t"),
        Err(("an integer above 9223372036854775807", 7))
    );
    assert_eq!(
        said("SELECT x FROM t LIMIT 18446744073709551616"),
        Err(("an integer past 64 bits", 22))
    );
    let widest = "SELECT 9223372036854775807, 1e999, 0.5e-999 FROM t LIMIT 18446744073709551615";
    assert_eq!(said(widest), Ok(()));
}

/// The lowest integer's digits are one past the highest's, so they parse only with their sign,
/// set apart or not. In brackets they are a number of their own, past 64 bits, as are any
/// lower digits under a sign.
#[test]
fn the_lowest_integer_is_read_with_its_sign() {
    fn first(sql: &str) -> Result<Expr<'_>, (&'static str, usize)> {
        let parsed = parse_query(sql).map_err(|e| (e.msg, e.at));
        parsed.map(|query| query.select[0].expr.clone())
    }
    let lowest = Ok(Expr::Int(i64::MIN));
    assert_eq!(first("SELECT -9223372036854775808 FROM t"), lowest);
    assert_eq!(first("SELECT - 9223372036854775808 FROM t"), lowest);
    assert_eq!(first("SELECT -09223372036854775808 FROM t"), lowest);
    let above = "an integer above 9223372036854775807";
    assert_eq!(
        first("SELECT -(9223372036854775808) FROM t"),
        Err((above, 9))
    );
    let below = "an integer below -9223372036854775808";
    assert_eq!(first("SELECT -9223372036854775809 FROM t"), Err((below, 7)));
    assert_eq!(
        first("SELECT -99999999999999999999 FROM t"),
        Err((below, 7))
    );
    // Its sign binds as any other's: tighter than a product, looser than a cast.
    let product = first("SELECT -9223372036854775808 * 1 FROM t").unwrap();
    assert!(
        matches!(product, Expr::Binary { op: BinOp::Mul, left, .. } if *left == Expr::Int(i64::MIN))
    );
}

/// A quoted name after `INTERVAL '1'` is the column's, as in DuckDB, and not a unit.
#[test]
fn a_quoted_alias_is_no_unit_of_an_interval() {
    let interval = |sql| {
        let query = parse_query(sql).unwrap();
        let item = query.select[0].clone();
        let Expr::Cast { expr, .. } = item.expr else {
            panic!("{sql}: {:?}", item.expr)
        };
        (*expr, item.alias.map(|Ident(name)| name.to_string()))
    };
    let text = |text: &str| Expr::Str(text.to_string().into());
    assert_eq!(
        interval(r#"SELECT INTERVAL '1' "day" FROM t"#),
        (text("1"), Some("day".into()))
    );
    assert_eq!(
        interval("SELECT INTERVAL '1' day FROM t"),
        (text("1 day"), None)
    );
}

#[test]
fn group_by_all_is_the_items_that_read_a_column_and_hold_no_aggregate() {
    let by_all = |select: &str| {
        let sql = format!("SELECT {select} FROM t GROUP BY ALL").leak();
        parse_query(sql)
            .map(|query| (query.group_by.clone(), query.distinct))
            .map_err(|err| err.msg)
    };
    let listed = |select: &str, keys: &str| {
        let sql = format!("SELECT {select} FROM t GROUP BY {keys}").leak();
        parse_query(sql).unwrap().group_by
    };
    let items = "a, b + 1, 'x', COUNT(*), SUM(c) / 2, row_number() OVER () + 1";
    assert_eq!(by_all(items).unwrap().0, listed(items, "a, b + 1"));
    // A window of an aggregate is no key, and reads the groups.
    let ranked = "a, RANK() OVER (ORDER BY SUM(b))";
    assert_eq!(by_all(ranked).unwrap().0, listed(ranked, "a"));
    // A nested query is named by its item's place, not copied.
    assert_eq!(by_all("a + (SELECT 1 FROM u)").unwrap().0, [Expr::Int(1)]);
    for select in ["COUNT(*)", "1, COUNT(*)", "'k', 2"] {
        assert_eq!(by_all(select).unwrap().0, [], "{select}");
    }
    // DISTINCT of groups adds nothing, and of every row it still does.
    assert!(!by_all("DISTINCT a").unwrap().1);
    assert!(by_all("DISTINCT 1").unwrap().1);
    for select in [
        "*",
        "t.*, COUNT(*)",
        "a + COUNT(*)",
        "a, RANK() OVER (PARTITION BY a ORDER BY SUM(b))",
        "RANK() OVER (ORDER BY a)",
        "(SELECT b FROM u)",
    ] {
        assert!(by_all(select).is_err(), "{select}");
    }
    // Quoted, `all` is a column.
    let quoted = parse_query(r#"SELECT COUNT(*) FROM t GROUP BY "all""#).unwrap();
    assert_eq!(quoted.group_by, [Expr::Name(Name::Bare(Ident("all")))]);
    assert!(parse_query("SELECT a FROM t GROUP BY ALL, a").is_err());
}

/// ORDER BY ALL is each SELECT item by its place, all in its one direction.
#[test]
fn order_by_all_is_every_item_by_its_place() {
    let ordered = |sql: &str| {
        let query = parse_query(sql.to_string().leak()).map_err(|err| err.msg)?;
        Ok::<_, &str>(query.order_by.clone())
    };
    for direction in ["", "DESC", "ASC NULLS FIRST", "DESC NULLS LAST"] {
        for query in [
            "SELECT a, b + 1 AS all FROM t",
            "SELECT DISTINCT 'x', a FROM t",
            "SELECT a, b FROM t UNION ALL SELECT c, d FROM u",
            "SELECT a, b FROM t INTERSECT SELECT c, d FROM u EXCEPT SELECT e, f FROM v",
        ] {
            assert_eq!(
                ordered(&format!("{query} ORDER BY ALL {direction}")),
                ordered(&format!("{query} ORDER BY 1 {direction}, 2 {direction}")),
                "{query} {direction}"
            );
        }
    }
    for star in ["*", "a, t.*"] {
        let refused = ordered(&format!("SELECT {star} FROM t ORDER BY ALL"));
        assert_eq!(refused, Err("ORDER BY ALL of a *: name its columns"));
    }
    let quoted = ordered(r#"SELECT a FROM t ORDER BY "all""#).unwrap();
    assert_eq!(quoted[0].expr, Expr::Name(Name::Bare(Ident("all"))));
}

/// A bare `ALL` names no column, as in DuckDB, whose parser refuses each of these; in quotes, of
/// a table, or as an alias it does.
#[test]
fn all_is_a_column_only_in_quotes() {
    for sql in [
        "SELECT g FROM t GROUP BY g, ALL",
        "SELECT g FROM t GROUP BY (all)",
        "SELECT g FROM t ORDER BY g, All",
        "SELECT g FROM t WHERE all > 1",
        "SELECT row_number() OVER (PARTITION BY all) FROM t",
        "SELECT row_number() OVER (ORDER BY ALL) FROM t",
        "SELECT all FROM t",
        "SELECT all, id FROM t",
        "SELECT all AS a FROM t",
        "SELECT COUNT(all) FROM t",
        "SELECT median(all) FROM t",
    ] {
        let refused = parse_query(sql).map(|_| ()).map_err(|err| err.msg);
        let why = "ALL is a keyword here: a column of that name is written \"all\"";
        assert_eq!(refused, Err(why), "{sql}");
    }
    for sql in [
        "SELECT g FROM t WHERE id > ALL (SELECT id FROM t)",
        "SELECT g FROM t WHERE id = all(SELECT id FROM t)",
        "SELECT g FROM t WHERE id <> ALL (1, 2)",
    ] {
        let refused = parse_query(sql).map(|_| ()).map_err(|err| err.msg);
        assert_eq!(refused, Err("a comparison with ALL (...)"), "{sql}");
    }
    for sql in [
        "SELECT g FROM t GROUP BY ALL, g",
        "SELECT g FROM t ORDER BY ALL, g",
        "SELECT g FROM t ORDER BY all + 1",
    ] {
        assert!(parse_query(sql).is_err(), "{sql}");
    }
    for sql in [
        r#"SELECT "all" FROM t GROUP BY "all", g ORDER BY t.all"#,
        "SELECT g AS all FROM t",
    ] {
        assert!(parse_query(sql).is_ok(), "{sql}");
    }
    for (all, plain) in [
        ("SELECT ALL g FROM t", "SELECT g FROM t"),
        ("SELECT ALL (g) FROM t", "SELECT g FROM t"),
        ("SELECT COUNT(ALL g) FROM t", "SELECT COUNT(g) FROM t"),
        ("SELECT COUNT(ALL *) FROM t", "SELECT COUNT(*) FROM t"),
        ("SELECT SUM(ALL g + 1) FROM t", "SELECT SUM(g + 1) FROM t"),
        ("SELECT median(ALL g) FROM t", "SELECT median(g) FROM t"),
    ] {
        let select = |sql| {
            parse_query(sql)
                .unwrap_or_else(|err| panic!("{sql}: {err:?}"))
                .select
        };
        assert_eq!(select(all), select(plain), "{all}");
    }
}
