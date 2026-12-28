//! WCOL's answers as DataFusion's tables, and the other way round.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::types::Int64Type;
use arrow_array::{
    cast::AsArray, ArrayRef, Date32Array, Float64Array, Int32Array, Int64Array, RecordBatch,
    StringArray, StringViewArray, TimestampMicrosecondArray,
};
use datafusion::datasource::MemTable;
use datafusion::prelude::SessionContext;
use datafusion_catalog::TableProvider;
use datafusion_common::DataFusionError;
use datafusion_expr::{col, lit};
use futures::StreamExt;
use wcol::query::{Limits, Table, Tables};
use wcol::Threads;
use wcol_data::error::{ErrorClass, WcolError};
use wcol_datafusion::{arrow_table, WcolTable};

const LIMITS: Limits = Limits {
    scans: 2,
    memory: 1 << 30,
};

fn wcol_table(tables: &Arc<Tables>, sql: &str) -> datafusion_common::Result<WcolTable> {
    WcolTable::new(Arc::clone(tables), sql, LIMITS, Threads::new(2))
}

fn hits() -> Arc<Tables> {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let hits = Table {
        name: "hits".into(),
        files: vec![root.join("data/hits_subset_500k.parquet")],
        types: Vec::new(),
        uncut: false,
    };
    Arc::new(Tables::open(vec![hits]).unwrap())
}

/// 1,000 rows of each type, every seventh value of a column NULL.
fn rows() -> RecordBatch {
    let every = |step: i64| (0..1_000).map(move |row| (row % 7 != step).then_some(row));
    let texts = ["it's", "a%b", "", "né", "A", "a", "\"q\""];
    let text = every(1).map(|row| row.map(|row| texts[row as usize % texts.len()]));
    let int: Int32Array = every(2)
        .map(|row| row.map(|row| row as i32 % 50 - 25))
        .collect();
    let wide: Int32Array = every(4)
        .map(|row| row.map(|row| [i32::MIN, i32::MAX, 0][row as usize % 3]))
        .collect();
    let long: Int64Array = every(3).map(|row| row.map(|row| row << 40)).collect();
    let day: Date32Array = every(4)
        .map(|row| row.map(|row| row as i32 * 40 - 9_000))
        .collect();
    let real: Float64Array = every(5)
        .map(|row| row.map(|row| row as f64 / 8.0))
        .collect();
    // Some 40 hours apart, from 1836.
    let at: TimestampMicrosecondArray = every(6)
        .map(|row| row.map(|row| (row - 500) * 144_123_456_789 * 59))
        .collect();
    RecordBatch::try_from_iter_with_nullable([
        ("n", Arc::new(int) as ArrayRef, true),
        ("wide", Arc::new(wide), true),
        ("Long", Arc::new(long), true),
        ("s", Arc::new(text.collect::<StringArray>()), true),
        ("day", Arc::new(day), true),
        ("x", Arc::new(real), true),
        ("at", Arc::new(at), true),
    ])
    .unwrap()
}

/// `sql`'s rows as text, sorted.
async fn answer(context: &SessionContext, sql: &str) -> Vec<String> {
    let batches = context.sql(sql).await.unwrap().collect().await.unwrap();
    let mut rows = Vec::new();
    for batch in &batches {
        for row in 0..batch.num_rows() {
            let row = batch.columns().iter().map(|column| {
                let one = column.slice(row, 1);
                datafusion_common::ScalarValue::try_from_array(&one, 0)
                    .unwrap()
                    .to_string()
            });
            rows.push(row.collect::<Vec<_>>().join("|"));
        }
    }
    rows.sort();
    rows
}

/// [`rows`] as the table `t` of DataFusion's own, and of WCOL's.
async fn both() -> [SessionContext; 2] {
    let rows = rows();
    let alone = SessionContext::new();
    let itself = MemTable::try_new(rows.schema(), vec![vec![rows]]).unwrap();
    alone.register_table("t", Arc::new(itself)).unwrap();

    let given = alone.table("t").await.unwrap().execute_stream();
    let given = arrow_table(given.await.unwrap()).await.unwrap();
    let tables = Tables::open(Vec::new()).unwrap();
    let tables = tables.with_arrow("mine", given).unwrap();
    let beside = SessionContext::new();
    let table = wcol_table(&Arc::new(tables), "SELECT * FROM mine").unwrap();
    beside.register_table("t", Arc::new(table)).unwrap();
    [alone, beside]
}

/// What DataFusion asks of WCOL gives the rows it would find itself.
#[tokio::test(flavor = "multi_thread")]
async fn a_query_answers_as_over_the_rows_themselves() {
    let [alone, beside] = both().await;

    let filters = [
        "n > 3",
        "3 >= n",
        "n <> -25 AND s = 'it''s'",
        "s <> 'a'",
        "s > 'A' OR n IS NULL",
        "s = ''",
        "s LIKE 'a%'",
        r"s LIKE 'a\%b'",
        "s NOT LIKE '%''%'",
        "s ILIKE 'a'",
        "s IN ('né', '\"q\"') AND NOT n BETWEEN -5 AND 5",
        "s NOT IN ('a', NULL)",
        "\"Long\" >= 10995116277760",
        "day < DATE '1970-01-01'",
        "day BETWEEN DATE '1960-01-01' AND DATE '2000-02-29' AND x > 20",
        "x IS NOT NULL AND NOT (n < 0 OR s IS NULL)",
        "n + 1 = 5",
        "n > 1000",
    ];
    let mut found = 0;
    for filter in filters {
        for sql in [
            format!("SELECT * FROM t WHERE {filter}"),
            format!("SELECT COUNT(*) FROM t WHERE {filter}"),
            format!("SELECT s, SUM(x), MAX(\"Long\") FROM t WHERE {filter} GROUP BY s"),
        ] {
            let expected = answer(&alone, &sql).await;
            found += expected.len();
            assert_eq!(answer(&beside, &sql).await, expected, "{sql}");
        }
    }
    assert!(found > 1_000, "{found}");
    for sql in [
        "SELECT COUNT(*) FROM t",
        "SELECT x, n FROM t",
        "SELECT a.n, b.s FROM t a JOIN t b ON a.\"Long\" = b.\"Long\" WHERE a.n = 7",
        "SELECT COUNT(*) FROM (SELECT * FROM t LIMIT 13)",
        "SELECT * FROM t ORDER BY \"Long\" DESC LIMIT 5",
    ] {
        assert_eq!(
            answer(&beside, sql).await,
            answer(&alone, sql).await,
            "{sql}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_scan_asks_wcol_for_no_more_than_it_needs() {
    let table = wcol_table(
        &hits(),
        "SELECT RegionID, COUNT(*) AS c FROM hits GROUP BY RegionID",
    );
    let table = table.unwrap();
    let context = SessionContext::new();
    let state = context.state();
    let filter = [col("c").gt(lit(9_000_i64))];
    // DataFusion filters again, so the first rows are its to choose if there is a filter.
    for (filters, rest) in [(&filter[..], " WHERE (\"c\" > 9000)"), (&[], " LIMIT 3")] {
        let plan = table.scan(&state, Some(&[1]), filters, Some(3));
        let plan = plan.await.unwrap();
        assert_eq!(
            format!("{plan:?}"),
            format!(
                "WcolExec {{ asked: WCOL(SELECT \"c\" FROM (SELECT RegionID, COUNT(*) AS c FROM hits \
                 GROUP BY RegionID\n) AS t{rest}), schema: {:?} }}",
                table.schema().project(&[1]).unwrap()
            )
        );
    }

    let plan = table.scan(&state, None, &[], None).await.unwrap();
    let asked = format!("{plan:?}");
    assert!(
        asked.starts_with("WcolExec { asked: WCOL(SELECT RegionID, COUNT(*)"),
        "{asked}"
    );

    context.register_table("regions", Arc::new(table)).unwrap();
    let most = answer(&context, "SELECT SUM(c), COUNT(*) FROM regions").await;
    assert!(most[0].starts_with("500000|"), "{most:?}");
}

/// A part of an answer has the columns that the whole of it has, of the same types.
#[tokio::test(flavor = "multi_thread")]
async fn a_part_of_an_answer_is_as_in_the_whole() {
    let context = SessionContext::new();
    for sql in [
        "SELECT RegionID, SUM(ResolutionWidth) AS a, AVG(UserID) AS b FROM hits GROUP BY RegionID",
        "SELECT CounterID AS a, COUNT(*) AS b, MIN(URL) AS c FROM hits GROUP BY CounterID",
        "SELECT SUM(ResolutionWidth) * 2 AS a, COUNT(DISTINCT UserID) AS b FROM hits",
        "SELECT WatchID AS a, URL AS b FROM hits ORDER BY WatchID, URL LIMIT 1000",
        "SELECT a, COUNT(*) AS b FROM (SELECT SUM(Age) AS a FROM hits GROUP BY UserID) GROUP BY a",
    ] {
        let table = wcol_table(&hits(), sql).unwrap();
        context.deregister_table("t").unwrap();
        context.register_table("t", Arc::new(table)).unwrap();
        let whole = context.table("t").await.unwrap().collect().await.unwrap();
        assert!(!whole.is_empty());
        let itself = MemTable::try_new(whole[0].schema(), vec![whole]).unwrap();
        context.deregister_table("whole").unwrap();
        context.register_table("whole", Arc::new(itself)).unwrap();
        for part in ["SELECT b, a FROM", "SELECT a FROM", "SELECT COUNT(*) FROM"] {
            assert_eq!(
                answer(&context, &format!("{part} t")).await,
                answer(&context, &format!("{part} whole")).await,
                "{part} {sql}"
            );
        }
    }
}

/// Text as DataFusion likes to hold it, joined to a file by WCOL.
#[tokio::test(flavor = "multi_thread")]
async fn what_datafusion_gives_is_a_table_of_wcols() {
    let context = SessionContext::new();
    let names = StringViewArray::from(vec!["a region of some longer name", "other"]);
    let regions = RecordBatch::try_from_iter([
        ("id", Arc::new(Int32Array::from(vec![229, 2])) as ArrayRef),
        ("name", Arc::new(names)),
    ]);
    context.register_batch("regions", regions.unwrap()).unwrap();
    let given = context.sql("SELECT name, id FROM regions").await.unwrap();
    let given = arrow_table(given.execute_stream().await.unwrap())
        .await
        .unwrap();
    let tables = Arc::into_inner(hits())
        .unwrap()
        .with_arrow("regions", given)
        .unwrap();
    let sql = "SELECT name, COUNT(*) AS c FROM hits JOIN regions ON RegionID = id GROUP BY name";
    let joined = wcol_table(&Arc::new(tables), sql).unwrap();
    context.register_table("joined", Arc::new(joined)).unwrap();
    let counted = answer(&context, "SELECT * FROM joined").await;
    let alone = wcol_table(&hits(), "SELECT RegionID FROM hits").unwrap();
    context.register_table("hits", Arc::new(alone)).unwrap();
    let itself = r#"SELECT name, COUNT(*) FROM hits JOIN regions ON "RegionID" = id GROUP BY name"#;
    assert_eq!(counted, answer(&context, itself).await);
    assert_eq!(counted.len(), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_query_that_fails_says_why() {
    let class = |why: &DataFusionError| match why.find_root() {
        DataFusionError::External(why) => why.downcast_ref::<WcolError>().map(WcolError::class),
        _ => None,
    };
    let why = wcol_table(&hits(), "SELECT nothing FROM hits").unwrap_err();
    assert_eq!(class(&why), Some(ErrorClass::BadInput), "{why}");

    for twice in ["URL, Title AS \"URL\"", "URL, Title AS url"] {
        let why = wcol_table(&hits(), &format!("SELECT {twice} FROM hits")).unwrap_err();
        assert!(why.to_string().contains("two columns called"), "{why}");
    }

    let past = RecordBatch::try_from_iter([(
        "u",
        Arc::new(arrow_array::UInt64Array::from(vec![1, u64::MAX])) as ArrayRef,
    )]);
    let context = SessionContext::new();
    let given = context.read_batch(past.unwrap()).unwrap();
    let given = arrow_table(given.execute_stream().await.unwrap())
        .await
        .unwrap();
    let tables = Tables::open(Vec::new())
        .unwrap()
        .with_arrow("mine", given)
        .unwrap();
    let table = wcol_table(&Arc::new(tables), "SELECT u FROM mine").unwrap();
    let failed = context.read_table(Arc::new(table)).unwrap().collect().await;
    let why = failed.unwrap_err().to_string();
    assert!(why.contains("past 64 signed bits"), "{why}");
}

/// A stream dropped early ends its query, which would else run for long.
#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_stream_stops_its_query() {
    let tables = hits();
    let table = wcol_table(&tables, "SELECT WatchID, URL, Title FROM hits").unwrap();
    let context = SessionContext::new();
    let read = context.read_table(Arc::new(table)).unwrap();
    let mut stream = read.execute_stream().await.unwrap();
    let first = stream.next().await.unwrap().unwrap();
    assert!(first.column(0).as_primitive::<Int64Type>().len() < 500_000);
    drop(stream);
    drop(context);
    // The query holds the tables until it has ended.
    let since = Instant::now();
    while Arc::strong_count(&tables) > 1 {
        assert!(
            since.elapsed() < Duration::from_secs(20),
            "the query still runs"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// However its SQL ends, a table can be read in part.
#[tokio::test(flavor = "multi_thread")]
async fn sql_may_end_in_a_semicolon_or_a_comment() {
    let sql = "SELECT CounterID AS a, COUNT(*) AS b FROM hits GROUP BY CounterID";
    let mut answers = Vec::new();
    for end in ["", ";", " ; \n", " -- all", " -- all;", "\n-- all\n"] {
        let context = SessionContext::new();
        let table = wcol_table(&hits(), &format!("{sql}{end}")).unwrap();
        context.register_table("t", Arc::new(table)).unwrap();
        for part in [
            "SELECT b FROM t",
            "SELECT COUNT(*) FROM t",
            "SELECT * FROM t WHERE a > 9",
        ] {
            answers.push(answer(&context, part).await);
        }
    }
    assert!(!answers[0].is_empty());
    for (at, one) in answers.iter().enumerate() {
        assert_eq!(one, &answers[at % 3], "{at}");
    }
    let within = "SELECT COUNT(*) AS n FROM hits WHERE URL <> ';' -- a; b";
    let context = SessionContext::new();
    let table = wcol_table(&hits(), within).unwrap();
    context.register_table("t", Arc::new(table)).unwrap();
    assert_eq!(
        answer(&context, "SELECT n FROM t WHERE n > 5").await,
        ["500000"]
    );
    for after in ["; -- all", "; /* all */", "; SELECT 1 AS a"] {
        assert!(
            wcol_table(&hits(), &format!("{sql}{after}")).is_err(),
            "{after}"
        );
    }
}

/// Filters that WCOL's parser would refuse are DataFusion's to apply.
#[tokio::test(flavor = "multi_thread")]
async fn a_filter_of_any_size_is_answered() {
    let context = SessionContext::new();
    let table = wcol_table(&hits(), "SELECT CounterID AS a, URL AS s FROM hits").unwrap();
    context.register_table("t", Arc::new(table)).unwrap();
    let all = answer(&context, "SELECT COUNT(*) FROM t").await;
    let many: Vec<String> = (0..20_000).map(|id| format!("{}", -1 - id)).collect();
    let ends = "x".repeat(70_000);
    let any = |count: i32| {
        let one = (0..count).map(|at| format!("(a = -{at} AND s = 'x{at}') OR "));
        one.collect::<String>() + "a >= 0 OR a < 0"
    };
    for filter in [
        format!("a NOT IN ({})", many.join(", ")),
        format!("s <> '{ends}'"),
        any(12),
        any(64),
    ] {
        let sql = format!("SELECT COUNT(*) FROM t WHERE {filter}");
        assert_eq!(
            answer(&context, &sql).await,
            all,
            "{}",
            &filter[..40.min(filter.len())]
        );
    }
}

/// WCOL reads a pattern as RE2 does beside DataFusion too, whose `regex` has the Unicode tables
/// that WCOL is built without: one build has one of each crate, with the features of both.
#[tokio::test]
async fn a_pattern_means_what_it_does_without_datafusion() {
    let context = SessionContext::new();
    let texts: ArrayRef = Arc::new(StringArray::from(vec!["éab"]));
    let given = context.read_batch(RecordBatch::try_from_iter([("s", texts)]).unwrap());
    let given = arrow_table(given.unwrap().execute_stream().await.unwrap());
    let tables = Tables::open(Vec::new()).unwrap();
    let tables = Arc::new(tables.with_arrow("mine", given.await.unwrap()).unwrap());
    let replaced = |pattern: &str| {
        let sql = format!("SELECT REGEXP_REPLACE(s, '{pattern}', 'X') AS r FROM mine");
        wcol_table(&tables, &sql)
    };
    context
        .register_table("t", Arc::new(replaced(r"\bab").unwrap()))
        .unwrap();
    assert_eq!(answer(&context, "SELECT r FROM t").await, ["éX"]);
    for refused in [r"\pL", r"\Ba", r"\<ab"] {
        assert!(replaced(refused).is_err(), "{refused}");
    }
}
