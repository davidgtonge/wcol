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
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::streaming::StreamingTableExec;
use datafusion::prelude::SessionContext;
use datafusion_catalog::TableProvider;
use datafusion_common::DataFusionError;
use datafusion_expr::{col, lit};
use datafusion_optimizer::{Optimizer, OptimizerRule};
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

/// [`rows`] as the table `t` of DataFusion's own, and of WCOL's under `rules`.
async fn both(rules: Vec<Arc<dyn OptimizerRule + Send + Sync>>) -> [SessionContext; 2] {
    let rows = rows();
    let alone = SessionContext::new();
    let itself = MemTable::try_new(rows.schema(), vec![vec![rows]]).unwrap();
    alone.register_table("t", Arc::new(itself)).unwrap();

    let given = alone.table("t").await.unwrap().execute_stream();
    let given = arrow_table(given.await.unwrap()).await.unwrap();
    let tables = Tables::open(Vec::new()).unwrap();
    let tables = tables.with_arrow("mine", given).unwrap();
    let state = SessionStateBuilder::new_with_default_features().with_optimizer_rules(rules);
    let beside = SessionContext::new_with_state(state.build());
    let table = wcol_table(&Arc::new(tables), "SELECT * FROM mine").unwrap();
    beside.register_table("t", Arc::new(table)).unwrap();
    [alone, beside]
}

/// Whether the plan of `sql` has WCOL do all but its last sort, limit and projections.
async fn is_asked_whole(context: &SessionContext, sql: &str) -> bool {
    let plan = context.sql(sql).await.unwrap();
    let plan = plan
        .into_optimized_plan()
        .unwrap()
        .display_indent()
        .to_string();
    plan.contains("TableScan: wcol") && !plan.contains("Aggregate") && !plan.contains("Filter")
}

/// A grouping, or the first rows, that WCOL is asked for whole are DataFusion's own.
#[tokio::test(flavor = "multi_thread")]
async fn what_wcol_is_asked_whole_is_what_datafusion_finds() {
    let [alone, beside] = both(wcol_datafusion::optimizer_rules()).await;
    for sql in [
        "SELECT COUNT(*), COUNT(n), SUM(n), AVG(n), MIN(n), MAX(n) FROM t",
        "SELECT SUM(\"Long\"), AVG(\"Long\"), MIN(s), MAX(s), MIN(day), MAX(day) FROM t",
        "SELECT SUM(n), COUNT(*), AVG(n), MIN(s) FROM t WHERE n > 1000",
        "SELECT COUNT(DISTINCT s), COUNT(DISTINCT n), COUNT(DISTINCT day) FROM t",
        "SELECT s, COUNT(*) FROM t GROUP BY s",
        "SELECT s, COUNT(DISTINCT n) AS u, SUM(n) FROM t WHERE s <> '' GROUP BY s",
        "SELECT day, s, COUNT(*) AS c FROM t GROUP BY day, s",
        "SELECT DISTINCT s, n FROM t",
        "SELECT s, COUNT(*) AS c FROM t WHERE n > 0 GROUP BY s HAVING COUNT(*) > 40 AND s <> 'a'",
        "SELECT n AS c0, COUNT(*) AS \"C1\" FROM t GROUP BY n",
        "SELECT a.s, COUNT(*) FROM (SELECT s, n AS m FROM t WHERE n > 3) a WHERE m < 9 GROUP BY s",
        "SELECT 7, s, COUNT(*) FROM t GROUP BY 1, s",
        "SELECT s, AVG(length(s)), MAX(length(s)) FROM t GROUP BY s",
        "SELECT n + 1, 3 - n, COUNT(*) FROM t GROUP BY n + 1, 3 - n",
        "SELECT SUM(n + 2), SUM(n - 7) FROM t",
        "SELECT SUM(n), SUM(n + 1), SUM(n + 2) FROM t",
        "SELECT s, SUM(b), COUNT(b), COUNT(DISTINCT b), AVG(b), MAX(b) \
         FROM (SELECT s, CAST(n AS BIGINT) AS b FROM t) GROUP BY s",
        "SELECT n, n - 1, n - 2, COUNT(*) AS c FROM t GROUP BY n, n - 1, n - 2",
        "SELECT wide - 1, wide + 1, COUNT(*) FROM t GROUP BY wide - 1, wide + 1",
        "SELECT date_part('minute', at), date_part('HOUR', at), COUNT(*) FROM t GROUP BY 1, 2",
        "SELECT extract(year FROM at), extract(quarter FROM at), MIN(at) FROM t GROUP BY 1, 2",
        "SELECT date_trunc('month', at) AS m, MAX(at) FROM t GROUP BY m",
        "SELECT date_trunc('hour', at) AS h, COUNT(*) FROM t GROUP BY h ORDER BY h DESC LIMIT 6",
        "SELECT CASE WHEN n > 3 AND s = 'a' THEN s ELSE '' END AS k, COUNT(*) FROM t GROUP BY k",
        "SELECT CASE WHEN n > 3 THEN 'x' WHEN n < 0 THEN s END AS k, COUNT(*) FROM t GROUP BY k",
        r"SELECT regexp_replace(s, '^([^a])(.*)', '\2-\1') AS k, COUNT(*) FROM t GROUP BY k",
        // The first by an order that leaves none tied, NULLs first and last.
        "SELECT n, COUNT(*) FROM t GROUP BY n ORDER BY n DESC LIMIT 5",
        "SELECT n, COUNT(*) FROM t GROUP BY n ORDER BY n LIMIT 5 OFFSET 3",
        "SELECT s, AVG(n) AS a FROM t GROUP BY s ORDER BY a DESC NULLS LAST, s LIMIT 4",
        "SELECT s, COUNT(*) AS c FROM t GROUP BY s ORDER BY c DESC, s NULLS LAST LIMIT 3",
        "SELECT \"Long\", s, x FROM t ORDER BY \"Long\" DESC LIMIT 7",
        "SELECT s FROM t WHERE \"Long\" > 0 ORDER BY \"Long\" LIMIT 9",
        "SELECT * FROM t WHERE s LIKE '%a%' ORDER BY \"Long\" DESC NULLS LAST LIMIT 5",
        // A constant is no key, and to WCOL a whole number there is the position of a column.
        "SELECT \"Long\", n, 2 AS p FROM t WHERE n > 0 ORDER BY p, \"Long\" DESC NULLS LAST LIMIT 3",
        "SELECT 2 AS p, n, COUNT(*) AS c FROM t GROUP BY n ORDER BY p, n DESC LIMIT 3",
        "SELECT p, s, n, COUNT(*) FROM (SELECT 3 AS p, s, n FROM t) GROUP BY p, s, n",
        "SELECT p, s, COUNT(*) FROM (SELECT 'x' AS p, s FROM t) GROUP BY p, s ORDER BY p, s LIMIT 2",
        // Of some of its columns.
        "SELECT s FROM (SELECT s, SUM(n), COUNT(*) AS c FROM t GROUP BY s) ORDER BY c DESC, s LIMIT 2",
        "SELECT c, s FROM (SELECT s, COUNT(DISTINCT n), COUNT(*) AS c FROM t GROUP BY s) WHERE c > 9",
        "SELECT a FROM (SELECT SUM(n) AS a, MIN(s) AS b FROM t WHERE n > 1000)",
        "SELECT a FROM (SELECT \"Long\" AS a, s FROM t ORDER BY s, a LIMIT 9)",
    ] {
        assert!(is_asked_whole(&beside, sql).await, "{sql}");
        assert_eq!(
            answer(&beside, sql).await,
            answer(&alone, sql).await,
            "{sql}"
        );
    }
    // Any of its groups.
    let some = "SELECT s, COUNT(*) FROM t GROUP BY s LIMIT 3";
    assert!(is_asked_whole(&beside, some).await);
    let (some, all) = (
        answer(&beside, some).await,
        "SELECT s, COUNT(*) FROM t GROUP BY s",
    );
    let all = answer(&alone, all).await;
    assert!(some.len() == 3 && some.iter().all(|row| all.contains(row)));
}

/// What may not be the same is DataFusion's to do.
#[tokio::test(flavor = "multi_thread")]
async fn what_wcol_may_answer_otherwise_is_not_asked_whole() {
    let [alone, beside] = both(wcol_datafusion::optimizer_rules()).await;
    for sql in [
        "SELECT x, COUNT(*) FROM t GROUP BY x",
        "SELECT MIN(x), MAX(x), SUM(x) FROM t",
        "SELECT s, COUNT(*) FROM t WHERE x > 20 GROUP BY s",
        "SELECT s, SUM(n) FILTER (WHERE n > 3) FROM t GROUP BY s",
        "SELECT SUM(DISTINCT n) FROM t",
        "SELECT s, STDDEV(n) IS NULL FROM t GROUP BY s",
        "SELECT s, n, COUNT(*) FROM t GROUP BY ROLLUP (s, n)",
        "SELECT \"Long\" + 1, COUNT(*) FROM t GROUP BY \"Long\" + 1",
        "SELECT CASE WHEN x > 3 THEN 'x' ELSE s END AS k, COUNT(*) FROM t GROUP BY k",
        r"SELECT regexp_replace(s, '\w', 'x') AS k, COUNT(*) FROM t GROUP BY k",
        "SELECT regexp_replace(s, 'a', 'x', 'g') AS k, COUNT(*) FROM t GROUP BY k",
        "SELECT upper(s) AS k, COUNT(*) FROM t GROUP BY k",
        "SELECT SUM(CAST(n AS DOUBLE)) FROM t",
        r#"SELECT SUM(CAST("Long" AS DOUBLE)) FROM t"#,
        "SELECT MIN(CAST(n AS DOUBLE)), COUNT(DISTINCT CAST(n AS DOUBLE)) FROM t",
        "SELECT x, s FROM t ORDER BY x DESC, s, n, \"Long\" LIMIT 5",
        "SELECT s, RANK() OVER (ORDER BY s) FROM t",
    ] {
        assert!(!is_asked_whole(&beside, sql).await, "{sql}");
        assert_eq!(
            answer(&beside, sql).await,
            answer(&alone, sql).await,
            "{sql}"
        );
    }
    // Part of a plan may be, under what is not.
    for sql in [
        "SELECT COUNT(*), SUM(c) FROM (SELECT s, n, COUNT(*) AS c FROM t GROUP BY s, n)",
        "SELECT c / 2 FROM (SELECT s, COUNT(*) AS c FROM t GROUP BY s)",
        "SELECT a.s, b.c FROM t a JOIN (SELECT n, COUNT(*) AS c FROM t GROUP BY n) b ON a.n = b.n",
        "SELECT s, COUNT(*) FROM t GROUP BY s UNION ALL SELECT 'all', COUNT(*) FROM t",
        "SELECT COUNT(*) FROM (SELECT s FROM t ORDER BY s LIMIT 11)",
        "SELECT COUNT(*) FROM (SELECT s, COUNT(*) FROM t GROUP BY s LIMIT 3)",
        "SELECT COUNT(*) FROM (SELECT s, MAX(n) FROM t GROUP BY s HAVING COUNT(*) > 125)",
        "SELECT COUNT(*) FROM (SELECT DISTINCT n FROM t)",
        "SELECT COUNT(*) FROM (SELECT s, n FROM t GROUP BY s, n LIMIT 5)",
        "SELECT 7 FROM (SELECT n, SUM(wide) FROM t GROUP BY n)",
        "SELECT COUNT(*) FROM t WHERE EXISTS (SELECT n FROM t GROUP BY n)",
        // One group is a row, though none of it is read.
        "SELECT COUNT(*) FROM (SELECT MAX(n) FROM t)",
        "SELECT COUNT(*) FROM (SELECT MAX(n) FROM t HAVING COUNT(*) > 5000)",
        "SELECT 7 FROM (SELECT COUNT(*) FROM t) LIMIT 3",
        "SELECT 7 FROM (SELECT SUM(n) FROM t WHERE n > 1000) LIMIT 3",
        "SELECT 7, a.m FROM (SELECT MAX(n) AS m FROM t) a CROSS JOIN (SELECT MIN(n) FROM t) b",
        "SELECT p, COUNT(*) FROM (SELECT 2 AS p FROM t) GROUP BY p",
        "(SELECT n, \"Long\", 1 AS p FROM t ORDER BY p, \"Long\" DESC NULLS LAST LIMIT 2) UNION ALL \
         (SELECT n, \"Long\", 2 AS p FROM t WHERE n > 0 ORDER BY p, \"Long\" LIMIT 2)",
        "SELECT s FROM (SELECT s, COUNT(*) AS c, SUM(n) AS a FROM t GROUP BY s ORDER BY s LIMIT 4) \
         WHERE c > 1 AND a <> 3",
    ] {
        assert_eq!(
            answer(&beside, sql).await,
            answer(&alone, sql).await,
            "{sql}"
        );
    }
}

/// What DataFusion asks of WCOL gives the rows it would find itself.
#[tokio::test(flavor = "multi_thread")]
async fn a_query_answers_as_over_the_rows_themselves() {
    let [alone, beside] = both(Optimizer::new().rules).await;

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

/// What WCOL was asked for each scan of `sql`'s plan.
async fn asked(context: &SessionContext, sql: &str) -> String {
    let read = context.sql(sql).await.unwrap();
    let mut plans = vec![read.create_physical_plan().await.unwrap()];
    let mut asked = String::new();
    while let Some(plan) = plans.pop() {
        plans.extend(plan.children().into_iter().cloned());
        if let Some(scan) = plan.downcast_ref::<StreamingTableExec>() {
            asked += &format!("{:?}", scan.partitions());
        }
    }
    asked
}

/// A column of a grouping that nothing reads is not worked out, so cannot fail either.
#[tokio::test(flavor = "multi_thread")]
async fn wcol_is_asked_for_the_columns_that_are_read() {
    let [_, beside] = both(wcol_datafusion::optimizer_rules()).await;
    let of = "(SELECT s, COUNT(DISTINCT n) AS u, COUNT(*) AS c, MAX(day) AS d FROM t GROUP BY s)";
    for sql in [
        format!("SELECT s, c FROM {of}"),
        format!("SELECT c FROM {of} ORDER BY c LIMIT 2"),
        format!("SELECT COUNT(*) FROM {of}"),
    ] {
        let asked = asked(&beside, &sql).await;
        assert!(asked.contains("GROUP BY \"s\""), "{asked}");
        assert!(!asked.contains("DISTINCT"), "{asked}");
        assert!(!asked.contains("MAX"), "{asked}");
    }
    let one = asked(&beside, "SELECT COUNT(*) FROM (SELECT MAX(n) FROM t)").await;
    assert!(one.contains("WCOL(SELECT COUNT(*) FROM ("), "{one}");
}

/// DataFusion makes `SUM(n + 1)` of the sum of `n` and its count, both of `n` as 64 bits.
#[tokio::test(flavor = "multi_thread")]
async fn wcol_is_asked_to_add_up_a_column_as_it_is() {
    let [_, beside] = both(wcol_datafusion::optimizer_rules()).await;
    let asked = asked(&beside, "SELECT SUM(n), SUM(n + 1), SUM(n + 2) FROM t").await;
    assert!(asked.contains("SUM(\"n\")"), "{asked}");
    assert!(!asked.contains("CAST"), "{asked}");
}

/// To plan a query runs none of it, so one that WCOL has to run in parts is not asked whole.
#[tokio::test(flavor = "multi_thread")]
async fn a_table_that_is_a_grouping_is_grouped_by_datafusion() {
    let state = SessionStateBuilder::new_with_default_features()
        .with_optimizer_rules(wcol_datafusion::optimizer_rules());
    let context = SessionContext::new_with_state(state.build());
    for (table, sql) in [
        (
            "SELECT RegionID AS r, COUNT(*) AS c FROM hits GROUP BY RegionID",
            "SELECT c, COUNT(*) FROM t GROUP BY c",
        ),
        (
            "SELECT RegionID AS r FROM hits WHERE UserID = (SELECT MAX(UserID) FROM hits WHERE Age > 9)",
            "SELECT r, COUNT(*) FROM t GROUP BY r",
        ),
    ] {
        let table = wcol_table(&hits(), table).unwrap();
        context.deregister_table("t").unwrap();
        context.register_table("t", Arc::new(table)).unwrap();
        assert!(!is_asked_whole(&context, sql).await, "{sql}");
        assert!(!answer(&context, sql).await.is_empty());
    }
}

/// A `CASE` over another has the SQL of that in it once for each time it names it.
#[tokio::test(flavor = "multi_thread")]
async fn a_case_that_grows_too_large_is_left_to_datafusion() {
    let [alone, beside] = both(wcol_datafusion::optimizer_rules()).await;
    let mut from = String::from("t");
    for _ in 0..6 {
        from = format!(
            "(SELECT CASE WHEN n > 3 THEN n WHEN n < 1 THEN n ELSE n END AS n FROM {from})"
        );
    }
    let sql = format!("SELECT n, COUNT(*) FROM {from} GROUP BY n");
    assert!(!is_asked_whole(&beside, &sql).await);
    assert_eq!(answer(&beside, &sql).await, answer(&alone, &sql).await);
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
        let plan = plan.downcast_ref::<StreamingTableExec>();
        assert_eq!(
            format!("{:?}", plan.unwrap().partitions()[0]),
            format!(
                "Scan {{ asked: WCOL(SELECT \"c\" FROM (SELECT RegionID, COUNT(*) AS c FROM hits \
                 GROUP BY RegionID\n) AS t{rest}), schema: {:?} }}",
                table.schema().project(&[1]).unwrap()
            )
        );
    }

    let plan = table.scan(&state, None, &[], None).await.unwrap();
    let plan = plan.downcast_ref::<StreamingTableExec>();
    let asked = format!("{:?}", plan.unwrap().partitions()[0]);
    assert!(
        asked.starts_with("Scan { asked: WCOL(SELECT RegionID, COUNT(*)"),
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
