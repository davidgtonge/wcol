//! Queries over Parquet files with WCOL beside DataFusion, against DataFusion alone.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use arrow_array::types::Int32Type;
use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Date32Array, Decimal128Array, Float32Array, Float64Array,
    Int16Array, Int32Array, Int64Array, Int8Array, LargeStringArray, ListArray, RecordBatch,
    StringArray, TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    UInt16Array, UInt32Array, UInt64Array, UInt8Array,
};
use arrow_schema::{DataType, Field, Schema};
use datafusion::datasource::listing::{
    ListingTable, ListingTableConfig, ListingTableConfigExt, ListingTableUrl,
};
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::{
    FairSpillPool, GreedyMemoryPool, MemoryConsumer, MemoryPool,
};
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::basic::Compression;
use datafusion::parquet::data_type::{ByteArray, ByteArrayType};
use datafusion::parquet::file::properties::WriterProperties;
use datafusion::parquet::file::writer::SerializedFileWriter;
use datafusion::parquet::schema::parser::parse_message_type;
use datafusion::prelude::{ParquetReadOptions, SessionConfig, SessionContext};
use datafusion_common::ScalarValue;
use futures::StreamExt;

use super::{beside, least_rows, Kind};

/// `context` with a WCOL that is given all that it can do, of tables of any size.
fn accelerated(context: SessionContext) -> SessionContext {
    beside(context, |_| Some(0))
}

/// A directory of a test's own, which goes when it ends.
struct Folder(PathBuf);

impl Folder {
    fn new(test: &str) -> Self {
        let name = format!("wcol-accelerated-{test}-{}", std::process::id());
        let path = std::env::temp_dir().join(name);
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    /// A file of `rows`, called `name`.
    fn file(&self, name: &str, rows: &RecordBatch) -> PathBuf {
        self.compressed(name, rows, Compression::UNCOMPRESSED)
    }

    fn compressed(&self, name: &str, rows: &RecordBatch, by: Compression) -> PathBuf {
        let path = self.0.join(name);
        let file = std::fs::File::create(&path).unwrap();
        let properties = WriterProperties::builder().set_compression(by).build();
        let mut writer = ArrowWriter::try_new(file, rows.schema(), Some(properties)).unwrap();
        writer.write(rows).unwrap();
        writer.close().unwrap();
        path
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// `count` rows with a column of each type, every seventh value of one NULL.
fn rows(count: i64) -> RecordBatch {
    let every = move |step: i64| (0..count).map(move |row| (row % 7 != step).then_some(row));
    let texts = ["it's", "a%b", "", "né", "A", "a", "\"q\""];
    let text = move |step| every(step).map(move |row| row.map(|row| texts[row as usize % 7]));
    let column = |name, column: ArrayRef| (name, column, true);
    macro_rules! numbers {
        ($array:ty, $of:ty) => {
            Arc::new(
                every(2)
                    .map(|row| row.map(|row| (row % 50) as $of))
                    .collect::<$array>(),
            )
        };
    }
    let decimals: Decimal128Array = every(3).map(|row| row.map(i128::from)).collect();
    let lists = every(4).map(|row| row.map(|row| vec![Some(row as i32), None]));
    RecordBatch::try_from_iter_with_nullable([
        column("i8", numbers!(Int8Array, i8)),
        column("i16", numbers!(Int16Array, i16)),
        column("i32", numbers!(Int32Array, i32)),
        column("i64", numbers!(Int64Array, i64)),
        column("u8", numbers!(UInt8Array, u8)),
        column("u16", numbers!(UInt16Array, u16)),
        column("u32", numbers!(UInt32Array, u32)),
        column("u64", numbers!(UInt64Array, u64)),
        column("f32", numbers!(Float32Array, f32)),
        column("f64", numbers!(Float64Array, f64)),
        (
            "id",
            Arc::new(Int64Array::from_iter_values(0..count)),
            false,
        ),
        column(
            "yes",
            Arc::new(
                every(1)
                    .map(|row| row.map(|row| row % 3 == 0))
                    .collect::<BooleanArray>(),
            ),
        ),
        column("text", Arc::new(text(1).collect::<StringArray>())),
        column("long", Arc::new(text(2).collect::<LargeStringArray>())),
        column("bytes", Arc::new(text(3).collect::<BinaryArray>())),
        column("day", numbers!(Date32Array, i32)),
        column("ms", numbers!(TimestampMillisecondArray, i64)),
        column("us", numbers!(TimestampMicrosecondArray, i64)),
        column("ns", numbers!(TimestampNanosecondArray, i64)),
        column(
            "zoned",
            Arc::new(
                every(2)
                    .collect::<TimestampMicrosecondArray>()
                    .with_timezone("UTC"),
            ),
        ),
        column(
            "decimal",
            Arc::new(decimals.with_precision_and_scale(12, 2).unwrap()),
        ),
        column(
            "list",
            Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(lists)),
        ),
    ])
    .unwrap()
}

/// DataFusion with the files or folder at `path` as the table `t`: alone, and beside WCOL.
async fn both(path: &Path) -> [SessionContext; 2] {
    let alone = context(path, RuntimeEnv::default()).await;
    let beside = accelerated(context(path, RuntimeEnv::default()).await);
    [alone, beside]
}

async fn context(path: &Path, runtime: RuntimeEnv) -> SessionContext {
    let config = SessionConfig::new().with_target_partitions(2);
    let context = SessionContext::new_with_config_rt(config, Arc::new(runtime));
    register(&context, "t", path).await;
    context
}

async fn register(context: &SessionContext, name: &str, path: &Path) {
    let options = ParquetReadOptions::default();
    let path = path.to_str().unwrap();
    context.register_parquet(name, path, options).await.unwrap();
}

/// `sql`'s rows as text, in their order, and the columns they came with.
async fn answer(context: &SessionContext, sql: &str) -> Result<Vec<String>, String> {
    let read = context.sql(sql).await.map_err(|why| why.to_string())?;
    let planned = Arc::clone(read.schema().inner());
    let batches = read.collect().await.map_err(|why| why.to_string())?;
    let mut rows = vec![format!("{planned:?}")];
    for batch in &batches {
        assert_eq!(batch.schema().fields(), planned.fields(), "{sql}");
        for row in 0..batch.num_rows() {
            let columns = batch.columns().iter();
            let values = columns.map(|column| {
                ScalarValue::try_from_array(column, row)
                    .unwrap()
                    .to_string()
            });
            rows.push(values.collect::<Vec<_>>().join("|"));
        }
    }
    Ok(rows)
}

/// [`answer`], its rows sorted.
async fn sorted(context: &SessionContext, sql: &str) -> Vec<String> {
    let mut rows = answer(context, sql).await.unwrap();
    rows[1..].sort();
    rows
}

/// The plan that DataFusion shows for `sql`.
async fn explained(context: &SessionContext, sql: &str) -> String {
    let shown = answer(context, &format!("EXPLAIN VERBOSE {sql}")).await;
    shown.unwrap().join("\n")
}

/// Why WCOL does no part of `sql`, or `None` if it does one.
async fn left(context: &SessionContext, sql: &str) -> Option<String> {
    let shown = explained(context, sql).await;
    match shown.contains("WcolExec: SELECT") {
        true => None,
        false => {
            let (_, why) = shown.split_once("Left to DataFusion: ").expect(&shown);
            Some(why.lines().next().unwrap().into())
        }
    }
}

/// That `sql` is left to DataFusion for a reason that says `why`, or not left.
async fn assert_left(context: &SessionContext, sql: &str, why: Option<&str>) {
    let said = left(context, sql).await;
    let as_expected = match (&said, why) {
        (Some(said), Some(why)) => said.contains(why),
        (said, why) => said.is_none() && why.is_none(),
    };
    assert!(as_expected, "{sql}: {said:?}, not {why:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn what_wcol_does_is_what_datafusion_would() {
    let folder = Folder::new("same");
    let [alone, beside] = both(&folder.file("t.parquet", &rows(5_000))).await;
    for sql in [
        "SELECT text, COUNT(*) FROM t GROUP BY text LIMIT 100000",
        "SELECT i32, text, COUNT(*), COUNT(i16), MIN(i16), MAX(day) FROM t GROUP BY i32, text LIMIT 100000",
        "SELECT i16, i8, COUNT(*) FROM t WHERE i16 > 7 AND i8 <> 12 GROUP BY i16, i8 LIMIT 100000",
        "SELECT DISTINCT text, i32 FROM t LIMIT 100000",
        "SELECT text, i32, COUNT(*) AS c FROM t WHERE text LIKE '%a%' GROUP BY text, i32 HAVING COUNT(*) > 9 LIMIT 100000",
        "SELECT 1, text, COUNT(*) AS c FROM t GROUP BY 1, text LIMIT 100000",
        "SELECT i32, i32 - 1, i32 + 2, COUNT(*) AS c FROM t GROUP BY i32, i32 - 1, i32 + 2 ORDER BY c DESC, i32 LIMIT 100000",
        "SELECT i32, i32 + 1, MIN(i16) - 1, COUNT(*) FROM t GROUP BY i32 LIMIT 100000",
        "SELECT text AS \"T\", MIN(text), MIN(i64) AS m FROM t GROUP BY text LIMIT 100000",
        "SELECT date_part('minute', us), text, COUNT(*) FROM t GROUP BY 1, 2 LIMIT 100000",
        "SELECT x.text, COUNT(*) FROM (SELECT text, i32 AS m FROM t WHERE i32 > 3) x WHERE m < 9 GROUP BY text LIMIT 100000",
        "SELECT i32, AVG(LENGTH(text)), SUM(LENGTH(text)), MAX(text) FROM t GROUP BY i32 HAVING COUNT(*) > 9 LIMIT 100000",
        "SELECT COUNT(DISTINCT id) FROM t",
        "SELECT COUNT(DISTINCT text) FROM t WHERE i32 > 3",
        "SELECT COUNT(*), MIN(text), MAX(day) FROM t WHERE text LIKE '%a%'",
        // Under what is DataFusion's.
        "SELECT a.id, b.c FROM t a JOIN (SELECT i32, COUNT(*) AS c FROM t GROUP BY i32, text LIMIT 100000) b ON a.id = b.i32",
        "SELECT COUNT(*), SUM(c) FROM (SELECT text, i32, COUNT(*) AS c FROM t GROUP BY text, i32 LIMIT 100000)",
        "SELECT text, COUNT(*) FROM t GROUP BY text UNION ALL (SELECT text, COUNT(*) FROM t GROUP BY text LIMIT 100000)",
        "SELECT i32, COUNT(DISTINCT id) FROM t GROUP BY i32 UNION ALL SELECT i32, c FROM (SELECT i32, text, COUNT(*) AS c FROM t GROUP BY i32, text LIMIT 100000)",
        "SELECT text, RANK() OVER (ORDER BY c, text) FROM (SELECT text, COUNT(*) AS c FROM t GROUP BY text LIMIT 100000)",
        "SELECT COUNT(*) FROM (SELECT text, i32 FROM t GROUP BY text, i32 LIMIT 5)",
    ] {
        assert_eq!(left(&beside, sql).await, None, "{sql}");
        assert_eq!(sorted(&beside, sql).await, sorted(&alone, sql).await, "{sql}");
    }
    // In their order, which leaves none tied.
    for sql in [
        "SELECT text, id FROM t WHERE text <> '' ORDER BY text, id LIMIT 9 OFFSET 4",
        "SELECT i16, id FROM t WHERE id > 100 ORDER BY i16 DESC NULLS LAST, id LIMIT 5",
        "SELECT text, COUNT(*) AS c FROM t GROUP BY text ORDER BY c DESC, text NULLS FIRST LIMIT 3",
        "SELECT i32, text, COUNT(*) FROM t GROUP BY i32, text ORDER BY i32, text LIMIT 10 OFFSET 20",
    ] {
        assert_eq!(left(&beside, sql).await, None, "{sql}");
        assert_eq!(answer(&beside, sql).await, answer(&alone, sql).await, "{sql}");
    }
}

/// A column of any type is as it is in DataFusion, whoever reads it.
#[tokio::test(flavor = "multi_thread")]
async fn every_type_is_the_same() {
    let folder = Folder::new("types");
    let rows = rows(3_000);
    let [alone, beside] = both(&folder.file("t.parquet", &rows)).await;
    let mut taken = Vec::new();
    let schema = rows.schema();
    for field in schema.fields() {
        let name = field.name();
        let first = format!("SELECT {name}, id AS n FROM t WHERE i32 > 3 ORDER BY n LIMIT 20");
        let grouped =
            format!("SELECT {name} AS k, i32 AS n, COUNT({name}), MIN(id) FROM t GROUP BY k, n LIMIT 100000");
        let extremes =
            format!("SELECT text AS k, MIN({name}), MAX({name}) FROM t GROUP BY k LIMIT 100000");
        for sql in [&first, &grouped, &extremes] {
            let (ours, theirs) = (answer(&beside, sql).await, answer(&alone, sql).await);
            let sorted = |rows: Result<Vec<String>, String>| {
                rows.map(|mut rows| {
                    rows.sort();
                    rows
                })
            };
            assert_eq!(sorted(ours), sorted(theirs), "{sql}");
        }
        if left(&beside, &first).await.is_none() {
            taken.push(name.as_str());
        }
    }
    let expected = [
        "i8", "i16", "i32", "i64", "f32", "f64", "id", "yes", "text", "long", "day", "us",
    ];
    assert_eq!(taken, expected);
}

#[tokio::test(flavor = "multi_thread")]
async fn what_is_left_says_why() {
    let folder = Folder::new("left");
    let [alone, _] = both(&folder.file("t.parquet", &rows(500))).await;
    let beside = beside(alone, |kind| least_rows(kind).map(|_| 0));
    for (sql, why) in [
        ("SELECT id FROM t", "it reads no groups"),
        (
            "SELECT id FROM t ORDER BY id LIMIT 3",
            "not known to be faster at First",
        ),
        (
            "SELECT COUNT(*) FROM t",
            "faster at Whole { works_out: Counts, filtered: false }",
        ),
        (
            "SELECT i16, SUM(i32) FROM t GROUP BY i16 LIMIT 100000",
            "at FirstBySmallKey(Sums)",
        ),
        (
            "SELECT text, SUM(i32) FROM t GROUP BY text LIMIT 10",
            "at FirstGroups(Sums)",
        ),
        (
            "SELECT DISTINCT text FROM t LIMIT 10",
            "at FirstUncut(None)",
        ),
        (
            "SELECT text, MAX(i32) AS m FROM t GROUP BY text ORDER BY m DESC LIMIT 10",
            "at FirstUncut(Counts)",
        ),
        (
            "SELECT text, COUNT(DISTINCT i32), COUNT(*) FROM t GROUP BY text",
            "at Groups(Distinct)",
        ),
        (
            "SELECT text, COUNT(*) FROM t GROUP BY text",
            "at Groups(Counts)",
        ),
        (
            "SELECT SUM(i32) FROM t WHERE i32 > 3",
            "works_out: Sums, filtered: true",
        ),
        (
            "SELECT SUM(LENGTH(text)) FROM t WHERE i32 > 3",
            "works_out: Lengths",
        ),
        // Past BIGINT DataFusion's wraps around.
        (
            "SELECT text, SUM(i64) FROM t GROUP BY text LIMIT 100000",
            "the same sum(t.i64)",
        ),
        ("SELECT f64, COUNT(*) FROM t GROUP BY f64", "the same t.f64"),
        (
            "SELECT upper(text), COUNT(*) FROM t GROUP BY 1",
            "the same upper",
        ),
        (
            "SELECT text, COUNT(*) FROM t WHERE f64 > 3 GROUP BY text",
            "filter the same by t.f64 > ",
        ),
        (
            "SELECT u32, COUNT(*) FROM t GROUP BY u32 LIMIT 10",
            "the column u32",
        ),
        (
            "SELECT a.text, COUNT(*) FROM t a JOIN t b ON a.id = b.id GROUP BY a.text",
            "it reads a join",
        ),
    ] {
        let said = left(&beside, sql).await.expect(sql);
        assert!(said.contains(why), "{sql}: {said}");
    }
}

/// Of a table that it knows to be in the order asked for, DataFusion reads the first rows alone.
#[tokio::test(flavor = "multi_thread")]
async fn the_first_rows_of_a_sorted_table_are_left() {
    let folder = Folder::new("ordered");
    let path = folder.file("t.parquet", &rows(5_000));
    let beside = accelerated(SessionContext::new());
    let order = vec![vec![datafusion::prelude::col("id").sort(true, false)]];
    let options = ParquetReadOptions::default().file_sort_order(order);
    let path = path.to_str().unwrap();
    beside.register_parquet("t", path, options).await.unwrap();
    let early = Some("DataFusion need not read the whole table");
    for (sql, why) in [
        (
            "SELECT id, text FROM t WHERE i32 > 3 ORDER BY id LIMIT 3",
            early,
        ),
        (
            "SELECT id, COUNT(*) FROM t GROUP BY id ORDER BY id LIMIT 3",
            early,
        ),
        (
            "SELECT id, text FROM t WHERE i32 > 3 ORDER BY text LIMIT 3",
            None,
        ),
        (
            "SELECT text, COUNT(*) FROM t GROUP BY text ORDER BY text LIMIT 3",
            None,
        ),
    ] {
        assert_left(&beside, sql, why).await;
    }
}

/// What `EXPLAIN` alone shows of a part that WCOL does.
#[tokio::test(flavor = "multi_thread")]
async fn explain_shows_what_wcol_is_asked() {
    let folder = Folder::new("explain");
    let [_, beside] = both(&folder.file("t.parquet", &rows(500))).await;
    let sql = "EXPLAIN SELECT text, COUNT(*) FROM t GROUP BY text LIMIT 5";
    let shown = answer(&beside, sql).await.unwrap().join("\n");
    let asked = "WcolExec: SELECT \"text\" AS c0, COUNT(*) AS c1 FROM t GROUP BY \"text\" LIMIT 5";
    assert!(shown.contains(asked), "{shown}");
}

/// A table is of the files that are there when it is asked, whatever was kept of others.
#[tokio::test(flavor = "multi_thread")]
async fn a_replaced_file_is_read_anew() {
    let folder = Folder::new("replaced");
    let sql = "SELECT text, i32, COUNT(*), MIN(id), MAX(id) FROM t GROUP BY text, i32 LIMIT 100000";
    let of = |first: i64| {
        let rows = rows(1_000);
        let ids = Int64Array::from_iter_values(first..first + 1_000);
        let at = rows.schema().index_of("id").unwrap();
        let mut columns = rows.columns().to_vec();
        columns[at] = Arc::new(ids);
        RecordBatch::try_new(rows.schema(), columns).unwrap()
    };
    let path = folder.file("t.parquet", &of(1_000_000));
    let size = std::fs::metadata(&path).unwrap().len();
    let time = std::fs::metadata(&path).unwrap().modified().unwrap();
    let [_, beside] = both(&path).await;
    let before = sorted(&beside, sql).await;
    assert_eq!(before, sorted(&beside, sql).await);

    // One of the same size and time, under its name.
    let other = folder.file("other", &of(2_000_000));
    let file = std::fs::File::options().write(true).open(&other).unwrap();
    file.set_modified(time).unwrap();
    std::fs::rename(&other, &path).unwrap();
    assert_eq!(std::fs::metadata(&path).unwrap().len(), size);
    let after = sorted(&beside, sql).await;
    assert_eq!(left(&beside, sql).await, None);
    let [alone, _] = both(&path).await;
    assert_eq!(after, sorted(&alone, sql).await);
    assert_ne!(after, before);
}

/// Files that differ from their table in its columns are DataFusion's to read as it says.
#[tokio::test(flavor = "multi_thread")]
async fn files_of_other_columns_are_left() {
    let sql = "SELECT text, i32, COUNT(*), MAX(i64) FROM t GROUP BY text, i32 LIMIT 100000";
    let all = rows(900);
    let schema = all.schema();
    let without: Vec<usize> = (0..all.num_columns()).filter(|at| *at != 3).collect();
    let turned: Vec<usize> = (0..all.num_columns()).rev().collect();
    // i32's values as i64, which the table reads as 64 bits.
    let narrower = {
        let named = schema.fields().iter().map(|field| field.name().clone());
        let columns = named.zip(all.columns().iter().cloned());
        let mut columns: Vec<_> = columns.map(|(name, column)| (name, column, true)).collect();
        columns[3].1 = Arc::clone(all.column(2));
        RecordBatch::try_from_iter_with_nullable(columns).unwrap()
    };
    for (test, second, why) in [
        ("alike", all.clone(), None),
        (
            "turned",
            all.project(&turned).unwrap(),
            Some("(BadInput): file 2 of a table"),
        ),
        (
            "without",
            all.project(&without).unwrap(),
            Some("(BadInput): file 2 of a table"),
        ),
        ("narrower", narrower, Some("(BadInput): file 2 of a table")),
    ] {
        let folder = Folder::new(test);
        folder.file("1.parquet", &all);
        folder.file("2.parquet", &second);
        let context = || async {
            let context = SessionContext::new();
            let options = ParquetReadOptions::default().schema(&schema);
            let path = folder.0.to_str().unwrap();
            context.register_parquet("t", path, options).await.unwrap();
            context
        };
        let (alone, beside) = (context().await, accelerated(context().await));
        assert_left(&beside, sql, why).await;
        assert_eq!(
            sorted(&beside, sql).await,
            sorted(&alone, sql).await,
            "{test}"
        );
    }
}

/// A table may be declared of other types than its files'. A narrower integer has no place for
/// some values, which DataFusion fails on, and WCOL would count.
#[tokio::test(flavor = "multi_thread")]
async fn a_column_declared_narrower_than_its_files_is_left() {
    let folder = Folder::new("declared");
    let numbers: ArrayRef = Arc::new(Int32Array::from(vec![1, 70_000, 70_000]));
    let small: ArrayRef = Arc::new(Int8Array::from(vec![1, 2, 2]));
    let rows = RecordBatch::try_from_iter([("a", numbers), ("small", small)]).unwrap();
    let path = folder.file("t.parquet", &rows);
    for (a, small, a_is_left) in [
        (DataType::Int32, DataType::Int8, false),
        (DataType::Int16, DataType::Int16, true),
        (DataType::Int8, DataType::Int32, true),
    ] {
        let declared = Schema::new(vec![
            Field::new("a", a, false),
            Field::new("small", small, false),
        ]);
        let contexts = [false, true].map(|ours| {
            let context = SessionContext::new();
            match ours {
                true => accelerated(context),
                false => context,
            }
        });
        for context in &contexts {
            let options = ParquetReadOptions::default().schema(&declared);
            let path = path.to_str().unwrap();
            context.register_parquet("t", path, options).await.unwrap();
        }
        let [alone, beside] = &contexts;
        for (column, is_left) in [("a", a_is_left), ("small", false)] {
            let sql = format!("SELECT COUNT(DISTINCT {column}) FROM t");
            assert_left(beside, &sql, is_left.then_some("column")).await;
            let (ours, theirs) = (answer(beside, &sql).await, answer(alone, &sql).await);
            assert_eq!(ours.is_err(), theirs.is_err(), "{declared:?} {sql}");
            assert_eq!(ours.ok(), theirs.ok(), "{declared:?} {sql}");
        }
    }
}

/// Text that is not UTF-8, which Parquet does not allow, fails in DataFusion. WCOL counts and
/// matches it by its bytes: `docs/datafusion.md` says so.
#[tokio::test(flavor = "multi_thread")]
async fn text_that_is_not_utf8_is_counted() {
    let folder = Folder::new("not-utf8");
    let path = folder.0.join("t.parquet");
    let schema = parse_message_type("message t { REQUIRED BYTE_ARRAY s (UTF8); }").unwrap();
    let file = std::fs::File::create(&path).unwrap();
    let mut writer = SerializedFileWriter::new(file, Arc::new(schema), Default::default()).unwrap();
    let mut group = writer.next_row_group().unwrap();
    let mut column = group.next_column().unwrap().unwrap();
    let texts = [&b"a"[..], b"a\xFF", b"a\xFF"].map(ByteArray::from);
    let written = column.typed::<ByteArrayType>();
    written.write_batch(&texts, None, None).unwrap();
    column.close().unwrap();
    group.close().unwrap();
    writer.close().unwrap();
    let [alone, beside] = both(&path).await;
    for sql in [
        "SELECT COUNT(DISTINCT s) FROM t",
        "SELECT COUNT(*) FROM t WHERE s LIKE 'a_'",
    ] {
        assert_eq!(left(&beside, sql).await, None, "{sql}");
        assert_eq!(answer(&beside, sql).await.unwrap()[1..], ["2"], "{sql}");
        let failed = answer(&alone, sql).await.unwrap_err();
        assert!(failed.contains("non UTF-8"), "{sql}: {failed}");
    }
    // Handed over it would be text, so there it fails.
    let handed = "SELECT s, COUNT(*) FROM t GROUP BY s LIMIT 9";
    assert_eq!(left(&beside, handed).await, None);
    let failed = answer(&beside, handed).await.unwrap_err();
    assert!(failed.contains("not UTF-8"), "{failed}");
}

/// A file of no rows, and one with NaN and both zeros, which only pass through WCOL.
#[tokio::test(flavor = "multi_thread")]
async fn no_rows_and_odd_floats_are_the_same() {
    let folder = Folder::new("odd");
    let floats = [f64::NAN, -f64::NAN, -0.0, 0.0, f64::INFINITY];
    let of = |count: usize| {
        let n: ArrayRef = Arc::new(Int64Array::from_iter_values(0..count as i64));
        let x: ArrayRef = Arc::new(Float64Array::from(floats[..count].to_vec()));
        RecordBatch::try_from_iter([("n", n), ("x", x)]).unwrap()
    };
    for count in [0, floats.len()] {
        let name = format!("{count}.parquet");
        let [alone, beside] = both(&folder.file(&name, &of(count))).await;
        for sql in [
            "SELECT n, x FROM t WHERE n >= 0 ORDER BY n LIMIT 9",
            "SELECT n, COUNT(*) FROM t GROUP BY n ORDER BY n LIMIT 9",
            "SELECT COUNT(DISTINCT n) FROM t",
            "SELECT COUNT(*), MIN(n) FROM t WHERE n >= 0",
        ] {
            // Of no rows, DataFusion may answer without reading the file.
            let why = left(&beside, sql).await;
            assert!(why.is_none() || count == 0, "{sql}: {why:?}");
            assert_eq!(
                answer(&beside, sql).await,
                answer(&alone, sql).await,
                "{count} {sql}"
            );
        }
    }
}

/// Each file of a table is open as WCOL reads it, and the program may have only so many.
#[tokio::test(flavor = "multi_thread")]
async fn a_table_of_very_many_files_is_left() {
    let folder = Folder::new("many");
    let few = rows(9);
    for file in 0..100 {
        folder.file(&format!("{file}.parquet"), &few);
    }
    let sql = "SELECT text, COUNT(*) FROM t GROUP BY text LIMIT 100000";
    let [alone, beside] = both(&folder.0).await;
    assert_left(&beside, sql, None).await;
    assert_eq!(sorted(&beside, sql).await, sorted(&alone, sql).await);
    folder.file("another.parquet", &few);
    let [_, beside] = both(&folder.0).await;
    assert_left(&beside, sql, Some("more than 100 files")).await;
}

/// A file that two of a table's paths name is read once and counted once, also when its rows are
/// known from an earlier query, and one with nothing in it is no file.
#[tokio::test(flavor = "multi_thread")]
async fn a_file_named_twice_is_one_file() {
    let folder = Folder::new("twice");
    let twice = folder.file("twice.parquet", &rows(9));
    folder.file("once.parquet", &rows(5));
    std::fs::File::create(folder.0.join("nothing.parquet")).unwrap();
    let context = |least_rows: fn(Kind) -> Option<usize>| {
        let paths = [&folder.0, &twice].map(|path| ListingTableUrl::parse(path.to_str().unwrap()));
        let paths = paths.map(Result::unwrap).to_vec();
        async move {
            let context = SessionContext::new();
            let config = ListingTableConfig::new_with_multi_paths(paths);
            let config = config.infer(&context.state()).await.unwrap();
            let kept = context
                .runtime_env()
                .cache_manager
                .get_file_statistic_cache();
            let table = ListingTable::try_new(config).unwrap().with_cache(kept);
            context.register_table("t", Arc::new(table)).unwrap();
            beside(context, least_rows)
        }
    };
    let sql = "SELECT text, COUNT(*) FROM t GROUP BY text LIMIT 100000";
    let (alone, asked) = (context(|_| None).await, context(|_| Some(14)).await);
    let small = context(|_| Some(15)).await;
    for _ in 0..2 {
        assert_left(&asked, sql, None).await;
        assert_eq!(sorted(&asked, sql).await, sorted(&alone, sql).await);
        assert_left(&small, sql, Some("a table of 14 rows")).await;
    }
}

/// A table's names are its files' to the letter, though upper and lower case are the same to WCOL.
#[tokio::test(flavor = "multi_thread")]
async fn names_of_another_case_are_left() {
    let folder = Folder::new("case");
    let all = rows(900);
    folder.file("1.parquet", &all);
    let named = |from: &str, to: &str| {
        let fields = all.schema();
        let fields = fields.fields().iter().map(|field| {
            let name = if field.name() == from {
                to
            } else {
                field.name()
            };
            field.as_ref().clone().with_name(name)
        });
        Arc::new(Schema::new(fields.collect::<Vec<_>>()))
    };
    let other = named("i32", "I32");
    let options = ParquetReadOptions::default().schema(&other);
    let path = folder.0.to_str().unwrap();
    let alone = SessionContext::new();
    alone
        .register_parquet("t", path, options.clone())
        .await
        .unwrap();
    let beside = accelerated(alone.clone());
    for sql in [
        "SELECT \"I32\", COUNT(*) FROM t GROUP BY \"I32\" LIMIT 100000",
        "SELECT text, COUNT(*) FROM t WHERE \"I32\" > 3 GROUP BY text LIMIT 100000",
        "SELECT text, COUNT(\"I32\") FROM t GROUP BY text LIMIT 100000",
    ] {
        assert_left(&beside, sql, Some("the column I32")).await;
        assert_eq!(
            sorted(&beside, sql).await,
            sorted(&alone, sql).await,
            "{sql}"
        );
    }
}

/// WCOL is asked for files only as compressed as it was built to read.
#[tokio::test(flavor = "multi_thread")]
async fn files_are_read_however_compressed() {
    let folder = Folder::new("compressed");
    let sql = "SELECT text, i32, COUNT(*), MAX(id) FROM t GROUP BY text, i32 LIMIT 100000";
    let not_read = Some("compressed as this build of WCOL does not read");
    let without = |is_built: bool| not_read.filter(|_| !is_built);
    for (by, why) in [
        (Compression::UNCOMPRESSED, None),
        (Compression::SNAPPY, None),
        (
            Compression::ZSTD(Default::default()),
            without(cfg!(feature = "zstd")),
        ),
        (
            Compression::GZIP(Default::default()),
            without(cfg!(feature = "gzip")),
        ),
        (Compression::BROTLI(Default::default()), not_read),
        (Compression::LZ4_RAW, not_read),
    ] {
        let path = folder.compressed("t.parquet", &rows(5_000), by);
        let [alone, beside] = both(&path).await;
        assert_left(&beside, sql, why).await;
        assert_eq!(
            sorted(&beside, sql).await,
            sorted(&alone, sql).await,
            "{by}"
        );
    }
}

/// WCOL takes its memory from the session's pool, less than half where others hold the rest, and
/// gives it back.
#[tokio::test(flavor = "multi_thread")]
async fn memory_is_the_sessions() {
    let folder = Folder::new("memory");
    let path = folder.file("t.parquet", &rows(20_000));
    let sql = "SELECT text, i32, id, COUNT(*) FROM t GROUP BY text, i32, id LIMIT 100000";
    let [alone, _] = both(&path).await;
    let expected = sorted(&alone, sql).await;

    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1 << 30));
    let runtime = RuntimeEnvBuilder::new().with_memory_pool(Arc::clone(&pool));
    let beside = accelerated(context(&path, runtime.build().unwrap()).await);
    assert_eq!(sorted(&beside, sql).await, expected);
    let neighbour = MemoryConsumer::new("neighbour").register(&pool);
    neighbour.try_grow(900 << 20).unwrap();
    assert_eq!(left(&beside, sql).await, None);
    assert_eq!(sorted(&beside, sql).await, expected);
    assert_eq!(pool.reserved(), 900 << 20);
    neighbour.try_grow(100 << 20).unwrap();
    // There is too little now, so DataFusion's own plan runs, in what there is.
    assert_eq!(sorted(&beside, sql).await, expected);
    assert_refused(&beside, sql, "of what the memory pool has left").await;
    assert_eq!(pool.reserved(), 1000 << 20);
}

/// Each query leaves the next some of the pool, and what is above its part, which needs some too.
#[tokio::test(flavor = "multi_thread")]
async fn queries_at_once_share_the_pool() {
    let folder = Folder::new("shared");
    let path = folder.file("t.parquet", &rows(20_000));
    let sql = "SELECT text, i32, id, COUNT(*) AS c FROM t GROUP BY text, i32, id ORDER BY c DESC, id LIMIT 1000";
    let [alone, _] = both(&path).await;
    let expected = answer(&alone, sql).await;
    assert!(expected.is_ok());

    let greedy: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(256 << 20));
    let fair: Arc<dyn MemoryPool> = Arc::new(FairSpillPool::new(256 << 20));
    for pool in [greedy, fair] {
        let runtime = RuntimeEnvBuilder::new().with_memory_pool(Arc::clone(&pool));
        let beside = accelerated(context(&path, runtime.build().unwrap()).await);
        assert_left(&beside, sql, None).await;
        for _ in 0..3 {
            let at_once = (0..12).map(|_| {
                let beside = beside.clone();
                tokio::spawn(async move { answer(&beside, sql).await })
            });
            for given in futures::future::join_all(at_once).await {
                assert_eq!(given.unwrap(), expected, "{pool}");
            }
        }
    }
}

/// That WCOL refuses `sql` as it runs, saying `why`, which `EXPLAIN ANALYZE` shows.
async fn assert_refused(context: &SessionContext, sql: &str, why: &str) {
    assert_left(context, sql, None).await;
    let ran = answer(context, &format!("EXPLAIN ANALYZE {sql}")).await;
    let ran = ran.unwrap().join("\n");
    let (_, said) = ran.split_once("wcol_refused=").expect(&ran);
    assert!(said.contains(why), "{said}");
}

/// `count` rows of which one has a text of 70 KiB, more than WCOL sends in one piece.
fn with_a_long_text(count: i64) -> RecordBatch {
    let text = (0..count).map(|row| match row {
        9 => Some("long".repeat(70 << 8)),
        row => (row % 7 != 1).then(|| format!("text {row}")),
    });
    let text: ArrayRef = Arc::new(text.collect::<StringArray>());
    let id: ArrayRef = Arc::new(Int64Array::from_iter_values(0..count));
    RecordBatch::try_from_iter_with_nullable([("text", text, true), ("id", id, false)]).unwrap()
}

/// A query that DataFusion answers does not fail for WCOL's refusing it as it runs.
#[tokio::test(flavor = "multi_thread")]
async fn what_wcol_refuses_as_it_runs_datafusion_does() {
    let folder = Folder::new("refused");
    let [alone, beside] = both(&folder.file("t.parquet", &with_a_long_text(30_000))).await;
    for (sql, why) in [
        (
            "SELECT text, COUNT(*) FROM t GROUP BY text LIMIT 100000",
            "longer than a frame holds",
        ),
        (
            "SELECT id, text FROM t WHERE id > 3 ORDER BY id LIMIT 20",
            "more than the",
        ),
        (
            "SELECT id, MIN(text) FROM t GROUP BY id LIMIT 100000",
            "a text MIN or MAX's value is longer",
        ),
        (
            "SELECT id, text, COUNT(*) AS c FROM t GROUP BY id, text ORDER BY id LIMIT 7 OFFSET 5",
            "longer than a frame holds",
        ),
    ] {
        assert_refused(&beside, sql, why).await;
        assert_eq!(
            sorted(&beside, sql).await,
            sorted(&alone, sql).await,
            "{sql}"
        );
    }
    // Any of the groups may be given, but no fewer.
    let some = "SELECT text, COUNT(*) FROM t GROUP BY text LIMIT 40 OFFSET 25000";
    assert_refused(&beside, some, "longer than a frame holds").await;
    assert_eq!(answer(&beside, some).await.unwrap().len(), 1 + 40);
}

/// Dropped after WCOL refused it, a query of DataFusion's own ends too.
#[tokio::test(flavor = "multi_thread")]
async fn a_dropped_stream_stops_the_other_plan() {
    let folder = Folder::new("dropped");
    let path = folder.file("t.parquet", &with_a_long_text(60_000));
    let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(1 << 30));
    let runtime = RuntimeEnvBuilder::new().with_memory_pool(Arc::clone(&pool));
    let beside = accelerated(context(&path, runtime.build().unwrap()).await);
    let sql = "SELECT text, COUNT(*) FROM t GROUP BY text LIMIT 100000";
    assert_refused(&beside, sql, "longer than a frame holds").await;
    let mut stream = beside
        .sql(sql)
        .await
        .unwrap()
        .execute_stream()
        .await
        .unwrap();
    assert!(stream.next().await.unwrap().unwrap().num_rows() > 0);
    drop(stream);
    let given_back = async {
        while pool.reserved() > 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let within = tokio::time::timeout(Duration::from_secs(20), given_back);
    within.await.expect("the pool has all of its memory again");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_session_that_lets_wcol_too_little_is_datafusions() {
    let folder = Folder::new("session");
    let path = folder.file("t.parquet", &rows(500));
    let sql = "SELECT text, COUNT(*) FROM t GROUP BY text LIMIT 100000";
    let small = RuntimeEnvBuilder::new().with_memory_limit(100 << 20, 1.0);
    let no_files = DiskManagerBuilder::default().with_mode(DiskManagerMode::Disabled);
    let diskless = RuntimeEnvBuilder::new().with_disk_manager_builder(no_files);
    for (runtime, why) in [(small, "too small"), (diskless, "no temporary files")] {
        let beside = accelerated(context(&path, runtime.build().unwrap()).await);
        let said = left(&beside, sql).await.unwrap();
        assert!(said.contains(why), "{said}");
        assert_eq!(answer(&beside, sql).await.unwrap().len(), 8);
    }
}

/// Every table of the session's is still there, and one registered after.
#[tokio::test(flavor = "multi_thread")]
async fn tables_registered_later_are_found() {
    let folder = Folder::new("later");
    let [_, beside] = both(&folder.file("t.parquet", &rows(500))).await;
    register(&beside, "later", &folder.file("later.parquet", &rows(700))).await;
    let sql = "SELECT text, COUNT(*) FROM later GROUP BY text ORDER BY 2 DESC, 1 LIMIT 1";
    assert_eq!(left(&beside, sql).await, None);
    assert_eq!(answer(&beside, sql).await.unwrap().len(), 2);
}
