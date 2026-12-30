//! [`record_batches`]: an answer's record batches are its JSON, value for value, over the
//! feature matrix's queries, those over DuckDB's files, and some over a CSV file; and how an answer
//! ends early.

#[path = "../../wcol/tests/common/temp.rs"]
mod temp;

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use arrow_array::cast::AsArray;
use arrow_array::ffi_stream::{FFI_ArrowArrayStream, RecordBatchStreamReader};
use arrow_array::types::{Decimal128Type, TimestampMicrosecondType};
use arrow_array::{Array, RecordBatch, RecordBatchReader};
use arrow_schema::{ArrowError, DataType, SchemaRef, TimeUnit as ArrowUnit};
use serde_json::{json, Value};
use temp::TempPath;
use wcol::query::{Limits, Query, Table, Tables};
use wcol::{Executor, Threads};
use wcol_arrow::{planned_batches, record_batches, RecordBatches};
use wcol_data::catalog::TimeUnit;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::Entry;
use wcol_exec::program::result_columns::Print;
use wcol_exec::tasks::finalise::json::write_value;

const HITS: &str = "data/hits_subset_500k.parquet";
const DUCKDB: &str = "tests/fixtures/duckdb";

/// One scan, so that rows that tie keep their order.
const LIMITS: Limits = Limits::new(1, 1 << 30);

/// Table `name` of `files` under the repository's root.
fn table(name: &str, files: impl IntoIterator<Item = impl AsRef<Path>>) -> Table {
    Table::new(
        name,
        files.into_iter().map(|file| root().join(file)).collect(),
    )
}

/// `sql` over `tables`.
fn query(tables: Vec<Table>, sql: &str) -> WcolResult<Query> {
    Ok(Query::new(Arc::new(Tables::open(tables)?), sql, LIMITS))
}

/// `sql` over `file` as table `hits` or, if it reads none, `t`.
fn open(file: impl AsRef<Path>, sql: &str) -> WcolResult<Query> {
    let name = if sql.contains("hits") { "hits" } else { "t" };
    query(vec![table(name, [file])], sql)
}

fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn batches(query: Query) -> WcolResult<RecordBatches> {
    record_batches(query, Threads::new(1), Arc::default())
}

/// The failure an answer's last item has.
fn failure(why: ArrowError) -> WcolError {
    match why {
        ArrowError::ExternalError(why) => *why.downcast().expect("WCOL's own error"),
        why => panic!("{why}"),
    }
}

/// `query`'s schema and batches.
fn answer(query: Query) -> WcolResult<(SchemaRef, Vec<RecordBatch>)> {
    let answer = batches(query)?;
    let schema = answer.schema();
    let batches = answer.collect::<Result<_, _>>().map_err(failure)?;
    Ok((schema, batches))
}

/// The queries of `list` over small files, which it names from the folder `under`: the tables
/// and the SQL of each. A query that names no tables reads its one file as `name`.
fn cases(list: &str, under: &str, name: &str) -> Vec<(Vec<Table>, String)> {
    let path = |file: &Value| Path::new(under).join(file.as_str().unwrap());
    let case = |case: Value| {
        let tables = match case["tables"].as_object() {
            Some(tables) => (tables.iter())
                .map(|(name, files)| table(name, files.as_array().unwrap().iter().map(path)))
                .collect(),
            None => vec![table(name, [path(&case["file"])])],
        };
        (tables, case["sql"].as_str().unwrap().to_string())
    };
    let list = std::fs::read_to_string(root().join(list)).unwrap();
    let cases = list.lines().map(|line| serde_json::from_str(line).unwrap());
    cases
        .filter(|case: &Value| case["file"] != HITS)
        .map(case)
        .collect()
}

/// Whether `sql` over `tables` has an answer, the same both ways: if not, what is different.
fn compare(tables: &[Table], sql: &str) -> Result<bool, String> {
    let Ok(query) = query(tables.to_vec(), sql) else {
        return Ok(false);
    };
    let json = query.json(0, Executor::Threads(Threads::new(1)));
    let (json, (schema, batches)) = match (json, answer(query)) {
        (Ok(json), Ok(answer)) => (json.json, answer),
        (Err(json), Err(answer)) if json.class() == answer.class() => return Ok(false),
        (Ok(_), Err(why)) if why.as_str().ends_with("text that is not UTF-8") => return Ok(false),
        (json, answer) => return Err(format!("{:?}, and {:?}", json.err(), answer.err())),
    };
    let mut json: Value = serde_json::from_str(&json).unwrap();
    // Arrow has no place for a TIME's UTC mark.
    for (at, field) in schema.fields().iter().enumerate() {
        if matches!(field.data_type(), DataType::Time32(_) | DataType::Time64(_)) {
            for row in json["rows"].as_array_mut().unwrap() {
                row[at] =
                    (row[at].as_str()).map_or(Value::Null, |time| time.replace("+00", "").into());
            }
        }
    }
    let names: Vec<&String> = schema.fields().iter().map(|field| field.name()).collect();
    let rows = batches.iter().flat_map(|batch| {
        let row = |row| {
            batch
                .columns()
                .iter()
                .map(|column| cell(column, row))
                .collect()
        };
        (0..batch.num_rows()).map(row).collect::<Vec<Value>>()
    });
    let mut rows: Vec<Value> = rows.collect();
    let mut given = json["rows"].as_array().unwrap().clone();
    // Rows that no ORDER BY orders may come in another order.
    if given != rows {
        given.sort_by_cached_key(Value::to_string);
        rows.sort_by_cached_key(Value::to_string);
    }
    let odd = given.iter().zip(&rows).find(|(json, row)| json != row);
    match json["columns"] == json!(names) && given.len() == rows.len() && odd.is_none() {
        true => Ok(true),
        false => Err(format!(
            "{names:?}, {} rows of {}, {odd:?}",
            rows.len(),
            given.len()
        )),
    }
}

/// `array`'s value at `row` as the JSON writes one of its type.
fn cell(array: &dyn Array, row: usize) -> Value {
    if array.is_null(row) {
        return Value::Null;
    }
    let data = array.to_data();
    let narrow = || Entry::Int(data.buffer::<i32>(0)[row].into());
    let wide = || Entry::Int(data.buffer::<i64>(0)[row]);
    let unit = |unit: &ArrowUnit| match unit {
        ArrowUnit::Second => TimeUnit::Seconds,
        ArrowUnit::Millisecond => TimeUnit::Millis,
        ArrowUnit::Microsecond => TimeUnit::Micros,
        ArrowUnit::Nanosecond => TimeUnit::Nanos,
    };
    let time = |of| Print::Time {
        unit: unit(of),
        utc: false,
    };
    let sum;
    let (value, print) = match array.data_type() {
        DataType::Boolean => (
            Entry::Int(array.as_boolean().value(row).into()),
            Print::Plain,
        ),
        DataType::Int32 => (narrow(), Print::Plain),
        DataType::Int64 => (wide(), Print::Plain),
        DataType::Float32 => (
            Entry::Float(data.buffer::<f32>(0)[row].into()),
            Print::Plain,
        ),
        DataType::Float64 => (Entry::Float(data.buffer::<f64>(0)[row]), Print::Plain),
        DataType::Decimal128(_, scale) => {
            let units = array.as_primitive::<Decimal128Type>().value(row);
            sum = units.to_string();
            let value = i64::try_from(units).map_or(Entry::Bytes(sum.as_bytes()), Entry::Int);
            (
                value,
                Print::Decimal {
                    scale: *scale as u8,
                },
            )
        }
        DataType::Utf8 => (
            Entry::Bytes(array.as_string::<i32>().value(row).as_bytes()),
            Print::Plain,
        ),
        DataType::Binary => (
            Entry::Bytes(array.as_binary::<i32>().value(row)),
            Print::Plain,
        ),
        DataType::FixedSizeBinary(16) => (
            Entry::Bytes(array.as_fixed_size_binary().value(row)),
            Print::Uuid,
        ),
        DataType::Date32 => (narrow(), Print::Date),
        DataType::Time32(of) => (narrow(), time(of)),
        DataType::Time64(of) => (wide(), time(of)),
        DataType::Timestamp(of, zone) => (
            wide(),
            Print::Timestamp {
                unit: unit(of),
                utc: zone.is_some(),
            },
        ),
        other => panic!("no answer has {other}"),
    };
    let mut json = String::new();
    write_value(&mut json, value, print).unwrap();
    serde_json::from_str(&json).unwrap()
}

#[test]
fn every_answer_as_record_batches_is_its_json() {
    let cases = [
        cases("tests/fixtures/features/cases.jsonl", "", "hits"),
        cases(&format!("{DUCKDB}/answers.jsonl"), DUCKDB, "t"),
    ]
    .concat();
    let run = |(tables, sql): &(Vec<Table>, String)| {
        compare(tables, sql).map_err(|why| format!("{sql}\n    of {tables:?}\n    {why}"))
    };
    let ended: Vec<Result<bool, String>> = std::thread::scope(|scope| {
        let workers: Vec<_> = (cases.chunks(cases.len().div_ceil(4)))
            .map(|cases| scope.spawn(move || cases.iter().map(run).collect::<Vec<_>>()))
            .collect();
        (workers.into_iter())
            .flat_map(|worker| worker.join().unwrap())
            .collect()
    });
    let same = ended.iter().filter(|ended| **ended == Ok(true)).count();
    println!("{same} of {} queries answered", ended.len());
    let wrong: Vec<String> = ended.into_iter().filter_map(Result::err).collect();
    assert!(wrong.is_empty(), "{}:\n{}", wrong.len(), wrong.join("\n"));
    assert!(same > cases.len() / 2, "most queries have an answer");
}

/// A column's type is its query's and its file's, whatever its values: a sum of integers is a
/// decimal that has room for any, and a column that its file does not call text is bytes.
#[test]
fn a_type_does_not_depend_on_the_values() {
    let first = |file: &str, sql: &str| {
        let (schema, _) = answer(open(file, sql).unwrap()).unwrap();
        schema.field(0).data_type().clone()
    };
    let tiny = "tests/fixtures/features/tiny.parquet";
    for sum in ["SUM(id)", "SUM(id * 9000000000000000000)"] {
        let sql = format!("SELECT {sum} AS s FROM hits WHERE id < 1");
        assert_eq!(first(tiny, &sql), DataType::Decimal128(38, 0));
    }
    let blob = format!("{DUCKDB}/parquet-testing/blob.parquet");
    assert_eq!(first(&blob, "SELECT blobs FROM t"), DataType::Binary);
}

/// A DECIMAL is of the scale its plan computes it in, the average of one a double, and a
/// subquery's DATE a date, of joined tables too.
#[test]
fn a_type_is_what_the_plan_computes() {
    let file = |name: &str| format!("tests/fixtures/features/{name}.parquet");
    let tables = [
        table("people", [file("people")]),
        table("visits", [file("visits_1"), file("visits_2")]),
    ];
    let types = |select: &str| {
        let sql = format!("SELECT {select} FROM visits v JOIN people p ON v.person = p.id");
        let (schema, _) = answer(query(tables.to_vec(), &sql).unwrap()).unwrap();
        let types = schema
            .fields()
            .iter()
            .map(|field| field.data_type().clone());
        types.collect::<Vec<_>>()
    };
    assert_eq!(
        types("price, price * 0.5 AS half, (SELECT MAX(day) FROM visits) AS last"),
        [
            DataType::Decimal128(10, 2),
            DataType::Decimal128(19, 3),
            DataType::Date32
        ]
    );
    assert_eq!(
        types("SUM(price) AS s, AVG(price) AS a"),
        [DataType::Decimal128(38, 2), DataType::Float64]
    );
}

/// A DATE or a TIMESTAMP the query computes is one in its record batches, of rows as of a
/// window's, and has its JSON's values.
#[test]
fn a_computed_date_or_timestamp_is_one() {
    let tables = [table("t", ["tests/fixtures/types/duckdb_types.parquet"])];
    let sql = "SELECT i, CAST(ts_ms AS DATE) AS x, DATE_TRUNC('month', ts_ms) AS y, \
               MAX(CAST(ts AS DATE)) OVER (PARTITION BY bo) AS z FROM t";
    let (schema, _) = answer(query(tables.to_vec(), sql).unwrap()).unwrap();
    let types: Vec<_> = (schema.fields().iter())
        .map(|field| field.data_type().clone())
        .collect();
    assert_eq!(
        types,
        [
            DataType::Int64,
            DataType::Date32,
            DataType::Timestamp(ArrowUnit::Millisecond, None),
            DataType::Date32
        ]
    );
    assert_eq!(compare(&tables, sql), Ok(true));
}

/// Each run of a query planned once is of its own time, and not of the plan's.
#[test]
fn a_kept_plan_reads_the_clock_as_it_runs() {
    let orders = "tests/fixtures/features/orders.parquet";
    let sql = "SELECT NOW() AS at FROM t LIMIT 1";
    let planned = Arc::new(open(orders, sql).unwrap().planned(Threads::new(1)).unwrap());
    let run = || {
        let rows = planned_batches(planned.clone(), Threads::new(1), Arc::default()).unwrap();
        let rows: Vec<_> = rows.map(Result::unwrap).collect();
        rows[0]
            .column(0)
            .as_primitive::<TimestampMicrosecondType>()
            .value(0)
    };
    let first = run();
    std::thread::sleep(Duration::from_millis(2));
    assert!(first < run());
}

/// A CSV file of each type that one has, and a NULL of each.
const TRIPS: &str = r#"person,fare,shared,day,at,note
1,12.5,true,2024-03-01,2024-03-01 08:15:00,"to ""The Shard"", quickly"
2,-7,false,1969-12-31,1969-12-31 23:59:59.25,Zürich
,,,,,
40,1e3,true,2024-02-29,2024-02-29 00:00:00,"two
lines"
"#;

/// Its rows, none of them, and those that a row of a Parquet file joins.
#[test]
fn a_csv_files_answers_are_their_json_too() {
    let file = TempPath::new("trips.csv");
    std::fs::write(&file, TRIPS).unwrap();
    let tables = [
        table("trips", [&file]),
        table("people", ["tests/fixtures/features/people.parquet"]),
    ];
    let joined = "SELECT person, fare, shared, t.day, at, note, name, score, p.day AS born
                  FROM trips t JOIN people p ON t.person = p.id";
    for (sql, rows) in [
        ("SELECT * FROM trips", 4),
        ("SELECT * FROM trips WHERE person > 40", 0),
        (joined, 2),
    ] {
        let (schema, batches) = answer(query(tables.to_vec(), sql).unwrap()).unwrap();
        assert_eq!(compare(&tables, sql), Ok(true), "{sql}");
        let given: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(given, rows, "{sql}");
        let types: Vec<&DataType> = (schema.fields().iter())
            .map(|field| field.data_type())
            .collect();
        let expected = [
            DataType::Int64,
            DataType::Float64,
            DataType::Boolean,
            DataType::Date32,
            DataType::Timestamp(ArrowUnit::Microsecond, None),
            DataType::Utf8,
        ];
        assert_eq!(types[..6], expected.each_ref(), "{sql}");
    }
}

/// Text that is not, in a column that its file calls so, ends the answer by the column's name.
#[test]
fn text_that_is_not_utf8_is_refused_by_its_columns_name() {
    let file = format!("{DUCKDB}/parquet-testing/invalid_utf8_dba.parquet");
    let refused = answer(open(file, "SELECT * FROM t").unwrap()).unwrap_err();
    assert_eq!(refused.class(), ErrorClass::BadInput);
    assert_eq!(
        refused.as_str(),
        "column X1: it holds text that is not UTF-8"
    );
}

/// `query`'s answer through [`Query::arrow_stream`], read by Arrow's own reader of C streams.
fn streamed(query: Query) -> RecordBatchStreamReader {
    let mut stream = query.arrow_stream(Threads::new(1), Arc::default()).unwrap();
    // SAFETY: both are the interface's `ArrowArrayStream`, and this one is live.
    unsafe { RecordBatchStreamReader::from_raw((&raw mut stream).cast()) }.unwrap()
}

/// Arrow's C stream interface gives the same schema and rows, whether WCOL makes the stream or
/// the `arrow` crates do of its record batches.
#[test]
fn an_answer_goes_through_the_c_stream_interface() {
    let blob = format!("{DUCKDB}/parquet-testing/blob.parquet");
    for (file, sql) in [
        (
            "tests/fixtures/features/types.parquet",
            "SELECT id, ts, dec, uu FROM hits",
        ),
        (
            "tests/fixtures/types/duckdb_types.parquet",
            "SELECT i, bo, ts, ts_ms, CAST(ts AS DATE) AS day, i / 2 AS half FROM t",
        ),
        (&blob, "SELECT * FROM t"),
        (
            HITS,
            "SELECT URL, EventTime, RegionID FROM hits WHERE URL <> ''",
        ),
    ] {
        let (schema, batches) = answer(open(file, sql).unwrap()).unwrap();
        let theirs = self::batches(open(file, sql).unwrap()).unwrap();
        let theirs = FFI_ArrowArrayStream::new(Box::new(theirs));
        let theirs = RecordBatchStreamReader::try_new(theirs).unwrap();
        for read in [streamed(open(file, sql).unwrap()), theirs] {
            assert_eq!(read.schema(), schema, "{sql}");
            assert_eq!(
                read.collect::<Result<Vec<_>, _>>().unwrap(),
                batches,
                "{sql}"
            );
        }
    }
}

/// A stream's reader is told why the query failed, and one that stops early leaves nothing.
#[test]
fn a_c_stream_ends_with_its_querys_error_or_early() {
    let file = format!("{DUCKDB}/parquet-testing/invalid_utf8_dba.parquet");
    let mut read = streamed(open(file, "SELECT * FROM t").unwrap());
    let why = read.find_map(Result::err).unwrap().to_string();
    assert!(
        why.contains("column X1: it holds text that is not UTF-8"),
        "{why}"
    );

    let mut read = streamed(open(HITS, "SELECT URL FROM hits").unwrap());
    let first = read.next().unwrap().unwrap();
    drop(read);
    // A batch outlives its stream.
    assert!(first.num_rows() > 0 && first.column(0).to_data().validate_full().is_ok());

    let unread = open(HITS, "SELECT URL FROM hits").unwrap();
    drop(
        unread
            .arrow_stream(Threads::new(2), Arc::default())
            .unwrap(),
    );
}

#[test]
fn a_query_that_cannot_run_is_refused_before_its_answer() {
    let refused = batches(open(HITS, "SELECT Nothing FROM hits").unwrap()).err();
    assert_eq!(refused.unwrap().class(), ErrorClass::BadInput);
}

/// Scans send their rows in frames of 64 KiB, which fill batches of at most 65,536 rows or
/// 4 MiB: only a scan's last is much smaller.
#[test]
fn rows_come_in_large_batches() {
    const ROWS: usize = 65_536;
    const MIB: usize = 1 << 20;
    const FILES: usize = 2;
    for columns in ["CounterID, EventTime", "URL, Title, Referer"] {
        let sql = format!("SELECT {columns} FROM hits");
        let (_, batches) =
            answer(query(vec![table("hits", [HITS; FILES])], &sql).unwrap()).unwrap();
        let sizes: Vec<(usize, usize)> = (batches.iter())
            .map(|batch| (batch.num_rows(), batch.get_array_memory_size()))
            .collect();
        assert_eq!(
            sizes.iter().map(|size| size.0).sum::<usize>(),
            FILES * 500_000
        );
        assert!(
            sizes.iter().all(|size| size.0 <= ROWS && size.1 < 5 * MIB),
            "{columns}: {sizes:?}"
        );
        let small = |size: &&(usize, usize)| size.0 < ROWS / 2 && size.1 < 2 * MIB;
        // The first, which tells the schema, and each scan's last.
        let most = 1 + LIMITS.scans as usize * FILES;
        assert!(
            sizes.iter().filter(small).count() <= most,
            "{columns}: {sizes:?}"
        );
        assert!(sizes.len() > most, "{columns}: {sizes:?}");
    }
}

/// Set from another thread, its flag ends a query that has given no rows yet.
/// A reader that waits only so long misses nothing: neither a batch, nor the end, nor why it came.
#[test]
fn a_timed_wait_gives_what_an_untimed_one_does() {
    let sql = "SELECT URL, COUNT(*) AS n FROM hits GROUP BY URL ORDER BY n DESC, URL";
    let mut timed = batches(open(HITS, sql).unwrap()).unwrap();
    let (mut read, mut waits) = (Vec::new(), 0);
    let ended = loop {
        match timed.next_within(Duration::from_micros(50)) {
            Poll::Ready(Some(batch)) => read.push(batch.unwrap()),
            Poll::Ready(None) => break timed.next_within(Duration::ZERO),
            Poll::Pending => waits += 1,
        }
    };
    assert!(matches!(ended, Poll::Ready(None)));
    assert!(waits > 0);
    assert_eq!(read, answer(open(HITS, sql).unwrap()).unwrap().1);
}

#[test]
fn a_cancelled_query_ends_with_an_error() {
    let query = open(HITS, "SELECT URL, COUNT(*) AS c FROM hits GROUP BY URL").unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let mut answer = record_batches(query, Threads::new(2), Arc::clone(&stop)).unwrap();
    std::thread::spawn(move || stop.store(true, Ordering::Relaxed))
        .join()
        .unwrap();
    let why = answer.find_map(Result::err).map(failure).unwrap();
    assert_eq!(why.class(), ErrorClass::Retryable);
    assert!(answer.next().is_none());
}
