//! The library's sessions (`docs/arrow.md`): several queries at once, a query cancelled or its
//! answer dropped, and record batches queried and let go.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use wcol::session::Session;
use wcol_data::error::ErrorClass;

fn hits() -> Session {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let session = Session::parquet("hits", root.join("data/hits_subset_500k.parquet"));
    session.unwrap().threads(2)
}

fn answer(session: &Session, sql: &str) -> Vec<RecordBatch> {
    let batches = session.query(sql).unwrap();
    batches.collect::<Result<_, _>>().unwrap()
}

/// 100,000 rows: `n` counts them, and `t` is NULL in every third and else its last digit.
fn numbers() -> (SchemaRef, Vec<RecordBatch>, Int64Array) {
    let n = Int64Array::from_iter_values(0..100_000);
    let t = |n: i64| (n % 3 != 0).then(|| (n % 10).to_string());
    let t: StringArray = (0..100_000).map(t).collect();
    let schema = Arc::new(Schema::new(vec![
        Field::new("n", DataType::Int64, false),
        Field::new("t", DataType::Utf8, true),
    ]));
    let columns: Vec<ArrayRef> = vec![Arc::new(n.clone()), Arc::new(t)];
    let batch = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
    (schema, vec![batch], n)
}

#[test]
fn queries_run_at_once_over_one_session() {
    let session = hits();
    let queries = [
        "SELECT COUNT(*) AS c FROM hits WHERE CounterID = 38",
        "SELECT RegionID, COUNT(*) AS c FROM hits GROUP BY RegionID ORDER BY c DESC, RegionID LIMIT 9",
        "SELECT SearchPhrase, COUNT(*) AS c FROM hits GROUP BY 1 ORDER BY c DESC, 1 LIMIT 5",
        "SELECT WatchID, URL FROM hits ORDER BY WatchID LIMIT 7",
    ];
    let alone = queries.map(|sql| answer(&session, sql));
    std::thread::scope(|scope| {
        for _ in 0..3 {
            for (sql, alone) in queries.iter().zip(&alone) {
                let session = &session;
                scope.spawn(move || assert_eq!(&answer(session, sql), alone, "{sql}"));
            }
        }
    });
}

/// Rows read late, by a pick that finds none: the answer's columns are the file's all the same.
#[test]
fn an_empty_late_read_has_its_columns() {
    let sql = "SELECT * FROM hits WHERE CounterID = -1 ORDER BY EventTime LIMIT 5";
    let answer = hits().query(sql).unwrap();
    let schema = Arc::clone(answer.schema());
    assert_eq!(
        *schema.field_with_name("URL").unwrap().data_type(),
        DataType::Utf8
    );
    let rows: usize = answer.map(|batch| batch.unwrap().num_rows()).sum();
    assert_eq!(rows, 0);
}

#[test]
fn a_cancelled_query_ends_with_an_error() {
    let mut answer = hits()
        .query("SELECT URL, Title, COUNT(*) AS c FROM hits GROUP BY URL, Title")
        .unwrap();
    let cancel = answer.canceller();
    std::thread::spawn(move || cancel.cancel()).join().unwrap();
    let why = answer.find_map(Result::err).unwrap();
    assert!(why.to_string().contains("cancelled"), "{why}");
    assert!(answer.next().is_none());
}

#[test]
fn a_query_that_cannot_run_is_refused_as_it_is_asked() {
    let class = |sql: &str| hits().query(sql).err().map(|why| why.class());
    assert_eq!(
        class("SELECT Nothing FROM hits"),
        Some(ErrorClass::BadInput)
    );
    let small = hits().memory(1 << 20);
    let refused = small.query("SELECT URL FROM hits ORDER BY URL");
    let refused = refused.and_then(|mut rows| rows.next().unwrap());
    assert_eq!(
        refused.err().map(|why| why.class()),
        Some(ErrorClass::Refused)
    );
}

/// A query reads the caller's batches where they lie, and lets go of them once its answer and
/// its session are gone, read to its end or not.
#[test]
fn record_batches_are_read_in_place_and_let_go() {
    let (schema, batches, n) = numbers();
    let holders = || n.values().inner().strong_count();
    let before = holders();
    let session = Session::arrow("t", &schema, &batches).unwrap().threads(2);
    assert!(holders() > before);
    let sums = answer(
        &session,
        "SELECT t, SUM(n) AS s FROM t GROUP BY t ORDER BY t",
    );
    assert_eq!(sums[0].num_rows(), 11);
    // Of 0, 3, 6 .. 99,999, whose `t` is NULL.
    let nulls = sums[0].column(1).as_primitive::<Int64Type>().value(10);
    assert_eq!(nulls, (0..100_000).step_by(3).sum::<i64>());

    let mut rows = session.query("SELECT n, t FROM t WHERE n >= 10").unwrap();
    assert_eq!(rows.next().unwrap().unwrap().num_columns(), 2);
    drop((rows, session));
    let waited = Instant::now();
    while holders() > before {
        assert!(waited.elapsed() < Duration::from_secs(10), "still held");
        std::thread::sleep(Duration::from_millis(1));
    }
}
