//! [`Query::rows`]: over the feature matrix's queries, an answer's rows are its JSON's, printed as
//! their columns' types say, and each column holds what its type, given before the first row, says
//! it does.

#[path = "../common/temp.rs"]
mod temp;

use std::collections::BTreeMap;
use std::fs::File;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use serde::Deserialize;
use serde_json::Value;
use temp::TempPath;
use wcol::native_job::footer;
use wcol::query::{Batch, Column, Limits, Planned, Query, Table, Tables};
use wcol_data::catalog::{Logical, PhysicalType};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::{holds_null, DictEntries, Entry, FloatVec, OwnedColumn, OwnedData, OwnedWcolBatch};
use wcol_exec::program::result_columns::Print;
use wcol_exec::tasks::finalise::json::write_value;
use wcol_exec::transport::ports::MAX_STREAM_INPUT_PORTS;
use wcol_host::run_native::{Executor, Order, Threads};
use wcol_parquet::{ParquetEncode, ParquetEncodeConfig, ParquetSinkColumn};
use wcol_plan::plan::job::JobTime;
use wcol_plan::plan::ResultType;

/// One, so that of rows that tie, a query's two runs keep the same.
const THREADS: usize = 1;
const LIMITS: Limits = Limits::new(2, 1 << 30);
const HITS: &str = "data/hits_subset_500k.parquet";
const ORDERS: &str = "tests/fixtures/features/orders.parquet";
const DECIMALS: &str = "tests/fixtures/features/decimals.parquet";
const BIGINTS: &str = "tests/fixtures/limits/duckdb_limits.parquet";
/// Two hundred rows of hits, every column in dictionary ids, no page compressed.
const UNCOMPRESSED: &str = "tests/fixtures/features/codec_uncompressed.parquet";

fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}

/// Table `name` of `files` under the repository's root.
fn table(name: &str, files: &[&str]) -> Table {
    Table::new(name, files.iter().map(|file| root().join(file)).collect())
}

/// `sql` over `tables`.
fn query(tables: Vec<Table>, sql: &str) -> WcolResult<Query> {
    Ok(Query::new(Arc::new(Tables::open(tables)?), sql, LIMITS))
}

/// `sql` over table `hits`, one file.
fn open(file: &str, sql: &str) -> WcolResult<Query> {
    query(vec![table("hits", &[file])], sql)
}

fn json(query: &Query) -> WcolResult<Value> {
    let ran = query.json(0, Executor::Threads(Threads::new(THREADS)))?;
    Ok(serde_json::from_str(&ran.json).unwrap())
}

/// A line of `cases.jsonl`.
#[derive(Deserialize)]
struct Asked {
    id: String,
    sql: String,
    /// The one file of table `hits`, where `tables` names none.
    #[serde(default)]
    file: String,
    #[serde(default)]
    tables: BTreeMap<String, Vec<String>>,
}

impl Asked {
    fn open(&self) -> WcolResult<Query> {
        if self.tables.is_empty() {
            return open(&self.file, &self.sql);
        }
        let named = |(name, files): (&String, &Vec<String>)| {
            table(name, &files.iter().map(String::as_str).collect::<Vec<_>>())
        };
        query(self.tables.iter().map(named).collect(), &self.sql)
    }
}

/// Every query of the feature matrix over small files. `nodejs/test` has those over `hits`.
fn queries() -> Vec<Asked> {
    let cases = root().join("tests/fixtures/features/cases.jsonl");
    let cases = std::fs::read_to_string(cases).unwrap();
    let cases = cases
        .lines()
        .map(|line| serde_json::from_str(line).unwrap());
    cases.filter(|case: &Asked| case.file != HITS).collect()
}

/// The answer to `query`: its columns, its rows as the JSON has them, and a batch column that is
/// not of its type, if any.
fn rows(query: &Query) -> WcolResult<(Vec<Column>, Vec<Value>, Option<String>)> {
    rows_on(THREADS, query)
}

/// [`rows`], on `threads`.
fn rows_on(threads: usize, query: &Query) -> WcolResult<(Vec<Column>, Vec<Value>, Option<String>)> {
    let (columns, taken) = (OnceLock::new(), Mutex::new((Vec::new(), None)));
    query.rows(Threads::new(threads), &AtomicBool::new(false), |named| {
        let columns = columns.get_or_init(|| named);
        Ok(|batch: Batch| {
            let (rows, odd) = &mut *taken.lock().unwrap();
            rows.extend((0..batch.rows).map(|row| printed(columns, &batch, row)));
            let found = misfit(columns, &batch);
            *odd = odd.take().or(found);
            Ok(())
        })
    })?;
    let (rows, odd) = taken.into_inner().unwrap();
    Ok((columns.into_inner().unwrap(), rows, odd))
}

/// The rows of the answer to `planned`, as [`rows`] has them.
fn planned_rows(planned: &Arc<Planned>) -> WcolResult<Vec<Value>> {
    let batches =
        Arc::clone(planned).answer(Threads::new(THREADS), Arc::default(), |_, batch| Ok(batch))?;
    let columns = batches.columns().to_vec();
    let mut rows = Vec::new();
    for batch in batches {
        let batch = batch?;
        rows.extend((0..batch.rows).map(|row| printed(&columns, &batch, row)));
    }
    Ok(rows)
}

/// Row `row` of `batch`, each value printed as its column's type says.
fn printed(columns: &[Column], batch: &Batch, row: usize) -> Value {
    let value = |(column, values): (&Column, &OwnedColumn)| {
        let mut text = String::new();
        match entry(values, row) {
            Some(entry) => write_value(&mut text, entry, column.ty.print()).unwrap(),
            None => return Value::Null,
        }
        serde_json::from_str(&text).unwrap()
    };
    columns.iter().zip(&batch.columns).map(value).collect()
}

fn entry(column: &OwnedColumn, row: usize) -> Option<Entry<'_>> {
    let entry = match &column.data {
        OwnedData::I64(values) => Entry::Int(values.view().get(row)),
        OwnedData::F64(FloatVec::F64(values)) => Entry::Float(values[row]),
        OwnedData::F64(FloatVec::F32(values)) => Entry::Float(values[row].into()),
        OwnedData::Utf8 { offsets, bytes } => {
            Entry::Bytes(&bytes[offsets[row] as usize..offsets[row + 1] as usize])
        }
        OwnedData::DictId { .. } => panic!("a dictionary's ids"),
    };
    (column.present[row] != 0).then_some(entry)
}

fn misfit(columns: &[Column], batch: &Batch) -> Option<String> {
    if columns.len() != batch.columns.len() {
        return Some(format!(
            "{} columns of {}",
            batch.columns.len(),
            columns.len()
        ));
    }
    (columns.iter().zip(&batch.columns))
        .find(|(column, values)| !fits(column.ty, values, batch.rows))
        .map(|(column, _)| format!("{column:?}"))
}

/// Whether `rows` values are of `ty`.
fn fits(ty: ResultType, column: &OwnedColumn, rows: usize) -> bool {
    let present = &column.present;
    match &column.data {
        OwnedData::I64(values) => {
            let (least, most) = match ty {
                ResultType::Boolean => (0, 1),
                ResultType::Int32 | ResultType::Date => (i32::MIN.into(), i32::MAX.into()),
                ResultType::Int53 => (-(1 << 53), 1 << 53),
                ResultType::Int64
                | ResultType::IntegerSum
                | ResultType::Decimal { .. }
                | ResultType::Time { .. }
                | ResultType::Timestamp { .. } => (i64::MIN, i64::MAX),
                // Only where no row has a value.
                _ => (1, 0),
            };
            let mut held = present.iter().zip(values.view().iter());
            present.len() == rows
                && held.all(|(valid, value)| *valid == 0 || (least..=most).contains(&value))
        }
        OwnedData::F64(_) => {
            matches!(ty, ResultType::Float32 | ResultType::Float64) && present.len() == rows
        }
        OwnedData::Utf8 { offsets, .. } => {
            let text = match ty {
                ResultType::Text
                | ResultType::Bytes
                | ResultType::IntegerSum
                | ResultType::Decimal { .. } => true,
                ResultType::Uuid => {
                    holds_null(present) || offsets.windows(2).all(|w| w[1] - w[0] == 16)
                }
                _ => false,
            };
            text && present.len() == rows && offsets.len() == rows + 1
        }
        OwnedData::DictId { .. } => false,
    }
}

/// How a query ended.
#[derive(PartialEq)]
enum Ended {
    Same,
    /// Both ways, with an error of one class.
    Refused,
    /// Its rows are not its JSON's, or not of their types.
    Wrong(String),
}
use Ended::{Refused, Same, Wrong};

fn run(asked: &Asked) -> Ended {
    let Ok(query) = asked.open() else {
        return Refused;
    };
    let (json, (columns, rows, odd)) = match (json(&query), rows(&query)) {
        (Ok(json), Ok(rows)) => (json, rows),
        (Err(json), Err(rows)) if json.class() == rows.class() => return Refused,
        (json, rows) => return Wrong(format!("JSON {:?}, rows {:?}", json.err(), rows.err())),
    };
    if let Some(odd) = odd {
        return Wrong(format!("a value that is not of {odd}"));
    }
    let planned = match query.planned(Threads::new(2)) {
        Ok(planned) => Arc::new(planned),
        Err(why) => return Wrong(format!("not planned: {why}")),
    };
    match planned.columns() {
        None => {} // A subquery runs first.
        Some(planned) if planned == columns => {}
        planned => return Wrong(format!("{columns:?}, planned as {planned:?}")),
    }
    let names: Vec<&str> = columns.iter().map(|column| column.name.as_str()).collect();
    if json["columns"] != Value::from(names) {
        return Wrong(format!("columns {}, and {columns:?}", json["columns"]));
    }
    let [printed, rows] = [json["rows"].as_array().unwrap().clone(), rows].map(sorted);
    // Twice, as a run takes nothing of the plan.
    for _ in 0..2 {
        match planned_rows(&planned).map(sorted) {
            Ok(again) if again.len() == rows.len() => {
                if let Some(apart) = again.iter().zip(&rows).find(|(a, b)| !same_row(a, b)) {
                    return Wrong(format!("from its plan: {apart:?}"));
                }
            }
            again => return Wrong(format!("from its plan: {again:?}")),
        }
    }
    let apart = printed.iter().zip(&rows).find(|(a, b)| !same_row(a, b));
    if apart.is_none() && printed.len() == rows.len() {
        return Same;
    }
    let (count, rows) = (rows.len(), printed.len());
    Wrong(format!(
        "{count} rows, {rows} in the JSON: {apart:?} of {columns:?}"
    ))
}

/// Whether two runs' rows are one row: value for value, but that a fraction folded from several
/// scans is rounded in the order they end, which reads decide, and may differ in its last digits.
fn same_row(a: &Value, b: &Value) -> bool {
    let (a, b) = (a.as_array().unwrap(), b.as_array().unwrap());
    let same = |(a, b): (&Value, &Value)| match (a, b) {
        (Value::Number(x), Value::Number(y)) if x.is_f64() && y.is_f64() => {
            let (x, y) = (x.as_f64().unwrap(), y.as_f64().unwrap());
            (x - y).abs() <= 1e-12 * x.abs().max(y.abs())
        }
        _ => a == b,
    };
    a.len() == b.len() && a.iter().zip(b).all(same)
}

/// Two runs may give the rows of a query without ORDER BY in two orders.
fn sorted(mut rows: Vec<Value>) -> Vec<Value> {
    rows.sort_by_cached_key(Value::to_string);
    rows
}

#[test]
fn every_answers_rows_are_its_jsons_and_of_their_declared_types() {
    let queries = queries();
    let next = AtomicUsize::new(0);
    let work = || {
        let mut ended = Vec::new();
        while let Some(query) = queries.get(next.fetch_add(1, Ordering::Relaxed)) {
            ended.push((query, run(query)));
        }
        ended
    };
    let ended: Vec<(&Asked, Ended)> = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..4).map(|_| scope.spawn(work)).collect();
        (workers.into_iter())
            .flat_map(|worker| worker.join().unwrap())
            .collect()
    });
    let wrong: Vec<String> = (ended.iter())
        .filter_map(|(query, ended)| match ended {
            Wrong(why) => Some(format!("{} {}\n    {why}", query.id, query.sql)),
            Same | Refused => None,
        })
        .collect();
    let same = ended.iter().filter(|(_, ended)| *ended == Same).count();
    println!("{same} of {} queries answered", queries.len());
    assert!(wrong.is_empty(), "{}:\n{}", wrong.len(), wrong.join("\n"));
    assert!(same > queries.len() / 2, "most queries have an answer");
}

/// A subquery without a row is a NULL of no type to the plan: what is beside it is of the column's
/// type still.
#[test]
fn a_value_beside_an_empty_subquery_is_of_its_columns_type() {
    for (value, print) in [
        ("MIN(m)", Print::Decimal { scale: 2 }),
        ("MIN(x)", Print::Plain),
    ] {
        let none = format!("SELECT {value} FROM hits WHERE id < 0");
        let sql = format!("SELECT COALESCE(id, ({none})) AS v FROM hits WHERE id = 7");
        let (columns, rows, odd) = rows(&open(DECIMALS, &sql).unwrap()).unwrap();
        assert_eq!((columns[0].ty.print(), odd), (print, None), "{sql}");
        assert_eq!(rows[0][0].as_f64(), Some(7.0), "{sql}");
    }
}

/// An answer's columns are of one type whether a subquery of it has a value, has NULL or has no
/// row.
#[test]
fn an_answers_types_do_not_depend_on_a_subquerys_rows() {
    let columns = "id customer status day created_at seen_at sent_ms gift amount";
    let ordered = columns.split(' ').map(|value| (ORDERS, value));
    let decimals = ["m", "r * 2", "w", "x", "FLOOR(x)", "id"].map(|value| (DECIMALS, value));
    for (file, value) in ordered.chain(decimals) {
        let greatest = format!("(SELECT MAX({value}) FROM hits WHERE id < BOUND)");
        let one = format!("(SELECT {value} FROM hits WHERE id = BOUND - 1)");
        for sql in [
            format!("SELECT id, {greatest} AS v FROM hits LIMIT 1"),
            format!("SELECT id, {one} AS v FROM hits LIMIT 1"),
            format!("SELECT id, COALESCE({greatest}, {one}) AS v FROM hits LIMIT 1"),
            format!("SELECT COUNT(*) AS n, {greatest} AS v FROM hits"),
            format!("SELECT {greatest} AS v"),
            format!("SELECT {one} AS v"),
        ] {
            let [some, none] = [2, 0].map(|bound| {
                let sql = sql.replace("BOUND", &bound.to_string());
                let (columns, _, odd) = rows(&open(file, &sql).unwrap()).unwrap();
                assert_eq!(odd, None, "{sql}");
                columns.last().unwrap().ty
            });
            assert_eq!(some, none, "{sql}");
            let boolean = some.print() == Print::Boolean;
            assert_eq!(boolean, value == "gift", "{sql}");
        }
    }
}

/// What picks a lake's files for a query reads the clock before its planning does.
#[test]
fn a_query_given_a_time_is_of_it() {
    let sql = "SELECT CURRENT_DATE::VARCHAR AS day FROM hits LIMIT 1";
    let mut query = open(ORDERS, sql).unwrap();
    query.reading.now = JobTime::of_micros(11_356 * 86_400_000_000);
    let day = serde_json::json!([["2001-02-03"]]);
    assert_eq!(json(&query).unwrap()["rows"], day);
    assert_eq!(Value::from(rows(&query).unwrap().1), day);
}

/// Its digits are not known where only a double holds it, as the message says.
#[test]
fn a_subquerys_number_past_64_bits_is_refused_but_as_a_double() {
    let decimal = "NULLIF(id, 1) + (SELECT SUM(big) * 1.00001 FROM hits)";
    let integer = "1 + (SELECT SUM(b) FROM hits WHERE b > 0)";
    for (file, past) in [(DECIMALS, decimal), (BIGINTS, integer)] {
        let refused = rows(&open(file, &format!("SELECT {past} FROM hits")).unwrap());
        assert_eq!(refused.unwrap_err().class(), ErrorClass::Refused);
        let double = format!("SELECT CAST({past} AS DOUBLE) AS v FROM hits");
        assert_eq!(rows(&open(file, &double).unwrap()).unwrap().2, None);
    }
}

/// An integer SUM past 64 bits that a subquery gives is a column of the answer by its digits.
#[test]
fn a_subquerys_sum_past_64_bits_is_a_column_by_its_digits() {
    let sum = "SELECT SUM(b) FROM hits WHERE b > 0";
    let whole = rows(&open(BIGINTS, sum).unwrap()).unwrap().1;
    for sql in [
        format!("SELECT ({sum}) AS v FROM hits LIMIT 1"),
        format!("SELECT ({sum}) AS v"),
    ] {
        let (columns, given, odd) = rows(&open(BIGINTS, &sql).unwrap()).unwrap();
        assert_eq!(
            (columns[0].ty, odd),
            (ResultType::IntegerSum, None),
            "{sql}"
        );
        assert_eq!(given, whole, "{sql}");
    }
}

/// A window's SUM of a DECIMAL is a DECIMAL too, exact past 64 bits of units, as the aggregate's
/// is. The digits are DuckDB's. Python and JavaScript read the feature matrix's answers, where a
/// DECIMAL is a double, so it is checked here.
#[test]
fn a_windows_decimal_sum_past_64_bits_is_by_its_digits() {
    let window = "SELECT SUM(ABS(big)) OVER () AS s FROM hits LIMIT 1";
    let (columns, given, odd) = rows(&open(DECIMALS, window).unwrap()).unwrap();
    assert_eq!(
        (columns[0].ty.print(), odd),
        (Print::Decimal { scale: 2 }, None)
    );
    let aggregate = open(DECIMALS, "SELECT SUM(ABS(big)) AS s FROM hits").unwrap();
    assert_eq!(given, rows(&aggregate).unwrap().1);
    let answered = json(&open(DECIMALS, window).unwrap()).unwrap();
    assert_eq!(answered["rows"][0][0], "305911659500000000.00");
}

const EVERY_ROW: &str = "SELECT WatchID, URL FROM hits";

/// A run ends with an error, not a short answer, once its caller sets the flag.
#[test]
fn a_stopped_query_ends_with_an_error() {
    let query = open(HITS, EVERY_ROW).unwrap();
    let (stop, taken) = (AtomicBool::new(false), AtomicUsize::new(0));
    let ran = query.rows(Threads::new(THREADS), &stop, |_| {
        Ok(|_| {
            let second = taken.fetch_add(1, Ordering::Relaxed) == 1;
            stop.fetch_or(second, Ordering::Relaxed);
            Ok(())
        })
    });
    assert_eq!(ran.unwrap_err().class(), ErrorClass::Retryable);
    let taken = taken.into_inner();
    assert!(taken < 10, "{taken} batches after the stop");
}

/// The one task that hands ordered rows over has room kept for two batches, whatever the threads:
/// one that waits for the reader, and one in its hands.
#[test]
fn an_unread_answer_is_made_no_further_ahead_than_its_memory_has_room_for() {
    let query = open(HITS, &format!("{EVERY_ROW} ORDER BY WatchID")).unwrap();
    let made = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&made);
    let answer = query.answer(Threads::new(16), Arc::default(), move |_, batch| {
        count.fetch_add(1, Ordering::Relaxed);
        Ok(batch)
    });
    let answer = answer.unwrap();
    while made.load(Ordering::Relaxed) < 2 {
        std::thread::yield_now();
    }
    std::thread::sleep(std::time::Duration::from_millis(500));
    assert_eq!(made.load(Ordering::Relaxed), 2);
    assert!(answer.map(Result::unwrap).count() > 2);
}

/// What the caller's own failure says reaches it whole, with its class.
#[test]
fn a_reader_that_fails_ends_the_query_with_its_own_error() {
    let query = open(HITS, EVERY_ROW).unwrap();
    let why = WcolError::new(ErrorClass::Refused, "no more of these");
    let ran = query.rows(Threads::new(THREADS), &AtomicBool::new(false), |_| {
        Ok(|_| Err(why.clone()))
    });
    assert_eq!(ran.unwrap_err(), why);
}

/// Scans that hand their rows over side by side give each of them once, whatever the threads.
#[test]
fn an_answers_rows_do_not_depend_on_its_threads() {
    let hits = || table("hits", &[HITS, HITS]);
    let cases = [
        (
            vec![hits()],
            "SELECT WatchID, URL FROM hits WHERE RegionID = 229",
        ),
        (vec![table("t", &[DECIMALS; 5])], "SELECT * FROM t"),
        (
            vec![hits(), table("one", &[HITS])],
            "SELECT hits.WatchID, one.URL FROM hits JOIN one ON hits.WatchID = one.WatchID \
             WHERE hits.RegionID = 39",
        ),
    ];
    for (tables, sql) in cases {
        let answer = |threads: usize| {
            let mut query = query(tables.clone(), sql).unwrap();
            query.limits.scans = threads as u32;
            let (_, rows, odd) = rows_on(threads, &query).unwrap();
            assert_eq!(odd, None, "{sql}");
            sorted(rows)
        };
        let one = answer(1);
        assert!(one.len() > 1, "{sql}");
        for threads in [2, 8] {
            assert!(answer(threads) == one, "{sql} on {threads} threads");
        }
    }
}

/// One scan's file is damaged: the query ends with that error, though the other scans wait for
/// a reader that takes its time.
#[test]
fn a_scan_that_fails_ends_the_ones_that_wait() {
    let mut bytes = std::fs::read(root().join(HITS)).unwrap();
    let end = bytes.len() - (1 << 20);
    bytes[1 << 20..end].fill(0xff);
    let name = format!("wcol-damaged-{}.parquet", std::process::id());
    let damaged = std::env::temp_dir().join(name);
    std::fs::write(&damaged, bytes).unwrap();
    let mut hits = table("hits", &[HITS; 3]);
    hits.files.push(damaged.clone());
    let mut query = query(vec![hits], EVERY_ROW).unwrap();
    query.limits.scans = 4;
    let ran = query.rows(Threads::new(4), &AtomicBool::new(false), |_| {
        Ok(|_| {
            std::thread::sleep(std::time::Duration::from_millis(5));
            Ok(())
        })
    });
    let error = ran.unwrap_err();
    assert_eq!(error.class(), ErrorClass::BadInput);
    // Of the four files, the one it is about.
    let named = format!("{}: task ", damaged.display());
    assert!(error.as_str().starts_with(&named), "{error}");
    std::fs::remove_file(damaged).unwrap();
}

/// A file cut short once it was open is named, of the two, and said to have changed: that is why
/// the read of it failed.
#[test]
fn a_file_cut_short_as_it_is_read_is_named() {
    let name = format!("wcol-cut-{}.parquet", std::process::id());
    let cut = std::env::temp_dir().join(name);
    std::fs::copy(root().join(HITS), &cut).unwrap();
    let mut hits = table("hits", &[HITS]);
    hits.files.push(cut.clone());
    let query = query(vec![hits], "SELECT MAX(URL) FROM hits").unwrap();
    File::options()
        .write(true)
        .open(&cut)
        .unwrap()
        .set_len(4)
        .unwrap();
    for executor in [Executor::Single(Order::Tiers), Threads::new(4).into()] {
        let error = query.json(0, executor).map(|ran| ran.json).unwrap_err();
        assert_eq!(error.class(), ErrorClass::Retryable);
        let changed = format!("{}: it changed while a query read it", cut.display());
        assert_eq!(error.as_str(), changed);
    }
    std::fs::remove_file(cut).unwrap();
}

/// A dictionary id past its dictionary's entries is the file's fault, and the scan finds it as
/// it decodes the page: the query ends with an error naming the column, on one thread and on
/// four, before a batch with such an id reaches a group's key. DuckDB ends a chunk's ids with
/// zeros, so the last byte that is not zero holds the last ids' high bits, and no dictionary
/// here has as many entries as its ids' width counts.
#[test]
fn a_dictionary_id_past_its_dictionary_ends_the_query_naming_the_column() {
    let whole = std::fs::read(root().join(UNCOMPRESSED)).unwrap();
    let plan = footer(&File::open(root().join(UNCOMPRESSED)).unwrap()).unwrap();
    let name = format!("wcol-dictionary-id-{}.parquet", std::process::id());
    let damaged = std::env::temp_dir().join(name);
    for column in ["URL", "UserID", "ResolutionWidth"] {
        let leaf = plan.leaves.iter().position(|leaf| leaf.name == column);
        let pages = plan.chunks[leaf.unwrap()].pages;
        let chunk = pages.start as usize..(pages.start + pages.len) as usize;
        let last = whole[chunk.clone()].iter().rposition(|&byte| byte != 0);
        let mut bytes = whole.clone();
        bytes[chunk.start + last.unwrap()] = 0xff;
        std::fs::write(&damaged, bytes).unwrap();
        let mut hits = table("hits", &[]);
        hits.files.push(damaged.clone());
        let sql = format!("SELECT {column}, COUNT(*) FROM hits GROUP BY {column}");
        let query = query(vec![hits], &sql).unwrap();
        let executors = [Executor::Single(Order::Tiers), Threads::new(4).into()];
        for executor in executors {
            let error = query.json(0, executor).map(|ran| ran.json).unwrap_err();
            let said =
                format!("the scan task failed: column '{column}' in row group 0, page at byte ");
            assert_eq!(error.class(), ErrorClass::BadInput, "{error}");
            assert!(error.as_str().contains(&said), "{error}");
            assert!(error.as_str().contains("it uses entry "), "{error}");
            let named = format!("{}: task ", damaged.display());
            assert!(error.as_str().starts_with(&named), "{error}");
        }
    }
    std::fs::remove_file(damaged).unwrap();
}

/// A TIME outside the day ends the query as it ends the JSON, whoever reads the rows.
#[test]
fn a_time_outside_the_day_is_refused() {
    for (file, time) in [
        (
            "invalid_time/time_neg.parquet",
            "TIME -3600000000 in MICROS",
        ),
        (
            "invalid_time/timens_h100.parquet",
            "TIME 360000000000000 in NANOS",
        ),
        ("negative-timetz.parquet", "TIME -13899000 in MILLIS"),
    ] {
        let file = format!("tests/fixtures/duckdb/parquet-testing/{file}");
        let query = open(&file, "SELECT * FROM hits").unwrap();
        let (json, rows) = (json(&query).unwrap_err(), rows(&query).unwrap_err());
        assert_eq!([json.class(), rows.class()], [ErrorClass::BadInput; 2]);
        assert_eq!(rows.as_str(), format!("{time} is not a time of day"));
        assert!(json.as_str().ends_with(rows.as_str()), "{json}");
    }
}

/// A table is all its files, more than there are scans or a task has ports included, as a side of a
/// join too. A file that is not there is named.
#[test]
fn a_table_is_all_its_files() {
    let sum = |files: &[&str]| json(&query(vec![table("t", files)], "SELECT SUM(id) FROM t")?);
    let tiny = "tests/fixtures/features/tiny.parquet";
    let total = |files: &[&str]| sum(files).unwrap()["rows"][0][0].as_u64().unwrap();
    let one = total(&[tiny]);
    let many = MAX_STREAM_INPUT_PORTS + 1;
    for files in [2, 5, many] {
        assert_eq!(total(&vec![tiny; files]), files as u64 * one);
    }
    let joined = |files| {
        let sides = vec![table("a", &vec![tiny; files]), table("b", &[tiny])];
        let sql = "SELECT COUNT(*) FROM a JOIN b ON a.id = b.id";
        json(&query(sides, sql).unwrap()).unwrap()["rows"][0][0].as_u64()
    };
    assert_eq!(joined(many), joined(1).map(|rows| rows * many as u64));
    let missing = sum(&[tiny, "none.parquet"]).unwrap_err();
    assert_eq!(missing.class(), ErrorClass::BadInput);
    assert!(missing.as_str().contains("none.parquet: "), "{missing}");
}

/// A text no frame holds is refused where a row the query keeps has it, by the scan that would
/// send it, and nowhere else: a dictionary that has one goes as its rows' values.
#[test]
fn a_dictionarys_text_too_long_to_send_is_refused_only_where_a_row_has_it() {
    let long = "x".repeat(70_000);
    let texts = ["one", "two", &long];
    let ids = Vec::from_iter((0..5_000).map(|row| if row == 777 { 2 } else { row % 2 }));
    let present = vec![1; ids.len()];
    let column = OwnedColumn::dict_id(0, ids, present, DictEntries::byte_arrays(&texts));
    let schema = ParquetSinkColumn {
        name: "s".into(),
        optional: false,
        physical: PhysicalType::ByteArray,
        type_length: 0,
        logical: Logical::String,
        field_id: None,
    };
    let mut encode =
        ParquetEncode::open_typed(vec![schema], ParquetEncodeConfig::default()).unwrap();
    let batch = OwnedWcolBatch::of_columns(vec![column]).unwrap();
    encode.push_rows(&batch).unwrap();
    encode.finish_file().unwrap();
    let mut file = Vec::new();
    encode.take_output(&mut file);
    let path = TempPath::new("long-text.parquet");
    std::fs::write(&path, file).unwrap();
    let query = |sql: &str| query(vec![table("t", &[path.to_str().unwrap()])], sql).unwrap();

    let kept = query("SELECT s FROM t WHERE length(s) < 10");
    let texts = (0..5_000)
        .filter(|row| row != &777)
        .map(|row| texts[row % 2]);
    let texts = Vec::from_iter(texts.map(|text| serde_json::json!([text])));
    assert_eq!(json(&kept).unwrap()["rows"], Value::Array(texts.clone()));
    assert_eq!(rows(&kept).unwrap().1, texts);

    let all = query("SELECT s FROM t");
    for refused in [json(&all).unwrap_err(), rows(&all).unwrap_err()] {
        assert_eq!(refused.class(), ErrorClass::Refused, "{refused}");
        let said = refused.as_str();
        assert!(
            said.contains(": a row takes 70044 bytes, more than the "),
            "{said}"
        );
        assert!(said.ends_with(" WCOL can send in one frame"), "{said}");
    }
}
