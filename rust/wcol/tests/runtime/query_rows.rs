//! [`Query::rows`]: over the feature matrix's queries, an answer's rows are its JSON's, printed as
//! their columns' types say, and each column holds what its type, given before the first row, says
//! it does.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

use serde::Deserialize;
use serde_json::Value;
use wcol::query::{Answer, Batch, Column, Limits, Query, Table, Tables};
use wcol::run_native::{Executor, Threads};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::{holds_null, Entry, FloatVec, OwnedColumn};
use wcol_exec::tasks::finalise::json::{write_value, Print};
use wcol_exec::transport::stream_pool::MAX_STREAM_INPUT_PORTS;
use wcol_plan::plan::ResultType;

/// One, so that of rows that tie, a query's two runs keep the same.
const THREADS: usize = 1;
const LIMITS: Limits = Limits {
    scans: 2,
    memory: 1 << 30,
};
const HITS: &str = "data/hits_subset_500k.parquet";
const DECIMALS: &str = "tests/fixtures/features/decimals.parquet";

fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}

/// Table `name` of `files` under the repository's root.
fn table(name: &str, files: &[&str]) -> Table {
    Table {
        name: name.into(),
        files: files.iter().map(|file| root().join(file)).collect(),
        types: Vec::new(),
        uncut: false,
    }
}

/// `sql` over `tables`.
fn query(tables: Vec<Table>, sql: &str) -> WcolResult<Query> {
    Ok(Query {
        tables: Arc::new(Tables::open(tables)?),
        sql: sql.into(),
        limits: LIMITS,
    })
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
    let (mut columns, mut rows, mut odd) = (Vec::new(), Vec::new(), None);
    query.rows(Threads::new(THREADS), &AtomicBool::new(false), |answer| {
        match answer {
            Answer::Columns(named) => columns = named,
            Answer::Rows(batch) => {
                rows.extend((0..batch.rows).map(|row| printed(&columns, &batch, row)));
                let found = misfit(&columns, &batch);
                odd = odd.take().or(found);
            }
        }
        Ok(())
    })?;
    Ok((columns, rows, odd))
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
    let (nulls, entry) = match column {
        OwnedColumn::I64 { values, nulls, .. } => {
            let value = values.view().iter().nth(row).unwrap();
            (nulls, Entry::Int(value))
        }
        OwnedColumn::F64 { values, nulls, .. } => {
            let value = match values {
                FloatVec::F64(values) => values[row],
                FloatVec::F32(values) => values[row].into(),
            };
            (nulls, Entry::Float(value))
        }
        OwnedColumn::Utf8 {
            offsets,
            bytes,
            nulls,
            ..
        } => {
            let span = offsets[row] as usize..offsets[row + 1] as usize;
            (nulls, Entry::Bytes(&bytes[span]))
        }
        OwnedColumn::DictId { .. } => panic!("a dictionary's ids"),
    };
    (nulls[row] != 0).then_some(entry)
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
    match column {
        OwnedColumn::I64 { values, nulls, .. } => {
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
            let mut held = nulls.iter().zip(values.view().iter());
            nulls.len() == rows
                && held.all(|(valid, value)| *valid == 0 || (least..=most).contains(&value))
        }
        OwnedColumn::F64 { nulls, .. } => {
            matches!(ty, ResultType::Float32 | ResultType::Float64) && nulls.len() == rows
        }
        OwnedColumn::Utf8 { offsets, nulls, .. } => {
            let text = match ty {
                ResultType::Text
                | ResultType::Bytes
                | ResultType::IntegerSum
                | ResultType::Decimal { .. } => true,
                ResultType::Uuid => {
                    holds_null(nulls) || offsets.windows(2).all(|w| w[1] - w[0] == 16)
                }
                _ => false,
            };
            text && nulls.len() == rows && offsets.len() == rows + 1
        }
        OwnedColumn::DictId { .. } => false,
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
    let names: Vec<&str> = columns.iter().map(|column| column.name.as_str()).collect();
    if json["columns"] != Value::from(names) {
        return Wrong(format!("columns {}, and {columns:?}", json["columns"]));
    }
    let [printed, rows] = [json["rows"].as_array().unwrap().clone(), rows].map(sorted);
    if printed == rows {
        return Same;
    }
    let apart = printed.iter().zip(&rows).find(|(json, row)| json != row);
    let (count, rows) = (rows.len(), printed.len());
    Wrong(format!(
        "{count} rows, {rows} in the JSON: {apart:?} of {columns:?}"
    ))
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

/// Its digits are not known where only a double holds it, as the message says.
#[test]
fn a_subquerys_decimal_past_64_bits_is_refused_but_as_a_double() {
    let past = "NULLIF(id, 1) + (SELECT SUM(big) * 1.00001 FROM hits)";
    let refused = rows(&open(DECIMALS, &format!("SELECT {past} FROM hits")).unwrap());
    assert_eq!(refused.unwrap_err().class(), ErrorClass::Refused);
    let double = format!("SELECT CAST({past} AS DOUBLE) AS v FROM hits");
    assert_eq!(rows(&open(DECIMALS, &double).unwrap()).unwrap().2, None);
}

const EVERY_ROW: &str = "SELECT WatchID, URL FROM hits";

/// A run ends with an error, not a short answer, once its caller sets the flag.
#[test]
fn a_stopped_query_ends_with_an_error() {
    let query = open(HITS, EVERY_ROW).unwrap();
    let (stop, mut taken) = (AtomicBool::new(false), 0);
    let ran = query.rows(Threads::new(THREADS), &stop, |answer| {
        taken += usize::from(matches!(answer, Answer::Rows(_)));
        stop.fetch_or(taken == 2, Ordering::Relaxed);
        Ok(())
    });
    assert_eq!(ran.unwrap_err().class(), ErrorClass::Retryable);
    assert!(taken < 10, "{taken} batches after the stop");
}

/// What the caller's own failure says reaches it whole, with its class.
#[test]
fn a_reader_that_fails_ends_the_query_with_its_own_error() {
    let query = open(HITS, EVERY_ROW).unwrap();
    let why = WcolError::new(ErrorClass::Refused, "no more of these");
    let ran = query.rows(
        Threads::new(THREADS),
        &AtomicBool::new(false),
        |answer| match answer {
            Answer::Columns(_) => Ok(()),
            Answer::Rows(_) => Err(why.clone()),
        },
    );
    assert_eq!(ran.unwrap_err(), why);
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
