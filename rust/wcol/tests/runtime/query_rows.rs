//! [`Query::rows`]: over the feature matrix's queries, an answer's rows are as many and under the
//! same names as its JSON's, and each column holds what its type, given before the first row,
//! says it does. `nodejs/test` compares the values.

use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use serde_json::{Map, Value};
use wcol::query::{Answer, Batch, Column, Limits, Query, Table, MAX_FILES};
use wcol::run_native::{Executor, Threads};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::{holds_null, OwnedColumn};
use wcol_plan::plan::ResultType;

const THREADS: usize = 2;
const LIMITS: Limits = Limits {
    scans: 2,
    memory: 1 << 30,
};
const HITS: &str = "data/hits_subset_500k.parquet";

fn root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}

/// `sql` over table `hits`, `file` under the repository's root.
fn open(file: &str, sql: &str) -> WcolResult<Query> {
    let table = Table {
        name: "hits".into(),
        files: vec![root().join(file)],
        types: Map::new(),
    };
    Query::open(&table, sql, 0, LIMITS)
}

struct Asked {
    id: String,
    file: String,
    sql: String,
}

/// Every query of the feature matrix over a small file. `nodejs/test` has those over `hits`.
fn queries() -> Vec<Asked> {
    let cases = root().join("tests/fixtures/features/cases.jsonl");
    let case = |line| {
        let case: Value = serde_json::from_str(line).unwrap();
        let field = |name: &str| case[name].as_str().unwrap().to_string();
        Asked {
            id: field("id"),
            file: field("file"),
            sql: field("sql"),
        }
    };
    let cases = std::fs::read_to_string(cases).unwrap();
    let cases = cases.lines().map(case);
    cases.filter(|case| case.file != HITS).collect()
}

/// The answer to `query`: its columns, how many rows it has, and a batch column that is not of
/// its type, if any.
fn rows(query: &Query) -> WcolResult<(Vec<Column>, usize, Option<String>)> {
    let (mut columns, mut count, mut odd) = (Vec::new(), 0, None);
    query.rows(Threads::new(THREADS), &AtomicBool::new(false), |answer| {
        match answer {
            Answer::Columns(named) => columns = named,
            Answer::Rows(batch) => {
                count += batch.rows;
                let found = misfit(&columns, &batch);
                odd = odd.take().or(found);
            }
        }
        Ok(())
    })?;
    Ok((columns, count, odd))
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
            let float = matches!(
                ty,
                ResultType::Float32 | ResultType::Float64 | ResultType::ScaledFloat { .. }
            );
            float && nulls.len() == rows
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
    let Ok(query) = open(&asked.file, &asked.sql) else {
        return Refused;
    };
    let json = query.json(Executor::Threads(Threads::new(THREADS)));
    let (json, (columns, count, odd)) = match (json, rows(&query)) {
        (Ok(json), Ok(rows)) => (json.json, rows),
        (Err(json), Err(rows)) if json.class() == rows.class() => return Refused,
        (json, rows) => return Wrong(format!("JSON {:?}, rows {:?}", json.err(), rows.err())),
    };
    if let Some(odd) = odd {
        return Wrong(format!("a value that is not of {odd}"));
    }
    let json: Value = serde_json::from_str(&json).unwrap();
    let names: Vec<&str> = columns.iter().map(|column| column.name.as_str()).collect();
    if json["columns"] != Value::from(names) {
        return Wrong(format!("columns {}, and {columns:?}", json["columns"]));
    }
    let printed = json["rows"].as_array().unwrap().len();
    match printed == count {
        true => Same,
        false => Wrong(format!("{count} rows, {printed} in the JSON")),
    }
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
        let json = query.json(Executor::Threads(Threads::new(THREADS)));
        let (json, rows) = (json.err().unwrap(), rows(&query).err().unwrap());
        assert_eq!([json.class(), rows.class()], [ErrorClass::BadInput; 2]);
        assert_eq!(rows.as_str(), format!("{time} is not a time of day"));
        assert!(json.as_str().ends_with(rows.as_str()), "{json}");
    }
}

/// A table is all its files, more than there are scans included, up to the most WCOL reads. A
/// file that is not there is named.
#[test]
fn a_table_is_all_its_files() {
    let table = |files: &[&str]| Table {
        name: "t".into(),
        files: files.iter().map(|file| root().join(file)).collect(),
        types: Map::new(),
    };
    let count = |files: &[&str]| {
        let query = Query::open(&table(files), "SELECT COUNT(*) FROM t", 0, LIMITS)?;
        query.json(Executor::Threads(Threads::new(THREADS)))
    };
    let tiny = "tests/fixtures/features/tiny.parquet";
    let rows = |files: &[&str]| {
        let json = count(files).unwrap().json;
        let json: Value = serde_json::from_str(&json).unwrap();
        json["rows"][0][0].as_u64().unwrap()
    };
    let one = rows(&[tiny]);
    for files in [2, 5, MAX_FILES] {
        assert_eq!(rows(&vec![tiny; files]), files as u64 * one);
    }
    let many = count(&[tiny; MAX_FILES + 1]).err().unwrap();
    assert_eq!(many.class(), ErrorClass::Refused);
    assert!(many.as_str().contains("a table of 129 files"), "{many}");
    let missing = count(&[tiny, "none.parquet"]).err().unwrap();
    assert_eq!(missing.class(), ErrorClass::BadInput);
    assert!(missing.as_str().contains("none.parquet: "), "{missing}");
}
