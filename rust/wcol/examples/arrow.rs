//! SQL over a Parquet file, its answer as Arrow record batches (`docs/arrow.md`).
//!
//! ```text
//! cargo run --release -p wcol --features arrow --example arrow -- FILE TABLE SQL
//! cargo run --release -p wcol --features arrow --example arrow -- check ROOT CASES.jsonl...
//! cargo run --release -p wcol --features arrow --example arrow -- held ROOT CASES.jsonl...
//! cargo run --release -p wcol --features arrow --example arrow -- cost HOW FILE TABLE SQL [SQL]
//! ```
//!
//! The first prints the schema and the rows. The second runs each case's `sql` over its `file`
//! (from `ROOT`) both ways, and compares the record batches with the JSON answer, value for
//! value: each Arrow value is read with Arrow's own accessors and written as JSON prints it.
//! The third reads each case's whole file into record batches, cuts them so that some start at
//! an offset, makes every other text column a dictionary, and compares the case's answer over
//! them with its answer over the file. The fourth is for counting instructions: it runs `SQL` on
//! one thread and takes its answer one way ([`cost`]).

use std::collections::BTreeMap;
use std::error::Error;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::ffi_stream::{FFI_ArrowArrayStream, RecordBatchStreamReader};
use arrow_array::types::*;
use arrow_array::{
    Array, ArrayRef, ArrowPrimitiveType, Int32Array, Int32DictionaryArray, RecordBatch, StringArray,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use serde_json::{json, Map, Value};
use wcol::arrow_table::ArrowTable;
use wcol::native_job::{footer, json_body, plan, run_job};
use wcol::run_native::{Executor, Source, Threads};
use wcol::session::{Reader, Session};
use wcol_data::error::ErrorClass;
use wcol_plan::plan::job_plan::PlanRequest;

type Failure = Box<dyn Error>;

/// The allocator WCOL's own binaries use. A library leaves the choice to its program.
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

fn main() -> Result<(), Failure> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match &args[..] {
        [check, root, cases @ ..] if check == "check" => check_all(Path::new(root), cases, out),
        [held, root, cases @ ..] if held == "held" => {
            let mut tables = Tables::new();
            check_all(Path::new(root), cases, |file, table, sql, covered| {
                held_in(&mut tables, file, table, sql, covered)
            })
        }
        [cost_, how, file, table, sql @ ..] if cost_ == "cost" => cost(how, file, table, sql),
        [file, table, sql] => print(file, table, sql),
        _ => Err("usage: arrow FILE TABLE SQL | arrow check ROOT CASES.jsonl...".into()),
    }
}

fn print(file: &str, table: &str, sql: &str) -> Result<(), Failure> {
    let answer = Session::parquet(table, file)?.query(sql)?;
    for field in answer.schema().fields() {
        println!("{}: {}", field.name(), field.data_type());
    }
    for batch in answer {
        for row in rows(&batch?) {
            println!("{}", Value::Array(row));
        }
    }
    Ok(())
}

/// Run a query on one thread and take its answer `how`: `json`, its text; `rows`, WCOL's own
/// batches; `arrow`, record batches; `stream`, record batches through Arrow's C stream
/// interface and back. Or hold its record batches: `kept`, only that; `held`, as a table too;
/// and `over`, a table the second query runs over.
fn cost(how: &str, file: &str, table: &str, sql: &[String]) -> Result<(), Failure> {
    let first = sql.first().ok_or("no SQL")?;
    if how == "json" {
        let (_, bytes) = json_text(Path::new(file), table, first, 1)?;
        println!("{bytes} bytes of JSON");
        return Ok(());
    }
    let session = Session::parquet(table, file)?.threads(1).memory(MEMORY);
    let mut answer = session.query(first)?;
    let rows = match how {
        "rows" => {
            let mut rows = 0;
            while let Some(batch) = answer.next_rows() {
                rows += batch?.row_count();
            }
            rows
        }
        "arrow" => counted(answer)?,
        "stream" => {
            let stream = FFI_ArrowArrayStream::new(Box::new(Reader(answer)));
            counted(RecordBatchStreamReader::try_new(stream)?)?
        }
        _ => {
            let schema = answer.schema().clone();
            let batches = answer.collect::<Result<Vec<_>, _>>()?;
            let kept = batches.iter().map(RecordBatch::num_rows).sum();
            if how != "kept" {
                let bytes: usize = batches.iter().map(RecordBatch::get_array_memory_size).sum();
                let held = ArrowTable::new(&schema, &batches)?;
                println!("{} bytes made beside {bytes} held", held.copied);
            }
            match (how, sql.get(1)) {
                ("kept" | "held", _) => kept,
                ("over", Some(second)) => {
                    let held = Session::arrow(table, &schema, &batches)?;
                    counted(held.threads(1).memory(MEMORY).query(second)?)?
                }
                _ => return Err(format!("no way {how}").into()),
            }
        }
    };
    println!("{rows} rows");
    Ok(())
}

fn counted<E: Error + 'static>(
    batches: impl Iterator<Item = Result<RecordBatch, E>>,
) -> Result<usize, Failure> {
    let mut rows = 0;
    for batch in batches {
        rows += batch?.num_rows();
    }
    Ok(rows)
}

/// What the comparison covered: queries by how they ended, and values by Arrow type.
#[derive(Default)]
struct Covered {
    ends: BTreeMap<&'static str, usize>,
    values: BTreeMap<String, (usize, usize)>,
    batches: usize,
}

type End = Result<&'static str, String>;

/// Run every case of the files `cases` through `check`, and say how they ended.
fn check_all(
    root: &Path,
    cases: &[String],
    mut check: impl FnMut(&Path, &str, &str, &mut Covered) -> End,
) -> Result<(), Failure> {
    let mut covered = Covered::default();
    let mut wrong = 0;
    for path in cases {
        for line in std::fs::read_to_string(path)?.lines() {
            let case: Value = serde_json::from_str(line)?;
            let Some(sql) = case["sql"].as_str() else {
                continue;
            };
            let file = case["file"]
                .as_str()
                .unwrap_or("data/hits_subset_500k.parquet");
            let hits = sql.contains("hits");
            let table = case["table"]
                .as_str()
                .unwrap_or(if hits { "hits" } else { "t" });
            let beside = Path::new(path).parent().unwrap_or(root);
            let file = [root.join(file), beside.join(file)]
                .into_iter()
                .find(|file| file.exists())
                .ok_or_else(|| format!("no file {file}"))?;
            match check(&file, table, sql, &mut covered) {
                Ok(end) => *covered.ends.entry(end).or_default() += 1,
                Err(why) => {
                    wrong += 1;
                    println!("WRONG {} {sql}\n    {why}", file.display());
                }
            }
        }
    }
    println!(
        "{:?}, {wrong} wrong, {} batches",
        covered.ends, covered.batches
    );
    for (ty, (values, nulls)) in &covered.values {
        println!("{ty}: {values} values, {nulls} NULL");
    }
    match wrong {
        0 => Ok(()),
        wrong => Err(format!("{wrong} answers differ").into()),
    }
}

const THREADS: usize = 2;
const MEMORY: u64 = 1 << 30;

/// Run `sql` both ways and compare: how it ended, or how the answers differ.
fn out(file: &Path, table: &str, sql: &str, covered: &mut Covered) -> End {
    let json = json_answer(file, table, sql);
    let arrow = Session::parquet(table, file)
        .and_then(|session| session.threads(THREADS).memory(MEMORY).query(sql))
        .and_then(|answer| {
            let schema = answer.schema().clone();
            Ok((schema, answer.collect::<Result<Vec<_>, _>>()?))
        });
    let (json, (schema, batches)) = match (json, arrow) {
        (Err(_), Err(_)) => return Ok("refused both ways"),
        (Ok(_), Err(why)) if why.class() == ErrorClass::BadInput => {
            println!("ARROW ALONE REFUSES {sql}: {why}");
            return Ok("refused by Arrow alone");
        }
        (Ok(_), Err(why)) => return Err(format!("Arrow alone failed: {why}")),
        (Err(why), Ok(_)) => return Err(format!("JSON alone failed: {why}")),
        (Ok(json), Ok(arrow)) => (json, arrow),
    };
    let names: Vec<&str> = schema
        .fields()
        .iter()
        .map(|field| field.name().as_str())
        .collect();
    if json["columns"] != json!(names) {
        return Err(format!("columns {} and {names:?}", json["columns"]));
    }
    if let Some(odd) = batches.iter().find(|batch| batch.schema() != schema) {
        return Err(format!("a batch of schema {}", odd.schema()));
    }
    covered.count(&batches);
    let wanted: Vec<Vec<Value>> = serde_json::from_value(json["rows"].clone()).unwrap();
    same(sql, wanted, batches.iter().flat_map(rows).collect())
}

impl Covered {
    fn count(&mut self, batches: &[RecordBatch]) {
        for column in batches.iter().flat_map(RecordBatch::columns) {
            let ty = column.data_type().to_string();
            let (values, nulls) = self.values.entry(ty).or_default();
            *values += column.len();
            *nulls += column.null_count();
        }
        self.batches += batches.len();
    }
}

/// Whether two answers to `sql` are the same rows, and in the same order.
fn same(sql: &str, mut wanted: Vec<Vec<Value>>, mut given: Vec<Vec<Value>>) -> End {
    if wanted == given {
        return Ok("equal in order");
    }
    // Two threads give an unordered answer's rows in either order.
    let key = |row: &Vec<Value>| Value::Array(row.clone()).to_string();
    wanted.sort_by_cached_key(key);
    given.sort_by_cached_key(key);
    let odd = (wanted.iter().zip(&given)).find(|(wanted, given)| wanted != given);
    match odd {
        _ if wanted.len() != given.len() => Err(format!(
            "{} rows, and {} in Arrow",
            wanted.len(),
            given.len()
        )),
        None => Ok("equal in another order"),
        // Which rows a LIMIT keeps among equals is either run's to choose.
        Some(_) if sql.to_uppercase().contains("LIMIT") => Ok("as many rows of a LIMIT with ties"),
        Some((wanted, given)) => Err(format!("{wanted:?}, and in Arrow {given:?}")),
    }
}

/// Each file's rows as a table in memory, `None` where WCOL does not read them all.
type Tables = BTreeMap<PathBuf, Option<Session>>;

/// Run `sql` over `file` and over its rows held as Arrow, and compare.
fn held_in(tables: &mut Tables, file: &Path, table: &str, sql: &str, covered: &mut Covered) -> End {
    let fail = |why: wcol_data::error::WcolError| why.to_string();
    let stored = Session::parquet(table, file).map_err(fail)?;
    let stored = stored.threads(THREADS).memory(MEMORY);
    let key = file.with_extension(table);
    let held = tables.entry(key).or_insert_with(|| {
        let answer = stored.query(&format!("SELECT * FROM {table}")).ok()?;
        let schema = answer.schema().clone();
        let batches = answer.collect::<Result<Vec<_>, _>>().ok()?;
        let (schema, batches) = recut(&schema, &batches);
        covered.count(&batches);
        let held = Session::arrow(table, &schema, &batches).expect("a table WCOL made");
        Some(held.threads(THREADS).memory(MEMORY))
    });
    let Some(held) = held else {
        return Ok("a file WCOL does not read whole");
    };
    let answer = |session: &Session| {
        let answer = session.query(sql)?.collect::<Result<Vec<_>, _>>()?;
        Ok(answer.iter().flat_map(rows).collect::<Vec<_>>())
    };
    match (answer(&stored), answer(held)) {
        (Err(_), Err(_)) => Ok("refused both ways"),
        (Ok(_), Err(why)) => Err(format!("held, failed: {}", fail(why))),
        (Err(why), Ok(_)) => Err(format!("stored, failed: {}", fail(why))),
        (Ok(stored), Ok(held)) => same(sql, stored, held),
    }
}

/// `batches` cut in two, so that a second half starts at an offset, every other text column as
/// 32-bit keys of a dictionary, with a key past it under each NULL.
fn recut(schema: &SchemaRef, batches: &[RecordBatch]) -> (SchemaRef, Vec<RecordBatch>) {
    let mut text = 0;
    let keyed: Vec<bool> = (schema.fields().iter())
        .map(|field| {
            let is_text = *field.data_type() == DataType::Utf8;
            text += usize::from(is_text);
            is_text && text % 2 == 0
        })
        .collect();
    let keys = DataType::Dictionary(DataType::Int32.into(), DataType::Utf8.into());
    let fields = schema
        .fields()
        .iter()
        .zip(&keyed)
        .map(|(field, keyed)| match keyed {
            true => Field::new(field.name(), keys.clone(), true),
            false => field.as_ref().clone(),
        });
    let schema = Arc::new(Schema::new(fields.collect::<Vec<_>>()));
    let cut = batches.iter().flat_map(|batch| {
        let columns = batch
            .columns()
            .iter()
            .zip(&keyed)
            .map(|(column, keyed)| match keyed {
                true => dictionary(column.as_string::<i32>()),
                false => Arc::clone(column),
            });
        let batch = RecordBatch::try_new(Arc::clone(&schema), columns.collect()).unwrap();
        let half = batch.num_rows() / 3;
        [
            batch.slice(0, half),
            batch.slice(half, batch.num_rows() - half),
        ]
    });
    let cut = cut.collect();
    (schema, cut)
}

fn dictionary(text: &StringArray) -> ArrayRef {
    let mut entries: Vec<&str> = text.iter().flatten().collect();
    entries.sort_unstable();
    entries.dedup();
    let key = |value: Option<&str>| match value {
        Some(value) => entries.binary_search(&value).unwrap() as i32,
        None => i32::MAX,
    };
    let keys: Vec<i32> = text.iter().map(key).collect();
    let keys = Int32Array::new(keys.into(), text.nulls().cloned());
    let values = Arc::new(StringArray::from_iter_values(&entries));
    Arc::new(Int32DictionaryArray::try_new(keys, values).unwrap())
}

fn json_answer(file: &Path, table: &str, sql: &str) -> Result<Value, String> {
    let (json, _) = json_text(file, table, sql, THREADS)?;
    serde_json::from_str(&json).map_err(|err| err.to_string())
}

/// The JSON answer to `sql`, and its length.
fn json_text(
    file: &Path,
    table: &str,
    sql: &str,
    threads: usize,
) -> Result<(String, usize), String> {
    let file = File::open(file).map_err(|err| err.to_string())?;
    let body = json_body(table, sql, 0, Some(MEMORY), &Map::new());
    let request = PlanRequest {
        max_nodes: threads as u32,
        batch_rows: 32_768,
        body: &body,
        footers: vec![footer(&file)?],
        min_bytes_per_node: None,
        hash_reducers: None,
    };
    let job = plan(&request).map_err(|err| err.to_string())?;
    let executor = Executor::Threads(Threads::new(threads));
    let sources = [Source::File(&file)];
    let ran = run_job(&sources, &request, &job, executor, Some(MEMORY));
    let json = ran.map_err(|err| err.to_string())?.json;
    let bytes = json.len();
    Ok((json, bytes))
}

/// `batch`'s rows as WCOL's JSON prints them.
fn rows(batch: &RecordBatch) -> Vec<Vec<Value>> {
    let row = |row| {
        batch
            .columns()
            .iter()
            .map(|column| cell(column, row))
            .collect()
    };
    (0..batch.num_rows()).map(row).collect()
}

fn cell(array: &dyn Array, row: usize) -> Value {
    if array.is_null(row) {
        return Value::Null;
    }
    fn at<T: ArrowPrimitiveType>(array: &dyn Array, row: usize) -> T::Native {
        array.as_primitive::<T>().value(row)
    }
    match array.data_type() {
        DataType::Boolean => json!(i32::from(array.as_boolean().value(row))),
        DataType::Int32 => json!(at::<Int32Type>(array, row)),
        DataType::Int64 => integer(at::<Int64Type>(array, row)),
        DataType::Float32 => float(f64::from(at::<Float32Type>(array, row))),
        DataType::Float64 => float(at::<Float64Type>(array, row)),
        DataType::Utf8 => json!(array.as_string::<i32>().value(row)),
        DataType::Date32 => {
            let days = array.as_primitive::<Date32Type>();
            match days.value_as_date(row) {
                Some(date) => json!(date.format("%Y-%m-%d").to_string()),
                None => json!(format!("day {}, past chrono's calendar", days.value(row))),
            }
        }
        DataType::Time32(_) => time(
            array
                .as_primitive::<Time32MillisecondType>()
                .value_as_time(row),
        ),
        DataType::Time64(TimeUnit::Microsecond) => time(
            array
                .as_primitive::<Time64MicrosecondType>()
                .value_as_time(row),
        ),
        DataType::Time64(_) => time(
            array
                .as_primitive::<Time64NanosecondType>()
                .value_as_time(row),
        ),
        DataType::Timestamp(unit, zone) => {
            let at = match unit {
                TimeUnit::Second => array
                    .as_primitive::<TimestampSecondType>()
                    .value_as_datetime(row),
                TimeUnit::Millisecond => array
                    .as_primitive::<TimestampMillisecondType>()
                    .value_as_datetime(row),
                TimeUnit::Microsecond => array
                    .as_primitive::<TimestampMicrosecondType>()
                    .value_as_datetime(row),
                TimeUnit::Nanosecond => array
                    .as_primitive::<TimestampNanosecondType>()
                    .value_as_datetime(row),
            };
            let Some(at) = at else {
                return json!("an instant past chrono's calendar");
            };
            let mut text = trimmed(at.format("%Y-%m-%d %H:%M:%S%.9f").to_string());
            if zone.is_some() {
                text.push_str("+00");
            }
            json!(text)
        }
        DataType::Decimal128(..) => {
            let decimal = array.as_primitive::<Decimal128Type>();
            let (text, units) = (decimal.value_as_string(row), decimal.value(row));
            match units.unsigned_abs() < 1 << 53 {
                true => serde_json::from_str(&text).unwrap(),
                false => json!(text),
            }
        }
        DataType::FixedSizeBinary(16) => {
            let hex = |bytes: &[u8]| {
                bytes
                    .iter()
                    .map(|byte| format!("{byte:02x}"))
                    .collect::<String>()
            };
            let uuid = array.as_fixed_size_binary().value(row);
            let parts = [
                &uuid[..4],
                &uuid[4..6],
                &uuid[6..8],
                &uuid[8..10],
                &uuid[10..],
            ];
            json!(parts.map(hex).join("-"))
        }
        other => panic!("no answer has {other}"),
    }
}

/// Past 2^53 an integer prints as text, as every JSON client reads numbers as doubles.
fn integer(value: i64) -> Value {
    match value.unsigned_abs() < 1 << 53 {
        true => json!(value),
        false => json!(value.to_string()),
    }
}

fn float(value: f64) -> Value {
    match value {
        _ if value.is_nan() => json!("NaN"),
        f64::INFINITY => json!("Infinity"),
        f64::NEG_INFINITY => json!("-Infinity"),
        // As the JSON writer prints a double, whose whole numbers have no point.
        _ if value == 0.0 => json!(0),
        value => serde_json::from_str(&value.to_string()).unwrap(),
    }
}

fn time(time: Option<impl std::fmt::Display>) -> Value {
    let text = time.unwrap().to_string();
    match text.contains('.') {
        true => json!(trimmed(text)),
        false => json!(text),
    }
}

/// A time of day without its fraction's trailing zeros.
fn trimmed(text: String) -> String {
    text.trim_end_matches('0').trim_end_matches('.').to_string()
}
