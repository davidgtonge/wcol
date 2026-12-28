//! The driver as a client has it: every call here goes through ADBC's C functions, by the driver
//! manager that loads any driver.

use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::thread::{sleep, spawn};
use std::time::{Duration, Instant};

use adbc_core::error::{Error, Status};
use adbc_core::options::{AdbcVersion, ObjectDepth, OptionConnection, OptionDatabase};
use adbc_core::{Connection, Database, Driver, Optionable, Statement};
use adbc_driver_manager::{ManagedConnection, ManagedDatabase, ManagedDriver, ManagedStatement};
use adbc_ffi::FFI_AdbcDriverInitFunc;
use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type};
use arrow_array::{Array, RecordBatch, RecordBatchReader, StringArray};
use arrow_schema::{ArrowError, DataType, Field, Schema};
use wcol_host::usage::usage;

/// 28 billion rows of a column `v`, all 7: an answer that no reader gets to the end of.
const ENDLESS: &str = "rows/billions_of_rows.parquet";
/// Three rows of `a`, `b`, `c`, `d`, `e` and `big`.
const FLAT: &str = "flat.parquet";

/// A folder of its own for a test, gone with it.
struct Folder(PathBuf);

impl Folder {
    fn new(test: &str, files: &[(&str, &str)]) -> Self {
        let name = format!("wcol-adbc-{}-{test}", std::process::id());
        let folder = Self(std::env::temp_dir().join(name));
        fs::create_dir_all(&folder.0).unwrap();
        for (name, fixture) in files {
            folder.copy(name, fixture);
        }
        folder
    }

    fn copy(&self, name: &str, fixture: &str) {
        let fixtures = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures");
        let to = self.0.join(name);
        fs::create_dir_all(to.parent().unwrap()).unwrap();
        fs::copy(fixtures.join(fixture), to).unwrap();
    }

    fn database(&self) -> ManagedDatabase {
        database([(OptionDatabase::Uri, self.0.to_str().unwrap().into())]).unwrap()
    }

    fn connection(&self) -> ManagedConnection {
        self.database().new_connection().unwrap()
    }

    /// What is in it, hidden or not.
    fn files(&self) -> Vec<String> {
        let files = fs::read_dir(&self.0).unwrap();
        let names = files.map(|file| file.unwrap().file_name().into_string().unwrap());
        let mut names: Vec<String> = names.collect();
        names.sort();
        names
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn database(
    options: impl IntoIterator<Item = (OptionDatabase, adbc_core::options::OptionValue)>,
) -> Result<ManagedDatabase, Error> {
    let init: FFI_AdbcDriverInitFunc = crate::exported::AdbcDriverWcolInit;
    let mut driver = ManagedDriver::load_static(&init, AdbcVersion::V110).unwrap();
    driver.new_database_with_opts(options)
}

fn statement(connection: &mut ManagedConnection, sql: &str) -> ManagedStatement {
    let mut statement = connection.new_statement().unwrap();
    statement.set_sql_query(sql).unwrap();
    statement
}

fn ask(
    connection: &mut ManagedConnection,
    sql: &str,
) -> Result<Box<dyn RecordBatchReader + Send>, Error> {
    statement(connection, sql).execute()
}

fn update(connection: &mut ManagedConnection, sql: &str) -> Result<Option<i64>, Error> {
    statement(connection, sql).execute_update()
}

/// Why `ran` failed.
fn why<T>(ran: Result<T, Error>) -> (Status, String) {
    let why = ran.err().expect("a failure");
    (why.status, why.message)
}

/// Every row, as one batch: for an answer of a few.
fn only(reader: Box<dyn RecordBatchReader + Send>) -> RecordBatch {
    let batches: Result<Vec<_>, _> = reader.collect();
    let [batch] = <[_; 1]>::try_from(batches.unwrap()).expect("one batch");
    batch
}

/// The one number of an answer.
fn number(connection: &mut ManagedConnection, sql: &str) -> i64 {
    let batch = only(ask(connection, sql).unwrap());
    batch.column(0).as_primitive::<Int64Type>().value(0)
}

#[test]
fn an_answer_has_its_values_types_and_nulls() {
    let folder = Folder::new("values", &[("flat.parquet", FLAT)]);
    let mut connection = folder.connection();
    let sql = "SELECT a, b, c, d, e, big FROM flat ORDER BY e";
    let reader = ask(&mut connection, sql).unwrap();
    let types = [
        ("a", DataType::Int64),
        ("b", DataType::Utf8),
        ("c", DataType::Float64),
        ("d", DataType::Boolean),
        ("e", DataType::Int32),
        ("big", DataType::Int64),
    ];
    let fields = types.map(|(name, ty)| Field::new(name, ty, true));
    let schema = Schema::new(fields.to_vec());
    assert_eq!(*reader.schema(), schema);
    let mut asked = statement(&mut connection, sql);
    assert_eq!(asked.execute_schema().unwrap(), schema);

    let rows = only(reader);
    let first = |at: usize| rows.column(at).as_primitive::<Int64Type>().iter().take(3);
    assert_eq!(first(0).collect::<Vec<_>>(), [Some(10), None, Some(3)]);
    let big = [
        Some(9_007_199_254_740_995),
        Some(1),
        Some(-9_007_199_254_740_995),
    ];
    assert_eq!(first(5).collect::<Vec<_>>(), big);
    let text: Vec<_> = rows.column(1).as_string::<i32>().iter().take(3).collect();
    assert_eq!(text, [Some("aa"), Some("bb"), Some("aa")]);
    assert!(rows.column(3).as_boolean().value(0) && !rows.column(3).as_boolean().value(1));

    // No rows are an answer too, with its columns.
    let mut none = ask(&mut connection, "SELECT a FROM flat WHERE e > 1000").unwrap();
    assert_eq!(none.schema().field(0).name(), "a");
    assert!(none.next().is_none());
}

#[test]
fn a_folder_of_files_is_one_table_and_what_is_no_table_is_in_nobodys_way() {
    let files = [
        ("parts/one.parquet", FLAT),
        ("parts/two.parquet", FLAT),
        ("Upper.PARQUET", FLAT),
        (".hidden.parquet", FLAT),
    ];
    let folder = Folder::new("tables", &files);
    fs::write(folder.0.join("bad.parquet"), "no Parquet").unwrap();
    fs::create_dir(folder.0.join("empty")).unwrap();
    let mut connection = folder.connection();
    let one = number(&mut connection, "SELECT COUNT(*) FROM upper");
    assert_eq!(
        number(&mut connection, "SELECT COUNT(*) FROM parts"),
        2 * one
    );

    let (status, message) = why(ask(&mut connection, "SELECT * FROM bad"));
    assert_eq!(status, Status::InvalidArguments);
    assert!(
        message.ends_with("bad.parquet: not a Parquet file"),
        "{message}"
    );
    for name in ["\".hidden\"", "empty", "missing"] {
        let (status, message) = why(ask(&mut connection, &format!("SELECT * FROM {name}")));
        assert_eq!(status, Status::InvalidArguments, "{name}: {message}");
    }
}

#[test]
fn an_answer_waits_for_its_reader_and_ends_when_that_lets_go() {
    let folder = Folder::new("endless", &[("endless.parquet", ENDLESS)]);
    let before = usage().resident_peak;
    let mut connection = folder.connection();
    let mut other = folder.connection();
    let mut answers = [&mut connection, &mut other]
        .map(|connection| ask(connection, "SELECT v FROM endless").unwrap());
    // Two at once, whose reader is away for a while and then slower than they are.
    let mut read = 0;
    for round in 0..2_500 {
        for answer in &mut answers {
            let batch = answer.next().unwrap().unwrap();
            let values = batch.column(0).as_primitive::<Int32Type>();
            assert!(values.values().iter().all(|value| *value == 7));
            read += batch.get_array_memory_size() as u64;
        }
        if round == 0 {
            sleep(Duration::from_secs(1));
        }
    }
    let grown = usage().resident_peak - before;
    println!("{read} bytes read, {grown} more resident at most");
    assert!(read > 2 * grown, "{grown} bytes held of {read}");

    // Both have billions of rows to go, and letting go waits for a query's threads.
    let since = Instant::now();
    drop(answers);
    assert!(since.elapsed() < Duration::from_secs(20));
}

#[test]
fn a_query_is_cancelled_before_it_has_an_answer() {
    let folder = Folder::new("cancel", &[("endless.parquet", ENDLESS)]);
    let mut connection = folder.connection();
    let sql = "SELECT v + 1 AS w, SUM(v * 3) FROM endless GROUP BY v + 1";
    let mut statement = statement(&mut connection, sql);
    let cancel = statement.get_cancel_handle();
    let cancelled = spawn(move || {
        sleep(Duration::from_millis(500));
        cancel.try_cancel().unwrap();
    });
    let told = (Status::Cancelled, "the query was cancelled".to_string());
    assert_eq!(why(statement.execute()), told);
    cancelled.join().unwrap();
    // The statement can run again: what stopped it was of that run alone.
    statement
        .set_sql_query("SELECT v FROM endless LIMIT 1")
        .unwrap();
    assert_eq!(only(statement.execute().unwrap()).num_rows(), 1);
}

#[test]
fn a_failure_has_wcols_words_and_its_class() {
    let folder = Folder::new("failures", &[("flat.parquet", FLAT)]);
    let mut connection = folder.connection();
    for (sql, status, words) in [
        (
            "SELECT 'a FROM flat",
            Status::InvalidArguments,
            "unterminated string literal at 7",
        ),
        ("SELECT nope FROM flat", Status::InvalidArguments, "nope"),
        (
            "WITH RECURSIVE x AS (SELECT 1) SELECT * FROM x",
            Status::NotImplemented,
            "WITH RECURSIVE is not supported at 5",
        ),
        (
            "SELECT a FROM main.flat",
            Status::NotImplemented,
            "not supported",
        ),
        (
            "CREATE VIEW v AS SELECT a FROM flat",
            Status::NotImplemented,
            "CREATE [OR REPLACE] TABLE name AS query",
        ),
        // Where it is wrong is told of the whole statement, not of its query.
        (
            "CREATE TABLE t AS WITH RECURSIVE x AS (SELECT 1) SELECT * FROM x",
            Status::NotImplemented,
            "WITH RECURSIVE is not supported at 23",
        ),
    ] {
        for ran in [
            ask(&mut connection, sql).map(drop),
            update(&mut connection, sql).map(drop),
        ] {
            let (told, message) = why(ran);
            assert_eq!(told, status, "{sql}: {message}");
            assert!(message.contains(words), "{sql}: {message}");
        }
    }
    let mut unset = connection.new_statement().unwrap();
    assert_eq!(why(unset.execute()).0, Status::InvalidState);
    assert_eq!(folder.files(), ["flat.parquet"]);
}

#[test]
fn a_database_is_one_folder_and_has_no_other_option() {
    let folder = Folder::new("options", &[("flat.parquet", FLAT)]);
    assert_eq!(why(database([])).0, Status::InvalidArguments);
    for path in ["nowhere", "flat.parquet"] {
        let path = folder.0.join(path);
        let uri = (OptionDatabase::Uri, path.to_str().unwrap().into());
        let (status, message) = why(database([uri]));
        assert_eq!(status, Status::InvalidArguments);
        assert!(message.contains(path.to_str().unwrap()), "{message}");
    }
    let other = (OptionDatabase::Other("wcol.threads".into()), "4".into());
    let (status, message) = why(database([other]));
    assert_eq!(status, Status::NotImplemented);
    assert!(message.contains("wcol.threads"), "{message}");

    let mut connection = folder.connection();
    let mut autocommit = |on: &str| connection.set_option(OptionConnection::AutoCommit, on.into());
    assert!(autocommit("true").is_ok());
    assert_eq!(why(autocommit("false")).0, Status::NotImplemented);
    assert_eq!(why(connection.commit()).0, Status::InvalidState);
}

#[test]
fn a_table_is_made_replaced_and_dropped() {
    let folder = Folder::new(
        "changes",
        &[("flat.parquet", FLAT), ("parts/1.parquet", FLAT)],
    );
    let mut connection = folder.connection();
    let rows = number(&mut connection, "SELECT COUNT(*) FROM flat");
    let made = "CREATE TABLE made AS (SELECT a, b FROM flat);";
    assert_eq!(update(&mut connection, made).unwrap(), Some(rows));
    assert_eq!(number(&mut connection, "SELECT COUNT(*) FROM made"), rows);
    assert_eq!(why(update(&mut connection, made)).0, Status::AlreadyExists);

    // Of itself, by another spelling, and by a client that reads what every statement gives.
    let replaced = "create or replace table MADE as select a from made where a = 3";
    let nothing = ask(&mut connection, replaced).unwrap();
    assert_eq!(nothing.schema().fields().len(), 0);
    assert_eq!(nothing.count(), 1);
    assert_eq!(number(&mut connection, "SELECT a FROM made LIMIT 1"), 3);
    // One that fails leaves the table, and nothing beside it.
    let fails = "CREATE OR REPLACE TABLE made AS SELECT nope FROM made";
    assert_eq!(
        why(update(&mut connection, fails)).0,
        Status::InvalidArguments
    );
    assert_eq!(number(&mut connection, "SELECT a FROM made LIMIT 1"), 3);
    assert_eq!(folder.files(), ["flat.parquet", "made.parquet", "parts"]);

    for sql in [
        "CREATE OR REPLACE TABLE parts AS SELECT a FROM flat",
        "DROP TABLE parts",
        "CREATE TABLE \"../out\" AS SELECT a FROM flat",
    ] {
        assert_eq!(
            why(update(&mut connection, sql)).0,
            Status::NotImplemented,
            "{sql}"
        );
    }
    assert_eq!(update(&mut connection, "DROP TABLE made").unwrap(), None);
    assert_eq!(
        why(update(&mut connection, "DROP TABLE made")).0,
        Status::NotFound
    );
    assert!(update(&mut connection, "DROP TABLE IF EXISTS made").is_ok());
    assert_eq!(folder.files(), ["flat.parquet", "parts"]);
}

/// More rows than an answer has made ahead of its reader.
const MANY: i64 = 40_000_000;

fn many(folder: &Folder) -> ManagedConnection {
    let mut connection = folder.connection();
    let sql = format!("CREATE OR REPLACE TABLE t AS SELECT v FROM endless LIMIT {MANY}");
    assert_eq!(update(&mut connection, &sql).unwrap(), Some(MANY));
    connection
}

#[test]
fn a_table_replaced_while_it_is_read_is_read_as_it_was() {
    let files = [("endless.parquet", ENDLESS), ("flat.parquet", FLAT)];
    let folder = Folder::new("replaced", &files);
    let mut connection = many(&folder);
    let mut old = ask(&mut connection, "SELECT v FROM t").unwrap();
    let first = old.next().unwrap().unwrap().num_rows();
    update(
        &mut folder.connection(),
        "CREATE OR REPLACE TABLE t AS SELECT a FROM flat",
    )
    .unwrap();
    let new = ask(&mut connection, "SELECT * FROM t").unwrap();
    assert_eq!(new.schema().field(0).name(), "a");
    let rest: usize = old.map(|batch| batch.unwrap().num_rows()).sum();
    assert_eq!((first + rest) as i64, MANY);

    // Written to where it lies, which the driver never does, it is no longer what was asked of.
    let mut connection = many(&folder);
    let mut changed = ask(&mut connection, "SELECT v FROM t").unwrap();
    changed.next().unwrap().unwrap();
    let mut file = fs::File::options()
        .append(true)
        .open(folder.0.join("t.parquet"));
    file.as_mut().unwrap().write_all(b"more").unwrap();
    let why: ArrowError = changed.find_map(Result::err).expect("a failure");
    assert!(
        why.to_string().contains("it changed while a query read it"),
        "{why}"
    );
}

/// The lists in the one row of the column `name` of `rows`, if they are not NULL.
fn within(rows: &dyn Array, name: &str) -> Option<arrow_array::ArrayRef> {
    let list = rows
        .as_struct()
        .column_by_name(name)
        .unwrap()
        .as_list::<i32>();
    assert_eq!(list.len(), 1);
    list.is_valid(0).then(|| list.value(0))
}

fn texts(rows: &dyn Array, name: &str) -> Vec<String> {
    let column = rows.as_struct().column_by_name(name).unwrap();
    let texts: &StringArray = column.as_string();
    texts.iter().map(|text| text.unwrap().into()).collect()
}

#[test]
fn objects_are_listed_as_deep_and_as_named_as_they_are_asked_for() {
    let folder = Folder::new(
        "objects",
        &[("flat.parquet", FLAT), ("flat_2.parquet", FLAT)],
    );
    let connection = folder.connection();
    let list = |depth, table: Option<&str>, types: Option<Vec<&str>>, column: Option<&str>| {
        let listed = connection.get_objects(depth, None, None, table, types, column);
        arrow_array::StructArray::from(only(listed.unwrap()))
    };
    let schemas = |listed: &dyn Array| within(listed, "catalog_db_schemas");
    let tables = |listed: &dyn Array| within(&*schemas(listed).unwrap(), "db_schema_tables");

    assert!(schemas(&list(ObjectDepth::Catalogs, None, None, None)).is_none());
    assert!(tables(&list(ObjectDepth::Schemas, None, None, None)).is_none());
    let all = tables(&list(ObjectDepth::Tables, None, None, None)).unwrap();
    assert_eq!(texts(&*all, "table_name"), ["flat", "flat_2"]);
    assert_eq!(texts(&*all, "table_type"), ["table", "table"]);
    let columns = all.as_struct().column_by_name("table_columns").unwrap();
    assert_eq!(columns.null_count(), 2);

    let one = list(
        ObjectDepth::All,
        Some("flat"),
        Some(vec!["table"]),
        Some("%b%"),
    );
    let columns = within(&*tables(&one).unwrap(), "table_columns").unwrap();
    assert_eq!(texts(&*columns, "column_name"), ["b", "big"]);
    let places = columns
        .as_struct()
        .column_by_name("ordinal_position")
        .unwrap();
    assert_eq!(places.as_primitive::<Int32Type>().values()[..], [2, 6]);
    let views = list(ObjectDepth::All, None, Some(vec!["view"]), None);
    assert_eq!(tables(&views).unwrap().len(), 0);
    let elsewhere = connection
        .get_objects(ObjectDepth::All, Some("other"), None, None, None, None)
        .unwrap();
    assert_eq!(only(elsewhere).num_rows(), 0);
    let types = only(connection.get_table_types().unwrap());
    assert_eq!(types.column(0).as_string::<i32>().value(0), "table");

    let schema = connection.get_table_schema(None, None, "FLAT").unwrap();
    assert_eq!(schema.field(4), &Field::new("e", DataType::Int32, true));
    let missing = connection.get_table_schema(None, None, "missing");
    assert_eq!(why(missing).0, Status::NotFound);
    let elsewhere = connection.get_table_schema(None, Some("main"), "flat");
    assert_eq!(why(elsewhere).0, Status::NotFound);

    // One that cannot be read fails what reads it.
    fs::write(folder.0.join("bad.parquet"), "no Parquet").unwrap();
    assert!(tables(&list(ObjectDepth::Tables, None, None, None)).is_some());
    let unread = connection.get_objects(ObjectDepth::All, None, None, None, None, None);
    let (status, message) = why(unread);
    assert_eq!(status, Status::InvalidArguments);
    assert!(message.contains("bad.parquet"), "{message}");
}
