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
        self.files_of("")
    }

    /// [`Self::files`], of the folder `of` in it.
    fn files_of(&self, of: &str) -> Vec<String> {
        let files = fs::read_dir(self.0.join(of)).unwrap();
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
fn a_file_that_cannot_be_read_is_in_no_way_of_a_with_query_of_its_name() {
    let folder = Folder::new("with", &[("flat.parquet", FLAT)]);
    let mut connection = folder.connection();
    update(&mut connection, "CREATE SCHEMA main").unwrap();
    // In the current schema, and in the database's own folder, where it is looked for next.
    for path in ["main/orders.parquet", "lines.parquet"] {
        fs::write(folder.0.join(path), "no Parquet").unwrap();
    }
    let all = number(&mut connection, "SELECT COUNT(*) FROM flat");
    for name in ["orders", "lines"] {
        let with =
            |of: &str| format!("WITH {name} AS (SELECT * FROM {of}) SELECT COUNT(*) FROM {name}");
        assert_eq!(number(&mut connection, &with("flat")), all);
        // Here the WITH query itself reads the file.
        let (status, message) = why(ask(&mut connection, &with(name)));
        assert_eq!(status, Status::InvalidArguments, "{message}");
        assert!(message.ends_with("not a Parquet file"), "{message}");
    }
}

/// It has rows that nobody would miss, as where a disk is not mounted.
#[cfg(unix)]
#[test]
fn a_folder_with_a_link_that_leads_nowhere_is_not_read_without_it() {
    let files = [("flat.parquet", FLAT), ("orders/jan.parquet", FLAT)];
    let folder = Folder::new("dangling", &files);
    let mut connection = folder.connection();
    let feb = folder.0.join("orders/feb.parquet");
    std::os::unix::fs::symlink(folder.0.join("away/feb.parquet"), &feb).unwrap();
    let (status, message) = why(ask(&mut connection, "SELECT COUNT(*) FROM orders"));
    assert_eq!(status, Status::InvalidArguments, "{message}");
    assert!(message.contains("orders/feb.parquet: "), "{message}");
    let listed = connection.get_objects(ObjectDepth::All, None, None, None, None, None);
    assert_eq!(table_names(only(listed.unwrap())), ["flat"]);

    // With what it leads to, it is a file as any other.
    folder.copy("away/feb.parquet", FLAT);
    let one = number(&mut connection, "SELECT COUNT(*) FROM flat");
    let both = number(&mut connection, "SELECT COUNT(*) FROM orders");
    assert_eq!(both, 2 * one);
}

/// It may be a folder's of a table, which is there again with its disk.
#[cfg(unix)]
#[test]
fn a_link_that_leads_nowhere_is_not_taken_for_nothing() {
    let folder = Folder::new("dangling-folder", &[("flat.parquet", FLAT)]);
    let mut connection = folder.connection();
    for sql in [
        "CREATE SCHEMA s",
        "CREATE TABLE s.beside AS SELECT a FROM flat",
    ] {
        update(&mut connection, sql).expect(sql);
    }
    for link in ["s/orders", "orders", "marts"] {
        let away = folder.0.join("away").join(link);
        std::os::unix::fs::symlink(away, folder.0.join(link)).unwrap();
    }
    let before = (folder.files(), folder.files_of("s"));
    for (sql, link) in [
        ("SELECT * FROM s.orders", "s/orders"),
        ("CREATE TABLE s.orders AS SELECT 1 AS a", "s/orders"),
        (
            "CREATE OR REPLACE TABLE s.orders AS SELECT 1 AS a",
            "s/orders",
        ),
        ("DROP TABLE IF EXISTS s.orders", "s/orders"),
        ("SELECT * FROM orders", "orders"),
        ("DROP TABLE IF EXISTS orders", "orders"),
    ] {
        let (status, message) = why(update(&mut connection, sql));
        assert_eq!(status, Status::InvalidArguments, "{sql}: {message}");
        assert!(message.contains(&format!("/{link}: ")), "{sql}: {message}");
    }
    // One with a schema's name is someone's.
    for sql in [
        "CREATE SCHEMA marts",
        "CREATE SCHEMA IF NOT EXISTS marts",
        "CREATE TABLE marts.t AS SELECT 1 AS a",
        "DROP SCHEMA IF EXISTS marts",
    ] {
        let (status, message) = why(update(&mut connection, sql));
        assert_eq!(status, Status::NotImplemented, "{sql}: {message}");
    }
    assert_eq!((folder.files(), folder.files_of("s")), before);

    // And none is in the way of what has another name.
    let listed = connection.get_objects(ObjectDepth::All, None, None, None, None, None);
    let listed = table_names(only(listed.unwrap()));
    assert_eq!(listed, ["flat", "beside"]);
    let all = number(&mut connection, "SELECT COUNT(*) FROM flat");
    assert_eq!(
        number(&mut connection, "SELECT COUNT(*) FROM s.beside"),
        all
    );
    update(&mut connection, "CREATE TABLE s.more AS SELECT 1 AS a").unwrap();
    update(&mut connection, "DROP TABLE s.more").unwrap();
}

/// `flat` beside three folders that hold a table and that [`shut`] shuts: `private`, a person's, in
/// the database's own folder, `staging/inner`, in a schema, and the schema `closed`.
#[cfg(unix)]
fn beside_shut_folders(test: &str) -> (Folder, ManagedConnection) {
    let files = [("flat.parquet", FLAT), ("private/one.parquet", FLAT)];
    let folder = Folder::new(test, &files);
    let mut connection = folder.connection();
    for sql in [
        "CREATE SCHEMA staging",
        "CREATE SCHEMA closed",
        "CREATE TABLE closed.t AS SELECT 1 AS a",
    ] {
        update(&mut connection, sql).expect(sql);
    }
    folder.copy("staging/inner/one.parquet", FLAT);
    (folder, connection)
}

/// Allow `mode` of each of them: whether that keeps this user, who may be root, out.
#[cfg(unix)]
fn shut(folder: &Folder, mode: u32) -> bool {
    use std::os::unix::fs::PermissionsExt;
    let shut = ["private", "staging/inner", "closed"].map(|name| folder.0.join(name));
    for folder in &shut {
        fs::set_permissions(folder, fs::Permissions::from_mode(mode)).unwrap();
    }
    fs::read(shut[0].join("one.parquet")).is_err() || fs::read_dir(&shut[0]).is_err()
}

/// Not to be read at all, of which only the names are, and of which all but the names is.
#[cfg(unix)]
const SHUT: [u32; 3] = [0o000, 0o400, 0o100];

#[cfg(unix)]
#[test]
fn a_folder_that_cannot_be_read_is_in_no_other_tables_way() {
    let (folder, mut connection) = beside_shut_folders("unread");
    // Nor is a link that leads to itself.
    std::os::unix::fs::symlink("round", folder.0.join("round")).unwrap();
    let round = why(ask(&mut connection, "SELECT * FROM round"));
    assert_eq!(round.0, Status::InvalidArguments, "{}", round.1);
    let all = number(&mut connection, "SELECT COUNT(*) FROM flat");
    for mode in SHUT {
        if !shut(&folder, mode) {
            return;
        }
        assert_eq!(number(&mut connection, "SELECT COUNT(*) FROM flat"), all);
        assert!(connection.get_table_schema(None, None, "flat").is_ok());
        let sql = "CREATE TABLE staging.made AS SELECT a FROM flat";
        assert_eq!(update(&mut connection, sql).unwrap(), Some(all));
        let listed = connection.get_objects(ObjectDepth::All, None, None, None, None, None);
        let listed = table_names(only(listed.unwrap()));
        assert_eq!(listed, ["flat", "made"], "{mode:o}");
        update(&mut connection, "DROP TABLE staging.made").unwrap();
    }
    shut(&folder, 0o700);
}

#[cfg(unix)]
#[test]
fn a_folder_that_cannot_be_read_is_not_taken_for_nothing() {
    let (folder, mut connection) = beside_shut_folders("unread-changes");
    let mut in_closed = folder.connection();
    let current = (OptionConnection::CurrentSchema, "closed".into());
    in_closed.set_option(current.0, current.1).unwrap();
    let before = persons(&folder);
    for mode in SHUT {
        if !shut(&folder, mode) {
            return;
        }
        for (connection, tables) in [
            (
                &mut connection,
                &["private", "staging.inner", "closed.t"][..],
            ),
            (&mut in_closed, &["t", "missing"]),
        ] {
            for table in tables {
                let (status, message) = why(ask(connection, &format!("SELECT * FROM {table}")));
                assert_eq!(
                    status,
                    Status::InvalidArguments,
                    "{mode:o} {table}: {message}"
                );
                assert!(
                    message.contains("Permission denied"),
                    "{mode:o} {table}: {message}"
                );
            }
        }
        let (status, message) = why(connection.get_table_schema(None, None, "private"));
        assert_eq!(status, Status::InvalidArguments, "{mode:o}: {message}");
        for (connection, changes) in [
            (
                &mut connection,
                &[
                    "CREATE SCHEMA private",
                    "CREATE SCHEMA IF NOT EXISTS private",
                    "DROP SCHEMA IF EXISTS private",
                    "DROP TABLE IF EXISTS private",
                    "CREATE TABLE staging.inner AS SELECT 1 AS a",
                    "CREATE OR REPLACE TABLE staging.inner AS SELECT 1 AS a",
                    "DROP TABLE IF EXISTS staging.inner",
                    "CREATE TABLE closed.t AS SELECT 1 AS a",
                    "CREATE OR REPLACE TABLE closed.t AS SELECT 1 AS a",
                    "DROP TABLE IF EXISTS closed.t",
                    "DROP SCHEMA IF EXISTS closed",
                ][..],
            ),
            (
                &mut in_closed,
                &[
                    "CREATE OR REPLACE TABLE t AS SELECT 1 AS a",
                    "DROP TABLE IF EXISTS t",
                ],
            ),
        ] {
            for sql in changes {
                let ran = update(connection, sql);
                assert!(ran.is_err(), "{mode:o} {sql}: {ran:?}");
            }
        }
    }
    shut(&folder, 0o700);
    assert_eq!(persons(&folder), before);
}

#[test]
fn a_name_too_long_for_the_disk_is_a_mistake_and_no_failure_of_the_machine() {
    let folder = Folder::new("long", &[]);
    let mut connection = folder.connection();
    update(&mut connection, "CREATE SCHEMA s").unwrap();
    let name = "n".repeat(300);
    for sql in [
        format!("CREATE SCHEMA {name}"),
        format!("CREATE TABLE s.{name} AS SELECT 1 AS a"),
        format!("CREATE OR REPLACE TABLE s.{name} AS SELECT 1 AS a"),
    ] {
        let (status, message) = why(update(&mut connection, &sql));
        assert_eq!(status, Status::InvalidArguments, "{message}");
    }
    assert_eq!(folder.files(), ["s"]);
}

/// A panic would end the driver for the whole process, and a stack that is full the process.
#[test]
fn a_long_text_ends_nothing_but_its_own_call() {
    let folder = Folder::new("texts", &[("flat.parquet", FLAT)]);
    let mut connection = folder.connection();
    update(&mut connection, "CREATE SCHEMA s").unwrap();
    let sql = format!(
        "CREATE TABLE s.t /* {} */ AS SELECT 1 AS a",
        "x".repeat(70_000)
    );
    assert_eq!(why(update(&mut connection, &sql)).0, Status::NotImplemented);
    let pattern = "%".repeat(1_000_000);
    let listed =
        connection.get_objects(ObjectDepth::Tables, None, None, Some(&pattern), None, None);
    assert_eq!(table_names(only(listed.unwrap())), ["flat"]);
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
            "SELECT a FROM nowhere",
            Status::InvalidArguments,
            "there is no table nowhere",
        ),
        (
            "SELECT a FROM main.flat",
            Status::InvalidArguments,
            "there is no table \"main\".\"flat\"",
        ),
        (
            "SELECT a FROM db.main.flat",
            Status::InvalidArguments,
            "there is no table \"db\".\"main\".\"flat\"",
        ),
        (
            "CREATE VIEW v AS SELECT a FROM flat",
            Status::NotImplemented,
            "CREATE [OR REPLACE] TABLE [schema.]name AS query",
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

    // Where it is wrong is told of the whole statement, not of its query.
    update(&mut connection, "CREATE SCHEMA main").unwrap();
    let sql = "CREATE TABLE t AS WITH RECURSIVE x AS (SELECT 1) SELECT * FROM x";
    let (status, message) = why(update(&mut connection, sql));
    assert_eq!(status, Status::NotImplemented);
    assert!(
        message.contains("WITH RECURSIVE is not supported at 23"),
        "{message}"
    );
    assert_eq!(folder.files_of("main"), [".wcol-schema"]);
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
    let folder = Folder::new("changes", &[("flat.parquet", FLAT)]);
    let mut connection = folder.connection();
    let rows = number(&mut connection, "SELECT COUNT(*) FROM flat");
    let made = "CREATE TABLE made AS (SELECT a, b FROM flat);";
    let (status, message) = why(update(&mut connection, made));
    assert_eq!(
        (status, &message[..]),
        (Status::NotFound, "there is no schema main")
    );
    assert_eq!(update(&mut connection, "CREATE SCHEMA main").unwrap(), None);
    assert_eq!(update(&mut connection, made).unwrap(), Some(rows));
    for name in ["made", "main.made", "\"MAIN\".Made"] {
        let sql = format!("SELECT COUNT(*) FROM {name}");
        assert_eq!(number(&mut connection, &sql), rows);
        let made = format!("CREATE TABLE {name} AS SELECT 1 AS a");
        assert_eq!(why(update(&mut connection, &made)).0, Status::AlreadyExists);
    }

    // Of itself, by another spelling, and by a client that reads what every statement gives.
    let replaced = "create or replace table main.MADE as select a from made where a = 3";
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
    assert_eq!(folder.files_of("main"), [".wcol-schema", "made.parquet"]);

    let (status, message) = why(update(&mut connection, "DROP SCHEMA main"));
    assert_eq!(status, Status::InvalidState);
    assert!(
        message.contains("schema main has made.parquet in it"),
        "{message}"
    );
    assert_eq!(update(&mut connection, "DROP TABLE made").unwrap(), None);
    for (sql, missing) in [
        ("DROP TABLE made", "there is no table made"),
        ("DROP TABLE main.made", "there is no table main.made"),
        ("DROP TABLE other.made", "there is no schema other"),
        ("DROP SCHEMA other", "there is no schema other"),
    ] {
        let told = (Status::NotFound, missing.to_string());
        assert_eq!(why(update(&mut connection, sql)), told);
        let fine = sql.replacen("DROP TABLE", "DROP TABLE IF EXISTS", 1);
        let fine = fine.replacen("DROP SCHEMA", "DROP SCHEMA IF EXISTS", 1);
        assert_eq!(update(&mut connection, &fine).unwrap(), None);
    }
    let again = why(update(&mut connection, "CREATE SCHEMA Main"));
    assert_eq!(
        again,
        (
            Status::AlreadyExists,
            "there is a schema main already".into()
        )
    );
    update(&mut connection, "CREATE SCHEMA IF NOT EXISTS main").unwrap();
    update(&mut connection, "DROP SCHEMA main").unwrap();
    assert_eq!(folder.files(), ["flat.parquet"]);
}

#[test]
fn a_query_reads_tables_of_several_schemas() {
    let folder = Folder::new("schemas", &[("flat.parquet", FLAT)]);
    let mut connection = folder.connection();
    for sql in [
        "CREATE SCHEMA staging",
        "CREATE SCHEMA marts",
        "CREATE TABLE staging.orders AS SELECT a, e FROM flat",
        "CREATE TABLE marts.lines AS SELECT e, big FROM staging.orders JOIN flat USING (e)",
        "CREATE TABLE marts.orders AS WITH orders AS (SELECT * FROM staging.orders) \
         SELECT * FROM orders WHERE a = 3",
    ] {
        update(&mut connection, sql).expect(sql);
    }
    let all = number(&mut connection, "SELECT COUNT(*) FROM flat");
    let sql = "SELECT COUNT(*) FROM staging.orders o JOIN \"marts\".\"lines\" l ON o.e = l.e";
    assert_eq!(number(&mut connection, sql), all);
    let sql = "SELECT MAX(marts.orders.a) FROM staging.orders JOIN marts.orders \
               ON staging.orders.e = marts.orders.e";
    assert_eq!(number(&mut connection, sql), 3);

    // A table named alone is the current schema's, and then the database's own.
    assert_eq!(
        why(ask(&mut connection, "SELECT a FROM orders")).0,
        Status::InvalidArguments
    );
    let current = |connection: &ManagedConnection| {
        connection
            .get_option_string(OptionConnection::CurrentSchema)
            .unwrap()
    };
    assert_eq!(current(&connection), "main");
    let set = |connection: &mut ManagedConnection, name: &str| {
        connection.set_option(OptionConnection::CurrentSchema, name.into())
    };
    set(&mut connection, "Marts").unwrap();
    assert_eq!(current(&connection), "marts");
    assert_eq!(number(&mut connection, "SELECT MIN(a) FROM orders"), 3);
    assert_eq!(number(&mut connection, "SELECT COUNT(*) FROM flat"), all);
    update(&mut connection, "CREATE TABLE flat AS SELECT 7 AS a").unwrap();
    assert_eq!(number(&mut connection, "SELECT MAX(a) FROM flat"), 7);
    update(&mut connection, "DROP TABLE flat").unwrap();
    assert_eq!(number(&mut connection, "SELECT COUNT(*) FROM flat"), all);
    assert_eq!(
        why(set(&mut connection, "../marts")).0,
        Status::NotImplemented
    );
    assert_eq!(current(&connection), "marts");
}

/// What a person has in the database's folder, by its path there.
fn persons(folder: &Folder) -> Vec<(PathBuf, Vec<u8>)> {
    let (mut files, mut folders) = (Vec::new(), vec![folder.0.clone()]);
    while let Some(of) = folders.pop() {
        for entry in fs::read_dir(of).unwrap() {
            let path = entry.unwrap().path();
            match path.is_dir() {
                true => folders.push(path),
                false => files.push((path.clone(), fs::read(path).unwrap())),
            }
        }
    }
    files.sort();
    files
}

#[test]
fn what_the_driver_did_not_make_it_does_not_change() {
    let files = [
        ("flat.parquet", FLAT),
        ("parts/1.parquet", FLAT),
        ("mine/orders.parquet", FLAT),
    ];
    let folder = Folder::new("persons", &files);
    fs::write(folder.0.join("mine/notes.txt"), "mine").unwrap();
    fs::create_dir(folder.0.join("hidden")).unwrap();
    fs::write(folder.0.join("hidden/.keep"), "").unwrap();
    fs::write(folder.0.join("file"), "mine").unwrap();
    let before = persons(&folder);
    let mut connection = folder.connection();
    update(&mut connection, "CREATE SCHEMA main").unwrap();

    for sql in [
        // In the database's own folder, as a table named alone may be.
        "DROP TABLE flat",
        "DROP TABLE IF EXISTS flat",
        "DROP TABLE parts",
        // In a folder that the driver did not make, which no statement makes a schema.
        "CREATE TABLE mine.orders AS SELECT a FROM flat",
        "CREATE OR REPLACE TABLE mine.orders AS SELECT a FROM flat",
        "CREATE TABLE mine.new AS SELECT a FROM flat",
        "DROP TABLE mine.orders",
        "DROP TABLE IF EXISTS mine.orders",
        "CREATE SCHEMA mine",
        "CREATE SCHEMA IF NOT EXISTS mine",
        "DROP SCHEMA mine",
        "DROP SCHEMA IF EXISTS mine",
        "CREATE SCHEMA hidden",
        "CREATE SCHEMA file",
        "DROP SCHEMA file",
        // By names that lead out of a schema.
        "CREATE OR REPLACE TABLE \"../flat\" AS SELECT a FROM flat",
        "CREATE OR REPLACE TABLE main.\"../flat\" AS SELECT a FROM flat",
        "CREATE OR REPLACE TABLE \"..\".flat AS SELECT a FROM flat",
        "CREATE OR REPLACE TABLE \".\".flat AS SELECT a FROM flat",
        "CREATE OR REPLACE TABLE \"main/../mine\".orders AS SELECT a FROM flat",
        "DROP TABLE main.\"../flat\"",
        "DROP TABLE \"..\".flat",
        "DROP SCHEMA \".\"",
        "DROP SCHEMA \"..\"",
    ] {
        let (status, message) = why(update(&mut connection, sql));
        assert_eq!(status, Status::NotImplemented, "{sql}: {message}");
    }
    update(&mut connection, "DROP SCHEMA main").unwrap();
    assert_eq!(persons(&folder), before);
    assert_eq!(
        folder.files(),
        ["file", "flat.parquet", "hidden", "mine", "parts"]
    );

    // Named alone, a new table is in the current schema, and a person's of its name stays.
    update(&mut connection, "CREATE SCHEMA main").unwrap();
    let sql = "CREATE OR REPLACE TABLE flat AS SELECT a FROM flat";
    update(&mut connection, sql).unwrap();
    update(&mut connection, sql).unwrap();
    update(&mut connection, "DROP TABLE flat").unwrap();
    update(&mut connection, "DROP SCHEMA main").unwrap();
    assert_eq!(persons(&folder), before);
}

#[test]
#[cfg(unix)]
fn a_link_leads_the_driver_to_no_change_elsewhere() {
    use std::os::unix::fs::symlink;
    let other = Folder::new("links-other", &[("orders.parquet", FLAT)]);
    // A schema of another database, and so with a mark.
    update(&mut other.connection(), "CREATE SCHEMA main").unwrap();
    update(
        &mut other.connection(),
        "CREATE TABLE t AS SELECT a FROM orders",
    )
    .unwrap();
    let before = persons(&other);

    let folder = Folder::new("links", &[]);
    symlink(other.0.join("main"), folder.0.join("linked")).unwrap();
    symlink(other.0.join("nowhere"), folder.0.join("broken")).unwrap();
    let mut connection = folder.connection();
    for sql in [
        "DROP TABLE linked.t",
        "CREATE OR REPLACE TABLE linked.t AS SELECT 1 AS a",
        "CREATE SCHEMA linked",
        "DROP SCHEMA linked",
        "CREATE SCHEMA broken",
    ] {
        let (status, message) = why(update(&mut connection, sql));
        assert_eq!(status, Status::NotImplemented, "{sql}: {message}");
    }
    // A folder is no schema by a link to a mark.
    fs::create_dir(folder.0.join("marked")).unwrap();
    symlink(
        other.0.join("main/.wcol-schema"),
        folder.0.join("marked/.wcol-schema"),
    )
    .unwrap();
    let sql = "CREATE TABLE marked.t AS SELECT 1 AS a";
    assert_eq!(why(update(&mut connection, sql)).0, Status::NotImplemented);

    // In a schema, the link goes, and never what it leads to.
    update(&mut connection, "CREATE SCHEMA main").unwrap();
    let link = folder.0.join("main/t.parquet");
    for sql in ["CREATE OR REPLACE TABLE t AS SELECT 1 AS a", "DROP TABLE t"] {
        symlink(other.0.join("orders.parquet"), &link).unwrap();
        assert!(number(&mut connection, "SELECT COUNT(*) FROM t") > 1);
        update(&mut connection, sql).unwrap();
        assert!(!link.is_symlink());
        let _ = fs::remove_file(&link);
    }
    assert_eq!(persons(&other), before);
}

/// Each of several connections makes one schema and one table at once, as programs that start
/// together do.
#[test]
fn connections_that_make_one_schema_and_table_at_once_agree() {
    let folder = Folder::new("at-once", &[("flat.parquet", FLAT)]);
    let run = |sql: &'static str| {
        let ran: Vec<_> = (0..4)
            .map(|_| {
                let mut connection = folder.connection();
                spawn(move || update(&mut connection, sql).map_err(|why| why.status))
            })
            .collect();
        ran.into_iter()
            .map(|ran| ran.join().unwrap())
            .collect::<Vec<_>>()
    };
    let once = |ran: Vec<Result<Option<i64>, Status>>| {
        let exists = |ran: &&_| **ran == Err(Status::AlreadyExists);
        assert_eq!(ran.iter().filter(exists).count(), 3, "{ran:?}");
        assert_eq!(ran.iter().flatten().count(), 1, "{ran:?}");
    };
    for _ in 0..10 {
        once(run("CREATE SCHEMA main"));
        let fine = run("CREATE SCHEMA IF NOT EXISTS main");
        assert!(fine.iter().all(Result::is_ok), "{fine:?}");
        once(run("CREATE TABLE t AS SELECT a FROM flat"));
        let replaced = run("CREATE OR REPLACE TABLE t AS SELECT a FROM flat");
        assert!(replaced.iter().all(Result::is_ok), "{replaced:?}");
        assert_eq!(folder.files_of("main"), [".wcol-schema", "t.parquet"]);
        update(&mut folder.connection(), "DROP TABLE t").unwrap();
        update(&mut folder.connection(), "DROP SCHEMA main").unwrap();
    }
}

/// More rows than an answer has made ahead of its reader.
const MANY: i64 = 40_000_000;

fn many(folder: &Folder) -> ManagedConnection {
    let mut connection = folder.connection();
    update(&mut connection, "CREATE SCHEMA IF NOT EXISTS main").unwrap();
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
        .open(folder.0.join("main/t.parquet"));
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

/// The names of the tables that `GetObjects` listed, one schema's after another's.
fn table_names(listed: RecordBatch) -> Vec<String> {
    let listed = arrow_array::StructArray::from(listed);
    let schemas = within(&listed, "catalog_db_schemas").unwrap();
    let tables = schemas.as_struct().column_by_name("db_schema_tables");
    texts(tables.unwrap().as_list::<i32>().values(), "table_name")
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
    for elsewhere in ["main", "..", "a b"] {
        let elsewhere = connection.get_table_schema(None, Some(elsewhere), "flat");
        assert_eq!(why(elsewhere).0, Status::NotFound);
    }

    // One that cannot be read fails what reads it.
    fs::write(folder.0.join("bad.parquet"), "no Parquet").unwrap();
    assert!(tables(&list(ObjectDepth::Tables, None, None, None)).is_some());
    let unread = connection.get_objects(ObjectDepth::All, None, None, None, None, None);
    let (status, message) = why(unread);
    assert_eq!(status, Status::InvalidArguments);
    assert!(message.contains("bad.parquet"), "{message}");
}

#[test]
fn schemas_are_listed_by_name_beside_what_is_in_none() {
    let folder = Folder::new(
        "listed",
        &[("flat.parquet", FLAT), ("parts/1.parquet", FLAT)],
    );
    let mut connection = folder.connection();
    for sql in [
        "CREATE SCHEMA marts",
        "CREATE SCHEMA empty",
        "CREATE TABLE marts.flat AS SELECT big FROM flat",
        "CREATE TABLE marts.lines AS SELECT e FROM flat",
    ] {
        update(&mut connection, sql).unwrap();
    }
    // Each schema's name, with its tables and their columns.
    let list = |schema: Option<&str>, table: Option<&str>| {
        let listed = connection.get_objects(ObjectDepth::All, None, schema, table, None, None);
        let listed = arrow_array::StructArray::from(only(listed.unwrap()));
        let schemas = within(&listed, "catalog_db_schemas").unwrap();
        let schemas = schemas.as_struct();
        let names = schemas.column_by_name("db_schema_name").unwrap();
        let tables = schemas.column_by_name("db_schema_tables").unwrap();
        let each = |at: usize| {
            let name = names
                .is_valid(at)
                .then(|| names.as_string::<i32>().value(at));
            let tables = tables.as_list::<i32>().value(at);
            format!(
                "{}: {}",
                name.unwrap_or("-"),
                texts(&*tables, "table_name").join(" ")
            )
        };
        (0..schemas.len()).map(each).collect::<Vec<_>>()
    };
    assert_eq!(
        list(None, None),
        ["-: flat parts", "empty: ", "marts: flat lines"]
    );
    assert_eq!(list(Some("mar%"), Some("l%")), ["marts: lines"]);
    assert_eq!(list(Some(""), None), ["-: flat parts"]);
    let columns = |schema, table| {
        let schema = connection.get_table_schema(None, schema, table).unwrap();
        let names = schema.fields().iter().map(|field| field.name().clone());
        names.collect::<Vec<_>>()
    };
    assert_eq!(columns(Some("marts"), "flat"), ["big"]);
    assert_eq!(columns(None, "FLAT").len(), 6);
    assert_eq!(columns(Some(""), "flat").len(), 6);
    let missing = connection.get_table_schema(None, Some("marts"), "parts");
    assert_eq!(why(missing).0, Status::NotFound);
}
