//! ADBC's objects over a [`Folder`]: a database, its connections, their statements. A connection
//! holds nothing but the folder and the name of a schema, so any number run at once, each query
//! within its own memory.

use std::collections::HashSet;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use adbc_core::error::{Error, Result, Status};
use adbc_core::options::{
    InfoCode, ObjectDepth, OptionConnection, OptionDatabase, OptionStatement, OptionValue,
};
use adbc_core::{CancelHandle, Optionable, PartitionedResult};
use arrow_array::{RecordBatch, RecordBatchIterator, RecordBatchReader};
use arrow_schema::{ArrowError, Schema};
use wcol_arrow::{answer_schema, record_batches};
use wcol_data::error::{ErrorClass, WcolError};

use crate::change::{dropped, Unchanged};
use crate::folder::Folder;
use crate::names::SchemaName;
use crate::objects::{self, Asked};
use crate::session::Session;
use crate::statement;

type Reader = Box<dyn RecordBatchReader + Send>;

/// `why`, as a client is told it: in WCOL's words, by what it means for whoever asked.
fn failed(why: WcolError) -> Error {
    let status = match why.class() {
        ErrorClass::Refused => Status::NotImplemented,
        ErrorClass::BadInput => Status::InvalidArguments,
        ErrorClass::Retryable => Status::IO,
        ErrorClass::Bug => Status::Internal,
    };
    Error::with_message_and_status(why.to_string(), status)
}

/// What ended an answer's record batches: WCOL's own failure, or one of Arrow's.
fn unread(why: ArrowError) -> Error {
    failed(match why {
        ArrowError::ExternalError(why) => match why.downcast::<WcolError>() {
            Ok(why) => *why,
            Err(why) => why.to_string().into(),
        },
        why => why.to_string().into(),
    })
}

fn unsupported(what: &str) -> Error {
    let why = format!("WCOL's ADBC driver has no {what}");
    Error::with_message_and_status(why, Status::NotImplemented)
}

/// Why a statement changed nothing.
fn unchanged(why: Unchanged) -> Error {
    let (why, status) = match why {
        Unchanged::Exists(what) => (format!("there is a {what} already"), Status::AlreadyExists),
        Unchanged::Missing(what) => (format!("there is no {what}"), Status::NotFound),
        Unchanged::InUse(why) => (why, Status::InvalidState),
        Unchanged::Failed(why) => return failed(why),
    };
    Error::with_message_and_status(why, status)
}

/// Make `$object` one of ADBC's that takes options by `$set`, and tells those that are text by
/// `$get`.
macro_rules! options {
    ($object:ty, $option:ty, $set:expr, $get:expr) => {
        impl Optionable for $object {
            type Option = $option;

            fn set_option(&mut self, key: $option, value: OptionValue) -> Result<()> {
                let set: fn(&mut Self, $option, OptionValue) -> Result<()> = $set;
                set(self, key, value)
            }

            fn get_option_string(&self, key: $option) -> Result<String> {
                let get: fn(&Self, &$option) -> Option<String> = $get;
                get(self, &key).ok_or_else(|| untold(key.as_ref()))
            }

            fn get_option_bytes(&self, key: $option) -> Result<Vec<u8>> {
                Err(untold(key.as_ref()))
            }

            fn get_option_int(&self, key: $option) -> Result<i64> {
                Err(untold(key.as_ref()))
            }

            fn get_option_double(&self, key: $option) -> Result<f64> {
                Err(untold(key.as_ref()))
            }
        }
    };
}

fn untold(key: &str) -> Error {
    Error::with_message_and_status(format!("the option {key} is not set"), Status::NotFound)
}

fn no_option(key: impl AsRef<str>) -> Error {
    unsupported(&format!("option {}, or not this value of it", key.as_ref()))
}

#[derive(Default)]
pub struct Driver;

impl adbc_core::Driver for Driver {
    type DatabaseType = Database;

    fn new_database(&mut self) -> Result<Database> {
        self.new_database_with_opts([])
    }

    fn new_database_with_opts(
        &mut self,
        options: impl IntoIterator<Item = (OptionDatabase, OptionValue)>,
    ) -> Result<Database> {
        let mut folder = None;
        for option in options {
            match option {
                (OptionDatabase::Uri, OptionValue::String(path)) => {
                    folder = Some(Folder::open(&path).map_err(failed)?);
                }
                (key, _) => return Err(no_option(key)),
            }
        }
        let missing = || {
            let why = "a database is a folder of Parquet files: give its path as the option uri";
            Error::with_message_and_status(why, Status::InvalidArguments)
        };
        Ok(Database(folder.ok_or_else(missing)?))
    }
}

pub struct Database(Folder);

options!(
    Database,
    OptionDatabase,
    |_, key, _| Err(no_option(key)),
    |_, _| None
);

impl adbc_core::Database for Database {
    type ConnectionType = Connection;

    fn new_connection(&self) -> Result<Connection> {
        Ok(Connection(Session {
            folder: self.0.clone(),
            schema: SchemaName::default(),
        }))
    }

    fn new_connection_with_opts(
        &self,
        options: impl IntoIterator<Item = (OptionConnection, OptionValue)>,
    ) -> Result<Connection> {
        let mut connection = self.new_connection()?;
        for (key, value) in options {
            connection.set_option(key, value)?;
        }
        Ok(connection)
    }
}

pub struct Connection(Session);

options!(
    Connection,
    OptionConnection,
    |connection, key, value| match (&key, value) {
        // Each statement is by itself, so a client that asks for that has it.
        (OptionConnection::AutoCommit, OptionValue::String(on)) if on == "true" => Ok(()),
        // One that is not there yet may be made.
        (OptionConnection::CurrentSchema, OptionValue::String(name)) => {
            connection.0.schema = SchemaName::new(&name).map_err(failed)?;
            Ok(())
        }
        _ => Err(no_option(key)),
    },
    |connection, key| match key {
        OptionConnection::AutoCommit => Some("true".into()),
        OptionConnection::CurrentSchema => Some(connection.0.schema.as_str().into()),
        _ => None,
    }
);

impl Connection {
    fn no_transaction() -> Error {
        let why = "there is no transaction: each statement is committed as it ends";
        Error::with_message_and_status(why, Status::InvalidState)
    }
}

impl adbc_core::Connection for Connection {
    type StatementType = Statement;

    fn new_statement(&mut self) -> Result<Statement> {
        Ok(Statement {
            session: self.0.clone(),
            sql: None,
            latest: Latest::default(),
        })
    }

    fn get_info(&self, _: Option<HashSet<InfoCode>>) -> Result<Reader> {
        Err(unsupported("GetInfo"))
    }

    fn get_objects(
        &self,
        depth: ObjectDepth,
        catalog: Option<&str>,
        db_schema: Option<&str>,
        table: Option<&str>,
        table_types: Option<Vec<&str>>,
        column: Option<&str>,
    ) -> Result<Reader> {
        let asked = Asked {
            depth,
            catalog,
            db_schema,
            table,
            table_types,
            column,
        };
        let listed = objects::list(&self.0.folder, &asked).map_err(failed)?;
        Ok(one(listed))
    }

    fn get_table_schema(
        &self,
        catalog: Option<&str>,
        db_schema: Option<&str>,
        name: &str,
    ) -> Result<Schema> {
        let table = match catalog.is_none_or(str::is_empty) {
            true => self.0.table(db_schema, name).map_err(failed)?,
            false => None,
        };
        let missing = || unchanged(Unchanged::Missing(format!("table {name}")));
        objects::columns(table.ok_or_else(missing)?).map_err(failed)
    }

    fn get_table_types(&self) -> Result<Reader> {
        Ok(one(objects::table_types().map_err(failed)?))
    }

    fn get_statistic_names(&self) -> Result<Reader> {
        Err(unsupported("GetStatisticNames"))
    }

    fn get_statistics(
        &self,
        _: Option<&str>,
        _: Option<&str>,
        _: Option<&str>,
        _: bool,
    ) -> Result<Reader> {
        Err(unsupported("GetStatistics"))
    }

    fn commit(&mut self) -> Result<()> {
        Err(Self::no_transaction())
    }

    fn rollback(&mut self) -> Result<()> {
        Err(Self::no_transaction())
    }

    fn read_partition(&self, _: impl AsRef<[u8]>) -> Result<Reader> {
        Err(unsupported("partitions"))
    }
}

/// `batch`, to be read.
fn one(batch: RecordBatch) -> Reader {
    let schema = batch.schema();
    Box::new(RecordBatchIterator::new([Ok(batch)], schema))
}

pub struct Statement {
    session: Session,
    sql: Option<String>,
    latest: Latest,
}

options!(
    Statement,
    OptionStatement,
    |_, key, _| Err(no_option(key)),
    |_, _| None
);

/// What stops the latest run of a statement. Each has a flag of its own, as an answer that its
/// reader lets go of sets it.
#[derive(Clone, Default)]
struct Latest(Arc<Mutex<Arc<AtomicBool>>>);

impl Latest {
    fn flag(&self) -> MutexGuard<'_, Arc<AtomicBool>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn begin(&self) -> Arc<AtomicBool> {
        let stop = Arc::default();
        *self.flag() = Arc::clone(&stop);
        stop
    }
}

impl CancelHandle for Latest {
    fn try_cancel(&self) -> Result<()> {
        self.flag().store(true, Ordering::Relaxed);
        Ok(())
    }
}

/// What a statement came to.
enum Ran {
    Answer(Reader),
    /// It changed a table or a schema: the rows it wrote.
    Changed(Option<u64>),
}

impl Ran {
    fn reader(self) -> Reader {
        match self {
            Self::Answer(reader) => reader,
            Self::Changed(_) => one(RecordBatch::new_empty(Arc::new(Schema::empty()))),
        }
    }

    /// The rows it wrote, once it is done.
    fn rows(self) -> Result<Option<i64>> {
        match self {
            Self::Changed(rows) => Ok(rows.and_then(|rows| rows.try_into().ok())),
            // It has nobody to read it, but may still fail.
            Self::Answer(mut reader) => match reader.find_map(|batch| batch.err()) {
                Some(why) => Err(unread(why)),
                None => Ok(None),
            },
        }
    }
}

impl Statement {
    fn sql(&self) -> Result<&str> {
        let unset = || Error::with_message_and_status("no SQL is set", Status::InvalidState);
        self.sql.as_deref().ok_or_else(unset)
    }

    /// Run it, and make of what it came to what `end` does.
    fn run<T>(&self, end: impl FnOnce(Ran) -> Result<T>) -> Result<T> {
        let stop = self.latest.begin();
        let ended = self.run_until(&stop).and_then(end);
        // Whoever stopped it is told so, and not what that broke.
        ended.map_err(|why| match stop.load(Ordering::Relaxed) {
            true => Error::with_message_and_status("the query was cancelled", Status::Cancelled),
            false => why,
        })
    }

    fn run_until(&self, stop: &Arc<AtomicBool>) -> Result<Ran> {
        use statement::Statement::{CreateSchema, CreateTable, DropSchema, DropTable, Query};
        let (session, folder) = (&self.session, &self.session.folder);
        let changed = match statement::Statement::read(self.sql()?).map_err(failed)? {
            Query(sql) => return self.answer(sql, stop).map(Ran::Answer),
            CreateTable {
                at,
                existing,
                query,
            } => (session.create_table(&at, existing, &query, stop)).map(Some),
            DropTable { at, missing } => dropped(session.drop_table(&at), missing).map(|()| None),
            CreateSchema { schema, existing } => {
                folder.make_schema(&schema, existing).map(|()| None)
            }
            DropSchema { schema, missing } => {
                let schema = folder.schema(&schema);
                dropped(schema.and_then(|schema| schema.drop()), missing).map(|()| None)
            }
        };
        changed.map(Ran::Changed).map_err(unchanged)
    }

    /// The answer of `sql`, which runs as it is read. Its first batch is waited for: most of what
    /// can fail has failed by then, and can still be told by its status, which a stream has not.
    fn answer(&self, sql: &str, stop: &Arc<AtomicBool>) -> Result<Reader> {
        let (query, threads) = self.session.query(sql).map_err(failed)?;
        let mut batches = record_batches(query, threads, Arc::clone(stop)).map_err(failed)?;
        let schema = batches.schema();
        let first = batches.next().transpose().map_err(unread)?;
        let batches = first.map(Ok).into_iter().chain(batches);
        Ok(Box::new(RecordBatchIterator::new(batches, schema)))
    }
}

impl adbc_core::Statement for Statement {
    fn bind(&mut self, _: RecordBatch) -> Result<()> {
        Err(unsupported("parameters"))
    }

    fn bind_stream(&mut self, _: Reader) -> Result<()> {
        Err(unsupported("parameters"))
    }

    fn execute(&mut self) -> Result<Reader> {
        self.run(|ran| Ok(ran.reader()))
    }

    fn execute_update(&mut self) -> Result<Option<i64>> {
        self.run(Ran::rows)
    }

    fn execute_schema(&mut self) -> Result<Schema> {
        let (query, threads) = self.session.query(self.sql()?).map_err(failed)?;
        let schema = answer_schema(query, threads).map_err(failed)?;
        Ok(Schema::clone(&schema))
    }

    fn execute_partitions(&mut self) -> Result<PartitionedResult> {
        Err(unsupported("partitions"))
    }

    fn get_parameter_schema(&self) -> Result<Schema> {
        Err(unsupported("parameters"))
    }

    fn prepare(&mut self) -> Result<()> {
        // A plan is made for each run, of the tables as they are then.
        self.sql().map(|_| ())
    }

    fn set_sql_query(&mut self, sql: impl AsRef<str>) -> Result<()> {
        self.sql = Some(sql.as_ref().into());
        Ok(())
    }

    fn set_substrait_plan(&mut self, _: impl AsRef<[u8]>) -> Result<()> {
        Err(unsupported("Substrait plans"))
    }

    fn get_cancel_handle(&self) -> Box<dyn CancelHandle> {
        Box::new(self.latest.clone())
    }
}

#[cfg(test)]
mod tests {
    use adbc_core::{Connection as _, Database as _, Driver as _, Statement as _};

    use super::*;

    /// As `execute_update` runs it, but for the cancel, which comes when the answer has begun.
    #[test]
    fn a_query_cancelled_after_its_first_batch_says_so() {
        // 28 billion rows.
        let rows = concat!(env!("CARGO_MANIFEST_DIR"), "/../../tests/fixtures/rows");
        let uri = (OptionDatabase::Uri, rows.into());
        let database = Driver.new_database_with_opts([uri]).unwrap();
        let mut statement = database.new_connection().unwrap().new_statement().unwrap();
        statement
            .set_sql_query("SELECT v FROM billions_of_rows")
            .unwrap();
        let ended = statement.run(|ran| {
            assert!(matches!(ran, Ran::Answer(_)));
            statement.get_cancel_handle().try_cancel()?;
            ran.rows()
        });
        assert_eq!(ended.unwrap_err().status, Status::Cancelled);
    }

    #[test]
    fn each_class_of_failure_has_its_status_and_its_words() {
        for (class, status) in [
            (ErrorClass::Refused, Status::NotImplemented),
            (ErrorClass::BadInput, Status::InvalidArguments),
            (ErrorClass::Retryable, Status::IO),
            (ErrorClass::Bug, Status::Internal),
        ] {
            let why = WcolError::new(class, "the words");
            let told = unread(ArrowError::ExternalError(Box::new(why)));
            assert_eq!(told, Error::with_message_and_status("the words", status));
        }
    }
}
