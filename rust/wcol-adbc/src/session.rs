//! What a connection has: the database's folder, and the one schema in which a table named alone is
//! looked for first, and made.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::atomic::AtomicBool;

use wcol::export::{Progress, Target, Unfinished};
use wcol::package::{part_of_memory, Connection, Files, Named};
use wcol::query::Query;
use wcol::{Executor, Threads};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::stop::Until;
use wcol_plan::plan::iceberg_table::{tables_read, NamedTable};

use crate::change::{in_own_folder, Existing, Held, There, Unchanged};
use crate::folder::{named, Folder, Table};
use crate::names::SchemaName;
use crate::statement::At;

/// Of what the process may use, one of so many parts is a query's memory, as the Python package
/// has it.
const MEMORY_PARTS: u64 = 4;

#[derive(Clone, Debug)]
pub struct Session {
    pub folder: Folder,
    pub schema: SchemaName,
}

impl Session {
    /// The table `name` of `schema`, or, of none that is said, of this connection's and then the
    /// database's own. The schema `""` is the database's own.
    pub fn table(&self, schema: Option<&str>, name: &str) -> WcolResult<Option<Table>> {
        let of_schema = |schema: &SchemaName| {
            Ok::<_, WcolError>(match self.folder.there(schema)? {
                There::Schema(schema) => named(schema.tables()?, name),
                There::Nothing | There::Other => None,
            })
        };
        let own = || Ok(named(self.folder.tables()?, name));
        match schema {
            Some("") => own(),
            // One that no schema can have is of none.
            Some(schema) => SchemaName::new(schema).map_or(Ok(None), |schema| of_schema(&schema)),
            None => match of_schema(&self.schema)? {
                Some(table) => Ok(Some(table)),
                None => own(),
            },
        }
    }

    /// `sql` as a query of the tables that it names, and the threads it runs on. The others are
    /// not opened, so that one that cannot be read is in no other's way.
    pub fn query(&self, sql: &str) -> WcolResult<(Query, Threads)> {
        let mut read = Vec::new();
        for table in tables_read(sql)? {
            let found = match &table.within[..] {
                [] => self.table(None, &table.name)?,
                [schema] => self.table(Some(schema), &table.name)?,
                _ => None,
            };
            match found {
                Some(found) => read.push(as_named(table.called(), found)),
                // It may be a query of the WITH.
                None if table.within.is_empty() => {}
                None => return Err(no_table(&table)),
            }
        }
        query_of(read, sql)
    }

    /// Make the table `at` of `sql`'s rows, until `stop` is set: how many they are.
    pub fn create_table(
        &self,
        at: &At,
        existing: Existing,
        sql: &str,
        stop: &AtomicBool,
    ) -> Result<u64, Unchanged> {
        let schema = self
            .folder
            .schema(at.schema.as_ref().unwrap_or(&self.schema))?;
        schema.create(&at.table, existing, |to: &Path| {
            let (query, threads) = self.query(sql)?;
            let begin = |target| Unfinished::begin(target, &Progress::default());
            let to = Target::File(to.into());
            let exported = query.export(to, None, Executor::Threads(threads), stop, begin)?;
            Ok(exported.written.rows)
        })
    }

    pub fn drop_table(&self, at: &At) -> Result<(), Unchanged> {
        if let Some(schema) = &at.schema {
            return self.folder.schema(schema)?.drop_table(&at.table);
        }
        // The one that a query would read, which may not be the driver's to drop.
        let name = &at.table;
        if let There::Schema(schema) = self.folder.there(&self.schema)? {
            match schema.drop_table(name) {
                Err(Unchanged::Missing(_)) => {}
                dropped => return dropped,
            }
        }
        Err(match named(self.folder.tables()?, name.as_str()) {
            Some(_) => in_own_folder(name),
            None => Unchanged::Missing(format!("table {name}")),
        })
    }
}

fn no_table(table: &NamedTable) -> WcolError {
    let why = format!("there is no table {}", table.called());
    WcolError::new(ErrorClass::BadInput, why)
}

/// `table` for a query that calls it `name`.
fn as_named(name: String, table: Table) -> Named {
    let files = match table.held {
        Held::File(file) => vec![file],
        Held::Folder(files) => files,
    };
    (name, files, BTreeMap::new())
}

/// A query of every column of `table`, and the threads it runs on.
pub fn whole(table: Table) -> WcolResult<(Query, Threads)> {
    query_of(vec![as_named("t".into(), table)], "SELECT * FROM t")
}

fn query_of(tables: Vec<Named>, sql: &str) -> WcolResult<(Query, Threads)> {
    let memory = part_of_memory(MEMORY_PARTS);
    Connection::new(tables, Files::Here).query(sql.into(), None, memory, &Until::Never)
}
