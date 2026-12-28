//! A database: a folder on this machine. `orders.parquet` in it is the table `orders`, and so is a
//! folder `orders` of Parquet files. There is no other record of what tables there are.
//!
//! A table that the driver makes is one file, which gets its name once it is whole. A rename puts
//! it in the place of the one before, so a query reads the old table or the new: whoever has the
//! old file open reads it to its end.

use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;
use std::time::SystemTime;

use wcol::export::{Progress, Target, Unfinished};
use wcol::package::{part_of_memory, Connection, Files, Named};
use wcol::query::Query;
use wcol::{Executor, Threads};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::stop::Until;
use wcol_plan::plan::iceberg_table::tables_named;

use crate::statement::Existing;

/// Of what the process may use, one of so many parts is a query's memory, as the Python package
/// has it.
const MEMORY_PARTS: u64 = 4;

#[derive(Clone, Debug)]
pub struct Folder(PathBuf);

/// A table, by where its rows are.
pub struct Table {
    pub name: String,
    held: Held,
}

enum Held {
    File(PathBuf),
    /// In order, one at least.
    Folder(Vec<PathBuf>),
}

/// Why a table was not made or dropped.
pub enum Unchanged {
    /// There is one of its name already.
    Exists,
    /// There is none of its name.
    Missing,
    Failed(WcolError),
}

impl From<WcolError> for Unchanged {
    fn from(why: WcolError) -> Self {
        Self::Failed(why)
    }
}

impl Folder {
    pub fn open(path: &str) -> WcolResult<Self> {
        // Whole, as the process may go to another folder.
        let whole = fs::canonicalize(path).map_err(|err| failed(Path::new(path), &err))?;
        if !whole.is_dir() {
            let why = format!("{path}: a database is a folder, and this is a file");
            return Err(WcolError::new(ErrorClass::BadInput, why));
        }
        Ok(Self(whole))
    }

    /// Its tables, by name. A name that is hidden or not text is no table's.
    pub fn tables(&self) -> WcolResult<Vec<Table>> {
        let mut tables = Vec::new();
        for (name, path) in entries(&self.0)? {
            if path.is_dir() {
                let files = entries(&path)?.into_iter();
                let files: Vec<PathBuf> = files
                    .filter(|(name, path)| parquet(name).is_some() && path.is_file())
                    .map(|(_, path)| path)
                    .collect();
                if !files.is_empty() {
                    let held = Held::Folder(files);
                    tables.push(Table { name, held });
                }
            } else if let Some(name) = parquet(&name) {
                tables.push(Table {
                    name: name.into(),
                    held: Held::File(path),
                });
            }
        }
        tables.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(tables)
    }

    /// The table that SQL calls `name`, which is so in any case.
    pub fn table(&self, name: &str) -> WcolResult<Option<Table>> {
        let mut tables = self.tables()?.into_iter();
        Ok(tables.find(|table| table.name.eq_ignore_ascii_case(name)))
    }

    /// `sql` as a query of the tables that it names, and the threads it runs on. The others are
    /// not opened, so that one that cannot be read is in no other's way.
    pub fn query(&self, sql: &str) -> WcolResult<(Query, Threads)> {
        let read = tables_named(sql)?;
        let is_read = |table: &Table| {
            read.iter()
                .any(|name| table.name.eq_ignore_ascii_case(name))
        };
        let tables = self.tables()?.into_iter().filter(is_read);
        let tables = tables.map(Table::named).collect();
        Connection::new(tables, Files::Here).query(
            sql.into(),
            None,
            part_of_memory(MEMORY_PARTS),
            &Until::Never,
        )
    }

    /// Make the table `name` of `sql`'s rows, until `stop` is set: how many they are.
    pub fn create(
        &self,
        name: &str,
        existing: Existing,
        sql: &str,
        stop: &AtomicBool,
    ) -> Result<u64, Unchanged> {
        let new = self.0.join(format!("{}.parquet", file_name(name)?));
        let export = |to: &Path| {
            let (query, threads) = self.query(sql)?;
            let begin = |target| Unfinished::begin(target, &Progress::default());
            let to = Target::File(to.into());
            let exported = query.export(to, None, Executor::Threads(threads), stop, begin)?;
            Ok::<_, WcolError>(exported.written.rows)
        };
        let to = match (self.table(name)?, existing) {
            (Some(_), Existing::Refused) => return Err(Unchanged::Exists),
            // An export takes no name that anything has, so of two at once one is refused.
            (None, Existing::Refused) => return Ok(export(&new)?),
            (Some(table), Existing::Replaced) => table.file()?,
            (None, Existing::Replaced) => new,
        };
        let whole = self.0.join(hidden(name));
        let rows = export(&whole)?;
        fs::rename(&whole, &to).map_err(|err| {
            let _ = fs::remove_file(&whole);
            failed(&to, &err)
        })?;
        Ok(rows)
    }

    pub fn remove(&self, name: &str) -> Result<(), Unchanged> {
        let table = self.table(name)?.ok_or(Unchanged::Missing)?;
        let file = table.file()?;
        fs::remove_file(&file).map_err(|err| match err.kind() {
            // Another client was first.
            io::ErrorKind::NotFound => Unchanged::Missing,
            _ => failed(&file, &err).into(),
        })
    }
}

impl Table {
    fn named(self) -> Named {
        let files = match self.held {
            Held::File(file) => vec![file],
            Held::Folder(files) => files,
        };
        (self.name, files, BTreeMap::new())
    }

    /// Its one file, which can be replaced or removed in one step, as a folder of them cannot. The
    /// driver makes no folders, so their files are someone else's.
    fn file(self) -> WcolResult<PathBuf> {
        match self.held {
            Held::File(file) => Ok(file),
            Held::Folder(_) => {
                let why = "is a folder of files, which the driver neither replaces nor drops";
                let why = format!("table {} {why}", self.name);
                Err(WcolError::new(ErrorClass::Refused, why))
            }
        }
    }
}

/// What is in `folder` and not hidden, by name.
fn entries(folder: &Path) -> WcolResult<Vec<(String, PathBuf)>> {
    let unread = |err: io::Error| failed(folder, &err);
    let mut found = Vec::new();
    for entry in fs::read_dir(folder).map_err(unread)? {
        let entry = entry.map_err(unread)?;
        if let Ok(name) = entry.file_name().into_string() {
            if !name.starts_with('.') {
                found.push((name, entry.path()));
            }
        }
    }
    found.sort();
    Ok(found)
}

/// The table that a file called `file` is, if it is Parquet by its name.
fn parquet(file: &str) -> Option<&str> {
    let (name, extension) = file.rsplit_once('.')?;
    extension.eq_ignore_ascii_case("parquet").then_some(name)
}

/// `name`, if it can be a file's on any system: it must lead to no other folder. dbt's adapter
/// allows its tables the same names.
fn file_name(name: &str) -> WcolResult<&str> {
    let is_plain = |c: char| c.is_ascii_alphanumeric() || c == '_' || c == '-';
    match !name.is_empty() && name.chars().all(is_plain) {
        true => Ok(name),
        false => {
            let why = "cannot name a table that is made: use letters, digits, _ and -";
            Err(WcolError::new(
                ErrorClass::Refused,
                format!("{name:?} {why}"),
            ))
        }
    }
}

/// A name for the file of a new `table` until it takes the old one's place. No two are the same:
/// if they were, the second's export would be refused.
fn hidden(table: &str) -> String {
    let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH);
    let now = now.unwrap_or_default().as_nanos();
    format!(".{table}.{}-{now}", std::process::id())
}

/// Why the system did not do what was asked at `path`.
fn failed(path: &Path, err: &io::Error) -> WcolError {
    use io::ErrorKind::{NotADirectory, NotFound, PermissionDenied, ReadOnlyFilesystem};
    let class = match err.kind() {
        NotFound | NotADirectory | PermissionDenied | ReadOnlyFilesystem => ErrorClass::BadInput,
        _ => ErrorClass::Retryable,
    };
    WcolError::new(class, format!("{}: {err}", path.display()))
}
