//! A database: a folder on this machine, and what is read in it. `orders.parquet` is the table
//! `orders`, and so is a folder `orders` of Parquet files, unless the driver made it, which is a
//! [`Schema`]. There is no other record of what tables there are.
//!
//! Nothing here changes what is in the folder but [`Folder::make_schema`], which adds to it.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use wcol_data::error::{ErrorClass, WcolError, WcolResult};

use crate::change::{Held, NothingToDo, There, Unchanged};
use crate::names::SchemaName;
use crate::schema::{self, Schema};

#[derive(Clone, Debug)]
pub struct Folder(PathBuf);

pub struct Table {
    pub name: String,
    pub held: Held,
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

    /// The tables in no schema, by name.
    pub fn tables(&self) -> WcolResult<Vec<Table>> {
        let mut own = entries(&self.0)?;
        own.retain(|(name, path)| Schema::at(name, path).is_none());
        tables(own)
    }

    /// Its schemas, by name.
    pub fn schemas(&self) -> WcolResult<Vec<Schema>> {
        let entries = entries(&self.0)?.into_iter();
        Ok(entries
            .filter_map(|(name, path)| Schema::at(&name, &path))
            .collect())
    }

    /// What has the name of the schema `name`.
    pub fn there(&self, name: &SchemaName) -> WcolResult<There<Schema>> {
        let mut entries = entries(&self.0)?;
        entries.retain(|(entry, _)| entry.eq_ignore_ascii_case(name.as_str()));
        let schema = (entries.iter()).find_map(|(name, path)| Schema::at(name, path));
        Ok(match schema {
            Some(schema) => There::Schema(schema),
            None if entries.iter().all(|(_, path)| is_empty(path)) => There::Nothing,
            None => There::Other,
        })
    }

    pub fn schema(&self, name: &SchemaName) -> Result<Schema, Unchanged> {
        self.there(name)?.schema(name)
    }

    pub fn make_schema(&self, name: &SchemaName, existing: NothingToDo) -> Result<(), Unchanged> {
        if !self.there(name)?.is_to_make(name, existing)? {
            return Ok(());
        }
        schema::make(&self.0, name).or_else(|why| {
            // Another client may have been first, and what is there now says how that ends.
            match self.there(name)?.is_to_make(name, existing)? {
                true => Err(why.into()),
                false => Ok(()),
            }
        })
    }
}

/// Whether `path` is a folder with nothing in it, hidden or not, and no link to one.
fn is_empty(path: &Path) -> bool {
    let is_folder = path.symlink_metadata().is_ok_and(|it| it.is_dir());
    is_folder && fs::read_dir(path).is_ok_and(|mut all| all.next().is_none())
}

/// The tables that `entries` of a folder are. A name that is hidden or not text is no table's.
pub fn tables(entries: Vec<(String, PathBuf)>) -> WcolResult<Vec<Table>> {
    let mut tables = Vec::new();
    for (name, path) in entries {
        if path.is_dir() {
            let files = self::entries(&path)?.into_iter();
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

/// The one of `tables` that SQL calls `name`, which is so in any case.
pub fn named(tables: Vec<Table>, name: &str) -> Option<Table> {
    (tables.into_iter()).find(|table| table.name.eq_ignore_ascii_case(name))
}

/// What is in `folder` and not hidden, by name.
pub fn entries(folder: &Path) -> WcolResult<Vec<(String, PathBuf)>> {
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

/// Why the system did not do what was asked at `path`.
pub fn failed(path: &Path, err: &io::Error) -> WcolError {
    use io::ErrorKind::{NotADirectory, NotFound, PermissionDenied, ReadOnlyFilesystem};
    let class = match err.kind() {
        NotFound | NotADirectory | PermissionDenied | ReadOnlyFilesystem => ErrorClass::BadInput,
        _ => ErrorClass::Retryable,
    };
    WcolError::new(class, format!("{}: {err}", path.display()))
}
