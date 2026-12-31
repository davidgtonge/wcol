//! A schema: a folder in the database's that the driver made, which its mark, a hidden file, says.
//! It is the one kind of folder that the driver changes anything in, so all that does is here.
//!
//! A table that the driver makes is one file, which gets its name once it is whole. A rename puts
//! it in the place of the one before, so a query reads the old table or the new: whoever has the
//! old file open reads it to its end.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::process;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::SystemTime;

use wcol::package::path_failed;
use wcol_data::error::WcolResult;

use crate::change::{self, Existing, Put, Unchanged, MARK};
use crate::folder::{entries, named, tables, Table};
use crate::names::{SchemaName, TableName};

#[derive(Debug, PartialEq, Eq)]
pub struct Schema {
    name: SchemaName,
    folder: PathBuf,
}

/// Make the schema `name` in `database`, whole or not at all: its folder is marked under a hidden
/// name, and gets its own then. It takes the place of an empty folder, and of nothing else.
pub fn make(database: &Path, name: &SchemaName) -> WcolResult<()> {
    let (hidden, folder) = (
        database.join(unfinished(name.as_str())),
        database.join(name.as_str()),
    );
    fs::create_dir(&hidden).map_err(|err| path_failed(&folder, err))?;
    let mark = hidden.join(MARK);
    let made = fs::File::create(&mark).and_then(|_| fs::rename(&hidden, &folder));
    made.map_err(|err| {
        let _ = fs::remove_file(&mark);
        let _ = fs::remove_dir(&hidden);
        path_failed(&folder, err)
    })
}

/// A hidden name that nothing else has, for what is to be called `name`: each of this process has
/// a number, and one that had its id before it, whose names may still be there, another time.
fn unfinished(name: &str) -> String {
    static MADE: AtomicU64 = AtomicU64::new(0);
    let now = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH);
    let now = now.unwrap_or_default().as_nanos();
    let writer = [
        process::id().into(),
        now,
        MADE.fetch_add(1, Ordering::Relaxed).into(),
    ];
    change::unfinished(name, writer)
}

impl Schema {
    /// The schema that `folder`, called `name`, is: none of one without a mark, and a failure where
    /// that cannot be told. A link is no schema, wherever it leads, and neither is a link a mark.
    pub fn at(name: &str, folder: &Path) -> WcolResult<Option<Self>> {
        let Ok(name) = SchemaName::new(name) else {
            return Ok(None);
        };
        let is = |path: &Path, kind: fn(&fs::Metadata) -> bool| match path.symlink_metadata() {
            Ok(it) => Ok(kind(&it)),
            Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(err) => Err(path_failed(folder, err)),
        };
        let is_marked =
            is(folder, fs::Metadata::is_dir)? && is(&folder.join(MARK), fs::Metadata::is_file)?;
        Ok(is_marked.then(|| Self {
            name,
            folder: folder.into(),
        }))
    }

    pub fn name(&self) -> &SchemaName {
        &self.name
    }

    pub fn tables(&self) -> WcolResult<Vec<Table>> {
        tables(entries(&self.folder)?)
    }

    /// The table that SQL calls `name`.
    pub fn table(&self, name: &str) -> WcolResult<Option<Table>> {
        named(entries(&self.folder)?, name)
    }

    /// Make the table `name` of the rows that `export` writes to the path it is given: how many
    /// they are.
    pub fn create(
        &self,
        name: &TableName,
        existing: Existing,
        export: impl FnOnce(&Path) -> WcolResult<u64>,
    ) -> Result<u64, Unchanged> {
        let held = || Ok::<_, Unchanged>(self.table(name.as_str())?.map(|it| it.held));
        let new = self.folder.join(format!("{name}.parquet"));
        let to = match change::put(name, held()?, existing, new.clone())? {
            // An export takes no name that anything has, so of two at once one is refused.
            Put::New => {
                return export(&new).or_else(|why| {
                    change::put(name, held()?, existing, new)?;
                    Err(why.into())
                })
            }
            Put::Over(to) => to,
        };
        let whole = self.folder.join(unfinished(name.as_str()));
        let rows = export(&whole)?;
        fs::rename(&whole, &to).map_err(|err| {
            let _ = fs::remove_file(&whole);
            path_failed(&to, err)
        })?;
        Ok(rows)
    }

    pub fn drop_table(&self, name: &TableName) -> Result<(), Unchanged> {
        let missing = || Unchanged::Missing(format!("table {}.{name}", self.name));
        let table = self.table(name.as_str())?.ok_or_else(missing)?;
        let file = change::file(name, table.held)?;
        // Another client may be first.
        fs::remove_file(&file).map_err(|err| gone(&file, err, missing))
    }

    /// Remove its folder, if no more is in it than its mark and what was never finished.
    pub fn drop(self) -> Result<(), Unchanged> {
        let missing = || Unchanged::Missing(format!("schema {}", self.name));
        for name in change::emptied(&self.name, all(&self.folder)?)? {
            let left = self.folder.join(name);
            // An export's is a folder. Whoever still writes to it is told that it is gone.
            let is_folder = left.symlink_metadata().is_ok_and(|it| it.is_dir());
            let removed = match is_folder {
                true => fs::remove_dir_all(&left),
                false => fs::remove_file(&left),
            };
            removed.map_err(|err| path_failed(&left, err))?;
        }
        let mark = self.folder.join(MARK);
        fs::remove_file(&mark).map_err(|err| gone(&mark, err, missing))?;
        fs::remove_dir(&self.folder).map_err(|err| {
            // It got a table since: it stays a schema.
            let _ = fs::File::create(&mark);
            gone(&self.folder, err, missing)
        })
    }
}

/// Why `path` was not removed: `missing` where it is not there.
fn gone(path: &Path, err: io::Error, missing: impl Fn() -> Unchanged) -> Unchanged {
    match err.kind() {
        io::ErrorKind::NotFound => missing(),
        _ => path_failed(path, err).into(),
    }
}

/// The names of all that is in `folder`, hidden or not.
fn all(folder: &Path) -> WcolResult<Vec<String>> {
    let unread = |err: io::Error| path_failed(folder, err);
    let entries = fs::read_dir(folder).map_err(unread)?;
    let name = |entry: io::Result<fs::DirEntry>| {
        let name = entry.map_err(unread)?.file_name();
        Ok(name.to_string_lossy().into_owned())
    };
    entries.map(name).collect()
}

#[cfg(test)]
mod tests;
