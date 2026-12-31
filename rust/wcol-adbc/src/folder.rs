//! A database: a folder on this machine, and what is read in it. `orders.parquet` is the table
//! `orders`, and so is a folder `orders` of Parquet files, unless the driver made it, which is a
//! [`Schema`]. There is no other record of what tables there are.
//!
//! Nothing here changes what is in the folder but [`Folder::make_schema`], which adds to it.

use std::fs;
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};

use wcol::package::path_failed;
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
        let whole = fs::canonicalize(path).map_err(|err| path_failed(Path::new(path), err))?;
        if !whole.is_dir() {
            let why = format!("{path}: a database is a folder, and this is a file");
            return Err(WcolError::new(ErrorClass::BadInput, why));
        }
        Ok(Self(whole))
    }

    /// The tables in no schema, by name, as [`tables`] lists them.
    pub fn tables(&self) -> WcolResult<Vec<Table>> {
        let mut own = Vec::new();
        for (name, path) in entries(&self.0)? {
            if let Some(None) = readable(Schema::at(&name, &path))? {
                own.push((name, path));
            }
        }
        tables(own)
    }

    /// The table in no schema that SQL calls `name`.
    pub fn table(&self, name: &str) -> WcolResult<Option<Table>> {
        let mut own = Vec::new();
        for (entry, path) in entries(&self.0)? {
            // Only a schema of this name could be taken for the table.
            let is_schema = is_called(&entry, name) && Schema::at(&entry, &path)?.is_some();
            if !is_schema {
                own.push((entry, path));
            }
        }
        named(own, name)
    }

    /// Its schemas, by name, without those that cannot be read.
    pub fn schemas(&self) -> WcolResult<Vec<Schema>> {
        let mut schemas = Vec::new();
        for (name, path) in entries(&self.0)? {
            schemas.extend(readable(Schema::at(&name, &path))?.flatten());
        }
        Ok(schemas)
    }

    /// What has the name of the schema `name`: a failure where that cannot be told.
    pub fn there(&self, name: &SchemaName) -> WcolResult<There<Schema>> {
        let mut entries = entries(&self.0)?;
        entries.retain(|(entry, _)| is_called(entry, name.as_str()));
        for (name, path) in &entries {
            if let Some(schema) = Schema::at(name, path)? {
                return Ok(There::Schema(schema));
            }
        }
        Ok(match entries.iter().all(|(_, path)| is_empty(path)) {
            true => There::Nothing,
            false => There::Other,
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

/// Whether SQL calls what has the name `own` by `name`, which is so in any case.
fn is_called(own: &str, name: &str) -> bool {
    own.eq_ignore_ascii_case(name)
}

/// `found`, or nothing where a folder itself is why it cannot be read: a list leaves that one out,
/// and whoever asks for it by name is told why. A failure of the machine is one of the list.
pub fn readable<T>(found: WcolResult<T>) -> WcolResult<Option<T>> {
    match found {
        Err(why) if why.class() == ErrorClass::BadInput => Ok(None),
        found => found.map(Some),
    }
}

/// The tables that `entries` of a folder are, by name, without those that cannot be read.
pub fn tables(entries: Vec<(String, PathBuf)>) -> WcolResult<Vec<Table>> {
    let mut tables = Vec::new();
    for (name, path) in entries {
        tables.extend(readable(table(&name, path, |_| true))?.flatten());
    }
    tables.sort_by(|a, b| a.name.cmp(&b.name));
    Ok(tables)
}

/// The one of the tables that `entries` of a folder are that SQL calls `name`.
pub fn named(entries: Vec<(String, PathBuf)>, name: &str) -> WcolResult<Option<Table>> {
    let mut entries = entries.into_iter();
    let found = entries
        .find_map(|(entry, path)| table(&entry, path, |table| is_called(table, name)).transpose());
    found.transpose()
}

/// The table that `path`, called `entry`, is, if its name `is_asked` for. No other's folder is
/// looked in, so that one that cannot be read is in no other's way.
fn table(entry: &str, path: PathBuf, is_asked: impl Fn(&str) -> bool) -> WcolResult<Option<Table>> {
    let file = parquet(entry);
    let is_folder = match path.metadata() {
        Ok(it) => it.is_dir(),
        // Its name says that it is a file, and to open it says why it cannot be read.
        Err(_) if file.is_some() => false,
        Err(err) if err.kind() == ErrorKind::NotFound || !is_asked(entry) => return Ok(None),
        Err(err) => return Err(path_failed(&path, err)),
    };
    let name = if is_folder { Some(entry) } else { file };
    let Some(name) = name.filter(|name| is_asked(name)) else {
        return Ok(None);
    };
    let held = match is_folder {
        true => match files(&path)? {
            files if files.is_empty() => return Ok(None),
            files => Held::Folder(files),
        },
        false => Held::File(path),
    };
    let name = name.into();
    Ok(Some(Table { name, held }))
}

/// The Parquet files in `folder`, by name: a failure if any cannot be told from a folder.
fn files(folder: &Path) -> WcolResult<Vec<PathBuf>> {
    let mut files = entries(folder)?;
    files.retain(|(name, _)| parquet(name).is_some());
    let mut held = Vec::new();
    for (_, path) in files {
        match path.metadata() {
            Ok(it) if it.is_file() => held.push(path),
            Ok(_) => {}
            // Gone since the folder was listed. A link that leads nowhere is still there, and what
            // it led to would be missing from the table.
            Err(_) if is_gone(&path) => {}
            Err(err) => return Err(path_failed(&path, err)),
        }
    }
    Ok(held)
}

/// Whether nothing is at `path`, not even a link.
fn is_gone(path: &Path) -> bool {
    let found = path.symlink_metadata();
    found.is_err_and(|err| err.kind() == ErrorKind::NotFound)
}

/// What is in `folder` and not hidden, by name.
pub fn entries(folder: &Path) -> WcolResult<Vec<(String, PathBuf)>> {
    let unread = |err: io::Error| path_failed(folder, err);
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_list_leaves_out_what_cannot_be_read_and_not_what_the_machine_failed_to() {
        let failed = |class| readable::<()>(Err(WcolError::new(class, "why")));
        assert_eq!(failed(ErrorClass::BadInput), Ok(None));
        assert!(failed(ErrorClass::Retryable).is_err());
    }
}
