//! Whether a statement may change what it names, given what is there: decided here alone, and with
//! no look at a disk.

use std::path::PathBuf;

use wcol_data::error::{ErrorClass, WcolError};

use crate::names::{SchemaName, TableName};

/// What becomes of a table that has the new one's name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Existing {
    Refused,
    Replaced,
}

/// What a statement is that finds nothing to do, as its schema is there already, or what it drops
/// is not.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NothingToDo {
    Failure,
    Fine,
}

/// Why nothing was changed.
#[derive(Debug)]
pub enum Unchanged {
    /// There is this already.
    Exists(String),
    /// There is no such thing.
    Missing(String),
    /// This has more in it than goes with it.
    InUse(String),
    Failed(WcolError),
}

impl From<WcolError> for Unchanged {
    fn from(why: WcolError) -> Self {
        Self::Failed(why)
    }
}

/// What has a schema's name in the database's folder.
#[derive(Debug, PartialEq, Eq)]
pub enum There<Schema> {
    /// Nothing, or an empty folder, which a schema takes the place of.
    Nothing,
    /// A folder that the driver made.
    Schema(Schema),
    /// Anything else, which is someone's.
    Other,
}

impl<Schema> There<Schema> {
    /// The schema `name`, which is there.
    pub fn schema(self, name: &SchemaName) -> Result<Schema, Unchanged> {
        match self {
            Self::Schema(schema) => Ok(schema),
            Self::Nothing => Err(Unchanged::Missing(format!("schema {name}"))),
            Self::Other => Err(not_ours(name)),
        }
    }

    /// Whether to make the schema `name`.
    pub fn is_to_make(&self, name: &SchemaName, existing: NothingToDo) -> Result<bool, Unchanged> {
        match (self, existing) {
            (Self::Nothing, _) => Ok(true),
            (Self::Schema(_), NothingToDo::Fine) => Ok(false),
            (Self::Schema(_), NothingToDo::Failure) => {
                Err(Unchanged::Exists(format!("schema {name}")))
            }
            (Self::Other, _) => Err(not_ours(name)),
        }
    }
}

fn refused(why: String) -> Unchanged {
    WcolError::new(ErrorClass::Refused, why).into()
}

fn not_ours(name: &SchemaName) -> Unchanged {
    refused(format!(
        "{name} is in the database's folder and no schema: the driver did not make it, and changes \
         nothing in it"
    ))
}

/// Why the table `name`, in the database's own folder, is not dropped.
pub fn in_own_folder(name: &TableName) -> Unchanged {
    refused(format!(
        "table {name} is in the database's own folder, in which the driver changes nothing: it \
         drops tables of its schemas, as CREATE SCHEMA makes"
    ))
}

/// What it comes to that something `was` dropped or not, where it may have been `missing`.
pub fn dropped(was: Result<(), Unchanged>, missing: NothingToDo) -> Result<(), Unchanged> {
    match (was, missing) {
        (Err(Unchanged::Missing(_)), NothingToDo::Fine) => Ok(()),
        (was, _) => was,
    }
}

/// By where its rows are, a table.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Held {
    File(PathBuf),
    /// In order, one at least.
    Folder(Vec<PathBuf>),
}

/// How the file of a new table gets its name.
#[derive(Debug, PartialEq, Eq)]
pub enum Put {
    /// If nothing has it by then.
    New,
    /// In the place of whatever has it.
    Over(PathBuf),
}

/// How to put a new table where `held` has its name, or nothing, its file to be at `new`.
pub fn put(
    name: &TableName,
    held: Option<Held>,
    existing: Existing,
    new: PathBuf,
) -> Result<Put, Unchanged> {
    match (held, existing) {
        (Some(_), Existing::Refused) => Err(Unchanged::Exists(format!("table {name}"))),
        (None, Existing::Refused) => Ok(Put::New),
        (Some(held), Existing::Replaced) => file(name, held).map(Put::Over),
        (None, Existing::Replaced) => Ok(Put::Over(new)),
    }
}

/// The one file of the table `name`, which can be replaced or removed in one step, as a folder of
/// them cannot. The driver makes no such folder, so it is someone's.
pub fn file(name: &TableName, held: Held) -> Result<PathBuf, Unchanged> {
    match held {
        Held::File(file) => Ok(file),
        Held::Folder(_) => Err(refused(format!(
            "table {name} is a folder of files, which the driver neither replaces nor drops"
        ))),
    }
}

/// The hidden file that marks a folder as one that the driver made.
pub const MARK: &str = ".wcol-schema";

/// What stands, in a hidden name of the driver's or of an export's, between what it is to be
/// called and the numbers of whatever writes it.
const UNFINISHED: &str = ".wcol-";

/// A hidden name for what is to be called `name`, until it is whole. `writer` has it alone.
pub fn unfinished(name: &str, writer: [u128; 3]) -> String {
    let writer = writer.map(|number| number.to_string()).join("-");
    format!(".{name}{UNFINISHED}{writer}")
}

/// Whether `name` is that of something which was never finished: this driver's, or an export's.
fn is_unfinished(name: &str) -> bool {
    let is_number = |c: char| c.is_ascii_digit() || c == '-';
    let writer = name.rsplit_once(UNFINISHED).map(|(_, writer)| writer);
    name.starts_with('.') && writer.is_some_and(|it| !it.is_empty() && it.chars().all(is_number))
}

/// What to remove from the folder of the schema `name`, which holds `all`, before its mark: what
/// was never finished. It is not dropped if there is anything else.
pub fn emptied(name: &SchemaName, all: Vec<String>) -> Result<Vec<String>, Unchanged> {
    let left = all.into_iter().filter(|name| name != MARK);
    let (unfinished, others): (Vec<_>, Vec<_>) = left.partition(|name| is_unfinished(name));
    match others.first() {
        None => Ok(unfinished),
        Some(other) => Err(Unchanged::InUse(format!(
            "schema {name} has {other} in it: DROP SCHEMA drops one that is empty"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn schema() -> SchemaName {
        SchemaName::new("main").unwrap()
    }

    fn table() -> TableName {
        TableName::new("t").unwrap()
    }

    /// The class of failure that `changed` ended in.
    fn class<T: std::fmt::Debug>(changed: Result<T, Unchanged>) -> ErrorClass {
        match changed.unwrap_err() {
            Unchanged::Failed(why) => why.class(),
            other => panic!("{other:?}"),
        }
    }

    #[test]
    fn a_schema_is_made_where_there_is_nothing_and_never_of_what_is_someones() {
        use NothingToDo::{Failure, Fine};
        for existing in [Failure, Fine] {
            let make = |there: There<()>| there.is_to_make(&schema(), existing);
            assert!(make(There::Nothing).unwrap());
            assert_eq!(class(make(There::Other)), ErrorClass::Refused);
        }
        let there = There::Schema(());
        assert!(!there.is_to_make(&schema(), Fine).unwrap());
        let made = there.is_to_make(&schema(), Failure);
        assert!(matches!(made, Err(Unchanged::Exists(_))));
        let missing = There::<()>::Nothing.schema(&schema());
        assert!(matches!(missing, Err(Unchanged::Missing(_))));
        assert_eq!(
            class(There::<()>::Other.schema(&schema())),
            ErrorClass::Refused
        );
    }

    #[test]
    fn a_table_replaces_one_file_and_no_folder() {
        use Existing::{Refused, Replaced};
        let (new, old) = (PathBuf::from("t.parquet"), PathBuf::from("T.parquet"));
        let put = |held, existing| super::put(&table(), held, existing, new.clone());
        let held = || Some(Held::File(old.clone()));
        assert_eq!(put(None, Refused).unwrap(), Put::New);
        assert_eq!(put(None, Replaced).unwrap(), Put::Over(new.clone()));
        assert_eq!(put(held(), Replaced).unwrap(), Put::Over(old.clone()));
        assert!(matches!(put(held(), Refused), Err(Unchanged::Exists(_))));
        let folder = Some(Held::Folder(vec![old.clone()]));
        assert_eq!(class(put(folder, Replaced)), ErrorClass::Refused);
    }

    #[test]
    fn a_schema_is_dropped_with_what_was_never_finished_alone() {
        let emptied = |names: &[&str]| {
            let names = names.iter().map(|name| name.to_string()).collect();
            super::emptied(&schema(), names)
        };
        let own = unfinished("t", [12, 345, 0]);
        let export = ".t.parquet.wcol-12-1";
        assert_eq!(emptied(&[MARK, &own, export]).unwrap(), [&own, export]);
        assert!(emptied(&[MARK]).unwrap().is_empty());
        for other in [
            "t.parquet",
            "notes.txt",
            ".DS_Store",
            ".t.wcol-",
            ".t.wcol-mine",
            "t.wcol-1",
        ] {
            let left = emptied(&[MARK, &own, other]);
            assert!(matches!(left, Err(Unchanged::InUse(why)) if why.contains(other)));
        }
    }
}
