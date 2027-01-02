//! A Delta table's columns, data files and deleted rows, found by reading its log and then its
//! deletion vectors. What to read next is decided here; the host reads it. Its data files are then
//! planned as an Iceberg table's are (`lake_files`).

use std::collections::BTreeMap;

use wcol_data::error::{ErrorClass, WcolError, WcolResult};
pub use wcol_delta::LOG;
use wcol_delta::{
    commit_name, log, Checkpoint, Commit, DataFile, Error, FoundBy, Log, Stored, Table,
};
use wcol_iceberg::{bitmap_rows, vector_rows, ColumnType, Room};
use wcol_parquet::footer_plan::Plan;

use crate::plan::iceberg_table::MetadataFile;
use crate::plan::lake_files::{data_files, footers, refused, without_rows};
use crate::plan::TableFile;

mod checkpoint;

/// What a table's log, as far as it was read, says to do.
#[derive(Debug, PartialEq)]
pub enum DeltaRead {
    /// Read these too, in this order, each within the table's folder.
    Next(Vec<MetadataFile>),
    Whole(DeltaTable),
}

/// The newest version of a table, as [`read_table`] found it.
#[derive(Clone, Debug, PartialEq)]
pub struct DeltaTable {
    table: Table,
    log: Log,
    files: Vec<DataFile>,
    /// The deleted rows of each data file, by their index in it, ascending.
    deleted: Vec<Vec<u64>>,
}

/// The table whose log's folder holds `names`, and whose checkpoint, commits, then files of deleted
/// rows, in the order asked for, are `read`, as far as they were read.
pub fn read_table(names: &[String], read: &[&[u8]]) -> WcolResult<DeltaRead> {
    let log = log(names.iter().map(String::as_str), None).map_err(classed)?;
    let parts = log
        .checkpoint
        .as_ref()
        .map_or_else(Vec::new, Checkpoint::names);
    if read.is_empty() {
        let in_log = |name: String| MetadataFile {
            path: format!("{LOG}/{name}"),
            range: None,
        };
        let commits = log.commits.clone().map(commit_name);
        return Ok(DeltaRead::Next(
            parts.into_iter().chain(commits).map(in_log).collect(),
        ));
    }
    let not_read = || "a table's log was not all read";
    let (saved, read) = read.split_at_checked(parts.len()).ok_or_else(not_read)?;
    let (commits, vectors) = read
        .split_at_checked(log.commits.clone().count())
        .ok_or_else(not_read)?;
    let mut room = Room::WHOLE;
    let parts = parts.iter().map(String::as_str).zip(saved.iter().copied());
    let saved = checkpoint::actions(parts, &mut room)?;
    let saved = log
        .checkpoint
        .map(|checkpoint| (checkpoint.version, saved.as_bytes()));
    let commits: Vec<Commit<'_>> = (saved.into_iter())
        .chain(log.commits.clone().zip(commits.iter().copied()))
        .map(|(version, bytes)| Commit { version, bytes })
        .collect();
    let table = Table::read(&commits, &mut room).map_err(classed)?;
    let files = (table.files(&commits, &[], &mut room)).map_err(classed)?;
    let in_files: Vec<MetadataFile> = files.iter().filter_map(vector_file).collect();
    if vectors.is_empty() && !in_files.is_empty() {
        return Ok(DeltaRead::Next(in_files));
    }
    if vectors.len() != in_files.len() {
        return Err("a table's deleted rows were not all read".into());
    }
    Ok(DeltaRead::Whole(DeltaTable {
        log,
        deleted: deleted_rows(&files, vectors)?,
        table,
        files,
    }))
}

/// Where the deletion vector of `file` is, if it is in a file.
fn vector_file(file: &DataFile) -> Option<MetadataFile> {
    match &file.deleted.as_ref()?.stored {
        Stored::File {
            path,
            offset,
            length,
        } => Some(MetadataFile {
            path: path.clone(),
            range: Some((*offset, *length)),
        }),
        Stored::Log(_) => None,
    }
}

/// The deleted rows of each of `files`, of which `vectors` are those in files, in order.
fn deleted_rows(files: &[DataFile], vectors: &[&[u8]]) -> WcolResult<Vec<Vec<u64>>> {
    let mut vectors = vectors.iter();
    let rows = |file: &DataFile| {
        let Some(vector) = &file.deleted else {
            return Ok(Vec::new());
        };
        let rows = match &vector.stored {
            Stored::Log(bitmap) => bitmap_rows(bitmap, vector.records),
            Stored::File { .. } => {
                let blob = vectors.next().ok_or("fewer deletion vectors than files")?;
                vector_rows(blob, vector.records)
            }
        };
        rows.map_err(|why| classed(why.into()).context(format!("deleted rows of {}", file.path)))
    };
    files.iter().map(rows).collect()
}

impl DeltaTable {
    /// Its data files, within its folder: a query's sources.
    pub fn files(&self) -> impl ExactSizeIterator<Item = &str> {
        self.files.iter().map(|file| file.path.as_str())
    }

    /// A file of the log that this version was read from, within the table's folder.
    pub fn log_file(&self) -> String {
        let saved = self.log.checkpoint.filter(|_| self.log.commits.is_empty());
        let saved = saved.and_then(|checkpoint| checkpoint.names().pop());
        let name = saved.unwrap_or_else(|| commit_name(self.log.version()));
        format!("{LOG}/{name}")
    }

    /// The commit that will make the next version: once it is there, this one is not the newest.
    pub fn next_commit(&self) -> String {
        format!("{LOG}/{}", commit_name(self.log.version() + 1))
    }

    /// The footer of this table when it has no files.
    pub fn without_rows(&self) -> Plan {
        without_rows(&self.table.columns)
    }

    /// `files`, its data files, each with the table's columns and without the rows it deletes.
    pub fn data_files(&self, files: &[TableFile]) -> WcolResult<Vec<TableFile>> {
        let named;
        let footers = footers(files)?;
        let footers = match self.table.found_by {
            FoundBy::Id => footers,
            FoundBy::Name => {
                named = (footers.iter().map(|file| with_ids(&self.table, file)))
                    .collect::<WcolResult<Vec<_>>>()?;
                named.iter().collect()
            }
        };
        let partitioned: Vec<_> = (self.files.iter())
            .map(|file| file.partitioned.clone())
            .collect();
        data_files(&self.table.columns, &footers, &partitioned, &self.deleted)
    }
}

/// `file` with each leaf that has the name of one of `table`'s columns given that column's id.
fn with_ids(table: &Table, file: &Plan) -> WcolResult<Plan> {
    let columns = table.columns.iter().zip(&table.physical);
    let (nested, flat): (Vec<_>, Vec<_>) =
        columns.partition(|(column, _)| column.column_type == ColumnType::Other);
    let mut places: BTreeMap<&str, Vec<usize>> = BTreeMap::new();
    let mut in_any_case: BTreeMap<String, usize> = BTreeMap::new();
    for (place, leaf) in file.leaves.iter().enumerate() {
        places.entry(&leaf.name).or_default().push(place);
        in_any_case.insert(leaf.name.to_lowercase(), place);
    }
    let mut field_ids = vec![None; file.leaves.len()];
    for (column, name) in flat {
        // A nested leaf is named by its path, with a dot, which a column's own name may have too.
        let within = |(_, nested): &(_, &String)| {
            let rest = name.strip_prefix(nested.as_str());
            rest.is_some_and(|rest| rest.starts_with('.'))
        };
        match places.get(name.as_str()).map(Vec::as_slice) {
            Some(&[place]) if !nested.iter().any(within) => field_ids[place] = Some(column.id),
            Some(_) => {
                let why = format!("column {}, whose name a data file has twice", column.name);
                return Err(refused(why));
            }
            // Taken for a column the file lacks, it would be read as NULL.
            None if in_any_case.contains_key(&name.to_lowercase()) => {
                let why = format!(
                    "column {}, which a data file names in another case",
                    column.name
                );
                return Err(refused(why));
            }
            None => {}
        }
    }
    if field_ids.iter().all(Option::is_none) {
        return Err(refused(
            "a data file without any of its flat columns".into(),
        ));
    }
    Ok(Plan {
        field_ids,
        ..file.clone()
    })
}

fn classed(error: Error) -> WcolError {
    let class = match error {
        Error::Malformed(_) | Error::NoVersion { .. } => ErrorClass::BadInput,
        Error::Unsupported(_) => ErrorClass::Refused,
    };
    WcolError::new(class, error.to_string())
}

#[cfg(test)]
mod tests;
