//! The files of a version: those its log added and has not removed since.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value as Json;
use wcol_iceberg::{
    constant_bytes, json_bytes, range_bytes, Column, Constant, Constants, Ranges, Room,
};

use crate::log::{lines, take, text, Action, Commit};
use crate::path::within_table;
use crate::table::Table;
use crate::value::{between, constant, only};
use crate::vector::{identity, DeletionVector, Stored};
use crate::{malformed, Error};

/// A Parquet file of rows.
#[derive(Clone, Debug, PartialEq)]
pub struct DataFile {
    /// Within the table's folder.
    pub path: String,
    /// Of the columns asked for ([`Table::files`]), where it is known: what its writer said, then
    /// its partition.
    pub ranges: Ranges,
    /// The value of each of the table's partition columns in all its rows, in place of any that the
    /// file itself has: most writers leave them out.
    pub partitioned: Constants,
    /// Which of its rows are deleted, if any are.
    pub deleted: Option<DeletionVector>,
}

/// What a deleted row takes once its vector is read: its number, in a list that grows by doubling.
const DELETED_ROW_BYTES: u64 = 16;

/// What tells a file of the log from another: its path, and its deletion vector's identity. One
/// whose rows are deleted is removed and added again with another vector.
type Key = (String, Option<String>);

/// What is made of a file that a commit added. It is an error only of a file that is still live: one
/// long gone may be as the table then was, partitioned by other columns or with a feature dropped
/// since.
struct Added {
    version: u64,
    file: Result<DataFile, Error>,
}

impl Added {
    fn bytes(&self) -> u64 {
        match &self.file {
            Ok(file) => file.bytes(),
            Err(Error::Malformed(why) | Error::Unsupported(why)) => {
                (4 * size_of::<Self>() + why.capacity()) as u64
            }
            Err(Error::NoVersion { .. }) => 4 * size_of::<Self>() as u64,
        }
    }
}

/// The files added and not removed since, and what they take.
#[derive(Default)]
struct Live {
    files: BTreeMap<Key, Added>,
    /// Those that the newest commit so far removed.
    removed: BTreeSet<Key>,
    version: u64,
    bytes: u64,
}

impl Live {
    fn begin(&mut self, version: u64) {
        if self.version != version {
            self.version = version;
            let removed = std::mem::take(&mut self.removed);
            self.bytes -= removed.iter().map(key_bytes).sum::<u64>();
        }
    }

    /// A commit's actions have no order, so one that names a file twice does not say what it does.
    fn add(&mut self, key: Key, file: Result<DataFile, Error>) -> Result<(), Error> {
        self.take_out(&key)?;
        if self.removed.contains(&key) {
            return Err(Self::named_twice());
        }
        let added = Added {
            version: self.version,
            file,
        };
        self.bytes += key_bytes(&key) + added.bytes();
        self.files.insert(key, added);
        Ok(())
    }

    fn remove(&mut self, key: Key) -> Result<(), Error> {
        self.take_out(&key)?;
        let bytes = key_bytes(&key);
        match self.removed.insert(key) {
            true => self.bytes += bytes,
            false => return Err(Self::named_twice()),
        }
        Ok(())
    }

    fn take_out(&mut self, key: &Key) -> Result<(), Error> {
        let Some(added) = self.files.remove(key) else {
            return Ok(());
        };
        if added.version == self.version {
            return Err(Self::named_twice());
        }
        self.bytes -= key_bytes(key) + added.bytes();
        Ok(())
    }

    fn named_twice() -> Error {
        malformed("a file that its commit names twice")
    }
}

/// What a key takes in a set of them, whose nodes may be half full.
fn key_bytes((path, vector): &Key) -> u64 {
    (2 * size_of::<Key>() + path.len() + vector.as_ref().map_or(0, String::len)) as u64
}

impl DataFile {
    /// What it takes, here and as the host is told of it.
    fn bytes(&self) -> u64 {
        let deleted = match self.deleted.as_ref().map(|vector| &vector.stored) {
            Some(Stored::File { path, .. }) => path.len(),
            Some(Stored::Log(bitmap)) => bitmap.len(),
            None => 0,
        };
        let fixed = 4 * size_of::<Self>() + 4 * self.path.len() + 2 * deleted;
        fixed as u64 + range_bytes(&self.ranges) + 3 * constant_bytes(&self.partitioned)
    }
}

impl Table {
    /// The files of the version that `commits`, those [`Table::read`] read, make, in the order of
    /// their paths, with the ranges of `ranged`'s columns, in `room`, as are the deleted rows that
    /// their vectors say they have.
    pub fn files(
        &self,
        commits: &[Commit<'_>],
        ranged: &[&Column],
        room: &mut Room,
    ) -> Result<Vec<DataFile>, Error> {
        let mut live = Live::default();
        for line in lines(commits) {
            live.begin(line.version);
            let mut read = || {
                let beside = take(*room, live.bytes)?;
                let (action, holds) = line.action(beside)?;
                match action {
                    Action::Add => {
                        // Its statistics are text, which is read as JSON in turn.
                        let statistics = holds["stats"].as_str().unwrap_or_default();
                        let parsed = json_bytes(line.text) + json_bytes(statistics.as_bytes());
                        take(beside, parsed)?;
                        let key = key(&holds)?;
                        let file = self.data_file(key.0.clone(), &holds, ranged);
                        live.add(key, file.map_err(|error| line.of(error)))
                    }
                    Action::Remove => live.remove(key(&holds)?),
                    Action::Protocol | Action::Metadata | Action::Other => Ok(()),
                }
            };
            read().map_err(|error| line.of(error))?;
        }
        *room = take(*room, live.bytes)?;
        // Of one path, they would be next to each other: its rows would be read twice, with those
        // that either has deleted.
        let paths = || live.files.keys().map(|(path, _)| path);
        if let Some((path, _)) = paths().zip(paths().skip(1)).find(|(one, next)| one == next) {
            return Err(malformed(format!(
                "its log has {path} twice, with other deleted rows"
            )));
        }
        let files: Result<Vec<DataFile>, Error> =
            live.files.into_values().map(|added| added.file).collect();
        let files = files?;
        let deleted = files.iter().filter_map(|file| file.deleted.as_ref());
        let rows = deleted.fold(0, |rows: u64, vector| rows.saturating_add(vector.records));
        *room = take(*room, rows.saturating_mul(DELETED_ROW_BYTES))?;
        Ok(files)
    }

    /// The file at `path` of `add`, an action's, with the ranges of `ranged`'s columns.
    fn data_file(&self, path: String, add: &Json, ranged: &[&Column]) -> Result<DataFile, Error> {
        let partition = &add["partitionValues"];
        let mut partitioned = Constants::with_capacity(self.partitions.len());
        let mut of_partition = Ranges::new();
        for &place in &self.partitions {
            let (column, name) = (&self.columns[place], &self.physical[place]);
            let value = match partition.get(name) {
                Some(Json::Null) => Constant::Null,
                Some(Json::String(value)) => constant(column.column_type, value)
                    .map_err(|why| why.within(format!("column {}", column.name)))?,
                _ => {
                    let why = format!("a file without its partition's {}", column.name);
                    return Err(malformed(why));
                }
            };
            if ranged.iter().any(|ranged| ranged.id == column.id) {
                let bounds = only(column.column_type, &value);
                of_partition.extend(bounds.map(|bounds| (column.id, bounds)));
            }
            partitioned.push((column.id, value));
        }
        let mut ranges = self.said(add, ranged);
        ranges.append(&mut of_partition);
        let deleted = match &add["deletionVector"] {
            Json::Null => None,
            _ if !self.deletion_vectors => {
                let why = "a deletion vector that its protocol does not allow";
                return Err(malformed(why));
            }
            vector => Some(DeletionVector::of(vector)?),
        };
        Ok(DataFile {
            path,
            ranges,
            partitioned,
            deleted,
        })
    }

    /// What the statistics of `add`, if it has any, say of `ranged`'s columns.
    fn said(&self, add: &Json, ranged: &[&Column]) -> Ranges {
        let statistics = add["stats"].as_str().filter(|_| !ranged.is_empty());
        let statistics = statistics.and_then(|text| serde_json::from_str::<Json>(text).ok());
        let Some(statistics) = statistics else {
            return Ranges::new();
        };
        let (least, most) = (&statistics["minValues"], &statistics["maxValues"]);
        let named = self.columns.iter().zip(&self.physical);
        let named = named.filter(|(column, _)| ranged.iter().any(|ranged| ranged.id == column.id));
        let bounds = named.filter_map(|(column, name)| {
            let bounds = between(column.column_type, least.get(name)?, most.get(name)?)?;
            Some((column.id, bounds))
        });
        bounds.collect()
    }
}

/// The key of the file that `action`, which adds or removes it, names.
fn key(action: &Json) -> Result<Key, Error> {
    let vector = match &action["deletionVector"] {
        Json::Null => None,
        vector => Some(identity(vector)?),
    };
    Ok((within_table(text(action, "path")?)?, vector))
}

#[cfg(test)]
mod tests;
