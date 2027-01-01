//! What a version of a table is: its columns and how its files name them. The newest protocol and
//! metadata of its log say so.

use serde_json::Value as Json;
use wcol_iceberg::{json_bytes, Column, Room};

use crate::log::{lines, take, text, Action, Commit, Line};
use crate::protocol::Features;
use crate::schema;
use crate::{malformed, unsupported, Error};

/// A table, as one of its versions.
#[derive(Clone, Debug, PartialEq)]
pub struct Table {
    /// Its columns, in order.
    pub columns: Vec<Column>,
    /// What its data files, their statistics and their partitions call each column.
    pub physical: Vec<String>,
    pub found_by: FoundBy,
    /// Its partition columns, by their place among the columns.
    pub(crate) partitions: Vec<usize>,
    /// Whether its files may have deletion vectors.
    pub(crate) deletion_vectors: bool,
}

/// What tells which column of a data file is which of the table's.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FoundBy {
    /// Its name, as [`Table::physical`] has it.
    Name,
    /// Its field id, a [`Column`]'s: a file without ids is not to be read.
    Id,
}

/// The newest of one of a log's actions that replace the one before.
struct Newest<'a> {
    line: Line<'a>,
    holds: Json,
    /// What that takes.
    bytes: u64,
}

impl<'a> Newest<'a> {
    fn bytes(held: &Option<Self>) -> u64 {
        held.as_ref().map_or(0, |held| held.bytes)
    }

    /// Put `holds`, of `line`, in place of what is `held`. A commit has at most one, as its actions
    /// have no order.
    fn replace(held: &mut Option<Self>, line: Line<'a>, holds: Json) -> Result<(), Error> {
        if (held.as_ref()).is_some_and(|held| held.line.version == line.version) {
            return Err(malformed("the second of its kind in one commit"));
        }
        let bytes = json_bytes(line.text);
        *held = Some(Self { line, holds, bytes });
        Ok(())
    }
}

impl Table {
    /// The table that `commits`, all up to a version, in order, make, kept in `room`.
    pub fn read(commits: &[Commit<'_>], room: &mut Room) -> Result<Self, Error> {
        let (mut protocol, mut metadata) = (None, None);
        for line in lines(commits) {
            let held = Newest::bytes(&protocol) + Newest::bytes(&metadata);
            let mut read = || {
                let (action, holds) = line.action(take(*room, held)?)?;
                match action {
                    Action::Protocol => Newest::replace(&mut protocol, line, holds),
                    Action::Metadata => Newest::replace(&mut metadata, line, holds),
                    Action::Add | Action::Remove | Action::Other => Ok(()),
                }
            };
            read().map_err(|error| line.of(error))?;
        }
        let protocol = protocol.ok_or_else(|| malformed("its log has no protocol"))?;
        let features = Features::of(&protocol.holds).map_err(|error| protocol.line.of(error))?;
        let metadata = metadata.ok_or_else(|| malformed("its log has no metadata"))?;
        let beside = take(*room, metadata.bytes)?;
        let table = Self::of(&metadata.holds, features, beside);
        let table = table.map_err(|error| metadata.line.of(error))?;
        *room = take(*room, table.bytes())?;
        Ok(table)
    }

    /// The table of `metadata`, an action's, of `features`. Reading it takes from `room`.
    fn of(metadata: &Json, features: Features, room: Room) -> Result<Self, Error> {
        match text(&metadata["format"], "provider")? {
            "parquet" => {}
            other => return Err(unsupported(format!("{other} files"))),
        }
        let configuration = &metadata["configuration"];
        let (mapped, found_by) = match &configuration["delta.columnMapping.mode"] {
            Json::Null => (false, FoundBy::Name),
            Json::String(mode) => match mode.as_str() {
                "none" => (false, FoundBy::Name),
                "name" => (true, FoundBy::Name),
                "id" => (true, FoundBy::Id),
                _ => return Err(unsupported(format!("the column mapping {mode:?}"))),
            },
            _ => return Err(malformed("delta.columnMapping.mode is not text")),
        };
        if mapped && !features.column_mapping {
            return Err(malformed(
                "a column mapping that its protocol does not allow",
            ));
        }
        let schema = text(metadata, "schemaString")?;
        take(room, 2 * json_bytes(schema.as_bytes()))?;
        let schema =
            serde_json::from_str(schema).map_err(|_| malformed("its schema is not JSON"))?;
        let (columns, physical) = schema::columns(&schema, mapped)?;
        let partitions = metadata["partitionColumns"].as_array();
        let partitions = partitions.ok_or_else(|| malformed("partitionColumns is not a list"))?;
        let place = |name: &Json| {
            let name = name.as_str()?;
            columns.iter().position(|column| column.name == name)
        };
        let partitions: Option<Vec<usize>> = partitions.iter().map(place).collect();
        Ok(Self {
            partitions: partitions
                .ok_or_else(|| malformed("a partition column that is not in its schema"))?,
            columns,
            physical,
            found_by,
            deletion_vectors: features.deletion_vectors,
        })
    }

    fn bytes(&self) -> u64 {
        let names = self.columns.iter().map(|column| column.name.len());
        let names = names.chain(self.physical.iter().map(String::len));
        let fixed = self.columns.capacity() * size_of::<Column>()
            + self.physical.capacity() * size_of::<String>()
            + self.partitions.capacity() * size_of::<usize>();
        (fixed + names.sum::<usize>()) as u64
    }
}

#[cfg(test)]
mod tests;
