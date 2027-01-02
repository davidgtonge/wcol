//! A checkpoint's actions, as the text of a commit that has them all, so that `wcol_delta` replays
//! one kind of log. A row of a checkpoint is one action: each column is a kind of them, and all but
//! one are NULL.

use std::iter::Peekable;
use std::ops::Range;

use serde_json::{json, Map, Value as Json};
use wcol_data::error::{WcolError, WcolResult};
use wcol_delta::too_large;
use wcol_iceberg::Room;
use wcol_parquet::{NestedColumn, NestedError, NestedFile, Slot, Value};

use super::classed;
use crate::plan::lake_files::refused;
use crate::plan::refusal::bad_input;

/// What is read of a checkpoint. Files' statistics are not: they can be most of it, and a plan has
/// those of the files' footers.
const READ: [(&str, Shape); 13] = [
    ("protocol.minReaderVersion", Shape::Value),
    ("protocol.readerFeatures", Shape::List),
    ("metaData.format.provider", Shape::Value),
    ("metaData.schemaString", Shape::Value),
    ("metaData.partitionColumns", Shape::List),
    ("metaData.configuration", Shape::Map),
    ("add.path", Shape::Value),
    ("add.partitionValues", Shape::Map),
    ("add.deletionVector.storageType", Shape::Value),
    ("add.deletionVector.pathOrInlineDv", Shape::Value),
    ("add.deletionVector.offset", Shape::Value),
    ("add.deletionVector.sizeInBytes", Shape::Value),
    ("add.deletionVector.cardinality", Shape::Value),
];

/// The column of files removed before the checkpoint, which no `add` of it has. Only a clean-up of
/// the table's folder needs them, and there may be many.
const REMOVED: &str = "remove";

/// What an entry takes beside its text, in JSON.
const ENTRY_BYTES: usize = 128;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Shape {
    Value,
    /// A group of a repeated group of one value.
    List,
    /// A group of a repeated group of a key and a value.
    Map,
    /// A kind of action of which nothing is read but that it is there.
    Any,
}

/// A part of an action, and the leaves that hold it.
struct Field<'a> {
    /// Its path.
    names: Vec<&'a str>,
    shape: Shape,
    /// The definition level from which each group its leaves are in is there.
    groups: Vec<u8>,
    leaves: Range<usize>,
}

/// The actions of the checkpoint whose `files`, all of its parts, have these names and bytes, a line
/// each, kept in `room`.
pub(super) fn actions<'a>(
    files: impl Iterator<Item = (&'a str, &'a [u8])>,
    room: &mut Room,
) -> WcolResult<String> {
    let mut text = String::new();
    for (name, bytes) in files {
        append(bytes, *room, &mut text).map_err(|why| why.context(name))?;
    }
    let left = room.less(text.capacity() as u64);
    *room = left.map_err(|_| classed(too_large()))?;
    Ok(text)
}

/// Append the actions of the file `bytes` to `text`, both within `room`.
fn append(bytes: &[u8], room: Room, text: &mut String) -> WcolResult<()> {
    let file = NestedFile::open(bytes)?;
    let fields = fields(&file)?;
    if fields.is_empty() {
        return Ok(());
    }
    for (row_group, &rows) in file.plan.row_groups.iter().enumerate() {
        let mut left = u32::try_from(room.left()).unwrap_or(u32::MAX);
        take(&mut left, text.len())?;
        let mut columns = Vec::with_capacity(fields.len());
        for field in &fields {
            let of_field: WcolResult<Vec<NestedColumn>> = (field.leaves.clone())
                .map(|leaf| {
                    let column = file.column(row_group, leaf, &mut left);
                    column.map_err(|why| not_decoded(&file.plan.leaves[leaf].name, why))
                })
                .collect();
            columns.push(of_field?);
        }
        let mut columns: Vec<Vec<_>> = (columns.iter())
            .map(|of_field| {
                of_field
                    .iter()
                    .map(|column| column.slots().peekable())
                    .collect()
            })
            .collect();
        // Each column was found to have as many.
        for _ in 0..rows {
            let (mut action, mut beside) = (Json::Null, left);
            for (field, slots) in fields.iter().zip(&mut columns) {
                field.put(slots, &mut action, &mut beside)?;
            }
            if action.is_null() {
                continue;
            }
            let line = action.to_string();
            take(&mut left, line.len() + 1)?;
            text.push_str(&line);
            text.push('\n');
        }
    }
    Ok(())
}

/// What is read of `file`: those of [`READ`] that it has, and a leaf of every other kind of action,
/// as one that is not known is not to be passed over.
fn fields<'a>(file: &'a NestedFile<'_>) -> WcolResult<Vec<Field<'a>>> {
    let leaves = &file.plan.leaves;
    let mut fields: Vec<Field<'a>> = Vec::new();
    for (path, shape) in READ {
        let within = |name: &str| {
            let rest = name.strip_prefix(path);
            rest.is_some_and(|rest| rest.is_empty() || rest.starts_with('.'))
        };
        let Some(first) = leaves.iter().position(|leaf| within(&leaf.name)) else {
            continue;
        };
        let names: Vec<&str> = path.split('.').collect();
        let (count, repeated, groups) = match shape {
            Shape::Value | Shape::Any => (1, 0, names.len() - 1),
            Shape::List => (1, 1, names.len() + 1),
            Shape::Map => (2, 1, names.len() + 1),
        };
        let found = first..first + leaves.iter().filter(|leaf| within(&leaf.name)).count();
        let as_expected = |at: usize| {
            within(&leaves[at].name)
                && leaves[at].max_rep == repeated
                && file.groups[at].len() == groups
        };
        if found.len() != count || !found.clone().all(as_expected) {
            return Err(refused(format!(
                "a checkpoint whose {path} is of another type"
            )));
        }
        fields.push(Field {
            names,
            shape,
            groups: file.groups[first].clone(),
            leaves: found,
        });
    }
    for (at, leaf) in leaves.iter().enumerate() {
        let kind = leaf.name.split('.').next().unwrap_or_default();
        if kind == REMOVED || fields.iter().any(|field| field.names[0] == kind) {
            continue;
        }
        fields.push(Field {
            names: vec![kind],
            shape: Shape::Any,
            groups: vec![file.groups[at].first().copied().unwrap_or(leaf.max_def)],
            leaves: at..at + 1,
        });
    }
    Ok(fields)
}

impl Field<'_> {
    /// Put what the next row of its leaves, whose entries are `slots`, holds in `action`. What that
    /// takes is taken from `room`.
    fn put<'s>(
        &self,
        slots: &mut [Peekable<impl Iterator<Item = Slot<'s>>>],
        action: &mut Json,
        room: &mut u32,
    ) -> WcolResult<()> {
        let first = slots[0].peek().ok_or_else(uneven)?.definition;
        let there = self.groups.iter().filter(|&&level| first >= level).count();
        let (holds, groups) = match self.shape {
            Shape::Value => {
                let value = slots[0].next().and_then(|slot| slot.value);
                (json_of(value, room)?, self.names.len() - 1)
            }
            Shape::Any => {
                slots[0].next();
                // Its leaf may be in a list or a map, whose other entries are of the same row.
                while slots[0].next_if(|slot| slot.repetition > 0).is_some() {}
                (json!({}), 1)
            }
            Shape::List | Shape::Map => (self.entries(slots, room)?, self.names.len()),
        };
        // An action that is there is named though the field is not: none is to be passed over.
        let held = there >= groups;
        let names = if held { self.names.len() } else { there };
        let mut at = action;
        for name in &self.names[..names] {
            at = &mut at[*name];
        }
        if held {
            *at = holds;
        }
        Ok(())
    }

    /// The list or the map of the next row, empty where it is NULL.
    fn entries<'s>(
        &self,
        slots: &mut [Peekable<impl Iterator<Item = Slot<'s>>>],
        room: &mut u32,
    ) -> WcolResult<Json> {
        let level = self.groups[self.names.len()];
        let is_entry = |slot: &Slot<'_>| slot.definition >= level;
        let (mut list, mut map) = (Vec::new(), Map::new());
        loop {
            let first = slots[0].next().ok_or_else(uneven)?;
            if is_entry(&first) {
                take(room, ENTRY_BYTES)?;
            }
            let held = json_of(first.value, room)?;
            if self.shape == Shape::Map {
                let second = slots[1].next().ok_or_else(uneven)?;
                let of = |slot: &Slot<'_>| (slot.repetition, is_entry(slot));
                if of(&first) != of(&second) {
                    return Err(uneven());
                }
                if is_entry(&first) {
                    let Json::String(key) = held else {
                        return Err(bad_input("a map's key that is not text"));
                    };
                    if map.insert(key, json_of(second.value, room)?).is_some() {
                        return Err(bad_input("a map with a key twice"));
                    }
                }
            } else if is_entry(&first) {
                list.push(held);
            }
            if slots[0].peek().is_none_or(|slot| slot.repetition == 0) {
                break;
            }
        }
        Ok(match self.shape {
            Shape::Map => map.into(),
            _ => list.into(),
        })
    }
}

fn uneven() -> WcolError {
    bad_input("a map's keys and values are not as many")
}

fn json_of(value: Option<Value<'_>>, room: &mut u32) -> WcolResult<Json> {
    Ok(match value {
        None => Json::Null,
        Some(Value::Int(value)) => value.into(),
        Some(Value::Bytes(bytes)) => {
            take(room, bytes.len())?;
            let text = std::str::from_utf8(bytes);
            text.map_err(|_| bad_input("text that is not UTF-8"))?
                .into()
        }
    })
}

fn take(room: &mut u32, bytes: usize) -> WcolResult<()> {
    let left = u32::try_from(bytes)
        .ok()
        .and_then(|bytes| room.checked_sub(bytes));
    *room = left.ok_or_else(|| classed(too_large()))?;
    Ok(())
}

fn not_decoded(column: &str, why: NestedError) -> WcolError {
    match why {
        NestedError::Malformed(why) => bad_input(format!("column {column}: {why}")),
        NestedError::Unsupported(why) => refused(format!("column {column}: {why}")),
        NestedError::Type(of) => refused(format!("column {column} is of type {of:?}")),
        NestedError::Room => classed(too_large()),
    }
}

#[cfg(test)]
mod tests;
