//! A snapshot's manifest list, and the files its manifests name.

use crate::avro::{for_each_record, Record, Value};
use crate::partition::{range_bytes, spec, Bounds, Ranges, LOWER, UPPER};
use crate::room::Room;
use crate::table::{Column, ColumnType, Table};
use crate::Error::{self, Malformed, Unsupported};

/// Field ids of a manifest list's records.
mod listed {
    pub const PATH: i32 = 500;
    pub const LENGTH: i32 = 501;
    pub const SPEC: i32 = 502;
    pub const PARTITIONS: i32 = 507;
    pub const PARTITION: i32 = 508;
    pub const SEQUENCE_NUMBER: i32 = 515;
    pub const CONTENT: i32 = 517;
    pub const ALL: [i32; 7] = [
        PATH,
        LENGTH,
        SPEC,
        PARTITIONS,
        PARTITION,
        SEQUENCE_NUMBER,
        CONTENT,
    ];
}

/// Field ids of a manifest's records, and of the data file within each.
mod entry {
    pub const STATUS: i32 = 0;
    pub const DATA_FILE: i32 = 2;
    pub const SEQUENCE_NUMBER: i32 = 3;
    pub const PATH: i32 = 100;
    pub const FORMAT: i32 = 101;
    pub const PARTITION: i32 = 102;
    pub const RECORDS: i32 = 103;
    pub const LENGTH: i32 = 104;
    pub const LOWER_BOUNDS: [i32; 3] = [125, 126, 127];
    pub const UPPER_BOUNDS: [i32; 3] = [128, 129, 130];
    pub const KEY_METADATA: i32 = 131;
    pub const CONTENT: i32 = 134;
    pub const REFERENCED_FILE: i32 = 143;
    pub const VECTOR_OFFSET: i32 = 144;
    pub const VECTOR_LENGTH: i32 = 145;
    pub const ALL: [i32; 12] = [
        STATUS,
        DATA_FILE,
        SEQUENCE_NUMBER,
        PATH,
        FORMAT,
        RECORDS,
        LENGTH,
        KEY_METADATA,
        CONTENT,
        REFERENCED_FILE,
        VECTOR_OFFSET,
        VECTOR_LENGTH,
    ];
}

/// A manifest of the snapshot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Manifest {
    pub path: String,
    pub length: u64,
    /// Its commit's, which files it added inherit.
    sequence_number: i64,
    /// Whether it names delete files, rather than data files.
    pub deletes: bool,
    /// How its files are partitioned.
    spec: i64,
    /// Of the rows of its files, what their partitions say of the columns asked for.
    pub ranges: Ranges,
}

/// The files of a snapshot. Its rows are those of `data` that `deletes` does not delete.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TableFiles {
    pub data: Vec<DataFile>,
    pub deletes: Vec<DeleteFile>,
}

/// A Parquet file of rows.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DataFile {
    pub path: String,
    pub length: u64,
    pub records: u64,
    /// When its rows were added: only deletes of this sequence number or a later one apply.
    pub sequence_number: i64,
    /// Of the columns asked for ([`TableFiles::read`]), where it is known: what its writer said,
    /// then its partition.
    pub ranges: Ranges,
    /// The columns, by field id, whose one value in the file its partition holds, if not NULL: the
    /// file itself may lack them.
    pub partitioned: Vec<i32>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeleteFile {
    pub path: String,
    pub length: u64,
    /// The deletes it holds.
    pub records: u64,
    /// It applies to data files of this sequence number or an earlier one.
    pub sequence_number: i64,
    pub deletes: Deletes,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Deletes {
    /// A Parquet file of data file paths and row positions: of one data file, if it is named.
    Positions { data_file: Option<String> },
    /// The deleted positions of one data file: a bitmap at `offset` of a Puffin file.
    Vector {
        data_file: String,
        offset: u64,
        length: u64,
    },
}

/// What an item of a list takes that names the file `path`: the list grows by doubling, and the
/// path is copied into what the host is told, a text that does.
fn listed_bytes<T>(path: &str) -> u64 {
    (2 * size_of::<T>() + 4 * path.len()) as u64
}

/// The manifests that `list`, the manifest list of `table`'s snapshot, names, with the ranges of
/// `ranged`'s columns, kept in `room`.
pub fn manifests(
    table: &Table,
    list: &[u8],
    ranged: &[&Column],
    room: &mut Room,
) -> Result<Vec<Manifest>, Error> {
    let mut manifests = Vec::new();
    let wanted = [&listed::ALL[..], &[LOWER, UPPER]].concat();
    for_each_record(list, &wanted, room, |record| {
        let of_spec = record.long(listed::SPEC)?.unwrap_or(0);
        let ranges = match (spec(&table.specs, of_spec), record.get(listed::PARTITIONS)) {
            (Some(spec), Some(Value::Array(summaries))) => spec.summarised(summaries, ranged),
            _ => Vec::new(),
        };
        let path = required_string(record, listed::PATH)?;
        let bytes = listed_bytes::<Manifest>(&path) + range_bytes(&ranges);
        manifests.push(Manifest {
            path,
            length: count(record, listed::LENGTH)?,
            // Version 1 has neither: its files are all data, from before any delete.
            sequence_number: record.long(listed::SEQUENCE_NUMBER)?.unwrap_or(0),
            deletes: match record.long(listed::CONTENT)?.unwrap_or(0) {
                0 => false,
                1 => true,
                _ => return Err(Unsupported("a manifest of unknown content".into())),
            },
            spec: of_spec,
            ranges,
        });
        Ok(bytes)
    })?;
    Ok(manifests)
}

impl DeleteFile {
    /// Whether it may delete rows of `file`.
    pub fn applies(&self, file: &DataFile) -> bool {
        let named = match &self.deletes {
            Deletes::Positions { data_file } => data_file.as_ref(),
            Deletes::Vector { data_file, .. } => Some(data_file),
        };
        file.sequence_number <= self.sequence_number && named.is_none_or(|path| *path == file.path)
    }
}

impl TableFiles {
    /// Add the live files that `manifest` of `table`, whose bytes are `bytes`, names, with the
    /// ranges of `ranged`'s columns, in `room`.
    pub fn read(
        &mut self,
        table: &Table,
        manifest: &Manifest,
        bytes: &[u8],
        ranged: &[&Column],
        room: &mut Room,
    ) -> Result<(), Error> {
        let mut wanted = entry::ALL.to_vec();
        let spec = spec(&table.specs, manifest.spec);
        if !ranged.is_empty() {
            wanted.extend(entry::LOWER_BOUNDS.iter().chain(&entry::UPPER_BOUNDS));
        }
        if let Some(spec) = spec {
            wanted.push(entry::PARTITION);
            wanted.extend(spec.fields.iter().map(|field| field.id));
        }
        for_each_record(bytes, &wanted, room, |record| {
            let inherits = match record.long(entry::STATUS)? {
                Some(0) => false,
                Some(1) => true,
                // Deleted by the commit that wrote the manifest.
                Some(2) => return Ok(0),
                _ => return Err(Malformed("a manifest entry without a status")),
            };
            let sequence_number = match record.long(entry::SEQUENCE_NUMBER)? {
                Some(number) => number,
                // Version 1 numbers nothing, and its manifests are all of number 0.
                None if inherits || manifest.sequence_number == 0 => manifest.sequence_number,
                None => return Err(Malformed("a file kept without its sequence number")),
            };
            let Some(Value::Record(file)) = record.get(entry::DATA_FILE) else {
                return Err(Malformed("a manifest entry without a file"));
            };
            let partition = match (spec, file.get(entry::PARTITION)) {
                (Some(spec), Some(Value::Record(values))) => Some((spec, values)),
                _ => None,
            };
            let ranges = || {
                let said = ranged.iter();
                let said = said.filter_map(|column| Some((column.id, range(file, column)?)));
                let of_file = partition.map(|(spec, values)| spec.of_file(values, ranged));
                said.chain(of_file.into_iter().flatten()).collect()
            };
            let partitioned =
                partition.map_or_else(Vec::new, |(spec, values)| spec.columns_held(values));
            self.add(file, sequence_number, manifest.deletes, ranges, partitioned)
        })
    }

    /// Add `file`, and return the bytes it takes here.
    fn add(
        &mut self,
        file: &Record<'_>,
        sequence_number: i64,
        deletes: bool,
        ranges: impl FnOnce() -> Ranges,
        partitioned: Vec<i32>,
    ) -> Result<u64, Error> {
        if file.get(entry::KEY_METADATA).is_some() {
            return Err(Unsupported("encrypted files".into()));
        }
        let path = required_string(file, entry::PATH)?;
        let referenced = file.string(entry::REFERENCED_FILE)?.map_or(0, str::len);
        let mut bytes = listed_bytes::<DeleteFile>(&path) + referenced as u64;
        let length = count(file, entry::LENGTH)?;
        let records = count(file, entry::RECORDS)?;
        let content = file.long(entry::CONTENT)?.unwrap_or(0);
        if (content != 0) != deletes {
            return Err(Malformed("a file its manifest's content does not allow"));
        }
        let format = required_string(file, entry::FORMAT)?.to_ascii_lowercase();
        match (content, format.as_str()) {
            (0, "parquet") => {
                let ranges = ranges();
                bytes += range_bytes(&ranges);
                // Here, then as text for the host and as what it gives back.
                bytes += 32 * partitioned.capacity() as u64;
                self.data.push(DataFile {
                    path,
                    length,
                    records,
                    sequence_number,
                    ranges,
                    partitioned,
                });
            }
            (1, "parquet" | "puffin") => self.deletes.push(DeleteFile {
                path,
                length,
                records,
                sequence_number,
                deletes: positions(file, &format)?,
            }),
            (2, _) => return Err(Unsupported("equality deletes".into())),
            (0 | 1, _) => return Err(Unsupported(format!("{format} files"))),
            _ => {
                return Err(Unsupported(format!(
                    "a file of content {content}, which is neither data nor deletes"
                )))
            }
        }
        Ok(bytes)
    }
}

/// The least and greatest values `file` may hold of `column`, if its writer said.
fn range(file: &Record<'_>, column: &Column) -> Option<Bounds> {
    let bound = |[bounds, key, value]: [i32; 3]| {
        let Value::Array(bounds) = file.get(bounds)? else {
            return None;
        };
        let bounds = bounds.iter().filter_map(|bound| match bound {
            Value::Record(bound) => Some(bound),
            _ => None,
        });
        let of_column = |bound: &&Record<'_>| matches!(bound.get(key), Some(Value::Long(id)) if *id == i64::from(column.id));
        match bounds.into_iter().find(of_column)?.get(value)? {
            Value::Bytes(value) => Some(*value),
            _ => None,
        }
    };
    let (lower, upper) = (bound(entry::LOWER_BOUNDS)?, bound(entry::UPPER_BOUNDS)?);
    match column.column_type {
        ColumnType::String => {
            (lower <= upper).then(|| Bounds::Text(lower.to_vec(), upper.to_vec()))
        }
        of => {
            let (lower, upper) = (of.integer(lower)?, of.integer(upper)?);
            (lower <= upper).then_some(Bounds::Int(lower, upper))
        }
    }
}

/// How a file of deleted positions holds them.
fn positions(file: &Record<'_>, format: &str) -> Result<Deletes, Error> {
    let data_file = file.string(entry::REFERENCED_FILE)?.map(str::to_owned);
    if format == "parquet" {
        return Ok(Deletes::Positions { data_file });
    }
    Ok(Deletes::Vector {
        data_file: data_file.ok_or(Malformed("a deletion vector of no data file"))?,
        offset: count(file, entry::VECTOR_OFFSET)?,
        length: count(file, entry::VECTOR_LENGTH)?,
    })
}

fn required_string(record: &Record<'_>, id: i32) -> Result<String, Error> {
    let value = record.string(id)?;
    value
        .map(str::to_owned)
        .ok_or(Malformed("a manifest without a required string"))
}

fn count(record: &Record<'_>, id: i32) -> Result<u64, Error> {
    record
        .long(id)?
        .and_then(|value| value.try_into().ok())
        .ok_or(Malformed("a manifest without a required count"))
}

#[cfg(test)]
mod tests;
