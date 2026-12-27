//! A snapshot's manifest list, and the files its manifests name.

use crate::avro::{for_each_record, Record, Value};
use crate::field_ids::{entry, listed};
use crate::partition::{range_bytes, Bounds, Ranges, Spec};
use crate::room::Room;
use crate::table::{Column, ColumnType, Table};
use crate::Error::{self, Malformed, Unsupported};

/// What is read of a manifest list's records.
const LISTED: [i32; 8] = [
    listed::PATH,
    listed::LENGTH,
    listed::SPEC,
    listed::PARTITIONS,
    listed::SEQUENCE_NUMBER,
    listed::CONTENT,
    listed::LOWER_BOUND,
    listed::UPPER_BOUND,
];

/// What is read of a manifest's, besides the ranges and partitions of a query's columns.
const ENTRY: [i32; 12] = [
    entry::STATUS,
    entry::DATA_FILE,
    entry::SEQUENCE_NUMBER,
    entry::PATH,
    entry::FORMAT,
    entry::RECORDS,
    entry::LENGTH,
    entry::KEY_METADATA,
    entry::CONTENT,
    entry::REFERENCED_FILE,
    entry::VECTOR_OFFSET,
    entry::VECTOR_LENGTH,
];

/// Which files a manifest names.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Content {
    Data,
    Deletes,
}

/// A manifest of the snapshot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Manifest {
    pub path: String,
    pub length: u64,
    /// Its commit's, which files it added inherit.
    sequence_number: i64,
    pub content: Content,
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

/// What a manifest list says of all of a manifest's files.
#[derive(Debug)]
pub(crate) struct Listed {
    /// How they are partitioned.
    pub(crate) spec: i64,
    pub(crate) content: Content,
    pub(crate) sequence_number: i64,
}

impl Listed {
    pub(crate) fn of(record: &Record<'_>) -> Result<Self, Error> {
        let content = match record.long(listed::CONTENT)?.unwrap_or(0) {
            0 => Content::Data,
            1 => Content::Deletes,
            _ => return Err(Unsupported("a manifest of unknown content".into())),
        };
        let sequence_number = match (record.long(listed::SEQUENCE_NUMBER)?, content) {
            (Some(number), _) => number,
            // Version 1 has neither: its files are all data, from before any delete.
            (None, Content::Data) => 0,
            (None, Content::Deletes) => {
                return Err(Malformed("a manifest of deletes without a sequence number"))
            }
        };
        Ok(Self {
            spec: record.long(listed::SPEC)?.unwrap_or(0),
            content,
            sequence_number,
        })
    }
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
    for_each_record(list, &LISTED, room, |record| {
        let of_files = Listed::of(record)?;
        let ranges = match record.get(listed::PARTITIONS) {
            Some(Value::Array(summaries)) => {
                table.spec(of_files.spec)?.summarised(summaries, ranged)
            }
            _ => Vec::new(),
        };
        let path = required_string(record, listed::PATH)?;
        let bytes = listed_bytes::<Manifest>(&path) + range_bytes(&ranges);
        manifests.push(Manifest {
            path,
            length: count(record, listed::LENGTH)?,
            sequence_number: of_files.sequence_number,
            content: of_files.content,
            spec: of_files.spec,
            ranges,
        });
        Ok(bytes)
    })?;
    Ok(manifests)
}

impl DeleteFile {
    /// Whether it may delete rows of `file`.
    pub fn applies(&self, file: &DataFile) -> bool {
        let named = self.deletes.data_file();
        file.sequence_number <= self.sequence_number && named.is_none_or(|path| path == file.path)
    }
}

impl Deletes {
    /// The one data file they are of, if it is named.
    fn data_file(&self) -> Option<&str> {
        match self {
            Self::Positions { data_file } => data_file.as_deref(),
            Self::Vector { data_file, .. } => Some(data_file),
        }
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
        // Cut at the end of a block, it would only seem to name fewer files. A longer one has lost
        // nothing: its writer gave the wrong length, by which no buffer is sized.
        if (bytes.len() as u64) < manifest.length {
            return Err(Malformed("a manifest is shorter than its list says"));
        }
        let spec = table.spec(manifest.spec)?;
        let mut wanted = ENTRY.to_vec();
        if !ranged.is_empty() {
            wanted.extend(entry::LOWER_BOUNDS.iter().chain(&entry::UPPER_BOUNDS));
        }
        if !spec.fields.is_empty() {
            wanted.push(entry::PARTITION);
            wanted.extend(spec.fields.iter().map(|field| field.id));
        }
        for_each_record(bytes, &wanted, room, |record| {
            let Some(sequence_number) = live(record, manifest)? else {
                return Ok(0);
            };
            let Some(Value::Record(file)) = record.get(entry::DATA_FILE) else {
                return Err(Malformed("a manifest entry without a file"));
            };
            if file.get(entry::KEY_METADATA).is_some() {
                return Err(Unsupported("encrypted files".into()));
            }
            match manifest.content {
                Content::Data => {
                    let file = data_file(file, sequence_number, spec, ranged)?;
                    // Its columns here, then as text for the host and as what it gives back.
                    let bytes = listed_bytes::<DataFile>(&file.path)
                        + range_bytes(&file.ranges)
                        + 32 * file.partitioned.capacity() as u64;
                    self.data.push(file);
                    Ok(bytes)
                }
                Content::Deletes => {
                    let file = delete_file(file, sequence_number)?;
                    let named = file.deletes.data_file().map_or(0, str::len);
                    let bytes = listed_bytes::<DeleteFile>(&file.path) + named as u64;
                    self.deletes.push(file);
                    Ok(bytes)
                }
            }
        })
    }
}

/// The sequence number of `record`'s file, one of `manifest`'s: none of a file that the commit
/// which wrote the manifest deleted.
fn live(record: &Record<'_>, manifest: &Manifest) -> Result<Option<i64>, Error> {
    let inherits = match record.long(entry::STATUS)? {
        Some(0) => false,
        Some(1) => true,
        Some(2) => return Ok(None),
        _ => return Err(Malformed("a manifest entry without a status")),
    };
    match record.long(entry::SEQUENCE_NUMBER)? {
        Some(number) => Ok(Some(number)),
        // Version 1 numbers nothing, and its manifests are all of number 0.
        None if inherits || manifest.sequence_number == 0 => Ok(Some(manifest.sequence_number)),
        None => Err(Malformed("a file kept without its sequence number")),
    }
}

/// The data file `file`, partitioned by `spec`, with the ranges of `ranged`'s columns.
fn data_file(
    file: &Record<'_>,
    sequence_number: i64,
    spec: &Spec,
    ranged: &[&Column],
) -> Result<DataFile, Error> {
    if file.long(entry::CONTENT)?.unwrap_or(0) != 0 {
        return Err(Malformed("a file of deletes among data files"));
    }
    match format(file)?.as_str() {
        "parquet" => {}
        other => return Err(Unsupported(format!("{other} files"))),
    }
    let partition = match file.get(entry::PARTITION) {
        Some(Value::Record(partition)) => partition,
        _ if spec.fields.is_empty() => &Record::default(),
        _ => return Err(Malformed("a file without its partition")),
    };
    let said = ranged.iter();
    let said = said.filter_map(|column| Some((column.id, range(file, column)?)));
    Ok(DataFile {
        path: required_string(file, entry::PATH)?,
        length: count(file, entry::LENGTH)?,
        records: count(file, entry::RECORDS)?,
        sequence_number,
        ranges: said.chain(spec.of_file(partition, ranged)).collect(),
        partitioned: spec.columns_held(partition),
    })
}

fn delete_file(file: &Record<'_>, sequence_number: i64) -> Result<DeleteFile, Error> {
    let data_file = || Ok(file.string(entry::REFERENCED_FILE)?.map(str::to_owned));
    let format = format(file)?;
    let deletes = match (file.long(entry::CONTENT)?.unwrap_or(0), format.as_str()) {
        (0, _) => return Err(Malformed("a data file among files of deletes")),
        (1, "parquet") => Deletes::Positions {
            data_file: data_file()?,
        },
        (1, "puffin") => Deletes::Vector {
            data_file: data_file()?.ok_or(Malformed("a deletion vector of no data file"))?,
            offset: count(file, entry::VECTOR_OFFSET)?,
            length: count(file, entry::VECTOR_LENGTH)?,
        },
        (1, _) => return Err(Unsupported(format!("{format} files"))),
        (2, _) => return Err(Unsupported("equality deletes".into())),
        (content, _) => {
            return Err(Unsupported(format!(
                "a file of content {content}, which is neither data nor deletes"
            )))
        }
    };
    Ok(DeleteFile {
        path: required_string(file, entry::PATH)?,
        length: count(file, entry::LENGTH)?,
        records: count(file, entry::RECORDS)?,
        sequence_number,
        deletes,
    })
}

fn format(file: &Record<'_>) -> Result<String, Error> {
    Ok(required_string(file, entry::FORMAT)?.to_ascii_lowercase())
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
