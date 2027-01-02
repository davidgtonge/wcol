//! The data files of an Iceberg or Delta table as one table. Each file has the columns its writer
//! knew, under the names and in the order they had then; the table's schema names them by field id.
//! Here each file's footer becomes one of the table's schema, without the rows the table deleted, so
//! that everything after plans files that agree, as a table of plain Parquet files does.

use crate::plan::refusal::bad_input;
use std::collections::BTreeMap;
use std::sync::Arc;

use wcol_data::catalog::PhysicalType;
use wcol_data::catalog::{Logical, TimeUnit};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_iceberg::{Column, ColumnType, Constant, Constants};
use wcol_parquet::footer::{self, Leaf};
use wcol_parquet::footer_plan::{Bounds, Chunk, Plan, SplitHint};

use crate::plan::TableFile;

/// The data files whose footers are `footers`, each with the leaves of a table of `columns`
/// ([`as_table`]) and without its rows of `deleted`, which has each file's, or is empty.
pub fn data_files(
    columns: &[Column],
    footers: &[&Plan],
    partitioned: &[Constants],
    deleted: &[Vec<u64>],
) -> WcolResult<Vec<TableFile>> {
    let deleted = deleted.iter().map(Vec::as_slice);
    as_table(columns, footers, partitioned)?
        .into_iter()
        .zip(deleted.chain(std::iter::repeat(&[][..])))
        .map(|(file, rows)| Ok(TableFile::Parquet(Arc::new(with_deleted(file, rows)?))))
        .collect()
}

/// The footers of `files`, a table's data files.
pub fn footers(files: &[TableFile]) -> WcolResult<Vec<&Plan>> {
    let footers: Option<Vec<_>> = files.iter().map(TableFile::footer).collect();
    footers.ok_or_else(|| refused("a data file that is not Parquet".into()))
}

/// `files`' footers, each with the leaves of a table of `columns`, in order: its own chunks
/// where it has the column, by field id, and [`footer::Chunk::ABSENT`] where its partition has the
/// column's value, which then stands for any the file has, or it was written before the column was
/// added. `partitioned` has what each file's partition says; it may be empty.
pub fn as_table(
    columns: &[Column],
    files: &[&Plan],
    partitioned: &[Constants],
) -> WcolResult<Vec<Plan>> {
    let partitioned = partitioned.iter().map(Vec::as_slice);
    let files = (files
        .iter()
        .zip(partitioned.chain(std::iter::repeat(&[][..]))))
    .map(|(file, constants)| DataFile::of(columns, file, constants))
    .collect::<WcolResult<Vec<_>>>()?;
    let leaves = columns
        .iter()
        .map(|column| table_leaf(column, &files))
        .collect::<WcolResult<Vec<_>>>()?;
    Ok((files.iter())
        .map(|file| file_as_table(columns, &leaves, file))
        .collect())
}

/// A data file, and where it has each column from, by field id.
struct DataFile<'a> {
    footer: &'a Plan,
    /// Its leaf, of one that it has and whose value its partition does not tell.
    places: BTreeMap<i32, usize>,
    /// What its partition says of those that it has no leaf of.
    constants: BTreeMap<i32, &'a Constant>,
}

impl<'a> DataFile<'a> {
    /// Of a table of `columns`, whose partition says `partitioned`.
    fn of(
        columns: &[Column],
        footer: &'a Plan,
        partitioned: &'a [(i32, Constant)],
    ) -> WcolResult<Self> {
        let mut places = places(footer)?;
        let mut constants = BTreeMap::new();
        for (id, constant) in partitioned {
            let column = columns.iter().find(|column| column.id == *id);
            let told = column.is_some_and(|column| stored(constant, &unwritten(column)).is_some());
            if told || *constant == Constant::Null {
                places.remove(id);
            }
            if !places.contains_key(id) {
                constants.insert(*id, constant);
            }
        }
        Ok(Self {
            footer,
            places,
            constants,
        })
    }
}

/// `file` with its rows `rows`, by index, ascending, deleted.
fn with_deleted(file: Plan, rows: &[u64]) -> WcolResult<Plan> {
    let mut rest = rows;
    let mut first = 0u64;
    let mut deleted = Vec::with_capacity(file.row_groups.len());
    for &count in &file.row_groups {
        let end = first + count;
        let (ours, more) = rest.split_at(rest.partition_point(|&row| row < end));
        let index = |&row: &u64| u32::try_from(row - first);
        let ours = ours.iter().map(index).collect::<Result<_, _>>();
        deleted.push(ours.map_err(|_| refused("a row group of over 2^32 rows".into()))?);
        (rest, first) = (more, end);
    }
    if !rest.is_empty() {
        return Err(bad_input(
            "a table deletes rows its data file does not have",
        ));
    }
    let deleted = if rows.is_empty() { Vec::new() } else { deleted };
    Ok(Plan { deleted, ..file })
}

/// The footer of a table of `columns` without data files.
pub fn without_rows(columns: &[Column]) -> Plan {
    Plan {
        rows: 0,
        leaves: columns.iter().map(unwritten).collect(),
        field_ids: columns.iter().map(|column| Some(column.id)).collect(),
        row_groups: Vec::new(),
        deleted: Vec::new(),
        constants: Default::default(),
        chunks: Vec::new(),
        split_hints: Vec::new(),
    }
}

/// Each of a file's leaves by its field id.
fn places(file: &Plan) -> WcolResult<BTreeMap<i32, usize>> {
    let ids = file.field_ids.iter().enumerate();
    let places: BTreeMap<i32, usize> = ids.filter_map(|(leaf, id)| Some(((*id)?, leaf))).collect();
    if places.is_empty() {
        // Files a table took in as they were: their columns would be matched by a name mapping.
        return Err(refused("a data file without field ids".into()));
    }
    Ok(places)
}

/// The leaf every file has for `column`, once those that have it agree.
fn table_leaf(column: &Column, files: &[DataFile<'_>]) -> WcolResult<Leaf> {
    let name = &column.name;
    if column.column_type == ColumnType::Other {
        return Ok(nested(name));
    }
    let mut held: Option<Leaf> = None;
    let mut absent = false;
    for file in files {
        let Some(&at) = file.places.get(&column.id) else {
            absent |= matches!(file.constants.get(&column.id), None | Some(Constant::Null));
            continue;
        };
        let leaf = typed_leaf(column, &file.footer.leaves[at])?;
        if held.get_or_insert_with(|| leaf.clone()) != &leaf {
            return Err(refused(format!(
                "column {name}, which its data files store in different ways"
            )));
        }
    }
    if absent {
        if column.initial_default.is_some() {
            return Err(refused(format!(
                "column {name}, whose default fills data files written before it was added"
            )));
        }
        if column.required {
            return Err(bad_input(format!(
                "a data file lacks required column {name}"
            )));
        }
        if held.as_ref().is_some_and(|leaf| leaf.max_def == 0) {
            return Err(refused(format!(
                "column {name}, which some data files require and others lack"
            )));
        }
    }
    Ok(held.unwrap_or_else(|| unwritten(column)))
}

/// `leaf`, which a file stores `column` in, as the table's column: refused unless it holds
/// values of the column's type. A type may be widened after a file is written, and a file taken
/// in from elsewhere may count time in another unit.
fn typed_leaf(column: &Column, leaf: &Leaf) -> WcolResult<Leaf> {
    let as_table = unwritten(column);
    let same_width = leaf.type_length == as_table.type_length;
    let fits = match (column.column_type, leaf.logical) {
        (
            ColumnType::Decimal { precision, scale },
            Logical::Decimal {
                precision: p,
                scale: s,
            },
        ) => p <= precision && s == scale,
        (ColumnType::Decimal { .. }, _) => false,
        (ColumnType::Uuid | ColumnType::Fixed(_), logical) => {
            same_width && (logical == Logical::None || logical == as_table.logical)
        }
        (_, Logical::None) => true,
        (ColumnType::String, Logical::Enum | Logical::Json) => true,
        (ColumnType::Int, Logical::Integer { bits, signed }) => bits <= 32 && signed,
        (ColumnType::Long, Logical::Integer { signed, .. }) => signed,
        // Older annotations do not say whether a time is in UTC; the table does.
        (_, Logical::Time { unit, .. }) => {
            matches!(as_table.logical, Logical::Time { unit: of, .. } if of == unit)
        }
        (_, Logical::Timestamp { unit, .. }) => {
            matches!(as_table.logical, Logical::Timestamp { unit: of, .. } if of == unit)
        }
        (_, logical) => logical == as_table.logical,
    };
    let decimal = matches!(column.column_type, ColumnType::Decimal { .. });
    if !leaf.is_flat() || !fits || !(decimal || leaf.physical == as_table.physical) {
        return Err(refused(format!(
            "column {}, which a data file stores as another type than the table's",
            column.name
        )));
    }
    Ok(Leaf {
        physical: leaf.physical,
        type_length: leaf.type_length,
        max_def: leaf.max_def,
        ..as_table
    })
}

/// The leaf of `column` where no file has it: optional, as Iceberg says to store its type.
fn unwritten(column: &Column) -> Leaf {
    let time = |unit| Logical::Time { unit, utc: false };
    let timestamp = |unit, utc| Logical::Timestamp { unit, utc };
    let (physical, type_length, logical) = match column.column_type {
        ColumnType::Boolean => (PhysicalType::Boolean, None, Logical::None),
        ColumnType::Int => (PhysicalType::Int32, None, Logical::None),
        ColumnType::Long => (PhysicalType::Int64, None, Logical::None),
        ColumnType::Float => (PhysicalType::Float, None, Logical::None),
        ColumnType::Double => (PhysicalType::Double, None, Logical::None),
        ColumnType::Decimal { precision, scale } => {
            let logical = Logical::Decimal { precision, scale };
            match precision {
                0..=9 => (PhysicalType::Int32, None, logical),
                10..=18 => (PhysicalType::Int64, None, logical),
                _ => (PhysicalType::FixedLenByteArray, Some(16), logical),
            }
        }
        ColumnType::Date => (PhysicalType::Int32, None, Logical::Date),
        ColumnType::Time => (PhysicalType::Int64, None, time(TimeUnit::Micros)),
        ColumnType::Timestamp => (
            PhysicalType::Int64,
            None,
            timestamp(TimeUnit::Micros, false),
        ),
        ColumnType::Timestamptz => (PhysicalType::Int64, None, timestamp(TimeUnit::Micros, true)),
        ColumnType::TimestampNs => (PhysicalType::Int64, None, timestamp(TimeUnit::Nanos, false)),
        ColumnType::TimestamptzNs => (PhysicalType::Int64, None, timestamp(TimeUnit::Nanos, true)),
        ColumnType::String => (PhysicalType::ByteArray, None, Logical::String),
        ColumnType::Uuid => (PhysicalType::FixedLenByteArray, Some(16), Logical::Uuid),
        ColumnType::Fixed(length) => {
            let length = i32::try_from(length).ok();
            (PhysicalType::FixedLenByteArray, length, Logical::None)
        }
        ColumnType::Binary => (PhysicalType::ByteArray, None, Logical::None),
        ColumnType::Other => return nested(&column.name),
    };
    Leaf {
        name: column.name.clone(),
        physical,
        type_length,
        logical,
        max_def: 1,
        max_rep: 0,
    }
}

/// A column WCOL has no type for. Its leaf is not flat, so a query that reads it is refused, and
/// others are not.
fn nested(name: &str) -> Leaf {
    Leaf {
        name: name.to_owned(),
        physical: PhysicalType::ByteArray,
        type_length: None,
        logical: Logical::None,
        max_def: 2,
        max_rep: 1,
    }
}

fn file_as_table(columns: &[Column], leaves: &[Leaf], file: &DataFile<'_>) -> Plan {
    let from: Vec<Origin<'_>> = (columns.iter().zip(leaves))
        .map(|(column, leaf)| Origin::of(column, leaf, file))
        .collect();
    let file = file.footer;
    let split_hint = |from: &Origin<'_>| match from {
        Origin::File(at) => file.split_hints[*at].clone(),
        Origin::Partition(constant, Some(_)) => hint_of(constant),
        Origin::Partition(_, None) | Origin::Nowhere => SplitHint::Unknown,
    };
    let constant = |(leaf, from): (u32, &Origin<'_>)| match from {
        Origin::Partition(_, value) => Some((leaf, value.clone())),
        Origin::File(_) | Origin::Nowhere => None,
    };
    // A footer has a chunk of each leaf in each row group, in order.
    let chunks = (0u32..)
        .zip(&file.row_groups)
        .zip(file.chunks.chunks(file.leaves.len()))
        .flat_map(|((row_group, &rows), chunks)| {
            (0u32..).zip(&from).map(move |(leaf, from)| match from {
                Origin::File(at) => Chunk {
                    leaf,
                    ..chunks[*at].clone()
                },
                Origin::Partition(constant, value) => Chunk {
                    int_range: match (constant, value) {
                        (Constant::Int(value), Some(_)) if rows > 0 => Some((*value, *value)),
                        _ => None,
                    },
                    distinct_count: value.as_ref().map(|_| 1),
                    null_count: value.as_ref().map(|_| 0),
                    ..absent(leaf, row_group, rows)
                },
                Origin::Nowhere => absent(leaf, row_group, rows),
            })
        })
        .collect();
    Plan {
        rows: file.rows,
        leaves: leaves.to_vec(),
        field_ids: columns.iter().map(|column| Some(column.id)).collect(),
        row_groups: file.row_groups.clone(),
        deleted: file.deleted.clone(),
        constants: (0..).zip(&from).filter_map(constant).collect(),
        chunks,
        split_hints: from.iter().map(split_hint).collect(),
    }
}

/// Where the rows of a data file have a column of its table's from.
enum Origin<'a> {
    /// The file's own leaf, by its place.
    File(usize),
    /// Its partition, which says this: a value, and as the column's leaf stores it, or none if it
    /// cannot be told.
    Partition(&'a Constant, Option<Box<[u8]>>),
    /// They are NULL.
    Nowhere,
}

impl<'a> Origin<'a> {
    fn of(column: &Column, leaf: &Leaf, file: &DataFile<'a>) -> Self {
        if !leaf.is_flat() {
            return Self::Nowhere;
        }
        match (file.places.get(&column.id), file.constants.get(&column.id)) {
            (Some(&at), _) => Self::File(at),
            (None, Some(constant)) if **constant != Constant::Null => {
                Self::Partition(constant, stored(constant, leaf))
            }
            (None, _) => Self::Nowhere,
        }
    }
}

/// `constant` as `leaf` stores a value, PLAIN, a byte array without its length. None of one that is
/// not told, or is not of the leaf's type.
fn stored(constant: &Constant, leaf: &Leaf) -> Option<Box<[u8]>> {
    match (constant, leaf.physical) {
        (Constant::Int(value), PhysicalType::Boolean) => Some([u8::from(*value != 0)].into()),
        (Constant::Int(value), PhysicalType::Int32) => {
            Some(i32::try_from(*value).ok()?.to_le_bytes().into())
        }
        (Constant::Int(value), PhysicalType::Int64) => Some(value.to_le_bytes().into()),
        (Constant::Float(value), PhysicalType::Float) => Some((*value as f32).to_le_bytes().into()),
        (Constant::Float(value), PhysicalType::Double) => Some(value.to_le_bytes().into()),
        (Constant::Bytes(bytes), PhysicalType::ByteArray) => Some(bytes.as_slice().into()),
        _ => None,
    }
}

/// Where to split a sort by a leaf that has `constant` in all of a file's rows.
fn hint_of(constant: &Constant) -> SplitHint {
    match constant {
        Constant::Float(value) if !value.is_nan() => SplitHint::Float(Bounds {
            min: Some(*value),
            max: Some(*value),
        }),
        Constant::Bytes(bytes) if !bytes.is_empty() => SplitHint::Bytes(Bounds {
            min: Some(bytes.clone()),
            max: Some(bytes.clone()),
        }),
        _ => SplitHint::Unknown,
    }
}

/// The chunk of a leaf its file lacks, whose statistics say every row is NULL.
fn absent(leaf: u32, row_group: u32, rows: u64) -> Chunk {
    Chunk {
        leaf,
        row_group,
        pages: footer::Chunk::ABSENT,
        has_page_index: false,
        int_range: None,
        distinct_count: Some(0),
        null_count: Some(rows),
    }
}

pub fn refused(what: String) -> WcolError {
    WcolError::new(
        ErrorClass::Refused,
        format!("WCOL cannot read this table: {what}"),
    )
}

#[cfg(test)]
mod tests;
