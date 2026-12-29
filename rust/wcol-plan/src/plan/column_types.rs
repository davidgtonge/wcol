//! Which columns WCOL reads as their files mean them: flat columns, of a logical type it
//! honours. A query reading any other is refused as it is planned, before the footer can answer
//! it or a scan decode it.
//!
//! Every type honoured is read at a width WCOL has: a DATE, TIME, TIMESTAMP or DECIMAL as the
//! integer it is stored as, a UUID as its 16 bytes. What they mean matters only where values
//! meet text, as literals are planned and results print ([`print`]).

use wcol_data::catalog::PhysicalType;
use wcol_data::catalog::{Logical, TimeUnit};
use wcol_data::error::WcolResult;
use wcol_exec::program::result_columns::{Print, ResultColumn};
use wcol_exec::tasks::join::joins_on;
use wcol_parquet::footer_plan::{Leaf, Plan};

use crate::plan::refusal::{Refusal, Unread};
#[cfg(feature = "trino")]
use crate::plan::sql_parser::Alike;
use crate::plan::sql_parser::KeyKind;
#[cfg(feature = "native")]
use crate::plan::sql_parser::ResultType;
use crate::plan::table_files::TableFiles;

/// Refuse a query reading `columns` of `files`, one table's, unless WCOL reads each as its
/// files mean it. Columns past the leaves (row ids, computed columns) are WCOL's own.
pub(crate) fn check_read(columns: &[u32], files: &TableFiles<'_>) -> WcolResult<()> {
    let leaves = files.leaves()?;
    for &column in columns {
        let Some(leaf) = leaves.get(column as usize) else {
            continue;
        };
        if let Some(why) = unread_of(files, column, leaf) {
            let name = leaf.name.clone();
            return Err(Refusal::Column { name, why }.into());
        }
    }
    Ok(())
}

/// Why WCOL does not read `column` of `files`, one table's, whose leaf is `leaf`, if it does not.
fn unread_of(files: &TableFiles<'_>, column: u32, leaf: &Leaf) -> Option<Unread> {
    files
        .unread(column)
        .or_else(|| unread(leaf, || below_sign_bit(files.objects(), column)))
}

/// The column of `files`, one table's, whose chunks take the fewest bytes, of those WCOL reads:
/// what a scan that only counts rows reads. A scan of a CSV file counts them without a column.
pub(crate) fn narrowest(files: &TableFiles<'_>) -> WcolResult<Option<u32>> {
    let objects = files.objects();
    if objects.is_empty() {
        return Ok(None);
    }
    let leaves = files.leaves()?;
    let mut bytes = vec![0u64; leaves.len()];
    for chunk in objects.iter().flat_map(|(_, footer)| &footer.chunks) {
        if let Some(bytes) = bytes.get_mut(chunk.leaf as usize) {
            *bytes = bytes.saturating_add(chunk.pages.len);
        }
    }
    let mut columns: Vec<_> = (0u32..).zip(leaves).zip(bytes).collect();
    columns.sort_by_key(|(_, bytes)| *bytes);
    let mut columns = columns.into_iter().map(|(column, _)| column);
    let read = columns.find(|(column, leaf)| unread_of(files, *column, leaf).is_none());
    Ok(read.map(|(column, _)| column))
}

/// Whether WCOL reads `leaf`'s type, whatever its values are.
pub(crate) fn is_read(leaf: &Leaf) -> bool {
    unread(leaf, || true).is_none()
}

/// Why WCOL does not read `leaf` as its file means it, if it does not. `fits` says whether its
/// values lie below its physical type's sign bit; it is asked only of an unsigned integer as
/// wide as its physical type.
fn unread(leaf: &Leaf, fits: impl FnOnce() -> bool) -> Option<Unread> {
    if !leaf.is_flat() {
        return Some(Unread::Nested);
    }
    let physical = leaf.physical;
    // Its integer's width in bits, and the decimal digits that width always holds.
    let (width, digits) = match physical {
        PhysicalType::Int32 => (32, 9),
        PhysicalType::Int64 => (64, 18),
        _ => (0, 0),
    };
    match leaf.logical {
        // NULLs alone are read as their physical type's, as DuckDB does.
        Logical::None | Logical::Null => None,
        Logical::String | Logical::Enum | Logical::Json if physical == PhysicalType::ByteArray => {
            None
        }
        Logical::Date
        | Logical::Time {
            unit: TimeUnit::Millis,
            ..
        } if width == 32 => None,
        Logical::Time {
            unit: TimeUnit::Micros | TimeUnit::Nanos,
            ..
        }
        | Logical::Timestamp { .. }
            if width == 64 =>
        {
            None
        }
        Logical::Decimal { precision, scale }
            if (1..=digits).contains(&precision) && (0..=precision).contains(&scale) =>
        {
            None
        }
        Logical::Uuid
            if physical == PhysicalType::FixedLenByteArray && leaf.type_length == Some(16) =>
        {
            None
        }
        // As wide as its physical type, or narrower in an INT32. A narrower unsigned integer
        // never reaches the sign bit; a full-width one does from 2^(bits - 1).
        Logical::Integer { bits, signed }
            if bits == width || (width == 32 && matches!(bits, 8 | 16)) =>
        {
            (!signed && bits == width && !fits()).then_some(Unread::Unsigned { bits })
        }
        logical => Some(Unread::Type { logical, physical }),
    }
}

/// Whether every value of `column` lies below its physical type's sign bit, by its chunks'
/// statistics: each chunk holds no value, or its least is not negative. Sound in either order a
/// writer keeps them: ordered unsigned, a chunk reaching the sign bit has a greatest value that
/// reads negative, so below its least, and [`int_range`] drops the pair; ordered signed, its least
/// reads negative.
///
/// [`int_range`]: wcol_parquet::footer_plan::int_range
fn below_sign_bit(objects: &[(&str, &Plan)], column: u32) -> bool {
    objects.iter().all(|(_, footer)| {
        footer
            .chunks
            .iter()
            .filter(|chunk| chunk.leaf == column)
            .all(|chunk| {
                footer.holds_no_value(chunk) || chunk.int_range.is_some_and(|(min, _)| min >= 0)
            })
    })
}

/// How a column of `logical`, stored as `physical`, prints, and so reads a literal compared with
/// it, once [`check_read`] honours it.
pub(crate) fn print(logical: Logical, physical: PhysicalType) -> Print {
    match logical {
        Logical::Decimal { scale, .. } => Print::Decimal { scale },
        Logical::Date => Print::Date,
        Logical::Time { unit, utc } => Print::Time { unit, utc },
        Logical::Timestamp { unit, utc } => Print::Timestamp { unit, utc },
        Logical::Uuid => Print::Uuid,
        _ if physical == PhysicalType::Boolean => Print::Boolean,
        _ => Print::Plain,
    }
}

/// The type of `leaf`'s values, once [`check_read`] honours it.
#[cfg(feature = "native")]
pub(crate) fn stored_type(leaf: &Leaf) -> ResultType {
    match (leaf.logical, leaf.physical) {
        (Logical::Decimal { precision, scale }, _) => ResultType::Decimal { precision, scale },
        (Logical::Date, _) => ResultType::Date,
        (Logical::Time { unit, utc }, _) => ResultType::Time { unit, utc },
        (Logical::Timestamp { unit, utc }, _) => ResultType::Timestamp { unit, utc },
        (Logical::Uuid, _) => ResultType::Uuid,
        (
            Logical::Integer {
                bits: 32,
                signed: false,
            },
            _,
        ) => ResultType::Int53,
        (_, PhysicalType::Boolean) => ResultType::Boolean,
        (_, PhysicalType::Int32) => ResultType::Int32,
        (_, PhysicalType::Int64) => ResultType::Int64,
        (_, PhysicalType::Float) => ResultType::Float32,
        (_, PhysicalType::Double) => ResultType::Float64,
        (Logical::String | Logical::Enum | Logical::Json, _) => ResultType::Text,
        _ => ResultType::Bytes,
    }
}

/// What `leaf`'s column is as a join's key: `None` where a join takes it as none.
pub(crate) fn key_kind(leaf: &Leaf) -> Option<KeyKind> {
    joins_on(leaf.physical).then_some(match (leaf.logical, leaf.physical) {
        (
            Logical::None | Logical::Integer { signed: true, .. },
            PhysicalType::Int32 | PhysicalType::Int64,
        ) => KeyKind::Integer,
        (Logical::String, _) => KeyKind::Text,
        (Logical::Date, _) => KeyKind::Date,
        _ => KeyKind::Other,
    })
}

/// How Trino differs in the type of `leaf`'s values.
#[cfg(feature = "trino")]
pub(crate) fn alike(leaf: &Leaf) -> Alike {
    if !leaf.is_flat() {
        return Alike::No;
    }
    match stored_type(leaf) {
        ResultType::Int32
        | ResultType::Int64
        | ResultType::Text
        | ResultType::Timestamp {
            unit: TimeUnit::Millis | TimeUnit::Micros,
            utc: false,
        } => Alike::Yes,
        ResultType::Date => Alike::Date,
        ResultType::Float64 => Alike::Double,
        // Trino's sum of a REAL is one, its average of a DECIMAL is one; the others print otherwise.
        ResultType::Boolean
        | ResultType::Int53
        | ResultType::IntegerSum
        | ResultType::Float32
        | ResultType::Decimal { .. }
        | ResultType::Bytes
        | ResultType::Uuid
        | ResultType::Time { .. }
        | ResultType::Timestamp { .. } => Alike::No,
    }
}

/// The logical type of a column that prints as `print`, stored as `physical`: [`print`]'s own,
/// a DECIMAL of as many digits as its integer always holds.
pub(crate) fn logical(print: Print, physical: PhysicalType) -> Logical {
    match print {
        Print::Plain | Print::Boolean => Logical::None,
        Print::Decimal { scale } => Logical::Decimal {
            precision: if physical == PhysicalType::Int32 {
                9
            } else {
                18
            },
            scale,
        },
        Print::Date => Logical::Date,
        Print::Time { unit, utc } => Logical::Time { unit, utc },
        Print::Timestamp { unit, utc } => Logical::Timestamp { unit, utc },
        Print::Uuid => Logical::Uuid,
    }
}

/// The footer of a file a table step wrote of its result `columns`, in order, each typed as it
/// prints: the file holds their values, but says what they mean of a DATE and a TIMESTAMP
/// alone, and of one in seconds none can.
pub(crate) fn typed_step(mut footer: Plan, columns: &[ResultColumn]) -> Plan {
    for (leaf, column) in footer.leaves.iter_mut().zip(columns) {
        if column.print != Print::Plain {
            leaf.logical = logical(column.print, leaf.physical);
        }
    }
    footer
}

#[cfg(test)]
mod tests;
