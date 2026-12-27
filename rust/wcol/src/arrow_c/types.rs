//! What Arrow's types are to WCOL: a column for each field of a schema, and how its values lie.

use wcol_data::catalog::{Logical, TimeUnit};
use wcol_data::error::WcolResult;
use wcol_parquet::encoding::Physical;
use wcol_parquet::footer_plan::Leaf;
use wcol_plan::plan::held::Facts;

use super::{ArrowSchema, NULLABLE};

/// A column of a table.
pub(super) enum Column {
    Read {
        leaf: Leaf,
        layout: Layout,
        /// Of the chunks held so far.
        facts: Facts,
    },
    /// Of a type WCOL does not read.
    Unread { name: String, ty: String },
}

/// How a column lies, as [`HeldValues`](wcol_exec::tasks::scan::held::HeldValues) has it.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Layout {
    Bool,
    Int(IntKind),
    I128,
    F32,
    F64,
    Text(TextKind),
    /// A dictionary's keys and the texts they name.
    Keyed {
        keys: IntKind,
        entries: TextKind,
    },
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum IntKind {
    I8,
    U8,
    I16,
    U16,
    I32,
    U32,
    I64,
    U64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum TextKind {
    Short,
    Long,
    View,
    Fixed(usize),
}

/// A layout, and what planning calls the type of what lies so.
type Typed<T> = (T, Physical, Logical);

/// What `field` is as a column.
pub(super) fn column(field: &ArrowSchema) -> WcolResult<Column> {
    let name = field.text(field.name)?;
    let format = field.text(field.format)?;
    let read = match field.dictionary() {
        None => plain(field, format),
        Some(entries) => {
            let entries = texts(entries, entries.text(entries.format)?);
            ints(format).zip(entries).map(|(keys, entries)| {
                let (entries, physical, logical) = entries;
                let keys = keys.0;
                (Layout::Keyed { keys, entries }, physical, logical)
            })
        }
    };
    let Some((layout, physical, logical)) = read else {
        return Ok(Column::Unread {
            name: name.into(),
            ty: type_name(field, format),
        });
    };
    let nullable = field.flags & NULLABLE != 0;
    let leaf = Leaf {
        logical,
        ..Leaf::flat(name, physical, nullable)
    };
    Ok(Column::Read {
        leaf,
        layout,
        facts: Facts::default(),
    })
}

/// What people call the type of `field`, of `format`, which WCOL does not read.
fn type_name(field: &ArrowSchema, format: &str) -> String {
    if field.dictionary().is_some() {
        return "an Arrow dictionary of other than text or bytes".into();
    }
    let (of, parameters) = format.split_once(':').unwrap_or((format, ""));
    let name = match of {
        "n" => "Null",
        "e" => "Float16",
        "d" => match other_width(parameters) {
            Some(width) => return format!("a decimal of {width} bits in Arrow"),
            None => "a decimal of more than 18 digits or of a scale outside them",
        },
        "tdm" => "Date64",
        "tts" => "Time32 in seconds",
        "tDs" | "tDm" | "tDu" | "tDn" => "Duration",
        "tiM" | "tiD" | "tin" => "Interval",
        "+l" | "+L" | "+vl" | "+vL" | "+w" => "a list",
        "+s" => "a struct",
        "+m" => "a map",
        "+ud" | "+us" => "a union",
        "+r" => "run-end encoded",
        _ => return format!("of Arrow's format {format:?}"),
    };
    format!("{name} in Arrow")
}

/// An integer that is only that.
fn ints(format: &str) -> Option<Typed<IntKind>> {
    use Physical::{Int32, Int64};
    let int = |bits, signed| Logical::Integer { bits, signed };
    Some(match format {
        "c" => (IntKind::I8, Int32, int(8, true)),
        "C" => (IntKind::U8, Int32, int(8, false)),
        "s" => (IntKind::I16, Int32, int(16, true)),
        "S" => (IntKind::U16, Int32, int(16, false)),
        "i" => (IntKind::I32, Int32, Logical::None),
        // Widened, as WCOL has no unsigned numbers.
        "I" => (IntKind::U32, Int64, Logical::None),
        "l" => (IntKind::I64, Int64, Logical::None),
        "L" => (IntKind::U64, Int64, Logical::None),
        _ => return None,
    })
}

/// Text or bytes, of `field`'s `format`.
fn texts(field: &ArrowSchema, format: &str) -> Option<Typed<TextKind>> {
    use Physical::{ByteArray, FixedLenByteArray};
    Some(match format {
        "u" => (TextKind::Short, ByteArray, Logical::String),
        "U" => (TextKind::Long, ByteArray, Logical::String),
        "vu" => (TextKind::View, ByteArray, Logical::String),
        "z" => (TextKind::Short, ByteArray, Logical::None),
        "Z" => (TextKind::Long, ByteArray, Logical::None),
        "vz" => (TextKind::View, ByteArray, Logical::None),
        _ => {
            let width: usize = format.strip_prefix("w:")?.parse().ok()?;
            let logical = match width {
                16 if field.is_uuid() => Logical::Uuid,
                1..=0x10_0000 => Logical::None,
                _ => return None,
            };
            (TextKind::Fixed(width), FixedLenByteArray(width), logical)
        }
    })
}

/// A column of `field`, of `format`, which is no dictionary.
fn plain(field: &ArrowSchema, format: &str) -> Option<Typed<Layout>> {
    use Physical::{Boolean, Double, Float, Int32};
    if let Some((kind, physical, logical)) = ints(format) {
        return Some((Layout::Int(kind), physical, logical));
    }
    if let Some((kind, physical, logical)) = texts(field, format) {
        return Some((Layout::Text(kind), physical, logical));
    }
    Some(match format {
        "b" => (Layout::Bool, Boolean, Logical::None),
        "f" => (Layout::F32, Float, Logical::None),
        "g" => (Layout::F64, Double, Logical::None),
        "tdD" => (Layout::Int(IntKind::I32), Int32, Logical::Date),
        _ => return parameterised(format),
    })
}

/// The width that a decimal's `parameters` give, as they say it, if it is another than 128 bits,
/// which is also what Arrow means by none.
fn other_width(parameters: &str) -> Option<&str> {
    let width = parameters.splitn(3, ',').nth(2);
    width.filter(|width| *width != "128")
}

fn parameterised(format: &str) -> Option<Typed<Layout>> {
    use Physical::{Int32, Int64};
    let (of, parameters) = format.split_once(':').unwrap_or((format, ""));
    let unit = |of: &str| {
        Some(match of.as_bytes().last()? {
            b's' => TimeUnit::Seconds,
            b'm' => TimeUnit::Millis,
            b'u' => TimeUnit::Micros,
            b'n' => TimeUnit::Nanos,
            _ => return None,
        })
    };
    let (narrow, wide) = (Layout::Int(IntKind::I32), Layout::Int(IntKind::I64));
    Some(match of {
        "ttm" | "ttu" | "ttn" => {
            let (unit, utc) = (unit(of)?, false);
            let (layout, physical) = match unit {
                TimeUnit::Seconds | TimeUnit::Millis => (narrow, Int32),
                TimeUnit::Micros | TimeUnit::Nanos => (wide, Int64),
            };
            (layout, physical, Logical::Time { unit, utc })
        }
        // A zone says how to show an instant, which its value counts from UTC.
        "tss" | "tsm" | "tsu" | "tsn" => {
            let (unit, utc) = (unit(of)?, !parameters.is_empty());
            (wide, Int64, Logical::Timestamp { unit, utc })
        }
        "d" => {
            if other_width(parameters).is_some() {
                return None;
            }
            let mut digits = parameters.split(',');
            let mut next = || digits.next()?.parse::<u8>().ok();
            // The most digits that 64 bits always hold.
            let precision = next().filter(|precision| *precision <= 18)?;
            let scale = next().filter(|scale| *scale <= precision)?;
            (Layout::I128, Int64, Logical::Decimal { precision, scale })
        }
        _ => return None,
    })
}

#[cfg(test)]
mod tests;
