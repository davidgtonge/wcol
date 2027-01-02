//! The types read: numbers, booleans and text, and those stored as numbers.

use wcol_data::catalog::{Logical, PhysicalType, TimeUnit};
use wcol_data::error::WcolResult;

use crate::flat::Table;
use crate::footer::id;
use crate::{damaged, refused};

/// A number's representation, numbered as the format numbers it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PType {
    U8,
    U16,
    U32,
    U64,
    I8,
    I16,
    I32,
    I64,
    F16,
    F32,
    F64,
}

impl PType {
    pub(crate) fn from_code(code: u64) -> WcolResult<Self> {
        use PType::*;
        [U8, U16, U32, U64, I8, I16, I32, I64, F16, F32, F64]
            .get(usize::try_from(code).unwrap_or(usize::MAX))
            .copied()
            .ok_or_else(|| damaged("an unknown number type"))
    }

    /// The bytes of a number of this type.
    pub fn width(self) -> usize {
        match self {
            Self::U8 | Self::I8 => 1,
            Self::U16 | Self::I16 | Self::F16 => 2,
            Self::U32 | Self::I32 | Self::F32 => 4,
            Self::U64 | Self::I64 | Self::F64 => 8,
        }
    }

    pub(crate) fn is_unsigned(self) -> bool {
        matches!(self, Self::U8 | Self::U16 | Self::U32 | Self::U64)
    }

    pub(crate) fn is_float(self) -> bool {
        matches!(self, Self::F16 | Self::F32 | Self::F64)
    }

    /// The low bytes of `bits` that a number of this type holds, sign-extended if it is signed.
    pub(crate) fn extend(self, bits: u64) -> u64 {
        let unused = 64 - 8 * self.width() as u32;
        match self {
            Self::I8 | Self::I16 | Self::I32 | Self::I64 => {
                (((bits << unused) as i64) >> unused) as u64
            }
            _ => (bits << unused) >> unused,
        }
    }
}

/// What a column's values are stored as.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Type {
    Bool,
    Number(PType),
    Utf8,
    Binary,
}

impl Type {
    /// What its values are lent as, and so what a predicate on them compiles for.
    pub fn physical(self) -> PhysicalType {
        match self {
            Self::Bool => PhysicalType::Boolean,
            Self::Utf8 | Self::Binary => PhysicalType::ByteArray,
            Self::Number(ptype) => match ptype {
                PType::U8 | PType::U16 | PType::I8 | PType::I16 | PType::I32 => PhysicalType::Int32,
                // The scanner widens the one and refuses `U64`.
                PType::U32 | PType::I64 | PType::U64 => PhysicalType::Int64,
                PType::F16 | PType::F32 => PhysicalType::Float,
                PType::F64 => PhysicalType::Double,
            },
        }
    }
}

/// The names of the `DType` union's members, by its tag.
const KINDS: [&str; 15] = [
    "none",
    "null",
    "bool",
    "primitive",
    "decimal",
    "utf8",
    "binary",
    "struct",
    "list",
    "extension",
    "fixed-size list",
    "variant",
    "union",
    "map",
    "fixed-size binary",
];

/// What a `DType` table says of a column.
#[derive(Clone, Copy)]
pub struct Typed {
    pub ty: Type,
    pub logical: Logical,
    pub nullable: bool,
}

/// The type a `DType` table holds.
pub fn column(dtype: Table<'_>) -> WcolResult<Typed> {
    let tag = dtype.u8(0)?;
    let of = dtype
        .table(1)?
        .ok_or_else(|| damaged("a type of no kind"))?;
    let typed = |ty, logical, flag| {
        let nullable = of.u8(flag)? != 0;
        Ok(Typed {
            ty,
            logical,
            nullable,
        })
    };
    match tag {
        2 => typed(Type::Bool, Logical::None, 0),
        3 => {
            let ptype = PType::from_code(u64::from(of.u8(0)?))?;
            match ptype {
                PType::U64 => Err(refused("a column of unsigned 64-bit integers")),
                PType::F16 => Err(refused("a column of 16-bit floats")),
                _ => typed(Type::Number(ptype), integer(ptype), 1),
            }
        }
        4 => {
            let (ty, logical) = decimal(of.u8(0)?, of.u8(1)? as i8)?;
            typed(ty, logical, 2)
        }
        5 => typed(Type::Utf8, Logical::String, 0),
        6 => typed(Type::Binary, Logical::None, 0),
        9 => extension(of),
        _ => {
            let kind = KINDS.get(usize::from(tag)).copied().unwrap_or("unknown");
            Err(refused(format_args!("a column of the {kind} type")))
        }
    }
}

/// A narrow integer's width, which the type it is lent as does not say.
fn integer(ptype: PType) -> Logical {
    let (bits, signed) = match ptype {
        PType::I8 => (8, true),
        PType::I16 => (16, true),
        PType::U8 => (8, false),
        PType::U16 => (16, false),
        _ => return Logical::None,
    };
    Logical::Integer { bits, signed }
}

/// Decimals of `precision` digits, `scale` of them after the point, are read as the integer of all
/// their digits, in the narrowest type that Parquet has for so many.
fn decimal(precision: u8, scale: i8) -> WcolResult<(Type, Logical)> {
    let ptype = match precision {
        1..=9 => PType::I32,
        _ => PType::I64,
    };
    match u8::try_from(scale) {
        Ok(scale) if (1..=18).contains(&precision) && scale <= precision => {
            Ok((Type::Number(ptype), Logical::Decimal { precision, scale }))
        }
        _ => Err(refused(format_args!(
            "a column of decimals of {precision} digits, {scale} of them after the point,"
        ))),
    }
}

/// An extension type `of` an ID, with metadata, over a type it is stored as: of those, the dates
/// and times that Parquet has too.
fn extension(of: Table<'_>) -> WcolResult<Typed> {
    let id = id(of.bytes(0)?)?;
    let unit = |code| match code {
        0 => TimeUnit::Nanos,
        1 => TimeUnit::Micros,
        2 => TimeUnit::Millis,
        _ => TimeUnit::Seconds,
    };
    if !matches!(id, "vortex.date" | "vortex.time" | "vortex.timestamp") {
        return Err(refused(format_args!("a column of the extension type {id}")));
    }
    let form = || refused(format_args!("a column of the type {id} in this form"));
    // Never another extension type.
    let storage = of.table(1)?.ok_or_else(form)?;
    if storage.u8(0)? != 3 {
        return Err(form());
    }
    let stored = column(storage)?;
    let Type::Number(ptype) = stored.ty else {
        return Err(form());
    };
    let logical = match (id, ptype, of.bytes(2)?) {
        ("vortex.date", PType::I32, [4]) => Logical::Date,
        ("vortex.date", PType::I64, [2]) => {
            return Err(refused("a column of dates in milliseconds"));
        }
        ("vortex.time", PType::I32, [3]) => return Err(refused("a column of times in seconds")),
        ("vortex.time", PType::I32, [code @ 2]) | ("vortex.time", PType::I64, [code @ 0..=1]) => {
            Logical::Time {
                unit: unit(*code),
                utc: false,
            }
        }
        // The unit, and the length of a time zone's name before it. A time with one is in UTC.
        ("vortex.timestamp", PType::I64, [code @ 0..=3, low, high, zone @ ..])
            if zone.len() == usize::from(u16::from_le_bytes([*low, *high])) =>
        {
            Logical::Timestamp {
                unit: unit(*code),
                utc: !zone.is_empty(),
            }
        }
        _ => return Err(form()),
    };
    Ok(Typed { logical, ..stored })
}
