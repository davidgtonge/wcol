//! The types read: numbers, booleans and text.

use wcol_data::catalog::PhysicalType;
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

/// The type a `DType` table holds, and whether its values may be NULL.
pub fn column(dtype: Table<'_>) -> WcolResult<(Type, bool)> {
    let tag = dtype.u8(0)?;
    let of = dtype
        .table(1)?
        .ok_or_else(|| damaged("a type of no kind"))?;
    let flag = |n| of.u8(n).map(|flag| flag != 0);
    match tag {
        2 => Ok((Type::Bool, flag(0)?)),
        3 => {
            let ptype = PType::from_code(u64::from(of.u8(0)?))?;
            match ptype {
                PType::U64 => Err(refused("a column of unsigned 64-bit integers")),
                PType::F16 => Err(refused("a column of 16-bit floats")),
                _ => Ok((Type::Number(ptype), flag(1)?)),
            }
        }
        5 => Ok((Type::Utf8, flag(0)?)),
        6 => Ok((Type::Binary, flag(0)?)),
        9 => Err(refused(format_args!(
            "a column of the extension type {}",
            id(of.bytes(0)?)?
        ))),
        _ => {
            let kind = KINDS.get(usize::from(tag)).copied().unwrap_or("unknown");
            Err(refused(format_args!("a column of the {kind} type")))
        }
    }
}
