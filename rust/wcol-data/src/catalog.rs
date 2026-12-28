//! A scan's column catalog: what each column is, as filters, group keys and sinks read it.

/// What a scan column is, for filters and group keys: [`PhysicalType::kind`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnKind {
    Number,
    Text,
}

/// What a column's values mean beyond their physical type: its Parquet annotation, the
/// `LogicalType` a writer gives or else the older `ConvertedType`, read once from the footer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Logical {
    /// No annotation: the physical type alone.
    None,
    String,
    Enum,
    Json,
    Bson,
    Uuid,
    Float16,
    /// UNKNOWN: every value is NULL.
    Null,
    /// INTERVAL, a `ConvertedType` only: months, days and milliseconds.
    Interval,
    Integer {
        bits: u8,
        signed: bool,
    },
    /// As the footer gives them, one past a byte or below 0 as `u8::MAX`: whether they fit the
    /// physical type is for the reader to check. Bytes, so that a logical type takes four
    /// bytes and fits in a catalog column's padding: catalogs are held per task.
    Decimal {
        precision: u8,
        scale: u8,
    },
    Date,
    Time {
        unit: TimeUnit,
        utc: bool,
    },
    Timestamp {
        unit: TimeUnit,
        utc: bool,
    },
    /// One WCOL does not know or cannot read, as its `LogicalType` member's field id: MAP and
    /// LIST on a leaf, VARIANT, GEOMETRY, GEOGRAPHY, a newer member, or one missing what it
    /// needs. 0 for a `ConvertedType` the format does not define.
    Other(i16),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TimeUnit {
    /// Only a source's declared `TIMESTAMP_S`: no Parquet type counts seconds.
    Seconds,
    Millis,
    Micros,
    Nanos,
}

impl TimeUnit {
    /// The decimal digits of a second it counts: 0, 3, 6 or 9.
    pub fn digits(self) -> u8 {
        match self {
            Self::Seconds => 0,
            Self::Millis => 3,
            Self::Micros => 6,
            Self::Nanos => 9,
        }
    }

    /// The unit counting `digits` decimal digits of a second.
    pub fn of_digits(digits: u8) -> Option<Self> {
        match digits {
            0 => Some(Self::Seconds),
            3 => Some(Self::Millis),
            6 => Some(Self::Micros),
            9 => Some(Self::Nanos),
            _ => None,
        }
    }
}

impl core::fmt::Display for TimeUnit {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.write_str(match self {
            Self::Seconds => "SECONDS",
            Self::Millis => "MILLIS",
            Self::Micros => "MICROS",
            Self::Nanos => "NANOS",
        })
    }
}

impl core::fmt::Display for Logical {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        let zone = |utc: bool| if utc { "UTC" } else { "local" };
        match *self {
            Self::None => f.write_str("no logical type"),
            Self::String => f.write_str("STRING"),
            Self::Enum => f.write_str("ENUM"),
            Self::Json => f.write_str("JSON"),
            Self::Bson => f.write_str("BSON"),
            Self::Uuid => f.write_str("UUID"),
            Self::Float16 => f.write_str("FLOAT16"),
            Self::Null => f.write_str("UNKNOWN"),
            Self::Interval => f.write_str("INTERVAL"),
            Self::Integer { bits, signed } => {
                let sign = if signed { "signed" } else { "unsigned" };
                write!(f, "INT({bits}, {sign})")
            }
            Self::Decimal { precision, scale } => write!(f, "DECIMAL({precision}, {scale})"),
            Self::Date => f.write_str("DATE"),
            Self::Time { unit, utc } => write!(f, "TIME({unit}, {})", zone(utc)),
            Self::Timestamp { unit, utc } => write!(f, "TIMESTAMP({unit}, {})", zone(utc)),
            Self::Other(member) => match member {
                2 => f.write_str("MAP"),
                3 => f.write_str("LIST"),
                16 => f.write_str("VARIANT"),
                17 => f.write_str("GEOMETRY"),
                18 => f.write_str("GEOGRAPHY"),
                0 => f.write_str("an unknown converted type"),
                id => write!(f, "logical type {id}"),
            },
        }
    }
}

/// A column's Parquet physical type (`Type` in the Parquet Thrift schema): every type the
/// format defines, read once where a footer or a wire is. A FIXED_LEN_BYTE_ARRAY's width is
/// beside it, as the schema has it.
///
/// Each case is its Thrift code, in the code's four bytes: the structures that hold one keep
/// the sizes they had with the code itself, and so their allocations' size classes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(i32)]
pub enum PhysicalType {
    Boolean = 0,
    Int32 = 1,
    Int64 = 2,
    /// Which nothing in WCOL reads.
    Int96 = 3,
    Float = 4,
    Double = 5,
    ByteArray = 6,
    FixedLenByteArray = 7,
}

impl PhysicalType {
    /// The type of a Thrift code; `None` for a code the format does not define.
    #[inline]
    pub fn from_code(code: i32) -> Option<Self> {
        Some(match code {
            0 => Self::Boolean,
            1 => Self::Int32,
            2 => Self::Int64,
            3 => Self::Int96,
            4 => Self::Float,
            5 => Self::Double,
            6 => Self::ByteArray,
            7 => Self::FixedLenByteArray,
            _ => return None,
        })
    }

    /// Its Thrift code, as footers and WCOL's wires carry it. The inverse of
    /// [`Self::from_code`].
    #[inline]
    pub fn code(self) -> i32 {
        self as i32
    }

    pub fn is_float(self) -> bool {
        matches!(self, Self::Float | Self::Double)
    }

    pub fn is_integer(self) -> bool {
        matches!(self, Self::Int32 | Self::Int64)
    }

    /// Byte-string columns: text to SQL.
    pub fn is_bytes(self) -> bool {
        matches!(self, Self::ByteArray | Self::FixedLenByteArray)
    }

    /// What a column of it is to SQL.
    pub fn kind(self) -> ColumnKind {
        match self.is_bytes() {
            true => ColumnKind::Text,
            false => ColumnKind::Number,
        }
    }

    /// Its name in the Parquet format.
    pub fn name(self) -> &'static str {
        match self {
            Self::Boolean => "BOOLEAN",
            Self::Int32 => "INT32",
            Self::Int64 => "INT64",
            Self::Int96 => "INT96",
            Self::Float => "FLOAT",
            Self::Double => "DOUBLE",
            Self::ByteArray => "BYTE_ARRAY",
            Self::FixedLenByteArray => "FIXED_LEN_BYTE_ARRAY",
        }
    }
}

/// One catalog column.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CatalogColumn {
    pub name: String,
    pub physical: PhysicalType,
    pub type_length: i32,
    pub logical: Logical,
    pub max_def: u8,
    pub max_rep: u8,
    /// Whether the footers' statistics count no NULL in any row group of the column. A claim of
    /// the files, not of their schema: a reader decodes by `max_def`, and whatever trusts it
    /// checks it where it does (a key packed without a NULL mask fails on a NULL).
    pub null_free: bool,
}

impl CatalogColumn {
    pub fn kind(&self) -> ColumnKind {
        self.physical.kind()
    }

    /// Whether a row may be NULL: OPTIONAL, and not proven free of NULLs.
    pub fn may_be_null(&self) -> bool {
        self.max_def > 0 && !self.null_free
    }
}

/// Most `GROUP BY` columns a query may have. A group's key parts are a 32-bit mask in the
/// combiner's and the reducer's schema (`wcol-aggregate`'s `Schema`), and a
/// `COUNT(DISTINCT)` adds its column as one more part.
pub const MAX_GROUP_KEYS: usize = 31;

#[cfg(test)]
mod tests {
    use super::PhysicalType;

    #[test]
    fn a_physical_type_is_read_from_exactly_the_codes_the_format_defines() {
        for code in 0..=7 {
            let physical = PhysicalType::from_code(code).expect("defined");
            assert_eq!(physical.code(), code, "{}", physical.name());
        }
        for code in [-1, 8, i32::MAX] {
            assert_eq!(PhysicalType::from_code(code), None);
        }
    }
}
