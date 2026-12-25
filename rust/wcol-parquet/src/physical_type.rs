//! Parquet physical types (`Type` in the Parquet Thrift schema) as the footer reports them:
//! [`PhysicalType`]'s cases and tests under the names the planner and the tasks import.

pub use wcol_data::catalog::PhysicalType;

pub const BOOLEAN: PhysicalType = PhysicalType::Boolean;
pub const INT32: PhysicalType = PhysicalType::Int32;
pub const INT64: PhysicalType = PhysicalType::Int64;
pub const FLOAT: PhysicalType = PhysicalType::Float;
pub const DOUBLE: PhysicalType = PhysicalType::Double;
pub const BYTE_ARRAY: PhysicalType = PhysicalType::ByteArray;
pub const FIXED_LEN_BYTE_ARRAY: PhysicalType = PhysicalType::FixedLenByteArray;

pub fn is_float(physical: PhysicalType) -> bool {
    physical.is_float()
}

pub fn is_integer(physical: PhysicalType) -> bool {
    physical.is_integer()
}

/// Byte-string columns: text to SQL.
pub fn is_bytes(physical: PhysicalType) -> bool {
    physical.is_bytes()
}
