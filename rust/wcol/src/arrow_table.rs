//! Arrow record batches as a table (`docs/arrow.md`). Its numbers, text and dictionary ids stay
//! in the caller's buffers, which the table holds by reference count, and scans read them there.
//! What WCOL holds otherwise is made once, as the table is: a byte a row for NULLs, integers
//! narrower than 32 bits, decimals, booleans and dictionaries' entries.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::*;
use arrow_array::{Array, ArrayRef, RecordBatch};
use arrow_buffer::{Buffer, NullBuffer, ScalarBuffer};
use arrow_schema::{DataType, SchemaRef, TimeUnit as ArrowUnit};
use wcol_data::catalog::{Logical, TimeUnit};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::{DictEntries, DictRef, DictionaryValues, FloatValues, IntValues, WcolColumn};
use wcol_exec::tasks::scan::memory::{HeldBatch, HeldTable};
use wcol_parquet::encoding::Physical;
use wcol_parquet::footer::Chunk as Pages;
use wcol_parquet::footer_plan::{Chunk, Leaf, Plan};

/// A row group's rows: a unit of work for a scan, cut from a larger batch without copying it.
const GROUP_ROWS: usize = 128 << 10;

/// Record batches held as a table: what planning reads of it, and its batches for the scans.
pub struct ArrowTable {
    pub plan: Arc<Plan>,
    pub batches: HeldTable,
    /// Bytes made beside the caller's own.
    pub copied: usize,
}

impl ArrowTable {
    pub fn new(schema: &SchemaRef, batches: &[RecordBatch]) -> WcolResult<Self> {
        if let Some(odd) = batches.iter().find(|batch| batch.schema() != *schema) {
            return Err(refused(format!(
                "a batch of another schema, {}",
                odd.schema()
            )));
        }
        let kinds: Vec<Kind> = (schema.fields().iter())
            .map(|field| {
                Kind::of(field.data_type())
                    .ok_or_else(|| refused(format!("{}: {}", field.name(), field.data_type())))
            })
            .collect::<WcolResult<_>>()?;
        let groups = batches.iter().flat_map(|batch| {
            let starts = (0..batch.num_rows()).step_by(GROUP_ROWS);
            starts.map(|at| batch.slice(at, GROUP_ROWS.min(batch.num_rows() - at)))
        });
        let present: Arc<[u8]> = vec![1; GROUP_ROWS].into();
        let mut held: Vec<Box<dyn HeldBatch>> = Vec::new();
        let (mut chunks, mut row_groups, mut copied) = (Vec::new(), Vec::new(), 0);
        for (group, batch) in (0u32..).zip(groups) {
            row_groups.push(batch.num_rows() as u64);
            let mut columns = Vec::with_capacity(kinds.len());
            for (leaf, (array, kind)) in (0u32..).zip(batch.columns().iter().zip(&kinds)) {
                let column = Column::hold(array, *kind, (group, leaf), &present)?;
                copied += column.copied;
                chunks.push(chunk(&column, leaf, group, array));
                columns.push(column);
            }
            let rows = batch.num_rows();
            held.push(Box::new(Group { rows, columns }));
        }
        let leaves = (schema.fields().iter().zip(&kinds))
            .map(|(field, kind)| Leaf {
                logical: kind.logical(),
                ..Leaf::flat(field.name(), kind.physical(), field.is_nullable())
            })
            .collect::<Vec<_>>();
        Ok(Self {
            plan: Arc::new(Plan {
                rows: row_groups.iter().sum(),
                min_bytes: vec![None; leaves.len()],
                max_bytes: vec![None; leaves.len()],
                leaves,
                row_groups,
                chunks,
            }),
            batches: Arc::new(held),
            copied,
        })
    }
}

fn refused(what: String) -> WcolError {
    WcolError::new(ErrorClass::Refused, format!("an Arrow table with {what}"))
}

/// What a column's statistics would be in a Parquet footer: its rows' NULLs, exactly, and its
/// bytes. It has no least or greatest value and no count of distinct ones.
fn chunk(column: &Column, leaf: u32, row_group: u32, array: &ArrayRef) -> Chunk {
    let bytes = column.bytes() as u64;
    Chunk {
        leaf,
        row_group,
        pages: Pages {
            start: 4,
            len: bytes,
            uncompressed: bytes,
            dictionary: None,
            codec: 0,
            encodings: None,
        },
        has_page_index: false,
        min_i64: None,
        max_i64: None,
        distinct_count: None,
        null_count: Some(array.logical_null_count() as u64),
    }
}

/// How WCOL holds a column of an Arrow type.
#[derive(Clone, Copy)]
enum Kind {
    Bool,
    /// 32 bits where they lie, or widened to them.
    Int32(Logical),
    Int64(Logical),
    /// A DECIMAL of at most 18 digits, copied to 64 bits.
    Decimal {
        precision: u8,
        scale: u8,
    },
    Float32,
    Float64,
    Text,
    /// Text by 32-bit dictionary keys.
    Dictionary,
}

impl Kind {
    fn of(ty: &DataType) -> Option<Self> {
        let unit = |unit: &ArrowUnit| match unit {
            ArrowUnit::Second => TimeUnit::Seconds,
            ArrowUnit::Millisecond => TimeUnit::Millis,
            ArrowUnit::Microsecond => TimeUnit::Micros,
            ArrowUnit::Nanosecond => TimeUnit::Nanos,
        };
        let int32 = |bits| Self::Int32(Logical::Integer { bits, signed: true });
        Some(match ty {
            DataType::Boolean => Self::Bool,
            DataType::Int8 => int32(8),
            DataType::Int16 => int32(16),
            DataType::UInt8 => Self::Int32(Logical::Integer {
                bits: 8,
                signed: false,
            }),
            DataType::UInt16 => Self::Int32(Logical::Integer {
                bits: 16,
                signed: false,
            }),
            DataType::Int32 => Self::Int32(Logical::None),
            DataType::Int64 => Self::Int64(Logical::None),
            DataType::Float32 => Self::Float32,
            DataType::Float64 => Self::Float64,
            DataType::Utf8 => Self::Text,
            DataType::Dictionary(key, value)
                if **key == DataType::Int32 && **value == DataType::Utf8 =>
            {
                Self::Dictionary
            }
            DataType::Date32 => Self::Int32(Logical::Date),
            DataType::Time32(ArrowUnit::Millisecond) => Self::Int32(Logical::Time {
                unit: TimeUnit::Millis,
                utc: false,
            }),
            DataType::Time64(of) => Self::Int64(Logical::Time {
                unit: unit(of),
                utc: false,
            }),
            DataType::Timestamp(of, zone) => Self::Int64(Logical::Timestamp {
                unit: unit(of),
                utc: zone.is_some(),
            }),
            DataType::Decimal128(precision, scale) if *precision <= 18 && *scale >= 0 => {
                Self::Decimal {
                    precision: *precision,
                    scale: *scale as u8,
                }
            }
            _ => return None,
        })
    }

    fn physical(self) -> Physical {
        match self {
            Self::Bool => Physical::Boolean,
            Self::Int32(_) => Physical::Int32,
            Self::Int64(_) | Self::Decimal { .. } => Physical::Int64,
            Self::Float32 => Physical::Float,
            Self::Float64 => Physical::Double,
            Self::Text | Self::Dictionary => Physical::ByteArray,
        }
    }

    fn logical(self) -> Logical {
        match self {
            Self::Int32(logical) | Self::Int64(logical) => logical,
            Self::Decimal { precision, scale } => Logical::Decimal { precision, scale },
            Self::Text | Self::Dictionary => Logical::String,
            Self::Bool | Self::Float32 | Self::Float64 => Logical::None,
        }
    }
}

struct Group {
    rows: usize,
    columns: Vec<Column>,
}

struct Column {
    values: Values,
    /// A byte a row, 0 where it is NULL: of a column without NULLs, the table's one run of 1s.
    present: Arc<[u8]>,
    copied: usize,
}

enum Values {
    Bools(Vec<u8>),
    I32(ScalarBuffer<i32>),
    I64(ScalarBuffer<i64>),
    F32(ScalarBuffer<f32>),
    F64(ScalarBuffer<f64>),
    Text {
        offsets: ScalarBuffer<u32>,
        bytes: Buffer,
    },
    Ids {
        ids: ScalarBuffer<u32>,
        dictionary: DictionaryValues,
    },
}

impl HeldBatch for Group {
    fn rows(&self) -> usize {
        self.rows
    }

    fn column(&self, column: u32) -> WcolColumn<'_> {
        let held = &self.columns[column as usize];
        let nulls = &held.present[..self.rows];
        let ints = |values| WcolColumn::I64 {
            column,
            values,
            nulls,
        };
        let floats = |values| WcolColumn::F64 {
            column,
            values,
            nulls,
        };
        match &held.values {
            Values::Bools(values) => ints(IntValues::Bools(values)),
            Values::I32(values) => ints(IntValues::I32(values)),
            Values::I64(values) => ints(IntValues::I64(values)),
            Values::F32(values) => floats(FloatValues::F32(values)),
            Values::F64(values) => floats(FloatValues::F64(values)),
            Values::Text { offsets, bytes } => WcolColumn::Utf8 {
                column,
                offsets,
                lengths: None,
                bytes,
                nulls,
            },
            Values::Ids { ids, dictionary } => WcolColumn::DictId {
                column,
                ids,
                nulls,
                dictionary: DictRef::Shared(dictionary),
            },
        }
    }
}

impl Column {
    /// `array`, of `kind`, as column `leaf` of row group `group`, whose NULL-free columns share
    /// `present`.
    fn hold(
        array: &ArrayRef,
        kind: Kind,
        (group, leaf): (u32, u32),
        present: &Arc<[u8]>,
    ) -> WcolResult<Self> {
        let nulls = array.logical_nulls().filter(|nulls| nulls.null_count() > 0);
        let (values, made) = values(array, kind, nulls.as_ref(), (group, leaf))?;
        let (present, bytes) = match &nulls {
            None => (Arc::clone(present), 0),
            Some(nulls) => (nulls.iter().map(u8::from).collect(), nulls.len()),
        };
        Ok(Self {
            values,
            present,
            copied: made + bytes,
        })
    }

    /// The bytes a scan of all its rows reads.
    fn bytes(&self) -> usize {
        match &self.values {
            Values::Bools(values) => values.len(),
            Values::I32(values) => values.len() * 4,
            Values::I64(values) => values.len() * 8,
            Values::F32(values) => values.len() * 4,
            Values::F64(values) => values.len() * 8,
            Values::Text { offsets, .. } => {
                let text = offsets.last().unwrap_or(&0) - offsets.first().unwrap_or(&0);
                offsets.len() * 4 + text as usize
            }
            Values::Ids { ids, dictionary } => ids.len() * 4 + dictionary.entries.byte_len(),
        }
    }
}

/// `array`'s values as WCOL lends them, and the bytes copied to make them.
fn values(
    array: &ArrayRef,
    kind: Kind,
    nulls: Option<&NullBuffer>,
    (group, leaf): (u32, u32),
) -> WcolResult<(Values, usize)> {
    let lent = |values| Ok((values, 0));
    match kind {
        Kind::Bool => {
            let values: Vec<u8> = array.as_boolean().values().iter().map(u8::from).collect();
            let bytes = values.len();
            Ok((Values::Bools(values), bytes))
        }
        Kind::Int32(_) => match array.data_type() {
            DataType::Int8 => Ok(widened(array.as_primitive::<Int8Type>().values())),
            DataType::Int16 => Ok(widened(array.as_primitive::<Int16Type>().values())),
            DataType::UInt8 => Ok(widened(array.as_primitive::<UInt8Type>().values())),
            DataType::UInt16 => Ok(widened(array.as_primitive::<UInt16Type>().values())),
            _ => lent(Values::I32(same_bits(array)?)),
        },
        Kind::Int64(_) => lent(Values::I64(same_bits(array)?)),
        Kind::Decimal { .. } => {
            let units = array.as_primitive::<Decimal128Type>();
            // What lies under a NULL may be any bits.
            let units: Vec<i64> = units.values().iter().map(|units| *units as i64).collect();
            let bytes = units.len() * 8;
            Ok((Values::I64(units.into()), bytes))
        }
        Kind::Float32 => lent(Values::F32(
            array.as_primitive::<Float32Type>().values().clone(),
        )),
        Kind::Float64 => lent(Values::F64(
            array.as_primitive::<Float64Type>().values().clone(),
        )),
        Kind::Text => {
            let text = array.as_string::<i32>();
            lent(Values::Text {
                offsets: unsigned(text.offsets().inner()),
                bytes: text.values().clone(),
            })
        }
        Kind::Dictionary => {
            let array = array.as_dictionary::<Int32Type>();
            let entries = array.values().as_string::<i32>();
            let texts: Vec<&str> = (0..entries.len()).map(|at| entries.value(at)).collect();
            let dictionary = DictionaryValues {
                scope: group,
                column: leaf,
                entries: DictEntries::byte_arrays(&texts),
            };
            let keys = array.keys().values();
            let (ids, copied) = match nulls {
                None => (unsigned(keys), 0),
                // The key under a NULL may be past the dictionary.
                Some(nulls) => {
                    let id = |(key, present): (&i32, bool)| if present { *key as u32 } else { 0 };
                    let ids: Vec<u32> = keys.iter().zip(nulls.iter()).map(id).collect();
                    let bytes = ids.len() * 4;
                    (ids.into(), bytes)
                }
            };
            let bytes = copied + dictionary.entries.byte_len();
            Ok((Values::Ids { ids, dictionary }, bytes))
        }
    }
}

fn widened<T: Copy + Into<i32>>(values: &[T]) -> (Values, usize) {
    let wide: Vec<i32> = values.iter().map(|value| (*value).into()).collect();
    let bytes = wide.len() * 4;
    (Values::I32(wide.into()), bytes)
}

/// The values of a primitive array as the integers WCOL counts them in, in the same buffer.
fn same_bits<T: arrow_buffer::ArrowNativeType>(array: &ArrayRef) -> WcolResult<ScalarBuffer<T>> {
    let data = array.to_data();
    let buffer = data.buffers().first().ok_or("an array without values")?;
    Ok(ScalarBuffer::new(buffer.clone(), data.offset(), data.len()))
}

/// Offsets or keys, none of them negative, as unsigned: the same buffer.
fn unsigned(values: &ScalarBuffer<i32>) -> ScalarBuffer<u32> {
    ScalarBuffer::new(values.inner().clone(), 0, values.len())
}
