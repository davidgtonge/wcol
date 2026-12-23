//! Typed row batches as Arrow record batches (`docs/arrow.md`). The schema comes from the plan
//! ([`ResultType`]), so a column's type never depends on the values an answer holds. Vectors
//! already in Arrow's layout move into its buffers uncopied: 64-bit numbers, and text with its
//! offsets. NULL flags are packed from a byte a row to a bit.

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::types::{
    ArrowPrimitiveType, Date32Type, Decimal128Type, Float32Type, Float64Type, Int32Type, Int64Type,
    Time32MillisecondType, Time64MicrosecondType, Time64NanosecondType, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType,
};
use arrow_array::{
    new_null_array, ArrayRef, BooleanArray, FixedSizeBinaryArray, PrimitiveArray, RecordBatch,
    StringArray,
};
use arrow_buffer::{BooleanBuffer, Buffer, NullBuffer, OffsetBuffer, ScalarBuffer};
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef, TimeUnit as ArrowUnit};
use wcol_data::catalog::TimeUnit;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::{holds_null, FloatVec, IntVec, OwnedColumn, OwnedWcolBatch};
use wcol_exec::tasks::finalise::json::ResultColumn;
use wcol_plan::plan::result_types::ResultType;

/// The schema of an answer of `columns`, each of its type in `types`. Any may hold NULL.
pub fn schema(columns: &[ResultColumn], types: &[ResultType]) -> SchemaRef {
    let field = |(column, ty): (&ResultColumn, &ResultType)| {
        let field = Field::new(&column.name, data_type(*ty), true);
        match extension(*ty) {
            Some(name) => field.with_metadata(HashMap::from([(
                "ARROW:extension:name".to_string(),
                name.to_string(),
            )])),
            None => field,
        }
    };
    let fields: Vec<Field> = columns.iter().zip(types).map(field).collect();
    Arc::new(Schema::new(fields))
}

fn data_type(ty: ResultType) -> DataType {
    match ty {
        ResultType::Bool => DataType::Boolean,
        ResultType::Int32 => DataType::Int32,
        ResultType::Int64 => DataType::Int64,
        ResultType::Float32 => DataType::Float32,
        ResultType::Float64 | ResultType::ScaledFloat { .. } => DataType::Float64,
        ResultType::Text => DataType::Utf8,
        ResultType::Date => DataType::Date32,
        ResultType::Time { unit, .. } => match unit {
            TimeUnit::Millis => DataType::Time32(ArrowUnit::Millisecond),
            other => DataType::Time64(arrow_unit(other)),
        },
        ResultType::Timestamp { unit, utc } => {
            DataType::Timestamp(arrow_unit(unit), utc.then(|| "UTC".into()))
        }
        ResultType::Decimal { precision, scale } => DataType::Decimal128(precision, scale as i8),
        ResultType::Uuid => DataType::FixedSizeBinary(16),
    }
}

/// Arrow's canonical name for a type its physical one does not say.
fn extension(ty: ResultType) -> Option<&'static str> {
    (ty == ResultType::Uuid).then_some("arrow.uuid")
}

fn arrow_unit(unit: TimeUnit) -> ArrowUnit {
    match unit {
        TimeUnit::Seconds => ArrowUnit::Second,
        TimeUnit::Millis => ArrowUnit::Millisecond,
        TimeUnit::Micros => ArrowUnit::Microsecond,
        TimeUnit::Nanos => ArrowUnit::Nanosecond,
    }
}

/// `batch`, whose every row is an answer's, as a record batch of `schema`, whose fields are
/// `columns` of `types`.
pub fn record_batch(
    schema: &SchemaRef,
    columns: &[ResultColumn],
    types: &[ResultType],
    mut batch: OwnedWcolBatch,
) -> WcolResult<RecordBatch> {
    let rows = batch.row_count();
    let ids: Vec<u32> = columns.iter().map(|column| column.column).collect();
    batch.expand_dicts(&ids)?;
    let mut held: Vec<Option<OwnedColumn>> = batch.into_columns().into_iter().map(Some).collect();
    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(columns.len());
    for (at, (column, ty)) in columns.iter().zip(types).enumerate() {
        // A column the answer names twice was converted for the first.
        if let Some(first) = ids[..at].iter().position(|id| *id == column.column) {
            arrays.push(Arc::clone(&arrays[first]));
            continue;
        }
        let taken = held
            .iter_mut()
            .find(|held| (held.as_ref()).is_some_and(|held| held.column() == column.column))
            .and_then(Option::take)
            .ok_or_else(|| format!("rows have no column {}", column.column))?;
        let array = array(taken, *ty, rows)
            .map_err(|why| why.context(format!("result column {}", column.name)))?;
        arrays.push(array);
    }
    RecordBatch::try_new(Arc::clone(schema), arrays).map_err(bug)
}

fn bug(why: ArrowError) -> WcolError {
    WcolError::from(why.to_string())
}

fn bad(why: impl Into<String>) -> WcolError {
    WcolError::new(ErrorClass::BadInput, why.into())
}

/// `column`'s `rows` values as an array of `ty`.
fn array(column: OwnedColumn, ty: ResultType, rows: usize) -> WcolResult<ArrayRef> {
    let to = data_type(ty);
    match column {
        OwnedColumn::I64 { values, nulls, .. } => {
            let present = null_buffer(&nulls);
            // A column whose every row is NULL arrives as integers, whatever its type.
            if rows > 0
                && present
                    .as_ref()
                    .is_some_and(|nulls| nulls.null_count() == rows)
            {
                return Ok(new_null_array(&to, rows));
            }
            ints(values, present, ty, to)
        }
        OwnedColumn::F64 { values, nulls, .. } => floats(values, null_buffer(&nulls), ty),
        OwnedColumn::Utf8 {
            offsets,
            bytes,
            nulls,
            ..
        } => text(offsets, bytes, null_buffer(&nulls), ty, to),
        OwnedColumn::DictId { .. } => Err("a dictionary column was not expanded".into()),
    }
}

/// `nulls`, a byte a row that is 0 where the row is NULL, as Arrow's bits; `None` if no row is.
fn null_buffer(nulls: &[u8]) -> Option<NullBuffer> {
    holds_null(nulls).then(|| {
        let bits = BooleanBuffer::collect_bool(nulls.len(), |row| nulls[row] != 0);
        NullBuffer::new(bits)
    })
}

fn ints(
    values: IntVec,
    nulls: Option<NullBuffer>,
    ty: ResultType,
    to: DataType,
) -> WcolResult<ArrayRef> {
    Ok(match ty {
        ResultType::Bool => {
            let view = values.view();
            let bits = BooleanBuffer::collect_bool(view.len(), |row| view.get(row) != 0);
            Arc::new(BooleanArray::new(bits, nulls))
        }
        ResultType::Int32 => primitive::<Int32Type>(narrow(values, &nulls)?, nulls, to),
        ResultType::Date => primitive::<Date32Type>(narrow(values, &nulls)?, nulls, to),
        ResultType::Time { unit, .. } => match unit {
            TimeUnit::Millis => {
                primitive::<Time32MillisecondType>(narrow(values, &nulls)?, nulls, to)
            }
            TimeUnit::Micros => primitive::<Time64MicrosecondType>(wide(values), nulls, to),
            TimeUnit::Nanos => primitive::<Time64NanosecondType>(wide(values), nulls, to),
            TimeUnit::Seconds => return Err("a TIME of seconds".into()),
        },
        ResultType::Int64 => primitive::<Int64Type>(wide(values), nulls, to),
        ResultType::Timestamp { unit, .. } => match unit {
            TimeUnit::Seconds => primitive::<TimestampSecondType>(wide(values), nulls, to),
            TimeUnit::Millis => primitive::<TimestampMillisecondType>(wide(values), nulls, to),
            TimeUnit::Micros => primitive::<TimestampMicrosecondType>(wide(values), nulls, to),
            TimeUnit::Nanos => primitive::<TimestampNanosecondType>(wide(values), nulls, to),
        },
        ResultType::Decimal { .. } => {
            let units: Vec<i128> = values.view().iter().map(i128::from).collect();
            primitive::<Decimal128Type>(units.into(), nulls, to)
        }
        ResultType::Float32
        | ResultType::Float64
        | ResultType::ScaledFloat { .. }
        | ResultType::Text
        | ResultType::Uuid => return Err(format!("integers where the plan has {ty:?}").into()),
    })
}

fn floats(values: FloatVec, nulls: Option<NullBuffer>, ty: ResultType) -> WcolResult<ArrayRef> {
    let wide = |values| match values {
        FloatVec::F64(values) => values,
        FloatVec::F32(values) => values.into_iter().map(f64::from).collect::<Vec<_>>(),
    };
    Ok(match ty {
        ResultType::Float32 => {
            let values: Vec<f32> = match values {
                FloatVec::F32(values) => values,
                // A FLOAT widened exactly on its way here.
                FloatVec::F64(values) => values.into_iter().map(|value| value as f32).collect(),
            };
            primitive::<Float32Type>(values.into(), nulls, DataType::Float32)
        }
        ResultType::Float64 => {
            primitive::<Float64Type>(wide(values).into(), nulls, DataType::Float64)
        }
        ResultType::ScaledFloat { scale } => {
            let units = 10f64.powi(i32::from(scale));
            let mut values = wide(values);
            values.iter_mut().for_each(|value| *value /= units);
            primitive::<Float64Type>(values.into(), nulls, DataType::Float64)
        }
        ty => return Err(format!("floats where the plan has {ty:?}").into()),
    })
}

fn text(
    offsets: Vec<u32>,
    bytes: Vec<u8>,
    nulls: Option<NullBuffer>,
    ty: ResultType,
    to: DataType,
) -> WcolResult<ArrayRef> {
    match ty {
        ResultType::Text => {
            let rows = offsets.len().saturating_sub(1);
            if bytes.len() > i32::MAX as usize {
                return Err("a batch's text is past 2 GiB".into());
            }
            // The same bits: every offset is at most the text's length, below 2^31.
            let offsets = ScalarBuffer::<i32>::new(Buffer::from_vec(offsets), 0, rows + 1);
            Ok(Arc::new(string_array(
                OffsetBuffer::new(offsets),
                bytes,
                nulls,
            )?))
        }
        ResultType::Uuid => {
            let mut values = Vec::with_capacity((offsets.len() - 1) * 16);
            for span in offsets.windows(2) {
                match &bytes[span[0] as usize..span[1] as usize] {
                    [] => values.extend([0; 16]),
                    uuid => values.extend(uuid),
                }
            }
            let array = FixedSizeBinaryArray::try_new(16, values.into(), nulls).map_err(bug)?;
            Ok(Arc::new(array))
        }
        // A sum that outgrew 64 bits comes as its exact digits: a decimal has room for them.
        ResultType::Decimal { .. } => {
            let digits = |span: &[u32]| {
                let digits = &bytes[span[0] as usize..span[1] as usize];
                match digits {
                    [] => Ok(0),
                    digits => std::str::from_utf8(digits)
                        .ok()
                        .and_then(|digits| digits.parse().ok())
                        .ok_or_else(|| WcolError::from("a sum's digits")),
                }
            };
            let units: Vec<i128> = offsets.windows(2).map(digits).collect::<WcolResult<_>>()?;
            Ok(primitive::<Decimal128Type>(units.into(), nulls, to))
        }
        ResultType::Int64 => Err(bad("a sum is past 64 bits: CAST its column to DOUBLE")),
        ty => Err(format!("text where the plan has {ty:?}").into()),
    }
}

/// What `StringArray::try_new` checks and makes, at a tenth of its instructions: nearly all of
/// an answer's conversion is this check, and the standard library's is slow outside ASCII.
fn string_array(
    offsets: OffsetBuffer<i32>,
    bytes: Vec<u8>,
    nulls: Option<NullBuffer>,
) -> WcolResult<StringArray> {
    let text = simdutf8::basic::from_utf8(&bytes).ok();
    // Past its end is no boundary either.
    let whole = |text: &str| {
        let mut offsets = offsets.iter();
        offsets.all(|offset| text.is_char_boundary(*offset as usize))
    };
    let rows = offsets.len() - 1;
    if !text.is_some_and(whole) || nulls.as_ref().is_some_and(|nulls| nulls.len() != rows) {
        return Err(bad("holds text that is not UTF-8"));
    }
    // SAFETY: the bytes are UTF-8, the offsets rise (`OffsetBuffer`) within them from character
    // to character, and there is a NULL bit a row.
    Ok(unsafe { StringArray::new_unchecked(offsets, Buffer::from_vec(bytes), nulls) })
}

fn primitive<T: ArrowPrimitiveType>(
    values: ScalarBuffer<T::Native>,
    nulls: Option<NullBuffer>,
    to: DataType,
) -> ArrayRef {
    Arc::new(PrimitiveArray::<T>::new(values, nulls).with_data_type(to))
}

/// `values` at 64 bits: the vector itself where it is.
fn wide(values: IntVec) -> ScalarBuffer<i64> {
    match values {
        IntVec::I64(values) => values.into(),
        narrower => narrower.view().iter().collect::<Vec<_>>().into(),
    }
}

/// `values` at 32 bits, which row frames widened: one that does not fit, in a row that is not
/// NULL, is an error.
fn narrow(values: IntVec, nulls: &Option<NullBuffer>) -> WcolResult<ScalarBuffer<i32>> {
    let values = match values {
        IntVec::I32(values) => return Ok(values.into()),
        wider => wider,
    };
    let wide = values.view();
    let narrow: Vec<i32> = wide.iter().map(|value| value as i32).collect();
    let lost = |row: usize| {
        i64::from(narrow[row]) != wide.get(row)
            && nulls.as_ref().is_none_or(|nulls| nulls.is_valid(row))
    };
    match (0..narrow.len()).any(lost) {
        true => Err("an INT32's value is past 32 bits".into()),
        false => Ok(narrow.into()),
    }
}
