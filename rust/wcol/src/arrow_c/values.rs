//! An answer's columns as the buffers of Arrow's arrays, each a vector that owns its values. One
//! that is already as Arrow has it is moved, not copied.

use std::ffi::c_void;

use wcol_data::catalog::TimeUnit;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::{FloatVec, IntVec};
use wcol_plan::plan::ResultType;

/// A buffer of an array, in the vector that made it.
pub(super) enum Values {
    Bytes(Vec<u8>),
    I32(Vec<i32>),
    /// Offsets, which Arrow has signed: the same bits, as none is past 2 GiB.
    U32(Vec<u32>),
    I64(Vec<i64>),
    I128(Vec<i128>),
    F32(Vec<f32>),
    F64(Vec<f64>),
}

impl Values {
    pub(super) fn pointer(&self) -> *const c_void {
        match self {
            Self::Bytes(values) => values.as_ptr().cast(),
            Self::I32(values) => values.as_ptr().cast(),
            Self::U32(values) => values.as_ptr().cast(),
            Self::I64(values) => values.as_ptr().cast(),
            Self::I128(values) => values.as_ptr().cast(),
            Self::F32(values) => values.as_ptr().cast(),
            Self::F64(values) => values.as_ptr().cast(),
        }
    }
}

/// An array made wrong: the engine's mistake.
pub(super) fn odd(what: &str, ty: ResultType) -> WcolError {
    format!("{what} in a column of {ty:?}").into()
}

/// `rows` rows without a value, as a column of `ty` has them.
pub(super) fn zeros(ty: ResultType, rows: usize) -> Vec<Values> {
    let values = match ty {
        ResultType::Boolean => Values::Bytes(vec![0; rows.div_ceil(8)]),
        ResultType::Text | ResultType::Bytes => {
            return vec![Values::U32(vec![0; rows + 1]), Values::Bytes(Vec::new())]
        }
        ResultType::Uuid => Values::Bytes(vec![0; rows * 16]),
        ResultType::IntegerSum | ResultType::Decimal { .. } => Values::I128(vec![0; rows]),
        ResultType::Float32 => Values::F32(vec![0.0; rows]),
        ResultType::Float64 => Values::F64(vec![0.0; rows]),
        ResultType::Int32
        | ResultType::Int53
        | ResultType::Int64
        | ResultType::Date
        | ResultType::Time { .. }
        | ResultType::Timestamp { .. } => match narrow(ty) {
            true => Values::I32(vec![0; rows]),
            false => Values::I64(vec![0; rows]),
        },
    };
    vec![values]
}

/// Whether Arrow holds `ty`'s integers in 32 bits.
fn narrow(ty: ResultType) -> bool {
    match ty {
        ResultType::Int32 | ResultType::Date => true,
        ResultType::Time { unit, .. } => matches!(unit, TimeUnit::Seconds | TimeUnit::Millis),
        ResultType::Boolean
        | ResultType::Int53
        | ResultType::Int64
        | ResultType::IntegerSum
        | ResultType::Float32
        | ResultType::Float64
        | ResultType::Decimal { .. }
        | ResultType::Text
        | ResultType::Bytes
        | ResultType::Uuid
        | ResultType::Timestamp { .. } => false,
    }
}

/// Integers at the width of `ty`. They come 64 bits wide, as row frames have them.
pub(super) fn integers(values: IntVec, present: &[u8], ty: ResultType) -> WcolResult<Values> {
    let values = match values {
        // As wide as they are to be: moved, not copied.
        IntVec::I32(values) if narrow(ty) => return Ok(Values::I32(values)),
        IntVec::I64(values) => values,
        narrower => narrower.view().iter().collect(),
    };
    Ok(match ty {
        ResultType::Boolean => bits(&values, |value| *value != 0),
        ResultType::Int53 | ResultType::Int64 | ResultType::Timestamp { .. } => Values::I64(values),
        ResultType::IntegerSum | ResultType::Decimal { .. } => {
            Values::I128(values.into_iter().map(i128::from).collect())
        }
        _ if narrow(ty) => {
            let narrow: Vec<i32> = values.iter().map(|value| *value as i32).collect();
            let kept = narrow.iter().zip(&values).zip(present);
            // Every row, with no early end, so that it runs many at a time.
            let lost = kept.fold(false, |lost, ((narrow, value), valid)| {
                lost | ((i64::from(*narrow) != *value) & (*valid != 0))
            });
            if lost {
                return Err(odd("integers past 32 bits", ty));
            }
            Values::I32(narrow)
        }
        ResultType::Int32 | ResultType::Date | ResultType::Time { .. } => Values::I64(values),
        ResultType::Float32
        | ResultType::Float64
        | ResultType::Text
        | ResultType::Bytes
        | ResultType::Uuid => return Err(odd("integers", ty)),
    })
}

/// Floats at the width of `ty`. They come as the integers do.
pub(super) fn floats(values: FloatVec, ty: ResultType) -> WcolResult<Values> {
    let values = match values {
        FloatVec::F64(values) => values,
        narrower => narrower.view().iter().collect(),
    };
    Ok(match ty {
        ResultType::Float32 => Values::F32(values.into_iter().map(|value| value as f32).collect()),
        ResultType::Float64 => Values::F64(values),
        ResultType::Boolean
        | ResultType::Int32
        | ResultType::Int53
        | ResultType::Int64
        | ResultType::IntegerSum
        | ResultType::Decimal { .. }
        | ResultType::Text
        | ResultType::Bytes
        | ResultType::Uuid
        | ResultType::Date
        | ResultType::Time { .. }
        | ResultType::Timestamp { .. } => return Err(odd("floats", ty)),
    })
}

/// A bit for each of `values`, the first the lowest of its byte, set where `is_set` says.
pub(super) fn bits<T>(values: &[T], is_set: impl Fn(&T) -> bool) -> Values {
    let byte = |eight: &[T]| {
        let bits = eight.iter().rev();
        bits.fold(0, |byte, value| byte << 1 | u8::from(is_set(value)))
    };
    Values::Bytes(values.chunks(8).map(byte).collect())
}

/// The values of `bytes` between each two of `offsets`.
fn spans<'a>(offsets: &'a [u32], bytes: &'a [u8]) -> impl Iterator<Item = &'a [u8]> {
    (offsets.windows(2)).map(|span| &bytes[span[0] as usize..span[1] as usize])
}

/// UUIDs one after another, a NULL one as zeros.
pub(super) fn uuids(offsets: &[u32], bytes: &[u8]) -> Values {
    let mut values = vec![0; (offsets.len() - 1) * 16];
    for (value, uuid) in values.chunks_exact_mut(16).zip(spans(offsets, bytes)) {
        value[..uuid.len()].copy_from_slice(uuid);
    }
    Values::Bytes(values)
}

/// Sums that came as their digits, as one of them is past 64 bits. A NULL one has none.
pub(super) fn sums(offsets: &[u32], bytes: &[u8]) -> WcolResult<Values> {
    let sum = |digits: &[u8]| {
        if digits.is_empty() {
            return Ok(0);
        }
        let digits = std::str::from_utf8(digits).ok();
        let sum = digits.and_then(|digits| digits.parse::<i128>().ok());
        sum.ok_or_else(|| WcolError::from("a sum that is no integer"))
    };
    let sums = spans(offsets, bytes).map(sum);
    sums.collect::<WcolResult<_>>().map(Values::I128)
}

/// Text or bytes, in the vectors they came in. Their reader trusts what this checks: that each
/// value lies within the bytes, and that text is UTF-8.
pub(super) fn strings(
    offsets: Vec<u32>,
    bytes: Vec<u8>,
    ty: ResultType,
) -> WcolResult<Vec<Values>> {
    if i32::try_from(bytes.len()).is_err() {
        let why = "a batch of its text is past Arrow's 2 GiB";
        return Err(WcolError::new(ErrorClass::Refused, why));
    }
    let last = offsets.last().copied().unwrap_or(0) as usize;
    if !offsets.is_sorted() || last > bytes.len() {
        return Err(odd("offsets out of order", ty));
    }
    if ty == ResultType::Text {
        let first = offsets.first().copied().unwrap_or(0) as usize;
        // The standard library's check takes most of an answer's conversion where text is not
        // ASCII. Only what the offsets reach is text.
        let text = simdutf8::basic::from_utf8(&bytes[first..last]);
        // Each value is UTF-8 if all are, one after another, and each starts between characters.
        let whole = |text: &str| {
            let mut ends = offsets.iter();
            ends.all(|end| text.is_char_boundary(*end as usize - first))
        };
        if !text.is_ok_and(whole) {
            let why = "it holds text that is not UTF-8";
            return Err(WcolError::new(ErrorClass::BadInput, why));
        }
    }
    Ok(vec![Values::U32(offsets), Values::Bytes(bytes)])
}
