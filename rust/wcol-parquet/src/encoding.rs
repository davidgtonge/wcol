//! Value encodings: which ones each physical type supports, and the decoders for PLAIN values,
//! dictionary ids and RLE booleans. The delta encodings are in [`crate::delta`].
//!
//! Decoders write values densely, one per present (non-NULL) row: placing them among a page's
//! NULLs is a separate step. Positions in the page are plain data the caller keeps, so decoding
//! stops and resumes at any value. Nothing here allocates.

use crate::bytes::{append, le, take};
use crate::levels::Hybrid;
use crate::Malformed;
use wcol_data::catalog::PhysicalType;

/// The physical type of a column the scanner decodes: its schema's [`PhysicalType`] once the
/// footer is checked (`footer::layout`), a fixed-length byte array with its width. INT96,
/// which the scanner does not read, is [`Unsupported`](crate::footer::Unsupported) there, so
/// it has no variant.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Physical {
    Boolean,
    Int32,
    Int64,
    Float,
    Double,
    ByteArray,
    /// Every value is this many bytes.
    FixedLenByteArray(usize),
}

impl From<Physical> for PhysicalType {
    /// The type a schema declares for it.
    fn from(physical: Physical) -> Self {
        match physical {
            Physical::Boolean => Self::Boolean,
            Physical::Int32 => Self::Int32,
            Physical::Int64 => Self::Int64,
            Physical::Float => Self::Float,
            Physical::Double => Self::Double,
            Physical::ByteArray => Self::ByteArray,
            Physical::FixedLenByteArray(_) => Self::FixedLenByteArray,
        }
    }
}

/// A data page's value encoding, by its Thrift code.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Encoding {
    Plain,
    /// Dictionary ids: PLAIN_DICTIONARY (2) and RLE_DICTIONARY (8) mean the same in a data page.
    Dictionary,
    Rle,
    DeltaBinaryPacked,
    DeltaLengthByteArray,
    DeltaByteArray,
}

impl Encoding {
    /// `None` for a code that names no data-page encoding the scanner decodes: BIT_PACKED (4) is
    /// for levels only, and BYTE_STREAM_SPLIT (9) is not supported.
    pub fn from_code(code: i32) -> Option<Self> {
        Some(match code {
            0 => Self::Plain,
            2 | 8 => Self::Dictionary,
            3 => Self::Rle,
            5 => Self::DeltaBinaryPacked,
            6 => Self::DeltaLengthByteArray,
            7 => Self::DeltaByteArray,
            _ => return None,
        })
    }

    /// The codes that name it, as a set: bit `n` for code `n`. The inverse of
    /// [`Self::from_code`].
    pub fn codes(self) -> u64 {
        match self {
            Self::Plain => 1,
            Self::Dictionary => 1 << 2 | 1 << 8,
            Self::Rle => 1 << 3,
            Self::DeltaBinaryPacked => 1 << 5,
            Self::DeltaLengthByteArray => 1 << 6,
            Self::DeltaByteArray => 1 << 7,
        }
    }
}

/// What Parquet calls the encoding of this Thrift code, whether the scanner decodes it or not.
/// `None` for a code that is no encoding's.
pub fn name(code: i32) -> Option<&'static str> {
    Some(match code {
        0 => "PLAIN",
        2 => "PLAIN_DICTIONARY",
        3 => "RLE",
        4 => "BIT_PACKED",
        5 => "DELTA_BINARY_PACKED",
        6 => "DELTA_LENGTH_BYTE_ARRAY",
        7 => "DELTA_BYTE_ARRAY",
        8 => "RLE_DICTIONARY",
        9 => "BYTE_STREAM_SPLIT",
        _ => return None,
    })
}

/// Whether values of `physical` type in `encoding` can be decoded: the one place that says so.
pub fn supported(physical: Physical, encoding: Encoding) -> bool {
    use Encoding::*;
    use Physical::*;
    matches!(
        (encoding, physical),
        (Plain | Dictionary, _)
            | (Rle, Boolean)
            | (DeltaBinaryPacked, Int32 | Int64)
            | (DeltaLengthByteArray | DeltaByteArray, ByteArray)
    )
}

/// Fill `out` with PLAIN values from `input[*at..end]`, advancing `*at`. `from_le` is the type's
/// `from_le_bytes`, for example `i32::from_le_bytes`: one implementation serves every
/// fixed-width type.
pub fn plain<T, const N: usize>(
    input: &[u8],
    at: &mut usize,
    end: usize,
    out: &mut [T],
    from_le: fn([u8; N]) -> T,
) -> Result<(), Malformed> {
    let bytes = take(input, at, end, out.len() * N)?;
    for (v, b) in out.iter_mut().zip(bytes.chunks_exact(N)) {
        let mut le = [0; N];
        le.copy_from_slice(b);
        *v = from_le(le);
    }
    Ok(())
}

/// Fill `out` with PLAIN booleans (0 or 1), bit-packed least-significant bit first, from bit
/// `*bit` of `input[..end]`, advancing `*bit`. `out` is bytes for a dictionary, 64-bit integers
/// for a batch.
pub fn plain_bools<T: From<u8>>(
    input: &[u8],
    bit: &mut usize,
    end: usize,
    out: &mut [T],
) -> Result<(), Malformed> {
    let last = *bit + out.len();
    take(input, &mut 0, end, last.div_ceil(8))?;
    for (i, v) in out.iter_mut().enumerate() {
        let b = *bit + i;
        *v = T::from(input[b / 8] >> (b % 8) & 1);
    }
    *bit = last;
    Ok(())
}

/// Give `emit` the next `n` PLAIN BYTE_ARRAY values from `input[*at..end]`, each a slice of
/// `input`, not a copy.
pub fn plain_byte_arrays(
    input: &[u8],
    at: &mut usize,
    end: usize,
    n: usize,
    mut emit: impl FnMut(&[u8]),
) -> Result<usize, Malformed> {
    for _ in 0..n {
        let len = le(take(input, at, end, 4)?) as usize;
        emit(take(input, at, end, len)?);
    }
    Ok(n)
}

/// Append PLAIN byte-array values from `input[*at..end]`: each value to `bytes` after its first
/// `*used` bytes, and its end there to `ends`. BYTE_ARRAY values carry a 4-byte little-endian
/// length; FIXED_LEN_BYTE_ARRAY values are all one width. Returns how many values were
/// written: fewer than `ends.len()` once the next one does not fit `bytes`, leaving `*at` at it.
pub fn plain_bytes(
    physical: Physical,
    input: &[u8],
    at: &mut usize,
    end: usize,
    ends: &mut [u32],
    bytes: &mut [u8],
    used: &mut usize,
) -> Result<usize, Malformed> {
    for (i, slot) in ends.iter_mut().enumerate() {
        let mut next = *at;
        let len = match physical {
            Physical::FixedLenByteArray(width) => width,
            _ => le(take(input, &mut next, end, 4)?) as usize,
        };
        let value = take(input, &mut next, end, len)?;
        if !append(bytes, used, slot, len, |out| out.copy_from_slice(value)) {
            return Ok(i);
        }
        *at = next;
    }
    Ok(ends.len())
}

/// A data page's dictionary ids: a bit-width byte, then the RLE/bit-packed hybrid. Each id is
/// checked against the dictionary's size.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Ids {
    hybrid: Hybrid,
    entries: u32,
}

impl Ids {
    /// Ids in `input[start..end]`, for a dictionary of `entries` values. A page of NULLs alone
    /// may end before its bit width, as compact-parquet-thrift writes it and Arrow reads it: it
    /// holds no ids, and reading one is `Truncated`.
    pub fn new(input: &[u8], start: usize, end: usize, entries: u32) -> Result<Self, Malformed> {
        let hybrid = if start < end {
            let width = *input.get(start).ok_or(Malformed::Truncated)?;
            Hybrid::new(start + 1, end, width)?
        } else {
            Hybrid::new(end, end, 0)?
        };
        Ok(Self { hybrid, entries })
    }

    /// Fill `out` with the next ids.
    pub fn decode(&mut self, input: &[u8], out: &mut [u32]) -> Result<(), Malformed> {
        if self.hybrid.decode(input, out)? < out.len() {
            return Err(Malformed::Truncated);
        }
        // Compared as values: `max` over references keeps a pointer to the largest, one id at
        // a time, where values reduce in vector lanes.
        self.check(out.iter().copied().max())?;
        Ok(())
    }

    /// Pass over the next `n` ids, unchecked: nothing reads them.
    pub fn skip(&mut self, input: &[u8], n: usize) -> Result<(), Malformed> {
        self.hybrid.skip(input, n).map(drop)
    }

    /// Consume up to `n` ids as RLE runs or packed blocks. Ids are checked against the dictionary.
    pub fn consume(
        &mut self,
        input: &[u8],
        n: usize,
        scratch: &mut [u32],
        mut emit: impl FnMut(crate::levels::RunEmit<'_>),
    ) -> Result<usize, Malformed> {
        let mut err = None;
        let entries = self.entries;
        let got = self.hybrid.consume(input, n, scratch, |op| {
            if err.is_some() {
                return;
            }
            let max = match op {
                crate::levels::RunEmit::Repeat { value, .. } => Some(value),
                crate::levels::RunEmit::Packed(ids) => ids.iter().copied().max(),
            };
            if let Some(id) = max {
                if id >= entries {
                    err = Some(Malformed::DictionaryId(id));
                    return;
                }
            }
            emit(op);
        })?;
        match err {
            Some(e) => Err(e),
            None if got < n => Err(Malformed::Truncated),
            None => Ok(got),
        }
    }

    fn check(&self, max: Option<u32>) -> Result<(), Malformed> {
        match max {
            Some(id) if id >= self.entries => Err(Malformed::DictionaryId(id)),
            _ => Ok(()),
        }
    }
}

/// A data page's RLE booleans: a 4-byte little-endian length, then the hybrid at width 1.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RleBools {
    hybrid: Hybrid,
}

impl RleBools {
    pub fn new(input: &[u8], start: usize, end: usize) -> Result<Self, Malformed> {
        let (hybrid, _) = Hybrid::length_prefixed(input, start, end, 1)?;
        Ok(Self { hybrid })
    }

    /// Fill `out` with the next booleans (0 or 1).
    pub fn decode<T: From<u8>>(&mut self, input: &[u8], out: &mut [T]) -> Result<(), Malformed> {
        self.hybrid.decode_bytes(input, out)
    }

    /// Pass over the next `n` booleans.
    pub fn skip(&mut self, input: &[u8], n: usize) -> Result<(), Malformed> {
        self.hybrid.skip(input, n).map(drop)
    }
}

#[cfg(test)]
mod tests;
