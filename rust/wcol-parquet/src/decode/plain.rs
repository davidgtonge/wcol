//! PLAIN byte-array value producer. No predicate logic.

use crate::bytes::take;
use crate::Malformed;

/// Borrowed PLAIN BYTE_ARRAY values: each emit is a slice of `input`, not a copy.
pub fn byte_arrays(
    input: &[u8],
    at: &mut usize,
    end: usize,
    n: usize,
    mut emit: impl FnMut(&[u8]),
) -> Result<usize, Malformed> {
    for _ in 0..n {
        let len = crate::bytes::le(take(input, at, end, 4)?) as usize;
        emit(take(input, at, end, len)?);
    }
    Ok(n)
}
