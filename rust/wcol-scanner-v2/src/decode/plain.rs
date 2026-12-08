//! PLAIN fixed-width value producers. No predicate logic.

use crate::bytes::take;
use crate::Malformed;

/// Emit `n` PLAIN INT32 values from `input[*at..end]`, advancing `*at`.
pub fn i32(
    input: &[u8],
    at: &mut usize,
    end: usize,
    n: usize,
    mut emit: impl FnMut(i32),
) -> Result<(), Malformed> {
    let bytes = take(input, at, end, n * 4)?;
    for chunk in bytes.chunks_exact(4) {
        let mut le = [0u8; 4];
        le.copy_from_slice(chunk);
        emit(i32::from_le_bytes(le));
    }
    Ok(())
}

/// Walk `present` flags, emitting `Some` for present rows (in file order of values) and `None`
/// for NULLs. `n_present` is how many values to decode.
pub fn i32_optional(
    input: &[u8],
    at: &mut usize,
    end: usize,
    present: &[u8],
    mut emit: impl FnMut(usize, Option<i32>),
) -> Result<(), Malformed> {
    let n = present.iter().filter(|&&p| p != 0).count();
    let mut row = 0usize;
    i32(input, at, end, n, |value| {
        while row < present.len() && present[row] == 0 {
            emit(row, None);
            row += 1;
        }
        emit(row, Some(value));
        row += 1;
    })?;
    while row < present.len() {
        emit(row, None);
        row += 1;
    }
    Ok(())
}

/// Required column: every row is present.
pub fn i32_required(
    input: &[u8],
    at: &mut usize,
    end: usize,
    n: usize,
    mut emit: impl FnMut(usize, i32),
) -> Result<(), Malformed> {
    let mut row = 0usize;
    i32(input, at, end, n, |value| {
        emit(row, value);
        row += 1;
    })
}

/// Emit `n` PLAIN INT32 values in blocks of `block` (last block may be shorter).
pub fn i32_blocks(
    input: &[u8],
    at: &mut usize,
    end: usize,
    n: usize,
    block: usize,
    mut emit: impl FnMut(&[i32]),
) -> Result<(), Malformed> {
    let mut remaining = n;
    let mut buf = [0i32; 256];
    let block = block.clamp(1, 256);
    while remaining > 0 {
        let take_n = remaining.min(block);
        let mut i = 0;
        i32(input, at, end, take_n, |v| {
            buf[i] = v;
            i += 1;
        })?;
        emit(&buf[..take_n]);
        remaining -= take_n;
    }
    Ok(())
}

/// Borrowed PLAIN INT32 bytes, 4 per value, in blocks of at most 32 values (128 bytes).
/// The last block may be shorter. No intermediate `i32` buffer.
pub fn i32_plain_blocks(
    input: &[u8],
    at: &mut usize,
    end: usize,
    n: usize,
    mut emit: impl FnMut(&[u8]),
) -> Result<(), Malformed> {
    let bytes = take(input, at, end, n.saturating_mul(4))?;
    for chunk in bytes.chunks(128) {
        emit(chunk);
    }
    Ok(())
}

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

/// Emit `n` PLAIN INT64 values from `input[*at..end]`, advancing `*at`.
pub fn i64(
    input: &[u8],
    at: &mut usize,
    end: usize,
    n: usize,
    mut emit: impl FnMut(i64),
) -> Result<(), Malformed> {
    let bytes = take(input, at, end, n * 8)?;
    for chunk in bytes.chunks_exact(8) {
        let mut le = [0u8; 8];
        le.copy_from_slice(chunk);
        emit(i64::from_le_bytes(le));
    }
    Ok(())
}

pub fn i64_optional(
    input: &[u8],
    at: &mut usize,
    end: usize,
    present: &[u8],
    mut emit: impl FnMut(usize, Option<i64>),
) -> Result<(), Malformed> {
    let n = present.iter().filter(|&&p| p != 0).count();
    let mut row = 0usize;
    i64(input, at, end, n, |value| {
        while row < present.len() && present[row] == 0 {
            emit(row, None);
            row += 1;
        }
        emit(row, Some(value));
        row += 1;
    })?;
    while row < present.len() {
        emit(row, None);
        row += 1;
    }
    Ok(())
}

pub fn i64_required(
    input: &[u8],
    at: &mut usize,
    end: usize,
    n: usize,
    mut emit: impl FnMut(usize, i64),
) -> Result<(), Malformed> {
    let mut row = 0usize;
    i64(input, at, end, n, |value| {
        emit(row, value);
        row += 1;
    })
}

/// Emit `n` PLAIN INT64 values in blocks of `block` (last block may be shorter).
pub fn i64_blocks(
    input: &[u8],
    at: &mut usize,
    end: usize,
    n: usize,
    block: usize,
    mut emit: impl FnMut(&[i64]),
) -> Result<(), Malformed> {
    let mut remaining = n;
    let mut buf = [0i64; 256];
    let block = block.clamp(1, 256);
    while remaining > 0 {
        let take_n = remaining.min(block);
        let mut i = 0;
        i64(input, at, end, take_n, |v| {
            buf[i] = v;
            i += 1;
        })?;
        emit(&buf[..take_n]);
        remaining -= take_n;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn optional_emits_none_for_nulls() {
        let mut bytes = Vec::new();
        for v in [10i32, 20] {
            bytes.extend_from_slice(&v.to_le_bytes());
        }
        let present = [1u8, 0, 1];
        let mut at = 0;
        let mut got = Vec::new();
        i32_optional(&bytes, &mut at, bytes.len(), &present, |row, v| {
            got.push((row, v));
        })
        .unwrap();
        assert_eq!(got, [(0, Some(10)), (1, None), (2, Some(20))]);
        assert_eq!(at, 8);
    }
}
