//! Block consumers over [`crate::delta::DeltaInts`]. The decoder kernel is unchanged.

use crate::delta::DeltaInts;
use crate::Malformed;

/// Decode the next `n` INT32-widened values in blocks.
pub fn i32_blocks(
    decoder: &mut DeltaInts,
    input: &[u8],
    n: usize,
    scratch: &mut [i64],
    mut emit: impl FnMut(&[i64]),
) -> Result<usize, Malformed> {
    let mut remaining = n;
    while remaining > 0 {
        let take_n = remaining.min(scratch.len());
        if take_n == 0 {
            break;
        }
        decoder.decode(input, &mut scratch[..take_n], |v| i64::from(v as i32))?;
        emit(&scratch[..take_n]);
        remaining -= take_n;
    }
    Ok(n - remaining)
}

/// Decode the next `n` INT64 values in blocks.
pub fn i64_blocks(
    decoder: &mut DeltaInts,
    input: &[u8],
    n: usize,
    scratch: &mut [i64],
    mut emit: impl FnMut(&[i64]),
) -> Result<usize, Malformed> {
    let mut remaining = n;
    while remaining > 0 {
        let take_n = remaining.min(scratch.len());
        if take_n == 0 {
            break;
        }
        decoder.decode(input, &mut scratch[..take_n], |v| v)?;
        emit(&scratch[..take_n]);
        remaining -= take_n;
    }
    Ok(n - remaining)
}
