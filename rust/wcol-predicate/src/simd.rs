//! Vector-to-mask kernels: typed values → packed selection bits.
//!
//! Scalar bodies are the correctness reference. With `--features simd` (nightly
//! `portable_simd`), a full 32-row block uses `core::simd`. Shorter blocks stay
//! scalar. Kernels borrow input, write no heap, and return a `u32` word.

#[cfg(feature = "simd")]
use core::simd::{
    cmp::{SimdPartialEq, SimdPartialOrd},
    Mask, Simd,
};

#[cfg(feature = "simd")]
type I32Block = Simd<i32, 32>;

#[inline]
fn pack<T: Copy>(values: &[T], pred: impl Fn(T) -> bool) -> u32 {
    debug_assert!(values.len() <= 32);
    let mut bits = 0u32;
    for (i, v) in values.iter().copied().enumerate() {
        bits |= u32::from(pred(v)) << i;
    }
    bits
}

/// Generic 32-wide i32 kernel. `predicate` is monomorphized (static dispatch).
#[cfg(feature = "simd")]
#[inline]
pub fn filter_i32_word(values: &[i32; 32], predicate: impl Fn(I32Block) -> Mask<i32, 32>) -> u32 {
    predicate(I32Block::from_array(*values)).to_bitmask() as u32
}

#[inline]
pub fn i32_eq_scalar(values: &[i32], target: i32) -> u32 {
    pack(values, |v| v == target)
}

#[inline]
pub fn i32_ne_scalar(values: &[i32], target: i32) -> u32 {
    pack(values, |v| v != target)
}

#[inline]
pub fn i32_gt_scalar(values: &[i32], target: i32) -> u32 {
    pack(values, |v| v > target)
}

#[inline]
pub fn i32_lt_scalar(values: &[i32], target: i32) -> u32 {
    pack(values, |v| v < target)
}

#[inline]
pub fn i32_ge_scalar(values: &[i32], target: i32) -> u32 {
    pack(values, |v| v >= target)
}

#[inline]
pub fn i32_le_scalar(values: &[i32], target: i32) -> u32 {
    pack(values, |v| v <= target)
}

#[inline]
pub fn i32_range_scalar(values: &[i32], lo: i32, hi: i32) -> u32 {
    pack(values, |v| v >= lo && v <= hi)
}

#[inline]
pub fn valid_u8_scalar(nulls: &[u8]) -> u32 {
    pack(nulls, |v| v != 0)
}

#[cfg(feature = "simd")]
#[inline]
pub fn i32_eq(values: &[i32; 32], target: i32) -> u32 {
    filter_i32_word(values, |v| v.simd_eq(Simd::splat(target)))
}

#[cfg(feature = "simd")]
#[inline]
pub fn i32_ne(values: &[i32; 32], target: i32) -> u32 {
    filter_i32_word(values, |v| v.simd_ne(Simd::splat(target)))
}

#[cfg(feature = "simd")]
#[inline]
pub fn i32_gt(values: &[i32; 32], target: i32) -> u32 {
    filter_i32_word(values, |v| v.simd_gt(Simd::splat(target)))
}

#[cfg(feature = "simd")]
#[inline]
pub fn i32_lt(values: &[i32; 32], target: i32) -> u32 {
    filter_i32_word(values, |v| v.simd_lt(Simd::splat(target)))
}

#[cfg(feature = "simd")]
#[inline]
pub fn i32_ge(values: &[i32; 32], target: i32) -> u32 {
    filter_i32_word(values, |v| v.simd_ge(Simd::splat(target)))
}

#[cfg(feature = "simd")]
#[inline]
pub fn i32_le(values: &[i32; 32], target: i32) -> u32 {
    filter_i32_word(values, |v| v.simd_le(Simd::splat(target)))
}

#[cfg(feature = "simd")]
#[inline]
pub fn i32_range(values: &[i32; 32], lo: i32, hi: i32) -> u32 {
    filter_i32_word(values, |v| {
        v.simd_ge(Simd::splat(lo)) & v.simd_le(Simd::splat(hi))
    })
}

#[cfg(feature = "simd")]
#[inline]
pub fn valid_u8x32(nulls: &[u8; 32]) -> u32 {
    Simd::from_array(*nulls)
        .simd_ne(Simd::splat(0))
        .to_bitmask() as u32
}

#[cfg(feature = "simd")]
#[inline]
pub fn all_valid_u8x32(nulls: &[u8; 32]) -> bool {
    Simd::from_array(*nulls).simd_ne(Simd::splat(0)).all()
}

#[cfg(not(feature = "simd"))]
#[inline]
pub fn i32_eq(values: &[i32; 32], target: i32) -> u32 {
    i32_eq_scalar(values, target)
}

#[cfg(not(feature = "simd"))]
#[inline]
pub fn i32_ne(values: &[i32; 32], target: i32) -> u32 {
    i32_ne_scalar(values, target)
}

#[cfg(not(feature = "simd"))]
#[inline]
pub fn i32_gt(values: &[i32; 32], target: i32) -> u32 {
    i32_gt_scalar(values, target)
}

#[cfg(not(feature = "simd"))]
#[inline]
pub fn i32_lt(values: &[i32; 32], target: i32) -> u32 {
    i32_lt_scalar(values, target)
}

#[cfg(not(feature = "simd"))]
#[inline]
pub fn i32_ge(values: &[i32; 32], target: i32) -> u32 {
    i32_ge_scalar(values, target)
}

#[cfg(not(feature = "simd"))]
#[inline]
pub fn i32_le(values: &[i32; 32], target: i32) -> u32 {
    i32_le_scalar(values, target)
}

#[cfg(not(feature = "simd"))]
#[inline]
pub fn i32_range(values: &[i32; 32], lo: i32, hi: i32) -> u32 {
    i32_range_scalar(values, lo, hi)
}

#[cfg(not(feature = "simd"))]
#[inline]
pub fn valid_u8x32(nulls: &[u8; 32]) -> u32 {
    valid_u8_scalar(nulls)
}

#[cfg(not(feature = "simd"))]
#[inline]
pub fn all_valid_u8x32(nulls: &[u8; 32]) -> bool {
    nulls.iter().all(|&v| v != 0)
}

/// Packed bits for a block of at most 32 i32 values.
#[inline]
pub fn i32_eq_block(values: &[i32], target: i32) -> u32 {
    match <&[i32; 32]>::try_from(values) {
        Ok(block) => i32_eq(block, target),
        Err(_) => i32_eq_scalar(values, target),
    }
}

#[inline]
pub fn i32_ne_block(values: &[i32], target: i32) -> u32 {
    match <&[i32; 32]>::try_from(values) {
        Ok(block) => i32_ne(block, target),
        Err(_) => i32_ne_scalar(values, target),
    }
}

#[inline]
pub fn i32_gt_block(values: &[i32], target: i32) -> u32 {
    match <&[i32; 32]>::try_from(values) {
        Ok(block) => i32_gt(block, target),
        Err(_) => i32_gt_scalar(values, target),
    }
}

#[inline]
pub fn i32_lt_block(values: &[i32], target: i32) -> u32 {
    match <&[i32; 32]>::try_from(values) {
        Ok(block) => i32_lt(block, target),
        Err(_) => i32_lt_scalar(values, target),
    }
}

#[inline]
pub fn i32_ge_block(values: &[i32], target: i32) -> u32 {
    match <&[i32; 32]>::try_from(values) {
        Ok(block) => i32_ge(block, target),
        Err(_) => i32_ge_scalar(values, target),
    }
}

#[inline]
pub fn i32_le_block(values: &[i32], target: i32) -> u32 {
    match <&[i32; 32]>::try_from(values) {
        Ok(block) => i32_le(block, target),
        Err(_) => i32_le_scalar(values, target),
    }
}

#[inline]
pub fn i32_range_block(values: &[i32], lo: i32, hi: i32) -> u32 {
    match <&[i32; 32]>::try_from(values) {
        Ok(block) => i32_range(block, lo, hi),
        Err(_) => i32_range_scalar(values, lo, hi),
    }
}

#[inline]
pub fn valid_u8_block(nulls: &[u8]) -> u32 {
    match <&[u8; 32]>::try_from(nulls) {
        Ok(word) => valid_u8x32(word),
        Err(_) => valid_u8_scalar(nulls),
    }
}

/// PLAIN INT32 little-endian bytes → packed bits. At most 32 values (128 bytes).
#[inline]
pub fn i32_eq_plain(bytes: &[u8], target: i32) -> u32 {
    match <&[u8; 128]>::try_from(bytes) {
        Ok(word) => i32_eq_plain_word(word, target),
        Err(_) => i32_plain_scalar(bytes, |v| v == target),
    }
}

#[inline]
pub fn i32_gt_plain(bytes: &[u8], target: i32) -> u32 {
    match <&[u8; 128]>::try_from(bytes) {
        Ok(word) => i32_gt_plain_word(word, target),
        Err(_) => i32_plain_scalar(bytes, |v| v > target),
    }
}

#[inline]
fn i32_plain_scalar(bytes: &[u8], pred: impl Fn(i32) -> bool) -> u32 {
    debug_assert!(bytes.len() <= 128 && bytes.len().is_multiple_of(4));
    let mut bits = 0u32;
    for (i, chunk) in bytes.chunks_exact(4).enumerate() {
        let mut le = [0u8; 4];
        le.copy_from_slice(chunk);
        bits |= u32::from(pred(i32::from_le_bytes(le))) << i;
    }
    bits
}

#[inline]
fn load_i32x32_le(bytes: &[u8; 128]) -> [i32; 32] {
    core::array::from_fn(|i| {
        let start = i * 4;
        i32::from_le_bytes([
            bytes[start],
            bytes[start + 1],
            bytes[start + 2],
            bytes[start + 3],
        ])
    })
}

#[cfg(feature = "simd")]
#[inline]
fn i32_eq_plain_word(bytes: &[u8; 128], target: i32) -> u32 {
    I32Block::from_array(load_i32x32_le(bytes))
        .simd_eq(Simd::splat(target))
        .to_bitmask() as u32
}

#[cfg(feature = "simd")]
#[inline]
fn i32_gt_plain_word(bytes: &[u8; 128], target: i32) -> u32 {
    I32Block::from_array(load_i32x32_le(bytes))
        .simd_gt(Simd::splat(target))
        .to_bitmask() as u32
}

#[cfg(not(feature = "simd"))]
#[inline]
fn i32_eq_plain_word(bytes: &[u8; 128], target: i32) -> u32 {
    i32_eq(&load_i32x32_le(bytes), target)
}

#[cfg(not(feature = "simd"))]
#[inline]
fn i32_gt_plain_word(bytes: &[u8; 128], target: i32) -> u32 {
    i32_gt(&load_i32x32_le(bytes), target)
}

/// Combine `N`-lane comparisons into one 32-bit mask. Used to measure vector width.
#[cfg(feature = "simd")]
#[inline]
pub fn i32_eq_lanes<const N: usize>(values: &[i32; 32], target: i32) -> u32 {
    debug_assert!(32 % N == 0);
    let splat = Simd::<i32, N>::splat(target);
    let mut bits = 0u32;
    let mut shift = 0u32;
    for chunk in values.chunks_exact(N) {
        let mut lanes = [0i32; N];
        lanes.copy_from_slice(chunk);
        bits |= (Simd::from_array(lanes).simd_eq(splat).to_bitmask() as u32) << shift;
        shift += N as u32;
    }
    bits
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mix(state: &mut u32) -> u32 {
        *state = state.wrapping_mul(1664525).wrapping_add(1013904223);
        *state
    }

    fn fill_i32(state: &mut u32) -> [i32; 32] {
        let mut values = [0i32; 32];
        for slot in &mut values {
            *slot = mix(state) as i32;
        }
        values
    }

    fn assert_word(values: &[i32; 32], target: i32) {
        assert_eq!(i32_eq(values, target), i32_eq_scalar(values, target), "eq");
        assert_eq!(i32_ne(values, target), i32_ne_scalar(values, target), "ne");
        assert_eq!(i32_gt(values, target), i32_gt_scalar(values, target), "gt");
        assert_eq!(i32_lt(values, target), i32_lt_scalar(values, target), "lt");
        assert_eq!(i32_ge(values, target), i32_ge_scalar(values, target), "ge");
        assert_eq!(i32_le(values, target), i32_le_scalar(values, target), "le");
    }

    #[test]
    fn i32_ops_match_scalar_on_edges() {
        let mut values = [0i32; 32];
        values[0] = i32::MIN;
        values[1] = i32::MAX;
        values[2] = -1;
        values[3] = 1;
        for target in [i32::MIN, i32::MIN + 1, -1, 0, 1, i32::MAX - 1, i32::MAX] {
            assert_word(&values, target);
            assert_eq!(
                i32_range(&values, target, target),
                i32_range_scalar(&values, target, target)
            );
        }
        assert_eq!(i32_range(&values, 1, -1), 0);
        assert_eq!(i32_eq(&values, i32::MIN), 1);
        assert_eq!(i32_eq(&values, i32::MAX), 2);
    }

    #[test]
    fn i32_ops_match_scalar_random() {
        let mut state = 1u32;
        for _ in 0..200 {
            let values = fill_i32(&mut state);
            let target = mix(&mut state) as i32;
            assert_word(&values, target);
            let lo = target;
            let hi = (mix(&mut state) as i32).max(lo);
            assert_eq!(
                i32_range(&values, lo, hi),
                i32_range_scalar(&values, lo, hi)
            );
        }
    }

    #[test]
    fn i32_block_lengths_match_scalar() {
        let values: Vec<i32> = (0..65).collect();
        for n in 0..=32 {
            let slice = &values[..n];
            for target in [0, 7, 31, 32, -1, i32::MAX] {
                assert_eq!(i32_eq_block(slice, target), i32_eq_scalar(slice, target));
                assert_eq!(i32_gt_block(slice, target), i32_gt_scalar(slice, target));
                assert_eq!(
                    i32_range_block(slice, 4, 20),
                    i32_range_scalar(slice, 4, 20)
                );
            }
        }
        for rows in 0..=65 {
            let mut scalar = 0u32;
            let mut word = 0u32;
            for chunk in values[..rows].chunks(32) {
                scalar ^= i32_eq_scalar(chunk, 7);
                word ^= i32_eq_block(chunk, 7);
            }
            assert_eq!(word, scalar, "rows={rows}");
        }
    }

    #[test]
    fn validity_matches_scalar() {
        let mut nulls = [1u8; 32];
        nulls[0] = 0;
        nulls[17] = 0;
        nulls[31] = 0;
        assert_eq!(valid_u8x32(&nulls), valid_u8_scalar(&nulls));
        assert!(!all_valid_u8x32(&nulls));
        assert!(all_valid_u8x32(&[1u8; 32]));
        assert!(!all_valid_u8x32(&[0u8; 32]));
        let mut state = 9u32;
        for _ in 0..50 {
            let mut word = [0u8; 32];
            for slot in &mut word {
                *slot = u8::from(mix(&mut state) & 1 == 0);
            }
            assert_eq!(valid_u8x32(&word), valid_u8_scalar(&word));
            assert_eq!(all_valid_u8x32(&word), word.iter().all(|&v| v != 0));
        }
        for n in 0..=32 {
            let slice = &nulls[..n];
            assert_eq!(valid_u8_block(slice), valid_u8_scalar(slice));
        }
    }

    #[test]
    fn kernels_are_stack_only() {
        let values = [1i32; 32];
        let nulls = [1u8; 32];
        let _ = (
            i32_eq(&values, 1),
            i32_ne(&values, 0),
            i32_gt(&values, 0),
            i32_lt(&values, 2),
            i32_ge(&values, 1),
            i32_le(&values, 1),
            i32_range(&values, 0, 2),
            valid_u8x32(&nulls),
            all_valid_u8x32(&nulls),
        );
    }

    fn plain_bytes(values: &[i32; 32]) -> [u8; 128] {
        let mut bytes = [0u8; 128];
        for (i, v) in values.iter().enumerate() {
            bytes[i * 4..i * 4 + 4].copy_from_slice(&v.to_le_bytes());
        }
        bytes
    }

    #[test]
    fn i32_plain_matches_typed_word() {
        let mut state = 3u32;
        for _ in 0..50 {
            let values = fill_i32(&mut state);
            let target = mix(&mut state) as i32;
            let bytes = plain_bytes(&values);
            assert_eq!(i32_eq_plain(&bytes, target), i32_eq(&values, target));
            assert_eq!(i32_gt_plain(&bytes, target), i32_gt(&values, target));
            assert_eq!(
                i32_eq_plain(&bytes[..12], 0),
                i32_eq_scalar(&values[..3], 0)
            );
        }
        #[cfg(feature = "simd")]
        {
            let values = fill_i32(&mut state);
            let target = 7;
            assert_eq!(i32_eq_lanes::<4>(&values, target), i32_eq(&values, target));
            assert_eq!(i32_eq_lanes::<8>(&values, target), i32_eq(&values, target));
            assert_eq!(i32_eq_lanes::<16>(&values, target), i32_eq(&values, target));
            assert_eq!(i32_eq_lanes::<32>(&values, target), i32_eq(&values, target));
        }
    }
}
