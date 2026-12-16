//! Fixed-width integers read from byte slices at an offset, and short copies. Each read panics
//! when the slice ends before `at` plus the width; callers read only bytes they have checked
//! are there.

pub fn le_u32(b: &[u8], at: usize) -> u32 {
    u32::from_le_bytes(array(b, at))
}

pub fn le_u64(b: &[u8], at: usize) -> u64 {
    u64::from_le_bytes(array(b, at))
}

pub fn be_u32(b: &[u8], at: usize) -> u32 {
    u32::from_be_bytes(array(b, at))
}

pub fn be_u64(b: &[u8], at: usize) -> u64 {
    u64::from_be_bytes(array(b, at))
}

/// Copy `src` into `dst`, of the same length. Up to 31 items, two overlapping copies of a fixed
/// size do it, which compile to a few moves: a new group's key or row is mostly 8 to 56 bytes,
/// where a library call costs more than the copy. Always inlined: a call costs about as much
/// as the copy, and in a loop over keys of one length the length's case is chosen once.
#[inline(always)]
pub fn copy_short<T: Copy>(dst: &mut [T], src: &[T]) {
    fn ends<T: Copy, const K: usize>(dst: &mut [T], src: &[T]) {
        let n = src.len();
        dst[..K].copy_from_slice(&src[..K]);
        dst[n - K..n].copy_from_slice(&src[n - K..]);
    }
    debug_assert_eq!(dst.len(), src.len());
    match src.len() {
        0 => {}
        1 => dst[0] = src[0],
        2..=3 => ends::<T, 2>(dst, src),
        4..=7 => ends::<T, 4>(dst, src),
        8..=15 => ends::<T, 8>(dst, src),
        16..=31 => ends::<T, 16>(dst, src),
        _ => dst.copy_from_slice(src),
    }
}

fn array<const N: usize>(b: &[u8], at: usize) -> [u8; N] {
    let mut a = [0; N];
    a.copy_from_slice(&b[at..at + N]);
    a
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn integers_read_in_their_byte_order_at_an_offset() {
        let b: Vec<u8> = (0..12).collect();
        assert_eq!(le_u32(&b, 1), 0x0403_0201);
        assert_eq!(be_u32(&b, 1), 0x0102_0304);
        assert_eq!(le_u64(&b, 4), 0x0b0a_0908_0706_0504);
        assert_eq!(be_u64(&b, 4), 0x0405_0607_0809_0a0b);
    }

    #[test]
    fn a_short_copy_copies_every_length() {
        for n in 0..70 {
            let src: Vec<u8> = (0..n as u8).map(|b| b ^ 0x5a).collect();
            let mut dst = vec![0xff; n];
            copy_short(&mut dst, &src);
            assert_eq!(dst, src, "{n} bytes");
            let words: Vec<u64> = (0..n as u64).map(|w| w * 0x9e37).collect();
            let mut out = vec![u64::MAX; n];
            copy_short(&mut out, &words);
            assert_eq!(out, words, "{n} words");
        }
    }

    #[test]
    #[should_panic]
    fn a_read_past_the_end_panics() {
        le_u32(&[0; 4], 1);
    }
}
