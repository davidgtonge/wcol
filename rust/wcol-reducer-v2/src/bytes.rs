//! Fixed-width integers read from byte slices at an offset. Each panics when the slice ends
//! before `at` plus the width; callers read only bytes they have checked are there.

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
    #[should_panic]
    fn a_read_past_the_end_panics() {
        le_u32(&[0; 4], 1);
    }
}
