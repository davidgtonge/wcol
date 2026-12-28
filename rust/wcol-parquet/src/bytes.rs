//! Reading page bytes: bounds-checked slices, fixed-width little-endian integers, ULEB128
//! varints and bit-packed groups. Shared by every decoder.

use crate::Malformed;

/// The `len` bytes of `input[..end]` at `*at`, advancing past them; `Truncated` if they run past
/// `end` or the input.
pub fn take<'a>(
    input: &'a [u8],
    at: &mut usize,
    end: usize,
    len: usize,
) -> Result<&'a [u8], Malformed> {
    let stop = at
        .checked_add(len)
        .filter(|&s| s <= end)
        .ok_or(Malformed::Truncated)?;
    let bytes = input.get(*at..stop).ok_or(Malformed::Truncated)?;
    *at = stop;
    Ok(bytes)
}

/// The little-endian unsigned integer that is all of `b`, at most 4 bytes. Callers pass bytes
/// they have bounds-checked, usually through [`take`].
pub fn le(b: &[u8]) -> u32 {
    debug_assert!(b.len() <= 4);
    b.iter().rev().fold(0, |v, &x| v << 8 | u32::from(x))
}

/// Append a value of `len` bytes, written by `write`, to `bytes` after its first `*used`, and
/// record where it ends in `end`. Returns `false`, changing nothing, if it does not fit.
pub fn append(
    bytes: &mut [u8],
    used: &mut usize,
    end: &mut u32,
    len: usize,
    write: impl FnOnce(&mut [u8]),
) -> bool {
    let Some(out) = bytes.get_mut(*used..).and_then(|rest| rest.get_mut(..len)) else {
        return false;
    };
    write(out);
    *used += len;
    // A scan's string buffer is under 4 GiB (`Setting::StringBytes`), so offsets in it fit a
    // `u32`.
    *end = *used as u32;
    true
}

fn array<const N: usize>(b: &[u8], at: usize) -> [u8; N] {
    let mut a = [0; N];
    a.copy_from_slice(&b[at..at + N]);
    a
}

/// A ULEB128 varint of at most 64 bits from `input` at `*at`, advancing past it.
pub fn uleb128(input: &[u8], at: &mut usize) -> Result<u64, Malformed> {
    let mut value = 0u64;
    for shift in (0..64).step_by(7) {
        let byte = *input.get(*at).ok_or(Malformed::Truncated)?;
        *at += 1;
        // The tenth byte holds only bit 63; anything more would be silently dropped.
        if shift == 63 && byte > 1 {
            return Err(Malformed::Varint);
        }
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Ok(value);
        }
    }
    Err(Malformed::Varint)
}

/// A zigzag-encoded integer's value: 0, -1, 1, -2, … from 0, 1, 2, 3, ….
pub fn unzigzag(v: u64) -> i64 {
    (v >> 1) as i64 ^ -((v & 1) as i64)
}

/// Unpack the group of 8 values of `W` bits (at most 64) at byte `at` of `input`, packed
/// least-significant bit first into the group's `W` bytes, as the hybrid and delta encodings
/// both store them. Each value is read as the little-endian word from its first byte, which
/// holds its at most 7 + `W` bits: 64 bits wide while they fit, else 128. The words are read in
/// place when `input` has the bytes from `at` that they span, as all but a page's last few
/// groups do, and from a zero-padded copy otherwise. The group's own bytes must be in `input`.
#[inline(always)]
pub fn unpack8<const W: usize>(input: &[u8], at: usize, out: &mut [u64; 8]) {
    const { assert!(W <= 64, "a packed value has at most 64 bits") };
    let narrow = 7 + W <= 64;
    // The last value's word starts at byte 7W / 8.
    let span = 7 * W / 8 + if narrow { 8 } else { 16 };
    let mut padded = [0u8; 72];
    let window = match input.get(at..at + span) {
        Some(bytes) => bytes,
        None => {
            let rest = &input[at..];
            padded[..rest.len()].copy_from_slice(rest);
            &padded[..span]
        }
    };
    let mask = u64::MAX.checked_shr(64 - W as u32).unwrap_or(0);
    for (i, value) in out.iter_mut().enumerate() {
        let (byte, shift) = (i * W / 8, i * W % 8);
        let word = match narrow {
            true => u64::from_le_bytes(array(window, byte)) >> shift,
            false => (u128::from_le_bytes(array(window, byte)) >> shift) as u64,
        };
        *value = word & mask;
    }
}

/// Unpack values of `W` bits into `out`, each through `put`, from the groups at byte `group` of
/// `input` on, past the first group's first `skip`: a whole group at a time ([`unpack8`]).
#[inline(always)]
pub fn unpack<const W: usize, T>(
    input: &[u8],
    mut group: usize,
    mut skip: usize,
    mut out: &mut [T],
    mut put: impl FnMut(u64) -> T,
) {
    let mut values = [0u64; 8];
    while !out.is_empty() {
        unpack8::<W>(input, group, &mut values);
        let take = (8 - skip).min(out.len());
        let (head, rest) = out.split_at_mut(take);
        for (o, &v) in head.iter_mut().zip(&values[skip..]) {
            *o = put(v);
        }
        (out, group, skip) = (rest, group + W, 0);
    }
}

/// `$body` with `$w` a constant, the bit width `$width` (at most `$max`, 32 or 64): matched once
/// for a run of groups, so that [`unpack`] is compiled for each width, and each value's place
/// in its group is a constant.
macro_rules! by_width {
    (32, $width:expr, $w:ident => $body:expr) => {
        $crate::bytes::by_width!(@ $width, $w => $body; 0 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16
            17 18 19 20 21 22 23 24 25 26 27 28 29 30 31 32)
    };
    (64, $width:expr, $w:ident => $body:expr) => {
        $crate::bytes::by_width!(@ $width, $w => $body; 0 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16
            17 18 19 20 21 22 23 24 25 26 27 28 29 30 31 32 33 34 35 36 37 38 39 40 41 42 43 44
            45 46 47 48 49 50 51 52 53 54 55 56 57 58 59 60 61 62 63 64)
    };
    (@ $width:expr, $w:ident => $body:expr; $($n:literal)*) => {
        match $width {
            $($n => {
                const $w: usize = $n;
                $body
            })*
            width => unreachable!("a bit width of {width}, past its decoder's"),
        }
    };
}
pub(crate) use by_width;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn take_stays_within_its_end_and_the_input() {
        let input = [1, 2, 3, 4, 5];
        let mut at = 1;
        assert_eq!(take(&input, &mut at, 4, 2), Ok(&input[1..3]));
        assert_eq!(at, 3);
        assert_eq!(
            take(&input, &mut at, 4, 2),
            Err(Malformed::Truncated),
            "past `end`"
        );
        assert_eq!(
            take(&input, &mut at, 9, 3),
            Err(Malformed::Truncated),
            "past the input"
        );
        assert_eq!(
            take(&input, &mut at, 9, usize::MAX),
            Err(Malformed::Truncated),
            "overflow"
        );
        assert_eq!(at, 3, "a failed take does not move");
    }

    #[test]
    fn integers_read_little_endian() {
        assert_eq!(le(&[1, 2, 3, 4]), 0x0403_0201);
        assert_eq!(le(&[0xff, 1]), 0x01ff);
        assert_eq!(le(&[]), 0);
    }

    #[test]
    fn a_value_is_appended_only_when_it_fits() {
        let (mut bytes, mut used, mut end) = ([0u8; 6], 2, 0);
        assert!(append(&mut bytes, &mut used, &mut end, 3, |o| o.fill(7)));
        assert_eq!((bytes, used, end), ([0, 0, 7, 7, 7, 0], 5, 5));
        for len in [2, usize::MAX] {
            assert!(!append(
                &mut bytes,
                &mut used,
                &mut end,
                len,
                |_| unreachable!()
            ));
            assert_eq!((used, end), (5, 5), "nothing changes");
        }
        let mut past = 9;
        assert!(!append(
            &mut bytes,
            &mut past,
            &mut end,
            0,
            |_| unreachable!()
        ));
    }

    #[test]
    fn zigzag_alternates_signs() {
        let got: Vec<i64> = (0..6).map(unzigzag).collect();
        assert_eq!(got, [0, -1, 1, -2, 2, -3]);
        assert_eq!(
            (unzigzag(u64::MAX - 1), unzigzag(u64::MAX)),
            (i64::MAX, i64::MIN)
        );
    }

    #[test]
    fn groups_unpack_at_every_width() {
        for width in 0..=64usize {
            let mask = if width == 64 {
                u64::MAX
            } else {
                (1u64 << width) - 1
            };
            let want: [u64; 8] = std::array::from_fn(|i| {
                (0x9e37_79b9_7f4a_7c15u64.rotate_left(i as u32 * 7)) & mask
            });
            let mut group = vec![0u8; width];
            for (i, &v) in want.iter().enumerate() {
                for b in 0..width {
                    if v >> b & 1 == 1 {
                        group[(i * width + b) / 8] |= 1 << ((i * width + b) % 8);
                    }
                }
            }
            // Alone, the group is read from a padded copy; followed by other bytes, in place.
            let mut followed = group.clone();
            followed.extend([0xa5; 72]);
            for input in [&group, &followed] {
                let mut got = [0u64; 8];
                by_width!(64, width, W => unpack8::<W>(input, 0, &mut got));
                assert_eq!(got, want, "width {width}, {} bytes", input.len());
            }
        }
    }

    #[test]
    fn a_varint_past_64_bits_is_rejected() {
        let read = |b: &[u8]| uleb128(b, &mut 0);
        let ten = |last: u8| [[0xff; 9].as_slice(), &[last]].concat();
        assert_eq!(read(&ten(0x01)), Ok(u64::MAX));
        assert_eq!(read(&ten(0x02)), Err(Malformed::Varint));
        assert_eq!(read(&[0x80; 10]), Err(Malformed::Varint));
        assert_eq!(read(&[0x80]), Err(Malformed::Truncated));
        let mut at = 1;
        assert_eq!(uleb128(&[0xff, 0xac, 0x02], &mut at), Ok(300));
        assert_eq!(at, 3);
    }
}
