//! The delta encodings: DELTA_BINARY_PACKED integers, and the two byte-array encodings built on
//! it, DELTA_LENGTH_BYTE_ARRAY and DELTA_BYTE_ARRAY.
//!
//! DELTA_BINARY_PACKED is a header (values per block, miniblocks per block, value count, first
//! value), then blocks: a minimum delta, one bit width per miniblock, and each miniblock's
//! deltas less the minimum, bit-packed in groups of 8. Miniblocks after the last value are left
//! out, but their bit widths are present; the last miniblock is padded to its full size.
//!
//! As with the other decoders, state is plain data about positions in the page, so decoding
//! stops and resumes at any value, and nothing allocates.

use crate::bytes::{append, by_width, take, uleb128, unpack, unzigzag};
use crate::Malformed;

/// Limits on a DELTA_BINARY_PACKED header, far above what writers use (128 or 1,024 values a
/// block, 4 or 8 miniblocks): they keep a hostile header's sizes small.
const MAX_BLOCK_VALUES: usize = 1 << 16;
const MAX_MINIBLOCKS: usize = 1 << 10;

/// Where a DELTA_BINARY_PACKED decoder is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeltaInts {
    /// The next byte: a block header, or in the current miniblock.
    at: usize,
    end: usize,
    miniblocks: usize,
    per_miniblock: usize,
    /// Values not yet produced, the first value included.
    left: usize,
    /// The first value, until it is produced; then the last value produced.
    last: i64,
    started: bool,
    min_delta: i64,
    /// This block's bit widths, one byte per miniblock.
    widths_at: usize,
    /// The current miniblock, and how many of its values have been produced. `miniblocks` when
    /// a new block is next.
    miniblock: usize,
    taken: usize,
}

impl DeltaInts {
    /// A decoder for the encoding at `input[start..end]`.
    pub fn new(input: &[u8], start: usize, end: usize) -> Result<Self, Malformed> {
        let input = input.get(..end).ok_or(Malformed::Truncated)?;
        let mut at = start;
        let mut field = || uleb128(input, &mut at);
        let (block, miniblocks, count, first) = (field()?, field()?, field()?, field()?);
        // Converted with a check, so that a header means the same on 32-bit targets.
        let (Ok(block), Ok(miniblocks)) = (usize::try_from(block), usize::try_from(miniblocks))
        else {
            return Err(Malformed::DeltaHeader);
        };
        let valid = (1..=MAX_BLOCK_VALUES).contains(&block)
            && block % 128 == 0
            && (1..=MAX_MINIBLOCKS).contains(&miniblocks)
            && block % miniblocks == 0
            && (block / miniblocks) % 32 == 0;
        if !valid {
            return Err(Malformed::DeltaHeader);
        }
        Ok(Self {
            at,
            end,
            miniblocks,
            per_miniblock: block / miniblocks,
            left: usize::try_from(count).map_err(|_| Malformed::DeltaHeader)?,
            last: unzigzag(first),
            started: false,
            min_delta: 0,
            widths_at: 0,
            miniblock: miniblocks,
            taken: 0,
        })
    }

    /// Values not yet produced.
    pub fn left(&self) -> usize {
        self.left
    }

    /// Fill `out` with the next values, each converted by `from` (`|v| v` for INT64, `|v| v as
    /// i32` for INT32: deltas wrap, so truncating the 64-bit result gives the 32-bit value).
    pub fn decode<T>(
        &mut self,
        input: &[u8],
        out: &mut [T],
        from: impl Fn(i64) -> T,
    ) -> Result<(), Malformed> {
        if out.len() > self.left {
            return Err(Malformed::Truncated);
        }
        let input = input.get(..self.end).ok_or(Malformed::Truncated)?;
        let mut i = 0;
        if !self.started && !out.is_empty() {
            out[0] = from(self.last);
            (self.started, self.left, i) = (true, self.left - 1, 1);
        }
        let mut deltas = [0u64; 64];
        while i < out.len() {
            if self.miniblock == self.miniblocks {
                self.start_block(input)?;
            }
            if self.taken == self.per_miniblock {
                self.at += self.per_miniblock / 8 * self.width(input)?;
                (self.miniblock, self.taken) = (self.miniblock + 1, 0);
                continue;
            }
            let width = self.width(input)?;
            let (skip, group) = (self.taken % 8, self.at + self.taken / 8 * width);
            let n = (self.per_miniblock - self.taken)
                .min(out.len() - i)
                .min(deltas.len());
            // The groups that hold them, checked to lie within the encoding.
            let mut checked = group;
            take(
                input,
                &mut checked,
                self.end,
                (skip + n).div_ceil(8) * width,
            )?;
            unpack_deltas(input, group, skip, width, &mut deltas[..n]);
            for (o, &d) in out[i..i + n].iter_mut().zip(&deltas) {
                self.last = self
                    .last
                    .wrapping_add(self.min_delta)
                    .wrapping_add(d as i64);
                *o = from(self.last);
            }
            (i, self.taken, self.left) = (i + n, self.taken + n, self.left - n);
        }
        Ok(())
    }

    /// Pass over the next `n` values. Each is the sum of the deltas before it, so they are
    /// decoded, a few at a time, and dropped: as INT64 pages decode them, so that one copy of
    /// the decoder serves both.
    pub fn skip(&mut self, input: &[u8], mut n: usize) -> Result<(), Malformed> {
        let mut values = [0i64; 64];
        while n > 0 {
            let k = n.min(values.len());
            self.decode(input, &mut values[..k], std::convert::identity)?;
            n -= k;
        }
        Ok(())
    }

    /// Where the encoding ends: past the last needed miniblock, which is padded to full size.
    /// The byte-array encodings keep their next part there. Walks the block headers of a
    /// decoder that has produced nothing, decoding no values.
    fn encoded_end(&self, input: &[u8]) -> Result<usize, Malformed> {
        debug_assert!(!self.started);
        let input = input.get(..self.end).ok_or(Malformed::Truncated)?;
        let mut walk = *self;
        // The header holds the first value.
        let mut left = walk.left.saturating_sub(1);
        while left > 0 {
            walk.start_block(input)?;
            while walk.miniblock < walk.miniblocks && left > 0 {
                walk.at += walk.per_miniblock / 8 * walk.width(input)?;
                walk.miniblock += 1;
                left -= left.min(walk.per_miniblock);
            }
        }
        if walk.at > self.end {
            return Err(Malformed::Truncated);
        }
        Ok(walk.at)
    }

    /// Read a block header: the minimum delta and the miniblocks' bit widths.
    fn start_block(&mut self, input: &[u8]) -> Result<(), Malformed> {
        self.min_delta = unzigzag(uleb128(input, &mut self.at)?);
        self.widths_at = self.at;
        take(input, &mut self.at, self.end, self.miniblocks)?;
        (self.miniblock, self.taken) = (0, 0);
        Ok(())
    }

    /// The current miniblock's bit width.
    fn width(&self, input: &[u8]) -> Result<usize, Malformed> {
        match input[self.widths_at + self.miniblock] {
            w @ 0..=64 => Ok(usize::from(w)),
            w => Err(Malformed::BitWidth(w)),
        }
    }
}

/// Unpack `out.len()` deltas of `width` bits from a miniblock's groups at byte `group` of
/// `input`, past the first group's first `skip`: matched once on the width, for up to 64 of a
/// miniblock's values, so that each width's groups unpack at constant places.
fn unpack_deltas(input: &[u8], group: usize, skip: usize, width: usize, out: &mut [u64]) {
    by_width!(64, width, W => unpack::<W, u64>(input, group, skip, out, |d| d));
}

/// Lengths from a DELTA_BINARY_PACKED encoding, decoded 32 at a time so that one can be looked
/// at before it is taken: a byte-array decoder stops, without losing it, when a value does not
/// fit its output.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Lengths {
    ints: DeltaInts,
    buf: [u32; 32],
    at: u8,
    len: u8,
}

impl Lengths {
    fn new(ints: DeltaInts) -> Self {
        Self {
            ints,
            buf: [0; 32],
            at: 0,
            len: 0,
        }
    }

    /// The next length, without taking it.
    fn peek(&mut self, input: &[u8]) -> Result<usize, Malformed> {
        if self.at == self.len {
            let n = self.ints.left().min(self.buf.len());
            if n == 0 {
                return Err(Malformed::Truncated);
            }
            let mut raw = [0i64; 32];
            self.ints.decode(input, &mut raw[..n], |v| v)?;
            for (b, &v) in self.buf.iter_mut().zip(&raw[..n]) {
                *b = u32::try_from(v).map_err(|_| Malformed::Length)?;
            }
            (self.at, self.len) = (0, n as u8);
        }
        Ok(self.buf[usize::from(self.at)] as usize)
    }

    fn next(&mut self) {
        self.at += 1;
    }
}

/// Where a DELTA_LENGTH_BYTE_ARRAY decoder is: the lengths, then every value's bytes back to
/// back.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeltaLengthBytes {
    lengths: Lengths,
    /// The next value's bytes.
    data: usize,
    end: usize,
}

impl DeltaLengthBytes {
    pub fn new(input: &[u8], start: usize, end: usize) -> Result<Self, Malformed> {
        let ints = DeltaInts::new(input, start, end)?;
        Ok(Self {
            data: ints.encoded_end(input)?,
            lengths: Lengths::new(ints),
            end,
        })
    }

    /// Append the next values to `bytes` after its first `*used` bytes, and their ends to
    /// `ends`. Returns how many were written: fewer once the next one does not fit `bytes`.
    pub fn decode(
        &mut self,
        input: &[u8],
        ends: &mut [u32],
        bytes: &mut [u8],
        used: &mut usize,
    ) -> Result<usize, Malformed> {
        for (i, slot) in ends.iter_mut().enumerate() {
            let value = self.peek(input)?;
            if !append(bytes, used, slot, value.len(), |out| {
                out.copy_from_slice(value)
            }) {
                return Ok(i);
            }
            self.next(value.len());
        }
        Ok(ends.len())
    }

    /// Pass over the next `n` values: only their lengths are decoded.
    pub fn skip(&mut self, input: &[u8], n: usize) -> Result<(), Malformed> {
        for _ in 0..n {
            let len = self.peek(input)?.len();
            self.next(len);
        }
        Ok(())
    }

    /// The next value's bytes, without taking it.
    fn peek<'a>(&mut self, input: &'a [u8]) -> Result<&'a [u8], Malformed> {
        let len = self.lengths.peek(input)?;
        take(input, &mut self.data.clone(), self.end, len)
    }

    /// Take the next value, `len` bytes.
    fn next(&mut self, len: usize) {
        self.data += len;
        self.lengths.next();
    }
}

/// Where a DELTA_BYTE_ARRAY decoder is: each value's prefix length, shared with the value
/// before it, then the suffixes as DELTA_LENGTH_BYTE_ARRAY.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeltaBytes {
    prefixes: Lengths,
    suffixes: DeltaLengthBytes,
    /// The previous value's length, in the caller's `previous` buffer.
    previous: usize,
}

impl DeltaBytes {
    pub fn new(input: &[u8], start: usize, end: usize) -> Result<Self, Malformed> {
        let prefixes = DeltaInts::new(input, start, end)?;
        Ok(Self {
            suffixes: DeltaLengthBytes::new(input, prefixes.encoded_end(input)?, end)?,
            prefixes: Lengths::new(prefixes),
            previous: 0,
        })
    }

    /// As [`DeltaLengthBytes::decode`]. `previous` holds the last value decoded between calls,
    /// as later values may share its prefix; it is the caller's, kept with this decoder, and
    /// must hold the page's longest value.
    pub fn decode(
        &mut self,
        input: &[u8],
        ends: &mut [u32],
        bytes: &mut [u8],
        used: &mut usize,
        previous: &mut [u8],
    ) -> Result<usize, Malformed> {
        for (i, slot) in ends.iter_mut().enumerate() {
            let (prefix, suffix) = self.peek(input)?;
            // Both parts are bounded by buffers in memory, so their sum cannot overflow.
            let len = prefix + suffix.len();
            let kept = previous.get_mut(..len).ok_or(Malformed::ValueTooLong)?;
            let write = |out: &mut [u8]| {
                out[..prefix].copy_from_slice(&kept[..prefix]);
                out[prefix..].copy_from_slice(suffix);
            };
            if !append(bytes, used, slot, len, write) {
                return Ok(i);
            }
            self.take(kept, prefix, suffix);
        }
        Ok(ends.len())
    }

    /// Pass over the next `n` values. A value may share the one before it, so each is still
    /// built in `previous`, but none is appended anywhere.
    pub fn skip(&mut self, input: &[u8], n: usize, previous: &mut [u8]) -> Result<(), Malformed> {
        for _ in 0..n {
            let (prefix, suffix) = self.peek(input)?;
            let kept = previous
                .get_mut(..prefix + suffix.len())
                .ok_or(Malformed::ValueTooLong)?;
            self.take(kept, prefix, suffix);
        }
        Ok(())
    }

    /// The next value's prefix length and suffix, without taking it.
    fn peek<'a>(&mut self, input: &'a [u8]) -> Result<(usize, &'a [u8]), Malformed> {
        let prefix = self.prefixes.peek(input)?;
        if prefix > self.previous {
            return Err(Malformed::Prefix);
        }
        Ok((prefix, self.suffixes.peek(input)?))
    }

    /// Take the value [`Self::peek`] gave, `kept` being the start of `previous` it fills.
    fn take(&mut self, kept: &mut [u8], prefix: usize, suffix: &[u8]) {
        kept[prefix..].copy_from_slice(suffix);
        self.suffixes.next(suffix.len());
        self.prefixes.next();
        self.previous = kept.len();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::{pack, uleb, Rng};

    fn zigzag(v: i64) -> u64 {
        ((v << 1) ^ (v >> 63)) as u64
    }

    /// `values` as DELTA_BINARY_PACKED with `block` values a block in `miniblocks` miniblocks:
    /// the last needed miniblock padded, later ones left out but their widths written.
    fn encode(values: &[i64], block: usize, miniblocks: usize) -> Vec<u8> {
        let mut out = Vec::new();
        for v in [block as u64, miniblocks as u64, values.len() as u64] {
            uleb(v, &mut out);
        }
        uleb(zigzag(values.first().copied().unwrap_or(0)), &mut out);
        let deltas: Vec<i64> = values.windows(2).map(|w| w[1].wrapping_sub(w[0])).collect();
        let per = block / miniblocks;
        for chunk in deltas.chunks(block) {
            let min = *chunk.iter().min().unwrap();
            uleb(zigzag(min), &mut out);
            let minis: Vec<&[i64]> = chunk.chunks(per).collect();
            let widths: Vec<usize> = (0..miniblocks)
                .map(|m| {
                    minis.get(m).map_or(0, |d| {
                        d.iter()
                            .map(|&x| 64 - (x.wrapping_sub(min) as u64).leading_zeros() as usize)
                            .max()
                            .unwrap()
                    })
                })
                .collect();
            out.extend(widths.iter().map(|&w| w as u8));
            for (m, mini) in minis.iter().enumerate() {
                // The last miniblock is padded to its full size.
                let deltas = mini.iter().map(|&d| d.wrapping_sub(min) as u64);
                out.extend(pack(
                    deltas.chain(std::iter::repeat(0)).take(per),
                    widths[m],
                ));
            }
        }
        out
    }

    /// Decode `n` values `slice` at a time.
    fn decode_in(input: &[u8], n: usize, slice: usize) -> Result<Vec<i64>, Malformed> {
        let mut d = DeltaInts::new(input, 0, input.len())?;
        let mut out = vec![0i64; n];
        for chunk in out.chunks_mut(slice) {
            d.decode(input, chunk, |v| v)?;
        }
        Ok(out)
    }

    fn walk(rng: &mut Rng, n: usize, step: i64) -> Vec<i64> {
        let mut v = rng.below(1000) as i64;
        (0..n)
            .map(|_| {
                v = v.wrapping_add(rng.below(2 * step as u64 + 1) as i64 - step);
                v
            })
            .collect()
    }

    #[test]
    fn integers_round_trip_in_any_block_shape_and_slice() {
        let mut rng = Rng(0x5eed);
        let extremes = [i64::MAX, i64::MIN, 0, -1, i64::MAX, 1, i64::MIN];
        let cases: Vec<Vec<i64>> = vec![
            vec![],
            vec![42],
            walk(&mut rng, 1000, 5),
            walk(&mut rng, 777, 1 << 40),
            (0..300).map(|i| i * 3).collect(),
            extremes.iter().cycle().take(200).copied().collect(),
        ];
        for values in &cases {
            for (block, miniblocks) in [(128, 4), (128, 1), (256, 8), (1024, 8)] {
                let input = encode(values, block, miniblocks);
                for slice in [1, 7, 8, 33, 1000] {
                    let got = decode_in(&input, values.len(), slice.max(1));
                    assert_eq!(
                        got.as_ref(),
                        Ok(values),
                        "block {block}/{miniblocks}, slice {slice}"
                    );
                }
                let d = DeltaInts::new(&input, 0, input.len()).unwrap();
                assert_eq!(
                    d.encoded_end(&input),
                    Ok(input.len()),
                    "the end of {} values",
                    values.len()
                );
            }
        }
    }

    #[test]
    fn int32_values_wrap_as_32_bits() {
        // Deltas computed with 32-bit wrapping, as an INT32 writer does.
        let values: Vec<i32> = vec![i32::MAX, i32::MIN, 0, i32::MAX, -5];
        let wide: Vec<i64> = values.iter().map(|&v| i64::from(v)).collect();
        let input = encode(&wide, 128, 4);
        let mut d = DeltaInts::new(&input, 0, input.len()).unwrap();
        let mut out = vec![0i32; 5];
        d.decode(&input, &mut out, |v| v as i32).unwrap();
        assert_eq!(out, values);
    }

    #[test]
    fn decoding_stops_at_the_value_count() {
        let values: Vec<i64> = (0..50).collect();
        let input = encode(&values, 128, 4);
        let mut d = DeltaInts::new(&input, 0, input.len()).unwrap();
        assert_eq!(
            d.decode(&input, &mut [0i64; 51], |v| v),
            Err(Malformed::Truncated)
        );
        let mut out = vec![0i64; 50];
        d.decode(&input, &mut out, |v| v).unwrap();
        assert_eq!((out, d.left()), (values, 0));
    }

    #[test]
    fn invalid_headers_and_widths_are_rejected() {
        let header = |b: u64, m: u64| {
            let mut out = Vec::new();
            for v in [b, m, 10, 0] {
                uleb(v, &mut out);
            }
            out
        };
        for (b, m) in [(0, 1), (100, 1), (128, 0), (128, 3), (128, 8), (1 << 17, 4)] {
            let input = header(b, m);
            assert_eq!(
                DeltaInts::new(&input, 0, input.len()),
                Err(Malformed::DeltaHeader),
                "{b}/{m}"
            );
        }
        // A miniblock width of 65.
        let mut input = header(128, 4);
        input.extend([0, 65, 0, 0, 0]);
        input.extend([0; 64]);
        assert_eq!(decode_in(&input, 10, 10), Err(Malformed::BitWidth(65)));
    }

    #[test]
    fn every_truncation_fails_or_decodes_exactly() {
        // Only bytes the values need are read: a truncation in the last miniblock's padding
        // still decodes every value exactly; any other fails.
        let mut rng = Rng(9);
        let values = walk(&mut rng, 300, 1000);
        let input = encode(&values, 128, 4);
        let mut failed = 0;
        for end in 0..input.len() {
            let mut out = vec![0i64; values.len()];
            let r =
                DeltaInts::new(&input, 0, end).and_then(|mut d| d.decode(&input, &mut out, |v| v));
            match r {
                Err(_) => failed += 1,
                Ok(()) => assert_eq!(out, values, "{end} bytes"),
            }
        }
        assert!(
            failed + 64 > input.len(),
            "only {failed} of {} truncations failed",
            input.len()
        );
    }

    fn strings(rng: &mut Rng, n: usize) -> Vec<Vec<u8>> {
        // Shared prefixes, as sorted URLs have, and some empty values.
        let mut prev = Vec::new();
        (0..n)
            .map(|_| {
                let keep = rng.below(prev.len() as u64 + 1) as usize;
                let mut v = prev[..keep].to_vec();
                v.extend((0..rng.below(12)).map(|_| b'a' + rng.below(26) as u8));
                prev = v.clone();
                v
            })
            .collect()
    }

    fn length_bytes(values: &[Vec<u8>]) -> Vec<u8> {
        let lengths: Vec<i64> = values.iter().map(|v| v.len() as i64).collect();
        let mut out = encode(&lengths, 128, 4);
        out.extend(values.concat());
        out
    }

    fn prefixed_bytes(values: &[Vec<u8>]) -> Vec<u8> {
        let mut prefixes = Vec::new();
        let mut suffixes = Vec::new();
        let mut prev: &[u8] = &[];
        for v in values {
            let p = prev.iter().zip(v).take_while(|(a, b)| a == b).count();
            prefixes.push(p as i64);
            suffixes.push(v[p..].to_vec());
            prev = v;
        }
        let mut out = encode(&prefixes, 128, 4);
        out.extend(length_bytes(&suffixes));
        out
    }

    /// Decode every value through a `room`-byte output buffer, emptied between calls.
    fn drain(
        values: usize,
        room: usize,
        mut next: impl FnMut(&mut [u32], &mut [u8], &mut usize) -> Result<usize, Malformed>,
    ) -> Result<Vec<Vec<u8>>, Malformed> {
        let mut got = Vec::new();
        let mut ends = vec![0u32; values];
        while got.len() < values {
            let (mut bytes, mut used) = (vec![0u8; room], 0);
            let left = values - got.len();
            let n = next(&mut ends[..left], &mut bytes, &mut used)?;
            assert!(n > 0, "no progress with {room} bytes of room");
            let mut start = 0;
            for &e in &ends[..n] {
                got.push(bytes[start..e as usize].to_vec());
                start = e as usize;
            }
        }
        Ok(got)
    }

    #[test]
    fn length_prefixed_byte_arrays_round_trip_through_small_buffers() {
        let mut rng = Rng(3);
        let values = strings(&mut rng, 500);
        let input = length_bytes(&values);
        let longest = values.iter().map(Vec::len).max().unwrap();
        for room in [longest, longest + 50, 10_000] {
            let mut d = DeltaLengthBytes::new(&input, 0, input.len()).unwrap();
            let got = drain(values.len(), room, |e, b, u| d.decode(&input, e, b, u));
            assert_eq!(got.as_ref(), Ok(&values), "room {room}");
        }
    }

    #[test]
    fn prefix_shared_byte_arrays_round_trip_through_small_buffers() {
        let mut rng = Rng(4);
        let values = strings(&mut rng, 500);
        let input = prefixed_bytes(&values);
        let longest = values.iter().map(Vec::len).max().unwrap();
        for room in [longest, longest + 50, 10_000] {
            let mut d = DeltaBytes::new(&input, 0, input.len()).unwrap();
            let mut previous = vec![0u8; longest];
            let got = drain(values.len(), room, |e, b, u| {
                d.decode(&input, e, b, u, &mut previous)
            });
            assert_eq!(got.as_ref(), Ok(&values), "room {room}");
        }
        let mut d = DeltaBytes::new(&input, 0, input.len()).unwrap();
        let mut short = vec![0u8; longest - 1];
        let r = drain(values.len(), 10_000, |e, b, u| {
            d.decode(&input, e, b, u, &mut short)
        });
        assert_eq!(r, Err(Malformed::ValueTooLong));
    }

    #[test]
    fn malformed_byte_arrays_are_rejected() {
        // A prefix longer than the value before it: "ab", then 3 bytes of it.
        let mut input = encode(&[0, 3], 128, 4);
        input.extend(length_bytes(&[b"ab".to_vec(), b"c".to_vec()]));
        let mut d = DeltaBytes::new(&input, 0, input.len()).unwrap();
        let mut previous = [0u8; 8];
        let r = d.decode(&input, &mut [0; 2], &mut [0; 16], &mut 0, &mut previous);
        assert_eq!(r, Err(Malformed::Prefix));
        // A negative length.
        let mut input = encode(&[-1], 128, 4);
        input.extend(b"x");
        let mut d = DeltaLengthBytes::new(&input, 0, input.len()).unwrap();
        assert_eq!(
            d.decode(&input, &mut [0; 1], &mut [0; 8], &mut 0),
            Err(Malformed::Length)
        );
        // Values past the end.
        let input = length_bytes(&[b"abcdef".to_vec()]);
        let mut d = DeltaLengthBytes::new(&input, 0, input.len() - 1).unwrap();
        assert_eq!(
            d.decode(&input, &mut [0; 1], &mut [0; 8], &mut 0),
            Err(Malformed::Truncated)
        );
    }

    #[test]
    fn a_huge_length_is_truncated_on_every_target() {
        // Checked against the page before the output: on 32-bit, adding it to the bytes used
        // would overflow.
        let huge = i64::from(u32::MAX - 15);
        let input = encode(&[huge], 128, 4);
        let mut d = DeltaLengthBytes::new(&input, 0, input.len()).unwrap();
        let r = d.decode(&input, &mut [0; 1], &mut [0; 32], &mut 16);
        assert_eq!(r, Err(Malformed::Truncated));
        let input = [encode(&[0], 128, 4), encode(&[huge], 128, 4)].concat();
        let mut d = DeltaBytes::new(&input, 0, input.len()).unwrap();
        let r = d.decode(&input, &mut [0; 1], &mut [0; 32], &mut 16, &mut [0; 32]);
        assert_eq!(r, Err(Malformed::Truncated));
    }

    #[test]
    fn a_header_means_the_same_on_every_target() {
        // A block of 2^32 + 128 values, which a 32-bit `as usize` would read as 128.
        let mut input = Vec::new();
        for field in [(1 << 32) + 128, 4, 1, 0] {
            uleb(field, &mut input);
        }
        let header = DeltaInts::new(&input, 0, input.len());
        assert_eq!(header, Err(Malformed::DeltaHeader));
    }
}
