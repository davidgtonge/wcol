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
mod tests;
