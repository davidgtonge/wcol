//! Parquet's RLE/bit-packed hybrid: definition levels, booleans and dictionary ids.
//!
//! The input is a sequence of runs, each starting with a ULEB128 header. An even header starts
//! a repeated run: `header >> 1` copies of one value, stored in `ceil(width / 8)` little-endian
//! bytes. An odd header starts a bit-packed run of `header >> 1` groups, each 8 values of
//! `width` bits packed least-significant bit first into `width` bytes. The last group may end
//! in padding values: the caller asks for exactly as many values as it needs.
//!
//! [`Hybrid`] is plain data: the decoder's place in its input, which the caller passes again
//! on each call. So it can be kept between steps, stop at any value, and resume.

use crate::bytes::{by_width, le, take, uleb128, unpack};
use crate::Malformed;

/// Where a hybrid decoder is in its input, and in the run it is part-way through.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Hybrid {
    /// The next run's header, in the input.
    at: usize,
    /// The input's end; runs never read past it.
    end: usize,
    width: u8,
    run: Run,
}

/// One hybrid run: a repeated value, or packed values borrowed from the consume scratch.
#[derive(Clone, Copy, Debug)]
pub enum RunEmit<'a> {
    Repeat { value: u32, count: u32 },
    Packed(&'a [u32]),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Run {
    /// Between runs.
    None,
    Repeat {
        value: u32,
        left: usize,
    },
    /// Bit-packed groups starting at byte `group`, with `left` values left in the run and
    /// `skip` of the current group's 8 already taken.
    Packed {
        group: usize,
        left: usize,
        skip: u8,
    },
}

impl Hybrid {
    /// A decoder for `input[start..end]`, of `width`-bit values (0 to 32).
    pub fn new(start: usize, end: usize, width: u8) -> Result<Self, Malformed> {
        if width > 32 {
            return Err(Malformed::BitWidth(width));
        }
        Ok(Self {
            at: start,
            end,
            width,
            run: Run::None,
        })
    }

    /// A decoder for a 4-byte little-endian length at `input[start..]`, then that many bytes of
    /// runs, within `end`: how RLE booleans and V1 definition levels are framed. Also returns
    /// where the runs end.
    pub fn length_prefixed(
        input: &[u8],
        start: usize,
        end: usize,
        width: u8,
    ) -> Result<(Self, usize), Malformed> {
        let mut at = start;
        let len = le(take(input, &mut at, end, 4)?) as usize;
        let runs = at;
        take(input, &mut at, end, len)?;
        Ok((Self::new(runs, at, width)?, at))
    }

    /// Fill all of `out` with the next values, which must fit a byte (a width of at most 8),
    /// through a small word buffer; `Truncated` if the input ends first. `out` may be wider than
    /// a byte, so that booleans go to 64-bit integers as they are decoded.
    pub fn decode_bytes<T: From<u8>>(
        &mut self,
        input: &[u8],
        out: &mut [T],
    ) -> Result<(), Malformed> {
        debug_assert!(self.width <= 8);
        let mut words = [0u32; 64];
        for chunk in out.chunks_mut(words.len()) {
            let words = &mut words[..chunk.len()];
            if self.decode(input, words)? < chunk.len() {
                return Err(Malformed::Truncated);
            }
            for (v, &w) in chunk.iter_mut().zip(words.iter()) {
                *v = T::from(w as u8);
            }
        }
        Ok(())
    }

    /// Fill `out` with the next values of `input`, returning how many were written: fewer than
    /// `out.len()` only when the input has no more runs.
    pub fn decode(&mut self, input: &[u8], out: &mut [u32]) -> Result<usize, Malformed> {
        let input = input.get(..self.end).ok_or(Malformed::Truncated)?;
        let mut done = 0;
        while done < out.len() {
            match self.run {
                Run::None => {
                    if self.at == self.end {
                        break;
                    }
                    self.run = self.start_run(input)?;
                }
                Run::Repeat { value, left } => {
                    let n = left.min(out.len() - done);
                    out[done..done + n].fill(value);
                    done += n;
                    self.run = next_repeat(value, left - n);
                }
                Run::Packed { group, left, skip } => {
                    let n = self.unpack(input, group, left, skip, &mut out[done..]);
                    done += n;
                    let taken = usize::from(skip) + n;
                    let (group, skip) = (
                        group + taken / 8 * usize::from(self.width),
                        (taken % 8) as u8,
                    );
                    self.run = match left - n {
                        0 => Run::None,
                        left => Run::Packed { group, left, skip },
                    };
                }
            }
        }
        Ok(done)
    }

    /// Pass over the next `n` values, returning how many of them are not zero (for definition
    /// levels, how many rows are present); `Truncated` if the input ends first. A repeated run
    /// is passed over whole; packed values are unpacked to count them.
    pub fn skip(&mut self, input: &[u8], mut n: usize) -> Result<usize, Malformed> {
        let (mut set, mut words) = (0, [0u32; 64]);
        while n > 0 {
            if let Run::Repeat { value, left } = self.run {
                let k = left.min(n);
                set += if value == 0 { 0 } else { k };
                self.run = next_repeat(value, left - k);
                n -= k;
                continue;
            }
            let words = &mut words[..n.min(64)];
            let got = self.decode(input, words)?;
            if got == 0 {
                return Err(Malformed::Truncated);
            }
            set += words[..got].iter().filter(|&&w| w != 0).count();
            n -= got;
        }
        Ok(set)
    }

    /// Consume up to `n` values as RLE runs or packed blocks without changing [`Self::decode`].
    pub fn consume(
        &mut self,
        input: &[u8],
        mut n: usize,
        scratch: &mut [u32],
        mut emit: impl FnMut(RunEmit<'_>),
    ) -> Result<usize, Malformed> {
        let input = input.get(..self.end).ok_or(Malformed::Truncated)?;
        let start = n;
        while n > 0 {
            if matches!(self.run, Run::None) {
                if self.at == self.end {
                    break;
                }
                self.run = self.start_run(input)?;
                continue;
            }
            match self.run {
                Run::Repeat { value, left } => {
                    let count = left.min(n);
                    emit(RunEmit::Repeat {
                        value,
                        count: count as u32,
                    });
                    n -= count;
                    self.run = next_repeat(value, left - count);
                }
                Run::Packed { .. } => {
                    let take_n = n.min(scratch.len());
                    if take_n == 0 {
                        break;
                    }
                    let got = self.decode(input, &mut scratch[..take_n])?;
                    if got == 0 {
                        break;
                    }
                    emit(RunEmit::Packed(&scratch[..got]));
                    n -= got;
                }
                Run::None => break,
            }
        }
        Ok(start - n)
    }

    /// Read the next run's header, and a repeated run's value, from `input` at `self.at`.
    fn start_run(&mut self, input: &[u8]) -> Result<Run, Malformed> {
        let header = uleb128(input, &mut self.at)?;
        let count = usize::try_from(header >> 1).map_err(|_| Malformed::Varint)?;
        let width = usize::from(self.width);
        if header & 1 == 0 {
            let value = le(take(input, &mut self.at, self.end, width.div_ceil(8))?);
            if width < 32 && value >> width != 0 {
                return Err(Malformed::LevelOverflow);
            }
            Ok(next_repeat(value, count))
        } else {
            let group = self.at;
            let bytes = count.checked_mul(width).ok_or(Malformed::Truncated)?;
            take(input, &mut self.at, self.end, bytes)?;
            // At width 0 the groups take no bytes, so only this bounds their count.
            let left = count.checked_mul(8).ok_or(Malformed::Varint)?;
            Ok(match left {
                0 => Run::None,
                left => Run::Packed {
                    group,
                    left,
                    skip: 0,
                },
            })
        }
    }

    /// Unpack up to `out.len()` of the run's `left` values, from group `group` past its first
    /// `skip`, a whole group at a time. Returns how many were written.
    fn unpack(&self, input: &[u8], group: usize, left: usize, skip: u8, out: &mut [u32]) -> usize {
        let n = left.min(out.len());
        let (out, skip) = (&mut out[..n], usize::from(skip));
        // A hybrid value has at most 32 bits.
        let put = |v| v as u32;
        by_width!(32, usize::from(self.width), W => unpack::<W, u32>(input, group, skip, out, put));
        n
    }
}

fn next_repeat(value: u32, left: usize) -> Run {
    match left {
        0 => Run::None,
        left => Run::Repeat { value, left },
    }
}

#[cfg(test)]
mod tests;
