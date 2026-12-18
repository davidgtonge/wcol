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

use crate::bytes::{le, take, uleb128};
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
        macro_rules! by_width {
            ($($w:literal)*) => {
                match self.width {
                    $($w => unpack_groups::<$w>(input, group, skip, out),)*
                    width => unreachable!("a hybrid width of {width} bits"),
                }
            };
        }
        // Compiled for each width, so each value's place in its group is a constant.
        by_width!(0 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 22 23 24 25 26 27 28 29 30 31 32);
        n
    }
}

/// Fill `out` with the values of `W` bits packed in groups from byte `group` of `input`, past
/// the first group's first `skip`.
#[inline(always)]
fn unpack_groups<const W: usize>(input: &[u8], group: usize, skip: usize, mut out: &mut [u32]) {
    let (mut at, mut skip, mut values) = (group, skip, [0u32; 8]);
    while !out.is_empty() {
        unpack_group::<W>(input, at, &mut values);
        let take = (8 - skip).min(out.len());
        let (head, rest) = out.split_at_mut(take);
        head.copy_from_slice(&values[skip..skip + take]);
        (out, at, skip) = (rest, at + W, 0);
    }
}

/// The group of 8 values of `W` bits (at most 32) at byte `at` of `input`. Each is read as the
/// 64-bit word from its first byte, which holds its at most 7 + 32 bits, in place when the
/// input has the 40 bytes from `at` that the group's words span, as all but its last few
/// groups do, and from a zero-padded copy otherwise.
#[inline(always)]
fn unpack_group<const W: usize>(input: &[u8], at: usize, out: &mut [u32; 8]) {
    let mut padded = [0u8; 40];
    let window: &[u8; 40] = match input.get(at..at + 40) {
        Some(bytes) => bytes.try_into().expect("40 bytes"),
        None => {
            let rest = &input[at..];
            padded[..rest.len()].copy_from_slice(rest);
            &padded
        }
    };
    let mask = (1u64 << W) - 1;
    for (i, value) in out.iter_mut().enumerate() {
        let bit = i * W;
        let (word, _) = window[bit / 8..].split_first_chunk::<8>().expect("8 bytes");
        *value = (u64::from_le_bytes(*word) >> (bit % 8) & mask) as u32;
    }
}

fn next_repeat(value: u32, left: usize) -> Run {
    match left {
        0 => Run::None,
        left => Run::Repeat { value, left },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::{pack, uleb, Rng};

    /// Encode `values` as a random mix of repeated runs (of equal neighbours) and bit-packed
    /// runs; only the last group is padded.
    fn encode(values: &[u32], width: usize, rng: &mut Rng) -> Vec<u8> {
        let mut out = Vec::new();
        let mut i = 0;
        while i < values.len() {
            let same = values[i..].iter().take_while(|&&v| v == values[i]).count();
            let left = values.len() - i;
            if rng.below(3) == 0 || left < 8 && rng.below(2) == 0 {
                let n = same.min(1 + rng.below(40) as usize);
                uleb((n as u64) << 1, &mut out);
                out.extend_from_slice(&values[i].to_le_bytes()[..width.div_ceil(8)]);
                i += n;
            } else {
                // Whole groups mid-stream; the last group may be padded.
                let groups = if left < 8 {
                    1
                } else {
                    1 + rng.below((left / 8) as u64) as usize
                };
                uleb((groups as u64) << 1 | 1, &mut out);
                let group = (0..groups * 8).map(|k| values.get(i + k).map_or(0, |&v| v.into()));
                out.extend(pack(group, width));
                i += (groups * 8).min(left);
            }
        }
        out
    }

    /// Values of `width` bits, with runs of repeats.
    fn values(width: usize, n: usize, rng: &mut Rng) -> Vec<u32> {
        let max = if width == 32 {
            u64::from(u32::MAX) + 1
        } else {
            1u64 << width
        };
        let mut out = Vec::with_capacity(n);
        while out.len() < n {
            let v = rng.below(max) as u32;
            let repeat = if rng.below(4) == 0 {
                1 + rng.below(30) as usize
            } else {
                1
            };
            out.extend(std::iter::repeat_n(v, repeat.min(n - out.len())));
        }
        out
    }

    /// Decode `n` values `slice` at a time, as a caller resuming between steps would.
    fn decode_in(input: &[u8], width: u8, n: usize, slice: usize) -> Result<Vec<u32>, Malformed> {
        let mut h = Hybrid::new(0, input.len(), width)?;
        let mut out = vec![0; n];
        let mut done = 0;
        while done < n {
            let end = (done + slice).min(n);
            let got = h.decode(input, &mut out[done..end])?;
            done += got;
            if got < end - (done - got) {
                break;
            }
        }
        out.truncate(done);
        Ok(out)
    }

    #[test]
    fn the_specifications_example_decodes() {
        // Values 0 to 7 bit-packed at width 3: one group, header 0b11.
        let input = [3, 0x88, 0xc6, 0xfa];
        assert_eq!(decode_in(&input, 3, 8, 8), Ok((0..8).collect()));
    }

    #[test]
    fn every_width_round_trips_in_any_slice_size() {
        let mut rng = Rng(0x5eed);
        for width in 0..=32u8 {
            let want = values(usize::from(width), 1000, &mut rng);
            let input = encode(&want, usize::from(width), &mut rng);
            for slice in [1, 3, 7, 8, 9, 64, 1000] {
                assert_eq!(
                    decode_in(&input, width, 1000, slice),
                    Ok(want.clone()),
                    "width {width}, slice {slice}"
                );
            }
        }
    }

    #[test]
    fn a_decoder_stops_at_its_end_and_resumes_where_it_left_off() {
        let mut rng = Rng(7);
        let want = values(5, 300, &mut rng);
        let mut input = vec![0xee; 3];
        input.extend(encode(&want, 5, &mut rng));
        let end = input.len();
        input.extend([0xff; 5]);
        // The runs start at byte 3 and end where the input says, not where the slice ends.
        let mut h = Hybrid::new(3, end, 5).unwrap();
        let mut out = vec![0; 400];
        let (a, b) = out.split_at_mut(123);
        assert_eq!(h.decode(&input, a), Ok(123));
        let got = h.decode(&input, b).unwrap();
        assert!(got >= 300 - 123, "{got}");
        assert_eq!(out[..300], want[..]);
        assert_eq!(h.decode(&input, &mut [0; 4]), Ok(0), "nothing past the end");
    }

    #[test]
    fn every_truncation_fails_or_runs_short() {
        let mut rng = Rng(11);
        for width in [1u8, 3, 8, 13, 32] {
            let want = values(usize::from(width), 200, &mut rng);
            let input = encode(&want, usize::from(width), &mut rng);
            for len in 0..input.len() {
                if let Ok(got) = decode_in(&input[..len], width, 200, 17) {
                    assert!(
                        got.len() < 200 || len == input.len(),
                        "width {width}, {len} bytes"
                    );
                    assert_eq!(got[..], want[..got.len()]);
                }
            }
        }
    }

    #[test]
    fn invalid_widths_and_values_are_rejected() {
        assert_eq!(Hybrid::new(0, 0, 33), Err(Malformed::BitWidth(33)));
        // A repeated run of 4 copies of 5, which needs 3 bits, at width 2.
        assert_eq!(decode_in(&[8, 5], 2, 4, 4), Err(Malformed::LevelOverflow));
        // A bit-packed run declaring more groups than the input holds.
        assert_eq!(decode_in(&[5, 0xff], 1, 16, 16), Err(Malformed::Truncated));
        // The decoder's end lies past the input.
        let mut h = Hybrid::new(0, 9, 1).unwrap();
        assert_eq!(h.decode(&[2, 1], &mut [0; 1]), Err(Malformed::Truncated));
    }

    #[test]
    fn a_width_0_run_of_any_count_is_no_panic() {
        // Width 0 takes no bytes, so only its value count bounds a run: a one-entry
        // dictionary's ids. 2^29 groups overflow a 32-bit count of values; 2^61 a 64-bit one.
        for groups in [1u64 << 29, 1 << 61] {
            let mut input = Vec::new();
            uleb(groups << 1 | 1, &mut input);
            let mut h = Hybrid::new(0, input.len(), 0).unwrap();
            let mut out = [9; 16];
            let values = groups.checked_mul(8).and_then(|n| usize::try_from(n).ok());
            if values.is_some() {
                assert_eq!(h.decode(&input, &mut out), Ok(16));
                assert_eq!(out, [0; 16]);
            } else {
                assert_eq!(h.decode(&input, &mut out), Err(Malformed::Varint));
            }
        }
    }

    #[test]
    fn consume_emits_repeat_runs() {
        let mut input = Vec::new();
        uleb(6u64 << 1, &mut input);
        input.push(3);
        let mut h = Hybrid::new(0, input.len(), 8).unwrap();
        let mut scratch = [0u32; 8];
        let mut runs = Vec::new();
        let mut blocks = 0;
        let n = h
            .consume(&input, 6, &mut scratch, |emit| match emit {
                crate::levels::RunEmit::Repeat { value, count } => runs.push((value, count)),
                crate::levels::RunEmit::Packed(_) => blocks += 1,
            })
            .unwrap();
        assert_eq!(n, 6);
        assert_eq!(runs, vec![(3, 6)]);
        assert_eq!(blocks, 0);
    }
}
