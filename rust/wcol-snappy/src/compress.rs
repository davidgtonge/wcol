//! The compressor: a byte at a time, looking up the four bytes there in a table of where they
//! were last.

use core::fmt;

/// Why a block cannot be compressed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CompressError {
    /// The input is longer than a block may be, `u32::MAX` bytes.
    InputTooLong,
    /// The output has no room for the block. [`max_compressed_len`] bytes always have.
    OutputFull,
}

impl fmt::Display for CompressError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::InputTooLong => "the input is longer than a Snappy block may be",
            Self::OutputFull => "the output has no room for the Snappy block",
        })
    }
}

impl core::error::Error for CompressError {}

/// The longest literal whose length its tag holds.
const MAX_LITERAL: usize = 60;
/// The longest copy.
const MAX_COPY: usize = 64;
/// The farthest back that a copy's two-byte offset reaches.
const FARTHEST: usize = 0xffff;

/// The most bytes that [`compress`] makes of `len`: all of them in literals, each with its tag,
/// after the length. A copy takes 3 bytes for 4 or more, and so makes up for the literal it cuts
/// in two.
pub const fn max_compressed_len(len: usize) -> usize {
    len.saturating_add(len.div_ceil(MAX_LITERAL))
        .saturating_add(5)
}

/// Compress `input` as one block at the start of `out`, and say how many bytes it takes.
///
/// `table` is room to work in, and what it holds does not matter: it is cleared first. The more
/// slots it has, the more repeats are found, up to one for each byte of `input` and 65,536 in all.
/// A number of slots that is not a power of two is used up to the one below it. With none, the
/// block is of literals alone.
pub fn compress(input: &[u8], out: &mut [u8], table: &mut [u32]) -> Result<usize, CompressError> {
    let len = u32::try_from(input.len()).map_err(|_| CompressError::InputTooLong)?;
    let mut at = write_len(len, out)?;
    let literal_from = match table.len().checked_ilog2() {
        Some(bits) => repeats(input, out, &mut at, &mut table[..1 << bits])?,
        None => 0,
    };
    write_literals(&input[literal_from..], out, &mut at)?;
    Ok(at)
}

/// Write `input`'s repeats as copies, and what is between them as literals, to `out` from `*at`:
/// where the rest of it, in which there are none, starts. `table` has a power of two of slots, each
/// with where the last four bytes that hash to it were, plus one, or 0.
fn repeats(
    input: &[u8],
    out: &mut [u8],
    at: &mut usize,
    table: &mut [u32],
) -> Result<usize, CompressError> {
    table.fill(0);
    let mask = table.len() - 1;
    let (mut i, mut literal_from) = (0, 0);
    while let Some(word) = input[i..].first_chunk::<4>() {
        let slot = (u32::from_le_bytes(*word).wrapping_mul(0x1e35_a7bd) >> 16) as usize & mask;
        // Every position fits a `u32`, as the input's length does.
        let last = core::mem::replace(&mut table[slot], i as u32 + 1) as usize;
        let repeat = last
            .checked_sub(1)
            .filter(|&from| i - from <= FARTHEST && input[from..].starts_with(word));
        if let Some(from) = repeat {
            write_literals(&input[literal_from..i], out, at)?;
            let len = 4 + input[from + 4..]
                .iter()
                .zip(&input[i + 4..])
                .take(MAX_COPY - 4)
                .take_while(|(a, b)| a == b)
                .count();
            let [low, high, ..] = (i - from).to_le_bytes();
            write(&[((len - 1) << 2) as u8 | 2, low, high], out, at)?;
            i += len;
            literal_from = i;
        } else {
            i += 1;
        }
    }
    Ok(literal_from)
}

/// Write a block's uncompressed length at the start of `out`, as a varint: the bytes it takes.
fn write_len(mut len: u32, out: &mut [u8]) -> Result<usize, CompressError> {
    let mut at = 0;
    while len >= 0x80 {
        write(&[len as u8 | 0x80], out, &mut at)?;
        len >>= 7;
    }
    write(&[len as u8], out, &mut at)?;
    Ok(at)
}

fn write_literals(bytes: &[u8], out: &mut [u8], at: &mut usize) -> Result<(), CompressError> {
    bytes.chunks(MAX_LITERAL).try_for_each(|literal| {
        write(&[((literal.len() - 1) << 2) as u8], out, at)?;
        write(literal, out, at)
    })
}

/// Write `bytes` to `out` from `*at`, and move it past them.
fn write(bytes: &[u8], out: &mut [u8], at: &mut usize) -> Result<(), CompressError> {
    let room = out[*at..].get_mut(..bytes.len());
    room.ok_or(CompressError::OutputFull)?
        .copy_from_slice(bytes);
    *at += bytes.len();
    Ok(())
}
