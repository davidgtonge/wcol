//! The compressor: it looks up the four bytes at a place in a table of where they were last, and
//! where nothing repeats it looks at ever fewer places.

use core::fmt;
use core::hint::select_unpredictable;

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

/// How much of the input is compressed at a time: a copy's two-byte offset reaches from any place
/// in it to any before, and a table's `u16` holds the place.
const BLOCK: usize = 1 << 16;

/// The most bytes that [`compress`] makes of `len`: all of them in literals, each with its tag,
/// after the length. The tag takes a second byte past 60 bytes and a third past 256. A copy takes 3
/// bytes at most for 4 or more, and so makes up for the literal it cuts in two.
pub const fn max_compressed_len(len: usize) -> usize {
    len.saturating_add(len.div_ceil(60)).saturating_add(5)
}

/// Compress `input` as one block at the start of `out`, and say how many bytes it takes. What `out`
/// holds after them may change too.
///
/// `table` is room to work in, and what it holds does not matter: it is cleared first. The more
/// slots it has, the more repeats are found, up to one for each byte of `input` and 16,384 in all.
/// A number of slots that is not a power of two is used up to the one below it. With none, the
/// block is of literals alone.
pub fn compress(input: &[u8], out: &mut [u8], table: &mut [u16]) -> Result<usize, CompressError> {
    let len = u32::try_from(input.len()).map_err(|_| CompressError::InputTooLong)?;
    let slots = table.len().min(input.len().next_power_of_two());
    let bits = slots.checked_ilog2().map(|bits| bits.min(SLOT_BITS));
    let room = out.len();
    let mut out = write_len(len, out)?;
    for block in input.chunks(BLOCK) {
        out = match (bits, table.first_chunk_mut()) {
            (Some(SLOT_BITS), Some(table)) => compress_with_all_slots(block, out, table)?,
            (Some(bits), _) => compress_with_slots(block, out, &mut table[..1 << bits])?,
            (None, _) => write_literal(block, out)?,
        };
    }
    Ok(room - out.len())
}

/// What is left of the output after what is written at its start.
type Written<'a> = Result<&'a mut [u8], CompressError>;

/// [`compress_block`] with the most slots: as the type says how many, a slot's number needs no
/// mask, which makes it 5% faster.
// Each out of line, so that the code it would be inlined into cannot take its registers.
#[inline(never)]
fn compress_with_all_slots<'a>(
    block: &[u8],
    out: &'a mut [u8],
    table: &mut [u16; 1 << SLOT_BITS],
) -> Written<'a> {
    compress_block(block, out, table)
}

/// [`compress_block`] with fewer slots, for a short input or from a caller with a small table.
#[inline(never)]
fn compress_with_slots<'a>(block: &[u8], out: &'a mut [u8], table: &mut [u16]) -> Written<'a> {
    compress_block(block, out, table)
}

/// Write `block` to the start of `out`, its repeats as copies and what is between them as literals.
/// `table` has a power of two of slots, each for where the last four bytes that hash to it were.
#[inline(always)]
fn compress_block<'a>(block: &[u8], mut out: &'a mut [u8], table: &mut [u16]) -> Written<'a> {
    // A slot with nothing in it says the block's start, and what is there is compared as any.
    table.fill(0);
    let (mut at, mut literal_from) = (1, 0);
    // In 32nds of a byte. It grows while nothing repeats, to skip ever more of such bytes.
    let mut step = 32;
    while let Some(word) = chunk::<4>(block, at) {
        let last = &mut table[slot(word, table.len())];
        let from = u32::from(core::mem::replace(last, at as u16));
        if chunk(block, from) != Some(word) {
            at += step / 32;
            step += step / 32;
            continue;
        }
        if literal_from < at {
            out = write_literal_before(block, literal_from, at, out)?;
        }
        let len = repeated(block, from, at);
        out = write_copy(at - from, len, out)?;
        at += len;
        (literal_from, step) = (at, 32);
        // Of the places in the copy the table gets the last alone, which finds most of the repeats
        // that all of them would.
        if let Some(word) = chunk::<4>(block, at - 1) {
            table[slot(word, table.len())] = (at - 1) as u16;
        }
    }
    write_literal(&block[literal_from as usize..], out)
}

/// The `N` bytes of `block` from `at` on, if it has as many.
// From a `u32` the sum cannot overflow a 64-bit `usize`, so that the check is one comparison.
#[inline(always)]
fn chunk<const N: usize>(block: &[u8], at: u32) -> Option<&[u8; N]> {
    let at = at as usize;
    block.get(at..at + N)?.first_chunk()
}

/// The bits of a slot's number, at most.
const SLOT_BITS: u32 = 14;

/// The slot for `word` in a table of `slots`, a power of two.
#[inline(always)]
fn slot(word: &[u8; 4], slots: usize) -> usize {
    let hash = u32::from_le_bytes(*word).wrapping_mul(0x1e35_a7bd) >> (32 - SLOT_BITS);
    hash as usize & (slots - 1)
}

/// How many of `block`'s bytes from `from` on are those from `to` on, when the first four are.
#[inline(always)]
fn repeated(block: &[u8], from: u32, to: u32) -> u32 {
    let mut len = 4;
    while let (Some(a), Some(b)) = (chunk(block, from + len), chunk(block, to + len)) {
        let differ = u64::from_le_bytes(*a) ^ u64::from_le_bytes(*b);
        if differ != 0 {
            return len + differ.trailing_zeros() / 8;
        }
        len += 8;
    }
    let rest = |at: u32| &block[(at + len) as usize..];
    let same = rest(from).iter().zip(rest(to)).take_while(|(a, b)| a == b);
    len + same.count() as u32
}

/// Write a block's uncompressed length as a varint.
fn write_len(mut len: u32, mut out: &mut [u8]) -> Written<'_> {
    while len >= 0x80 {
        out = write(&[len as u8 | 0x80], out)?;
        len >>= 7;
    }
    write(&[len as u8], out)
}

/// Write `len` bytes, 4 or more, as copies of those `offset` before them.
#[inline(always)]
fn write_copy(offset: u32, mut len: u32, mut out: &mut [u8]) -> Written<'_> {
    let [low, high, ..] = offset.to_le_bytes();
    while len > 64 {
        // The last copy has 4 bytes too, the least that two bytes say.
        let part = (len - 4).min(64);
        out = write(&[(part as u8 - 1) << 2 | 2, low, high], out)?;
        len -= part;
    }
    if len >= 12 {
        return write(&[(len as u8 - 1) << 2 | 2, low, high], out);
    }
    // Two bytes say an offset of 11 bits. Numbers in no order repeat at any offset, so a branch on
    // it would be mispredicted: both tags are made, and four bytes written where there is room.
    let near = offset < 1 << 11;
    let tag = select_unpredictable(
        near,
        offset >> 8 << 5 | (len - 4) << 2 | 1,
        (len - 1) << 2 | 2,
    );
    let size = select_unpredictable(near, 2, 3);
    let element = (offset << 8 | tag).to_le_bytes();
    match out.first_chunk_mut() {
        Some(room) => {
            *room = element;
            Ok(&mut out[size..])
        }
        None => write(&element[..size], out),
    }
}

/// Write `block`'s bytes from `from` to `to` as a literal: a short one by moving 16 bytes, where
/// there are as many and room for them, since moving just its own would be a call.
#[inline(always)]
fn write_literal_before<'a>(block: &[u8], from: u32, to: u32, out: &'a mut [u8]) -> Written<'a> {
    let len = (to - from) as usize;
    if let (1..=16, Some(bytes), Some([tag, room @ ..])) =
        (len, chunk::<16>(block, from), out.first_chunk_mut::<17>())
    {
        *tag = (len as u8 - 1) << 2;
        *room = *bytes;
        return Ok(&mut out[1 + len..]);
    }
    write_literal(&block[from as usize..to as usize], out)
}

/// Write `bytes`, of which there are [`BLOCK`] at most, as a literal if there are any.
#[inline(never)]
fn write_literal<'a>(bytes: &[u8], out: &'a mut [u8]) -> Written<'a> {
    let Some(last) = bytes.len().checked_sub(1) else {
        return Ok(out);
    };
    let [low, high, ..] = last.to_le_bytes();
    let out = match last {
        ..60 => write(&[low << 2], out),
        60..256 => write(&[60 << 2, low], out),
        _ => write(&[61 << 2, low, high], out),
    }?;
    write(bytes, out)
}

/// Write `bytes` at the start of `out`.
#[inline(always)]
fn write<'a>(bytes: &[u8], out: &'a mut [u8]) -> Written<'a> {
    let (room, rest) = out
        .split_at_mut_checked(bytes.len())
        .ok_or(CompressError::OutputFull)?;
    room.copy_from_slice(bytes);
    Ok(rest)
}
