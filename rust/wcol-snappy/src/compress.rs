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
    // The bytes from `at` on, 4 at least. After a copy they come from what `repeated` has read, so
    // that looking them up does not wait for a load from `at`: in a column of numbers, each copy
    // waits for the one before it.
    let mut word = padded(block.get(1..).unwrap_or_default());
    'block: loop {
        let mut from = loop {
            if !holds_four(block, at) {
                break 'block;
            }
            if let Some(from) = look_up(block, slot(table, word as u32), word as u32, at) {
                break from;
            }
            at += step / 32;
            step += step / 32;
            let Some(next) = chunk::<4>(block, at) else {
                break 'block;
            };
            word = u32::from_le_bytes(*next).into();
        };
        out = write_literal_before(block, literal_from, at, out)?;
        // Numbers are often copy after copy, with no literal between them.
        loop {
            let len;
            (len, word) = repeated(block, from, at);
            out = write_copy(at - from, len, out)?;
            at += len;
            literal_from = at;
            // Of the places in the copy the table gets the last alone, which finds most of the
            // repeats that all of them would.
            if !holds_four(block, at) {
                break 'block;
            }
            let Some(last) = chunk::<4>(block, at - 1) else {
                break 'block;
            };
            *slot(table, u32::from_le_bytes(*last)) = (at - 1) as u16;
            let Some(earlier) = look_up(block, slot(table, word as u32), word as u32, at) else {
                break;
            };
            from = earlier;
        }
        // That was this place's turn, and `word` has five bytes after a copy.
        (at, word, step) = (at + 1, word >> 8, 33);
    }
    write_literal(&block[literal_from as usize..], out)
}

/// Where the four bytes `word`, which are at `at` in `block`, were before, if their `slot` knows;
/// from now on it knows `at`.
#[inline(always)]
fn look_up(block: &[u8], slot: &mut u16, word: u32, at: u32) -> Option<u32> {
    let from = u32::from(core::mem::replace(slot, at as u16));
    // `from` is always below `at`. Asking shows the compiler that it is in `block` as `at` is, and
    // takes the place of the checks for each load from there.
    (from < at && chunk(block, from) == Some(&word.to_le_bytes())).then_some(from)
}

/// The bits of a slot's number, at most.
const SLOT_BITS: u32 = 14;

/// The slot for the four bytes `word` in `table`, whose length is a power of two.
#[inline(always)]
fn slot(table: &mut [u16], word: u32) -> &mut u16 {
    let hash = word.wrapping_mul(0x1e35_a7bd) >> (32 - SLOT_BITS);
    &mut table[hash as usize & (table.len() - 1)]
}

/// Whether `block` has four bytes from `at` on.
#[inline(always)]
fn holds_four(block: &[u8], at: u32) -> bool {
    at as usize + 4 <= block.len()
}

/// The `N` bytes of `block` from `at` on, if it has as many.
// From a `u32` the sum cannot overflow a 64-bit `usize`, so that the check is one comparison.
#[inline(always)]
fn chunk<const N: usize>(block: &[u8], at: u32) -> Option<&[u8; N]> {
    let at = at as usize;
    block.get(at..at + N)?.first_chunk()
}

/// The eight bytes that `bytes` starts with, or as many as it has and zeros.
#[inline(always)]
fn padded(bytes: &[u8]) -> u64 {
    #[cold]
    #[inline(never)]
    fn short(bytes: &[u8]) -> u64 {
        bytes
            .iter()
            .rfold(0, |word, &byte| word << 8 | u64::from(byte))
    }
    match bytes.first_chunk() {
        Some(word) => u64::from_le_bytes(*word),
        None => short(bytes),
    }
}

/// How many of `block`'s bytes from `from` on are those from `to` on, when the first four are; and
/// the bytes after those from `to` on, five at least if `block` has them.
#[inline(always)]
fn repeated(block: &[u8], from: u32, to: u32) -> (u32, u64) {
    let eight = |bytes: &[u8]| bytes.first_chunk().map(|eight| u64::from_le_bytes(*eight));
    if let (Some(here), Some(there)) = (chunk::<16>(block, to), chunk::<12>(block, from)) {
        if let (Some(low), Some(high), Some(earlier)) =
            (eight(&here[4..]), eight(&here[8..]), eight(&there[4..]))
        {
            let differ = earlier ^ low;
            if differ != 0 {
                // Shifted out of what is read already, which is sooner than another load.
                let same = differ.trailing_zeros() / 8;
                let word = select_unpredictable(differ as u32 == 0, high, low);
                return (4 + same, word >> (same % 4 * 8));
            }
        }
    }
    repeated_far(block, from, to)
}

/// [`repeated`] for 12 bytes or more, or near the end of `block`.
// Out of line, so that the loop for short copies, which are most, keeps its registers.
#[inline(never)]
fn repeated_far(block: &[u8], from: u32, to: u32) -> (u32, u64) {
    let bytes = &block[to as usize + 4..];
    let earlier = &block[from as usize + 4..][..bytes.len()];
    let mut same = 0;
    for (a, b) in earlier.as_chunks().0.iter().zip(bytes.as_chunks().0) {
        let differ = u64::from_le_bytes(*a) ^ u64::from_le_bytes(*b);
        if differ != 0 {
            same += differ.trailing_zeros() as usize / 8;
            return (4 + same as u32, padded(&bytes[same..]));
        }
        same += 8;
    }
    let last = earlier[same..].iter().zip(&bytes[same..]);
    same += last.take_while(|(a, b)| a == b).count();
    (4 + same as u32, padded(&bytes[same..]))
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
    if len > 64 {
        (len, out) = write_copies_of_64(offset, len, out)?;
    }
    // A tag's length is above its kind: less one with an offset of two bytes, and less four with
    // one of 11 bits, whose upper three are above the length.
    let both = (offset << 8) + (len << 2);
    let far = both - 2;
    if len >= 12 {
        return write_copy_of(far, 3, out);
    }
    // Numbers in no order repeat at any offset, so a branch on it would be mispredicted.
    let near = offset < 1 << 11;
    let element = select_unpredictable(near, both + (offset >> 8 << 5) - 15, far);
    write_copy_of(element, select_unpredictable(near, 2, 3), out)
}

/// Write all of `len` bytes, more than 64, but the last 4 to 64 as copies: how many are left.
#[cold]
#[inline(never)]
fn write_copies_of_64(
    offset: u32,
    mut len: u32,
    mut out: &mut [u8],
) -> Result<(u32, &mut [u8]), CompressError> {
    while len > 64 {
        // The last copy has 4 bytes too, the least that two bytes say.
        let part = (len - 4).min(64);
        out = write_copy_of(offset << 8 | (part - 1) << 2 | 2, 3, out)?;
        len -= part;
    }
    Ok((len, out))
}

/// Write the low `size` bytes of `element`, as four where there is room.
#[inline(always)]
fn write_copy_of(element: u32, size: usize, out: &mut [u8]) -> Written<'_> {
    match out.first_chunk_mut() {
        Some(room) => {
            *room = element.to_le_bytes();
            Ok(&mut out[size..])
        }
        None => write(&element.to_le_bytes()[..size], out),
    }
}

/// Write `block`'s bytes from `from` to `to`, one or more, as a literal: a short one by moving 16
/// bytes, where there are as many and room for them, since moving just its own would be a call.
#[inline(always)]
fn write_literal_before<'a>(block: &[u8], from: u32, to: u32, out: &'a mut [u8]) -> Written<'a> {
    let len = (to - from) as usize;
    if let (..=16, Some(bytes), Some([tag, room @ ..])) =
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
