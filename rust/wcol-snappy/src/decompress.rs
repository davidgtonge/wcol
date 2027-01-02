//! The decompressor: a block whole, or in pieces as they arrive.

use core::fmt;
use core::hint::select_unpredictable;

/// Why a block cannot be decompressed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DecompressError {
    /// The uncompressed length is a varint that no `u32` holds.
    Length,
    /// The uncompressed length is not the output's.
    OutputSize,
    /// An element copies from before the output's start, or goes past its end.
    Element,
    /// The block ends before the uncompressed length is reached.
    Truncated,
}

impl fmt::Display for DecompressError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Length => "the Snappy block's uncompressed length is not a 32-bit number",
            Self::OutputSize => "the output is not of the Snappy block's uncompressed length",
            Self::Element => "the Snappy block copies or writes outside its output",
            Self::Truncated => "the Snappy block ends too soon",
        })
    }
}

impl core::error::Error for DecompressError {}

/// Decompress a block, all of `input`, into all of `out`, whose length must be the block's
/// uncompressed length ([`decompressed_len`]). After an error `out` holds anything.
pub fn decompress(input: &[u8], out: &mut [u8]) -> Result<(), DecompressError> {
    let mut decoder = Decoder::default();
    decoder.feed(input, out)?;
    decoder.finish(out)
}

/// The uncompressed length that the block `input` starts with. Nothing else of the block is read,
/// so this may be up to `u32::MAX` whatever the block holds: bound it before allocating as much.
pub fn decompressed_len(mut input: &[u8]) -> Result<usize, DecompressError> {
    let len = Length::default().take(&mut input)?;
    len.ok_or(DecompressError::Truncated)
}

/// A block being decompressed from pieces of any size, in order: how far it is, with at most a few
/// bytes of an element that the last piece cut. The pieces and the output are the caller's.
///
/// Each block takes a new one, [`Decoder::default`]. After an error it is of no more use.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Decoder {
    stage: Stage,
    /// Bytes of the output written.
    written: usize,
}

/// Where a block is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    Length(Length),
    /// An element's tag.
    Tag,
    /// The bytes after `tag` that a copy or long literal needs: the little-endian `value` of those
    /// read, and the next one's shift.
    Extra {
        tag: u8,
        value: u32,
        shift: u32,
    },
    /// `left` bytes of a literal still to copy.
    Literal {
        left: usize,
    },
}

impl Default for Stage {
    fn default() -> Self {
        Self::Length(Length::default())
    }
}

/// A block's uncompressed length, a varint: its value so far, and the next byte's shift.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Length {
    value: u32,
    shift: u32,
}

impl Length {
    /// Take the length's bytes from `input`: `None` when it ends first.
    fn take(&mut self, input: &mut &[u8]) -> Result<Option<usize>, DecompressError> {
        while let Some((&byte, rest)) = input.split_first() {
            *input = rest;
            // Five bytes hold any `u32`; more would be silently dropped.
            if self.shift == 28 && byte > 0xf {
                return Err(DecompressError::Length);
            }
            self.value |= u32::from(byte & 0x7f) << self.shift;
            self.shift += 7;
            if byte < 0x80 {
                return Ok(Some(self.value as usize));
            }
        }
        Ok(None)
    }
}

impl Decoder {
    /// Decompress the block's next piece into `out`: the same buffer each time, of the block's
    /// uncompressed length, holding what earlier pieces wrote. Until the block ends, what is past
    /// that may be anything. Whatever the input holds, this panics only if `out` has another length
    /// than before, or if it is called again after an error.
    pub fn feed(&mut self, mut input: &[u8], out: &mut [u8]) -> Result<(), DecompressError> {
        loop {
            self.stage = match &mut self.stage {
                Stage::Length(length) => match length.take(&mut input)? {
                    None => return Ok(()),
                    Some(len) if len != out.len() => return Err(DecompressError::OutputSize),
                    Some(_) => Stage::Tag,
                },
                Stage::Tag => {
                    let (used, next) = elements(input, &mut self.written, out)?;
                    input = &input[used..];
                    // Anything left is an element whose header the piece cut.
                    match input.split_first() {
                        Some((&tag, rest)) if next == Stage::Tag => {
                            input = rest;
                            Stage::Extra {
                                tag,
                                value: 0,
                                shift: 0,
                            }
                        }
                        _ => {
                            self.stage = next;
                            return Ok(());
                        }
                    }
                }
                Stage::Extra { tag, value, shift } => {
                    while *shift < 8 * extra(*tag) as u32 {
                        let Some((&byte, rest)) = input.split_first() else {
                            return Ok(());
                        };
                        input = rest;
                        *value |= u32::from(byte) << *shift;
                        *shift += 8;
                    }
                    match element(*tag, *value, self.written, out)? {
                        Element::Literal(left) => Stage::Literal { left },
                        Element::Copied(len) => {
                            self.written += len;
                            Stage::Tag
                        }
                    }
                }
                Stage::Literal { left } => {
                    let n = (*left).min(input.len());
                    let (bytes, rest) = input.split_at(n);
                    out[self.written..self.written + n].copy_from_slice(bytes);
                    (self.written, input) = (self.written + n, rest);
                    *left -= n;
                    match *left {
                        0 => Stage::Tag,
                        _ => return Ok(()),
                    }
                }
            };
        }
    }

    /// Check that the block is whole: no element is cut, and every byte of `out` is written.
    pub fn finish(&self, out: &[u8]) -> Result<(), DecompressError> {
        let whole = self.stage == Stage::Tag && self.written == out.len();
        whole.then_some(()).ok_or(DecompressError::Truncated)
    }
}

/// Decompress the whole elements at the start of `input`, and what it holds of a literal after
/// them, straight from `input`: the bytes used, and the stage they end in. The common case,
/// kept free of the stages, which take the last few bytes of a piece.
fn elements(
    input: &[u8],
    written: &mut usize,
    out: &mut [u8],
) -> Result<(usize, Stage), DecompressError> {
    let (mut rest, mut pos) = (input, *written);
    let (mut stretch, mut was_apart) = (SHORT, false);
    let stage = loop {
        // Long texts that repeat little are mostly of elements that `quick` leaves, one after the
        // other or with one that it takes between them, which is no number.
        if !is_apart(rest) {
            let before = rest.len();
            if !was_apart {
                (rest, pos) = numbers(rest, pos, out);
            }
            let near = rest.len().min(stretch + SLOP);
            if near > SLOP {
                let (left, end) = quick(usize::from(rest[0]), &rest[1..near], pos, out);
                (rest, pos) = (&rest[near - left..], end);
                // Where the stretch ended within a number, the next round finds the one after it.
                if !is_apart(rest) {
                    (rest, pos) = numbers(rest, pos, out);
                }
            }
            stretch = match before - rest.len() > stretch + SLOP {
                true => SHORT,
                false => (2 * stretch).min(LONG),
            };
        }
        was_apart = is_apart(rest);
        // The element it stopped at, exactly. A tag and the four bytes after it, read at once,
        // whatever the element needs of them; the last few bytes of a piece are left to the
        // stages.
        let &[tag, b1, b2, b3, b4, ..] = rest else {
            break Stage::Tag;
        };
        let n = extra(tag);
        let value = u32::from_le_bytes([b1, b2, b3, b4]) & mask(n);
        rest = &rest[1 + n..];
        match element(tag, value, pos, out)? {
            Element::Literal(len) => {
                let n = len.min(rest.len());
                // A short one as 16 bytes where it can, as its own length would be a call.
                match (n, rest.first_chunk(), out[pos..].first_chunk_mut::<PIECE>()) {
                    (..=PIECE, Some(bytes), Some(room)) => *room = *bytes,
                    _ => out[pos..pos + n].copy_from_slice(&rest[..n]),
                }
                (pos, rest) = (pos + n, &rest[n..]);
                if n < len {
                    break Stage::Literal { left: len - n };
                }
            }
            Element::Copied(len) => pos += len,
        }
    };
    *written = pos;
    Ok((input.len() - rest.len(), stage))
}

/// Decompress elements in whole pieces, from `tag` and the bytes after it, `rest`, to `pos` in
/// `out` on: the bytes left, from the tag of the element it stops at, and where `out` is written
/// to. It stops near the end of either, and at an element to take exactly: a literal
/// whose length follows its tag, or near the output's start; a four-byte copy; a corrupt copy.
// Out of line, so that the code it would be inlined into cannot take its registers, and given
// only what its loop uses: x86-64 has just enough, and `pos` on the stack cost it 0.37
// instructions more per decompressed byte; the next tag there would hold up every element.
#[inline(never)]
fn quick(mut tag: usize, mut rest: &[u8], mut pos: usize, out: &mut [u8]) -> (usize, usize) {
    // With `SLOP` bytes of input after the tag and of output after `pos`, a literal the tag
    // holds, or a copy that does not overlap what it writes, however near, moves as a piece of
    // 32 bytes, and a second for an element longer than 32, from the input or the output before
    // `pos`. Each piece is read whole before it is written: what it reads past the element's
    // source it writes past its end (see `SLOP`). Neither which source, nor where the next tag
    // is, takes a branch: strings switch between literal and copy at about three
    // elements in five, which no predictor learns. A literal's offset, from the table, is its
    // pieces' length, so its unchosen source is in the output too. A piece of 64 for every
    // element is faster on arm64, but slower on x86-64, where it is four 16-byte loads and four
    // stores.
    //
    // Short elements wait for the chain from tag to tag, so it is kept short: the next tag's
    // place comes from this tag alone, not the table, and `rest` starts past the tag, so that
    // the place is an offset to load from, with no sum to wait for. The next tag is read before
    // the element moves, so that a branch mispredicted there does not hold it up.
    //
    // `last` is the last place with room, so that one comparison with it is the only check of `pos`
    // (`pos + SLOP` could overflow, which would take more).
    let Some(last) = out.len().checked_sub(SLOP) else {
        return (rest.len() + 1, pos);
    };
    while let Some(next) = rest.first_chunk::<SLOP>() {
        if pos > last {
            break;
        }
        let form = FAST[tag] as usize;
        let word = u32::from_le_bytes([next[0], next[1], next[2], next[3]]);
        let offset = form >> 8 | (word & MASKS[tag & 3]) as usize;
        let len = form & 0xff;
        let literal = tag & 3 == 0;
        let skip = select_unpredictable(literal, (tag >> 2) + 1, tag & 3);
        let next_tag = usize::from(next[skip]);
        // At `pos` or past it if the offset is 0 or reaches before the output's start.
        let from = pos.wrapping_sub(offset);
        if from >= pos {
            break;
        }
        if offset >= len {
            piece(out, pos, literal, next, from);
            if len > 32 {
                piece(out, pos + 32, literal, &next[32..], from + 32);
            }
        } else {
            copy_back(out, pos, offset, len);
        }
        (tag, rest, pos) = (next_tag, &rest[skip + 1..], pos + len);
    }
    (rest.len() + 1, pos)
}

/// Decompress a run of numbers from the tag that `rest` starts with, to `pos` in `out` on:
/// what is left, and where `out` is written to. A number is that of `offset` bytes before it
/// but for its low bytes, as most are in a column in no order: a literal of 1 to 4 bytes, then a
/// copy of the others, 8 bytes in all at most, from at least 8 back.
///
/// It takes the two elements in one step of the chain from tag to tag, as the word that holds
/// the literal's tag holds the copy's too; and it writes them as one word, which is what the
/// next number like it reads. But it finds each number by a branch, which strings would
/// mispredict, so it is only tried between stretches of [`quick`].
///
/// A number that is a copy alone, as one seen shortly before is, costs a mispredicted branch here,
/// but several if the run ends at it. So it is taken if the last was [`APART`] bytes ago or more;
/// where they are closer, [`quick`] is faster.
// Out of line, as `quick`.
#[inline(never)]
fn numbers<'a>(mut rest: &'a [u8], mut pos: usize, out: &mut [u8]) -> (&'a [u8], usize) {
    let mut last_alone = pos;
    while let Some(&head) = rest.first_chunk::<8>() {
        // No output is longer, and the compiler then sees that no sum below overflows, so that this
        // is the one check of `pos`.
        pos &= u32::MAX as usize;
        if pos + 8 > out.len() {
            break;
        }
        let word = u64::from_le_bytes(head);
        let tag = (word & 0xff) as u32;
        let (literal, past_tags, after) = if tag & 0xf3 == 0 {
            // Past the literal: its tag is four times its length less one, so twice it is that in
            // bits. The shift takes only the low 6 bits of `word` doubled, which saves masking it.
            let after = (word >> 16).wrapping_shr((word as u32) << 1);
            ((tag >> 2) + 1, (tag >> 2) as usize + 3, after)
        } else if pos - last_alone >= APART {
            last_alone = pos;
            (0, 1, word)
        } else {
            break;
        };
        let copy = (after & 0xff) as usize;
        let form = u32::from(TAGS[copy]);
        // 0 if it is not a copy, or is a four-byte one.
        let offset = (form & 0x700 | (after >> 8) as u32 & MASKS[copy & 3]) as usize;
        let len = literal + (form & 0xff);
        if len > 8 || offset < 8 || offset > pos {
            break;
        }
        let Some(&earlier) = out[pos - offset..].first_chunk::<8>() else {
            break;
        };
        let high = u64::MAX << (8 * literal);
        let number = word >> 8 & !high | u64::from_le_bytes(earlier) & high;
        out[pos..][..8].copy_from_slice(&number.to_le_bytes());
        // Two offsets, as the first is known sooner.
        (rest, pos) = (&rest[past_tags..][copy & 3..], pos + len as usize);
    }
    (rest, pos)
}

/// Bytes of output from one number of a run that is a copy alone to the next, at least.
const APART: usize = 64;

/// How much of the input [`quick`] takes before [`numbers`] is tried again: little after a run of
/// numbers, which a few other elements may only interrupt, and twice as much after each try that
/// finds none, up to so much that text pays nothing for them.
const SHORT: usize = 16;
const LONG: usize = 4096;

/// The bytes of the word after a tag that the fast loop takes as its offset: one or two for
/// a copy; none for a literal, and for a four-byte copy, which then fails the fast loop's test.
const MASKS: [u32; 4] = [0, 0xff, 0xffff, 0];

/// What each tag says to the fast loop: its length (bits 0 to 7), and an offset (from bit 8):
/// a one-byte copy's high bits, in place, and a short literal's pieces' length, 32 or 64
/// bytes, so that its unchosen source is in the output. A literal whose length follows its tag
/// has length 255 and offset 0, which fails the fast loop's test.
const FAST: [u32; 256] = {
    let mut fast = [0; 256];
    let mut i = 0;
    while i < 256 {
        let form = TAGS[i] as u32;
        let (len, base) = match (i & 3, form & 0xff) {
            (0, 0) => (0xff, 0),
            (0, len) if len <= 32 => (len, 32),
            (0, len) => (len, 64),
            (_, len) => (len, form & 0x700),
        };
        fast[i] = len | base << 8;
        i += 1;
    }
    fast
};

/// Whether `rest` starts with an element that [`quick`] leaves wherever it is: a literal whose
/// length follows its tag, or a four-byte copy.
#[inline(always)]
fn is_apart(rest: &[u8]) -> bool {
    rest.first()
        .is_some_and(|tag| matches!((tag & 3, tag >> 2), (3, _) | (0, 60..)))
}

/// The bytes after an element's tag: a long literal's length less one in 1 to 4, a copy's
/// offset in 1, 2 or 4.
#[inline(always)]
fn extra(tag: u8) -> usize {
    usize::from(TAGS[usize::from(tag)] >> 11)
}

/// What each tag says, so that one load, not a branch on its kind, finds an element's form:
/// its `extra` bytes (bits 11 to 13); a copy's length, or a literal's if the tag holds it, else
/// 0 (bits 0 to 7); and a copy's offset above its one extra byte (bits 8 to 10, in place).
const TAGS: [u16; 256] = {
    let mut tags = [0; 256];
    let mut i = 0;
    while i < 256 {
        let tag = i as u16;
        tags[i] = match tag & 3 {
            0 if tag >> 2 < 60 => (tag >> 2) + 1,
            0 => ((tag >> 2) - 59) << 11,
            1 => 1 << 11 | (tag >> 5) << 8 | ((tag >> 2 & 7) + 4),
            2 => 2 << 11 | ((tag >> 2) + 1),
            _ => 4 << 11 | ((tag >> 2) + 1),
        };
        i += 1;
    }
    tags
};

/// What an element does at `written` in the output.
enum Element {
    /// A literal of this many bytes, checked to fit, follows.
    Literal(usize),
    /// A copy of this many bytes of earlier output, done.
    Copied(usize),
}

/// The low `n` bytes of a little-endian word, `n` at most 4.
#[inline(always)]
fn mask(n: usize) -> u32 {
    ((1u64 << (8 * n)) - 1) as u32
}

/// One element, from its tag and `value`, the little-endian integer its `extra` bytes hold.
fn element(
    tag: u8,
    value: u32,
    written: usize,
    out: &mut [u8],
) -> Result<Element, DecompressError> {
    let room = out.len() - written;
    let form = usize::from(TAGS[usize::from(tag)]);
    if tag & 3 == 0 {
        // A four-byte length can reach `usize::MAX` on 32-bit targets.
        return match form & 0xff {
            0 => (value as usize).checked_add(1),
            len => Some(len),
        }
        .filter(|&len| len <= room)
        .map(Element::Literal)
        .ok_or(DecompressError::Element);
    }
    let (len, offset) = (form & 0xff, form & 0x700 | value as usize);
    if offset == 0 || offset > written || len > room {
        return Err(DecompressError::Element);
    }
    copy_back_exact(out, written, offset, len);
    Ok(Element::Copied(len))
}

/// Bytes of input after an element's tag, and of the output from where it starts, that let
/// [`quick`] move it in whole pieces, past its end: a literal the tag holds, or a copy that
/// does not overlap what it writes, in one or two pieces of 32 bytes, and a copy that does as
/// 64 bytes of its value over and over, or in pieces of 16 or 8, or its pattern doubled, which
/// write fewer than 16 bytes past it. Pieces of a fixed size are copies the compiler inlines,
/// where a copy of the element's own length is a call to `memmove`. The bytes past an element's
/// end are bytes of the output no element has written yet: the elements after it write them, and
/// nothing reads the output before it is whole.
const SLOP: usize = 80;

/// Pieces of an overlapping copy: of 16 or 8 bytes from at least that far back.
const PIECE: usize = 16;

/// 32 bytes at `to` in `out`: the first of `input` for a literal, else those at `from` in
/// `out`, read whole before they are written.
#[expect(clippy::unwrap_used, reason = "a slice of 32 bytes is an array of 32")]
#[inline(always)]
fn piece(out: &mut [u8], to: usize, literal: bool, input: &[u8], from: usize) {
    let input: &[u8; 32] = input[..32].try_into().unwrap();
    let earlier: &[u8; 32] = out[from..from + 32].try_into().unwrap();
    let bytes = *select_unpredictable(literal, input, earlier);
    out[to..to + 32].copy_from_slice(&bytes);
}

/// Copy `len` bytes, at most 64, from `offset` back in `out` to `pos`, `offset` less than
/// `len`, so that the copy overlaps what it writes and repeats the last `offset` bytes: a value
/// of 1, 2, 4 or 8 bytes written over and over; or in pieces of 16 or 8 from at least that far
/// back; or from nearer, its pattern doubled first. Within [`SLOP`] bytes of `out` from `pos`.
#[inline(always)]
fn copy_back(out: &mut [u8], pos: usize, offset: usize, len: usize) {
    let from = pos - offset;
    match offset {
        1 => repeat::<1>(out, pos),
        2 => repeat::<2>(out, pos),
        4 => repeat::<4>(out, pos),
        8 => repeat::<8>(out, pos),
        PIECE.. => forward::<PIECE>(out, pos, from, len),
        9.. => forward::<{ PIECE / 2 }>(out, pos, from, len),
        _ => expand(out, pos, from, len),
    }
}

/// The `N` bytes before `pos` in `out`, over and over in the 64 from it: what a column of
/// numbers in runs is made of. Whatever the copy's length, it takes no branch, and it waits for
/// nothing it has just written.
#[inline(always)]
fn repeat<const N: usize>(out: &mut [u8], pos: usize) {
    if let Some(&value) = out[..pos].last_chunk::<N>() {
        for bytes in out[pos..pos + 64].chunks_exact_mut(N) {
            bytes.copy_from_slice(&value);
        }
    }
}

/// Copy `len` bytes from `from` to `pos` in whole pieces of `N`, forward, `from` at least `N`
/// back. Each piece is read from bytes already written, earlier pieces included: a byte at a
/// time, as an overlap repeats.
#[inline(always)]
fn forward<const N: usize>(out: &mut [u8], pos: usize, from: usize, len: usize) {
    let mut at = 0;
    while at < len {
        out.copy_within(from + at..from + at + N, pos + at);
        at += N;
    }
}

/// A copy from fewer than 8 bytes back: its pattern doubled, 8 bytes at a time, until it is
/// at least 8 long, then copied forward in pieces of 8. Writes fewer than `PIECE` bytes past
/// the copy's end.
// Out of line, as `copy_back_exact`: rare, and the element loop stays small.
#[inline(never)]
fn expand(out: &mut [u8], pos: usize, from: usize, len: usize) {
    let (end, mut to) = (pos + len, pos);
    // `to - from` is always a multiple of the offset, and only its first `to - from` bytes of
    // each 8 copied are the pattern.
    while to - from < 8 {
        out.copy_within(from..from + 8, to);
        to += to - from;
    }
    forward::<8>(out, to, from, end.saturating_sub(to));
}

/// `copy_back` near the output's end, in `out` from `pos` on: a short one as 16 bytes where there
/// are as many, since its own length would be a call; else exactly. One byte is a fill, and longer
/// patterns are copied a whole period at a time, each from the same source.
#[inline(never)]
fn copy_back_exact(out: &mut [u8], pos: usize, offset: usize, len: usize) {
    let from = pos - offset;
    if offset >= PIECE / 2 && len <= PIECE && out.len() - pos >= PIECE {
        forward::<{ PIECE / 2 }>(out, pos, from, PIECE);
    } else if offset >= len {
        out.copy_within(from..from + len, pos);
    } else if offset == 1 {
        let byte = out[from];
        out[pos..pos + len].fill(byte);
    } else {
        let mut done = 0;
        while done < len {
            let n = offset.min(len - done);
            out.copy_within(from..from + n, pos + done);
            done += n;
        }
    }
}
