//! Page compression: the codecs the scanner decodes, and decompression into the caller's page
//! buffer.
//!
//! A page's stored bytes may arrive in pieces of any size, as reads complete:
//! [`Decompressor::feed`] takes each in turn, keeping between pieces only a few bytes of an
//! element or header the piece cut. No compressed page is ever held whole.
//!
//! [`Codec`] holds only codecs the scanner decodes in some build, so a footer describes a gzip
//! or ZSTD chunk whatever the build, and a planner without their decoders can size its scan.
//! Every other codec is rejected where its code is read. gzip decodes only with the `gzip`
//! feature, and ZSTD only with `zstd`: without it, [`Codec::decodes`] is false, and a scan of
//! such a chunk is refused when it starts, so it never reaches a [`Decompressor`].

use std::hint::select_unpredictable;

use crate::bytes::le;
use crate::{Error, Malformed};

#[cfg(feature = "gzip")]
mod gzip;
#[cfg(feature = "zstd")]
mod zstd;

/// A column chunk's compression.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Codec {
    Uncompressed,
    Snappy,
    Gzip,
    Zstd,
}

impl Codec {
    /// `None` for a code the scanner decodes in no build: LZO (3), BROTLI (4), LZ4 (5), LZ4_RAW
    /// (7), or none at all.
    pub fn from_code(code: i32) -> Option<Self> {
        match code {
            0 => Some(Self::Uncompressed),
            1 => Some(Self::Snappy),
            2 => Some(Self::Gzip),
            6 => Some(Self::Zstd),
            _ => None,
        }
    }

    /// Its Thrift code.
    pub fn code(self) -> i32 {
        match self {
            Self::Uncompressed => 0,
            Self::Snappy => 1,
            Self::Gzip => 2,
            Self::Zstd => 6,
        }
    }

    /// The most bytes `compressed` bytes of a page can decompress to, or `None` if no useful
    /// bound is known. Snappy's densest element is a copy of 64 bytes in 3; deflate's matches
    /// expand over a thousand times, and ZSTD's blocks of repeats more, so a bound would be no
    /// use.
    pub fn most_decompressed(self, compressed: u64) -> Option<u64> {
        match self {
            Self::Uncompressed => Some(compressed),
            Self::Snappy => Some(compressed.saturating_mul(64).div_ceil(3)),
            Self::Gzip | Self::Zstd => None,
        }
    }

    /// Whether this build decodes it: gzip only with the `gzip` feature, ZSTD with `zstd`.
    pub fn decodes(self) -> bool {
        match self {
            Self::Uncompressed | Self::Snappy => true,
            Self::Gzip => cfg!(feature = "gzip"),
            Self::Zstd => cfg!(feature = "zstd"),
        }
    }
}

/// A ZSTD stream's state, allocated once for a scan with ZSTD chunks: libzstd's decompression
/// context (95,968 bytes in libzstd 1.6.0, 95,808 on wasm32) and one block of input (128 KiB),
/// where a block cut between pieces is gathered, with room for the context to grow in later
/// versions. A test checks that libzstd needs no more.
pub const ZSTD_STREAM_BYTES: usize = 232 << 10;

/// A page being decompressed from its stored bytes, given in pieces of any size, in order:
/// what it keeps between pieces, and, with the `gzip` feature, the gzip decoder's tables
/// (10.5 KB), held by value so that decompressing never allocates; with `zstd`, for a scan of
/// ZSTD chunks, a ZSTD stream ([`ZSTD_STREAM_BYTES`]), allocated when it is made. One page at a
/// time. The default decompresses every codec but ZSTD.
#[derive(Default)]
pub struct Decompressor {
    #[cfg(feature = "gzip")]
    inflate: miniz_oxide::inflate::core::DecompressorOxide,
    #[cfg(feature = "zstd")]
    zstd: Option<zstd::Stream>,
    stage: Stage,
    /// Bytes of the page written.
    written: usize,
    held: Held,
}

/// Where decompression is in its page.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Stage {
    /// No page started.
    #[default]
    Idle,
    Copy,
    Snappy(Snappy),
    #[cfg(feature = "gzip")]
    Gzip(gzip::Stage),
    #[cfg(feature = "zstd")]
    Zstd(zstd::Frame),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Snappy {
    /// The block's uncompressed length, a varint: its value so far, and the next byte's shift.
    Length {
        value: u64,
        shift: u32,
    },
    /// An element's tag, then the bytes after it that a copy or long literal needs.
    Tag,
    Extra {
        tag: u8,
    },
    /// `left` bytes of a literal still to copy.
    Literal {
        left: usize,
    },
}

/// The bytes of a short header (a Snappy element's, or gzip's) cut by the end of a piece.
#[derive(Clone, Copy, Debug, Default)]
struct Held {
    bytes: [u8; 10],
    len: usize,
}

impl Decompressor {
    /// The bytes [`Self::new`] allocates for chunks of `codecs`: a ZSTD stream's if they include
    /// ZSTD, and none otherwise.
    pub fn bytes_for(codecs: impl IntoIterator<Item = Codec>) -> usize {
        match codecs.into_iter().any(|codec| codec == Codec::Zstd) {
            true => ZSTD_STREAM_BYTES,
            false => 0,
        }
    }

    /// One for chunks of `codecs`, which this build decodes ([`Codec::decodes`]), allocating
    /// exactly [`Self::bytes_for`] them.
    pub fn new(codecs: impl IntoIterator<Item = Codec>) -> Result<Self, Error> {
        let stream = Self::bytes_for(codecs) > 0;
        assert!(
            cfg!(feature = "zstd") || !stream,
            "a scan refuses ZSTD chunks without the zstd feature"
        );
        Ok(Self {
            #[cfg(feature = "zstd")]
            zstd: stream.then(zstd::Stream::new).transpose()?,
            ..Self::default()
        })
    }

    /// Begin a page of `codec`. Panics if this build does not decode it ([`Codec::decodes`]), or
    /// if it is ZSTD and this decompressor was not made for it.
    pub fn start(&mut self, codec: Codec) {
        self.stage = match codec {
            Codec::Uncompressed => Stage::Copy,
            Codec::Snappy => Stage::Snappy(Snappy::Length { value: 0, shift: 0 }),
            #[cfg(feature = "gzip")]
            Codec::Gzip => Stage::Gzip(gzip::Stage::Header),
            #[cfg(not(feature = "gzip"))]
            Codec::Gzip => unreachable!("a scan refuses gzip chunks without the gzip feature"),
            #[cfg(feature = "zstd")]
            Codec::Zstd => {
                let stream = self.zstd.as_mut();
                stream.expect("a decompressor for ZSTD chunks").start();
                Stage::Zstd(zstd::Frame::Open)
            }
            #[cfg(not(feature = "zstd"))]
            Codec::Zstd => unreachable!("a scan refuses ZSTD chunks without the zstd feature"),
        };
        self.written = 0;
        self.held.len = 0;
    }

    /// Decompress the next piece of the page's stored bytes into `out`: the whole page, the
    /// header's uncompressed size, holding what earlier pieces wrote. Bytes past the page's
    /// end are an error.
    pub fn feed(&mut self, input: &[u8], out: &mut [u8]) -> Result<(), Malformed> {
        let (held, written) = (&mut self.held, &mut self.written);
        match &mut self.stage {
            Stage::Idle => unreachable!("a page is started before it is fed"),
            Stage::Copy => {
                let end = *written + input.len();
                let page = out.get_mut(*written..end).ok_or(Malformed::PageSize)?;
                page.copy_from_slice(input);
                *written = end;
                Ok(())
            }
            Stage::Snappy(stage) => snappy(stage, held, written, input, out),
            #[cfg(feature = "gzip")]
            Stage::Gzip(stage) => gzip::feed(stage, &mut self.inflate, held, written, input, out),
            #[cfg(feature = "zstd")]
            Stage::Zstd(frame) => {
                let stream = self.zstd.as_mut().expect("a page of ZSTD started");
                stream.feed(frame, written, input, out)
            }
        }
    }

    /// Check the page is whole: every byte of it written and, for gzip, its trailer read; for
    /// ZSTD, its last frame ended, having filled it.
    pub fn finish(&mut self, out: &[u8]) -> Result<(), Malformed> {
        let whole = match std::mem::take(&mut self.stage) {
            Stage::Idle => unreachable!("a page is started before it is finished"),
            Stage::Copy | Stage::Snappy(Snappy::Tag) => self.written == out.len(),
            Stage::Snappy(_) => false,
            #[cfg(feature = "gzip")]
            Stage::Gzip(stage) => stage == gzip::Stage::End,
            #[cfg(feature = "zstd")]
            Stage::Zstd(zstd::Frame::Ended) if self.written != out.len() => {
                return Err(Malformed::PageSize)
            }
            #[cfg(feature = "zstd")]
            Stage::Zstd(frame) => frame == zstd::Frame::Ended,
        };
        whole.then_some(()).ok_or(Malformed::Truncated)
    }

    /// Decompress a page's stored bytes, all of `input`, into all of `out`.
    pub fn decompress(
        &mut self,
        codec: Codec,
        input: &[u8],
        out: &mut [u8],
    ) -> Result<(), Malformed> {
        self.start(codec);
        self.feed(input, out)?;
        self.finish(out)
    }
}

/// The next `n` bytes, at most 10, from `input` after any held from earlier pieces; `None`,
/// holding them, when `input` ends first.
fn gather(held: &mut Held, input: &mut &[u8], n: usize) -> Option<[u8; 10]> {
    let mut bytes = [0; 10];
    if held.len == 0 {
        if let Some((first, rest)) = input.split_at_checked(n) {
            bytes[..n].copy_from_slice(first);
            *input = rest;
            return Some(bytes);
        }
    }
    let k = (n - held.len).min(input.len());
    held.bytes[held.len..held.len + k].copy_from_slice(&input[..k]);
    (held.len, *input) = (held.len + k, &input[k..]);
    if held.len < n {
        return None;
    }
    held.len = 0;
    Some(held.bytes)
}

/// Take what `input` holds of a raw Snappy block (the uncompressed length as a varint, then
/// literal and copy elements) into `out` after its first `*written` bytes.
fn snappy(
    stage: &mut Snappy,
    held: &mut Held,
    written: &mut usize,
    mut input: &[u8],
    out: &mut [u8],
) -> Result<(), Malformed> {
    loop {
        *stage = match *stage {
            Snappy::Length { value, shift } => {
                let Some((&byte, rest)) = input.split_first() else {
                    return Ok(());
                };
                input = rest;
                // Five bytes hold any `u32`; more would be silently dropped.
                if shift == 28 && byte > 0xf {
                    return Err(Malformed::Varint);
                }
                let value = value | u64::from(byte & 0x7f) << shift;
                match byte & 0x80 {
                    0 if value != out.len() as u64 => return Err(Malformed::PageSize),
                    0 => Snappy::Tag,
                    _ => Snappy::Length {
                        value,
                        shift: shift + 7,
                    },
                }
            }
            Snappy::Tag => {
                let (used, next) = elements(input, written, out)?;
                input = &input[used..];
                // Anything left is an element whose header the piece cut.
                match input.split_first() {
                    Some((&tag, rest)) if next == Snappy::Tag => {
                        input = rest;
                        Snappy::Extra { tag }
                    }
                    _ => {
                        *stage = next;
                        return Ok(());
                    }
                }
            }
            Snappy::Extra { tag } => {
                let n = extra(tag);
                let Some(bytes) = gather(held, &mut input, n) else {
                    return Ok(());
                };
                match element(tag, le(&bytes[..n]), *written, out)? {
                    Element::Literal(left) => Snappy::Literal { left },
                    Element::Copied(len) => {
                        *written += len;
                        Snappy::Tag
                    }
                }
            }
            Snappy::Literal { left } => {
                let n = left.min(input.len());
                let (bytes, rest) = input.split_at(n);
                out[*written..*written + n].copy_from_slice(bytes);
                (*written, input) = (*written + n, rest);
                match left - n {
                    0 => Snappy::Tag,
                    left => {
                        *stage = Snappy::Literal { left };
                        return Ok(());
                    }
                }
            }
        };
    }
}

/// Decompress the whole elements at the start of `input`, and what it holds of a literal after
/// them, straight from `input`: the bytes used, and the stage they end in. The common case,
/// kept free of the stages, which take the last few bytes of a piece.
// Out of line, once a piece, so that the scanner's step it would be inlined into cannot take
// its registers: on x86-64, a ZSTD arm in `feed` put `pos` on the stack, at 0.37 instructions
// more per decompressed byte.
#[inline(never)]
fn elements(
    input: &[u8],
    written: &mut usize,
    out: &mut [u8],
) -> Result<(usize, Snappy), Malformed> {
    let (mut rest, mut pos) = (input, *written);
    // With `SLOP` bytes of input after the tag and of page after `pos`, a literal the tag
    // holds, or a copy that does not overlap what it writes, however near, moves as a piece of
    // 32 bytes, and a second for an element longer than 32, from the input or the page before
    // `pos`. Each piece is read whole before it is written: what it reads past the element's
    // source it writes past its end (see `SLOP`). Neither which source, nor where the next tag
    // is, takes a branch: hits' string pages switch between literal and copy at about three
    // elements in five, which no predictor learns. A literal's offset, from the table, is its
    // pieces' length, so its unchosen source is in the page too; the next tag's place comes
    // from the tag alone, not the table, to keep the chain from tag to tag short. A piece of 64
    // for every element is faster on arm64, but slower on x86-64, where it is four 16-byte
    // loads and four stores.
    while rest.len() > SLOP {
        if out[pos..].len() < SLOP {
            break;
        }
        let tag = rest[0];
        let t = usize::from(tag);
        let form = FAST[t] as usize;
        let word = u32::from_le_bytes([rest[1], rest[2], rest[3], rest[4]]);
        let offset = form >> 8 | (word & MASKS[t & 3]) as usize;
        let len = form & 0xff;
        let literal = tag & 3 == 0;
        // The table gives a literal whose length follows its tag 0 for both length and offset.
        if offset >= len && offset != 0 && offset <= pos {
            let from = pos - offset;
            piece(out, pos, literal, &rest[1..], from);
            if len > 32 {
                piece(out, pos + 32, literal, &rest[33..], from + 32);
            }
        } else if literal || offset == 0 {
            // Exactly: a literal whose length follows its tag, or near the page's start; a
            // four-byte copy, whose offset the fast loop does not take; or a copy of offset 0.
            let n = extra(tag);
            let len = match element(tag, word & mask(n), pos, out)? {
                Element::Literal(len) => {
                    let Some(bytes) = rest.get(1 + n..1 + n + len) else {
                        break;
                    };
                    out[pos..pos + len].copy_from_slice(bytes);
                    rest = &rest[len..];
                    len
                }
                Element::Copied(len) => len,
            };
            (pos, rest) = (pos + len, &rest[1 + n..]);
            continue;
        } else if offset > pos {
            return Err(Malformed::Snappy);
        } else {
            copy_back(out, pos, offset, len);
        }
        let skip = select_unpredictable(literal, (t >> 2) + 2, (t & 3) + 1);
        (pos, rest) = (pos + len, &rest[skip..]);
    }
    // Nearer either end, exactly. A tag and the four bytes after it, read at once, whatever
    // the element needs of them; the last few bytes of a piece are left to the stages.
    let mut next = Snappy::Tag;
    while let &[tag, b1, b2, b3, b4, ..] = rest {
        let n = extra(tag);
        let value = u32::from_le_bytes([b1, b2, b3, b4]) & mask(n);
        rest = &rest[1 + n..];
        match element(tag, value, pos, out)? {
            Element::Literal(len) => {
                let n = len.min(rest.len());
                out[pos..pos + n].copy_from_slice(&rest[..n]);
                (pos, rest) = (pos + n, &rest[n..]);
                if n < len {
                    next = Snappy::Literal { left: len - n };
                    break;
                }
            }
            Element::Copied(len) => pos += len,
        }
    }
    *written = pos;
    Ok((input.len() - rest.len(), next))
}

/// The bytes of the word after a tag that the fast loop takes as its offset: one or two for
/// a copy; none for a literal, and for a four-byte copy, which then fails the fast loop's test.
const MASKS: [u32; 4] = [0, 0xff, 0xffff, 0];

/// What each tag says to the fast loop: its length (bits 0 to 7; 0 for a literal whose length
/// follows), and an offset (from bit 8): a one-byte copy's high bits, in place, and a short
/// literal's pieces' length, 32 or 64 bytes, so that its unchosen source is in the page.
const FAST: [u32; 256] = {
    let mut fast = [0; 256];
    let mut i = 0;
    while i < 256 {
        let form = TAGS[i] as u32;
        let len = form & 0xff;
        let base = match i & 3 {
            0 if len == 0 => 0,
            0 if len <= 32 => 32,
            0 => 64,
            _ => form & 0x700,
        };
        fast[i] = len | base << 8;
        i += 1;
    }
    fast
};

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

/// What an element does at `written` in the page.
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
// Inlined into the element loop: out of line, the hits subset's Snappy pages take 17% longer.
#[inline(always)]
fn element(tag: u8, value: u32, written: usize, out: &mut [u8]) -> Result<Element, Malformed> {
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
        .ok_or(Malformed::Snappy);
    }
    let (len, offset) = (form & 0xff, form & 0x700 | value as usize);
    if offset == 0 || offset > written || len > room {
        return Err(Malformed::Snappy);
    }
    copy_back_exact(out, written, offset, len);
    Ok(Element::Copied(len))
}

/// Bytes of input after an element's tag, and of the page from where it starts, that let
/// [`elements`] move it in whole pieces, past its end: a literal the tag holds, or a copy that
/// does not overlap what it writes, in one or two pieces of 32 bytes, and a copy that does in
/// pieces of 16 or 8, or its pattern doubled, which write fewer than 16 bytes past it. Pieces
/// of a fixed size are copies the compiler inlines, where a copy of the element's own length is
/// a call to `memmove`. The bytes past an element's end are bytes of the page no element has
/// written yet: the elements after it write them, and nothing reads a page before it is whole.
const SLOP: usize = 80;

/// Pieces of an overlapping copy: of 16 or 8 bytes from at least that far back.
const PIECE: usize = 16;

/// 32 bytes at `to` in `out`: the first of `input` for a literal, else those at `from` in
/// `out`, read whole before they are written.
#[inline(always)]
fn piece(out: &mut [u8], to: usize, literal: bool, input: &[u8], from: usize) {
    let input: &[u8; 32] = input[..32].try_into().unwrap();
    let page: &[u8; 32] = out[from..][..32].try_into().unwrap();
    let bytes = *select_unpredictable(literal, input, page);
    out[to..][..32].copy_from_slice(&bytes);
}

/// Copy `len` bytes, at most 64, from `offset` back in `out` to `pos`, `offset` less than
/// `len`, so that the copy overlaps what it writes and repeats the last `offset` bytes: in
/// pieces of 16 or 8 from at least that far back, or from nearer, its pattern doubled first,
/// within [`SLOP`] bytes of the page from `pos`.
#[inline(always)]
fn copy_back(out: &mut [u8], pos: usize, offset: usize, len: usize) {
    let from = pos - offset;
    if offset >= PIECE {
        forward::<PIECE>(out, pos, from, len);
    } else if offset >= PIECE / 2 {
        forward::<{ PIECE / 2 }>(out, pos, from, len);
    } else {
        expand(out, pos, from, len);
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

/// `copy_back` exactly, near the page's end: one byte is a fill, and longer patterns are
/// copied a whole period at a time, each from the same source.
#[inline(never)]
fn copy_back_exact(out: &mut [u8], pos: usize, offset: usize, len: usize) {
    let from = pos - offset;
    if offset >= len {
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

#[cfg(test)]
mod tests {
    use super::*;

    /// A Snappy block of `len` uncompressed bytes made of `elements`.
    fn block(len: usize, elements: &[Vec<u8>]) -> Vec<u8> {
        let mut out = Vec::new();
        let mut v = len as u64;
        while v >= 0x80 {
            out.push(v as u8 | 0x80);
            v >>= 7;
        }
        out.push(v as u8);
        out.extend(elements.concat());
        out
    }

    /// A literal element, using the tag for up to 60 bytes and `extra` length bytes past it.
    fn literal(bytes: &[u8], extra: usize) -> Vec<u8> {
        let n = bytes.len() - 1;
        let mut out = match extra {
            0 => vec![(n as u8) << 2],
            k => {
                let mut t = vec![((59 + k) as u8) << 2];
                t.extend(&(n as u32).to_le_bytes()[..k]);
                t
            }
        };
        out.extend(bytes);
        out
    }

    /// A copy element with a 1-, 2- or 4-byte offset.
    fn copy(len: usize, offset: usize, width: usize) -> Vec<u8> {
        match width {
            1 => vec![
                (((offset >> 8) as u8) << 5) | (((len - 4) as u8) << 2) | 1,
                offset as u8,
            ],
            2 => [
                vec![(((len - 1) as u8) << 2) | 2],
                (offset as u16).to_le_bytes().to_vec(),
            ]
            .concat(),
            _ => [
                vec![(((len - 1) as u8) << 2) | 3],
                (offset as u32).to_le_bytes().to_vec(),
            ]
            .concat(),
        }
    }

    /// What a copy produces, a byte at a time.
    fn reference(out: &mut Vec<u8>, len: usize, offset: usize) {
        for _ in 0..len {
            out.push(out[out.len() - offset]);
        }
    }

    #[test]
    fn literals_of_every_length_form_decompress() {
        let data: Vec<u8> = (0..300u32).map(|i| (i * 7) as u8).collect();
        for (n, extra) in [(1, 0), (60, 0), (61, 1), (256, 2), (300, 3), (300, 4)] {
            let input = block(n, &[literal(&data[..n], extra)]);
            let mut out = vec![0; n];
            assert_eq!(
                Decompressor::default().decompress(Codec::Snappy, &input, &mut out),
                Ok(()),
                "{n}, {extra}"
            );
            assert_eq!(out, &data[..n]);
        }
    }

    #[test]
    fn copies_repeat_earlier_output_with_any_overlap() {
        let seed = b"abcdefghij".to_vec();
        for width in [1, 2, 4] {
            for (len, offset) in [
                (4, 10),
                (11, 10),
                (4, 1),
                (64, 1),
                (9, 2),
                (12, 3),
                (40, 7),
                (8, 8),
            ] {
                if width == 1 && !(4..=11).contains(&len) {
                    continue;
                }
                let input = block(10 + len, &[literal(&seed, 0), copy(len, offset, width)]);
                let mut want = seed.clone();
                reference(&mut want, len, offset);
                let mut out = vec![0; want.len()];
                assert_eq!(
                    Decompressor::default().decompress(Codec::Snappy, &input, &mut out),
                    Ok(())
                );
                assert_eq!(out, want, "len {len}, offset {offset}, width {width}");
            }
        }
    }

    /// A short literal or copy is moved a whole piece at a time only where the piece stays
    /// within the page: pages of every length up to 40 ending in each. One-byte literals
    /// leave more input than output, all the way to the page's end.
    #[test]
    fn pieces_never_run_past_the_page() {
        let data: Vec<u8> = (0..64u32).map(|i| (i * 13 + 1) as u8).collect();
        for n in 1..=40 {
            let ones: Vec<Vec<u8>> = data[..n].iter().map(|&b| literal(&[b], 0)).collect();
            let mut out = vec![0; n];
            assert_eq!(
                Decompressor::default().decompress(Codec::Snappy, &block(n, &ones), &mut out),
                Ok(()),
                "{n} one-byte literals"
            );
            assert_eq!(out, &data[..n], "{n} one-byte literals");
            let len = n + 3;
            let input = block(20 + len, &[literal(&data[..20], 0), copy(len, 20, 2)]);
            let mut want = data[..20].to_vec();
            reference(&mut want, len, 20);
            let mut out = vec![0; want.len()];
            assert_eq!(
                Decompressor::default().decompress(Codec::Snappy, &input, &mut out),
                Ok(()),
                "a copy of {len}"
            );
            assert_eq!(out, want, "a copy of {len}");
        }
    }

    /// Every way a copy moves (one or two pieces of 32, pieces of 16 or 8, a pattern doubled,
    /// exactly) for every offset up to 64 and every length, each meeting the page's end: 0 to
    /// 80 one-byte literals after it. These leave more input than page, so from 39 on the copy
    /// has the input to move in pieces, and only the page's end decides.
    #[test]
    fn copies_of_every_offset_and_length_meet_the_page_end() {
        let data: Vec<u8> = (0..80u32).map(|i| (i * 13 + 1) as u8).collect();
        for offset in 1..=64 {
            for len in 1..=64 {
                for after in 0..=80 {
                    let mut want = data[..64].to_vec();
                    reference(&mut want, len, offset);
                    want.extend(&data[..after]);
                    let mut elements = vec![literal(&data[..64], 1), copy(len, offset, 2)];
                    elements.extend(data[..after].iter().map(|&b| literal(&[b], 0)));
                    let mut out = vec![0; want.len()];
                    assert_eq!(
                        Decompressor::default().decompress(
                            Codec::Snappy,
                            &block(want.len(), &elements),
                            &mut out
                        ),
                        Ok(()),
                        "offset {offset}, len {len}, {after} after"
                    );
                    assert_eq!(out, want, "offset {offset}, len {len}, {after} after");
                }
            }
        }
    }

    /// With room for whole pieces before the page's end and the input's, every literal of up to
    /// 64 bytes and every copy of every length up to 64 from every offset up to 80, in each
    /// width, moves as a byte at a time would: copies that overlap what they write and copies
    /// that do not, either side of a piece's 32 bytes; the page whole, and fed in pieces.
    #[test]
    fn elements_with_room_move_in_pieces() {
        let data: Vec<u8> = (0..256u32).map(|i| (i * 13 + 1) as u8).collect();
        let (mut elements, mut want) = (vec![literal(&data[..200], 1)], data[..200].to_vec());
        for len in 1..=64 {
            elements.push(literal(&data[..len], usize::from(len > 60)));
            want.extend(&data[..len]);
            for offset in 1..=80 {
                for width in [1, 2, 4] {
                    if width == 1 && !(4..=11).contains(&len) {
                        continue;
                    }
                    elements.push(copy(len, offset, width));
                    reference(&mut want, len, offset);
                }
            }
        }
        // Room after the last copy.
        elements.push(literal(&data[..100], 1));
        want.extend(&data[..100]);
        let input = block(want.len(), &elements);
        let mut out = vec![0; want.len()];
        assert_eq!(
            Decompressor::default().decompress(Codec::Snappy, &input, &mut out),
            Ok(())
        );
        assert_eq!(out, want);
        for step in [1, 97, 4093] {
            let cuts: Vec<usize> = (step..input.len()).step_by(step).collect();
            let got = in_pieces(Codec::Snappy, &input, &cuts, want.len());
            assert_eq!(got.as_ref(), Ok(&want), "pieces of {step}");
        }
    }

    /// A Snappy block of `size` bytes decoded a byte at a time, as the format says; `None` if it
    /// is corrupt or of another size.
    fn decode_slowly(input: &[u8], size: usize) -> Option<Vec<u8>> {
        let mut input = input.iter().copied();
        let (mut declared, mut shift) = (0u64, 0);
        loop {
            let byte = input.next()?;
            if shift == 28 && byte > 0xf {
                return None;
            }
            declared |= u64::from(byte & 0x7f) << shift;
            shift += 7;
            if byte < 0x80 {
                break;
            }
        }
        let mut out = Vec::new();
        let mut le =
            |n: usize| (0..n).try_fold(0, |v, k| Some(v | usize::from(input.next()?) << (8 * k)));
        while let Some(tag) = le(1) {
            let (len, offset) = match tag & 3 {
                0 if tag >> 2 < 60 => (1 + (tag >> 2), 0),
                0 => (1 + le((tag >> 2) - 59)?, 0),
                1 => (4 + (tag >> 2 & 7), (tag >> 5) << 8 | le(1)?),
                2 => (1 + (tag >> 2), le(2)?),
                _ => (1 + (tag >> 2), le(4)?),
            };
            if out.len() + len > size {
                return None;
            }
            if tag & 3 == 0 {
                for _ in 0..len {
                    out.push(le(1)? as u8);
                }
            } else if offset == 0 || offset > out.len() {
                return None;
            } else {
                reference(&mut out, len, offset);
            }
        }
        (declared == size as u64 && out.len() == size).then_some(out)
    }

    /// Random pages of literals in every form and copies in every width, near and far, short and
    /// long, overlapping what they write or not, decompress as a byte at a time would: whole,
    /// into a page holding other bytes, and fed in random pieces. With a few bytes changed at
    /// random, each is rejected exactly when it is corrupt, and decompresses as a byte at a time
    /// would otherwise.
    #[test]
    fn random_pages_decompress_as_a_byte_at_a_time() {
        let mut rng = crate::testing::Rng(0x2545_f491_4f6c_dd1d);
        let mut below = |n: usize| rng.below(n as u64) as usize;
        for _ in 0..500 {
            let size = 1 + below(3000);
            let (mut elements, mut want) = (Vec::new(), Vec::new());
            while want.len() < size {
                if want.is_empty() || below(3) == 0 {
                    let longest = [16, 64, 300][below(3)];
                    let len = 1 + below(longest);
                    let bytes: Vec<u8> = (0..len).map(|_| below(256) as u8).collect();
                    let least = [0, 1, 2][usize::from(len > 60) + usize::from(len > 256)];
                    elements.push(literal(&bytes, least + below(5 - least)));
                    want.extend(bytes);
                } else {
                    let width = [1, 2, 4][below(3)];
                    let len = if width == 1 {
                        4 + below(8)
                    } else {
                        1 + below(64)
                    };
                    let farthest = [8, 40, 70, 2047][below(4)];
                    let offset = 1 + below(farthest.min(want.len()));
                    elements.push(copy(len, offset, width));
                    reference(&mut want, len, offset);
                }
            }
            let mut input = block(want.len(), &elements);
            let mut out = vec![0xa5; want.len()];
            let got = Decompressor::default().decompress(Codec::Snappy, &input, &mut out);
            assert_eq!((got, &out), (Ok(()), &want));
            let mut cuts: Vec<usize> = (0..4).map(|_| below(input.len())).collect();
            cuts.sort_unstable();
            assert_eq!(
                in_pieces(Codec::Snappy, &input, &cuts, want.len()).as_ref(),
                Ok(&want)
            );
            for _ in 0..1 + below(3) {
                let at = below(input.len());
                input[at] = below(256) as u8;
            }
            let slowly = decode_slowly(&input, want.len());
            let got = Decompressor::default().decompress(Codec::Snappy, &input, &mut out);
            assert_eq!(got.ok().map(|()| &out), slowly.as_ref());
            let got = in_pieces(Codec::Snappy, &input, &cuts, want.len());
            assert_eq!(got.ok(), slowly);
        }
    }

    /// Copies from before the page or of offset 0, and a literal longer than the page, are
    /// errors with room for whole pieces too.
    #[test]
    fn corrupt_elements_with_room_are_rejected() {
        let tail = literal(&[1; 100], 1);
        for (seed, element, why) in [
            (100, copy(4, 0, 2), "offset 0"),
            (100, copy(4, 101, 2), "offset before the start"),
            (100, copy(40, 101, 4), "a long copy before the start"),
            (20, copy(40, 21, 2), "an overlapping copy before the start"),
            (100, literal(&[3; 300], 2), "literal past the end"),
        ] {
            let seed = literal(&vec![7; seed], 1);
            let input = block(304, &[seed, element, tail.clone()]);
            assert_eq!(
                Decompressor::default().decompress(Codec::Snappy, &input, &mut [0; 304]),
                Err(Malformed::Snappy),
                "{why}"
            );
        }
    }

    #[test]
    fn corrupt_blocks_are_rejected() {
        let seed = literal(b"abcd", 0);
        let cases = [
            (
                block(8, &[seed.clone(), copy(4, 0, 2)]),
                Malformed::Snappy,
                "offset 0",
            ),
            (
                block(8, &[seed.clone(), copy(4, 5, 2)]),
                Malformed::Snappy,
                "offset before the start",
            ),
            (
                block(6, &[seed.clone(), copy(4, 4, 2)]),
                Malformed::Snappy,
                "copy past the end",
            ),
            (
                block(3, std::slice::from_ref(&seed)),
                Malformed::Snappy,
                "literal past the end",
            ),
            (
                block(9, &[seed.clone(), copy(4, 4, 2)]),
                Malformed::Truncated,
                "output short of its length",
            ),
        ];
        for (input, want, why) in cases {
            let len = usize::from(input[0]);
            assert_eq!(
                Decompressor::default().decompress(Codec::Snappy, &input, &mut vec![0; len]),
                Err(want),
                "{why}"
            );
        }
        let input = block(8, &[seed, copy(4, 4, 2)]);
        assert_eq!(
            Decompressor::default().decompress(Codec::Snappy, &input, &mut [0; 7]),
            Err(Malformed::PageSize),
            "declared longer than the page"
        );
        let exact = block(4, &[literal(b"abcd", 0)]);
        assert_eq!(
            Decompressor::default().decompress(Codec::Snappy, &exact, &mut [0; 5]),
            Err(Malformed::PageSize),
            "declared shorter than the page"
        );
        assert_eq!(
            Decompressor::default().decompress(Codec::Uncompressed, b"abc", &mut [0; 2]),
            Err(Malformed::PageSize)
        );
    }

    #[test]
    fn every_truncation_fails() {
        let data: Vec<u8> = (0..200u32).map(|i| (i % 13) as u8).collect();
        let input = block(270, &[literal(&data, 2), copy(30, 13, 2), copy(40, 7, 4)]);
        let mut out = vec![0; 270];
        assert_eq!(
            Decompressor::default().decompress(Codec::Snappy, &input, &mut out),
            Ok(())
        );
        for end in 0..input.len() {
            assert!(
                Decompressor::default()
                    .decompress(Codec::Snappy, &input[..end], &mut out)
                    .is_err(),
                "{end} bytes"
            );
        }
    }

    /// Decompress `input` fed in the pieces that `cuts` (positions in it, ascending) make.
    pub(super) fn in_pieces(
        codec: Codec,
        input: &[u8],
        cuts: &[usize],
        len: usize,
    ) -> Result<Vec<u8>, Malformed> {
        let mut out = vec![0; len];
        let mut d = Decompressor::new([codec]).unwrap();
        d.start(codec);
        let mut from = 0;
        for &cut in cuts.iter().chain([&input.len()]) {
            d.feed(&input[from..cut], &mut out)?;
            from = cut;
        }
        d.finish(&out)?;
        Ok(out)
    }

    /// Small pages of each codec, with every Snappy element form, every gzip header field, and
    /// every part of a ZSTD frame: its header with the content size, a compressed block, a raw
    /// one and a repeated byte, and a checksum.
    fn small_pages() -> Vec<(Codec, Vec<u8>, Vec<u8>)> {
        let data: Vec<u8> = (0..400u32).map(|i| (i % 13) as u8).collect();
        let mut want = data[..200].to_vec();
        reference(&mut want, 30, 13);
        reference(&mut want, 9, 1);
        reference(&mut want, 40, 7);
        reference(&mut want, 5, 200);
        let elements = [
            literal(&data[..3], 0),
            literal(&data[3..70], 1),
            literal(&data[70..200], 4),
            copy(30, 13, 2),
            copy(9, 1, 1),
            copy(40, 7, 4),
            copy(5, 200, 2),
        ];
        let snappy = block(want.len(), &elements);
        vec![
            (Codec::Snappy, snappy, want),
            #[cfg(feature = "gzip")]
            (
                Codec::Gzip,
                gzip::tests::with_header_crc(&data),
                data.clone(),
            ),
            #[cfg(feature = "zstd")]
            {
                let (frame, page) = zstd::tests::every_block_kind();
                (Codec::Zstd, frame, page)
            },
            (Codec::Uncompressed, data.clone(), data),
        ]
    }

    #[test]
    fn pages_decompress_from_pieces_cut_anywhere() {
        for (codec, input, want) in small_pages() {
            let n = input.len();
            for cut in 0..=n {
                let out = in_pieces(codec, &input, &[cut], want.len());
                assert_eq!(out.as_ref(), Ok(&want), "{codec:?} cut at {cut}");
            }
            let every: Vec<usize> = (1..n).collect();
            assert_eq!(
                in_pieces(codec, &input, &every, want.len()),
                Ok(want.clone())
            );
            // Cut short anywhere, a byte at a time: an error, never a panic.
            for end in 0..n {
                let cuts: Vec<usize> = (1..end).collect();
                let short = in_pieces(codec, &input[..end], &cuts, want.len());
                assert!(short.is_err(), "{codec:?} {end} bytes");
            }
        }
    }

    #[test]
    fn only_decoded_codecs_have_a_codec() {
        let codes: Vec<_> = (-1..=8).map(Codec::from_code).collect();
        let mut want = vec![None; 10];
        (want[1], want[2]) = (Some(Codec::Uncompressed), Some(Codec::Snappy));
        want[3] = Some(Codec::Gzip);
        want[7] = Some(Codec::Zstd);
        assert_eq!(codes, want);
        for codec in codes.into_iter().flatten() {
            assert_eq!(Codec::from_code(codec.code()), Some(codec));
        }
        assert_eq!(Codec::Gzip.decodes(), cfg!(feature = "gzip"));
        assert_eq!(Codec::Zstd.decodes(), cfg!(feature = "zstd"));
    }
}
