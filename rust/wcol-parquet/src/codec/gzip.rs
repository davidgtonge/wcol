//! gzip pages (RFC 1952), of one member or several, one after another: a member's header and
//! trailer read here, its DEFLATE stream inflated by `miniz_oxide`'s core decoder straight into
//! the page, and the CRC-32 checked.

use miniz_oxide::inflate::core::{decompress as inflate, inflate_flags, DecompressorOxide};
use miniz_oxide::inflate::TINFLStatus;

use crate::bytes::le;
use crate::Malformed;

/// Where a gzip member is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Stage {
    /// The fixed 10 bytes.
    Header,
    /// The optional fields from `field` on: those of `flags` are present.
    Field { flags: u8, field: u8 },
    /// `left` bytes of the extra field to skip.
    Extra { flags: u8, left: usize },
    /// Within the zero-terminated name or comment.
    Text { flags: u8, field: u8 },
    /// The member's data, which starts at `from` in the page.
    Deflate { from: usize },
    /// The CRC-32 and size of the member's data, which starts at `from` in the page.
    Trailer { from: usize },
    /// Nothing, or another member.
    End,
}

/// The bytes of a header's or trailer's field cut by the end of a piece.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Held {
    bytes: [u8; 10],
    len: usize,
}

/// Take the next piece of the gzip members, `input`, into `out` after its first `*written` bytes.
pub(super) fn feed(
    stage: &mut Stage,
    inflater: &mut DecompressorOxide,
    held: &mut Held,
    written: &mut usize,
    mut input: &[u8],
    out: &mut [u8],
) -> Result<(), Malformed> {
    loop {
        let Stage::Deflate { from } = *stage else {
            if !framing(stage, held, &mut input, &out[..*written])? {
                return Ok(());
            }
            // The header is read: the stream starts.
            if let Stage::Deflate { .. } = *stage {
                inflater.init();
            }
            continue;
        };
        let (read, ended) = inflate_piece(inflater, written, input, out)?;
        input = &input[read..];
        if !ended {
            return Ok(());
        }
        *stage = Stage::Trailer { from };
    }
}

/// gzip header flags (RFC 1952).
const FHCRC: u8 = 2;
const FEXTRA: u8 = 4;
const FNAME: u8 = 8;
const FCOMMENT: u8 = 16;
const RESERVED: u8 = 0xe0;

/// Take one of a gzip member's stages, other than its DEFLATE stream, from `input`, and move
/// `stage` on: `false` when `input` ends first. `written` is the page as far as it is inflated,
/// over whose last member the trailer's CRC-32 is checked.
fn framing(
    stage: &mut Stage,
    held: &mut Held,
    input: &mut &[u8],
    written: &[u8],
) -> Result<bool, Malformed> {
    let deflate = Stage::Deflate {
        from: written.len(),
    };
    *stage = match *stage {
        Stage::Header => {
            let Some(header) = gather(held, input, 10) else {
                return Ok(false);
            };
            let flags = header[3];
            if header[..3] != [0x1f, 0x8b, 8] || flags & RESERVED != 0 {
                return Err(Malformed::Gzip);
            }
            Stage::Field {
                flags,
                field: FEXTRA,
            }
        }
        Stage::Field { flags, field } => {
            let present = flags & field != 0;
            match field {
                FEXTRA if present => {
                    let Some(len) = gather(held, input, 2) else {
                        return Ok(false);
                    };
                    let left = le(&len[..2]) as usize;
                    Stage::Extra { flags, left }
                }
                FEXTRA => Stage::Field {
                    flags,
                    field: FNAME,
                },
                FNAME | FCOMMENT if present => Stage::Text { flags, field },
                FNAME => Stage::Field {
                    flags,
                    field: FCOMMENT,
                },
                FCOMMENT => Stage::Field {
                    flags,
                    field: FHCRC,
                },
                _ if present => match gather(held, input, 2) {
                    Some(_) => deflate,
                    None => return Ok(false),
                },
                _ => deflate,
            }
        }
        Stage::Extra { flags, left } => {
            let n = left.min(input.len());
            *input = &input[n..];
            if n < left {
                *stage = Stage::Extra {
                    flags,
                    left: left - n,
                };
                return Ok(false);
            }
            Stage::Field {
                flags,
                field: FNAME,
            }
        }
        Stage::Text { flags, field } => {
            let Some(end) = input.iter().position(|&b| b == 0) else {
                *input = &[];
                return Ok(false);
            };
            *input = &input[end + 1..];
            let field = match field {
                FNAME => FCOMMENT,
                _ => FHCRC,
            };
            Stage::Field { flags, field }
        }
        Stage::Trailer { from } => {
            let Some(trailer) = gather(held, input, 8) else {
                return Ok(false);
            };
            let member = &written[from..];
            if le(&trailer[4..8]) != member.len() as u32 {
                return Err(Malformed::PageSize);
            }
            if le(&trailer[..4]) != crc32fast::hash(member) {
                return Err(Malformed::Checksum);
            }
            Stage::End
        }
        Stage::End if input.is_empty() => return Ok(false),
        Stage::End => Stage::Header,
        Stage::Deflate { .. } => unreachable!("the stream is inflated by `inflate_piece`"),
    };
    Ok(true)
}

/// Inflate `input` into `out`, the whole page, after its first `*written` bytes, so the decoder
/// needs no window: how many bytes of `input` it read, and whether the stream ended.
fn inflate_piece(
    inflater: &mut DecompressorOxide,
    written: &mut usize,
    input: &[u8],
    out: &mut [u8],
) -> Result<(usize, bool), Malformed> {
    let flags = inflate_flags::TINFL_FLAG_USING_NON_WRAPPING_OUTPUT_BUF
        | inflate_flags::TINFL_FLAG_HAS_MORE_INPUT;
    let (status, read, wrote) = inflate(inflater, input, out, *written, flags);
    *written += wrote;
    match status {
        TINFLStatus::Done => Ok((read, true)),
        // A full page may be told there is more output when the input ends inside the stream's
        // last symbol: the input that follows says whether it is the end, or more output.
        TINFLStatus::NeedsMoreInput | TINFLStatus::HasMoreOutput if read == input.len() => {
            Ok((read, false))
        }
        TINFLStatus::HasMoreOutput => Err(Malformed::PageSize),
        _ => Err(Malformed::Gzip),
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

#[cfg(test)]
pub(super) mod tests {
    use super::super::tests::in_pieces;
    use super::super::{Codec, Decompressor};
    use super::*;

    /// `data` as one gzip member written by flate2, with a file name, comment and extra field.
    fn gzip_member(data: &[u8]) -> Vec<u8> {
        use std::io::Write;
        let mut w = flate2::GzBuilder::new()
            .filename("page.bin")
            .comment("a comment")
            // A zero in the extra field, which must be skipped by its length, not read as text.
            .extra(vec![1, 0, 3])
            .write(Vec::new(), flate2::Compression::default());
        w.write_all(data).unwrap();
        w.finish().unwrap()
    }

    fn gunzip(input: &[u8], len: usize) -> Result<Vec<u8>, Malformed> {
        let mut out = vec![0; len];
        Decompressor::default().decompress(Codec::Gzip, input, &mut out)?;
        Ok(out)
    }

    #[test]
    fn gzip_members_decompress_with_every_header_field() {
        let data: Vec<u8> = (0..100_000u32).map(|i| (i * 31 % 251) as u8).collect();
        let member = gzip_member(&data);
        assert_eq!(member[3], FNAME | FCOMMENT | FEXTRA);
        assert_eq!(gunzip(&member, data.len()), Ok(data.clone()));
        // A header CRC: the flag, and two bytes before the DEFLATE stream.
        let start = 10 + 2 + 3 + "page.bin\0a comment\0".len();
        let mut with_crc = member[..start].to_vec();
        with_crc[3] |= FHCRC;
        with_crc.extend([0xab, 0xcd]);
        with_crc.extend(&member[start..]);
        assert_eq!(gunzip(&with_crc, data.len()), Ok(data.clone()));
        // One decompressor serves page after page.
        let mut d = Decompressor::default();
        for page in [&data[..10], &data[..], &data[..1]] {
            let mut out = vec![0; page.len()];
            d.decompress(Codec::Gzip, &gzip_member(page), &mut out)
                .unwrap();
            assert_eq!(out, page);
        }
    }

    #[test]
    fn corrupt_gzip_members_are_rejected() {
        let data: Vec<u8> = (0..5000u32).map(|i| (i % 7) as u8).collect();
        let member = gzip_member(&data);
        let n = member.len();
        let patched = |at: usize, byte: u8| {
            let mut m = member.clone();
            m[at] ^= byte;
            m
        };
        assert_eq!(
            gunzip(&patched(0, 1), data.len()),
            Err(Malformed::Gzip),
            "magic"
        );
        assert_eq!(
            gunzip(&patched(3, 0x20), data.len()),
            Err(Malformed::Gzip),
            "reserved flag"
        );
        assert_eq!(
            gunzip(&patched(n - 8, 1), data.len()),
            Err(Malformed::Checksum),
            "CRC-32"
        );
        assert_eq!(
            gunzip(&patched(n - 4, 1), data.len()),
            Err(Malformed::PageSize),
            "size"
        );
        assert_eq!(
            gunzip(&member, data.len() - 1),
            Err(Malformed::PageSize),
            "page smaller"
        );
        assert_eq!(
            gunzip(&member, data.len() + 1),
            Err(Malformed::PageSize),
            "page larger"
        );
        let two = [member.clone(), member.clone()].concat();
        assert_eq!(
            gunzip(&two, data.len()),
            Err(Malformed::PageSize),
            "page smaller than its members"
        );
        assert_eq!(
            gunzip(&two, 2 * data.len() + 1),
            Err(Malformed::PageSize),
            "page larger than its members"
        );
        for end in (0..two.len()).filter(|&end| end != n) {
            let cut = gunzip(&two[..end], 2 * data.len());
            assert_eq!(cut, Err(Malformed::Truncated), "{end} bytes of two members");
        }
        let mut second = two.clone();
        second[2 * n - 8] ^= 1;
        assert_eq!(
            gunzip(&second, 2 * data.len()),
            Err(Malformed::Checksum),
            "the second member's CRC-32"
        );
        // Bytes after a member are the start of another, or of nothing.
        for (len, want) in [(9, Malformed::Truncated), (10, Malformed::Gzip)] {
            let trailing = [member.clone(), vec![0; len]].concat();
            assert_eq!(gunzip(&trailing, data.len()), Err(want), "{len} after");
        }
        for end in 0..n {
            assert!(gunzip(&member[..end], data.len()).is_err(), "{end} bytes");
        }
    }

    /// A page may be of several members, one after another, some of no data, cut anywhere.
    #[test]
    fn a_page_of_several_gzip_members_decompresses() {
        let data: Vec<u8> = (0..600u32).map(|i| (i * 31 % 251) as u8).collect();
        let members = [&data[..500], &[], &data[500..], &[]].map(gzip_member);
        let page = members.concat();
        assert_eq!(gunzip(&page, data.len()), Ok(data.clone()));
        for a in 0..=page.len() {
            let out = in_pieces(
                Codec::Gzip,
                &page,
                &[a, (a + 7).min(page.len())],
                data.len(),
            );
            assert_eq!(out.as_ref(), Ok(&data), "cut at {a}");
        }
    }

    /// A stream's end can be cut after its page is full: tiny gzip pages, at every compression
    /// level, cut twice anywhere.
    #[test]
    fn tiny_gzip_pages_decompress_cut_anywhere() {
        use std::io::Write;
        for len in 1..40 {
            let data: Vec<u8> = (0..len).map(|i| (i * 7 % 5) as u8).collect();
            for level in 0..10 {
                let compression = flate2::Compression::new(level);
                let mut w = flate2::write::GzEncoder::new(Vec::new(), compression);
                w.write_all(&data).unwrap();
                let member = w.finish().unwrap();
                for a in 0..=member.len() {
                    for b in a..=member.len() {
                        let out = in_pieces(Codec::Gzip, &member, &[a, b], len);
                        let at = format!("{len} bytes, level {level}, cut at {a} and {b}");
                        assert_eq!(out.as_ref(), Ok(&data), "{at}");
                    }
                }
            }
        }
    }

    /// `data` as a gzip member with every header field, a header CRC among them.
    pub(in crate::codec) fn with_header_crc(data: &[u8]) -> Vec<u8> {
        let start = 10 + 2 + 3 + "page.bin\0a comment\0".len();
        let member = gzip_member(data);
        let mut with_crc = member[..start].to_vec();
        with_crc[3] |= FHCRC;
        with_crc.extend([0xab, 0xcd]);
        with_crc.extend(&member[start..]);
        with_crc
    }
}
