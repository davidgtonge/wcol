//! Deflated bytes: an Avro block's, or a gzipped table metadata file's.

use miniz_oxide::inflate::core::{decompress, inflate_flags, DecompressorOxide};
use miniz_oxide::inflate::TINFLStatus;

use crate::room::Room;
use crate::vector::crc32;
use crate::Error::{self, Malformed};

/// What inflating gave: so many bytes at the start of `out`, from so many of those deflated.
struct Inflated {
    written: usize,
    read: usize,
    /// What `out` leaves of the room.
    left: Room,
}

/// `deflated` inflated into `out`, whose bytes later calls use again, and what `out` leaves of
/// `room`.
pub(crate) fn inflate<'a>(
    deflated: &[u8],
    out: &'a mut Vec<u8>,
    room: Room,
) -> Result<(&'a [u8], Room), Error> {
    let Inflated { written, left, .. } = inflate_into(deflated, out, room)?;
    Ok((&out[..written], left))
}

/// As [`inflate`], of a gzipped file's `deflated` bytes ([`gzipped`]) and the trailer after
/// them: the CRC-32 and the length of what was gzipped. A corrupt file may inflate all the same,
/// so what does not match them is refused.
pub(crate) fn gunzip<'a>(
    deflated: &[u8],
    out: &'a mut Vec<u8>,
    room: Room,
) -> Result<(&'a [u8], Room), Error> {
    let Inflated {
        written,
        read,
        left,
    } = inflate_into(deflated, out, room)?;
    let inflated = &out[..written];
    let trailer = deflated[read..]
        .first_chunk::<4>()
        .zip(deflated[read..].get(4..).and_then(<[u8]>::first_chunk::<4>));
    let (checksum, length) = trailer.ok_or(Malformed("a gzipped file is cut short"))?;
    let (checksum, length) = (u32::from_le_bytes(*checksum), u32::from_le_bytes(*length));
    // The length is modulo 2^32, which no file that fits the room reaches.
    if checksum != crc32(inflated) || usize::try_from(length) != Ok(written) {
        return Err(Malformed(
            "a gzipped file does not inflate to what was gzipped",
        ));
    }
    Ok((inflated, left))
}

fn inflate_into(deflated: &[u8], out: &mut Vec<u8>, room: Room) -> Result<Inflated, Error> {
    let flags = inflate_flags::TINFL_FLAG_USING_NON_WRAPPING_OUTPUT_BUF;
    let mut state = Box::<DecompressorOxide>::default();
    let (mut read, mut written) = (0, 0);
    loop {
        if out.len() == written {
            let grown = (written * 2).max(64 << 10);
            room.less(grown as u64)?;
            out.resize(grown, 0);
        }
        let (status, took, gave) = decompress(&mut state, &deflated[read..], out, written, flags);
        (read, written) = (read + took, written + gave);
        match status {
            TINFLStatus::Done => {
                let left = room.less(out.len() as u64)?;
                return Ok(Inflated {
                    written,
                    read,
                    left,
                });
            }
            TINFLStatus::HasMoreOutput => {}
            _ => return Err(Malformed("deflated bytes that do not inflate")),
        }
    }
}

/// The deflated bytes of `file` if it is gzipped, by its magic: Iceberg's writers may gzip a
/// table's metadata, and name it `.gz.metadata.json` or `.metadata.json.gz`.
pub(crate) fn gzipped(file: &[u8]) -> Result<Option<&[u8]>, Error> {
    const CUT_SHORT: Error = Malformed("a gzip header is cut short");
    const CHECKSUM: u8 = 2;
    const EXTRA: u8 = 4;
    const NAME: u8 = 8;
    const COMMENT: u8 = 16;
    if !file.starts_with(&[0x1f, 0x8b]) {
        return Ok(None);
    }
    let flags = *file.get(3).ok_or(CUT_SHORT)?;
    let mut rest = file.get(10..).ok_or(CUT_SHORT)?;
    if flags & EXTRA != 0 {
        let (len, extra) = rest.split_first_chunk().ok_or(CUT_SHORT)?;
        let len = usize::from(u16::from_le_bytes(*len));
        rest = extra.get(len..).ok_or(CUT_SHORT)?;
    }
    for text in [NAME, COMMENT] {
        if flags & text != 0 {
            let end = rest.iter().position(|&byte| byte == 0).ok_or(CUT_SHORT)?;
            rest = &rest[end + 1..];
        }
    }
    if flags & CHECKSUM != 0 {
        rest = rest.get(2..).ok_or(CUT_SHORT)?;
    }
    Ok(Some(rest))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Error::Unsupported;

    const EVERY_FIELD: u8 = 2 | 4 | 8 | 16;

    #[test]
    fn a_gzip_header_s_optional_fields_are_passed_over() {
        let header = |flags| [0x1f, 0x8b, 8, flags, 0, 0, 0, 0, 0, 3];
        let fields = |flags, fields: &[u8]| [&header(flags)[..], fields, b"body"].concat();
        let all = fields(EVERY_FIELD, b"\x02\x00xxname\0comment\0cc");
        for file in [fields(0, b""), fields(8, b"name\0"), all.clone()] {
            assert_eq!(gzipped(&file).unwrap(), Some(&b"body"[..]));
        }
        for end in 2..all.len() - 4 {
            assert!(gzipped(&all[..end]).is_err(), "cut at {end}");
        }
        assert_eq!(gzipped(b"{}").unwrap(), None);
    }

    #[test]
    fn what_inflates_past_the_room_is_refused() {
        // A stored block holds its own bytes.
        let stored = |blocks: usize| {
            let block = [&[0, 0xff, 0xff, 0, 0][..], &[b' '; 0xffff]].concat();
            [block.repeat(blocks), vec![1, 0, 0, 0xff, 0xff]].concat()
        };
        let room = Room::WHOLE.less(Room::MAX_BYTES - (1 << 20)).unwrap();
        let mut out = Vec::new();
        assert_eq!(
            inflate(&stored(15), &mut out, room).unwrap().0.len(),
            15 * 0xffff
        );
        assert!(matches!(
            inflate(&stored(17), &mut out, room),
            Err(Unsupported(_))
        ));
    }
}
