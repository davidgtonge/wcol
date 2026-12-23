//! Deflated bytes: an Avro block's, or a gzipped table metadata file's.

use miniz_oxide::inflate::core::{decompress, inflate_flags, DecompressorOxide};
use miniz_oxide::inflate::TINFLStatus;

use crate::Error::{self, Malformed, Unsupported};

/// The most one block or file may hold inflated. Writers cut Avro blocks at tens of kilobytes,
/// and a table's metadata is JSON of its schemas and snapshots.
const MAX_BYTES: usize = 64 << 20;

/// `deflated` inflated into `out`, whose room later calls use again.
pub(crate) fn inflate<'a>(deflated: &[u8], out: &'a mut Vec<u8>) -> Result<&'a [u8], Error> {
    let flags = inflate_flags::TINFL_FLAG_USING_NON_WRAPPING_OUTPUT_BUF;
    let mut state = Box::<DecompressorOxide>::default();
    let (mut read, mut written) = (0, 0);
    loop {
        if out.len() == written {
            if written >= MAX_BYTES {
                return Err(Unsupported("metadata over 64 MiB inflated".into()));
            }
            out.resize((written * 2).clamp(64 << 10, MAX_BYTES), 0);
        }
        let (status, took, gave) = decompress(&mut state, &deflated[read..], out, written, flags);
        (read, written) = (read + took, written + gave);
        match status {
            TINFLStatus::Done => return Ok(&out[..written]),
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
    fn what_inflates_past_the_limit_is_refused() {
        // A stored block holds its own bytes: as many as the limit fill it, and one more is over.
        let stored = |blocks: usize| {
            let block = [&[0, 0xff, 0xff, 0, 0][..], &[b' '; 0xffff]].concat();
            [block.repeat(blocks), vec![1, 0, 0, 0xff, 0xff]].concat()
        };
        let within = MAX_BYTES / 0xffff;
        let mut out = Vec::new();
        assert_eq!(
            inflate(&stored(within), &mut out).unwrap().len(),
            within * 0xffff
        );
        assert!(matches!(
            inflate(&stored(within + 1), &mut out),
            Err(Unsupported(_))
        ));
    }
}
