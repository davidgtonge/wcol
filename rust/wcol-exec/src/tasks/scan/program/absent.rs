//! The pages of columns a file lacks: a table's rows from before a column was added to it. The
//! scanner reads such a column as any other, from one page of NULLs that the scan makes itself.
//!
//! The page depends only on its row group's rows, so its address does too: the pages of `rows`
//! rows are at `rows << PAGE_BITS` of a source no file has.

use wcol_parquet::encoding::Encoding;
use wcol_parquet::footer::Chunk;

use super::scanner::OFFSET_BITS;
use crate::program::codec::push_var;
use crate::program::types::CLAIM_SOURCE;

/// The source whose addresses are absent pages: the claims', which no row group is in.
pub(crate) const ABSENT_SOURCE: u16 = CLAIM_SOURCE;

/// More than a page takes.
const PAGE_BITS: u32 = 16;

/// A data page of `rows` NULLs: its header, in Thrift's compact protocol, and its definition
/// levels, one run of zeros.
fn page(rows: u64) -> Vec<u8> {
    let mut levels = Vec::new();
    push_var(&mut levels, rows << 1);
    levels.push(0);
    let mut body = (levels.len() as u32).to_le_bytes().to_vec();
    body.append(&mut levels);

    const I32: u8 = 0x15;
    let mut page = vec![I32, 0];
    for _uncompressed_then_compressed in 0..2 {
        page.push(I32);
        push_var(&mut page, (body.len() as u64) << 1);
    }
    // The data page header, two fields on: its values, PLAIN, with RLE levels (3, zigzag).
    page.extend([0x2c, I32]);
    push_var(&mut page, rows << 1);
    page.extend([I32, 0, I32, 6, I32, 6, 0, 0]);
    page.append(&mut body);
    page
}

/// The chunk of a column absent from a row group of `rows` rows; `None` past a page's most.
pub(super) fn chunk(rows: u64) -> Option<Chunk> {
    i32::try_from(rows).ok()?;
    let len = page(rows).len() as u64;
    Some(Chunk {
        start: u64::from(ABSENT_SOURCE) << OFFSET_BITS | rows << PAGE_BITS,
        len,
        uncompressed: std::num::NonZeroU64::new(len),
        encodings: Some(Encoding::Plain.codes()),
        ..Chunk::ABSENT
    })
}

/// Fill `out` as a read of [`ABSENT_SOURCE`] at `offset`: a read may run on from one page over
/// the gap to the next.
pub(crate) fn read(offset: u64, out: &mut [u8]) {
    let end = offset + out.len() as u64;
    out.fill(0);
    for rows in offset >> PAGE_BITS..end.div_ceil(1 << PAGE_BITS) {
        let page = page(rows);
        let start = rows << PAGE_BITS;
        let (from, to) = (start.max(offset), (start + page.len() as u64).min(end));
        if from < to {
            out[(from - offset) as usize..(to - offset) as usize]
                .copy_from_slice(&page[(from - start) as usize..(to - start) as usize]);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_read_holds_the_pages_it_runs_over_wherever_it_starts() {
        let (first, second) = (page(1000), page(1001));
        let start = 1000 << PAGE_BITS;
        let mut whole = vec![1; (1 << PAGE_BITS) + second.len()];
        read(start, &mut whole);
        assert_eq!(whole[..first.len()], first);
        assert_eq!(whole[1 << PAGE_BITS..], second);
        assert!(whole[first.len()..1 << PAGE_BITS]
            .iter()
            .all(|&byte| byte == 0));
        for cut in 1..first.len() {
            let mut rest = vec![1; first.len() - cut];
            read(start + cut as u64, &mut rest);
            assert_eq!(rest, first[cut..]);
        }
        assert!(chunk(1 << 31).is_none());
    }
}
