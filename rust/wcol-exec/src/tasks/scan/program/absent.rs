//! The pages of columns a file lacks: of one added to its table since, whose rows are NULL, or of
//! one its table's partition has the value of. The scanner reads such a column as any other, from
//! pages that the scan makes itself: one of NULLs, or a dictionary of the one value and a page of
//! its ids. They are in one buffer, as if it were a file, of a source no file has.

use wcol_data::catalog::{CatalogColumn, PhysicalType};
use wcol_parquet::footer::Chunk;
use wcol_parquet::Encoding;

use super::ingest::IngestGroup;
use super::scanner::OFFSET_BITS;
use crate::program::codec::push_var;
use crate::program::types::CLAIM_SOURCE;

/// The source whose addresses are absent pages: the claims', which no row group is in.
pub(crate) const ABSENT_SOURCE: u16 = CLAIM_SOURCE;

/// More than the pages of a chunk take, besides its value.
const PAGES_BYTES: usize = 80;

const RLE: u64 = 3;

/// The most that the pages of the columns `groups`' files lack take.
pub(crate) fn pages_bytes(groups: &[IngestGroup]) -> usize {
    let of_group = |group: &IngestGroup| {
        let absent = group.chunks.iter().filter(|chunk| chunk.is_absent());
        let values = group
            .constants
            .iter()
            .filter_map(|(_, value)| value.as_deref());
        absent.count() * PAGES_BYTES + values.map(<[u8]>::len).sum::<usize>()
    };
    groups.iter().map(of_group).sum()
}

/// Append a page of `body` to `pages`: its header in Thrift's compact protocol, whose field
/// `field`, of its type `kind`, is a struct of the integers `says`.
fn push_page(pages: &mut Vec<u8>, kind: u64, field: u8, says: &[u64], body: &[u8]) {
    const I32: u8 = 0x15;
    const STRUCT: u8 = 0x0c;
    /// The fields before `field`: the type and both sizes.
    const LAST: u8 = 3;
    let integer = |pages: &mut Vec<u8>, value: u64| {
        pages.push(I32);
        push_var(pages, value << 1);
    };
    integer(pages, kind);
    for _uncompressed_then_compressed in 0..2 {
        integer(pages, body.len() as u64);
    }
    pages.push((field - LAST) << 4 | STRUCT);
    for &value in says {
        integer(pages, value);
    }
    pages.extend([0, 0]);
    pages.extend_from_slice(body);
}

/// One run of `rows` times `value`, a level, an id or a boolean.
fn run(rows: u64, value: u8) -> Vec<u8> {
    let mut run = Vec::new();
    push_var(&mut run, rows << 1);
    run.push(value);
    run
}

/// `bytes` after their length.
fn prefixed(bytes: &[u8]) -> Vec<u8> {
    [&(bytes.len() as u32).to_le_bytes()[..], bytes].concat()
}

/// Append to `pages` those of `column` in a row group of `rows` rows, each of them `value`, as
/// PLAIN stores it, or NULL. Their chunk; `None` past a page's most.
pub(super) fn chunk(
    pages: &mut Vec<u8>,
    column: &CatalogColumn,
    rows: u64,
    value: Option<&[u8]>,
) -> Option<Chunk> {
    i32::try_from(rows).ok()?;
    let start = pages.len();
    let mut dictionary = None;
    let mut body = match column.max_def {
        0 => Vec::new(),
        _ => prefixed(&run(rows, u8::from(value.is_some()))),
    };
    let (encoding, code) = match (value, column.physical) {
        (None, _) => (Encoding::Plain, 0),
        // No dictionary holds booleans.
        (Some(value), PhysicalType::Boolean) => {
            body.extend(prefixed(&run(rows, *value.first()?)));
            (Encoding::Rle, RLE)
        }
        (Some(value), physical) => {
            let entry = match physical {
                PhysicalType::ByteArray => prefixed(value),
                _ => value.to_vec(),
            };
            push_page(pages, 2, 7, &[1, 0], &entry);
            dictionary = Some((pages.len() - start) as u64);
            // Ids of one bit, all of them the first.
            body.push(1);
            body.extend(run(rows, 0));
            (Encoding::Dictionary, 8)
        }
    };
    push_page(pages, 0, 5, &[rows, code, RLE, RLE], &body);
    let len = (pages.len() - start) as u64;
    Some(Chunk {
        start: u64::from(ABSENT_SOURCE) << OFFSET_BITS | start as u64,
        len,
        uncompressed: std::num::NonZeroU64::new(len),
        dictionary,
        encodings: Some(encoding.codes()),
        ..Chunk::ABSENT
    })
}

/// Fill `out` as a read of [`ABSENT_SOURCE`], which holds `pages`, at `offset`: none past its end.
pub(crate) fn read(pages: &[u8], offset: u64, out: &mut [u8]) -> Option<()> {
    let rest = pages.get(usize::try_from(offset).ok()?..)?;
    out.copy_from_slice(rest.get(..out.len())?);
    Some(())
}
