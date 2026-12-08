//! Scanner v2's side of a fragment: which scanner a fragment uses, the settings a planner
//! sized for scanner v2, and the footer of the chunks the fragment reads. The footer is built
//! from the fragment alone, so the planner that sizes a scan and the node that runs it see the
//! same file.

use std::fmt;

use wcol_scanner_v2::codec::Codec;
use wcol_scanner_v2::encoding::{Encoding, Physical};
use wcol_scanner_v2::footer::{self, Chunk, Column, Footer, FooterError, Unsupported};
use wcol_scanner_v2::{bytes_for, fit_reads, footer_budgets, Config, Error, HEADER_BYTES};

use crate::ir::CatalogColumn;
use crate::program::{FragmentError, IngestGroup, NodeFragment};

/// The most memory a scanner v2 scan may hold ([`scan_bytes`]): what a node can give a scan
/// (decision 1 in `docs/scanner-v2-integration.md`).
pub const SCAN_BYTES_LIMIT: usize = 60 << 20;

/// Which scanner a planner asks its fragments to scan with. The choice exists only to compare
/// the two while scanner v2 is brought up, and goes with the engine's scanner.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ParquetScanner {
    Engine,
    V2,
}

/// A fragment's scan: the engine's, or scanner v2's with the settings its planner sized.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Scan {
    Engine,
    V2(ScanV2),
}

/// Scanner v2's settings for one fragment, besides its columns and batch size.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ScanV2 {
    pub page_bytes: u64,
    pub dictionary_bytes: u64,
    pub string_bytes: u64,
    /// Reads in flight at once, and row groups queued.
    pub window: u32,
    pub read_bytes: u64,
    pub gap_bytes: u64,
}

/// How a fragment's reads are made: the planner's fetch settings, as scanner v2 takes them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Reads {
    pub window: u32,
    pub read_bytes: u64,
    pub gap_bytes: u64,
}

/// The footer of the chunks a fragment reads: its columns, ascending, by its row groups, in
/// its decode order.
pub struct FragmentFooter {
    pub footer: Footer,
    /// Each footer column's catalog id.
    pub columns: Vec<u32>,
    /// Each footer row group's row group in the file.
    pub row_groups: Vec<u32>,
    /// The column the scan fills with each row's id, if the fragment asks for one.
    pub row_id: Option<u32>,
}

/// Why a fragment cannot be scanned with scanner v2.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScanV2Error {
    Fragment(FragmentError),
    /// A row group in which the fragment does not read a column it reads in another.
    MissingChunk {
        row_group: u32,
        column: u32,
    },
    /// A read of a column the catalog does not have.
    UnknownColumn(u32),
    Footer(FooterError),
    /// A column or chunk scanner v2 cannot scan, such as a zstd chunk; or settings it refuses.
    Scanner(Error),
    /// A scan that needs `bytes`, its limit or more, before it has room for any page or
    /// dictionary.
    TooLarge {
        bytes: usize,
        limit: usize,
    },
}

impl fmt::Display for ScanV2Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Fragment(err) => write!(f, "scanner v2: {err}"),
            Self::MissingChunk { row_group, column } => write!(
                f,
                "scanner v2: row group {row_group} does not read column {column}, which others do"
            ),
            Self::UnknownColumn(column) => write!(f, "scanner v2: no catalog column {column}"),
            Self::Footer(err) => write!(f, "scanner v2: the fragment's footer: {err:?}"),
            Self::Scanner(err) => write!(f, "scanner v2 cannot scan the fragment: {err:?}"),
            Self::TooLarge { bytes, limit } => write!(
                f,
                "resource limit: scanner v2 needs {bytes} bytes for the scan before its pages \
                 and dictionaries, and the limit is {limit}"
            ),
        }
    }
}

impl std::error::Error for ScanV2Error {}

/// The columns `groups` read chunks of, ascending: a scan's footer columns.
pub fn chunk_columns(groups: &[IngestGroup]) -> Vec<u32> {
    let mut columns: Vec<u32> = groups
        .iter()
        .flat_map(|group| group.chunks.iter().map(|chunk| chunk.column))
        .collect();
    columns.sort_unstable();
    columns.dedup();
    columns
}

/// The footer of the chunks `fragment` reads, its columns described by `catalog`.
pub fn fragment_footer(
    fragment: &NodeFragment,
    catalog: &[CatalogColumn],
) -> Result<FragmentFooter, ScanV2Error> {
    let groups = fragment.ingest_groups().map_err(ScanV2Error::Fragment)?;
    groups_footer(&groups, fragment.row_id, catalog)
}

/// The footer of `groups`' chunks: their columns, ascending, by row group in `groups`' order.
pub fn groups_footer(
    groups: &[IngestGroup],
    row_id: Option<u32>,
    catalog: &[CatalogColumn],
) -> Result<FragmentFooter, ScanV2Error> {
    let columns = chunk_columns(groups);
    let footer_columns = columns
        .iter()
        .map(|&id| {
            let column = catalog
                .get(id as usize)
                .ok_or(ScanV2Error::UnknownColumn(id))?;
            let layout = footer::layout(
                column.physical,
                Some(column.type_length),
                column.max_def.into(),
                column.max_rep.into(),
            )
            .map_err(ScanV2Error::Footer)?;
            Ok(Column {
                name: column.name.clone(),
                layout,
            })
        })
        .collect::<Result<Vec<_>, ScanV2Error>>()?;
    let mut chunks = Vec::with_capacity(groups.len() * columns.len());
    for group in groups {
        for &column in &columns {
            let chunk = group
                .chunks
                .iter()
                .find(|chunk| chunk.column == column)
                .ok_or(ScanV2Error::MissingChunk {
                    row_group: group.row_group,
                    column,
                })?;
            chunks.push(Chunk {
                start: chunk.offset,
                len: u64::from(chunk.length),
                uncompressed: chunk.uncompressed,
                dictionary: chunk.dictionary_bytes,
                codec: Codec::from_code(chunk.codec).ok_or(Unsupported::Codec(chunk.codec)),
                encodings: chunk.encodings,
            });
        }
    }
    let rows = groups.iter().map(|group| group.rows).collect();
    let footer = Footer::new(footer_columns, rows, chunks).map_err(ScanV2Error::Footer)?;
    Ok(FragmentFooter {
        footer,
        columns,
        row_groups: groups.iter().map(|group| group.row_group).collect(),
        row_id,
    })
}

/// Scanner v2's config for a scan of every column of a fragment's footer, `columns` of them.
/// It queues as many row groups as reads can be in flight, and reads ahead all but one.
pub fn scan_config(scan: &ScanV2, columns: usize, batch_rows: usize) -> Config {
    let size = |bytes: u64| usize::try_from(bytes).unwrap_or(usize::MAX);
    let window = scan.window as usize;
    Config {
        columns: (0..columns).collect(),
        batch_rows,
        page_bytes: size(scan.page_bytes),
        dictionary_bytes: size(scan.dictionary_bytes),
        string_bytes: size(scan.string_bytes),
        window,
        ahead: window.saturating_sub(1),
        read_bytes: size(scan.read_bytes),
        gap_bytes: scan.gap_bytes,
        header_bytes: HEADER_BYTES,
        queued_row_groups: window,
    }
}

/// Size scanner v2's scan of `footer` in at most `limit` bytes ([`bytes_for`]): its reads
/// within those given, as few and as small buffers as its chunks need ([`fit_reads`]), its
/// string buffer as the footer bounds it, and its pages and dictionaries in what
/// that leaves, each up to the footer's bound.
///
/// The footer bounds a page only by its whole chunk, which holds many pages, and a dictionary
/// by what its page on disk could decompress to, so neither waits for its bound. Where both do
/// not fit, the pages get at most half the room, the dictionaries what that leaves, and the
/// pages then what the dictionaries leave. A page or dictionary larger than its budget fails
/// the scan when it comes (`Problem::PageTooLarge`, `Problem::DictionaryTooLarge`), as the
/// engine's scanner fails a page over its cap. An error if the scan needs `limit` before its
/// pages and dictionaries, or scanner v2 cannot scan it; neither falls back to the engine's
/// scanner.
pub fn size_scan(
    footer: &FragmentFooter,
    reads: Reads,
    batch_rows: usize,
    limit: usize,
) -> Result<ScanV2, ScanV2Error> {
    let columns: Vec<usize> = (0..footer.columns.len()).collect();
    let budgets = footer_budgets(&footer.footer, &columns).map_err(ScanV2Error::Scanner)?;
    let wide = |bytes: usize| bytes as u64;
    let size = |bytes: u64| usize::try_from(bytes).unwrap_or(usize::MAX);
    let (window, read_bytes) = fit_reads(
        &footer.footer,
        &columns,
        reads.window as usize,
        size(reads.read_bytes),
        reads.gap_bytes,
    )
    .map_err(ScanV2Error::Scanner)?;
    let fixed = ScanV2 {
        page_bytes: 0,
        dictionary_bytes: 0,
        string_bytes: wide(budgets.string_bytes),
        // At most the window given, so it fits in a u32.
        window: window as u32,
        read_bytes: wide(read_bytes),
        gap_bytes: reads.gap_bytes,
    };
    let bytes = scan_bytes(footer, &fixed, batch_rows)?;
    if bytes >= limit {
        return Err(ScanV2Error::TooLarge { bytes, limit });
    }
    let room = limit - bytes;
    // The dictionaries' charge grows in steps with their budget (`bytes_for`), so it is
    // searched; the pages' charge is exactly their budget.
    let charge = |dictionary_bytes: usize| {
        let scan = ScanV2 {
            dictionary_bytes: wide(dictionary_bytes),
            ..fixed
        };
        Ok(scan_bytes(footer, &scan, batch_rows)? - bytes)
    };
    let dictionary_room = room - budgets.page_bytes.min(room / 2);
    let dictionary_bytes = largest(budgets.dictionary_bytes, |dictionary_bytes| {
        Ok(charge(dictionary_bytes)? <= dictionary_room)
    })?;
    Ok(ScanV2 {
        page_bytes: wide(budgets.page_bytes.min(room - charge(dictionary_bytes)?)),
        dictionary_bytes: wide(dictionary_bytes),
        ..fixed
    })
}

/// The largest of `0..=most` that `fits`, which holds for 0 and, once false, stays false.
fn largest(
    most: usize,
    fits: impl Fn(usize) -> Result<bool, ScanV2Error>,
) -> Result<usize, ScanV2Error> {
    if fits(most)? {
        return Ok(most);
    }
    // `fits(low)` and not `fits(high)`.
    let (mut low, mut high) = (0, most);
    while high - low > 1 {
        let mid = low + (high - low) / 2;
        if fits(mid)? {
            low = mid;
        } else {
            high = mid;
        }
    }
    Ok(low)
}

/// The memory a scanner v2 scan of every column of `footer` with `scan` holds: the scanner's
/// ([`bytes_for`]), the engine's copy of a row group's dictionaries
/// ([`dictionary_copy_bytes`]), and the row-id column.
pub fn scan_bytes(
    footer: &FragmentFooter,
    scan: &ScanV2,
    batch_rows: usize,
) -> Result<usize, ScanV2Error> {
    let config = scan_config(scan, footer.columns.len(), batch_rows);
    let scanner = bytes_for(&footer.footer, &config).map_err(ScanV2Error::Scanner)?;
    let dictionaries = dictionary_copy_bytes(&footer.footer, config.dictionary_bytes);
    let row_ids = match footer.row_id {
        Some(_) => batch_rows.saturating_mul(ROW_ID_BYTES),
        None => 0,
    };
    Ok(scanner.saturating_add(dictionaries).saturating_add(row_ids))
}

/// The most the engine's copy of a row group's dictionaries takes, when the scanner's take at
/// most `dictionary_bytes` of its room: each dictionary's share of the room times how much
/// larger the engine's form of its type is, at most, plus a few bytes for each column.
///
/// The scanner charges a dictionary of `n` entries the larger of its page and `4n` bytes. The
/// engine widens numbers to 8 bytes, which is twice a 4-byte entry and the same as an 8-byte
/// one, and holds byte arrays as their bytes and `n + 1` offsets: a PLAIN page's bytes, which
/// hold a length an entry, plus one offset, or for fixed-length arrays of `w` bytes at most
/// twice the larger of `4n` and `wn`. The room is shared, so the type that grows most bounds
/// it. Each column's copy also holds its leading offset and two `Arc` blocks.
pub fn dictionary_copy_bytes(footer: &Footer, dictionary_bytes: usize) -> usize {
    let dictionary_columns = (0..footer.columns.len()).filter(|&c| {
        (0..footer.row_groups.len()).any(|g| {
            let chunk = footer.chunk(g, c);
            chunk.dictionary.is_some() || chunk.may_use(Encoding::Dictionary)
        })
    });
    let growth = |c: usize| match footer.columns[c].layout.map(|l| l.physical) {
        Ok(Physical::Int64 | Physical::Double | Physical::ByteArray) => 1,
        _ => 2,
    };
    let (columns, most) = dictionary_columns.fold((0usize, 0usize), |(n, most), c| {
        (n + 1, most.max(growth(c)))
    });
    let arc = 2 * size_of::<usize>() + size_of::<Vec<u8>>();
    let fixed = size_of::<u32>() + 2 * arc;
    dictionary_bytes
        .saturating_mul(most)
        .saturating_add(columns.saturating_mul(fixed))
}

/// A row id's value and its present byte.
const ROW_ID_BYTES: usize = std::mem::size_of::<i64>() + 1;

#[cfg(any(test, feature = "test-fixtures"))]
pub mod fixtures;
#[cfg(test)]
mod tests;
