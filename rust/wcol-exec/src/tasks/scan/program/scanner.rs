//! The scanner's side of a scan: the settings a planner sized for it, and the footer of the
//! chunks it reads. The footer is built from the scan's row groups alone, so the planner that
//! sizes a scan and the node that runs it see the same file.

use std::fmt;

use wcol_parquet::encoding::{Encoding, Physical};
use wcol_parquet::footer::{Chunk, Footer, FooterError, Leaf};
use wcol_parquet::{bytes_for, fit_reads, footer_budgets, Config, Error, HEADER_BYTES};

use crate::program::codec::{push_var, read_var, read_var_u32, LogicalWireError};
use crate::tasks::scan::program::ingest::IngestGroup;
use wcol_data::catalog::CatalogColumn;

/// The most memory a scan may hold ([`scan_bytes`]): what a node can give a scan.
pub const SCAN_BYTES_LIMIT: usize = 60 << 20;

/// The scanner's settings for one scan, besides its columns and batch size.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ScannerSettings {
    pub page_bytes: u64,
    pub dictionary_bytes: u64,
    pub string_bytes: u64,
    /// Reads in flight at once, and row groups queued.
    pub window: u32,
    pub read_bytes: u64,
    pub gap_bytes: u64,
}

pub fn encode_scanner_settings(settings: &ScannerSettings, out: &mut Vec<u8>) {
    push_var(out, settings.page_bytes);
    push_var(out, settings.dictionary_bytes);
    push_var(out, settings.string_bytes);
    push_var(out, u64::from(settings.window));
    push_var(out, settings.read_bytes);
    push_var(out, settings.gap_bytes);
}

pub fn decode_scanner_settings(cur: &mut &[u8]) -> Result<ScannerSettings, LogicalWireError> {
    Ok(ScannerSettings {
        page_bytes: read_var(cur)?,
        dictionary_bytes: read_var(cur)?,
        string_bytes: read_var(cur)?,
        window: read_var_u32(cur)?,
        read_bytes: read_var(cur)?,
        gap_bytes: read_var(cur)?,
    })
}

/// How a scan holds the dictionaries its batches index ([`ScanOutput::dictionaries`]).
///
/// [`ScanOutput::dictionaries`]: crate::tasks::scan::program::ScanOutput::dictionaries
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Dictionaries {
    /// As the scanner holds them, for an output done with each batch before the next step.
    Lent,
    /// Copied once a row group, for an output that keeps rows: they share the copy.
    Copied,
}

impl Dictionaries {
    /// The most the scan's copy of a row group's dictionaries takes ([`dictionary_copy_bytes`]):
    /// nothing when they are lent.
    pub fn copy_bytes(self, footer: &Footer, dictionary_bytes: usize) -> usize {
        match self {
            Self::Lent => 0,
            Self::Copied => dictionary_copy_bytes(footer, dictionary_bytes),
        }
    }
}

/// How a scan's reads are made: the planner's fetch settings, as the scanner takes them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Reads {
    pub window: u32,
    pub read_bytes: u64,
    pub gap_bytes: u64,
}

/// The footer of the chunks a scan reads: its columns, ascending, by its row groups, in its
/// decode order.
pub struct ScanFooter {
    pub footer: Footer,
    /// Each footer column's catalog id.
    pub columns: Vec<u32>,
    /// Each footer row group's row group in the file.
    pub row_groups: Vec<u32>,
    /// The column the scan fills with each row's id, if it has one.
    pub row_id: Option<u32>,
}

/// Why a scan's row groups cannot be scanned with the scanner.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unscannable {
    /// A row group in which the scan does not read a column it reads in another.
    MissingChunk {
        row_group: u32,
        column: u32,
    },
    /// A read of a column the catalog does not have.
    UnknownColumn(u32),
    Footer(FooterError),
    /// A column or chunk the scanner cannot scan, such as a zstd chunk; or settings it refuses.
    Scanner(Error),
    /// A scan that needs `bytes`, its limit or more, before it has room for any page or
    /// dictionary.
    TooLarge {
        bytes: usize,
        limit: usize,
    },
}

impl fmt::Display for Unscannable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::MissingChunk { row_group, column } => write!(
                f,
                "scanner: row group {row_group} does not read column {column}, which others do"
            ),
            Self::UnknownColumn(column) => write!(f, "scanner: no catalog column {column}"),
            Self::Footer(err) => write!(f, "scanner: the scan's footer: {err:?}"),
            Self::Scanner(err) => write!(f, "the scanner cannot scan its row groups: {err:?}"),
            Self::TooLarge { bytes, limit } => write!(
                f,
                "resource limit: the scanner needs {bytes} bytes for the scan before its pages \
                 and dictionaries, and the limit is {limit}"
            ),
        }
    }
}

impl std::error::Error for Unscannable {}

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

/// The footer of `groups`' chunks: their columns, ascending, by row group in `groups`' order.
pub fn groups_footer(
    groups: &[IngestGroup],
    row_id: Option<u32>,
    catalog: &[CatalogColumn],
) -> Result<ScanFooter, Unscannable> {
    let columns = chunk_columns(groups);
    let leaves = columns
        .iter()
        .map(|&id| {
            let column = catalog
                .get(id as usize)
                .ok_or(Unscannable::UnknownColumn(id))?;
            Ok(Leaf {
                name: column.name.clone(),
                physical: column.physical,
                type_length: Some(column.type_length),
                max_def: column.max_def,
                max_rep: column.max_rep,
            })
        })
        .collect::<Result<Vec<_>, Unscannable>>()?;
    let mut chunks = Vec::with_capacity(groups.len() * columns.len());
    for group in groups {
        for &column in &columns {
            let chunk = group
                .chunks
                .iter()
                .find(|chunk| chunk.column == column)
                .ok_or(Unscannable::MissingChunk {
                    row_group: group.row_group,
                    column,
                })?;
            chunks.push(Chunk {
                start: chunk.offset,
                len: u64::from(chunk.length),
                uncompressed: chunk.uncompressed,
                dictionary: chunk.dictionary_bytes,
                codec: chunk.codec,
                encodings: chunk.encodings,
            });
        }
    }
    let rows = groups.iter().map(|group| group.rows).collect();
    let footer = Footer::new(leaves, rows, chunks).map_err(Unscannable::Footer)?;
    Ok(ScanFooter {
        footer,
        columns,
        row_groups: groups.iter().map(|group| group.row_group).collect(),
        row_id,
    })
}

/// The scanner's config for a scan of every column of its footer, `columns` of them.
/// It queues as many row groups as reads can be in flight, and reads ahead all but one.
pub fn scan_config(scan: &ScannerSettings, columns: usize, batch_rows: usize) -> Config {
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

/// Size the scanner's scan of `footer` in at most `limit` bytes ([`bytes_for`]): its reads
/// within those given, as few and as small buffers as its chunks need ([`fit_reads`]), its
/// string buffer as the footer bounds it, and its pages and dictionaries in what
/// that leaves, each up to the footer's bound.
///
/// The footer bounds a page only by its whole chunk, which holds many pages, and a dictionary
/// by what its page on disk could decompress to, so neither waits for its bound. Where both do
/// not fit, the pages get at most half the room, the dictionaries what that leaves, and the
/// pages then what the dictionaries leave. A page or dictionary larger than its budget fails
/// the scan when it comes (`Problem::PageTooLarge`, `Problem::DictionaryTooLarge`). An error if
/// the scan needs `limit` before its pages and dictionaries, or the scanner cannot scan it.
///
/// The scan is charged a copy of its dictionaries only if it makes one (`dictionaries`), so a
/// combine scan's dictionaries get the room a rows scan's copy takes.
pub fn size_scan_holding(
    footer: &ScanFooter,
    reads: Reads,
    batch_rows: usize,
    dictionaries: Dictionaries,
    limit: usize,
) -> Result<ScannerSettings, Unscannable> {
    let columns: Vec<usize> = (0..footer.columns.len()).collect();
    let budgets = footer_budgets(&footer.footer, &columns).map_err(Unscannable::Scanner)?;
    let wide = |bytes: usize| bytes as u64;
    let size = |bytes: u64| usize::try_from(bytes).unwrap_or(usize::MAX);
    let (window, read_bytes) = fit_reads(
        &footer.footer,
        &columns,
        reads.window as usize,
        size(reads.read_bytes),
        reads.gap_bytes,
    )
    .map_err(Unscannable::Scanner)?;
    let fixed = ScannerSettings {
        page_bytes: 0,
        dictionary_bytes: 0,
        string_bytes: wide(budgets.string_bytes),
        // At most the window given, so it fits in a u32.
        window: window as u32,
        read_bytes: wide(read_bytes),
        gap_bytes: reads.gap_bytes,
    };
    let bytes = scan_bytes_holding(footer, &fixed, batch_rows, dictionaries)?;
    if bytes >= limit {
        return Err(Unscannable::TooLarge { bytes, limit });
    }
    let room = limit - bytes;
    // The dictionaries' charge grows in steps with their budget (`bytes_for`), so it is
    // searched; the pages' charge is exactly their budget.
    let charge = |dictionary_bytes: usize| {
        let scan = ScannerSettings {
            dictionary_bytes: wide(dictionary_bytes),
            ..fixed
        };
        Ok(scan_bytes_holding(footer, &scan, batch_rows, dictionaries)? - bytes)
    };
    let dictionary_room = room - budgets.page_bytes.min(room / 2);
    let dictionary_bytes = largest(budgets.dictionary_bytes, |dictionary_bytes| {
        Ok(charge(dictionary_bytes)? <= dictionary_room)
    })?;
    Ok(ScannerSettings {
        page_bytes: wide(budgets.page_bytes.min(room - charge(dictionary_bytes)?)),
        dictionary_bytes: wide(dictionary_bytes),
        ..fixed
    })
}

/// The largest of `0..=most` that `fits`, which holds for 0 and, once false, stays false.
fn largest(
    most: usize,
    fits: impl Fn(usize) -> Result<bool, Unscannable>,
) -> Result<usize, Unscannable> {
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

/// [`size_scan_holding`] for a scan that copies its dictionaries, as every scan was charged
/// before planners passed [`ScanOutput::dictionaries`]. It goes once the planner's callers
/// (`wcol-plan`'s `query_dispatch`, `wcol`'s `scan_sizes`) pass it.
///
/// [`ScanOutput::dictionaries`]: crate::tasks::scan::program::ScanOutput::dictionaries
pub fn size_scan(
    footer: &ScanFooter,
    reads: Reads,
    batch_rows: usize,
    limit: usize,
) -> Result<ScannerSettings, Unscannable> {
    size_scan_holding(footer, reads, batch_rows, Dictionaries::Copied, limit)
}

/// [`scan_bytes_holding`] for a scan that copies its dictionaries; it goes with [`size_scan`].
pub fn scan_bytes(
    footer: &ScanFooter,
    scan: &ScannerSettings,
    batch_rows: usize,
) -> Result<usize, Unscannable> {
    scan_bytes_holding(footer, scan, batch_rows, Dictionaries::Copied)
}

/// The memory a scan of every column of `footer` with `scan` holds: the scanner's
/// ([`bytes_for`]), its copy of a row group's dictionaries if it makes one
/// ([`Dictionaries::copy_bytes`]), and the row-id column.
pub fn scan_bytes_holding(
    footer: &ScanFooter,
    scan: &ScannerSettings,
    batch_rows: usize,
    dictionaries: Dictionaries,
) -> Result<usize, Unscannable> {
    let config = scan_config(scan, footer.columns.len(), batch_rows);
    let scanner = bytes_for(&footer.footer, &config).map_err(Unscannable::Scanner)?;
    let dictionaries = dictionaries.copy_bytes(&footer.footer, config.dictionary_bytes);
    let row_ids = match footer.row_id {
        Some(_) => batch_rows.saturating_mul(ROW_ID_BYTES),
        None => 0,
    };
    Ok(scanner.saturating_add(dictionaries).saturating_add(row_ids))
}

/// The most a rows scan's copy of a row group's dictionaries (`DictEntries`) takes, when the
/// scanner's take at most `dictionary_bytes` of its room: each dictionary's share of the room
/// times how much larger the copy's form of its type is, at most, plus a few bytes for each column.
///
/// The scanner charges a dictionary of `n` entries the larger of its page and `4n` bytes. The
/// copy keeps each entry's width: numbers and booleans are at most their page, byte
/// arrays their bytes and `n` ends, which is their PLAIN page (a length an entry), and
/// fixed-length arrays of `w` bytes `wn + 4n`, at most twice the larger of `4n` and `wn`. The
/// room is shared, so the type that grows most bounds it. Each column's copy also holds up to
/// two `Arc` blocks.
pub fn dictionary_copy_bytes(footer: &Footer, dictionary_bytes: usize) -> usize {
    let dictionary_columns = (0..footer.leaves().len()).filter(|&c| {
        (0..footer.row_groups.len()).any(|g| {
            let chunk = footer.chunk(g, c);
            chunk.dictionary.is_some() || chunk.may_use(Encoding::Dictionary)
        })
    });
    let growth = |c: usize| match footer.layout(c).map(|l| l.physical) {
        Ok(Physical::FixedLenByteArray(_)) | Err(_) => 2,
        Ok(_) => 1,
    };
    let (columns, most) = dictionary_columns.fold((0usize, 0usize), |(n, most), c| {
        (n + 1, most.max(growth(c)))
    });
    let arc = 2 * size_of::<usize>() + size_of::<Vec<u8>>();
    let fixed = 2 * arc;
    dictionary_bytes
        .saturating_mul(most)
        .saturating_add(columns.saturating_mul(fixed))
}

/// A row id's value and its present byte.
const ROW_ID_BYTES: usize = std::mem::size_of::<i64>() + 1;

#[cfg(test)]
pub mod fixtures;
#[cfg(test)]
mod tests;
