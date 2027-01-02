//! The scanner's side of a scan: the settings a planner sized for it, and the footer of the
//! chunks it reads. The footer is built from the scan's row groups alone, so the planner that
//! sizes a scan and the node that runs it see the same file.

use std::fmt;

use wcol_parquet::footer::{Chunk, Footer, FooterError, Leaf};
use wcol_parquet::{
    bytes_for, fit_reads, footer_budgets, Budgets, ColumnError, Config, Encoding, Error, Physical,
    Problem, ReadWindow, HEADER_BYTES,
};

use crate::program::codec::push_var;
use crate::program::cursor::Cursor;
use crate::program::error::Malformed;
use crate::tasks::scan::program::absent;
use crate::tasks::scan::program::ingest::IngestGroup;
use wcol_data::catalog::CatalogColumn;
use wcol_data::error::{ErrorClass, WcolError};

/// The most memory a scan may hold ([`scan_bytes`]): what a node can give a scan.
pub const SCAN_BYTES_LIMIT: usize = 60 << 20;

/// The scanner's settings for one scan, besides its columns and batch size. The default holds
/// nothing: a scan not yet sized, or one of nothing.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ScannerSettings {
    pub page_bytes: u64,
    pub dictionary_bytes: u64,
    pub string_bytes: u64,
    /// Read buffers.
    pub window: u32,
    pub read_bytes: u64,
    pub gap_bytes: u64,
    /// The reads the window's bytes make, at most `window`: one and the reads ahead, and the
    /// row groups queued. Fewer than `window` where the window is split a column.
    pub reads: u32,
}

pub fn encode_scanner_settings(settings: &ScannerSettings, out: &mut Vec<u8>) {
    push_var(out, settings.page_bytes);
    push_var(out, settings.dictionary_bytes);
    push_var(out, settings.string_bytes);
    push_var(out, u64::from(settings.window));
    push_var(out, settings.read_bytes);
    push_var(out, settings.gap_bytes);
    push_var(out, u64::from(settings.reads));
}

pub fn decode_scanner_settings(cur: &mut Cursor<'_>) -> Result<ScannerSettings, Malformed> {
    Ok(ScannerSettings {
        page_bytes: cur.var()?,
        dictionary_bytes: cur.var()?,
        string_bytes: cur.var()?,
        window: cur.var_u32()?,
        read_bytes: cur.var()?,
        gap_bytes: cur.var()?,
        reads: cur.var_u32()?,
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

    /// Bytes the copy takes for a byte of a dictionary of any type, at most
    /// ([`dictionary_copy_bytes`]).
    pub fn most_copied(self) -> usize {
        match self {
            Self::Lent => 0,
            Self::Copied => 2,
        }
    }
}

/// How a scan's reads are made: the planner's fetch settings, as the scanner takes them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Reads {
    pub window: u32,
    pub read_bytes: u64,
    pub gap_bytes: u64,
    /// The buffers the window's bytes are split into, where that is more than `window`.
    pub buffers: u32,
}

/// Where a row group is: its job source (object), and its number in that file. Two files of a
/// table number theirs alike, so neither part names one alone.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct RowGroupAt {
    pub source: u16,
    pub row_group: u32,
}

/// The scanner reads one file, so a scan of several gives it their bytes as one address space:
/// each source's from `source << OFFSET_BITS`. No read joins two sources, as a file and the gap
/// a read bridges are far shorter than a source's share ([`address`] checks the file).
pub(super) const OFFSET_BITS: u32 = 48;

/// The scanner's address of `len` bytes at `offset` of `source`; `None` past a source's share.
fn address(source: u16, offset: u64, len: u64) -> Option<u64> {
    let end = offset.checked_add(len)?;
    (end < 1 << (OFFSET_BITS - 1)).then_some(u64::from(source) << OFFSET_BITS | offset)
}

/// The source and offset of a scanner's address.
pub fn source_offset(address: u64) -> (u16, u64) {
    let offset = address & ((1 << OFFSET_BITS) - 1);
    ((address >> OFFSET_BITS) as u16, offset)
}

/// The footer of the chunks a scan reads: its columns, ascending, by its row groups, in its
/// decode order.
pub struct ScanFooter {
    pub footer: Footer,
    /// Each footer column's catalog id.
    pub columns: Vec<u32>,
    /// Where each footer row group is.
    pub row_groups: Vec<RowGroupAt>,
    /// The column the scan fills with each row's id, if it has one.
    pub row_id: Option<u32>,
    /// The pages of the columns its files lack ([`absent`]).
    pub absent: Vec<u8>,
}

impl ScanFooter {
    /// Its columns' names.
    pub fn names(&self) -> Vec<String> {
        let leaves = self.footer.leaves().iter();
        leaves.map(|leaf| leaf.name.clone()).collect()
    }

    /// `error`, of a scan of it ([`describe`]).
    pub fn describe(&self, error: Error) -> WcolError {
        describe(error, &self.names(), &self.row_groups)
    }

    fn unscannable(&self, error: Error) -> Unscannable {
        Unscannable::Scanner(self.describe(error))
    }
}

/// Why a scan's row groups cannot be scanned with the scanner.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Unscannable {
    /// A row group in which the scan does not read a column it reads in another.
    MissingChunk {
        row_group: u32,
        column: u32,
    },
    /// A read of a column the catalog does not have.
    UnknownColumn(u32),
    /// A chunk that ends at 128 TiB or more of its file.
    TooFar {
        row_group: u32,
        column: u32,
    },
    Footer(FooterError),
    /// What the scanner fails with as it sizes the scan: a column or chunk it cannot scan, such
    /// as an LZ4 chunk, or a gzip or ZSTD chunk in a build without its decoder; or settings it
    /// refuses, which are the task's.
    Scanner(WcolError),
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
            Self::TooFar { row_group, column } => write!(
                f,
                "scanner: column {column} of row group {row_group} ends past 128 TiB of its file"
            ),
            Self::Footer(err) => write!(f, "scanner: the scan's footer: {err}"),
            Self::Scanner(err) => err.fmt(f),
            Self::TooLarge { bytes, limit } => write!(
                f,
                "resource limit: the scanner needs {bytes} bytes for the scan before its pages \
                 and dictionaries, and the limit is {limit}"
            ),
        }
    }
}

impl std::error::Error for Unscannable {}

/// A scanner's error's class, as it sizes a scan or runs one: memory is infrastructure's (a
/// read that fails never reaches the scanner: its host ends the task with the read's own
/// error); a column or chunk it does not decode, and one past what the scan's
/// buffers hold, are WCOL's limits on a valid file; any other column's problem, the file is
/// invalid; and settings or row groups it refuses are the task's own, a bug.
fn error_class(error: Error) -> ErrorClass {
    match error {
        Error::OutOfMemory => ErrorClass::Retryable,
        Error::Unsupported { .. } => ErrorClass::Refused,
        Error::Column(ColumnError { problem, .. }) => match problem {
            Problem::Room(_)
            | Problem::HeaderTooLarge
            | Problem::ValueTooLong
            | Problem::Malformed(wcol_parquet::Malformed::Encoding(_)) => ErrorClass::Refused,
            Problem::Malformed(_) | Problem::Rows | Problem::Bytes | Problem::DictionaryOrder => {
                ErrorClass::BadInput
            }
        },
        Error::Config(_) | Error::RowGroups => ErrorClass::Bug,
    }
}

/// The scanner's `error` for whoever has the file: its class ([`error_class`]), and what is wrong
/// and where, the column by its name in `names` and the row group by its number in the file, which
/// is the error's source.
pub fn describe(error: Error, names: &[String], row_groups: &[RowGroupAt]) -> WcolError {
    let row_group = match error {
        Error::Column(ColumnError { row_group, .. }) => row_groups.get(row_group),
        Error::Unsupported { row_group, .. } => row_group.and_then(|at| row_groups.get(at)),
        Error::OutOfMemory | Error::Config(_) | Error::RowGroups => None,
    };
    let place = |column: usize| {
        let name = names.get(column).map_or("?", String::as_str);
        match row_group {
            Some(at) => format!("column '{name}' in row group {}", at.row_group),
            None => format!("column '{name}'"),
        }
    };
    let message = match error {
        Error::Column(ColumnError {
            column,
            page,
            problem,
            ..
        }) => {
            let (_, page) = source_offset(page);
            let place = place(column);
            format!("{place}, page at byte {page} of the file: {problem}")
        }
        Error::Unsupported { column, why, .. } => format!("{}: {why}", place(column)),
        Error::OutOfMemory => "there is not enough memory to read the file".into(),
        Error::Config(_) | Error::RowGroups => format!("scanner: {error:?}"),
    };
    let described = WcolError::new(error_class(error), message);
    match row_group {
        Some(at) => described.of_source(at.source),
        None => described,
    }
}

/// What the scanner does not scan of a valid file is refused, and its own errors keep their
/// class ([`error_class`]); groups that are no footer are their planner's bug, which checked
/// the file's.
impl From<Unscannable> for WcolError {
    fn from(err: Unscannable) -> Self {
        let class = match err {
            Unscannable::Scanner(error) => return error,
            Unscannable::TooLarge { .. } | Unscannable::TooFar { .. } => ErrorClass::Refused,
            Unscannable::MissingChunk { .. }
            | Unscannable::UnknownColumn(_)
            | Unscannable::Footer(_) => ErrorClass::Bug,
        };
        WcolError::new(class, err.to_string())
    }
}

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
                logical: column.logical,
                max_def: column.max_def,
                max_rep: column.max_rep,
            })
        })
        .collect::<Result<Vec<_>, Unscannable>>()?;
    let mut chunks = Vec::with_capacity(groups.len() * columns.len());
    let mut absent = Vec::with_capacity(absent::pages_bytes(groups));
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
            if chunk.is_absent() && group.rows > 0 {
                chunks.push(absent_chunk(&mut absent, group, column, catalog)?);
                continue;
            }
            let len = u64::from(chunk.length);
            let start = address(group.source, chunk.offset, len).ok_or(Unscannable::TooFar {
                row_group: group.row_group,
                column,
            })?;
            chunks.push(Chunk {
                start,
                len,
                uncompressed: chunk.uncompressed,
                dictionary: chunk.dictionary_bytes,
                codec: chunk.codec,
                encodings: chunk.encodings,
                page_ranges: chunk.page_ranges,
            });
        }
    }
    let rows = groups.iter().map(|group| group.rows).collect();
    let footer = Footer::new(leaves, rows, chunks).map_err(Unscannable::Footer)?;
    Ok(ScanFooter {
        footer,
        columns,
        row_groups: groups
            .iter()
            .map(|group| RowGroupAt {
                source: group.source,
                row_group: group.row_group,
            })
            .collect(),
        row_id,
        absent,
    })
}

/// The chunk of `column`, which `group`'s file lacks, its pages put in `pages`. Only an optional
/// column has levels to say that it is NULL by.
fn absent_chunk(
    pages: &mut Vec<u8>,
    group: &IngestGroup,
    column: u32,
    catalog: &[CatalogColumn],
) -> Result<Chunk, Unscannable> {
    let (row_group, of) = (group.row_group, &catalog[column as usize]);
    let value = match group.constants.iter().find(|(leaf, _)| *leaf == column) {
        Some((_, Some(value))) => Some(&value[..]),
        None if of.max_def > 0 => None,
        None | Some((_, None)) => return Err(Unscannable::MissingChunk { row_group, column }),
    };
    absent::chunk(pages, of, group.rows, value).ok_or(Unscannable::Footer(FooterError::Rows))
}

/// The scanner's room for pages, dictionaries and strings.
pub fn scan_budgets(scan: &ScannerSettings) -> Budgets {
    let size = |bytes: u64| usize::try_from(bytes).unwrap_or(usize::MAX);
    Budgets {
        page_bytes: size(scan.page_bytes),
        dictionary_bytes: size(scan.dictionary_bytes),
        string_bytes: size(scan.string_bytes),
    }
}

/// The scanner's config for a scan of every column of its footer, `columns` of them.
/// It queues as many row groups as its window's bytes make reads, and reads ahead all but one
/// of them, however many buffers hold them.
pub fn scan_config(scan: &ScannerSettings, columns: usize, batch_rows: usize) -> Config {
    let budgets = scan_budgets(scan);
    let window = scan.window as usize;
    let reads = (scan.reads.min(scan.window) as usize).max(1);
    Config {
        columns: (0..columns).collect(),
        batch_rows,
        page_bytes: budgets.page_bytes,
        dictionary_bytes: budgets.dictionary_bytes,
        string_bytes: budgets.string_bytes,
        window,
        ahead: reads - 1,
        read_bytes: usize::try_from(scan.read_bytes).unwrap_or(usize::MAX),
        gap_bytes: scan.gap_bytes,
        header_bytes: HEADER_BYTES,
        queued_row_groups: reads,
    }
}

/// Size the scanner's scan of `footer` in at most `limit` bytes ([`bytes_for`]): its reads
/// within those given, as few and as small buffers as its chunks need ([`fit_reads`]), its
/// string buffer as the footer bounds it, and its pages and dictionaries in what
/// that leaves, its pages up to the footer's bound and its dictionaries up to what they
/// likely need ([`wanted`]).
///
/// The footer bounds a page only by its whole chunk, which holds many pages, and a dictionary
/// by what its page on disk could decompress to, so neither waits for its bound. Where both do
/// not fit, the read window first gives up buffers, as few as leave both their bounds: a
/// smaller window only reads ahead less, where a page over its budget asks the host for the rest
/// when it comes, and fails the scan if refused (`NeedRoom`), as a file of one page a chunk may at
/// its bound. Where one buffer still leaves them short, the window keeps as many buffers as leave
/// both what they likely need (`likely`), or one. The pages then get at most half the room, but
/// leave the dictionaries their likely need; where the room holds less than both likely needs, the
/// two share it in proportion to them. The dictionaries get what the pages leave, and the pages
/// then what the dictionaries leave. An error if the scan needs `limit` before its pages and
/// dictionaries, or the scanner cannot scan it.
///
/// The scan is charged a copy of its dictionaries only if it makes one (`dictionaries`), so a
/// combine scan's dictionaries get the room a rows scan's copy takes.
pub fn size_scan(
    footer: &ScanFooter,
    reads: Reads,
    batch_rows: usize,
    dictionaries: Dictionaries,
    limit: usize,
) -> Result<ScannerSettings, Unscannable> {
    let bounds = wanted(footer, bounds(footer, reads)?)?;
    let bytes = |scan: &ScannerSettings| scan_bytes(footer, scan, batch_rows, dictionaries);
    let at = |scan: ScannerSettings, window: u32| ScannerSettings { window, ..scan };
    let most_buffers = |scan: ScannerSettings| {
        for window in (1..=scan.window).rev() {
            if bytes(&at(scan, window))? <= limit {
                return Ok(Some(window));
            }
        }
        Ok::<_, Unscannable>(None)
    };
    // The most buffers that leave the pages and dictionaries their bounds, if any do.
    if let Some(window) = most_buffers(bounds)? {
        return Ok(at(bounds, window));
    }
    // Else the most that leave them their likely needs, or one.
    let likely = likely(footer, bounds)?;
    let fixed = ScannerSettings {
        page_bytes: 0,
        dictionary_bytes: 0,
        ..at(bounds, most_buffers(likely)?.unwrap_or(1))
    };
    let held = bytes(&fixed)?;
    if held >= limit {
        return Err(Unscannable::TooLarge { bytes: held, limit });
    }
    let room = limit - held;
    let size = |bytes: u64| usize::try_from(bytes).unwrap_or(usize::MAX);
    // The dictionaries' charge grows in steps with their budget (`bytes_for`), so it is
    // searched; the pages' charge is exactly their budget.
    let charge = |dictionary_bytes: usize| {
        let scan = ScannerSettings {
            dictionary_bytes: dictionary_bytes as u64,
            ..fixed
        };
        Ok(bytes(&scan)? - held)
    };
    let likely_pages = size(likely.page_bytes);
    let likely_charge = charge(size(likely.dictionary_bytes))?;
    let both = likely_pages.saturating_add(likely_charge);
    let page_room = if both <= room {
        (room / 2).min(room - likely_charge)
    } else {
        // `both` is more than `room`, so not 0, and the share is less than `room`.
        (room as u128 * likely_pages as u128 / both as u128) as usize
    };
    let dictionary_room = room - size(bounds.page_bytes).min(page_room);
    let dictionary_bytes = largest(size(bounds.dictionary_bytes), |dictionary_bytes| {
        Ok(charge(dictionary_bytes)? <= dictionary_room)
    })?;
    Ok(ScannerSettings {
        page_bytes: bounds
            .page_bytes
            .min((room - charge(dictionary_bytes)?) as u64),
        dictionary_bytes: dictionary_bytes as u64,
        ..fixed
    })
}

/// `bounds` with its dictionaries at what they likely need ([`likely`]) where that is less, and
/// its pages too where the footer gives no size of a chunk: the most a scan reserves for them. The
/// footer bounds a dictionary by what its page could decompress to, three to ten times what
/// ClickBench's dictionaries take, and a scan's computed columns charge their dictionaries again,
/// so the bound took room from every reducer while it stayed empty. A dictionary past it, twice
/// the size at which writers close a dictionary page, asks the host for the rest when it comes.
/// Without a chunk's size the pages' bound is as loose, up to 2 GiB for ZSTD, and a larger page
/// asks too.
fn wanted(footer: &ScanFooter, bounds: ScannerSettings) -> Result<ScannerSettings, Unscannable> {
    let likely = likely(footer, bounds)?;
    Ok(match footer.footer.sizes_every_chunk() {
        true => ScannerSettings {
            dictionary_bytes: likely.dictionary_bytes,
            ..bounds
        },
        false => likely,
    })
}

/// A scan of `footer` with its pages and dictionaries at the footer's bounds
/// ([`footer_budgets`]), and the reads it needs within those given ([`fit_reads`]).
fn bounds(footer: &ScanFooter, reads: Reads) -> Result<ScannerSettings, Unscannable> {
    let columns: Vec<usize> = (0..footer.columns.len()).collect();
    let budgets =
        footer_budgets(&footer.footer, &columns).map_err(|error| footer.unscannable(error))?;
    let most = ReadWindow {
        buffers: reads.window as usize,
        read_bytes: usize::try_from(reads.read_bytes).unwrap_or(usize::MAX),
    };
    let fit = fit_reads(&footer.footer, &columns, most, reads.gap_bytes)
        .map_err(|error| footer.unscannable(error))?;
    // The same bytes in more, smaller buffers, where the scan asks for them.
    let buffers = (reads.buffers as usize).max(fit.buffers);
    let read_bytes = (fit.buffers * fit.read_bytes / buffers).max(1);
    Ok(ScannerSettings {
        page_bytes: budgets.page_bytes as u64,
        dictionary_bytes: budgets.dictionary_bytes as u64,
        string_bytes: budgets.string_bytes as u64,
        // At most the window given or the buffers asked for, so it fits in a u32.
        window: buffers as u32,
        read_bytes: read_bytes as u64,
        gap_bytes: reads.gap_bytes,
        reads: fit.buffers as u32,
    })
}

/// The most a writer likely puts in one page or dictionary page: parquet-mr, Arrow and
/// arrow-rs close each at 1 MiB unless told otherwise, and a page can pass that by a value.
const LIKELY_PAGE_BYTES: usize = 2 << 20;

/// `bounds`, a scan of `footer`, with its pages and dictionaries at what they likely need at
/// once, where that is less: each column's footer bounds, at most [`LIKELY_PAGE_BYTES`] each.
/// The footer bounds a column's pages by its whole chunk, five to a hundred times its largest
/// page in ClickBench's file.
fn likely(footer: &ScanFooter, bounds: ScannerSettings) -> Result<ScannerSettings, Unscannable> {
    let (pages, dictionaries) = (0..footer.columns.len())
        .try_fold((0usize, 0usize), |(pages, dictionaries), column| {
            let column = footer_budgets(&footer.footer, &[column])?;
            Ok::<_, Error>((
                pages.saturating_add(column.page_bytes.min(LIKELY_PAGE_BYTES)),
                dictionaries.saturating_add(column.dictionary_bytes.min(LIKELY_PAGE_BYTES)),
            ))
        })
        .map_err(|error| footer.unscannable(error))?;
    Ok(ScannerSettings {
        page_bytes: bounds.page_bytes.min(pages as u64),
        dictionary_bytes: bounds.dictionary_bytes.min(dictionaries as u64),
        ..bounds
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

/// The memory a scan of every column of `footer` with `scan` holds: the scanner's
/// ([`bytes_for`]), its copy of a row group's dictionaries if it makes one
/// ([`Dictionaries::copy_bytes`]), and the row-id column.
pub fn scan_bytes(
    footer: &ScanFooter,
    scan: &ScannerSettings,
    batch_rows: usize,
    dictionaries: Dictionaries,
) -> Result<usize, Unscannable> {
    let config = scan_config(scan, footer.columns.len(), batch_rows);
    let scanner = bytes_for(&footer.footer, &config).map_err(|error| footer.unscannable(error))?;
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
        (0..footer.row_groups().len()).any(|g| {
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
