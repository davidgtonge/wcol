//! WCOL scanner v2: decodes Parquet column chunks into batches, with memory bounded by one
//! scan-wide budget and sized exactly when the scanner is built.
//!
//! Sans-I/O. The host performs the reads the scanner asks for, into buffers the scanner lends
//! it by operation id ([`Scanner::read_buffer`]), and reports each completion by that id. Pure
//! kernels decode bytes into caller-provided buffers; [`Scanner::step`] drives them. See `docs/scanner.md`, and the plan
//! and its phases in `docs/scanner-v2-plan.md` at the repository root.
#![forbid(unsafe_code)]

pub mod arena;
mod bytes;
mod clock;
pub mod codec;
pub mod column;
pub mod counters;
pub mod decode;
pub mod delta;
pub mod dispatch;
pub mod encoding;
pub mod footer;
pub mod levels;
pub mod page;
pub mod predicate;
pub mod schedule;
pub mod selection;
pub mod state;
#[cfg(test)]
mod testing;

use std::collections::TryReserveError;
use std::ops::Range;

use arena::Arena;
use codec::Decompressor;
use column::{
    ChunkReader, ColumnError, Context, Dictionaries, Entries, Fill, IdRoom, Load, Output, Problem,
};
use encoding::{Encoding, Physical};
use footer::{Footer, Unsupported};
use schedule::{Buffer, Chunk, Limits, Next, Op, Read};
use wcol_predicate::{CompiledPredicate, Filter};

pub use clock::SourceNs;
pub use counters::Counters;
pub use state::{plan_fusion, ColumnRole, Fusion, FusionPlan, PageKernel};
pub use wcol_predicate::{CmpOp as PredCmpOp, ColumnKind, ColumnMeta, PredicateSpec, ScalarSpec};

/// What a scan decodes, and the memory it may use. [`bytes_for`] is the sum.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Config {
    /// The columns to decode, by index in the file, ascending.
    pub columns: Vec<usize>,
    /// The most rows a batch holds.
    pub batch_rows: usize,
    /// The page arena, holding each planned column's current page, decompressed.
    pub page_bytes: usize,
    /// A row group's dictionaries.
    pub dictionary_bytes: usize,
    /// Byte-array values, split afresh for each row group into a region for each column that
    /// may need one (see [`string_share`]).
    pub string_bytes: usize,
    /// The most reads in flight, each into a buffer of `read_bytes`.
    pub window: usize,
    /// The most buffers holding only bytes read ahead; below `window`.
    pub ahead: usize,
    pub read_bytes: usize,
    /// The widest gap between adjacent chunks that one read bridges.
    pub gap_bytes: u64,
    /// The longest page header.
    pub header_bytes: usize,
    /// The most row groups held at once: the one being decoded, and those read ahead. At least
    /// `window`, so that reading ahead can fill it: a row group is asked for only once another
    /// is decoded, which waits on its reads.
    pub queued_row_groups: usize,
}

/// Why a scan fails.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    /// A setting that cannot work.
    Config(Setting),
    /// A planned column, or one of its chunks, that v2 cannot decode; `row_group` is `None`
    /// for the column itself.
    Unsupported {
        column: usize,
        row_group: Option<usize>,
        why: Unsupported,
    },
    /// The scan's memory could not be allocated.
    OutOfMemory,
    Column(ColumnError),
    /// The host failed this read.
    Read(Op),
    /// Row groups given that the file does not have, none, more than the room asked for, or
    /// after there were to be no more.
    RowGroups,
}

/// A setting that cannot work.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Setting {
    /// Columns not ascending, or not in the file.
    Columns,
    BatchRows,
    Window,
    /// Not below the window.
    Ahead,
    ReadBytes,
    /// No room for a page header.
    HeaderBytes,
    QueuedRowGroups,
    /// Fused predicates did not compile.
    Fusion,
}

impl From<TryReserveError> for Error {
    fn from(_: TryReserveError) -> Self {
        Self::OutOfMemory
    }
}

impl From<ColumnError> for Error {
    fn from(error: ColumnError) -> Self {
        Self::Column(error)
    }
}

/// What the host tells the scanner.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Event<'a> {
    Poll,
    /// The read's buffer is filled.
    Done(Op),
    /// The read could not be done. The scan fails.
    Failed(Op),
    /// Row groups to scan, at least one and at most the room asked for, in any later step.
    RowGroups(&'a [usize]),
    /// No more row groups will be given.
    NoMoreRowGroups,
}

/// What the scanner asks of the host.
#[derive(Debug)]
pub enum Action<'a> {
    /// Read `len` bytes of the file from `offset` into [`Scanner::read_buffer`] for `op`, at
    /// any time before saying [`Event::Done`] with `op`.
    Read {
        op: Op,
        offset: u64,
        len: usize,
    },
    /// The next rows, lent until the next step.
    Batch(Batch<'a>),
    /// Give up to `room` row groups, or say there are no more.
    NeedRowGroups {
        room: usize,
    },
    /// Reads are in flight, or row groups asked for, and nothing else can be done.
    Wait,
    Done,
    /// The scan failed: every later step says so again.
    Failed(Error),
}

/// A batch's rows of one column, in the engine's shapes, each slice of the batch's rows: its
/// values, or its dictionary ids. Whether each row is present (1) or NULL (0) is `present`; a
/// NULL row's value is zero, or empty, and its id 0.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Column<'a> {
    /// Booleans, INT32 and INT64.
    Int64 {
        values: &'a [i64],
        present: &'a [u8],
    },
    /// FLOAT and DOUBLE.
    Double {
        values: &'a [f64],
        present: &'a [u8],
    },
    /// Byte arrays: packed (`lengths` is `None`, `offsets` has one more entry than rows)
    /// or lent from a pinned page (`lengths` is `Some`, `offsets` are starts in `bytes`).
    Bytes {
        offsets: &'a [u32],
        lengths: Option<&'a [u32]>,
        bytes: &'a [u8],
        present: &'a [u8],
    },
    /// Dictionary ids, and the dictionary they index.
    Ids {
        ids: &'a [u32],
        present: &'a [u8],
        dictionary: Entries<'a>,
    },
}

impl<'a> Column<'a> {
    /// Whether each row is present (1) or NULL (0).
    pub fn present(&self) -> &'a [u8] {
        match *self {
            Column::Int64 { present, .. }
            | Column::Double { present, .. }
            | Column::Bytes { present, .. }
            | Column::Ids { present, .. } => present,
        }
    }
}

/// A batch: `rows` rows of row group `row_group`, in each planned column.
pub struct Batch<'a> {
    pub row_group: usize,
    pub rows: usize,
    outputs: &'a [Output],
    columns: &'a [ChunkReader],
    dictionaries: &'a Dictionaries,
    strings: &'a [u8],
    regions: &'a [Range<usize>],
    arena: &'a Arena,
    selection: Option<&'a [u32]>,
}

impl std::fmt::Debug for Batch<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self {
            row_group, rows, ..
        } = self;
        write!(f, "Batch {{ row_group: {row_group}, rows: {rows} }}")
    }
}

impl<'a> Batch<'a> {
    /// Planned column `k`'s rows, lent as long as the batch is: a host may keep views of
    /// every column without keeping the `Batch`.
    pub fn column(&self, k: usize) -> Column<'a> {
        let strings: &'a [u8] = self.strings;
        let outputs: &'a [Output] = self.outputs;
        let columns: &'a [ChunkReader] = self.columns;
        let dictionary = columns[k].dictionary(self.dictionaries);
        let page = columns[k].page(self.arena);
        outputs[k].view(
            self.rows,
            &strings[self.regions[k].clone()],
            page,
            dictionary,
        )
    }

    /// Packed selection of this batch when fusion is enabled.
    pub fn selection(&self) -> Option<&'a [u32]> {
        self.selection
    }
}

/// Whether row groups can be asked for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Supply {
    Open,
    Asked,
    Ended,
}

/// Where the batch being built is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Progress {
    /// No row group is being decoded.
    Idle,
    /// The batch rule is at column `order[at]`, with the batch at most `rows` rows.
    Filling { at: usize, rows: usize },
    /// A batch of `rows` rows is lent; the next step keeps the rows past it.
    Lent { rows: usize },
}

/// What a step decided, before anything is lent.
enum Step {
    Read(Read),
    Batch { rows: usize },
    NeedRowGroups { room: usize },
    Wait,
    Done,
}

/// A scan of one file, driven by [`Scanner::step`].
pub struct Scanner {
    footer: Footer,
    config: Config,
    supply: Supply,
    /// Row groups given, in order; the first is being decoded.
    row_groups: Vec<usize>,
    /// Their planned columns' chunks, row group by row group, each in planned order. A row
    /// group of no rows has empty chunks: none of its bytes are read.
    chunks: Vec<Chunk>,
    /// The first row group's columns, and its rows given in batches.
    columns: Vec<ChunkReader>,
    done: u64,
    /// The order the batch rule fills columns in: the first `bytes_columns` hold byte arrays.
    order: Vec<usize>,
    bytes_columns: usize,
    outputs: Vec<Output>,
    /// `string_bytes`, and each planned column's region of it in the row group being decoded.
    strings: Vec<u8>,
    regions: Vec<Range<usize>>,
    progress: Progress,
    /// Columns waiting for a page, the head loading.
    queue: Vec<usize>,
    arena: Arena,
    dictionaries: Dictionaries,
    decompressor: Decompressor,
    header: Vec<u8>,
    buffers: Vec<Buffer>,
    /// `window` buffers of `read_bytes`, back to back.
    data: Vec<u8>,
    next_op: u64,
    drops: u64,
    failed: Option<Error>,
    fusion: state::Fusion,
    selection: selection::Selection,
    fallback: Vec<Filter>,
    counters: Counters,
    source_ns: clock::SourceNs,
}

/// What [`Scanner::new`] allocates for `config`, exactly: the scan's whole memory.
pub fn bytes_for(footer: &Footer, config: &Config) -> Result<usize, Error> {
    reservation(footer, config).map(|r| r.total())
}

/// What [`Scanner::new`] allocates for `config`, by what holds it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Reservation {
    /// The page arena.
    pub pages: usize,
    /// A row group's dictionaries, their byte-array ends and their acceptance bytes.
    pub dictionaries: usize,
    /// The string buffer.
    pub strings: usize,
    /// Each column's batch of values, ids and present bytes, and the batch selection.
    pub outputs: usize,
    /// The read window's buffers.
    pub reads: usize,
    /// The page header buffer.
    pub header: usize,
    /// Per-column and per-row-group state.
    pub bookkeeping: usize,
}

impl Reservation {
    pub fn total(&self) -> usize {
        [
            self.pages,
            self.dictionaries,
            self.strings,
            self.outputs,
            self.reads,
            self.header,
            self.bookkeeping,
        ]
        .into_iter()
        .fold(0, usize::saturating_add)
    }
}

/// [`bytes_for`], by part.
pub fn reservation(footer: &Footer, config: &Config) -> Result<Reservation, Error> {
    check(footer, config)?;
    let n = config.columns.len();
    let output = |&column: &usize| {
        let (physical, rows) = (physical(footer, column), config.batch_rows);
        Output::bytes_for(physical, rows, id_room(footer, column))
    };
    let sum = |parts: &[usize]| parts.iter().copied().fold(0, usize::saturating_add);
    Ok(Reservation {
        pages: Arena::bytes_for(config.page_bytes, n),
        dictionaries: Dictionaries::bytes_for(config.dictionary_bytes),
        strings: config.string_bytes,
        outputs: sum(&[
            config
                .columns
                .iter()
                .map(output)
                .fold(0, usize::saturating_add),
            selection::words_for(config.batch_rows).saturating_mul(size_of::<u32>()),
        ]),
        reads: sum(&[
            bytes::<Buffer>(config.window),
            config.window.saturating_mul(config.read_bytes),
        ]),
        header: config.header_bytes,
        bookkeeping: sum(&[
            bytes::<Output>(n),
            bytes::<Range<usize>>(n),
            bytes::<ChunkReader>(n),
            // The fill order and the load queue.
            bytes::<usize>(n).saturating_mul(2),
            bytes::<Chunk>(n.saturating_mul(config.queued_row_groups)),
            bytes::<usize>(config.queued_row_groups),
        ]),
    })
}

/// Column `column`'s output has room for dictionary ids if its footer says its pages may hold
/// them in a row group that is read: one of some rows.
fn id_room(footer: &Footer, column: usize) -> IdRoom {
    let ids = |g| footer.chunk(g, column).may_use(Encoding::Dictionary);
    match read_row_groups(footer).any(ids) {
        true => IdRoom::Rows,
        false => IdRoom::None,
    }
}

/// The row groups a scan reads: those of some rows.
fn read_row_groups(footer: &Footer) -> impl Iterator<Item = usize> + Clone + '_ {
    (0..footer.row_groups.len()).filter(|&g| footer.row_groups[g] > 0)
}

fn bytes<T>(len: usize) -> usize {
    len.saturating_mul(size_of::<T>())
}

/// A planned column's physical type: [`check_columns`] found its layout supported.
fn physical(footer: &Footer, column: usize) -> Physical {
    let layout = footer.columns[column].layout;
    layout.expect("checked").physical
}

fn keep_row(pass: bool, negated: bool, valid: bool) -> bool {
    valid && if negated { !pass } else { pass }
}

fn apply_int_present(pred: &wcol_predicate::IntPred, negated: bool, v: i64, present: u8) -> bool {
    keep_row(pred.test(v), negated, present != 0)
}

fn physical_tag(physical: Physical) -> i32 {
    match physical {
        Physical::Boolean => 0,
        Physical::Int32 => 1,
        Physical::Int64 => 2,
        Physical::Float => 4,
        Physical::Double => 5,
        Physical::ByteArray => 6,
        Physical::FixedLenByteArray(_) => 7,
    }
}

fn holds_bytes(physical: Physical) -> bool {
    matches!(
        physical,
        Physical::ByteArray | Physical::FixedLenByteArray(_)
    )
}

/// The page arena, dictionary and string budgets a scan of `columns` needs, from the footer
/// alone, as a planner sizes them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Budgets {
    pub page_bytes: usize,
    pub dictionary_bytes: usize,
    /// [`STRING_BYTES`] if some column may claim the string buffer ([`string_share`]), else 0.
    pub string_bytes: usize,
}

/// A scan's string buffer, when it has one. Strings fill a batch before numbers, so a smaller
/// buffer only cuts batches short; it must still hold the longest value in each column's
/// region, which a column whose chunk is no larger than an equal part of it always does. 4 MiB is the rule the examples measured with (`docs/scanner.md`); the footer gives
/// no longest value to size it from.
pub const STRING_BYTES: usize = 4 << 20;

/// A scan's header buffer, which holds a page header cut between two reads. A longer header is
/// an error, and statistics can make a header long, so it is far larger than the test files'
/// largest (70 bytes) and still small beside the rest of a scan.
pub const HEADER_BYTES: usize = 64 << 10;

/// The read window a scan of `columns` needs, within `window` buffers of `read_bytes`: as
/// `(window, read_bytes)`. A read never runs past a run of a row group's chunks adjacent in the
/// file (gaps of at most `gap_bytes`), so no buffer needs more than the longest run, and the
/// window needs no more buffers than all row groups' runs take reads: reading ahead across row
/// groups keeps its concurrency, and a scan with little to read does not hold all of `window`.
/// With nothing to read, one byte of one buffer.
pub fn fit_reads(
    footer: &Footer,
    columns: &[usize],
    window: usize,
    read_bytes: usize,
    gap_bytes: u64,
) -> Result<(usize, usize), Error> {
    check_columns(footer, columns)?;
    let runs = |g: usize| {
        let mut spans: Vec<(u64, u64)> = columns
            .iter()
            .map(|&c| footer.chunk(g, c))
            .map(|chunk| (chunk.start, chunk.start.saturating_add(chunk.len)))
            .collect();
        spans.sort_unstable();
        let mut runs: Vec<(u64, u64)> = Vec::with_capacity(spans.len());
        for (start, end) in spans {
            match runs.last_mut() {
                Some(run) if start >= run.1 && start - run.1 <= gap_bytes => run.1 = end,
                _ => runs.push((start, end)),
            }
        }
        runs.into_iter().map(|(start, end)| end - start)
    };
    let longest = read_row_groups(footer).flat_map(runs).max().unwrap_or(1);
    let read_bytes = read_bytes
        .min(usize::try_from(longest).unwrap_or(usize::MAX))
        .max(1);
    let reads = |g: usize| {
        runs(g)
            .map(|len| usize::try_from(len.div_ceil(read_bytes as u64)).unwrap_or(usize::MAX))
            .fold(0, usize::saturating_add)
    };
    let total = read_row_groups(footer)
        .map(reads)
        .fold(0, usize::saturating_add);
    Ok((window.min(total).max(1), read_bytes))
}

/// The budgets a scan of `columns` needs in the row group that needs the most, from the footer
/// alone, so that any file the footer describes fits:
///
/// - each page at most its chunk's uncompressed size, or twice that where the column's type and
///   the footer allow DELTA_BYTE_ARRAY, whose pages keep their previous value beside them in the
///   arena;
/// - each dictionary at most that size, and at most what its page on disk can decompress to
///   ([`dictionary_bound`]), times how many times its page's size the dictionary budget charges
///   it ([`entry_factor`]).
///
/// Row groups of no rows are not read, so need nothing.
///
/// A page cannot be bounded tighter than its chunk without reading the file, and a chunk holds
/// many pages, so the page budget is loose: a planner with a memory limit may give pages less
/// ([`Problem::PageTooLarge`](column::Problem::PageTooLarge) if one does not fit).
pub fn footer_budgets(footer: &Footer, columns: &[usize]) -> Result<Budgets, Error> {
    check_columns(footer, columns)?;
    let mut most = (0usize, 0usize);
    for g in read_row_groups(footer) {
        let mut group = (0usize, 0usize);
        for &c in columns {
            let (chunk, physical) = (footer.chunk(g, c), physical(footer, c));
            let size = usize::try_from(chunk.uncompressed).unwrap_or(usize::MAX);
            let delta = Encoding::DeltaByteArray;
            let delta = encoding::supported(physical, delta) && chunk.may_use(delta);
            let page = size.saturating_mul(if delta { 2 } else { 1 });
            let dictionary = dictionary_bound(&chunk, size).saturating_mul(entry_factor(physical));
            group = (
                group.0.saturating_add(page),
                group.1.saturating_add(dictionary),
            );
        }
        most = (most.0.max(group.0), most.1.max(group.1));
    }
    let claims = |&c: &usize| read_row_groups(footer).any(|g| string_share(footer, g, c).is_some());
    Ok(Budgets {
        page_bytes: most.0,
        dictionary_bytes: most.1,
        string_bytes: if columns.iter().any(claims) {
            STRING_BYTES
        } else {
            0
        },
    })
}

/// The most a chunk's dictionary page can decompress to, given its chunk's decompressed `size`:
/// what its page on disk can decompress to where the footer places it. Without a dictionary
/// offset, a chunk whose data pages may use a dictionary may still begin with one (some writers
/// point the data page offset at it), so it may be the whole chunk; else there is none.
fn dictionary_bound(chunk: &footer::Chunk, size: usize) -> usize {
    match chunk.dictionary {
        Some(page) => {
            let most = chunk
                .codec
                .ok()
                .and_then(|codec| codec.most_decompressed(page));
            most.map_or(size, |most| {
                size.min(usize::try_from(most).unwrap_or(usize::MAX))
            })
        }
        None if chunk.may_use(Encoding::Dictionary) => size,
        None => 0,
    }
}

/// How many times its page's size a dictionary's charge can be: the charge is the larger of
/// that size and 4 bytes an entry, and an entry takes a bit in a PLAIN boolean page, `n` bytes
/// for a fixed-length byte array of `n`, and at least 4 bytes for any other type.
fn entry_factor(physical: Physical) -> usize {
    match physical {
        Physical::Boolean => 32,
        Physical::FixedLenByteArray(n) => 4usize.div_ceil(n.max(1)),
        _ => 1,
    }
}

/// Column `column`'s claim on the string buffer in row group `row_group`: its chunk's
/// uncompressed size, if its data pages may hold values that are packed rather than lent, as
/// the footer says: a byte array's DELTA_LENGTH_BYTE_ARRAY or DELTA_BYTE_ARRAY values, or any
/// fixed-length array's values. PLAIN byte arrays are lent from their page, and dictionary ids
/// stay ids, so neither claims. A footer that does not say claims. A column with no claim gets
/// no region; a scan in which no column claims any needs no `string_bytes`. Panics if either
/// index is out of range.
pub fn string_share(footer: &Footer, row_group: usize, column: usize) -> Option<u64> {
    let chunk = footer.chunk(row_group, column);
    let packed: &[Encoding] = match footer.columns[column].layout.map(|l| l.physical) {
        Ok(Physical::ByteArray) => &[Encoding::DeltaLengthByteArray, Encoding::DeltaByteArray],
        Ok(Physical::FixedLenByteArray(_)) => &[Encoding::Plain, Encoding::DeltaByteArray],
        _ => &[],
    };
    let claims = packed.iter().any(|&e| chunk.may_use(e));
    claims.then_some(chunk.uncompressed)
}

/// Split `bytes` into `regions`, one for each share, back to back: shares of `None` get none.
/// A share no larger than an equal part of `bytes` first gets all of its size: no value is
/// longer than its chunk, so that column always holds its values, however large the others'
/// chunks. The rest goes to every share in proportion to its size, so that their columns fill
/// about the same rows, and the last region ends at `bytes`. Larger shares get no floor, so a
/// file of no small chunks splits by size alone. Allocates nothing given room for every share.
fn split(
    bytes: usize,
    shares: impl Iterator<Item = Option<u64>> + Clone,
    regions: &mut Vec<Range<usize>>,
) {
    let equal = bytes
        .checked_div(shares.clone().flatten().count())
        .unwrap_or(0);
    let floor = |share: Option<u64>| {
        let size = share.and_then(|s| usize::try_from(s).ok());
        size.filter(|&size| size <= equal).unwrap_or(0)
    };
    // At most `bytes`, as each floor is at most an equal part of it.
    let rest = bytes - shares.clone().map(floor).sum::<usize>();
    let total: u128 = shares.clone().flatten().map(u128::from).sum();
    // Sums scaled to below 2^64, so that `rest` times one fits a u128.
    let scale = 64u32.saturating_sub(total.leading_zeros());
    let (mut sum, mut floors, mut start) = (0u128, 0, 0);
    regions.clear();
    regions.extend(shares.map(|share| {
        sum += u128::from(share.unwrap_or(0));
        floors += floor(share);
        // At most `rest`, as `sum` is at most `total`, and all of it at the last share.
        let fraction = (sum >> scale, total >> scale);
        let end = floors
            + (rest as u128 * fraction.0)
                .checked_div(fraction.1)
                .unwrap_or(0) as usize;
        let region = start..end;
        start = end;
        region
    }));
}

/// Check that `config` can work on `footer`'s file, and that every planned column and chunk
/// can be decoded.
fn check(footer: &Footer, config: &Config) -> Result<(), Error> {
    check_columns(footer, &config.columns)?;
    let fail = |setting| Err(Error::Config(setting));
    match config {
        Config { batch_rows: 0, .. } => return fail(Setting::BatchRows),
        Config { window: 0, .. } => return fail(Setting::Window),
        Config { ahead, window, .. } if ahead >= window => return fail(Setting::Ahead),
        Config { read_bytes: 0, .. } => return fail(Setting::ReadBytes),
        Config {
            header_bytes: 0, ..
        } => return fail(Setting::HeaderBytes),
        Config {
            queued_row_groups: 0,
            ..
        } => return fail(Setting::QueuedRowGroups),
        _ => {}
    }
    Ok(())
}

/// Check that this build decompresses every chunk of `columns`, which [`check_columns`] passed.
fn check_decodes(footer: &Footer, columns: &[usize]) -> Result<(), Error> {
    for row_group in 0..footer.row_groups.len() {
        for &column in columns {
            if let Ok(codec) = footer.chunk(row_group, column).codec {
                if !codec.decodes() {
                    return Err(Error::Unsupported {
                        column,
                        row_group: Some(row_group),
                        why: Unsupported::Codec(codec.code()),
                    });
                }
            }
        }
    }
    Ok(())
}

/// Check that `columns` are ascending, in the file, and can be decoded in some build, with
/// every chunk.
fn check_columns(footer: &Footer, columns: &[usize]) -> Result<(), Error> {
    let ascending = columns.windows(2).all(|w| w[0] < w[1]);
    if !ascending || columns.last().is_some_and(|&c| c >= footer.columns.len()) {
        return Err(Error::Config(Setting::Columns));
    }
    for &column in columns {
        let unsupported = |row_group, why| Error::Unsupported {
            column,
            row_group,
            why,
        };
        footer.columns[column]
            .layout
            .map_err(|why| unsupported(None, why))?;
        for row_group in 0..footer.row_groups.len() {
            footer
                .column_type(row_group, column)
                .map_err(|why| unsupported(Some(row_group), why))?;
        }
    }
    Ok(())
}

/// An empty vector with room for exactly `len` items.
fn room<T>(len: usize) -> Result<Vec<T>, TryReserveError> {
    let mut vec = Vec::new();
    vec.try_reserve_exact(len)?;
    Ok(vec)
}

/// `len` copies of `value`, allocated exactly and fallibly: the scanner allocates only when it is
/// built, and a budget too large for memory is an error, not an abort.
pub(crate) fn filled<T: Clone>(len: usize, value: T) -> Result<Vec<T>, TryReserveError> {
    let mut vec = room(len)?;
    vec.resize(len, value);
    Ok(vec)
}

impl Scanner {
    /// A scan of the file `footer` describes, allocating [`bytes_for`] `config`: every buffer
    /// the scan uses. Row groups are given as the scan asks for them. A chunk this build does
    /// not decompress ([`Codec::decodes`](codec::Codec::decodes)) is refused here, though the footer and the sizing
    /// functions accept it.
    pub fn new(footer: Footer, config: Config) -> Result<Self, Error> {
        check(&footer, &config)?;
        check_decodes(&footer, &config.columns)?;
        let n = config.columns.len();
        let physical = |k: usize| physical(&footer, config.columns[k]);
        let id_room = |k: usize| id_room(&footer, config.columns[k]);
        let is_bytes = |k: usize| holds_bytes(physical(k));
        let mut order = room(n)?;
        order.extend((0..n).filter(|&k| is_bytes(k)));
        let bytes_columns = order.len();
        order.extend((0..n).filter(|&k| !is_bytes(k)));
        let mut outputs = room(n)?;
        for k in 0..n {
            outputs.push(Output::new(physical(k), config.batch_rows, id_room(k))?);
        }
        Ok(Self {
            supply: Supply::Open,
            row_groups: room(config.queued_row_groups)?,
            chunks: room(n.saturating_mul(config.queued_row_groups))?,
            columns: room(n)?,
            done: 0,
            order,
            bytes_columns,
            outputs,
            strings: filled(config.string_bytes, 0)?,
            regions: room(n)?,
            progress: Progress::Idle,
            queue: room(n)?,
            arena: Arena::new(config.page_bytes, n)?,
            dictionaries: Dictionaries::new(config.dictionary_bytes)?,
            decompressor: Decompressor::default(),
            header: filled(config.header_bytes, 0)?,
            buffers: filled(config.window, Buffer::Free)?,
            data: filled(config.window.saturating_mul(config.read_bytes), 0)?,
            next_op: 0,
            drops: 0,
            failed: None,
            fusion: state::Fusion::default(),
            selection: selection::Selection::all(config.batch_rows),
            fallback: Vec::new(),
            counters: Counters::default(),
            source_ns: clock::SourceNs::default(),
            footer,
            config,
        })
    }

    /// Compile fused filters. `specs` use planned column indexes. Empty roles materialize every column.
    pub fn set_fusion(&mut self, fusion: state::Fusion) -> Result<(), Error> {
        let n = self.config.columns.len();
        let meta: Vec<wcol_predicate::ColumnMeta> = (0..n)
            .map(|k| {
                let physical = physical(&self.footer, self.config.columns[k]);
                wcol_predicate::ColumnMeta {
                    kind: match physical {
                        Physical::ByteArray | Physical::FixedLenByteArray(_) => {
                            wcol_predicate::ColumnKind::Text
                        }
                        _ => wcol_predicate::ColumnKind::Number,
                    },
                    physical: physical_tag(physical),
                }
            })
            .collect();
        let Some(compiled) = wcol_predicate::compile(&fusion.specs, &meta) else {
            return Err(Error::Config(Setting::Fusion));
        };
        self.fallback = compiled;
        self.fusion = fusion;
        Ok(())
    }

    /// Encoding-level kernel coverage for this scan so far.
    pub fn counters(&self) -> Counters {
        self.counters
    }

    /// Exclusive nanoseconds of page load versus value decode. Native only; 0 in Wasm.
    pub fn source_ns(&self) -> SourceNs {
        self.source_ns
    }

    /// Packed selection of the current batch, after fused and fallback filters.
    pub fn selection(&self) -> Option<&[u32]> {
        if self.fusion.specs.is_empty() {
            None
        } else {
            Some(&self.selection.words)
        }
    }

    /// The buffer read `op` fills, from when [`Action::Read`] asks for it until the host says
    /// it is done: the host fills it whenever the bytes arrive. A buffer is reused only once its
    /// read is done, so `None` means `op` is done or was never asked for.
    pub fn read_buffer(&mut self, op: Op) -> Option<&mut [u8]> {
        let (b, len) = self
            .buffers
            .iter()
            .enumerate()
            .find_map(|(b, buffer)| match buffer {
                Buffer::Reading(read) if read.op == op => Some((b, read.len)),
                _ => None,
            })?;
        Some(&mut self.data[b * self.config.read_bytes..][..len])
    }

    /// Buffers dropped so far because the queue's head would otherwise have waited forever.
    pub fn drops(&self) -> u64 {
        self.drops
    }

    /// Take the host's `event`, and say what the scan needs next. Allocates nothing.
    pub fn step(&mut self, event: Event<'_>) -> Action<'_> {
        if let Some(error) = self.failed {
            return Action::Failed(error);
        }
        let step = match self.run(event) {
            Ok(step) => step,
            Err(error) => {
                self.failed = Some(error);
                return Action::Failed(error);
            }
        };
        match step {
            Step::Read(read) => Action::Read {
                op: read.op,
                offset: read.at,
                len: read.len,
            },
            Step::Batch { rows } => Action::Batch(self.batch(rows)),
            Step::NeedRowGroups { room } => Action::NeedRowGroups { room },
            Step::Wait => Action::Wait,
            Step::Done => Action::Done,
        }
    }

    /// The batch the last step lent, again, until the next step: a host that cannot take a
    /// batch whole in one step takes the rest of it here, with no copy. `None` when the last
    /// step lent no batch.
    pub fn lent(&self) -> Option<Batch<'_>> {
        match (self.failed, self.progress) {
            (None, Progress::Lent { rows }) => Some(self.batch(rows)),
            _ => None,
        }
    }

    fn batch(&self, rows: usize) -> Batch<'_> {
        Batch {
            row_group: self.row_groups[0],
            rows,
            outputs: &self.outputs,
            columns: &self.columns,
            dictionaries: &self.dictionaries,
            strings: &self.strings,
            regions: &self.regions,
            arena: &self.arena,
            selection: if self.fusion.specs.is_empty() {
                None
            } else {
                Some(&self.selection.words)
            },
        }
    }

    fn apply_fallback(&mut self, rows: usize) -> Result<(), Error> {
        if self.fallback.is_empty() {
            return Ok(());
        }
        let fallback = std::mem::take(&mut self.fallback);
        {
            let batch = Batch {
                row_group: self.row_groups[0],
                rows,
                outputs: &self.outputs,
                columns: &self.columns,
                dictionaries: &self.dictionaries,
                strings: &self.strings,
                regions: &self.regions,
                arena: &self.arena,
                selection: None,
            };
            for filter in &fallback {
                if selection::is_zero(&self.selection.words) {
                    break;
                }
                let column = filter.column() as usize;
                let fused_specs = self
                    .fusion
                    .specs
                    .iter()
                    .filter(|spec| spec.column() as usize == column)
                    .count();
                let page_unfused = self.columns.get(column).is_some_and(|c| c.needs_fallback());
                // Unsupported pages evaluate their own rows immediately. A fused kernel
                // evaluates one spec. Extra same-column specs still go through fallback
                // when this batch stored values.
                if page_unfused || fused_specs <= 1 {
                    continue;
                }
                self.counters.residual_rows += rows as u64;
                retain_fallback(filter, &batch, &mut self.selection.words);
            }
        }
        self.fallback = fallback;
        Ok(())
    }

    /// In order: keep the window full, ask for row groups, load what has arrived, decode.
    fn run(&mut self, event: Event<'_>) -> Result<Step, Error> {
        self.take(event)?;
        if let Progress::Lent { rows } = self.progress {
            self.keep(rows);
        }
        loop {
            if let Some(step) = self.read() {
                return Ok(step);
            }
            // Before decoding, so that reads go on while it decodes.
            let room = self.config.queued_row_groups - self.row_groups.len();
            let read_all = self.chunks.iter().all(|c| c.cursor == c.end);
            if self.supply == Supply::Open && room > 0 && read_all {
                self.supply = Supply::Asked;
                return Ok(Step::NeedRowGroups { room });
            }
            if self.load()? {
                continue;
            }
            match self.decode()? {
                Decode::Batch(rows) => return Ok(Step::Batch { rows }),
                Decode::Queued => continue,
                Decode::Waiting => {}
            }
            let ended = self.supply == Supply::Ended && self.row_groups.is_empty();
            return Ok(if ended { Step::Done } else { Step::Wait });
        }
    }

    fn take(&mut self, event: Event<'_>) -> Result<(), Error> {
        match event {
            Event::Poll => {}
            Event::Done(op) => {
                schedule::complete(&mut self.buffers, op);
            }
            Event::Failed(op) => {
                let in_flight = |b: &Buffer| matches!(b, Buffer::Reading(read) if read.op == op);
                if self.buffers.iter().any(in_flight) {
                    return Err(Error::Read(op));
                }
            }
            Event::RowGroups(given) => self.admit(given)?,
            Event::NoMoreRowGroups => self.supply = Supply::Ended,
        }
        Ok(())
    }

    /// Queue the row groups given, and begin the first if none is being decoded.
    fn admit(&mut self, given: &[usize]) -> Result<(), Error> {
        let room = self.config.queued_row_groups - self.row_groups.len();
        let known = given.iter().all(|&g| g < self.footer.row_groups.len());
        let counted = (1..=room).contains(&given.len());
        if self.supply == Supply::Ended || !counted || !known {
            return Err(Error::RowGroups);
        }
        self.supply = Supply::Open;
        let idle = self.row_groups.is_empty();
        for &g in given {
            self.row_groups.push(g);
            let rows = self.footer.row_groups[g];
            for &column in &self.config.columns {
                let chunk = self.footer.chunk(g, column);
                let end = chunk.start + if rows == 0 { 0 } else { chunk.len };
                self.chunks.push(Chunk::new(chunk.start, end));
            }
        }
        if idle {
            self.begin();
        }
        Ok(())
    }

    /// Begin decoding the first row group given, passing over those of no rows, and split the
    /// string buffer for it. The outputs are empty, since batches end with row groups.
    fn begin(&mut self) {
        let n = self.config.columns.len();
        self.progress = Progress::Idle;
        while let Some(&g) = self.row_groups.first() {
            let rows = self.footer.row_groups[g];
            if rows == 0 {
                self.row_groups.remove(0);
                self.chunks.drain(..n);
                continue;
            }
            self.columns.clear();
            for (slot, &index) in self.config.columns.iter().enumerate() {
                let column = self.footer.column_type(g, index).expect("checked");
                let chunk = self.footer.chunk(g, index);
                let mut reader = ChunkReader::new(index, g, slot, column, chunk, rows);
                reader.with_fusion(&self.fusion, &self.fallback);
                self.columns.push(reader);
            }
            debug_assert!(self.outputs.iter().all(|o| o.rows() == 0), "rows kept");
            let shares = self
                .config
                .columns
                .iter()
                .map(|&c| string_share(&self.footer, g, c));
            split(self.config.string_bytes, shares, &mut self.regions);
            self.queue.clear();
            self.queue.extend(0..n);
            self.done = 0;
            self.progress = self.filling(rows);
            return;
        }
    }

    /// The next batch of a row group of `rows` rows.
    fn filling(&self, rows: u64) -> Progress {
        let left = rows - self.done;
        Progress::Filling {
            at: 0,
            rows: left.min(self.config.batch_rows as u64) as usize,
        }
    }

    /// Keep the rows read past the lent batch of `rows` rows, and end the row group if the
    /// batch was its last.
    fn keep(&mut self, rows: usize) {
        for (output, region) in self.outputs.iter_mut().zip(&self.regions) {
            output.keep_from(rows, &mut self.strings[region.clone()]);
        }
        self.done += rows as u64;
        let total = self.footer.row_groups[self.row_groups[0]];
        if self.done < total {
            self.progress = self.filling(total);
            return;
        }
        self.dictionaries.clear();
        self.row_groups.remove(0);
        self.chunks.drain(..self.config.columns.len());
        self.begin();
    }

    /// Free what buffers it can, and issue the next read, dropping buffers as the schedule
    /// says.
    fn read(&mut self) -> Option<Step> {
        let limits = Limits {
            read_bytes: self.config.read_bytes,
            gap_bytes: self.config.gap_bytes,
            ahead: self.config.ahead,
        };
        loop {
            let taken = taken(&self.columns, &self.footer, &self.row_groups, &self.config);
            schedule::release(&mut self.buffers, &self.chunks, &taken);
            let next = schedule::next(&self.buffers, &self.chunks, &self.queue, &taken, limits);
            match next? {
                Next::Read { buffer, at, len } => {
                    let read = Read {
                        op: Op(self.next_op),
                        at,
                        len,
                    };
                    self.next_op += 1;
                    schedule::issue(&mut self.buffers, &mut self.chunks, buffer, read);
                    let held = self.buffers.iter().map(|b| match b {
                        Buffer::Free => 0,
                        Buffer::Reading(read) | Buffer::Filled(read) => read.len as u64,
                    });
                    let held: u64 = held.sum();
                    self.counters.read_peak = self.counters.read_peak.max(held);
                    return Some(Step::Read(read));
                }
                Next::Drop { buffer } => {
                    schedule::drop_read(&mut self.buffers, &mut self.chunks, buffer, taken);
                    self.drops += 1;
                }
            }
        }
    }

    /// Load the queue's pages from the filled buffers, head first, for as long as the head's
    /// next bytes are in one. Whether any were taken.
    fn load(&mut self) -> Result<bool, Error> {
        let mut took = false;
        while let Some(&k) = self.queue.first() {
            let at = self.columns[k].at();
            let filled = self
                .buffers
                .iter()
                .enumerate()
                .find_map(|(b, buffer)| match buffer {
                    Buffer::Filled(read) if read.holds(at) => Some((b, *read)),
                    _ => None,
                });
            let (input, input_at) = match filled {
                Some((b, read)) => (
                    &self.data[b * self.config.read_bytes..][..read.len],
                    read.at,
                ),
                // A column at its chunk's end that waits for a page has rows its pages do not
                // hold: given nothing, it says so. No read would ever reach it.
                None if at == self.chunks[k].end => (&[][..], at),
                None => break,
            };
            let mut cx = Context {
                arena: &mut self.arena,
                dictionaries: &mut self.dictionaries,
                decompressor: &mut self.decompressor,
                header: &mut self.header,
                strings: &mut [],
                selection: None,
                counters: Some(&mut self.counters),
                source_ns: Some(&mut self.source_ns),
            };
            took = true;
            match self.columns[k].load(input, input_at, &mut cx)? {
                Load::Ready => {
                    self.queue.remove(0);
                }
                // A column takes all it can of the bytes it is given, and given none at its
                // chunk's end, it fails.
                Load::Need { at: next } => {
                    let end = input_at + input.len() as u64;
                    debug_assert!(!input.is_empty() && next >= end, "{next} past {end}");
                }
            }
        }
        Ok(took)
    }

    /// Go on with the batch rule: byte-array columns first, each to at most the rows the one
    /// before reached, then the others to exactly the batch's rows.
    fn decode(&mut self) -> Result<Decode, Error> {
        let Progress::Filling { mut at, mut rows } = self.progress else {
            return Ok(Decode::Waiting);
        };
        if at == 0 {
            self.selection.reset(rows);
            for column in &mut self.columns {
                column.reset_batch_fusion();
            }
        }
        while let Some(&k) = self.order.get(at) {
            let mut cx = Context {
                arena: &mut self.arena,
                dictionaries: &mut self.dictionaries,
                decompressor: &mut self.decompressor,
                header: &mut self.header,
                strings: &mut self.strings[self.regions[k].clone()],
                selection: Some(&mut self.selection),
                counters: Some(&mut self.counters),
                source_ns: Some(&mut self.source_ns),
            };
            let out = &mut self.outputs[k];
            match self.columns[k].fill(rows, out, &mut cx)? {
                Fill::NeedPage => {
                    self.progress = Progress::Filling { at, rows };
                    if self.queue.contains(&k) {
                        return Ok(Decode::Waiting);
                    }
                    self.queue.push(k);
                    return Ok(Decode::Queued);
                }
                Fill::Reached => {
                    let reached = out.rows().min(rows);
                    // Byte arrays reach at least a row: one too long for its buffer is an
                    // error. Other columns reach every row, since their pages hold the row
                    // group's.
                    match at < self.bytes_columns {
                        true => rows = reached,
                        false if reached < rows => {
                            return Err(ColumnError {
                                column: self.config.columns[k],
                                row_group: self.row_groups[0],
                                problem: Problem::Rows,
                            }
                            .into())
                        }
                        false => {}
                    }
                    at += 1;
                }
            }
        }
        self.selection.rows = rows;
        wcol_predicate::mask::clear_tail(&mut self.selection.words, rows);
        self.apply_fallback(rows)?;
        self.counters.batches += 1;
        self.counters.batch_rows += rows as u64;
        self.counters.page_arena_peak = self.counters.page_arena_peak.max(self.arena.peak() as u64);
        let counters = &mut self.counters;
        counters.dictionary_peak = counters
            .dictionary_peak
            .max(Dictionaries::bytes_for(self.dictionaries.used()) as u64);
        let packed: usize = self.outputs.iter().map(Output::packed_bytes).sum();
        counters.string_peak = counters.string_peak.max(packed as u64);
        self.progress = Progress::Lent { rows };
        Ok(Decode::Batch(rows))
    }
}

/// What the batch rule did.
enum Decode {
    Batch(usize),
    /// A column was queued for its next page.
    Queued,
    /// It waits for a page already queued, or no row group is being decoded.
    Waiting,
}

/// How far chunk `i`'s column has taken its bytes: the first row group's columns say; the
/// rest have taken none. From the footer, not `chunks`, which a drop changes while this is
/// held.
fn taken<'a>(
    columns: &'a [ChunkReader],
    footer: &'a Footer,
    row_groups: &'a [usize],
    config: &'a Config,
) -> impl Fn(usize) -> u64 + 'a {
    let n = config.columns.len();
    move |i| match i < n {
        true => columns[i].at(),
        false => footer.chunk(row_groups[i / n], config.columns[i % n]).start,
    }
}

fn retain_fallback(filter: &Filter, batch: &Batch<'_>, mask: &mut [u32]) {
    let col = batch.column(filter.column() as usize);
    match &filter.pred {
        CompiledPredicate::Int { pred, negated } => match col {
            Column::Int64 { values, present } => {
                selection::retain(mask, |row| {
                    apply_int_present(pred, *negated, values[row], present[row])
                });
            }
            Column::Ids {
                ids,
                present,
                dictionary: Entries::Int32(entries),
            } => {
                let (entry_width, from_le) =
                    (4usize, |b: [u8; 4]| i64::from(i32::from_le_bytes(b)));
                selection::retain(mask, |row| {
                    if present[row] == 0 {
                        return false;
                    }
                    let at = ids[row] as usize * entry_width;
                    let mut le = [0u8; 4];
                    le.copy_from_slice(&entries[at..at + 4]);
                    apply_int_present(pred, *negated, from_le(le), 1)
                });
            }
            Column::Ids {
                ids,
                present,
                dictionary: Entries::Int64(entries),
            } => {
                selection::retain(mask, |row| {
                    if present[row] == 0 {
                        return false;
                    }
                    let at = ids[row] as usize * 8;
                    let mut le = [0u8; 8];
                    le.copy_from_slice(&entries[at..at + 8]);
                    apply_int_present(pred, *negated, i64::from_le_bytes(le), 1)
                });
            }
            _ => {}
        },
        CompiledPredicate::Float { pred, negated } => match col {
            Column::Double { values, present } => {
                selection::retain(mask, |row| {
                    keep_row(pred.test(values[row]), *negated, present[row] != 0)
                });
            }
            _ => {}
        },
        CompiledPredicate::Text(pred) => match col {
            Column::Bytes {
                offsets,
                lengths,
                bytes,
                present,
            } => {
                wcol_predicate::text::retain_slices(pred, mask, |row| {
                    (present[row] != 0)
                        .then(|| wcol_predicate::text::utf8_span(offsets, lengths, bytes, row))
                });
            }
            Column::Ids {
                ids,
                present,
                dictionary: Entries::Bytes(ends, data),
            } => {
                wcol_predicate::text::retain_slices(pred, mask, |row| {
                    if present[row] == 0 {
                        return None;
                    }
                    let id = ids[row] as usize;
                    let start = if id == 0 { 0 } else { ends[id - 1] as usize };
                    let end = ends[id] as usize;
                    Some(&data[start..end])
                });
            }
            _ => {}
        },
    }
}

/// Why bytes in a page cannot be decoded. Kernels say what is wrong; the scanner adds where
/// (the column and row group).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Malformed {
    /// Data ends before what it declares.
    Truncated,
    /// A varint longer than its type.
    Varint,
    /// A bit width above what its encoding allows: 32 for levels and ids, 64 for deltas.
    BitWidth(u8),
    /// A repeated run's value has bits above its bit width.
    LevelOverflow,
    /// A dictionary id at or past the dictionary's end.
    DictionaryId(u32),
    /// A DELTA_BINARY_PACKED header with a block or miniblock size the format does not allow.
    DeltaHeader,
    /// A byte-array length that is negative or does not fit a `u32`.
    Length,
    /// A DELTA_BYTE_ARRAY prefix longer than the value before it.
    Prefix,
    /// A value longer than the buffer that must hold it.
    ValueTooLong,
    /// A Snappy element that copies from before the output's start, or past its end.
    Snappy,
    /// A page that decompresses to a size other than its header's.
    PageSize,
    /// A gzip member with a bad header, corrupt DEFLATE data, or bytes after it.
    Gzip,
    /// A checksum that does not match its data.
    Checksum,
    /// A page header that does not parse, lacks a field, or contradicts itself or its column.
    Header,
    /// An encoding, by its Thrift code, that the page's column cannot be decoded from.
    Encoding(i32),
    /// A dictionary-encoded page in a column chunk without a dictionary.
    NoDictionary,
    /// A V2 page whose definition levels hold a different number of NULLs from its header.
    NullCount,
}

#[cfg(test)]
mod tests {
    use super::*;

    fn regions(bytes: usize, shares: &[Option<u64>]) -> Vec<Range<usize>> {
        let mut regions = Vec::with_capacity(shares.len());
        split(bytes, shares.iter().copied(), &mut regions);
        regions
    }

    #[test]
    fn the_string_buffer_splits_among_the_columns_that_claim_it() {
        let split = regions(10, &[Some(1), None, Some(3), Some(1)]);
        assert_eq!(split, [0..2, 2..2, 2..8, 8..10]);
        assert_eq!(regions(10, &[None, Some(0), None]), [0..0, 0..0, 0..0]);
        assert_eq!(regions(7, &[Some(5), None]), [0..7, 7..7]);
        assert_eq!(regions(0, &[Some(5), Some(1)]), [0..0, 0..0]);
    }

    #[test]
    fn a_short_column_beside_a_long_one_gets_its_chunk() {
        // An equal part is 50: the short column first gets its chunk, 10, and the rest, 90,
        // splits by size, all but a byte of it to the long column.
        assert_eq!(regions(100, &[Some(1_000_000), Some(10)]), [0..89, 89..100]);
        // Two long beside one short: 5 first, then the rest, 95, by size.
        let split = regions(100, &[Some(1 << 40), Some(5), None, Some(1 << 40)]);
        assert_eq!(split, [0..47, 47..52, 52..52, 52..100]);
        // Shares whose sum overflows a u64: 1 first, then the rest, 8, by size.
        assert_eq!(regions(9, &[Some(u64::MAX), Some(1)]), [0..7, 7..9]);
    }

    #[test]
    fn chunks_larger_than_an_equal_part_split_by_size_alone() {
        assert_eq!(
            regions(100, &[Some(600), Some(200), Some(200)]),
            [0..60, 60..80, 80..100]
        );
        assert_eq!(regions(100, &[Some(134), Some(266)]), [0..33, 33..100]);
        assert_eq!(regions(9, &[]), []);
    }

    /// Columns of Int64, DELTA_BYTE_ARRAY strings, booleans and 2-byte fixed-length arrays,
    /// dictionary-encoded: row group 0 of the given sizes, an empty row group 1 of huge ones,
    /// and row group 2 of 1 byte each.
    fn sized(sizes: [u64; 4]) -> Footer {
        let physicals = [
            Physical::Int64,
            Physical::ByteArray,
            Physical::Boolean,
            Physical::FixedLenByteArray(2),
        ];
        let column = |(i, physical)| footer::Column {
            name: format!("c{i}"),
            layout: Ok(footer::Layout {
                physical,
                optional: true,
            }),
        };
        let encodings = [None, Some(Encoding::DeltaByteArray.codes()), None, Some(4)];
        let chunk = |(uncompressed, encodings)| footer::Chunk {
            start: 4,
            len: 1,
            uncompressed,
            dictionary: None,
            codec: Ok(codec::Codec::Uncompressed),
            encodings,
        };
        let groups = [sizes, [u64::MAX; 4], [1; 4]];
        let chunks = groups.iter().flat_map(|g| g.iter().copied().zip(encodings));
        Footer::new(
            physicals.into_iter().enumerate().map(column).collect(),
            vec![10, 0, 5],
            chunks.map(chunk).collect(),
        )
        .unwrap()
    }

    #[test]
    fn footer_budgets_hold_the_row_group_that_needs_the_most() {
        let footer = sized([100, 10, 3, 7]);
        let budgets = |columns: &[usize]| footer_budgets(&footer, columns);
        let all = Budgets {
            // 100 + 2 × 10 + 3 + 7; and 100 + 32 × 3 + 2 × 7, column 1's pages using no
            // dictionary.
            page_bytes: 130,
            dictionary_bytes: 210,
            string_bytes: STRING_BYTES,
        };
        assert_eq!(budgets(&[0, 1, 2, 3]), Ok(all));
        let no_strings = Budgets {
            page_bytes: 103,
            dictionary_bytes: 196,
            string_bytes: 0,
        };
        assert_eq!(budgets(&[0, 2]), Ok(no_strings));
        let none = Budgets {
            page_bytes: 0,
            dictionary_bytes: 0,
            string_bytes: 0,
        };
        assert_eq!(budgets(&[]), Ok(none));
        // Row group 2 needs more than row group 0 for these.
        let small = sized([0, 0, 0, 0]);
        let last = footer_budgets(&small, &[1, 3]).unwrap();
        assert_eq!((last.page_bytes, last.dictionary_bytes), (3, 2));
        let huge = footer_budgets(&sized([u64::MAX, 1, 0, 0]), &[0, 1]).unwrap();
        assert_eq!(
            (huge.page_bytes, huge.dictionary_bytes),
            (usize::MAX, usize::MAX)
        );
    }

    /// Two INT64 columns whose chunks lie at `spans`, row group by row group, of `rows` each.
    fn placed(rows: &[u64], spans: &[(u64, u64)]) -> Footer {
        let column = |i| footer::Column {
            name: format!("c{i}"),
            layout: Ok(footer::Layout {
                physical: Physical::Int64,
                optional: false,
            }),
        };
        let chunk = |&(start, len): &(u64, u64)| footer::Chunk {
            start,
            len,
            uncompressed: len,
            dictionary: None,
            codec: Ok(codec::Codec::Uncompressed),
            encodings: Some(Encoding::Plain.codes()),
        };
        Footer::new(
            (0..2).map(column).collect(),
            rows.to_vec(),
            spans.iter().map(chunk).collect(),
        )
        .unwrap()
    }

    #[test]
    fn the_read_window_holds_what_the_scan_reads_and_no_more() {
        // Two row groups of two adjacent 100-byte chunks; a third row group of no rows, never
        // read, of huge ones.
        let footer = placed(
            &[1, 1, 0],
            &[
                (4, 100),
                (104, 100),
                (204, 100),
                (304, 100),
                (404, 1 << 40),
                (1 << 41, 1),
            ],
        );
        let fit = |columns: &[usize], window, read_bytes, gap| {
            fit_reads(&footer, columns, window, read_bytes, gap).unwrap()
        };
        // One read of each row group's 200 bytes: two buffers of 200, not eight of 2 MiB.
        assert_eq!(fit(&[0, 1], 8, 2 << 20, 0), (2, 200));
        // Reads cut at 64 bytes take four a row group, so the window keeps its eight buffers.
        assert_eq!(fit(&[0, 1], 8, 64, 0), (8, 64));
        assert_eq!(fit(&[0, 1], 4, 64, 0), (4, 64));
        // One column: a chunk a row group.
        assert_eq!(fit(&[1], 8, 2 << 20, 0), (2, 100));
        assert_eq!(fit(&[], 8, 2 << 20, 0), (1, 1));
        // Chunks 10 bytes apart join only within the gap allowed.
        let gapped = placed(&[1], &[(4, 100), (114, 100)]);
        let fit = |gap| fit_reads(&gapped, &[0, 1], 8, 2 << 20, gap).unwrap();
        assert_eq!(fit(9), (2, 100));
        assert_eq!(fit(10), (1, 210));
    }

    /// Only values that are packed claim string room: a byte array's delta values, any
    /// fixed-length array's values, and anything a footer does not describe.
    #[test]
    fn string_room_is_claimed_only_where_values_are_packed() {
        use Encoding as E;
        let claims = |physical, encodings: Option<&[E]>| {
            let column = footer::Column {
                name: "c".into(),
                layout: Ok(footer::Layout {
                    physical,
                    optional: true,
                }),
            };
            let codes = encodings.map(|es| es.iter().fold(0, |set, e| set | e.codes()));
            let chunk = footer::Chunk {
                start: 4,
                len: 10,
                uncompressed: 77,
                dictionary: None,
                codec: Ok(codec::Codec::Uncompressed),
                encodings: codes,
            };
            let footer = Footer::new(vec![column], vec![1], vec![chunk]).unwrap();
            string_share(&footer, 0, 0).is_some()
        };
        let bytes = Physical::ByteArray;
        assert!(!claims(bytes, Some(&[E::Plain])));
        assert!(!claims(bytes, Some(&[E::Dictionary])));
        assert!(!claims(bytes, Some(&[E::Plain, E::Dictionary])));
        assert!(claims(bytes, Some(&[E::DeltaLengthByteArray])));
        assert!(claims(bytes, Some(&[E::Plain, E::DeltaByteArray])));
        assert!(claims(bytes, None));
        let fixed = Physical::FixedLenByteArray(16);
        assert!(claims(fixed, Some(&[E::Plain])));
        assert!(claims(fixed, Some(&[E::DeltaByteArray])));
        assert!(!claims(fixed, Some(&[E::Dictionary])));
        assert!(claims(fixed, None));
        assert!(!claims(Physical::Int64, None));
    }

    #[test]
    fn a_dictionary_is_bound_by_its_page_on_disk() {
        let chunk = |codec, dictionary| footer::Chunk {
            start: 4,
            len: 100,
            uncompressed: 1000,
            dictionary,
            codec,
            encodings: Some(Encoding::Plain.codes()),
        };
        let bound = |codec, dictionary| dictionary_bound(&chunk(codec, dictionary), 1000);
        let (plain, snappy) = (Ok(codec::Codec::Uncompressed), Ok(codec::Codec::Snappy));
        assert_eq!(bound(plain, Some(30)), 30);
        // Snappy decompresses at most 64 bytes from 3: 30 bytes to 640.
        assert_eq!(bound(snappy, Some(30)), 640);
        assert_eq!(bound(snappy, Some(60)), 1000);
        assert_eq!(bound(Ok(codec::Codec::Gzip), Some(30)), 1000);
        assert_eq!(bound(Err(Unsupported::Codec(6)), Some(30)), 1000);
        // No dictionary offset: none, unless the data pages may use one.
        assert_eq!(bound(snappy, None), 0);
        let ids = footer::Chunk {
            encodings: Some(Encoding::Dictionary.codes()),
            ..chunk(snappy, None)
        };
        assert_eq!(dictionary_bound(&ids, 1000), 1000);
        let unknown = footer::Chunk {
            encodings: None,
            ..chunk(snappy, None)
        };
        assert_eq!(dictionary_bound(&unknown, 1000), 1000);
    }

    #[test]
    fn footer_budgets_check_the_columns() {
        let footer = sized([1; 4]);
        let columns = Err(Error::Config(Setting::Columns));
        assert_eq!(footer_budgets(&footer, &[1, 0]), columns);
        assert_eq!(footer_budgets(&footer, &[1, 1]), columns);
        assert_eq!(footer_budgets(&footer, &[4]), columns);
        let mut unsupported = footer.clone();
        unsupported.columns[2].layout = Err(Unsupported::Nested);
        let nested = Err(Error::Unsupported {
            column: 2,
            row_group: None,
            why: Unsupported::Nested,
        });
        assert_eq!(footer_budgets(&unsupported, &[2]), nested);
        assert!(footer_budgets(&unsupported, &[3]).is_ok());
    }

    #[test]
    fn shares_too_large_to_multiply_still_split_the_whole_buffer() {
        let huge = Some(u64::MAX);
        let split = regions(usize::MAX, &[huge, huge, huge, None, huge]);
        let quarter = usize::MAX / 4;
        assert_eq!(split[0], 0..quarter);
        assert_eq!(split[3].len(), 0);
        assert_eq!(split[4].end, usize::MAX);
        assert!(split.windows(2).all(|w| w[0].end == w[1].start));
    }
}
