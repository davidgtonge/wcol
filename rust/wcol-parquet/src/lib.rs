//! WCOL's scanner: decodes Parquet column chunks into batches, with memory bounded by one
//! scan-wide budget and sized exactly when the scanner is built.
//!
//! Sans-I/O. The host performs the reads the scanner asks for, into buffers the scanner lends it by
//! operation id ([`Scanner::read_buffer`]), and reports each completion by that id. Pure kernels
//! decode bytes into caller-provided buffers; [`Scanner::step`] drives them. See `docs/scanner.md`,
//! and the plan and its phases in `docs/plan.md`.
//!
//! The crate also writes Parquet ([`ParquetEncode`]): sans-I/O too, its bytes taken by the host,
//! but with memory bounded by its config as rows arrive, not sized at open. `writer.rs` says how
//! its rules differ from the scanner's.
#![deny(unsafe_code)]
#![warn(clippy::unwrap_used)]

mod alloc;
mod arena;
mod budget;
mod bytes;
pub mod clock;
mod codec;
mod column;
mod counters;
mod delta;
// Public for the inliner, not for callers: private, its kernels are inlined into
// `ChunkReader::fill` before their own loops are, and a PLAIN byte-array LIKE runs 7 more
// instructions a row (Q23, +0.4%).
#[doc(hidden)]
pub mod dispatch;
mod encoding;
pub mod footer;
pub mod footer_plan;
mod fusion;
mod levels;
mod page;
mod predicate;
mod scanner;
mod schedule;
mod selection;
#[cfg(feature = "test-support")]
mod test_support;
#[cfg(test)]
mod testing;
mod window;
mod writer;

use std::collections::TryReserveError;
use std::ops::Range;

use arena::Arena;
use column::{ChunkReader, Dictionaries, Output};
use footer::Unsupported;
use wcol_data::{DictRef, WcolColumn};

pub use arena::TooLarge;
pub use budget::{
    bytes_for, fit_reads, footer_budgets, growth_budgets, reservation, Budgets, ReadWindow,
    Reservation, HEADER_BYTES,
};
pub use clock::SourceNs;
pub use codec::Codec;
pub use column::{ColumnError, Problem, Shortage};
pub use counters::Counters;
pub use encoding::{Encoding, Physical};
pub use footer_plan::{
    leaf_dictionary_bytes, leaf_distinct_upper, leaf_int_ranges, leaf_null_free, leaf_split_hints,
    plan_footer, Leaf, Plan,
};
pub use fusion::{plan_fusion, ColumnRole, Fusion, FusionPlan, Listed};
pub use page::{NestedColumn, NestedError, NestedFile, Slot, Value};
pub use scanner::Scanner;
pub use schedule::Op;
#[cfg(feature = "test-support")]
pub use test_support::{internals, open_plan};
pub use writer::{sink_columns, FileFooter, ParquetEncode, ParquetEncodeConfig, ParquetSinkColumn};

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
    /// may need one (see `string_share` in `budget.rs`).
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
    /// A planned column, or one of its chunks, that the scanner cannot decode; `row_group` is
    /// `None` for the column itself.
    Unsupported {
        column: usize,
        row_group: Option<usize>,
        why: Unsupported,
    },
    /// The scan's memory could not be allocated.
    OutOfMemory,
    Column(ColumnError),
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
    /// More than a `u32` counts, as the ends of the values packed in it are.
    StringBytes,
    QueuedRowGroups,
    /// A fused predicate is one the scanner cannot evaluate, the roles are neither none nor one
    /// for each planned column, or the rows to keep are not a list of rows ascending within each
    /// of the footer's row groups.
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

/// A page or a dictionary the scan has too little room for. It took nothing of it, and loads it
/// again in a later step, so a host that gives it room ([`Scanner::grow`]) steps on. One that
/// steps without growing is asked the same again, forever; one with no room to give ends its scan,
/// with this as its error.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct NeedRoom {
    pub column: usize,
    pub row_group: usize,
    /// Where the page starts in the file.
    pub page: u64,
    pub shortage: Shortage,
}

impl From<NeedRoom> for Error {
    fn from(need: NeedRoom) -> Self {
        let NeedRoom {
            column,
            row_group,
            page,
            shortage,
        } = need;
        Self::Column(ColumnError {
            column,
            row_group,
            page,
            problem: Problem::Room(shortage),
        })
    }
}

/// What the host tells the scanner.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Event<'a> {
    Poll,
    /// The read's buffer is filled.
    Done(Op),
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
    /// Grow the scan's room, or end the scan.
    NeedRoom(NeedRoom),
    /// Reads are in flight, or row groups asked for, and nothing else can be done.
    Wait,
    Done,
    /// The scan failed: every later step says so again.
    Failed(Error),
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
    /// Planned column `k`'s rows, as catalog column `column`, lent as long as the batch is: a
    /// host may keep views of every column without keeping the `Batch`.
    pub fn column(&self, k: usize, column: u32) -> WcolColumn<'a> {
        let strings: &'a [u8] = self.strings;
        let outputs: &'a [Output] = self.outputs;
        let columns: &'a [ChunkReader] = self.columns;
        let dictionary = columns[k].dictionary(self.dictionaries).map(DictRef::Lent);
        let page = columns[k].page(self.arena);
        outputs[k].view(
            column,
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

/// Why bytes in a page cannot be decoded. Kernels say what is wrong; the scanner adds where
/// ([`ColumnError`]).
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
    /// A gzip member with a bad header or corrupt DEFLATE data, or bytes after it that begin no
    /// other.
    Gzip,
    /// A ZSTD frame libzstd rejects: a bad header or block, a window larger than the format
    /// allows, or bytes after the last frame that are not one.
    Zstd,
    /// A checksum that does not match its data.
    Checksum,
    /// A page header that does not parse, lacks a field, or contradicts itself or its column.
    Header,
    /// An encoding, by its Thrift code, that Parquet has and the page's column is not decoded
    /// from: WCOL's limit, and no fault of the page.
    Encoding(i32),
    /// A dictionary-encoded page in a column chunk without a dictionary.
    NoDictionary,
    /// A V2 page whose definition levels hold a different number of NULLs from its header.
    NullCount,
}

/// What is wrong with the page, "it", for whoever has the file.
impl std::fmt::Display for Malformed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Truncated => "its data ends before all the values it says it holds",
            Self::Varint => "a number in it is longer than its type allows",
            Self::BitWidth(width) => {
                return write!(
                    f,
                    "it gives each number {width} bits, more than Parquet allows"
                )
            }
            Self::LevelOverflow => "a repeated number in it does not fit the bits it is given",
            Self::DictionaryId(id) => {
                return write!(f, "it uses entry {id} of a dictionary that has fewer")
            }
            Self::DeltaHeader => "it is delta-encoded in blocks of a size Parquet does not allow",
            Self::Length => "a value's length is negative or past 4 GiB",
            Self::Prefix => "a value repeats more of the value before it than there is",
            Self::ValueTooLong => "a value is longer than the page can hold",
            Self::Snappy => "its Snappy data is damaged",
            Self::PageSize => "its data is not of the size its header gives",
            Self::Gzip => "its gzip data is damaged",
            Self::Zstd => "its ZSTD data is damaged",
            Self::Checksum => "its data does not match its checksum",
            Self::Header => "its header is damaged, or does not fit the column",
            Self::Encoding(code) => {
                let name = encoding::name(*code).unwrap_or("?");
                return write!(
                    f,
                    "it is encoded as {name}, which WCOL does not read for this column's type"
                );
            }
            Self::NoDictionary => "it uses a dictionary, and the column has none here",
            Self::NullCount => "it holds a different number of NULLs than its header says",
        })
    }
}
