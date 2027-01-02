//! The file footer: its columns, its row groups, and where each column chunk's pages are.
//!
//! Everything is checked once, here, so that the scanner can trust what it is given: a chunk lies
//! in the file's data, row groups hold one chunk per column in schema order, and the file's rows
//! are its row groups' rows. A column or codec the scanner cannot decode does not fail the file,
//! since a scan may never read it: it is recorded as [`Unsupported`], and asking for its
//! `ColumnType` says so before any page is read.
//!
//! Reading a footer allocates (names, and a few words per column chunk); nothing after it does.

pub(crate) mod schema;

use std::cell::{Cell, OnceCell};
use std::num::NonZeroU64;
use std::ops::Range;

use compact_parquet_thrift::parquet::{footer_range, scan_footer_with, ColumnChunkInfo};
use compact_parquet_thrift::{Error as Thrift, Reader, WireType};
use wcol_data::catalog::{Logical, PhysicalType};
use wcol_data::error::{ErrorClass, WcolError};

use crate::codec::Codec;
use crate::encoding::{Encoding, Physical};
use crate::page::ColumnType;
use schema::{path_budget, schema};

/// Why a footer cannot be read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FooterError {
    /// The file does not end in `PAR1`, or its metadata length does not fit the file.
    Trailer,
    /// The metadata is not well-formed Thrift.
    Thrift(Thrift),
    /// The schema is missing, empty, not a tree or after the row groups; or an element has a
    /// repetition the format does not define, a leaf has no physical type, a
    /// physical type of a code the format does not define, a FIXED_LEN_BYTE_ARRAY no positive
    /// length, a name is not UTF-8, a logical type is no
    /// member of its union, or the leaves' paths outgrow the metadata ([`path_budget`]).
    Schema,
    /// A row group with fewer or more chunks than the schema has columns, or whose row count is
    /// missing or negative.
    RowGroup(usize),
    /// A column chunk outside the file's data; whose data page offset, compressed size or
    /// uncompressed size is missing or negative; without a codec; whose dictionary page leaves no
    /// room for a data page; or whose physical type is missing or differs from its column's.
    Chunk { row_group: usize, column: usize },
    /// The file's rows differ from the sum of its row groups' rows.
    Rows,
    /// Column chunks stored in another file.
    ExternalFile,
}

/// What is wrong with the footer, for whoever sent the file.
impl std::fmt::Display for FooterError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Trailer => f.write_str(
                "the file does not end in PAR1 after a footer length that fits the file",
            ),
            Self::Thrift(err) => write!(f, "its Thrift is not well-formed: {err}"),
            Self::Schema => f.write_str("the schema is missing or not one WCOL can read"),
            Self::RowGroup(row_group) => write!(
                f,
                "row group {row_group} has a missing or negative row count, or not one chunk for \
                 each column"
            ),
            Self::Chunk { row_group, column } => write!(
                f,
                "the chunk of column {column} in row group {row_group} has an offset, size, codec \
                 or type that is missing or wrong, or lies outside the file's data"
            ),
            Self::Rows => f.write_str("the file's rows are not the sum of its row groups' rows"),
            Self::ExternalFile => f.write_str("column chunks are stored in another file"),
        }
    }
}

impl std::error::Error for FooterError {}

/// The failure of whatever read the file.
impl From<FooterError> for WcolError {
    fn from(error: FooterError) -> Self {
        let class = match error {
            // A valid file, which WCOL does not read.
            FooterError::ExternalFile => ErrorClass::Refused,
            FooterError::Trailer
            | FooterError::Thrift(_)
            | FooterError::Schema
            | FooterError::RowGroup(_)
            | FooterError::Chunk { .. }
            | FooterError::Rows => ErrorClass::BadInput,
        };
        Self::new(class, format!("Parquet footer: {error}"))
    }
}

impl From<Thrift> for FooterError {
    fn from(error: Thrift) -> Self {
        Self::Thrift(error)
    }
}

/// Why the scanner cannot decode a column or column chunk. Raised when a scan asks for it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Unsupported {
    /// Repeated, or with more than one optional level: the scanner reads flat columns only.
    Nested,
    /// INT96, which nothing in WCOL reads.
    Int96,
    /// A codec the scanner does not decompress, by its Thrift code: one the format defines, or
    /// one it has gained since. It fails only a scan of its chunk.
    Codec(i32),
    /// A codec this build was compiled without: gzip without the `gzip` feature. Raised when a
    /// scan opens, since a planner without it may still size the scan.
    NotBuilt(Codec),
}

/// Why, for whoever has the file.
impl std::fmt::Display for Unsupported {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let codec = match self {
            Self::Nested => return f.write_str("it is nested, and WCOL reads flat columns"),
            Self::Int96 => return f.write_str("it is an INT96, which WCOL does not read"),
            Self::NotBuilt(codec) => {
                return write!(
                    f,
                    "it is compressed with {codec}, which this build of WCOL does not read"
                )
            }
            Self::Codec(3) => "LZO",
            Self::Codec(4) => "Brotli",
            Self::Codec(5 | 7) => "LZ4",
            Self::Codec(code) => {
                return write!(
                    f,
                    "it is compressed with codec {code}, which WCOL does not know"
                )
            }
        };
        write!(f, "it is compressed with {codec}, which WCOL does not read")
    }
}

/// A leaf column, as the schema declares it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Leaf {
    /// Its path: the names of the groups above it and its own, joined by dots. A top-level
    /// column's is its name.
    pub name: String,
    pub physical: PhysicalType,
    /// A FIXED_LEN_BYTE_ARRAY's width.
    pub type_length: Option<i32>,
    /// What its values mean beyond their physical type.
    pub logical: Logical,
    /// Its maximum definition and repetition levels. They saturate: only 0, 1 and more matter.
    pub max_def: u8,
    pub max_rep: u8,
}

impl Leaf {
    /// Whether the scanner reads its levels: not repeated, and at most one optional level.
    pub fn is_flat(&self) -> bool {
        self.max_rep == 0 && self.max_def <= 1
    }

    /// A flat leaf of `physical`, optional or not, without a logical type.
    pub fn flat(name: &str, physical: Physical, optional: bool) -> Self {
        let type_length = match physical {
            Physical::FixedLenByteArray(width) => i32::try_from(width).ok(),
            _ => None,
        };
        Self {
            name: name.to_owned(),
            physical: physical.into(),
            type_length,
            logical: Logical::None,
            max_def: optional.into(),
            max_rep: 0,
        }
    }
}

/// How a flat column stores its values.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Layout {
    pub physical: Physical,
    /// A maximum definition level of 1: rows may be NULL.
    pub optional: bool,
}

/// A leaf's layout: unsupported unless flat and at most optional. A fixed-length byte array
/// without a positive length is a malformed schema.
fn layout(leaf: &Leaf) -> Result<Result<Layout, Unsupported>, FooterError> {
    let physical = match leaf.physical {
        PhysicalType::Boolean => Physical::Boolean,
        PhysicalType::Int32 => Physical::Int32,
        PhysicalType::Int64 => Physical::Int64,
        PhysicalType::Float => Physical::Float,
        PhysicalType::Double => Physical::Double,
        PhysicalType::ByteArray => Physical::ByteArray,
        PhysicalType::FixedLenByteArray => {
            match leaf.type_length.and_then(|len| usize::try_from(len).ok()) {
                Some(width) if width > 0 => Physical::FixedLenByteArray(width),
                _ => return Err(FooterError::Schema),
            }
        }
        PhysicalType::Int96 => return Ok(Err(Unsupported::Int96)),
    };
    if !leaf.is_flat() {
        return Ok(Err(Unsupported::Nested));
    }
    Ok(Ok(Layout {
        physical,
        optional: leaf.max_def == 1,
    }))
}

/// Where a column chunk's pages are.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Chunk {
    /// The file offset of its first page: the dictionary page's when it has one.
    pub start: u64,
    /// Its pages' bytes in the file, headers included.
    pub len: u64,
    /// Its pages' bytes once decompressed, headers included: `None` where the footer gives 0,
    /// which no page takes, as early versions of DuckDB do.
    pub uncompressed: Option<NonZeroU64>,
    /// Its dictionary page's bytes in the file, header included: from `start` to its first data
    /// page. `None` when the footer places no dictionary page before its data pages.
    pub dictionary: Option<u64>,
    /// Its codec's Thrift code.
    pub codec: i32,
    /// The encodings its data pages may use, as a set: bit `n` for code `n`, and bit 63 for any
    /// code past 62. From the footer's `encoding_stats`, which count data pages' encodings,
    /// where it has them; else from its `encodings`, which some writers fill with the
    /// dictionary page's encoding too. `None` when the footer names none, as early versions of
    /// DuckDB do: pages have an encoding, so a list of none says nothing.
    pub encodings: Option<u64>,
    /// Whether a scan may pass over its pages by the ranges in their headers.
    pub page_ranges: PageRanges,
}

/// Whether the least and greatest values that a chunk's page headers give are its rows'.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PageRanges {
    Believed,
    /// Its writer gets them wrong ([`misstates_timestamps`]): no page is passed over by them.
    Ignored,
}

/// Whether the writer a footer names in `created_by` gives TIMESTAMP columns the wrong least and
/// greatest values, in the footer and page headers alike. Parquet.Net takes them in UTC where the
/// rows are local times, and in milliseconds whatever the column's unit: read in the source of
/// 4.25.0 and 6.1.0, its last official release. A maintained copy's release notes give the fix to
/// 6.2.0: tell versions apart here once an official release is known to have it. NULL counts are
/// right.
fn misstates_timestamps(created_by: &[u8]) -> bool {
    created_by.starts_with(b"Parquet.Net")
}

impl Chunk {
    /// The chunk of a column its file lacks, whose every row is NULL or a constant that its table
    /// has. It has no bytes, as no chunk of a file's rows does: its footer is refused for one.
    pub const ABSENT: Self = Self {
        start: FIRST_PAGE,
        len: 0,
        uncompressed: None,
        dictionary: None,
        codec: 0,
        encodings: None,
        page_ranges: PageRanges::Believed,
    };

    /// Whether its data pages may use `encoding`: they may when the footer does not say.
    pub fn may_use(&self, encoding: Encoding) -> bool {
        self.encodings.is_none_or(|set| set & encoding.codes() != 0)
    }

    /// The most bytes one of its pages can take once decompressed. Where the footer gives no
    /// size, what its bytes in the file can decompress to, and what a page's header can say.
    pub fn largest_page(&self) -> u64 {
        match self.uncompressed {
            Some(size) => size.get(),
            None => self.most_decompressed(),
        }
    }

    /// Out of line, as a scan's budgets ask for each chunk's largest page many times over.
    #[cold]
    fn most_decompressed(&self) -> u64 {
        Codec::from_code(self.codec)
            .and_then(|codec| codec.most_decompressed(self.len))
            .map_or(MAX_PAGE, |most| most.min(MAX_PAGE))
    }

    /// About its pages' bytes once decompressed, to weigh it by: where the footer gives no size,
    /// its bytes in the file. A bound on nothing.
    pub fn weight(&self) -> u64 {
        self.uncompressed.map_or(self.len, NonZeroU64::get)
    }
}

/// A file's footer, checked.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Footer {
    /// The leaf columns, in schema order.
    leaves: Vec<Leaf>,
    /// Each leaf's layout.
    layouts: Vec<Result<Layout, Unsupported>>,
    /// Each row group's rows.
    row_groups: Vec<u64>,
    /// Row group `g`'s chunk of column `c` is at `g * leaves.len() + c`.
    chunks: Vec<Chunk>,
    /// Whether each of `chunks` has its decompressed size.
    sizes_every_chunk: bool,
}

impl Footer {
    /// A footer from its parts, as a planner sends them in place of the file's metadata:
    /// `chunks` holds row group `g`'s chunk of column `c` at `g * leaves.len() + c`.
    ///
    /// Checked as `read` checks what it can without the file: there are columns, none of
    /// fixed-length byte arrays of no width; there is a chunk for each column of each row group;
    /// chunks start after the file's magic; and chunks' ends and the rows add up without
    /// overflow. That each chunk lies in the file's data is for the sender to have checked: a
    /// read past the file's end fails at the host.
    pub fn new(
        leaves: Vec<Leaf>,
        row_groups: Vec<u64>,
        chunks: Vec<Chunk>,
    ) -> Result<Self, FooterError> {
        if leaves.is_empty() {
            return Err(FooterError::Schema);
        }
        let layouts = leaves.iter().map(layout).collect::<Result<Vec<_>, _>>()?;
        let n = leaves.len();
        if row_groups.len().checked_mul(n) != Some(chunks.len()) {
            // The first row group short of chunks; with too many, the one past the last.
            return Err(FooterError::RowGroup(
                row_groups.len().min(chunks.len() / n),
            ));
        }
        // A dictionary page leaves room for a data page after it.
        let placed = |chunk: &Chunk| {
            chunk.start >= FIRST_PAGE
                && chunk.start.checked_add(chunk.len).is_some()
                && chunk
                    .dictionary
                    .is_none_or(|dictionary| dictionary < chunk.len)
        };
        let mut sizes_every_chunk = true;
        for (at, chunk) in chunks.iter().enumerate() {
            if !placed(chunk) {
                let (row_group, column) = (at / n, at % n);
                return Err(FooterError::Chunk { row_group, column });
            }
            sizes_every_chunk &= chunk.uncompressed.is_some();
        }
        let rows = row_groups
            .iter()
            .try_fold(0u64, |sum, &rows| sum.checked_add(rows));
        if rows.is_none() {
            return Err(FooterError::Rows);
        }
        Ok(Self {
            leaves,
            layouts,
            row_groups,
            chunks,
            sizes_every_chunk,
        })
    }

    /// Its parts, as [`Footer::new`] takes them.
    #[cfg(any(test, feature = "test-support"))]
    pub fn into_parts(self) -> (Vec<Leaf>, Vec<u64>, Vec<Chunk>) {
        (self.leaves, self.row_groups, self.chunks)
    }

    /// The leaf columns, in schema order.
    pub fn leaves(&self) -> &[Leaf] {
        &self.leaves
    }

    /// Column `column`'s layout. Panics if it is out of range.
    pub fn layout(&self, column: usize) -> Result<Layout, Unsupported> {
        self.layouts[column]
    }

    /// Each row group's rows.
    pub fn row_groups(&self) -> &[u64] {
        &self.row_groups
    }

    pub fn rows(&self) -> u64 {
        // Cannot overflow: `new` checked the sum.
        self.row_groups.iter().sum()
    }

    /// Row group `row_group`'s chunk of column `column`. Panics if either is out of range.
    pub fn chunk(&self, row_group: usize, column: usize) -> &Chunk {
        assert!(column < self.leaves.len(), "column {column} out of range");
        &self.chunks[row_group * self.leaves.len() + column]
    }

    /// Whether it gives every chunk's decompressed size ([`Chunk::uncompressed`]).
    pub fn sizes_every_chunk(&self) -> bool {
        self.sizes_every_chunk
    }

    /// What decoding a chunk's pages needs, or why the scanner cannot. Panics if either index is
    /// out of range.
    pub fn column_type(&self, row_group: usize, column: usize) -> Result<ColumnType, Unsupported> {
        let code = self.chunk(row_group, column).codec;
        let codec = Codec::from_code(code).ok_or(Unsupported::Codec(code))?;
        let Layout { physical, optional } = self.layouts[column]?;
        Ok(ColumnType {
            physical,
            optional,
            codec,
        })
    }
}

/// Where the file's metadata is, from the file's size and its last 8 bytes.
pub fn metadata_range(file_size: u64, tail: &[u8; 8]) -> Result<Range<u64>, FooterError> {
    footer_range(file_size, tail).map_err(|_| FooterError::Trailer)
}

/// Read and check the file's metadata, which starts at `data_end`: every column chunk must end
/// by then. For tests: a planner reads a footer with its statistics
/// ([`plan_footer`](crate::plan_footer)), and a scan is sent its parts ([`Footer::new`]).
#[cfg(any(test, feature = "test-support"))]
pub fn read(metadata: &[u8], data_end: u64) -> Result<Footer, FooterError> {
    let mut parsed = map_chunks(metadata, data_end, |_, chunk| chunk)?;
    for leaf in parsed.misstated_leaves() {
        for chunk in parsed.chunks_of(leaf) {
            chunk.page_ranges = PageRanges::Ignored;
        }
    }
    Footer::new(parsed.leaves, parsed.row_groups, parsed.chunks)
}

pub(crate) struct ParsedFooter<C> {
    pub leaves: Vec<Leaf>,
    /// Each leaf's `field_id`, by which a table format names its column.
    pub field_ids: Vec<Option<i32>>,
    pub row_groups: Vec<u64>,
    pub rows: u64,
    /// In the footer's order: by row group, then by leaf.
    pub chunks: Vec<C>,
    /// [`misstates_timestamps`], of its writer.
    misstates_timestamps: bool,
}

impl<C> ParsedFooter<C> {
    /// The leaves whose ranges are not to be believed, in the footer or in page headers.
    pub fn misstated_leaves(&self) -> Vec<usize> {
        if !self.misstates_timestamps {
            return Vec::new();
        }
        let timestamp = |leaf: &Leaf| matches!(leaf.logical, Logical::Timestamp { .. });
        let leaves = self.leaves.iter().enumerate();
        leaves
            .filter_map(|(at, leaf)| timestamp(leaf).then_some(at))
            .collect()
    }

    /// Leaf `leaf`'s chunks.
    pub fn chunks_of(&mut self, leaf: usize) -> impl Iterator<Item = &mut C> {
        let columns = self.leaves.len();
        self.chunks.iter_mut().skip(leaf).step_by(columns)
    }
}

/// Validate chunks in file order and retain only the caller's representation of each one.
///
/// One walk of the metadata reads the schema and checks the chunks, so the schema must come
/// before the row groups, as `FileMetaData` numbers them and writers write them.
pub(crate) fn map_chunks<C>(
    metadata: &[u8],
    data_end: u64,
    mut map: impl FnMut(&ColumnChunkInfo<'_>, Chunk) -> C,
) -> Result<ParsedFooter<C>, FooterError> {
    let schema_leaves: OnceCell<(Vec<Leaf>, Vec<Option<i32>>)> = OnceCell::new();
    let mut chunks = Vec::new();
    let mut row_groups = Vec::new();
    // The first failure stops the walk, with a Thrift error standing in for it.
    let failure = Cell::new(None);
    let mut misstates = false;
    let stop = |error| {
        failure.set(Some(error));
        Err(Thrift::UnexpectedStop)
    };
    let summary = scan_footer_with(
        metadata,
        |info| {
            let Some((leaves, _)) = schema_leaves.get() else {
                return stop(FooterError::Schema);
            };
            match add(&info, leaves, data_end, chunks.len(), &mut row_groups) {
                Ok(chunk) => {
                    chunks.push(map(&info, chunk));
                    Ok(())
                }
                Err(error) => stop(error),
            }
        },
        |field, value| match field.id {
            2 => schema(field, value, path_budget(metadata.len()))
                .and_then(|schema| schema_leaves.set(schema).map_err(|_| FooterError::Schema))
                .or_else(stop),
            // `created_by`.
            6 if field.kind == WireType::Binary => {
                misstates = misstates_timestamps(Reader::new(value).binary()?);
                Ok(())
            }
            _ => Ok(()),
        },
    );
    if let Some(error) = failure.get() {
        return Err(error);
    }
    let summary = summary?;
    let (leaves, field_ids) = schema_leaves.into_inner().ok_or(FooterError::Schema)?;
    let columns = leaves.len();
    let groups = usize::try_from(summary.row_groups).map_err(|_| FooterError::RowGroup(0))?;
    if groups.checked_mul(columns) != Some(chunks.len()) {
        return Err(FooterError::RowGroup(chunks.len() / columns));
    }
    let rows = row_groups
        .iter()
        .try_fold(0u64, |sum, &rows| sum.checked_add(rows))
        .ok_or(FooterError::Rows)?;
    if summary.num_rows.and_then(|n| u64::try_from(n).ok()) != Some(rows) {
        return Err(FooterError::Rows);
    }
    leaves.iter().try_for_each(|leaf| layout(leaf).map(drop))?;
    Ok(ParsedFooter {
        leaves,
        field_ids,
        row_groups,
        rows,
        chunks,
        misstates_timestamps: misstates,
    })
}

/// Check one column chunk against its place `at` and its column; the first chunk of a row group
/// adds the group's rows.
fn add(
    info: &ColumnChunkInfo<'_>,
    leaves: &[Leaf],
    data_end: u64,
    at: usize,
    row_groups: &mut Vec<u64>,
) -> Result<Chunk, FooterError> {
    let (row_group, column) = (info.row_group as usize, info.index as usize);
    if (row_group, column) != (at / leaves.len(), at % leaves.len()) {
        // The group with too few chunks is the expected one; with too many, this one.
        return Err(FooterError::RowGroup(row_group.min(at / leaves.len())));
    }
    if info.external_file.is_some() {
        return Err(FooterError::ExternalFile);
    }
    if column == 0 {
        let rows = info.row_group_rows.and_then(|n| u64::try_from(n).ok());
        row_groups.push(rows.ok_or(FooterError::RowGroup(row_group))?);
    }
    let physical = leaves[column].physical;
    chunk(info, physical, data_end)
        .or_else(|| (row_groups.last() == Some(&0)).then(|| unread_chunk(info, physical))?)
        .ok_or(FooterError::Chunk { row_group, column })
}

/// The most a page header, whose sizes are of 32 bits, gives a page.
const MAX_PAGE: u64 = i32::MAX as u64;

/// The file's magic comes before any page.
const FIRST_PAGE: u64 = 4;

/// Where a column chunk's pages start, from its first data page's offset and the footer's
/// dictionary page offset. Some writers set a dictionary offset on chunks without a dictionary
/// page (0, for one); as parquet-java does, it counts only after the magic and before the
/// first data page.
fn chunk_start(data: u64, dictionary: Option<u64>) -> u64 {
    dictionary
        .filter(|dictionary| (FIRST_PAGE..data).contains(dictionary))
        .unwrap_or(data)
}

/// The encodings a column chunk's data pages may use ([`Chunk::encodings`]): the footer's page
/// encoding stats where it has them, else the chunk's encodings.
fn chunk_encodings(info: &ColumnChunkInfo<'_>) -> Option<u64> {
    (info.data_page_encodings.or(info.encodings)).filter(|&listed| listed != 0)
}

/// A column chunk out of place in a row group of no rows, as a chunk of no bytes. No page of it is
/// read, so it may be placed anywhere: parquet-cpp gives a data page it never wrote offset 0.
#[cold]
fn unread_chunk(info: &ColumnChunkInfo<'_>, physical: PhysicalType) -> Option<Chunk> {
    let codec = info.codec?;
    (info.physical_type == Some(physical.code())).then_some(Chunk {
        codec,
        ..Chunk::ABSENT
    })
}

fn chunk(info: &ColumnChunkInfo<'_>, physical: PhysicalType, data_end: u64) -> Option<Chunk> {
    let offset = |value: Option<i64>| value.and_then(|v| u64::try_from(v).ok());
    let data = offset(info.data_page_offset)?;
    let start = chunk_start(data, offset(info.dictionary_page_offset));
    let len = offset(info.compressed_size)?;
    let end = start.checked_add(len)?;
    let inside = start >= FIRST_PAGE && data < end && end <= data_end;
    if !inside || info.physical_type != Some(physical.code()) {
        return None;
    }
    Some(Chunk {
        start,
        len,
        uncompressed: NonZeroU64::new(offset(info.uncompressed_size)?),
        dictionary: (start < data).then(|| data - start),
        codec: info.codec?,
        encodings: chunk_encodings(info),
        page_ranges: PageRanges::Believed,
    })
}

#[cfg(test)]
mod tests;
