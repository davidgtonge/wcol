//! The file footer: its columns, its row groups, and where each column chunk's pages are.
//!
//! Everything is checked once, here, so that the scanner can trust what it is given: a chunk lies
//! in the file's data, row groups hold one chunk per column in schema order, and the file's rows
//! are its row groups' rows. A column or codec the scanner cannot decode does not fail the file,
//! since a scan may never read it: it is recorded as [`Unsupported`], and asking for its
//! [`ColumnType`] says so before any page is read.
//!
//! Reading a footer allocates (names, and a few words per column chunk); nothing after it does.

use std::cell::{Cell, OnceCell};
use std::ops::Range;

use compact_parquet_thrift::parquet::{footer_range, scan_footer_with, ColumnChunkInfo};
use compact_parquet_thrift::{Error as Thrift, Field, Reader, WireType};
use wcol_data::catalog::{Logical, TimeUnit};

use crate::codec::Codec;
use crate::encoding::{Encoding, Physical};
use crate::page::ColumnType;

/// Why a footer cannot be read.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FooterError {
    /// The file does not end in `PAR1`, or its metadata length does not fit the file.
    Trailer,
    /// The metadata is not well-formed Thrift.
    Thrift(Thrift),
    /// The schema is missing, empty, not a tree or after the row groups; or an element has a
    /// repetition the format does not define, a leaf has no physical type, a
    /// FIXED_LEN_BYTE_ARRAY no positive length, a name is not UTF-8, a logical type is no
    /// member of its union, or the leaves' paths outgrow the metadata ([`path_budget`]).
    Schema,
    /// A row group without exactly one chunk per column, in schema order, or without a row
    /// count.
    RowGroup(usize),
    /// A column chunk outside the file's data, without a codec or data page, or whose physical
    /// type differs from its column's.
    Chunk { row_group: usize, column: usize },
    /// The file's rows differ from the sum of its row groups' rows.
    Rows,
    /// Column chunks stored in another file.
    ExternalFile,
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
    /// INT96 (3), which nothing in WCOL reads, or a code the format does not define.
    Physical(i32),
    /// A codec the scanner does not decompress, by its Thrift code.
    Codec(i32),
    /// A codec this build was compiled without: gzip without the `gzip` feature. Raised when a
    /// scan opens, since a planner without it may still size the scan.
    NotBuilt(Codec),
}

/// A leaf column, as the schema declares it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Leaf {
    /// Its path: the names of the groups above it and its own, joined by dots. A top-level
    /// column's is its name.
    pub name: String,
    /// Its physical type's Thrift code.
    pub physical: i32,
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
        let (physical, type_length) = match physical {
            Physical::Boolean => (0, None),
            Physical::Int32 => (1, None),
            Physical::Int64 => (2, None),
            Physical::Float => (4, None),
            Physical::Double => (5, None),
            Physical::ByteArray => (6, None),
            Physical::FixedLenByteArray(width) => (7, i32::try_from(width).ok()),
        };
        Self {
            name: name.to_owned(),
            physical,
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
        0 => Physical::Boolean,
        1 => Physical::Int32,
        2 => Physical::Int64,
        4 => Physical::Float,
        5 => Physical::Double,
        6 => Physical::ByteArray,
        7 => match leaf.type_length.and_then(|len| usize::try_from(len).ok()) {
            Some(width) if width > 0 => Physical::FixedLenByteArray(width),
            _ => return Err(FooterError::Schema),
        },
        code => return Ok(Err(Unsupported::Physical(code))),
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
    /// Its pages' bytes once decompressed, headers included.
    pub uncompressed: u64,
    /// Its dictionary page's bytes in the file, header included: from `start` to its first data
    /// page. `None` when the footer places no dictionary page before its data pages.
    pub dictionary: Option<u64>,
    /// Its codec's Thrift code.
    pub codec: i32,
    /// The encodings its data pages may use, as a set: bit `n` for code `n`, and bit 63 for any
    /// code past 62. From the footer's `encoding_stats`, which count data pages' encodings,
    /// where it has them; else from its `encodings`, which some writers fill with the
    /// dictionary page's encoding too. `None` when the footer has neither.
    pub encodings: Option<u64>,
}

impl Chunk {
    /// The chunk of a column its file lacks, whose every row is NULL. It has no bytes, as no
    /// chunk of a file does: [`read`] refuses one.
    pub const ABSENT: Self = Self {
        start: FIRST_PAGE,
        len: 0,
        uncompressed: 0,
        dictionary: None,
        codec: 0,
        encodings: None,
    };

    /// Whether its data pages may use `encoding`: they may when the footer does not say.
    pub fn may_use(&self, encoding: Encoding) -> bool {
        self.encodings.is_none_or(|set| set & encoding.codes() != 0)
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
    pub row_groups: Vec<u64>,
    /// Row group `g`'s chunk of column `c` is at `g * leaves.len() + c`.
    chunks: Vec<Chunk>,
}

impl Footer {
    /// A footer from its parts, as a planner sends them in place of the file's metadata:
    /// `chunks` holds row group `g`'s chunk of column `c` at `g * leaves.len() + c`.
    ///
    /// Checked as [`read`] checks what it can without the file: there are columns, none of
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
        if let Some(at) = chunks.iter().position(|chunk| !placed(chunk)) {
            let (row_group, column) = (at / n, at % n);
            return Err(FooterError::Chunk { row_group, column });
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
        })
    }

    /// Its parts, as [`Footer::new`] takes them.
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

    pub fn rows(&self) -> u64 {
        // Cannot overflow: `new` checked the sum.
        self.row_groups.iter().sum()
    }

    /// Row group `row_group`'s chunk of column `column`. Panics if either is out of range.
    pub fn chunk(&self, row_group: usize, column: usize) -> Chunk {
        assert!(column < self.leaves.len(), "column {column} out of range");
        self.chunks[row_group * self.leaves.len() + column]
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
/// by then.
pub fn read(metadata: &[u8], data_end: u64) -> Result<Footer, FooterError> {
    read_each(metadata, data_end, |_, _| {})
}

/// [`read`], handing `each` every column chunk once it is checked, with its footer entry, in the
/// footer's order: for what a planner keeps beside the footer, such as statistics.
///
/// One walk of the metadata reads the schema and checks the chunks, so the schema must come
/// before the row groups, as `FileMetaData` numbers them and writers write them.
pub fn read_each(
    metadata: &[u8],
    data_end: u64,
    mut each: impl FnMut(&ColumnChunkInfo<'_>, &Chunk),
) -> Result<Footer, FooterError> {
    let parsed = map_chunks(metadata, data_end, |info, chunk| {
        each(info, &chunk);
        chunk
    })?;
    Ok(Footer {
        leaves: parsed.leaves,
        layouts: parsed.layouts,
        row_groups: parsed.row_groups,
        chunks: parsed.chunks,
    })
}

pub(crate) struct ParsedFooter<C> {
    pub leaves: Vec<Leaf>,
    /// Each leaf's `field_id`, by which a table format names its column.
    pub field_ids: Vec<Option<i32>>,
    layouts: Vec<Result<Layout, Unsupported>>,
    pub row_groups: Vec<u64>,
    pub rows: u64,
    pub chunks: Vec<C>,
}

/// Validate chunks in file order and retain only the caller's representation of each one.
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
    let layouts = leaves.iter().map(layout).collect::<Result<Vec<_>, _>>()?;
    Ok(ParsedFooter {
        leaves,
        field_ids,
        layouts,
        row_groups,
        rows,
        chunks,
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
    chunk(info, leaves[column].physical, data_end).ok_or(FooterError::Chunk { row_group, column })
}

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
    info.data_page_encodings.or(info.encodings)
}

fn chunk(info: &ColumnChunkInfo<'_>, code: i32, data_end: u64) -> Option<Chunk> {
    let offset = |value: Option<i64>| value.and_then(|v| u64::try_from(v).ok());
    let data = offset(info.data_page_offset)?;
    let start = chunk_start(data, offset(info.dictionary_page_offset));
    let len = offset(info.compressed_size)?;
    let end = start.checked_add(len)?;
    let inside = start >= FIRST_PAGE && data < end && end <= data_end;
    if !inside || info.physical_type != Some(code) {
        return None;
    }
    Some(Chunk {
        start,
        len,
        uncompressed: offset(info.uncompressed_size)?,
        dictionary: (start < data).then(|| data - start),
        codec: info.codec?,
        encodings: chunk_encodings(info),
    })
}

/// The schema's leaves and their field ids, in order, from `FileMetaData.schema`: its `field` and value's bytes,
/// naming them within `budget` bytes ([`path_budget`]).
fn schema(
    field: Field,
    value: &[u8],
    budget: usize,
) -> Result<(Vec<Leaf>, Vec<Option<i32>>), FooterError> {
    field.expect(WireType::List)?;
    let mut reader = Reader::new(value);
    let list = reader.list_header()?;
    if list.element != WireType::Struct {
        return Err(FooterError::Schema);
    }
    let leaves = flatten(&mut reader, list.len, budget)?;
    if leaves.0.is_empty() {
        return Err(FooterError::Schema);
    }
    Ok(leaves)
}

/// The most bytes a schema's leaf paths may take together, for metadata of `len` bytes. Every
/// row group names each leaf's path again in its chunks' metadata, so a file's paths fit in
/// its metadata; a file of no row groups gets 1 MiB. Past that, a schema nesting many leaves
/// deep would cost the square of its size.
fn path_budget(len: usize) -> usize {
    len.max(1 << 20)
}

/// A group whose children are still to come.
struct Group {
    left: u32,
    /// Optional and repeated levels above and including the group, and of those the repeated
    /// ones. They saturate: only 0, 1 and more matter.
    def: u8,
    rep: u8,
    /// The length of the path before the group's name, which its last child cuts it back to.
    path: usize,
}

/// Walk the schema's elements, a depth-first tree, to its leaves, naming each by its path in
/// at most `budget` bytes in all. Iterative, so a hostile footer's deep nesting cannot overflow
/// the stack: the open groups are a vector that grows with the metadata's size.
fn flatten(
    reader: &mut Reader<'_>,
    elements: u32,
    budget: usize,
) -> Result<(Vec<Leaf>, Vec<Option<i32>>), FooterError> {
    let (mut leaves, mut field_ids) = (Vec::new(), Vec::new());
    let mut open: Vec<Group> = Vec::new();
    // The open groups' names below the root, joined by dots.
    let mut path = String::new();
    let mut named = 0usize;
    for index in 0..elements {
        let element = element(reader)?;
        let name = std::str::from_utf8(element.name).map_err(|_| FooterError::Schema)?;
        let children =
            u32::try_from(element.num_children.unwrap_or(0)).map_err(|_| FooterError::Schema)?;
        let (def, rep) = match open.last_mut() {
            // The root's repetition, if it has one, means nothing; it must have children.
            None if index == 0 && children > 0 => (0, 0),
            // A childless root, or elements after the tree ends.
            None => return Err(FooterError::Schema),
            Some(parent) => {
                parent.left -= 1;
                let (def, rep) = (parent.def, parent.rep);
                match element.repetition {
                    None | Some(0) => (def, rep),
                    Some(1) => (def.saturating_add(1), rep),
                    Some(2) => (def.saturating_add(1), rep.saturating_add(1)),
                    Some(_) => return Err(FooterError::Schema),
                }
            }
        };
        let before = path.len();
        if index > 0 {
            if !path.is_empty() {
                path.push('.');
            }
            path.push_str(name);
        }
        if children > 0 {
            open.push(Group {
                left: children,
                def,
                rep,
                path: before,
            });
        } else {
            named = named.saturating_add(path.len());
            if named > budget {
                return Err(FooterError::Schema);
            }
            leaves.push(leaf(&element, path.clone(), def, rep)?);
            field_ids.push(element.field_id);
            path.truncate(before);
        }
        while let Some(group) = open.pop_if(|group| group.left == 0) {
            path.truncate(group.path);
        }
    }
    if !open.is_empty() {
        return Err(FooterError::Schema);
    }
    Ok((leaves, field_ids))
}

fn leaf(
    element: &Element<'_>,
    name: String,
    max_def: u8,
    max_rep: u8,
) -> Result<Leaf, FooterError> {
    let logical = match element.logical {
        Some(logical) => logical,
        None => element.converted.map_or(Logical::None, |code| {
            converted(code, element.precision, element.scale)
        }),
    };
    Ok(Leaf {
        name,
        physical: element.physical.ok_or(FooterError::Schema)?,
        type_length: element.type_length,
        logical,
        max_def,
        max_rep,
    })
}

/// A `SchemaElement`'s fields that say where it sits and what it holds.
struct Element<'a> {
    name: &'a [u8],
    physical: Option<i32>,
    type_length: Option<i32>,
    repetition: Option<i32>,
    num_children: Option<i32>,
    /// Its `ConvertedType`, and a DECIMAL's scale and precision.
    converted: Option<i32>,
    scale: Option<i32>,
    precision: Option<i32>,
    field_id: Option<i32>,
    /// Its `LogicalType`, which readers take over the converted type.
    logical: Option<Logical>,
}

fn element<'a>(reader: &mut Reader<'a>) -> Result<Element<'a>, FooterError> {
    let mut fields = reader.structure()?;
    let mut element = Element {
        name: &[],
        physical: None,
        type_length: None,
        repetition: None,
        num_children: None,
        converted: None,
        scale: None,
        precision: None,
        field_id: None,
        logical: None,
    };
    while let Some(field) = fields.next_field()? {
        let slot = match field.id {
            1 => &mut element.physical,
            2 => &mut element.type_length,
            3 => &mut element.repetition,
            5 => &mut element.num_children,
            6 => &mut element.converted,
            7 => &mut element.scale,
            8 => &mut element.precision,
            9 => &mut element.field_id,
            4 => {
                field.expect(WireType::Binary)?;
                element.name = fields.binary()?;
                continue;
            }
            10 => {
                field.expect(WireType::Struct)?;
                element.logical = Some(logical_type(&mut fields)?);
                continue;
            }
            _ => {
                fields.skip(field.kind)?;
                continue;
            }
        };
        field.expect(WireType::I32)?;
        *slot = Some(fields.i32()?);
    }
    Ok(element)
}

/// A `ConvertedType` by its code, with a DECIMAL's precision and scale. Its TIME and TIMESTAMP
/// are local, as DuckDB reads them, though the format calls them adjusted to UTC: the same
/// values, printed without an offset.
fn converted(code: i32, precision: Option<i32>, scale: Option<i32>) -> Logical {
    let integer = |bits, signed| Logical::Integer { bits, signed };
    let time = |unit| Logical::Time { unit, utc: false };
    let timestamp = |unit| Logical::Timestamp { unit, utc: false };
    match code {
        0 => Logical::String,
        1 | 2 => Logical::Other(2),
        3 => Logical::Other(3),
        4 => Logical::Enum,
        // A missing precision is no precision a DECIMAL can have.
        5 => Logical::Decimal {
            precision: digits(precision.unwrap_or(0)),
            scale: digits(scale.unwrap_or(0)),
        },
        6 => Logical::Date,
        7 => time(TimeUnit::Millis),
        8 => time(TimeUnit::Micros),
        9 => timestamp(TimeUnit::Millis),
        10 => timestamp(TimeUnit::Micros),
        11 => integer(8, false),
        12 => integer(16, false),
        13 => integer(32, false),
        14 => integer(64, false),
        15 => integer(8, true),
        16 => integer(16, true),
        17 => integer(32, true),
        18 => integer(64, true),
        19 => Logical::Json,
        20 => Logical::Bson,
        21 => Logical::Interval,
        _ => Logical::Other(0),
    }
}

/// A `LogicalType` union: its member, each a struct. A member WCOL does not know, or one
/// missing what it needs, is [`Logical::Other`]; a union of no member, malformed.
fn logical_type(reader: &mut Reader<'_>) -> Result<Logical, FooterError> {
    let mut union = reader.structure()?;
    let mut logical = None;
    while let Some(field) = union.next_field()? {
        field.expect(WireType::Struct)?;
        let member = match field.id {
            5 => decimal(&mut union)?,
            7 | 8 => time(&mut union)?.map(|(unit, utc)| match field.id {
                7 => Logical::Time { unit, utc },
                _ => Logical::Timestamp { unit, utc },
            }),
            10 => integer(&mut union)?,
            id => {
                union.skip(WireType::Struct)?;
                Some(match id {
                    1 => Logical::String,
                    4 => Logical::Enum,
                    6 => Logical::Date,
                    11 => Logical::Null,
                    12 => Logical::Json,
                    13 => Logical::Bson,
                    14 => Logical::Uuid,
                    15 => Logical::Float16,
                    _ => Logical::Other(id),
                })
            }
        };
        logical = Some(member.unwrap_or(Logical::Other(field.id)));
    }
    logical.ok_or(FooterError::Schema)
}

/// A DECIMAL's scale (1) and precision (2).
fn decimal(reader: &mut Reader<'_>) -> Result<Option<Logical>, FooterError> {
    let mut fields = reader.structure()?;
    let (mut scale, mut precision) = (None, None);
    while let Some(field) = fields.next_field()? {
        let slot = match field.id {
            1 => &mut scale,
            2 => &mut precision,
            _ => {
                fields.skip(field.kind)?;
                continue;
            }
        };
        field.expect(WireType::I32)?;
        *slot = Some(fields.i32()?);
    }
    Ok(precision
        .zip(scale)
        .map(|(precision, scale)| Logical::Decimal {
            precision: digits(precision),
            scale: digits(scale),
        }))
}

/// A DECIMAL's precision or scale as [`Logical::Decimal`] keeps it: one past a byte, or below
/// 0, as `u8::MAX`, which no DECIMAL WCOL reads has.
fn digits(value: i32) -> u8 {
    u8::try_from(value).unwrap_or(u8::MAX)
}

/// A TIME's or TIMESTAMP's unit (2, a union of empty structs) and whether it is adjusted to
/// UTC (1).
fn time(reader: &mut Reader<'_>) -> Result<Option<(TimeUnit, bool)>, FooterError> {
    let mut fields = reader.structure()?;
    let (mut unit, mut utc) = (None, None);
    while let Some(field) = fields.next_field()? {
        match field.id {
            1 => utc = Some(field.bool_value()?),
            2 => {
                field.expect(WireType::Struct)?;
                let mut units = fields.structure()?;
                while let Some(member) = units.next_field()? {
                    member.expect(WireType::Struct)?;
                    units.skip(WireType::Struct)?;
                    unit = match member.id {
                        1 => Some(TimeUnit::Millis),
                        2 => Some(TimeUnit::Micros),
                        3 => Some(TimeUnit::Nanos),
                        _ => None,
                    };
                }
            }
            _ => fields.skip(field.kind)?,
        }
    }
    Ok(unit.zip(utc))
}

/// An INTEGER's width in bits (1) and whether it is signed (2).
fn integer(reader: &mut Reader<'_>) -> Result<Option<Logical>, FooterError> {
    let mut fields = reader.structure()?;
    let (mut bits, mut signed) = (None, None);
    while let Some(field) = fields.next_field()? {
        match field.id {
            1 => {
                field.expect(WireType::Byte)?;
                bits = u8::try_from(fields.i8()?).ok();
            }
            2 => signed = Some(field.bool_value()?),
            _ => fields.skip(field.kind)?,
        }
    }
    Ok(bits
        .zip(signed)
        .map(|(bits, signed)| Logical::Integer { bits, signed }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use compact_parquet_thrift::{SliceSink, Writer};

    /// A `SchemaElement`: name, physical type, type length, repetition and children.
    type El = (
        &'static str,
        Option<i32>,
        Option<i32>,
        Option<i32>,
        Option<i32>,
    );

    fn leaf(name: &'static str, physical: i32, repetition: i32) -> El {
        let length = (physical == 7).then_some(16);
        (name, Some(physical), length, Some(repetition), None)
    }

    fn group(name: &'static str, repetition: i32, children: i32) -> El {
        (name, None, None, Some(repetition), Some(children))
    }

    /// Each row group's rows, if given, and column chunks.
    type Groups = Vec<(Option<i64>, Vec<Cc>)>;

    /// A column chunk's metadata, as a writer gives it.
    #[derive(Clone, Copy)]
    struct Cc {
        physical: Option<i32>,
        codec: Option<i32>,
        data: Option<i64>,
        dictionary: Option<i64>,
        compressed: Option<i64>,
        uncompressed: Option<i64>,
        encodings: Option<&'static [i32]>,
        /// `encoding_stats`: (page type, encoding, count).
        stats: Option<&'static [(i32, i32, i32)]>,
        external: bool,
    }

    fn cc(physical: i32, data: i64, len: i64) -> Cc {
        Cc {
            physical: Some(physical),
            codec: Some(1),
            data: Some(data),
            dictionary: None,
            compressed: Some(len),
            uncompressed: Some(len * 2),
            encodings: Some(&[0, 3]),
            stats: None,
            external: false,
        }
    }

    /// File metadata in Thrift: the schema, then each row group's rows and chunks, then the
    /// file's rows (when given).
    fn metadata(schema: &[El], groups: &[(Option<i64>, Vec<Cc>)], rows: Option<i64>) -> Vec<u8> {
        metadata_lists(schema, groups, rows, 1)
    }

    /// The same, with the row groups' list written `lists` times.
    fn metadata_lists(
        schema: &[El],
        groups: &[(Option<i64>, Vec<Cc>)],
        rows: Option<i64>,
        lists: usize,
    ) -> Vec<u8> {
        let mut buffer = vec![0u8; 1 << 16];
        let mut w = Writer::new(SliceSink::new(&mut buffer));
        w.structure(|w| {
            w.field_i32(1, 2)?;
            w.field_header(2, WireType::List)?;
            w.list_header(WireType::Struct, schema.len() as u32)?;
            for &(name, physical, length, repetition, children) in schema {
                w.structure(|w| {
                    let fields = [(1, physical), (2, length), (3, repetition)];
                    for (id, value) in fields {
                        value.map_or(Ok(()), |v| w.field_i32(id, v))?;
                    }
                    w.field_binary(4, name.as_bytes())?;
                    children.map_or(Ok(()), |v| w.field_i32(5, v))
                })?;
            }
            if let Some(rows) = rows {
                w.field_i64(3, rows)?;
            }
            for _ in 0..lists {
                w.field_header(4, WireType::List)?;
                w.list_header(WireType::Struct, groups.len() as u32)?;
                for (rows, chunks) in groups {
                    w.structure(|w| {
                        w.field_header(1, WireType::List)?;
                        w.list_header(WireType::Struct, chunks.len() as u32)?;
                        for c in chunks {
                            w.structure(|w| {
                                if c.external {
                                    w.field_binary(1, b"other.parquet")?;
                                }
                                w.field_i64(2, 0)?;
                                w.field_struct(3, |w| {
                                    c.physical.map_or(Ok(()), |v| w.field_i32(1, v))?;
                                    if let Some(codes) = c.encodings {
                                        w.field_header(2, WireType::List)?;
                                        w.list_header(WireType::I32, codes.len() as u32)?;
                                        codes.iter().try_for_each(|&code| w.i32(code))?;
                                    }
                                    c.codec.map_or(Ok(()), |v| w.field_i32(4, v))?;
                                    if let Some(stats) = c.stats {
                                        w.field_header(13, WireType::List)?;
                                        w.list_header(WireType::Struct, stats.len() as u32)?;
                                        for &(page, encoding, count) in stats {
                                            w.structure(|w| {
                                                w.field_i32(1, page)?;
                                                w.field_i32(2, encoding)?;
                                                w.field_i32(3, count)
                                            })?;
                                        }
                                    }
                                    w.field_i64(5, 1)?;
                                    c.uncompressed.map_or(Ok(()), |v| w.field_i64(6, v))?;
                                    c.compressed.map_or(Ok(()), |v| w.field_i64(7, v))?;
                                    c.data.map_or(Ok(()), |v| w.field_i64(9, v))?;
                                    c.dictionary.map_or(Ok(()), |v| w.field_i64(11, v))
                                })
                            })?;
                        }
                        w.field_i64(2, 0)?;
                        rows.map_or(Ok(()), |v| w.field_i64(3, v))
                    })?;
                }
            }
            Ok(())
        })
        .unwrap();
        w.into_inner().as_written().to_vec()
    }

    /// Where the data ends in the files built here.
    const END: u64 = 1000;

    /// Three columns, in two row groups of 10 and 5 rows.
    fn flat() -> (Vec<El>, Groups) {
        let schema = vec![
            group("schema", 0, 3),
            leaf("id", 2, 0),
            leaf("name", 6, 1),
            leaf("uuid", 7, 1),
        ];
        let groups = vec![
            (
                Some(10),
                vec![cc(2, 4, 100), cc(6, 104, 100), cc(7, 204, 100)],
            ),
            (
                Some(5),
                vec![cc(2, 304, 50), cc(6, 354, 50), cc(7, 404, 50)],
            ),
        ];
        (schema, groups)
    }

    fn read_flat(change: impl FnOnce(&mut Vec<El>, &mut Groups)) -> Result<Footer, FooterError> {
        let (mut schema, mut groups) = flat();
        change(&mut schema, &mut groups);
        read(&metadata(&schema, &groups, Some(15)), END)
    }

    fn layouts(footer: &Footer) -> Vec<Result<Layout, Unsupported>> {
        (0..footer.leaves.len()).map(|c| footer.layout(c)).collect()
    }

    fn optional(physical: Physical) -> Result<Layout, Unsupported> {
        Ok(Layout {
            physical,
            optional: true,
        })
    }

    /// A footer built from a read footer's parts is that footer; parts that cannot work are
    /// errors, as `read` gives them.
    #[test]
    fn a_footer_is_built_from_its_parts_and_checked() {
        let read = read_flat(|_, _| {}).unwrap();
        let parts = || {
            (
                read.leaves.clone(),
                read.row_groups.clone(),
                read.chunks.clone(),
            )
        };
        let (columns, row_groups, chunks) = parts();
        assert_eq!(Footer::new(columns, row_groups, chunks), Ok(read.clone()));
        assert_eq!(read.clone().into_parts(), parts());

        let (_, row_groups, chunks) = parts();
        assert_eq!(
            Footer::new(Vec::new(), row_groups, chunks),
            Err(FooterError::Schema)
        );
        let (mut columns, row_groups, chunks) = parts();
        columns[2].type_length = Some(0);
        assert_eq!(
            Footer::new(columns, row_groups, chunks),
            Err(FooterError::Schema)
        );
        let (columns, row_groups, mut chunks) = parts();
        chunks.pop();
        assert_eq!(
            Footer::new(columns, row_groups, chunks),
            Err(FooterError::RowGroup(1))
        );
        let (columns, row_groups, mut chunks) = parts();
        chunks.push(chunks[0]);
        assert_eq!(
            Footer::new(columns, row_groups, chunks),
            Err(FooterError::RowGroup(2))
        );
        let bad = Err(FooterError::Chunk {
            row_group: 1,
            column: 1,
        });
        let (columns, row_groups, mut chunks) = parts();
        chunks[4].start = 3;
        assert_eq!(Footer::new(columns, row_groups, chunks), bad);
        let (columns, row_groups, mut chunks) = parts();
        chunks[4].len = u64::MAX;
        assert_eq!(Footer::new(columns, row_groups, chunks), bad);
        // A dictionary page that fills the chunk leaves no room for its data pages.
        let (columns, row_groups, mut chunks) = parts();
        chunks[4].dictionary = Some(chunks[4].len);
        assert_eq!(Footer::new(columns, row_groups, chunks), bad);
        let (columns, row_groups, mut chunks) = parts();
        chunks[4].dictionary = Some(chunks[4].len - 1);
        assert!(Footer::new(columns, row_groups, chunks).is_ok());
        let (columns, mut row_groups, chunks) = parts();
        row_groups[1] = u64::MAX;
        assert_eq!(
            Footer::new(columns, row_groups, chunks),
            Err(FooterError::Rows)
        );
    }

    #[test]
    fn a_flat_file_is_read() {
        let footer = read_flat(|_, _| {}).unwrap();
        let names: Vec<_> = footer.leaves().iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["id", "name", "uuid"]);
        assert_eq!(
            footer.leaves()[2],
            Leaf::flat("uuid", Physical::FixedLenByteArray(16), true)
        );
        assert_eq!(
            layouts(&footer),
            [
                Ok(Layout {
                    physical: Physical::Int64,
                    optional: false
                }),
                optional(Physical::ByteArray),
                optional(Physical::FixedLenByteArray(16)),
            ]
        );
        assert_eq!(
            (footer.row_groups.as_slice(), footer.rows()),
            (&[10, 5][..], 15)
        );
        let chunk = Chunk {
            start: 354,
            len: 50,
            uncompressed: 100,
            dictionary: None,
            codec: Codec::Snappy.code(),
            encodings: Some(1 | 1 << 3),
        };
        assert_eq!(footer.chunk(1, 1), chunk);
        let column = ColumnType {
            physical: Physical::ByteArray,
            optional: true,
            codec: Codec::Snappy,
        };
        assert_eq!(footer.column_type(1, 1), Ok(column));
    }

    #[test]
    fn a_chunk_may_use_the_encodings_its_footer_lists_or_any_if_none() {
        let footer = read_flat(|_, groups| {
            groups[0].1[1].encodings = Some(&[2, 0, 7]);
            groups[0].1[2].encodings = Some(&[]);
            groups[1].1[1].encodings = None;
            // The stats name the data pages' encodings, and win over the list.
            groups[1].1[2].encodings = Some(&[0, 8]);
            groups[1].1[2].stats = Some(&[(2, 0, 1), (0, 8, 3)]);
            groups[1].1[0].encodings = None;
            groups[1].1[0].stats = Some(&[(3, 7, 1)]);
        })
        .unwrap();
        let may_use = |g, c, e| footer.chunk(g, c).may_use(e);
        assert!(may_use(0, 1, Encoding::Dictionary) && may_use(0, 1, Encoding::DeltaByteArray));
        assert!(!may_use(0, 1, Encoding::Rle) && !may_use(0, 1, Encoding::DeltaLengthByteArray));
        assert!(!may_use(0, 2, Encoding::Plain));
        assert!(may_use(1, 1, Encoding::DeltaByteArray) && may_use(1, 1, Encoding::Plain));
        assert!(may_use(1, 2, Encoding::Dictionary) && !may_use(1, 2, Encoding::Plain));
        assert!(may_use(1, 0, Encoding::DeltaByteArray) && !may_use(1, 0, Encoding::Plain));
    }

    #[test]
    fn nesting_is_supported_up_to_one_optional_level() {
        let schema = [
            group("schema", 0, 5),
            group("required", 0, 2),
            leaf("a", 1, 1),
            leaf("b", 1, 0),
            group("optional", 1, 2),
            leaf("c", 1, 0),
            leaf("d", 1, 1),
            group("list", 2, 1),
            leaf("e", 1, 0),
            leaf("f", 1, 2),
            leaf("g", 1, 1),
        ];
        let chunks = (0..7).map(|i| cc(1, 4 + i * 10, 10)).collect();
        let footer = read(&metadata(&schema, &[(Some(3), chunks)], Some(3)), END).unwrap();
        let required = Ok(Layout {
            physical: Physical::Int32,
            optional: false,
        });
        let nested = Err(Unsupported::Nested);
        let int32 = optional(Physical::Int32);
        assert_eq!(
            layouts(&footer),
            [int32, required, int32, nested, nested, nested, int32]
        );
        // Each leaf is named by its path, so no two share a name.
        let names: Vec<_> = footer.leaves().iter().map(|c| c.name.as_str()).collect();
        let paths = [
            "required.a",
            "required.b",
            "optional.c",
            "optional.d",
            "list.e",
        ];
        assert_eq!(names, [&paths[..], &["f", "g"]].concat());
        assert_eq!(footer.column_type(0, 3), Err(Unsupported::Nested));
    }

    #[test]
    fn unsupported_types_and_codecs_fail_only_their_columns() {
        let footer = read_flat(|schema, groups| {
            schema[1] = leaf("time", 3, 0);
            groups[0].1[0].physical = Some(3);
            groups[1].1[0].physical = Some(3);
            groups[1].1[2].codec = Some(7);
        })
        .unwrap();
        assert_eq!(footer.layout(0), Err(Unsupported::Physical(3)));
        assert_eq!(footer.column_type(0, 0), Err(Unsupported::Physical(3)));
        assert_eq!(footer.column_type(1, 2), Err(Unsupported::Codec(7)));
        assert!(footer.column_type(0, 2).is_ok());
    }

    #[test]
    fn a_dictionary_offset_counts_only_before_the_data_page() {
        let start = |dictionary| {
            let footer = read_flat(|_, groups| groups[0].1[1].dictionary = dictionary).unwrap();
            let chunk = footer.chunk(0, 1);
            (chunk.start, chunk.dictionary)
        };
        assert_eq!(start(None), (104, None));
        assert_eq!(start(Some(110)), (104, None));
        assert_eq!(start(Some(0)), (104, None));
        assert_eq!(start(Some(-5)), (104, None));
        // A real one, before the data page; the chunk's length then counts from it, and its
        // dictionary page is what lies before the data page.
        let footer = read_flat(|_, groups| {
            let c = &mut groups[0].1[1];
            (c.dictionary, c.data) = (Some(104), Some(150));
        })
        .unwrap();
        let chunk = footer.chunk(0, 1);
        assert_eq!(
            (chunk.start, chunk.len, chunk.dictionary),
            (104, 100, Some(46))
        );
    }

    #[test]
    fn bad_footers_are_errors() {
        type Change = fn(&mut Vec<El>, &mut Groups);
        let chunk = |row_group, column| FooterError::Chunk { row_group, column };
        let cases: [(Change, FooterError); 23] = [
            (|_, g| g[1].1[2].data = None, chunk(1, 2)),
            (|_, g| g[1].1[2].data = Some(-1), chunk(1, 2)),
            // The data page past the chunk's end, its dictionary page at the start.
            (
                |_, g| (g[1].1[2].dictionary, g[1].1[2].data) = (Some(404), Some(454)),
                chunk(1, 2),
            ),
            (|_, g| g[0].1[0].data = Some(3), chunk(0, 0)),
            (|_, g| g[1].1[2].compressed = Some(-1), chunk(1, 2)),
            (|_, g| g[1].1[2].compressed = Some(0), chunk(1, 2)),
            (|_, g| g[1].1[2].compressed = Some(597), chunk(1, 2)),
            (|_, g| g[1].1[2].compressed = Some(i64::MAX), chunk(1, 2)),
            (|_, g| g[1].1[2].compressed = None, chunk(1, 2)),
            (|_, g| g[1].1[2].uncompressed = None, chunk(1, 2)),
            (|_, g| g[1].1[2].codec = None, chunk(1, 2)),
            (|_, g| g[1].1[2].physical = Some(1), chunk(1, 2)),
            (|_, g| g[1].1[2].physical = None, chunk(1, 2)),
            (|_, g| g[1].1[1].external = true, FooterError::ExternalFile),
            (|_, g| _ = g[0].1.pop(), FooterError::RowGroup(0)),
            (|_, g| g[0].1.push(cc(2, 4, 1)), FooterError::RowGroup(0)),
            (|_, g| _ = g[1].1.pop(), FooterError::RowGroup(1)),
            (|_, g| g[1].1.clear(), FooterError::RowGroup(1)),
            (|_, g| g[1].0 = None, FooterError::RowGroup(1)),
            (|_, g| g[1].0 = Some(-1), FooterError::RowGroup(1)),
            (|_, g| g[1].0 = Some(6), FooterError::Rows),
            (|s, _| s[3].2 = None, FooterError::Schema),
            (|s, _| s[3].2 = Some(0), FooterError::Schema),
        ];
        for (i, (change, error)) in cases.into_iter().enumerate() {
            assert_eq!(read_flat(change), Err(error), "case {i}");
        }
    }

    #[test]
    fn bad_schemas_are_errors() {
        let int = leaf("a", 1, 0);
        let schemas: [&[El]; 9] = [
            &[],
            &[group("schema", 0, 0)],
            &[group("schema", 0, 2), int],
            &[group("schema", 0, 1), int, int],
            &[group("schema", 0, -1)],
            &[group("schema", 0, 1), ("a", None, None, Some(0), None)],
            &[group("schema", 0, 1), ("a", Some(1), None, Some(3), None)],
            &[
                group("schema", 0, 1),
                ("\u{ff}", Some(1), None, Some(0), None),
            ],
            &[int],
        ];
        for (i, schema) in schemas.into_iter().enumerate() {
            let mut bytes = metadata(schema, &[], Some(0));
            if i == 7 {
                // Not UTF-8: Latin-1's ÿ, where the name's two UTF-8 bytes were.
                let at = bytes
                    .windows(2)
                    .position(|w| w == "\u{ff}".as_bytes())
                    .unwrap();
                bytes.splice(at..at + 2, [0xff, b' ']);
            }
            assert_eq!(read(&bytes, END), Err(FooterError::Schema), "schema {i}");
        }
        // A schema written `copies` times, after a row group of a chunk when `late`: once and
        // before any chunk is a footer; none, twice, or after a chunk is not.
        let schemas = |copies, late: bool| {
            let mut buffer = vec![0u8; 256];
            let mut w = Writer::new(SliceSink::new(&mut buffer));
            w.structure(|w| {
                if late {
                    w.field_header(4, WireType::List)?;
                    w.list_header(WireType::Struct, 1)?;
                    w.structure(|w| {
                        w.field_header(1, WireType::List)?;
                        w.list_header(WireType::Struct, 1)?;
                        w.structure(|_| Ok(()))
                    })?;
                }
                for _ in 0..copies {
                    w.field_header(2, WireType::List)?;
                    w.list_header(WireType::Struct, 2)?;
                    w.structure(|w| w.field_i32(5, 1))?;
                    w.structure(|w| w.field_i32(1, 1))?;
                }
                w.field_i64(3, 0)
            })
            .unwrap();
            read(w.into_inner().as_written(), END)
        };
        assert!(schemas(1, false).is_ok());
        assert_eq!(schemas(0, false), Err(FooterError::Schema));
        assert_eq!(schemas(2, false), Err(FooterError::Schema));
        assert_eq!(schemas(1, true), Err(FooterError::Schema));
    }

    #[test]
    fn the_file_rows_must_be_the_row_groups_rows() {
        let (schema, groups) = flat();
        for rows in [None, Some(14), Some(16), Some(-15)] {
            assert_eq!(
                read(&metadata(&schema, &groups, rows), END),
                Err(FooterError::Rows)
            );
        }
        let empty = read(&metadata(&schema, &[], Some(0)), END).unwrap();
        assert_eq!((empty.rows(), empty.row_groups.len()), (0, 0));
        // A row group of no rows is a row group.
        let mut no_rows = groups.clone();
        no_rows[1].0 = Some(0);
        let footer = read(&metadata(&schema, &no_rows, Some(10)), END).unwrap();
        assert_eq!(footer.row_groups, [10, 0]);
    }

    #[test]
    fn the_row_groups_are_listed_once() {
        let (schema, groups) = flat();
        for rows in [15, 30] {
            let twice = metadata_lists(&schema, &groups, Some(rows), 2);
            // The second list's row groups start again at 0.
            assert_eq!(read(&twice, END), Err(FooterError::RowGroup(0)), "{rows}");
        }
    }

    /// File metadata of only `schema` and no row group, built in a buffer large enough for
    /// schemas too large for [`metadata`]'s.
    fn schema_only(schema: &[El]) -> Vec<u8> {
        let mut buffer = vec![0u8; 4 << 20];
        let mut w = Writer::new(SliceSink::new(&mut buffer));
        w.structure(|w| {
            w.field_header(2, WireType::List)?;
            w.list_header(WireType::Struct, schema.len() as u32)?;
            for &(name, physical, _, repetition, children) in schema {
                w.structure(|w| {
                    physical.map_or(Ok(()), |v| w.field_i32(1, v))?;
                    repetition.map_or(Ok(()), |v| w.field_i32(3, v))?;
                    w.field_binary(4, name.as_bytes())?;
                    children.map_or(Ok(()), |v| w.field_i32(5, v))
                })?;
            }
            w.field_i64(3, 0)
        })
        .unwrap();
        w.into_inner().as_written().to_vec()
    }

    #[test]
    fn deep_nesting_does_not_overflow_the_stack() {
        let depth = 200_000;
        let mut schema = vec![group("schema", 0, 1)];
        schema.extend((0..depth).map(|_| group("g", 0, 1)));
        schema.push(leaf("a", 1, 1));
        let footer = read(&schema_only(&schema), END).unwrap();
        assert_eq!(layouts(&footer), [optional(Physical::Int32)]);
        assert_eq!(footer.leaves()[0].name.len(), 2 * depth + 1);
    }

    /// Many leaves deep in a small footer would cost the square of its size to name: past the
    /// footer's size, or 1 MiB, the schema is refused; within it, read.
    #[test]
    fn leaf_paths_are_bounded_by_the_footer() {
        let nested = |depth: usize, leaves: usize| {
            let mut schema = vec![group("schema", 0, 1)];
            schema.extend((1..depth).map(|_| group("g", 0, 1)));
            schema.push(group("g", 0, leaves as i32));
            schema.extend((0..leaves).map(|_| leaf("a", 1, 1)));
            schema_only(&schema)
        };
        let footer = read(&nested(300, 300), END).unwrap();
        assert_eq!(footer.leaves().len(), 300);
        assert!(footer.leaves().iter().all(|leaf| leaf.name.len() == 601));
        assert_eq!(read(&nested(1000, 1000), END), Err(FooterError::Schema));
    }

    /// The leaves read from file metadata of a root and one INT32 leaf `c`, with what `annotate`
    /// writes after its other fields.
    fn annotated(
        annotate: impl FnOnce(&mut Writer<SliceSink<'_>>) -> Result<(), Thrift>,
    ) -> Result<Vec<Leaf>, FooterError> {
        let mut buffer = vec![0u8; 1 << 10];
        let mut w = Writer::new(SliceSink::new(&mut buffer));
        w.structure(|w| {
            w.field_header(2, WireType::List)?;
            w.list_header(WireType::Struct, 2)?;
            w.structure(|w| {
                w.field_binary(4, b"schema")?;
                w.field_i32(5, 1)
            })?;
            w.structure(|w| {
                w.field_i32(1, 1)?;
                w.field_i32(3, 1)?;
                w.field_binary(4, b"c")?;
                annotate(w)
            })?;
            w.field_i64(3, 0)
        })
        .unwrap();
        read(w.into_inner().as_written(), END).map(|footer| footer.into_parts().0)
    }

    /// A `LogicalType` union of one member, `id`, whose struct `member` writes.
    fn union(
        id: i16,
        member: impl FnOnce(&mut Writer<SliceSink<'_>>) -> Result<(), Thrift>,
    ) -> impl FnOnce(&mut Writer<SliceSink<'_>>) -> Result<(), Thrift> {
        move |w| w.field_struct(10, |w| w.field_struct(id, member))
    }

    fn logical(annotate: impl FnOnce(&mut Writer<SliceSink<'_>>) -> Result<(), Thrift>) -> Logical {
        annotated(annotate).unwrap()[0].logical
    }

    #[test]
    fn every_converted_type_is_read() {
        use Logical as L;
        let utc = false;
        let integer = |bits, signed| L::Integer { bits, signed };
        let expected = [
            (0, L::String),
            (1, L::Other(2)),
            (2, L::Other(2)),
            (3, L::Other(3)),
            (4, L::Enum),
            (6, L::Date),
            (
                7,
                L::Time {
                    unit: TimeUnit::Millis,
                    utc,
                },
            ),
            (
                8,
                L::Time {
                    unit: TimeUnit::Micros,
                    utc,
                },
            ),
            (
                9,
                L::Timestamp {
                    unit: TimeUnit::Millis,
                    utc,
                },
            ),
            (
                10,
                L::Timestamp {
                    unit: TimeUnit::Micros,
                    utc,
                },
            ),
            (11, integer(8, false)),
            (12, integer(16, false)),
            (13, integer(32, false)),
            (14, integer(64, false)),
            (15, integer(8, true)),
            (16, integer(16, true)),
            (17, integer(32, true)),
            (18, integer(64, true)),
            (19, L::Json),
            (20, L::Bson),
            (21, L::Interval),
            (22, L::Other(0)),
        ];
        for (code, want) in expected {
            assert_eq!(logical(|w| w.field_i32(6, code)), want, "{code}");
        }
        let decimal = |w: &mut Writer<SliceSink<'_>>| {
            w.field_i32(6, 5)?;
            w.field_i32(7, 2)?;
            w.field_i32(8, 9)
        };
        let want = L::Decimal {
            precision: 9,
            scale: 2,
        };
        assert_eq!(logical(decimal), want);
        // Past a byte, or below 0, a precision or scale reads as one no DECIMAL has.
        let unread = |w: &mut Writer<SliceSink<'_>>| {
            w.field_i32(6, 5)?;
            w.field_i32(7, -1)?;
            w.field_i32(8, 300)
        };
        let want = L::Decimal {
            precision: u8::MAX,
            scale: u8::MAX,
        };
        assert_eq!(logical(unread), want);
        assert_eq!(logical(|_| Ok(())), L::None);
    }

    #[test]
    fn every_logical_type_is_read_and_wins_over_the_converted_type() {
        use Logical as L;
        let empty = |_: &mut Writer<SliceSink<'_>>| Ok(());
        for (id, want) in [
            (1, L::String),
            (2, L::Other(2)),
            (3, L::Other(3)),
            (4, L::Enum),
            (6, L::Date),
            (11, L::Null),
            (12, L::Json),
            (13, L::Bson),
            (14, L::Uuid),
            (15, L::Float16),
            (16, L::Other(16)),
            (17, L::Other(17)),
            (99, L::Other(99)),
        ] {
            assert_eq!(logical(union(id, empty)), want, "{id}");
        }
        let decimal = union(5, |w| {
            w.field_i32(1, 3)?;
            w.field_i32(2, 18)
        });
        let want = L::Decimal {
            precision: 18,
            scale: 3,
        };
        assert_eq!(logical(decimal), want);
        let integer = union(10, |w| {
            w.field_header(1, WireType::Byte)?;
            w.i8(16)?;
            w.field_bool(2, false)
        });
        let want = L::Integer {
            bits: 16,
            signed: false,
        };
        assert_eq!(logical(integer), want);
        for (id, unit, code) in [
            (7, TimeUnit::Millis, 1),
            (8, TimeUnit::Micros, 2),
            (8, TimeUnit::Nanos, 3),
        ] {
            for utc in [false, true] {
                let time = union(id, |w| {
                    w.field_bool(1, utc)?;
                    w.field_struct(2, |w| w.field_struct(code, |_| Ok(())))
                });
                let want = match id {
                    7 => L::Time { unit, utc },
                    _ => L::Timestamp { unit, utc },
                };
                // Before it, a converted TIMESTAMP_MICROS, local.
                let both = |w: &mut Writer<SliceSink<'_>>| {
                    w.field_i32(6, 10)?;
                    time(w)
                };
                assert_eq!(logical(both), want);
            }
        }
    }

    #[test]
    fn a_logical_type_missing_what_it_needs_is_other_and_one_of_no_member_malformed() {
        let integer = union(10, |w| {
            w.field_header(1, WireType::Byte)?;
            w.i8(32)
        });
        assert_eq!(logical(integer), Logical::Other(10));
        let time = union(8, |w| w.field_bool(1, true));
        assert_eq!(logical(time), Logical::Other(8));
        let unit = union(7, |w| {
            w.field_bool(1, true)?;
            w.field_struct(2, |w| w.field_struct(9, |_| Ok(())))
        });
        assert_eq!(logical(unit), Logical::Other(7));
        let decimal = union(5, |w| w.field_i32(1, 2));
        assert_eq!(logical(decimal), Logical::Other(5));
        let none = |w: &mut Writer<SliceSink<'_>>| w.field_struct(10, |_| Ok(()));
        assert_eq!(annotated(none), Err(FooterError::Schema));
    }

    #[test]
    fn every_truncation_is_an_error() {
        let (schema, groups) = flat();
        let bytes = metadata(&schema, &groups, Some(15));
        assert!(read(&bytes, END).is_ok());
        for len in 0..bytes.len() {
            assert!(
                read(&bytes[..len], END).is_err(),
                "{len} of {} bytes",
                bytes.len()
            );
        }
    }

    #[test]
    fn the_trailer_gives_the_metadata_range() {
        let tail = |len: u32| {
            let mut tail = [0u8; 8];
            tail[..4].copy_from_slice(&len.to_le_bytes());
            tail[4..].copy_from_slice(b"PAR1");
            tail
        };
        assert_eq!(metadata_range(100, &tail(50)), Ok(42..92));
        assert_eq!(metadata_range(100, &tail(88)), Ok(4..92));
        assert_eq!(metadata_range(100, &tail(89)), Err(FooterError::Trailer));
        assert_eq!(metadata_range(7, &tail(0)), Err(FooterError::Trailer));
        let mut bad = tail(50);
        bad[7] = b'2';
        assert_eq!(metadata_range(100, &bad), Err(FooterError::Trailer));
    }
}
