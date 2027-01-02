//! One page: its header, checked against its column; decompression into the page's place in
//! memory, from its stored bytes in pieces as reads bring them; and decoding its rows into a
//! batch.
//!
//! A data page's values are decoded densely, one per present row, by the kernels in
//! [`crate::encoding`] and [`crate::delta`], then spread in place among the rows' NULLs.
//! [`DataPage`] is plain data about positions in the decompressed page, which the caller passes
//! again on each call, so the page may move in memory between calls.

mod data;
mod nested;

use compact_parquet_thrift::parquet::{page_header, PageHeader};
use compact_parquet_thrift::Error as Thrift;
use compact_parquet_thrift::{Reader, WireType};

use crate::codec::{Codec, Decompressor};
use crate::encoding::{self, supported, Encoding, Physical};
use crate::Malformed;

pub use data::{dictionary, DataPage, DictEmit, Out};
pub use nested::{NestedColumn, NestedError, NestedFile, Slot, Value};

/// What a page needs to know of its column.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ColumnType {
    pub physical: Physical,
    /// Whether rows may be NULL: a maximum definition level of 1 rather than 0. Nested columns
    /// are rejected with the footer.
    pub optional: bool,
    pub codec: Codec,
}

/// A page header, checked against its column.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Header {
    /// The page's bytes in the file, after the header.
    pub stored: usize,
    /// Its bytes decompressed: the room it takes in memory.
    pub size: usize,
    /// Bytes at the page's start that are stored uncompressed: a V2 page's levels.
    raw: usize,
    /// How the rest is stored.
    codec: Codec,
    pub kind: Kind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    /// The chunk's dictionary: `entries` PLAIN values.
    Dictionary {
        entries: u32,
    },
    Data(Data),
}

/// A data page, as its header describes it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Data {
    /// Rows in the page, NULLs included.
    pub rows: u32,
    pub encoding: Encoding,
    /// The least and greatest of its values, if its header's statistics give them.
    pub bounds: Option<(i64, i64)>,
    physical: Physical,
    /// The bytes of a V2 page's repetition levels, before its definition levels. A flat column
    /// needs none, but some writers give them, each 0.
    repetition: usize,
    levels: Levels,
}

#[cfg(test)]
impl Data {
    pub(crate) fn plain_required_int32(rows: u32) -> Self {
        Self {
            rows,
            encoding: Encoding::Plain,
            bounds: None,
            physical: Physical::Int32,
            repetition: 0,
            levels: Levels::None,
        }
    }
}

/// Where a data page's definition levels are.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Levels {
    /// None: the column is required, so every row is present.
    None,
    /// A V1 page's: a 4-byte length, then the levels, before the values.
    V1,
    /// A V2 page's: `bytes` after its repetition levels, holding exactly `nulls` NULLs.
    V2 { bytes: usize, nulls: u32 },
}

/// The page header at the start of `bytes`, and its length; `None` if `bytes` ends before it.
pub fn header(bytes: &[u8], column: ColumnType) -> Result<Option<(Header, usize)>, Malformed> {
    match page_header(bytes) {
        Ok((parsed, len)) => {
            let mut header = check(parsed, column)?;
            if let Kind::Data(data) = &mut header.kind {
                data.bounds = bounds(&bytes[..len], column.physical);
            }
            Ok(Some((header, len)))
        }
        Err(Thrift::EndOfInput) => Ok(None),
        Err(_) => Err(Malformed::Header),
    }
}

/// The least and greatest of an INT32 or INT64 data page's values, as its header's statistics
/// give them (`min_value` and `max_value`, which current writers set): `None` if they are
/// missing or not of the column's width. A pair ordered unsigned, as for an unsigned logical
/// type, still bounds the values read as signed when both have the same sign; a least above the
/// greatest says nothing.
fn bounds(header: &[u8], physical: Physical) -> Option<(i64, i64)> {
    let int = |bytes: &[u8]| match physical {
        Physical::Int32 => Some(i64::from(i32::from_le_bytes(bytes.try_into().ok()?))),
        Physical::Int64 => Some(i64::from_le_bytes(bytes.try_into().ok()?)),
        _ => None,
    };
    if !matches!(physical, Physical::Int32 | Physical::Int64) {
        return None;
    }
    let (min, max) = statistics(header).ok()??;
    let (min, max) = (int(min)?, int(max)?);
    (min <= max).then_some((min, max))
}

/// A page's least and greatest values, as its header's statistics store them.
type MinMax<'a> = (&'a [u8], &'a [u8]);

/// A data page header's statistics' `min_value` and `max_value`, if it gives both: a V1 page's
/// are in field 5 of its field 5, a V2 page's in field 8 of its field 8.
fn statistics(header: &[u8]) -> Result<Option<MinMax<'_>>, Thrift> {
    let mut reader = Reader::new(header);
    let mut root = reader.structure()?;
    while let Some(field) = root.next_field()? {
        if !matches!(field.id, 5 | 8) || field.kind != WireType::Struct {
            root.skip(field.kind)?;
            continue;
        }
        let mut page = root.structure()?;
        while let Some(inner) = page.next_field()? {
            if inner.id != field.id || inner.kind != WireType::Struct {
                page.skip(inner.kind)?;
                continue;
            }
            let (mut min, mut max) = (None, None);
            let mut stats = page.structure()?;
            while let Some(stat) = stats.next_field()? {
                match (stat.id, stat.kind) {
                    (5, WireType::Binary) => max = Some(stats.binary()?),
                    (6, WireType::Binary) => min = Some(stats.binary()?),
                    _ => stats.skip(stat.kind)?,
                }
            }
            return Ok(min.zip(max));
        }
    }
    Ok(None)
}

/// A page in the encoding of `code`, which is not read: one that Parquet has, or a damaged header.
fn unread(code: i32) -> Malformed {
    match encoding::name(code) {
        Some(_) => Malformed::Encoding(code),
        None => Malformed::Header,
    }
}

/// Check a parsed header against its column, so that only pages this module decodes get past
/// it.
fn check(h: PageHeader, column: ColumnType) -> Result<Header, Malformed> {
    let count = |v: Option<i32>| {
        v.and_then(|v| u32::try_from(v).ok())
            .ok_or(Malformed::Header)
    };
    let encoding = |code: Option<i32>| {
        let code = code.ok_or(Malformed::Header)?;
        Encoding::from_code(code)
            .filter(|&e| supported(column.physical, e))
            .ok_or(unread(code))
    };
    let data = |rows, encoding, repetition, levels| {
        Kind::Data(Data {
            rows,
            encoding,
            bounds: None,
            physical: column.physical,
            repetition,
            levels,
        })
    };
    let (stored, size) = (count(h.compressed_size)?, count(h.uncompressed_size)?);
    let (stored, size) = (stored as usize, size as usize);
    let (kind, raw, compressed) = match h.page_type {
        Some(2) => {
            // PLAIN, or PLAIN_DICTIONARY from older writers.
            match h.dictionary_encoding.ok_or(Malformed::Header)? {
                0 | 2 => {}
                code => return Err(unread(code)),
            }
            let entries = count(h.dictionary_num_values)?;
            (Kind::Dictionary { entries }, 0, true)
        }
        Some(0) => {
            let levels = match (column.optional, h.data_v1_definition_encoding) {
                (false, _) => Levels::None,
                (true, Some(3)) => Levels::V1,
                // Only RLE levels: BIT_PACKED (4) is deprecated, and refused.
                (true, code) => return Err(unread(code.ok_or(Malformed::Header)?)),
            };
            let rows = count(h.data_v1_num_values)?;
            let encoding = encoding(h.data_v1_encoding)?;
            (data(rows, encoding, 0, levels), 0, true)
        }
        Some(3) => {
            let v2 = h.data_v2.ok_or(Malformed::Header)?;
            let (rows, nulls) = (count(v2.num_rows)?, count(v2.num_nulls)?);
            let defs = count(v2.definition_levels_bytes)? as usize;
            let repetition = count(v2.repetition_levels_bytes)? as usize;
            let raw = repetition.saturating_add(defs);
            // A flat column has one value per row, whatever its repetition levels; a required one
            // has no NULLs and no definition levels.
            let flat = count(v2.num_values)? == rows;
            let required = nulls == 0 && defs == 0;
            if !flat || nulls > rows || raw > stored.min(size) || !(column.optional || required) {
                return Err(Malformed::Header);
            }
            let levels = match column.optional {
                true => Levels::V2 { bytes: defs, nulls },
                false => Levels::None,
            };
            (
                data(rows, encoding(v2.encoding)?, repetition, levels),
                raw,
                v2.is_compressed,
            )
        }
        _ => return Err(Malformed::Header),
    };
    // A part of no bytes that holds none was never compressed, whatever the header says: no codec
    // writes nothing for nothing. Spark writes a V2 page of NULLs alone so.
    let empty = stored == raw && size == raw;
    Ok(Header {
        stored,
        size,
        raw,
        codec: if compressed && !empty {
            column.codec
        } else {
            Codec::Uncompressed
        },
        kind,
    })
}

impl Header {
    /// Begin decompressing the page. Its stored bytes then go to [`Self::feed`] in pieces of
    /// any size, in order, and [`Self::finish`] checks the page is whole.
    pub fn start(&self, decompressor: &mut Decompressor) {
        decompressor.start(self.codec);
    }

    /// Take the next piece of the page's stored bytes, the `fed` bytes before it already
    /// taken, into `page`, of `self.size` bytes. A V2 page's levels come first, stored as they
    /// are.
    pub fn feed(
        &self,
        piece: &[u8],
        fed: usize,
        page: &mut [u8],
        decompressor: &mut Decompressor,
    ) -> Result<(), Malformed> {
        let (levels, values) = piece.split_at(self.raw.saturating_sub(fed).min(piece.len()));
        let (raw, out) = page
            .split_at_mut_checked(self.raw)
            .ok_or(Malformed::PageSize)?;
        if !levels.is_empty() {
            raw[fed..fed + levels.len()].copy_from_slice(levels);
        }
        decompressor.feed(values, out)
    }

    /// Check the page is whole, `fed` stored bytes having been taken: all of them, and every
    /// byte of `page` written.
    pub fn finish(
        &self,
        fed: usize,
        page: &[u8],
        decompressor: &mut Decompressor,
    ) -> Result<(), Malformed> {
        let out = page.get(self.raw..).ok_or(Malformed::PageSize)?;
        decompressor.finish(out)?;
        match fed == self.stored {
            true => Ok(()),
            false => Err(Malformed::Truncated),
        }
    }

    /// Decompress the page's stored bytes `body`, all of them, into `page`: for a file held whole,
    /// as a scan feeds a page its bytes as they arrive.
    pub fn decompress(
        &self,
        body: &[u8],
        page: &mut [u8],
        decompressor: &mut Decompressor,
    ) -> Result<(), Malformed> {
        self.start(decompressor);
        self.feed(body, 0, page, decompressor)?;
        self.finish(body.len(), page, decompressor)
    }
}

#[cfg(test)]
mod tests;
