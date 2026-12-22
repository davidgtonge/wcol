//! One page: its header, checked against its column; decompression into the page's place in
//! memory, from its stored bytes in pieces as reads bring them; and decoding its rows into a
//! batch.
//!
//! A data page's values are decoded densely, one per present row, by the kernels in
//! [`crate::encoding`] and [`crate::delta`], then spread in place among the rows' NULLs.
//! [`DataPage`] is plain data about positions in the decompressed page, which the caller passes
//! again on each call, so the page may move in memory between calls.

use compact_parquet_thrift::parquet::{page_header, PageHeader};
use compact_parquet_thrift::Error as Thrift;
use compact_parquet_thrift::{Reader, WireType};

use crate::bytes::take;
use crate::codec::{Codec, Decompressor};
use crate::decode;
use crate::delta::{DeltaBytes, DeltaInts, DeltaLengthBytes};
use crate::encoding::{
    plain, plain_bools, plain_bytes, supported, Encoding, Ids, Physical, RleBools,
};
use crate::levels::Hybrid;
use crate::Malformed;
use wcol_predicate::mask::filter_word;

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
    /// A V2 page's: its first `bytes`, holding exactly `nulls` NULLs.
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
            .ok_or(Malformed::Encoding(code))
    };
    let data = |rows, encoding, levels| {
        Kind::Data(Data {
            rows,
            encoding,
            bounds: None,
            physical: column.physical,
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
                code => return Err(Malformed::Encoding(code)),
            }
            let entries = count(h.dictionary_num_values)?;
            (Kind::Dictionary { entries }, 0, true)
        }
        Some(0) => {
            let levels = match (column.optional, h.data_v1_definition_encoding) {
                (false, _) => Levels::None,
                (true, Some(3)) => Levels::V1,
                // Only RLE levels: BIT_PACKED (4) is deprecated, and refused.
                (true, code) => return Err(Malformed::Encoding(code.ok_or(Malformed::Header)?)),
            };
            let rows = count(h.data_v1_num_values)?;
            (data(rows, encoding(h.data_v1_encoding)?, levels), 0, true)
        }
        Some(3) => {
            let v2 = h.data_v2.ok_or(Malformed::Header)?;
            let (rows, nulls) = (count(v2.num_rows)?, count(v2.num_nulls)?);
            let defs = count(v2.definition_levels_bytes)? as usize;
            // A flat column has one value per row and no repetition levels; a required one has
            // no NULLs and no definition levels either.
            let flat = count(v2.num_values)? == rows && count(v2.repetition_levels_bytes)? == 0;
            let required = nulls == 0 && defs == 0;
            if !flat || nulls > rows || defs > stored.min(size) || !(column.optional || required) {
                return Err(Malformed::Header);
            }
            let levels = match column.optional {
                true => Levels::V2 { bytes: defs, nulls },
                false => Levels::None,
            };
            (
                data(rows, encoding(v2.encoding)?, levels),
                defs,
                v2.is_compressed,
            )
        }
        _ => return Err(Malformed::Header),
    };
    Ok(Header {
        stored,
        size,
        raw,
        codec: if compressed {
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

    /// Decompress the page's stored bytes `body`, all of them, into `page`.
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

/// Where a read puts its rows' values: each slice holds at least the rows asked for. Numbers
/// keep their physical width, booleans a byte each (0 or 1): nothing widens them here.
pub enum Out<'a> {
    Int64(&'a mut [i64]),
    Int32(&'a mut [i32]),
    Bools(&'a mut [u8]),
    Double(&'a mut [f64]),
    Float(&'a mut [f32]),
    /// A dictionary-encoded page's dictionary ids.
    Ids(&'a mut [u32]),
    /// Byte arrays: each row's value appended to `data` after its first `*used` bytes, and its
    /// end there to `ends`. A NULL row is an empty value.
    Bytes {
        ends: &'a mut [u32],
        data: &'a mut [u8],
        used: &'a mut usize,
        /// The last value of a DELTA_BYTE_ARRAY page, kept from read to read for the page: see
        /// [`DeltaBytes::decode`]. The page's size is always enough: a value is a prefix of the
        /// value before it plus a suffix stored in the page, so no value is longer than all the
        /// page's suffixes together.
        previous: &'a mut [u8],
    },
}

/// Where decoding a data page is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DataPage {
    physical: Physical,
    /// Rows not yet read.
    rows: u32,
    definitions: Definitions,
    values: Values,
}

/// A data page's definition levels: which rows are present.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Definitions {
    /// None: the column is required, so every row is present.
    Required,
    V1(Hybrid),
    /// A V2 page's, which hold exactly `nulls` more NULLs.
    V2 {
        levels: Hybrid,
        nulls: u32,
    },
}

/// A page's value decoder.
// Held by value, so that starting a page allocates nothing: 472 bytes for DELTA_BYTE_ARRAY's
// two length buffers, once per column.
#[allow(clippy::large_enum_variant)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Values {
    /// PLAIN fixed-width values or byte arrays, from `at` to `end`.
    Plain {
        at: usize,
        end: usize,
    },
    /// PLAIN booleans, from bit `bit` to byte `end`.
    PlainBools {
        bit: usize,
        end: usize,
    },
    Ids(Ids),
    RleBools(RleBools),
    DeltaInts(DeltaInts),
    DeltaLengthBytes(DeltaLengthBytes),
    DeltaBytes(DeltaBytes),
}

impl Values {
    fn plain(physical: Physical, at: usize, end: usize) -> Self {
        match physical {
            Physical::Boolean => Self::PlainBools { bit: at * 8, end },
            _ => Self::Plain { at, end },
        }
    }
}

impl DataPage {
    /// Begin decoding `page`, decompressed, whose header is `data`. `dictionary` is the
    /// chunk's dictionary size, if it has one.
    pub fn new(page: &[u8], data: Data, dictionary: Option<u32>) -> Result<Self, Malformed> {
        let end = page.len();
        let (definitions, start) = match data.levels {
            Levels::None => (Definitions::Required, 0),
            Levels::V1 => {
                let (levels, stop) = Hybrid::length_prefixed(page, 0, end, 1)?;
                (Definitions::V1(levels), stop)
            }
            Levels::V2 { bytes, nulls } => {
                let levels = Hybrid::new(0, bytes, 1)?;
                (Definitions::V2 { levels, nulls }, bytes)
            }
        };
        let values = match data.encoding {
            Encoding::Plain => Values::plain(data.physical, start, end),
            Encoding::Dictionary => {
                let entries = dictionary.ok_or(Malformed::NoDictionary)?;
                Values::Ids(Ids::new(page, start, end, entries)?)
            }
            Encoding::Rle => Values::RleBools(RleBools::new(page, start, end)?),
            Encoding::DeltaBinaryPacked => Values::DeltaInts(DeltaInts::new(page, start, end)?),
            Encoding::DeltaLengthByteArray => {
                Values::DeltaLengthBytes(DeltaLengthBytes::new(page, start, end)?)
            }
            Encoding::DeltaByteArray => Values::DeltaBytes(DeltaBytes::new(page, start, end)?),
        };
        Ok(Self {
            physical: data.physical,
            rows: data.rows,
            definitions,
            values,
        })
    }

    /// Rows not yet read.
    pub fn rows_left(&self) -> u32 {
        self.rows
    }

    /// Read the next rows, as many as `present` holds or the page has left: whether each is
    /// present (1) or NULL (0) to `present`, and its value to `out`, a NULL row's as zero or
    /// empty. Returns how many rows were read: all of them, except that byte arrays stop
    /// before a value that does not fit `data`.
    ///
    /// Panics if `out` is not what the page decodes to: [`Out::Ids`] for a dictionary-encoded
    /// page, otherwise the column's physical type.
    pub fn read(
        &mut self,
        page: &[u8],
        present: &mut [u8],
        mut out: Out<'_>,
    ) -> Result<usize, Malformed> {
        let rows = present.len().min(self.rows as usize);
        let before = self.definitions;
        let values = read_levels(&mut self.definitions, page, &mut present[..rows])?;
        let base = match &out {
            Out::Bytes { used, .. } => **used,
            _ => 0,
        };
        let decoded = decode(&mut self.values, self.physical, page, values, &mut out)?;
        let rows = if decoded == values {
            rows
        } else {
            // Only byte arrays stop early. Keep the rows before the first value that did not
            // fit, and read their levels again, so that the next read starts at that row.
            let rows = rows_before(&present[..rows], decoded);
            self.definitions = before;
            read_levels(&mut self.definitions, page, &mut present[..rows])?;
            rows
        };
        spread_out(&present[..rows], decoded, base, out);
        self.read_off(rows, decoded)
    }

    /// Pass over the next `rows` rows, as many as the page has left, decoding only what finding
    /// the row after them takes: their levels, and values whose positions are not fixed.
    /// Returns how many rows were passed over. `previous` is as for [`Self::read`]'s
    /// [`Out::Bytes`]: a DELTA_BYTE_ARRAY value may share the one before it.
    pub fn skip(
        &mut self,
        page: &[u8],
        rows: usize,
        previous: &mut [u8],
    ) -> Result<usize, Malformed> {
        let rows = rows.min(self.rows as usize);
        let present = match &mut self.definitions {
            Definitions::Required => rows,
            Definitions::V1(levels) | Definitions::V2 { levels, .. } => levels.skip(page, rows)?,
        };
        skip_values(&mut self.values, self.physical, page, present, previous)?;
        self.read_off(rows, present)
    }

    /// The next rows a consume reads, as many as `present` holds or the page has left: their
    /// levels into `present`. Returns how many rows, and how many of them are present.
    fn levels(&mut self, page: &[u8], present: &mut [u8]) -> Result<(usize, usize), Malformed> {
        let rows = present.len().min(self.rows as usize);
        let n_present = read_levels(&mut self.definitions, page, &mut present[..rows])?;
        Ok((rows, n_present))
    }

    /// Count off `rows` rows read, `decoded` of them present. A V2 page holds no more NULLs
    /// than its header declares as they are read, and no fewer by the end.
    fn read_off(&mut self, rows: usize, decoded: usize) -> Result<usize, Malformed> {
        self.rows -= rows as u32;
        if let Definitions::V2 { nulls, .. } = &mut self.definitions {
            *nulls = nulls
                .checked_sub((rows - decoded) as u32)
                .ok_or(Malformed::NullCount)?;
            if self.rows == 0 && *nulls != 0 {
                return Err(Malformed::NullCount);
            }
        }
        Ok(rows)
    }

    /// PLAIN integers of `W` bytes, tested by `pass` in the page: for each 32 rows, the last
    /// fewer, `emit` gets the first one, a word of which pass, a NULL failing, and how many.
    pub fn consume_plain_ints<const W: usize>(
        &mut self,
        page: &[u8],
        present: &mut [u8],
        pass: impl Fn([u8; W]) -> bool,
        mut emit: impl FnMut(usize, u32, u32),
    ) -> Result<usize, Malformed> {
        let (rows, n_present) = self.levels(page, present)?;
        let (at, end) = plain_values(&mut self.values);
        let (values, _) = take(page, at, end, n_present * W)?.as_chunks::<W>();
        let mut blocks = values.chunks(WORD).map(|block| filter_word(block, &pass));
        if n_present == rows {
            for (row, passed) in (0..rows).step_by(WORD).zip(blocks) {
                emit(row, passed, (rows - row).min(WORD) as u32);
            }
        } else {
            // The values' results, 32 at a time, are dealt out to the rows that have a value.
            let (mut passed, mut held) = (0u64, 0);
            for (row, present) in (0..rows).step_by(WORD).zip(present[..rows].chunks(WORD)) {
                let valued = filter_word(present, |p| p != 0);
                if held < valued.count_ones() {
                    passed |= u64::from(blocks.next().unwrap_or(0)) << held;
                    held += WORD as u32;
                }
                emit(row, deposit(passed as u32, valued), present.len() as u32);
                passed >>= valued.count_ones();
                held -= valued.count_ones();
            }
        }
        self.read_off(rows, n_present)
    }

    /// Dictionary ids: RLE runs, packed blocks, and (for optional columns) NULL rows.
    pub fn consume_dict(
        &mut self,
        page: &[u8],
        present: &mut [u8],
        scratch: &mut [u32],
        mut emit: impl FnMut(DictEmit<'_>),
    ) -> Result<usize, Malformed> {
        let (rows, n_present) = self.levels(page, present)?;
        let ids = match &mut self.values {
            Values::Ids(ids) => ids,
            _ => panic!("dictionary consume on a non-dictionary page"),
        };
        if n_present == rows {
            let mut row = 0usize;
            ids.consume(page, rows, scratch, |op| match op {
                crate::levels::RunEmit::Repeat { value, count } => {
                    emit(DictEmit::Run {
                        row,
                        id: value,
                        count,
                    });
                    row += count as usize;
                }
                crate::levels::RunEmit::Packed(block) => {
                    emit(DictEmit::Block { row, ids: block });
                    row += block.len();
                }
            })?;
        } else {
            let mut dense = 0usize;
            let mut row = 0usize;
            while dense < n_present {
                let take_n = (n_present - dense).min(scratch.len());
                ids.decode(page, &mut scratch[..take_n])?;
                let mut i = 0;
                while i < take_n {
                    while row < rows && present[row] == 0 {
                        emit(DictEmit::Null { row });
                        row += 1;
                    }
                    let start = row;
                    let begin = i;
                    while i < take_n && row < rows && present[row] != 0 {
                        i += 1;
                        row += 1;
                    }
                    emit(DictEmit::Block {
                        row: start,
                        ids: &scratch[begin..i],
                    });
                }
                dense += take_n;
            }
            while row < rows {
                emit(DictEmit::Null { row });
                row += 1;
            }
        }
        self.read_off(rows, n_present)
    }

    /// Whether values are PLAIN BYTE_ARRAY that can be lent from this page.
    /// FIXED_LEN_BYTE_ARRAY stays packed: its decoder is width-based, not length-prefixed.
    pub fn lends_bytes(&self) -> bool {
        self.physical == Physical::ByteArray && matches!(self.values, Values::Plain { .. })
    }

    /// PLAIN BYTE_ARRAY rows as `(row, Option<&[u8]>)` borrowed from the page.
    pub fn consume_plain_bytes(
        &mut self,
        page: &[u8],
        present: &mut [u8],
        mut emit: impl FnMut(usize, Option<&[u8]>),
    ) -> Result<usize, Malformed> {
        let (rows, n_present) = self.levels(page, present)?;
        let (at, end) = plain_values(&mut self.values);
        if matches!(self.definitions, Definitions::Required) {
            let mut row = 0usize;
            decode::plain::byte_arrays(page, at, end, rows, |slice| {
                emit(row, Some(slice));
                row += 1;
            })?;
        } else {
            let mut row = 0usize;
            decode::plain::byte_arrays(page, at, end, n_present, |slice| {
                while row < rows && present[row] == 0 {
                    emit(row, None);
                    row += 1;
                }
                emit(row, Some(slice));
                row += 1;
            })?;
            while row < rows {
                emit(row, None);
                row += 1;
            }
        }
        self.read_off(rows, n_present)
    }
}

/// The rows of a mask word.
const WORD: usize = 32;

/// `bits`, one for each set bit of `valued` in order, moved to those bits, the rest clear: each
/// NULL moves those from its place on up by one, so rows with few NULLs take few steps.
fn deposit(mut bits: u32, valued: u32) -> u32 {
    let mut nulls = !valued;
    while nulls != 0 {
        let null = nulls & nulls.wrapping_neg();
        bits = bits.wrapping_add(bits & null.wrapping_neg());
        nulls ^= null;
    }
    bits
}

/// A PLAIN page's next value and its end. Panics on another encoding: a consume is chosen for
/// its page's encoding.
fn plain_values(values: &mut Values) -> (&mut usize, usize) {
    match values {
        Values::Plain { at, end } => (at, *end),
        _ => unreachable!("a PLAIN consume on a page of another encoding"),
    }
}

/// Dense dictionary-id events. Packed ids are borrowed from the consume scratch.
#[derive(Clone, Copy, Debug)]
pub enum DictEmit<'a> {
    Run { row: usize, id: u32, count: u32 },
    Block { row: usize, ids: &'a [u32] },
    Null { row: usize },
}

/// Decode a dictionary page of `entries` PLAIN values of `physical` type into `out`, whole:
/// byte arrays that do not all fit `data` are `ValueTooLong`. Its size is always enough.
pub fn dictionary(
    page: &[u8],
    physical: Physical,
    entries: u32,
    mut out: Out<'_>,
) -> Result<(), Malformed> {
    let (mut values, n) = (Values::plain(physical, 0, page.len()), entries as usize);
    match decode(&mut values, physical, page, n, &mut out)? {
        decoded if decoded == n => Ok(()),
        _ => Err(Malformed::ValueTooLong),
    }
}

/// Decode the levels of `present.len()` rows into `present`, returning how many are present.
fn read_levels(
    definitions: &mut Definitions,
    page: &[u8],
    present: &mut [u8],
) -> Result<usize, Malformed> {
    match definitions {
        Definitions::Required => present.fill(1),
        Definitions::V1(levels) | Definitions::V2 { levels, .. } => {
            levels.decode_bytes(page, present)?
        }
    }
    Ok(present.iter().map(|&p| usize::from(p)).sum())
}

/// Decode the next `n` values densely into the start of `out`, returning how many: fewer only
/// for byte arrays that do not fit.
fn decode(
    values: &mut Values,
    physical: Physical,
    page: &[u8],
    n: usize,
    out: &mut Out<'_>,
) -> Result<usize, Malformed> {
    use Physical as P;
    match (values, out) {
        (Values::Plain { at, end }, Out::Int32(o)) if physical == P::Int32 => {
            plain(page, at, *end, &mut o[..n], i32::from_le_bytes)?
        }
        (Values::Plain { at, end }, Out::Int64(o)) if physical == P::Int64 => {
            plain(page, at, *end, &mut o[..n], i64::from_le_bytes)?
        }
        (Values::Plain { at, end }, Out::Float(o)) if physical == P::Float => {
            plain(page, at, *end, &mut o[..n], f32::from_le_bytes)?
        }
        (Values::Plain { at, end }, Out::Double(o)) if physical == P::Double => {
            plain(page, at, *end, &mut o[..n], f64::from_le_bytes)?
        }
        (
            Values::Plain { at, end },
            Out::Bytes {
                ends, data, used, ..
            },
        ) if matches!(physical, P::ByteArray | P::FixedLenByteArray(_)) => {
            return plain_bytes(physical, page, at, *end, &mut ends[..n], data, used)
        }
        (Values::PlainBools { bit, end }, Out::Bools(o)) => {
            plain_bools(page, bit, *end, &mut o[..n])?
        }
        (Values::RleBools(d), Out::Bools(o)) => d.decode(page, &mut o[..n])?,
        (Values::Ids(d), Out::Ids(o)) => d.decode(page, &mut o[..n])?,
        // Deltas wrap, so truncating the 64-bit result gives the 32-bit value.
        (Values::DeltaInts(d), Out::Int32(o)) if physical == P::Int32 => {
            d.decode(page, &mut o[..n], |v| v as i32)?
        }
        (Values::DeltaInts(d), Out::Int64(o)) if physical == P::Int64 => {
            d.decode(page, &mut o[..n], std::convert::identity)?
        }
        (
            Values::DeltaLengthBytes(d),
            Out::Bytes {
                ends, data, used, ..
            },
        ) => return d.decode(page, &mut ends[..n], data, used),
        (
            Values::DeltaBytes(d),
            Out::Bytes {
                ends,
                data,
                used,
                previous,
            },
        ) => return d.decode(page, &mut ends[..n], data, used, previous),
        _ => panic!("a page's values cannot go to this output"),
    }
    Ok(n)
}

/// Pass over the next `n` values: fixed-width ones by their width, the rest by decoding what
/// locates the value after them.
fn skip_values(
    values: &mut Values,
    physical: Physical,
    page: &[u8],
    n: usize,
    previous: &mut [u8],
) -> Result<(), Malformed> {
    let fixed = |at: &mut usize, end: usize, width: usize| {
        let len = n.checked_mul(width).ok_or(Malformed::Truncated)?;
        crate::bytes::take(page, at, end, len).map(drop)
    };
    match values {
        Values::Plain { at, end } => match physical {
            Physical::Int32 | Physical::Float => fixed(at, *end, 4),
            Physical::Int64 | Physical::Double => fixed(at, *end, 8),
            Physical::FixedLenByteArray(width) => fixed(at, *end, width),
            Physical::ByteArray => decode::plain::byte_arrays(page, at, *end, n, |_| {}).map(drop),
            Physical::Boolean => unreachable!("PLAIN booleans are bits"),
        },
        Values::PlainBools { bit, end } => {
            let last = *bit + n;
            crate::bytes::take(page, &mut 0, *end, last.div_ceil(8))?;
            *bit = last;
            Ok(())
        }
        Values::Ids(ids) => ids.skip(page, n),
        Values::RleBools(bools) => bools.skip(page, n),
        Values::DeltaInts(ints) => ints.skip(page, n),
        Values::DeltaLengthBytes(bytes) => bytes.skip(page, n),
        Values::DeltaBytes(bytes) => bytes.skip(page, n, previous),
    }
}

/// The rows before the present row whose value is the `k`th (from 0); all of them if there is
/// none.
fn rows_before(present: &[u8], k: usize) -> usize {
    present
        .iter()
        .enumerate()
        .filter(|(_, &p)| p != 0)
        .nth(k)
        .map_or(present.len(), |(row, _)| row)
}

/// Spread the `dense` values at the start of `out` among the rows `present` gives.
fn spread_out(present: &[u8], dense: usize, base: usize, out: Out<'_>) {
    match out {
        Out::Int64(o) => spread(present, o, dense, |_| 0),
        Out::Int32(o) => spread(present, o, dense, |_| 0),
        Out::Bools(o) => spread(present, o, dense, |_| 0),
        Out::Double(o) => spread(present, o, dense, |_| 0.0),
        Out::Float(o) => spread(present, o, dense, |_| 0.0),
        Out::Ids(o) => spread(present, o, dense, |_| 0),
        // A NULL value is empty: it ends where the value before it does. The data buffer is
        // the caller's and bounded by a page, so its offsets fit a `u32`.
        Out::Bytes { ends, .. } => spread(present, ends, dense, |last| last.unwrap_or(base as u32)),
    }
}

/// Move the `dense` values at the start of `values` to their rows, in place: the rows where
/// `present` is 1. A NULL row gets `null` of the last value before it, if any.
///
/// Walking back from the last row, a row's value comes from at or before it, which has not yet
/// been written.
fn spread<T: Copy>(present: &[u8], values: &mut [T], dense: usize, null: impl Fn(Option<T>) -> T) {
    let mut j = dense;
    for row in (0..present.len()).rev() {
        // Every row up to this one is present, so is already in place.
        if j == row + 1 {
            break;
        }
        if present[row] != 0 {
            j -= 1;
            values[row] = values[j];
        } else {
            values[row] = null(j.checked_sub(1).map(|k| values[k]));
        }
    }
}

#[cfg(test)]
mod tests {
    use compact_parquet_thrift::parquet::DataPageV2;

    use super::*;
    use crate::testing::{bit_packed, Rng};

    const OPTIONAL_INT32: ColumnType = ColumnType {
        physical: Physical::Int32,
        optional: true,
        codec: Codec::Uncompressed,
    };

    /// Booleans as one bit-packed hybrid run at width 1.
    fn bits(flags: &[bool]) -> Vec<u8> {
        bit_packed(&flags.iter().map(|&f| u32::from(f)).collect::<Vec<_>>(), 1)
    }

    /// V1 definition levels: a 4-byte length, then the levels.
    fn v1_levels(present: &[bool]) -> Vec<u8> {
        let levels = bits(present);
        let mut out = (levels.len() as u32).to_le_bytes().to_vec();
        out.extend(levels);
        out
    }

    fn v1(rows: usize, encoding: i32) -> PageHeader {
        PageHeader {
            page_type: Some(0),
            uncompressed_size: Some(100),
            compressed_size: Some(100),
            data_v1_num_values: Some(rows as i32),
            data_v1_encoding: Some(encoding),
            data_v1_definition_encoding: Some(3),
            ..PageHeader::default()
        }
    }

    fn v2(rows: i32, nulls: i32, defs: i32) -> PageHeader {
        PageHeader {
            page_type: Some(3),
            uncompressed_size: Some(100),
            compressed_size: Some(100),
            data_v2: Some(DataPageV2 {
                num_values: Some(rows),
                num_nulls: Some(nulls),
                num_rows: Some(rows),
                encoding: Some(0),
                definition_levels_bytes: Some(defs),
                repetition_levels_bytes: Some(0),
                is_compressed: true,
            }),
            ..PageHeader::default()
        }
    }

    fn data(h: PageHeader, column: ColumnType) -> Data {
        match check(h, column).unwrap().kind {
            Kind::Data(data) => data,
            kind => panic!("{kind:?}"),
        }
    }

    /// Random presence flags and the INT32 values of the present rows.
    fn rows(rng: &mut Rng, n: usize) -> (Vec<bool>, Vec<i32>) {
        let present: Vec<bool> = (0..n).map(|_| rng.below(3) != 0).collect();
        let values = (0..n).map(|i| i as i32 * 7 - 50).collect();
        (present, values)
    }

    fn plain_i32(present: &[bool], values: &[i32]) -> Vec<u8> {
        let present = values.iter().zip(present).filter(|(_, &p)| p);
        present.flat_map(|(v, _)| v.to_le_bytes()).collect()
    }

    /// PLAIN integers are tested where they lie: the rows that pass are those whose value does,
    /// at either width, with NULLs and without, read in any pieces. A page short of a value is
    /// an error.
    #[test]
    fn plain_ints_pass_as_their_values_do() {
        fn check<const W: usize>(rng: &mut Rng, physical: Physical, le: fn(i64) -> [u8; W]) {
            let n = 1 + rng.below(300) as usize;
            let optional = rng.below(3) != 0;
            // Often few NULLs, so that some reads have none.
            let every = 1 + rng.below(90);
            let present: Vec<bool> = (0..n)
                .map(|_| !optional || rng.below(every + 1) != 0)
                .collect();
            let values: Vec<i64> = (0..n).map(|_| rng.below(50) as i64 - 25).collect();
            let mut page = if optional {
                v1_levels(&present)
            } else {
                Vec::new()
            };
            for (&v, _) in values.iter().zip(&present).filter(|(_, &p)| p) {
                page.extend(le(v));
            }
            let column = ColumnType {
                physical,
                optional,
                codec: Codec::Uncompressed,
            };
            let mut reader = DataPage::new(&page, data(v1(n, 0), column), None).unwrap();
            let (lo, hi) = (le(-10), le(5));
            let pass = |v: [u8; W]| (-10..=5).any(|x| le(x) == v);
            assert!(pass(lo) && pass(hi));
            let mut got = Vec::new();
            while reader.rows_left() > 0 {
                let mut flags = vec![9; 1 + rng.below(100) as usize];
                let base = got.len();
                reader
                    .consume_plain_ints(&page, &mut flags, pass, |row, passed, rows| {
                        assert_eq!(row, got.len() - base);
                        got.extend((0..rows).map(|r| passed >> r & 1 == 1));
                    })
                    .unwrap();
            }
            let rows = values.iter().zip(&present);
            let expected: Vec<bool> = rows.map(|(v, &p)| p && (-10..=5).contains(v)).collect();
            assert_eq!(got, expected);
            if present.contains(&true) {
                let short = &page[..page.len() - 1];
                let mut reader = DataPage::new(short, data(v1(n, 0), column), None).unwrap();
                let read = reader.consume_plain_ints(short, &mut vec![0; n], pass, |_, _, _| {});
                assert_eq!(read, Err(Malformed::Truncated));
            }
        }
        for seed in 1..=300 {
            let mut rng = Rng(seed);
            check(&mut rng, Physical::Int32, |v| (v as i32).to_le_bytes());
            check(&mut rng, Physical::Int64, i64::to_le_bytes);
        }
    }

    /// Read all of `page`, of INT32, in reads of the sizes `sizes` cycles through.
    fn read_i32(
        page: &[u8],
        data: Data,
        sizes: &[usize],
    ) -> Result<(Vec<u8>, Vec<i32>), Malformed> {
        let mut reader = DataPage::new(page, data, None)?;
        let (mut present, mut values) = (Vec::new(), Vec::new());
        for (i, &size) in sizes.iter().cycle().enumerate() {
            if reader.rows_left() == 0 {
                break;
            }
            // The page moves between reads, as pages in the arena do: decoding holds offsets
            // into it, never references.
            let moved = [vec![0; i % 3], page.to_vec()].concat();
            let page = &moved[i % 3..];
            let (mut p, mut v) = (vec![9; size], vec![9; size]);
            let rows = reader.read(page, &mut p, Out::Int32(&mut v))?;
            present.extend(&p[..rows]);
            values.extend(&v[..rows]);
        }
        Ok((present, values))
    }

    /// INT32 values as they are read: a NULL row's is zero.
    fn expected(present: &[bool], values: &[i32]) -> (Vec<u8>, Vec<i32>) {
        let flags = present.iter().map(|&p| u8::from(p)).collect();
        let values = values
            .iter()
            .zip(present)
            .map(|(&v, &p)| if p { v } else { 0 });
        (flags, values.collect())
    }

    #[test]
    fn spreading_places_dense_values_among_nulls() {
        let mut rng = Rng(7);
        for n in 0..40 {
            let present: Vec<u8> = (0..n).map(|_| u8::from(rng.below(2) == 0)).collect();
            let dense = present.iter().filter(|&&p| p != 0).count();
            let mut values: Vec<u32> = (1..=n as u32).collect();
            spread(&present, &mut values, dense, |last| {
                last.unwrap_or(0) + 1000
            });
            let (mut k, mut last) = (0, None);
            for (row, &p) in present.iter().enumerate() {
                let want = if p != 0 {
                    k += 1;
                    last = Some(k as u32);
                    k as u32
                } else {
                    last.unwrap_or(0) + 1000
                };
                assert_eq!(values[row], want, "{present:?} row {row}");
            }
        }
    }

    #[test]
    fn v1_and_v2_pages_resume_at_any_row() {
        let mut rng = Rng(11);
        let (present, values) = rows(&mut rng, 100);
        let nulls = present.iter().filter(|&&p| !p).count() as i32;
        let want = expected(&present, &values);
        let v1_page = [v1_levels(&present), plain_i32(&present, &values)].concat();
        let levels = bits(&present);
        let v2_page = [levels.clone(), plain_i32(&present, &values)].concat();
        let v1_data = data(v1(100, 0), OPTIONAL_INT32);
        let v2_data = data(v2(100, nulls, levels.len() as i32), OPTIONAL_INT32);
        for sizes in [&[1][..], &[3, 1, 7], &[64, 5], &[100], &[1000]] {
            assert_eq!(read_i32(&v1_page, v1_data, sizes), Ok(want.clone()));
            assert_eq!(read_i32(&v2_page, v2_data, sizes), Ok(want.clone()));
        }
        // A required column's page has no levels, and every row is present.
        let required = ColumnType {
            optional: false,
            ..OPTIONAL_INT32
        };
        let all = vec![true; 100];
        let page = plain_i32(&all, &values);
        let read = read_i32(&page, data(v1(100, 0), required), &[3, 8]);
        assert_eq!(read, Ok(expected(&all, &values)));
    }

    #[test]
    fn a_v2_page_must_hold_the_nulls_its_header_declares() {
        let present = [true, false, true, false, true];
        let page = [bits(&present), plain_i32(&present, &[1, 2, 3, 4, 5])].concat();
        let defs = bits(&present).len() as i32;
        for (declared, sizes) in [(3, &[5][..]), (1, &[1][..]), (1, &[5][..])] {
            let data = data(v2(5, declared, defs), OPTIONAL_INT32);
            assert_eq!(read_i32(&page, data, sizes), Err(Malformed::NullCount));
        }
    }

    #[test]
    fn byte_arrays_stop_before_a_value_that_does_not_fit() {
        let column = ColumnType {
            physical: Physical::ByteArray,
            ..OPTIONAL_INT32
        };
        let strings = ["", "ab", "cde", "", "fghij", "k"];
        let present = [false, true, true, false, false, true, true, true, false];
        let mut page = v1_levels(&present);
        for s in strings {
            page.extend((s.len() as u32).to_le_bytes());
            page.extend(s.as_bytes());
        }
        let data = data(v1(present.len(), 0), column);
        for cap in [0, 1, 3, 5, 6, 100] {
            let mut reader = DataPage::new(&page, data, None).unwrap();
            let (mut flags, mut values) = (Vec::new(), Vec::<String>::new());
            let mut previous = [];
            while reader.rows_left() > 0 {
                // Two bytes are already used: values and NULLs start after them.
                let (mut p, mut ends, mut bytes, mut used) = ([9; 4], [9; 4], vec![0; cap + 2], 2);
                let out = Out::Bytes {
                    ends: &mut ends,
                    data: &mut bytes,
                    used: &mut used,
                    previous: &mut previous,
                };
                let rows = reader.read(&page, &mut p, out).unwrap();
                if rows == 0 {
                    break;
                }
                let mut start = 2;
                for (&p, &end) in p[..rows].iter().zip(&ends) {
                    flags.push(p);
                    values.push(String::from_utf8(bytes[start..end as usize].to_vec()).unwrap());
                    start = end as usize;
                }
            }
            // Each read stops before the first value that does not fit, keeping the NULLs
            // before it; a value larger than the buffer never fits.
            let fits = strings.iter().take_while(|s| s.len() <= cap).count();
            let rows = present.iter().scan(0, |k, &p| {
                *k += usize::from(p);
                Some(*k - usize::from(p) < fits || !p)
            });
            let rows = rows.take_while(|&r| r).count();
            assert_eq!(flags.len(), rows, "buffer of {cap}");
            let mut k = 0;
            for (row, &p) in present[..rows].iter().enumerate() {
                assert_eq!(flags[row], u8::from(p));
                let want = if p { strings[k] } else { "" };
                k += usize::from(p);
                assert_eq!(values[row], want, "buffer of {cap}, row {row}");
            }
        }
    }

    #[test]
    fn plain_byte_arrays_are_lent_from_the_page() {
        let column = ColumnType {
            physical: Physical::ByteArray,
            optional: false,
            codec: Codec::Uncompressed,
        };
        let mut page = Vec::new();
        for s in [b"ab".as_slice(), b"", b"cdef"] {
            page.extend((s.len() as u32).to_le_bytes());
            page.extend(s);
        }
        let page_data = data(v1(3, 0), column);
        let mut reader = DataPage::new(&page, page_data, None).unwrap();
        assert!(reader.lends_bytes());
        let mut present = [1u8; 3];
        let page_start = page.as_ptr() as usize;
        let page_end = page_start + page.len();
        let mut got = Vec::new();
        let rows = reader
            .consume_plain_bytes(&page, &mut present, |row, slice| {
                let inside = slice.is_some_and(|s| {
                    let start = s.as_ptr() as usize;
                    start >= page_start && start + s.len() <= page_end
                });
                got.push((row, slice.map(ToOwned::to_owned), inside));
            })
            .unwrap();
        assert_eq!(rows, 3);
        assert_eq!(
            got,
            [
                (0, Some(b"ab".to_vec()), true),
                (1, Some(b"".to_vec()), true),
                (2, Some(b"cdef".to_vec()), true),
            ]
        );
        let fixed = ColumnType {
            physical: Physical::FixedLenByteArray(2),
            optional: false,
            codec: Codec::Uncompressed,
        };
        let fixed_reader = DataPage::new(&[1, 2, 3, 4], data(v1(2, 0), fixed), None).unwrap();
        assert!(!fixed_reader.lends_bytes());
    }

    #[test]
    fn booleans_ids_and_deltas_spread_among_nulls() {
        let present = [true, false, false, true, true, false, true];
        let flags: Vec<u8> = present.iter().map(|&p| u8::from(p)).collect();
        let levels = v1_levels(&present);
        let read = |page: &[u8], data: Data, dictionary, out: Out<'_>| {
            let mut reader = DataPage::new(page, data, dictionary).unwrap();
            let mut p = [9; 7];
            assert_eq!(reader.read(page, &mut p, out), Ok(7));
            assert_eq!(p[..], flags[..]);
        };
        let booleans = ColumnType {
            physical: Physical::Boolean,
            ..OPTIONAL_INT32
        };
        // PLAIN booleans, bit-packed: 1, 0, 1, 1 for the present rows.
        let mut out = [9u8; 7];
        let page = [levels.clone(), vec![0b1101]].concat();
        read(&page, data(v1(7, 0), booleans), None, Out::Bools(&mut out));
        assert_eq!(out, [1, 0, 0, 0, 1, 0, 1]);
        // RLE booleans: a 4-byte length, then the hybrid.
        let rle = [2, 0, 0, 0, 0b11, 0b1101].to_vec();
        let page = [levels.clone(), rle].concat();
        let mut out = [9u8; 7];
        read(&page, data(v1(7, 3), booleans), None, Out::Bools(&mut out));
        assert_eq!(out, [1, 0, 0, 0, 1, 0, 1]);
        // Dictionary ids: a bit width, then the hybrid; a NULL row's id is 0.
        let page = [levels.clone(), vec![2, 0b11, 0b11_10_01_11, 0b00]].concat();
        let mut out = [9; 7];
        read(
            &page,
            data(v1(7, 8), OPTIONAL_INT32),
            Some(4),
            Out::Ids(&mut out),
        );
        assert_eq!(out, [3, 0, 0, 1, 2, 0, 3]);
        let none = DataPage::new(&page, data(v1(7, 8), OPTIONAL_INT32), None);
        assert_eq!(none, Err(Malformed::NoDictionary));
        // DELTA_BINARY_PACKED: block of 128 in 4 miniblocks, 4 values from 10, deltas 1.
        let delta = [128, 1, 4, 4, 20, 2, 0, 0, 0, 0].to_vec();
        let page = [levels, delta].concat();
        let mut out = [9i32; 7];
        read(
            &page,
            data(v1(7, 5), OPTIONAL_INT32),
            None,
            Out::Int32(&mut out),
        );
        assert_eq!(out, [10, 0, 0, 11, 12, 0, 13]);
    }

    #[test]
    fn an_ids_page_of_nulls_alone_may_end_before_its_bit_width() {
        // compact-parquet-thrift writes such a page with its levels alone; Arrow reads it.
        let present = [false; 7];
        let levels = bits(&present);
        let mut v2 = v2(7, 7, levels.len() as i32);
        v2.data_v2.as_mut().unwrap().encoding = Some(8);
        let pages = [
            (v1_levels(&present), data(v1(7, 8), OPTIONAL_INT32)),
            (levels, data(v2, OPTIONAL_INT32)),
        ];
        for (page, data) in pages {
            let (mut p, mut out) = ([9; 7], [9; 7]);
            let mut reader = DataPage::new(&page, data, Some(0)).unwrap();
            assert_eq!(
                reader.read(&page, &mut p[..3], Out::Ids(&mut out[..3])),
                Ok(3)
            );
            assert_eq!(reader.skip(&page, 1, &mut []), Ok(1));
            let mut nulls = Vec::new();
            let consumed = reader.consume_dict(&page, &mut p[4..], &mut [0; 8], |emit| {
                nulls.push(match emit {
                    DictEmit::Null { row } => row,
                    emit => panic!("{emit:?}"),
                });
            });
            let skipped = [0, 0, 0, 9, 0, 0, 0];
            assert_eq!((consumed, p, out), (Ok(3), skipped, [0, 0, 0, 9, 9, 9, 9]));
            assert_eq!(nulls, [0, 1, 2]);
        }
        // A row present needs its id.
        let page = v1_levels(&[false, true]);
        let mut reader = DataPage::new(&page, data(v1(2, 8), OPTIONAL_INT32), Some(1)).unwrap();
        let read = reader.read(&page, &mut [9; 2], Out::Ids(&mut [9; 2]));
        assert_eq!(read, Err(Malformed::Truncated));
    }

    #[test]
    fn dictionary_pages_hold_plain_values() {
        let page = [5i64, -1, 9].map(i64::to_le_bytes).concat();
        let mut out = [0; 3];
        assert_eq!(
            dictionary(&page, Physical::Int64, 3, Out::Int64(&mut out)),
            Ok(())
        );
        assert_eq!(out, [5, -1, 9]);
        let mut out = [0; 4];
        let short = dictionary(&page, Physical::Int64, 4, Out::Int64(&mut out));
        assert_eq!(short, Err(Malformed::Truncated));
        // Byte arrays are decoded whole, or not at all.
        let page = [&2u32.to_le_bytes()[..], b"ab", &1u32.to_le_bytes(), b"c"].concat();
        for (room, want) in [(3, Ok(())), (2, Err(Malformed::ValueTooLong))] {
            let (mut ends, mut data, mut used) = ([0; 2], vec![0; room], 0);
            let out = Out::Bytes {
                ends: &mut ends,
                data: &mut data,
                used: &mut used,
                previous: &mut [],
            };
            assert_eq!(dictionary(&page, Physical::ByteArray, 2, out), want);
        }
    }

    #[test]
    #[should_panic(expected = "cannot go to this output")]
    fn an_output_of_the_wrong_type_panics() {
        let page = plain_i32(&[true], &[1]);
        let required = ColumnType {
            optional: false,
            ..OPTIONAL_INT32
        };
        let mut reader = DataPage::new(&page, data(v1(1, 0), required), None).unwrap();
        // INT32 decodes to INT32 values, not to floats.
        let _ = reader.read(&page, &mut [0], Out::Double(&mut [0.0]));
    }

    #[test]
    #[should_panic(expected = "cannot go to this output")]
    fn numbers_into_byte_array_output_panic() {
        let page = plain_i32(&[true], &[1]);
        let required = ColumnType {
            optional: false,
            ..OPTIONAL_INT32
        };
        let mut reader = DataPage::new(&page, data(v1(1, 0), required), None).unwrap();
        let (mut ends, mut bytes, mut used) = ([0], [0; 8], 0);
        let out = Out::Bytes {
            ends: &mut ends,
            data: &mut bytes,
            used: &mut used,
            previous: &mut [],
        };
        let _ = reader.read(&page, &mut [0], out);
    }

    #[test]
    fn every_truncation_of_a_page_is_an_error() {
        let mut rng = Rng(5);
        let (present, values) = rows(&mut rng, 30);
        let page = [v1_levels(&present), plain_i32(&present, &values)].concat();
        let data = data(v1(30, 0), OPTIONAL_INT32);
        for len in 0..page.len() {
            assert!(read_i32(&page[..len], data, &[4]).is_err(), "{len} bytes");
        }
        assert!(read_i32(&page, data, &[4]).is_ok());
    }

    #[test]
    fn headers_are_checked_against_their_column() {
        use Malformed::{Encoding as Enc, Header as Bad};
        let int32 = OPTIONAL_INT32;
        let required = ColumnType {
            optional: false,
            ..int32
        };
        let snappy = ColumnType {
            codec: Codec::Snappy,
            ..int32
        };
        let dictionary = |encoding| PageHeader {
            page_type: Some(2),
            uncompressed_size: Some(8),
            compressed_size: Some(8),
            dictionary_num_values: Some(2),
            dictionary_encoding: encoding,
            ..PageHeader::default()
        };
        let edit = |mut h: PageHeader, f: fn(&mut PageHeader)| {
            f(&mut h);
            h
        };
        let v2_edit = |f: fn(&mut DataPageV2)| {
            let mut h = v2(10, 2, 4);
            f(h.data_v2.as_mut().unwrap());
            h
        };
        let cases: [(PageHeader, ColumnType, Result<(), Malformed>); 19] = [
            (v1(10, 0), int32, Ok(())),
            (v2(10, 2, 4), int32, Ok(())),
            (dictionary(Some(0)), int32, Ok(())),
            (dictionary(Some(2)), int32, Ok(())),
            (dictionary(Some(8)), int32, Err(Enc(8))),
            (dictionary(None), int32, Err(Bad)),
            (edit(v1(10, 0), |h| h.page_type = Some(1)), int32, Err(Bad)),
            (
                edit(v1(10, 0), |h| h.compressed_size = Some(-1)),
                int32,
                Err(Bad),
            ),
            (
                edit(v1(10, 0), |h| h.uncompressed_size = None),
                int32,
                Err(Bad),
            ),
            (
                edit(v1(10, 0), |h| h.data_v1_num_values = None),
                int32,
                Err(Bad),
            ),
            // Levels must be RLE, unless the column is required and has none.
            (
                edit(v1(10, 0), |h| h.data_v1_definition_encoding = Some(4)),
                int32,
                Err(Enc(4)),
            ),
            (
                edit(v1(10, 0), |h| h.data_v1_definition_encoding = Some(4)),
                required,
                Ok(()),
            ),
            // Encodings the column's type supports.
            (v1(10, 3), int32, Err(Enc(3))),
            (v1(10, 9), int32, Err(Enc(9))),
            (v1(10, 6), int32, Err(Enc(6))),
            // V2: flat, and a required column has no NULLs or levels.
            (
                v2_edit(|v| v.repetition_levels_bytes = Some(1)),
                int32,
                Err(Bad),
            ),
            (v2_edit(|v| v.num_values = Some(11)), int32, Err(Bad)),
            (v2_edit(|v| v.num_nulls = Some(11)), int32, Err(Bad)),
            (v2(10, 0, 4), required, Err(Bad)),
        ];
        for (h, column, want) in cases {
            assert_eq!(check(h, column).map(|_| ()), want, "{h:?} {column:?}");
        }
        assert_eq!(check(v2(10, 2, 101), int32).map(|_| ()), Err(Bad));
        assert_eq!(check(v2(10, 0, 0), required).map(|_| ()), Ok(()));
        // What is compressed: a V2 page's values only, and only when it says so.
        assert_eq!(check(v1(10, 0), snappy).unwrap().codec, Codec::Snappy);
        let v2_page = check(v2(10, 2, 4), snappy).unwrap();
        assert_eq!((v2_page.raw, v2_page.codec), (4, Codec::Snappy));
        let raw = v2_edit(|v| v.is_compressed = false);
        assert_eq!(check(raw, snappy).unwrap().codec, Codec::Uncompressed);
    }

    #[test]
    fn a_v2_pages_levels_are_stored_uncompressed() {
        let levels = [9, 8, 7];
        let values = b"compressed values";
        // A Snappy block of one literal: the length, then a literal tag and the bytes.
        let snappy = [
            &[values.len() as u8, (values.len() as u8 - 1) << 2][..],
            values,
        ]
        .concat();
        let body = [&levels[..], &snappy].concat();
        let column = ColumnType {
            codec: Codec::Snappy,
            ..OPTIONAL_INT32
        };
        let mut h = v2(10, 2, 3);
        h.compressed_size = Some(body.len() as i32);
        h.uncompressed_size = Some((levels.len() + values.len()) as i32);
        let header = check(h, column).unwrap();
        let mut page = vec![0; header.size];
        let mut decompressor = Decompressor::default();
        header
            .decompress(&body, &mut page, &mut decompressor)
            .unwrap();
        assert_eq!(page, [&levels[..], values].concat());
        let short = header.decompress(&body[..2], &mut page, &mut decompressor);
        assert_eq!(short, Err(Malformed::Truncated));
        // In two pieces cut anywhere, the levels too; or cut short anywhere.
        for cut in 0..=body.len() {
            page.fill(0);
            header.start(&mut decompressor);
            header
                .feed(&body[..cut], 0, &mut page, &mut decompressor)
                .unwrap();
            header
                .feed(&body[cut..], cut, &mut page, &mut decompressor)
                .unwrap();
            assert_eq!(header.finish(body.len(), &page, &mut decompressor), Ok(()));
            assert_eq!(page, [&levels[..], values].concat(), "cut at {cut}");
            header.start(&mut decompressor);
            header
                .feed(&body[..cut], 0, &mut page, &mut decompressor)
                .unwrap();
            if cut < body.len() {
                assert!(header.finish(cut, &page, &mut decompressor).is_err());
            }
        }
        // A page of levels and no values, stored as it is: cut short, only the count of its
        // stored bytes shows it.
        let mut h = v2(3, 3, 3);
        (h.compressed_size, h.uncompressed_size) = (Some(3), Some(3));
        let header = check(h, OPTIONAL_INT32).unwrap();
        let mut page = vec![0; 3];
        assert_eq!(
            header.decompress(&levels, &mut page, &mut decompressor),
            Ok(())
        );
        let short = header.decompress(&levels[..2], &mut page, &mut decompressor);
        assert_eq!(short, Err(Malformed::Truncated));
    }
}
