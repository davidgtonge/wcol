//! `WCOLpjv1` columnar projection blobs (WCOL wire / batch columns): one body format, whatever
//! the kinds of its columns.

use std::mem;
use std::ops::Range;

use crate::batch::{holds_null, FloatValues, IntValues, WcolBatch, WcolColumn};
use crate::error::{WcolError, WcolResult};
use crate::{DictEntries, OwnedColumn, OwnedWcolBatch};

pub const PROJ_MAGIC: &[u8; 8] = b"WCOLpjv1";
pub const PROJ_KIND_DICT_ID: u8 = 1;
pub const PROJ_KIND_I64: u8 = 3;
pub const PROJ_KIND_F64: u8 = 4;
pub const PROJ_KIND_UTF8: u8 = 5;

/// LSB-first validity bitmap (`row & 7` bit index).
pub const PROJ_NULL_BITMAP: u8 = 1;
/// All rows valid; no null bytes in section.
pub const PROJ_NULL_ALL_VALID: u8 = 2;

fn dict_id_value_width(ids: &[u32]) -> u8 {
    // As wide as the greatest of them.
    let bits = ids.iter().fold(0, |bits, id| bits | id);
    if bits <= u8::MAX as u32 {
        1
    } else if bits <= u16::MAX as u32 {
        2
    } else {
        4
    }
}

/// The narrowest width that holds every one of `values`: a boolean's is a byte, an INT32's
/// at most four.
fn int_value_width(values: IntValues<'_>) -> u8 {
    match values {
        IntValues::I64(v) => i64_value_width(v.iter().copied()),
        IntValues::I32(v) => i64_value_width(v.iter().map(|&v| i64::from(v))),
        IntValues::Bools(_) => 1,
    }
}

/// The width of the widest of `values`. `v ^ (v >> 63)` is `v`, or `-1 - v` if it is negative,
/// which needs the same width ([`int_width`]), and all of them together need the widest's.
fn i64_value_width(values: impl Iterator<Item = i64>) -> u8 {
    int_width(values.fold(0, |bits, v| bits | (v ^ (v >> 63))))
}

/// The narrowest width, 1, 2, 4 or 8 bytes, that holds `v` sign-extended. Each width holds an
/// interval around zero, so the width a set of values needs is its widest value's.
fn int_width(v: i64) -> u8 {
    if v >= i8::MIN as i64 && v <= i8::MAX as i64 {
        1
    } else if v >= i16::MIN as i64 && v <= i16::MAX as i64 {
        2
    } else if v >= i32::MIN as i64 && v <= i32::MAX as i64 {
        4
    } else {
        8
    }
}

/// How a section says which of its rows are NULL: nothing where none is, or a bitmap.
#[derive(Clone, Copy)]
enum Nulls {
    AllValid,
    Bitmap,
}

impl Nulls {
    fn of(nulls: &[u8]) -> Self {
        match holds_null(nulls) {
            true => Self::Bitmap,
            false => Self::AllValid,
        }
    }

    /// As a section's header entry names it.
    fn encoding(self) -> u8 {
        match self {
            Self::AllValid => PROJ_NULL_ALL_VALID,
            Self::Bitmap => PROJ_NULL_BITMAP,
        }
    }

    /// The bytes it takes for `rows` rows.
    fn bytes(self, rows: usize) -> usize {
        match self {
            Self::AllValid => 0,
            Self::Bitmap => rows.div_ceil(8),
        }
    }
}

/// The span of `bytes` that `offsets`, a packed text column's, name: from its first to its
/// last, if they ascend within `bytes`.
#[inline]
fn text_span(offsets: &[u32], bytes: &[u8]) -> WcolResult<(usize, usize)> {
    let (base, end) = (offsets[0] as usize, offsets[offsets.len() - 1] as usize);
    if end < base || end > bytes.len() {
        return Err(WcolError::from("utf8 offsets out of range"));
    }
    if offsets.windows(2).any(|pair| pair[1] < pair[0]) {
        return Err(WcolError::from("utf8 offsets are not monotonic"));
    }
    Ok((base, end))
}

/// One column's section of a body, for the rows written: what its entry in the header says,
/// and how long its values and the whole section are.
struct Section {
    kind: u8,
    value_width: u8,
    nulls: Nulls,
    values_bytes: usize,
    len: usize,
}

impl Section {
    fn new(kind: u8, value_width: u8, values_bytes: usize, nulls: &[u8]) -> Self {
        let encoding = Nulls::of(nulls);
        Self {
            kind,
            value_width,
            nulls: encoding,
            values_bytes,
            len: values_bytes + encoding.bytes(nulls.len()),
        }
    }

    /// `column`'s section, its rows being the ones written ([`rows_of`]). Its widths are the
    /// narrowest that hold those rows, so a range's section is not a sum of its rows'.
    fn of(column: &WcolColumn<'_>) -> WcolResult<Self> {
        Ok(match *column {
            WcolColumn::I64 { values, nulls, .. } => {
                let width = int_value_width(values);
                Self::new(
                    PROJ_KIND_I64,
                    width,
                    values.len() * usize::from(width),
                    nulls,
                )
            }
            WcolColumn::F64 { values, nulls, .. } => {
                Self::new(PROJ_KIND_F64, 8, values.len() * 8, nulls)
            }
            WcolColumn::DictId { ids, nulls, .. } => {
                let width = dict_id_value_width(ids);
                Self::new(
                    PROJ_KIND_DICT_ID,
                    width,
                    ids.len() * usize::from(width),
                    nulls,
                )
            }
            WcolColumn::Utf8 {
                offsets,
                bytes,
                nulls,
                ..
            } => {
                let (base, end) = text_span(offsets, bytes)?;
                Self::new(
                    PROJ_KIND_UTF8,
                    4,
                    4 + offsets.len() * 4 + (end - base),
                    nulls,
                )
            }
        })
    }
}

/// A body's header: magic, rows and columns, then a 16-byte entry a column.
fn header_len(columns: usize) -> usize {
    16 + columns * 16
}

/// `rows`, if they are rows of `batch`.
fn check_rows(batch: WcolBatch<'_>, rows: &Range<usize>) -> WcolResult<()> {
    if rows.start > rows.end || rows.end > batch.row_count {
        return Err(WcolError::from("projection row range out of bounds"));
    }
    Ok(())
}

/// Rows `rows` of `column`, as a column of its own. A lent utf8 column is copied before it is
/// projected, so its offsets are packed.
fn rows_of<'a>(column: &WcolColumn<'a>, rows: Range<usize>) -> WcolResult<WcolColumn<'a>> {
    let short = || WcolError::from("projection columns differ in length");
    let nulls = column.nulls().get(rows.clone()).ok_or_else(short)?;
    Ok(match *column {
        WcolColumn::I64 { column, values, .. } if rows.end <= values.len() => WcolColumn::I64 {
            column,
            values: values.slice(rows),
            nulls,
        },
        WcolColumn::F64 { column, values, .. } if rows.end <= values.len() => WcolColumn::F64 {
            column,
            values: values.slice(rows),
            nulls,
        },
        WcolColumn::DictId {
            column,
            ids,
            dictionary,
            ..
        } => WcolColumn::DictId {
            column,
            ids: ids.get(rows).ok_or_else(short)?,
            nulls,
            dictionary,
        },
        WcolColumn::Utf8 {
            column,
            offsets,
            lengths: None,
            bytes,
            ..
        } => WcolColumn::Utf8 {
            column,
            offsets: offsets.get(rows.start..rows.end + 1).ok_or_else(short)?,
            lengths: None,
            bytes,
            nulls,
        },
        WcolColumn::Utf8 {
            lengths: Some(_), ..
        } => {
            return Err(WcolError::from(
                "a lent utf8 column is copied before it is projected",
            ))
        }
        WcolColumn::I64 { .. } | WcolColumn::F64 { .. } => return Err(short()),
    })
}

/// The length of the body of `batch`'s rows `rows`, as [`write_projection`] writes it. Only
/// the batch's columns are read: sizing a range allocates nothing.
pub fn projection_body_byte_len(batch: WcolBatch<'_>, rows: Range<usize>) -> WcolResult<usize> {
    check_rows(batch, &rows)?;
    let header = header_len(batch.columns.len());
    batch.columns.iter().try_fold(header, |len, column| {
        Ok(len + Section::of(&rows_of(column, rows.clone())?)?.len)
    })
}

/// Rows a frame's sizing reads a column at a time ([`max_rows_for_body_budget`]): enough that
/// a step's per-column work is a tight loop, few enough that the step past the budget, read
/// again in halves, costs little.
const SIZING_STEP: usize = 256;

/// What a column of a body is so far as rows join it ([`max_rows_for_body_budget`]): its
/// values' width, the widest's, and whether a row is null.
#[derive(Clone, Copy)]
struct ColumnSize {
    width: u8,
    null: bool,
}

impl ColumnSize {
    /// `column`'s size before any row: the least width its values take.
    fn of(column: &WcolColumn<'_>) -> Self {
        let width = match column {
            WcolColumn::I64 { .. } | WcolColumn::DictId { .. } => 1,
            WcolColumn::F64 { .. } => 8,
            // A string's offset.
            WcolColumn::Utf8 { .. } => 4,
        };
        Self { width, null: false }
    }

    /// The size once rows `rows` of `column` join, and their string bytes. Strings are checked
    /// as [`Section::of`] checks them.
    fn after(self, column: &WcolColumn<'_>, rows: Range<usize>) -> WcolResult<(Self, usize)> {
        let null = self.null || column.nulls()[rows.clone()].contains(&0);
        let (width, strings) = match *column {
            WcolColumn::I64 { values, .. } => (int_value_width(values.slice(rows)), 0),
            WcolColumn::F64 { .. } => (8, 0),
            WcolColumn::DictId { ids, .. } => (dict_id_value_width(&ids[rows]), 0),
            WcolColumn::Utf8 { offsets, bytes, .. } => {
                let (base, end) = text_span(&offsets[rows.start..=rows.end], bytes)?;
                (4, end - base)
            }
        };
        let width = self.width.max(width);
        Ok((Self { width, null }, strings))
    }
}

/// The room a frame's sizing keeps, a few bytes a column, so that sizing frame after frame
/// allocates nothing: each column's size with the rows that fit, and with the next step's.
#[derive(Default)]
pub struct FrameSizes {
    fit: Vec<ColumnSize>,
    ahead: Vec<ColumnSize>,
}

/// The rows `column` holds for a body, or why it cannot be projected ([`rows_of`]'s rules).
fn rows_held(column: &WcolColumn<'_>) -> WcolResult<usize> {
    let values = match *column {
        WcolColumn::I64 { values, .. } => values.len(),
        WcolColumn::F64 { values, .. } => values.len(),
        WcolColumn::DictId { ids, .. } => ids.len(),
        WcolColumn::Utf8 {
            lengths: Some(_), ..
        } => {
            return Err(WcolError::from(
                "a lent utf8 column is copied before it is projected",
            ))
        }
        WcolColumn::Utf8 { offsets, .. } => offsets.len().saturating_sub(1),
    };
    Ok(values.min(column.nulls().len()))
}

/// The length of a body of `rows` rows whose columns are `sizes`, past its `fixed` bytes and
/// its `strings`: each row at its columns' widths, and a bitmap for each column with a null.
fn body_len(fixed: usize, rows: usize, sizes: &[ColumnSize], strings: usize) -> usize {
    sizes.iter().fold(fixed + strings, |len, size| {
        let bitmap = if size.null { rows.div_ceil(8) } else { 0 };
        len + rows * usize::from(size.width) + bitmap
    })
}

/// The most rows from `row_start` whose body fits `body_budget` bytes, and that body's length
/// ([`projection_body_byte_len`]). A body's length is not a sum of its rows' (a column's width
/// is its widest row's, and its nulls a bitmap once a row is null), but it grows with each
/// row, so rows join [`SIZING_STEP`] at a time, a column at a time, while the body fits; past
/// the budget the step halves down to a row. Each row is read once, and those of the last
/// step about twice. `room` is the caller's, kept from frame to frame.
pub fn max_rows_for_body_budget(
    view: WcolBatch<'_>,
    row_start: usize,
    body_budget: usize,
    room: &mut FrameSizes,
) -> WcolResult<(usize, usize)> {
    if row_start >= view.row_count {
        return Ok((0, 0));
    }
    let mut fixed = header_len(view.columns.len());
    if body_budget <= fixed {
        return Err(WcolError::from("projection body budget too small"));
    }
    let FrameSizes { fit, ahead } = room;
    fit.clear();
    for column in view.columns {
        if rows_held(column)? < view.row_count {
            return Err(WcolError::from("projection columns differ in length"));
        }
        if let WcolColumn::Utf8 { .. } = column {
            // The strings' length and their first offset.
            fixed += 8;
        }
        fit.push(ColumnSize::of(column));
    }
    let (mut at, mut strings, mut step) = (row_start, 0, SIZING_STEP);
    let mut fits = (0, 0);
    while at < view.row_count {
        let end = (at + step).min(view.row_count);
        ahead.clear();
        let mut more = strings;
        for (column, size) in view.columns.iter().zip(fit.iter()) {
            let (size, bytes) = size.after(column, at..end)?;
            ahead.push(size);
            more += bytes;
        }
        let rows = end - row_start;
        let len = body_len(fixed, rows, ahead, more);
        if len <= body_budget {
            mem::swap(fit, ahead);
            (at, strings, fits) = (end, more, (rows, len));
        } else if step > 1 {
            step /= 2;
        } else {
            break;
        }
    }
    if fits.0 == 0 {
        return Err(WcolError::from("single projection row exceeds body budget"));
    }
    Ok(fits)
}

fn write_null_bitmap(out: &mut [u8], nulls: &[u8]) {
    for (byte, rows) in out.iter_mut().zip(nulls.chunks(8)) {
        let bits = rows.iter().enumerate();
        *byte = bits.fold(0, |byte, (bit, &present)| {
            byte | (u8::from(present != 0) << bit)
        });
    }
}

/// Write `ids` back to back at `width` bytes each, which [`dict_id_value_width`] chose to hold
/// them.
fn write_dict_ids(out: &mut [u8], width: u8, ids: &[u32]) {
    let ids = ids.iter().copied();
    match width {
        1 => write_each(out, ids, |id| [id as u8]),
        2 => write_each(out, ids, |id| (id as u16).to_le_bytes()),
        _ => write_each(out, ids, u32::to_le_bytes),
    }
}

/// Write `values` back to back at `width` bytes each, which [`int_value_width`] chose to
/// hold them.
fn write_ints(out: &mut [u8], width: u8, values: impl Iterator<Item = i64>) {
    match width {
        1 => write_each(out, values, |value| [value as u8]),
        2 => write_each(out, values, |value| (value as i16).to_le_bytes()),
        4 => write_each(out, values, |value| (value as i32).to_le_bytes()),
        _ => write_each(out, values, i64::to_le_bytes),
    }
}

/// Write `values` back to back, `N` bytes each: a loop of one width, so that it runs many
/// values at a time.
fn write_each<const N: usize, T>(
    out: &mut [u8],
    values: impl Iterator<Item = T>,
    bytes: impl Fn(T) -> [u8; N],
) {
    for (slot, value) in out.as_chunks_mut::<N>().0.iter_mut().zip(values) {
        *slot = bytes(value);
    }
}

/// The values of `raw`, `N` bytes each, back to back ([`write_each`]).
fn read_each<const N: usize, T>(raw: &[u8], value: impl Fn([u8; N]) -> T) -> Vec<T> {
    raw.as_chunks::<N>()
        .0
        .iter()
        .map(|&raw| value(raw))
        .collect()
}

/// Dictionary ids of `width` bytes each.
fn read_dict_ids(raw: &[u8], width: u8) -> Vec<u32> {
    match width {
        1 => read_each(raw, |[id]| u32::from(id)),
        2 => read_each(raw, |id| u32::from(u16::from_le_bytes(id))),
        _ => read_each(raw, u32::from_le_bytes),
    }
}

/// Whether each present row's id has one of `entries`, as [`WcolColumn::DictId`] says it does:
/// the rows come from another worker. A NULL row's id may be anything.
fn check_ids(ids: &[u32], nulls: &[u8], entries: usize) -> WcolResult<()> {
    let past = |&(&id, &present): &(&u32, &u8)| present != 0 && id as usize >= entries;
    match ids.iter().zip(nulls).find(past) {
        None => Ok(()),
        Some((id, _)) => {
            Err(format!("dictionary id {id} past its dictionary's {entries} entries").into())
        }
    }
}

/// Integers of `width` bytes each, sign-extended.
fn read_ints(raw: &[u8], width: u8) -> Vec<i64> {
    match width {
        1 => read_each(raw, |[value]| i64::from(value as i8)),
        2 => read_each(raw, |value| i64::from(i16::from_le_bytes(value))),
        4 => read_each(raw, |value| i64::from(i32::from_le_bytes(value))),
        _ => read_each(raw, i64::from_le_bytes),
    }
}

/// Write the body of `batch`'s rows `rows` at the start of `out`, a column at a time, and
/// return its length, [`projection_body_byte_len`]. Numbers come at their physical width and
/// are widened here, once, as they are written: the body holds integers sign-extended from the
/// narrowest width that fits them and floats as `f64`, so its reader ([`decode_projection`])
/// sees `i64` and `f64` whatever the source's width.
pub fn write_projection(
    batch: WcolBatch<'_>,
    rows: Range<usize>,
    out: &mut [u8],
) -> WcolResult<usize> {
    check_rows(batch, &rows)?;
    let columns = batch.columns;
    let short = || WcolError::from("projection encode buffer too small");
    let header = header_len(columns.len());
    let head = out.get_mut(..header).ok_or_else(short)?;
    head[..8].copy_from_slice(PROJ_MAGIC);
    head[8..12].copy_from_slice(&word(rows.len())?);
    head[12..16].copy_from_slice(&word(columns.len())?);
    let mut at = header;
    for (index, column) in columns.iter().enumerate() {
        let column = rows_of(column, rows.clone())?;
        let section = Section::of(&column)?;
        let entry = &mut out[16 + index * 16..32 + index * 16];
        entry[..4].copy_from_slice(&column.column().to_le_bytes());
        entry[4..8].copy_from_slice(&[
            section.kind,
            section.value_width,
            section.nulls.encoding(),
            0,
        ]);
        entry[8..12].copy_from_slice(&word(at)?);
        entry[12..16].copy_from_slice(&word(section.len)?);
        let out = out.get_mut(at..at + section.len).ok_or_else(short)?;
        write_section(&column, &section, out);
        at += section.len;
    }
    Ok(at)
}

/// A count or a length as a body's header holds one. A frame's body is far under 4 GiB, so
/// one past it is a caller's mistake, and is not written cut to 32 bits.
fn word(value: usize) -> WcolResult<[u8; 4]> {
    let value = u32::try_from(value).map_err(|_| "projection body past 4 GiB")?;
    Ok(value.to_le_bytes())
}

/// Write `column`'s `section`, exactly `out`.
fn write_section(column: &WcolColumn<'_>, section: &Section, out: &mut [u8]) {
    let (values_out, nulls_out) = out.split_at_mut(section.values_bytes);
    let width = section.value_width;
    match *column {
        WcolColumn::I64 { values, .. } => match values {
            IntValues::I64(v) => write_ints(values_out, width, v.iter().copied()),
            IntValues::I32(v) => write_ints(values_out, width, v.iter().map(|&v| i64::from(v))),
            IntValues::Bools(v) => write_ints(values_out, width, v.iter().map(|&v| i64::from(v))),
        },
        WcolColumn::F64 { values, .. } => match values {
            FloatValues::F64(v) => write_each(values_out, v.iter(), |v| v.to_le_bytes()),
            FloatValues::F32(v) => {
                write_each(values_out, v.iter(), |&v| f64::from(v).to_le_bytes());
            }
        },
        WcolColumn::DictId { ids, .. } => write_dict_ids(values_out, width, ids),
        WcolColumn::Utf8 { offsets, bytes, .. } => {
            let (base, end) = (offsets[0], offsets[offsets.len() - 1]);
            let (len, rest) = values_out.split_at_mut(4);
            len.copy_from_slice(&(end - base).to_le_bytes());
            let (starts, values) = rest.split_at_mut(offsets.len() * 4);
            write_each(starts, offsets.iter(), |offset| {
                (offset - base).to_le_bytes()
            });
            values.copy_from_slice(&bytes[base as usize..end as usize]);
        }
    }
    match section.nulls {
        Nulls::AllValid => {}
        Nulls::Bitmap => write_null_bitmap(nulls_out, column.nulls()),
    }
}

/// The batch a projection `body` holds, its columns decoded straight into it; `dictionary`
/// gives a dictionary column's values by its column id.
pub fn decode_projection(
    body: &[u8],
    mut dictionary: impl FnMut(u32) -> WcolResult<DictEntries>,
) -> WcolResult<OwnedWcolBatch> {
    let header = body.strip_prefix(PROJ_MAGIC).and_then(|rest| {
        let (rows, rest) = take_word(rest)?;
        let (col_count, entries) = take_word(rest)?;
        Some((
            rows as usize,
            col_count as usize,
            entries.as_chunks::<16>().0,
        ))
    });
    let Some((rows, col_count, entries)) = header else {
        return Err(WcolError::from("invalid projection magic"));
    };
    // Bodies arrive from other workers: every length is checked without overflow (wasm32
    // `usize` is 32 bits) and before any allocation sized from the header.
    let Some(entries) = entries.get(..col_count) else {
        return Err(WcolError::from("truncated projection header"));
    };
    let mut columns = Vec::with_capacity(col_count);
    for &[c0, c1, c2, c3, kind, value_width, null_encoding, _, o0, o1, o2, o3, l0, l1, l2, l3] in
        entries
    {
        let col_id = u32::from_le_bytes([c0, c1, c2, c3]);
        let offset = u32::from_le_bytes([o0, o1, o2, o3]) as usize;
        let section_len = u32::from_le_bytes([l0, l1, l2, l3]) as usize;
        if offset
            .checked_add(section_len)
            .is_none_or(|end| end > body.len())
        {
            return Err(WcolError::from("truncated projection column"));
        }

        if kind == PROJ_KIND_UTF8 {
            let (offsets, bytes, nulls) =
                decode_utf8_column(body, offset, section_len, null_encoding, rows)?;
            columns.push(OwnedColumn::utf8(col_id, offsets, bytes, nulls));
            continue;
        }
        let vw = value_width;
        let width_ok = match kind {
            PROJ_KIND_I64 => matches!(vw, 1 | 2 | 4 | 8),
            PROJ_KIND_F64 => vw == 8,
            PROJ_KIND_DICT_ID => matches!(vw, 1 | 2 | 4),
            _ => return Err(WcolError::from("unsupported projection column kind")),
        };
        if !width_ok {
            return Err(WcolError::from("invalid projection value width"));
        }

        let values_bytes = rows
            .checked_mul(vw as usize)
            .ok_or("projection section too small")?;
        if section_len < values_bytes {
            return Err(WcolError::from("projection section too small"));
        }
        let raw = &body[offset..offset + values_bytes];
        let null_raw = &body[offset + values_bytes..offset + section_len];

        match kind {
            PROJ_KIND_I64 => {
                let nulls = decode_nulls(null_raw, null_encoding, rows)?;
                columns.push(OwnedColumn::i64(col_id, read_ints(raw, vw), nulls));
            }
            PROJ_KIND_DICT_ID => {
                let nulls = decode_nulls(null_raw, null_encoding, rows)?;
                let (ids, dictionary) = (read_dict_ids(raw, vw), dictionary(col_id)?);
                check_ids(&ids, &nulls, dictionary.as_entries().len())?;
                columns.push(OwnedColumn::dict_id(col_id, ids, nulls, dictionary));
            }
            PROJ_KIND_F64 => {
                let nulls = decode_nulls(null_raw, null_encoding, rows)?;
                let values = read_each(raw, f64::from_le_bytes);
                columns.push(OwnedColumn::f64(col_id, values, nulls));
            }
            _ => return Err(WcolError::from("unsupported projection column kind")),
        }
    }
    // A body without columns has no rows to keep.
    OwnedWcolBatch::of_columns(columns)
}

/// The little-endian word that starts `bytes`, and what follows it.
fn take_word(bytes: &[u8]) -> Option<(u32, &[u8])> {
    let (word, rest) = bytes.split_first_chunk()?;
    Some((u32::from_le_bytes(*word), rest))
}

/// A text section's offsets, bytes and nulls.
fn decode_utf8_column(
    body: &[u8],
    offset: usize,
    section_len: usize,
    null_encoding: u8,
    rows: usize,
) -> WcolResult<(Vec<u32>, Vec<u8>, Vec<u8>)> {
    let offsets_bytes = rows
        .checked_add(1)
        .and_then(|n| n.checked_mul(4))
        .ok_or("utf8 offsets overflow")?;
    let header = 4usize
        .checked_add(offsets_bytes)
        .ok_or("utf8 section overflow")?;
    if section_len < header {
        return Err(WcolError::from("utf8 section too small"));
    }
    let Some((byte_len, _)) = take_word(&body[offset..]) else {
        return Err(WcolError::from("utf8 section too small"));
    };
    let byte_len = byte_len as usize;
    let values_bytes = header
        .checked_add(byte_len)
        .ok_or("utf8 section overflow")?;
    if section_len < values_bytes {
        return Err(WcolError::from("utf8 section too small"));
    }
    let offsets = read_each(&body[offset + 4..offset + header], u32::from_le_bytes);
    if offsets[0] != 0 || offsets[rows] as usize != byte_len {
        return Err(WcolError::from(
            "utf8 offsets do not cover the byte section",
        ));
    }
    for pair in offsets.windows(2) {
        if pair[1] < pair[0] {
            return Err(WcolError::from("utf8 offsets are not monotonic"));
        }
    }
    let bytes_at = offset + header;
    let bytes = body[bytes_at..bytes_at + byte_len].to_vec();
    let null_raw = &body[offset + values_bytes..offset + section_len];
    let nulls = decode_nulls(null_raw, null_encoding, rows)?;
    Ok((offsets, bytes, nulls))
}

fn decode_nulls(null_raw: &[u8], null_encoding: u8, rows: usize) -> WcolResult<Vec<u8>> {
    match null_encoding {
        PROJ_NULL_ALL_VALID => Ok(vec![1u8; rows]),
        PROJ_NULL_BITMAP => {
            let need = rows.div_ceil(8);
            if null_raw.len() < need {
                return Err(WcolError::from("projection null bitmap truncated"));
            }
            let mut out = vec![0; rows];
            for (rows, &byte) in out.chunks_mut(8).zip(null_raw) {
                for (bit, present) in rows.iter_mut().enumerate() {
                    *present = (byte >> bit) & 1;
                }
            }
            Ok(out)
        }
        _ => Err(WcolError::from("unsupported null encoding")),
    }
}

#[cfg(test)]
mod tests;
