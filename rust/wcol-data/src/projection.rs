//! `WCOLpjv1` columnar projection blobs (WCOL wire / batch columns).

use std::mem;
use std::ops::Range;

use crate::batch::{FloatValues, IntValues, WcolBatch, WcolColumn};
use crate::error::{WcolError, WcolResult};
use crate::{DictionaryValues, OwnedWcolBatch};

/// Version 1 projection bodies (`WCOLpjv1`): i64 and dictionary ids. Still decoded.
pub const PROJ_MAGIC: &[u8; 8] = b"WCOLpjv1";
/// Version 2 bodies add f64 and utf8. The last magic byte is the body version.
pub const PROJ_MAGIC_V2: &[u8; 8] = b"WCOLpjv2";
pub const PROJ_KIND_DICT_ID: u8 = 1;
pub const PROJ_KIND_I64: u8 = 3;
pub const PROJ_KIND_F64: u8 = 4;
pub const PROJ_KIND_UTF8: u8 = 5;

/// LSB-first validity bitmap (`row & 7` bit index).
pub const PROJ_NULL_BITMAP: u8 = 1;
/// All rows valid; no null bytes in section.
pub const PROJ_NULL_ALL_VALID: u8 = 2;

fn dict_id_value_width(ids: &[u32]) -> u8 {
    let max = ids.iter().copied().max().unwrap_or(0);
    if max <= u8::MAX as u32 {
        1
    } else if max <= u16::MAX as u32 {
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

/// The widest of `values` is the wider of the least and the greatest ([`int_width`]).
fn i64_value_width(values: impl Iterator<Item = i64>) -> u8 {
    let (least, greatest) = values.fold((0, 0), |(lo, hi), v| (v.min(lo), v.max(hi)));
    int_width(least).max(int_width(greatest))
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

fn nulls_all_present(nulls: &[u8]) -> bool {
    nulls.iter().all(|&b| b != 0)
}

fn null_bytes_for_encoding(nulls: &[u8], null_encoding: u8) -> usize {
    match null_encoding {
        PROJ_NULL_ALL_VALID => 0,
        PROJ_NULL_BITMAP => nulls.len().div_ceil(8),
        _ => nulls.len(),
    }
}

fn choose_null_encoding(nulls: &[u8]) -> u8 {
    if nulls_all_present(nulls) {
        PROJ_NULL_ALL_VALID
    } else {
        PROJ_NULL_BITMAP
    }
}

/// One column's section of a body, for the rows written: what its entry in the header says,
/// and how long its values and the whole section are.
struct Section {
    kind: u8,
    value_width: u8,
    null_encoding: u8,
    values_bytes: usize,
    len: usize,
}

impl Section {
    fn new(kind: u8, value_width: u8, values_bytes: usize, nulls: &[u8]) -> Self {
        let null_encoding = choose_null_encoding(nulls);
        Self {
            kind,
            value_width,
            null_encoding,
            values_bytes,
            len: values_bytes + null_bytes_for_encoding(nulls, null_encoding),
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
                let (base, end) = (offsets[0] as usize, offsets[offsets.len() - 1] as usize);
                if end < base || end > bytes.len() {
                    return Err(WcolError::from("utf8 offsets out of range"));
                }
                if offsets.windows(2).any(|pair| pair[1] < pair[0]) {
                    return Err(WcolError::from("utf8 offsets are not monotonic"));
                }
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
                let offsets = &offsets[rows.start..=rows.end];
                let (base, end) = (offsets[0] as usize, offsets[offsets.len() - 1] as usize);
                if end < base || end > bytes.len() {
                    return Err(WcolError::from("utf8 offsets out of range"));
                }
                if offsets.windows(2).any(|pair| pair[1] < pair[0]) {
                    return Err(WcolError::from("utf8 offsets are not monotonic"));
                }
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
    let byte_len = nulls.len().div_ceil(8);
    out[..byte_len].fill(0);
    for (row, &present) in nulls.iter().enumerate() {
        if present != 0 {
            let byte = row >> 3;
            let bit = row & 7;
            out[byte] |= 1 << bit;
        }
    }
}

/// Write `ids` back to back at `width` bytes each, which [`dict_id_value_width`] chose to hold
/// them.
fn write_dict_ids(out: &mut [u8], width: u8, ids: &[u32]) {
    for (slot, &id) in out.chunks_exact_mut(usize::from(width)).zip(ids) {
        match width {
            1 => slot[0] = id as u8,
            2 => slot.copy_from_slice(&(id as u16).to_le_bytes()),
            _ => slot.copy_from_slice(&id.to_le_bytes()),
        }
    }
}

/// Write `values` back to back at `width` bytes each, which [`int_value_width`] chose to
/// hold them.
fn write_ints(out: &mut [u8], width: u8, values: impl Iterator<Item = i64>) {
    let slots = out.chunks_exact_mut(usize::from(width));
    for (slot, value) in slots.zip(values) {
        match width {
            1 => slot[0] = value as i8 as u8,
            2 => slot.copy_from_slice(&(value as i16).to_le_bytes()),
            4 => slot.copy_from_slice(&(value as i32).to_le_bytes()),
            _ => slot.copy_from_slice(&value.to_le_bytes()),
        }
    }
}

fn read_dict_id(data: &[u8], at: usize, width: u8) -> u32 {
    match width {
        1 => data[at] as u32,
        2 => u16::from_le_bytes(data[at..at + 2].try_into().unwrap()) as u32,
        _ => u32::from_le_bytes(data[at..at + 4].try_into().unwrap()),
    }
}

fn read_i64_sign_ext(data: &[u8], at: usize, width: u8) -> i64 {
    match width {
        1 => data[at] as i8 as i64,
        2 => i16::from_le_bytes(data[at..at + 2].try_into().unwrap()) as i64,
        4 => i32::from_le_bytes(data[at..at + 4].try_into().unwrap()) as i64,
        _ => i64::from_le_bytes(data[at..at + 8].try_into().unwrap()),
    }
}

fn read_null_byte(nulls: &[u8], row: usize) -> u8 {
    if is_valid_bitmap(nulls, row) {
        1
    } else {
        0
    }
}

pub fn is_valid_bitmap(bitmap: &[u8], row: usize) -> bool {
    let byte = bitmap[row >> 3];
    let bit = row & 7;
    (byte & (1 << bit)) != 0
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
    let v2 = columns
        .iter()
        .any(|column| matches!(column, WcolColumn::F64 { .. } | WcolColumn::Utf8 { .. }));
    let head = out.get_mut(..header).ok_or_else(short)?;
    head[..8].copy_from_slice(if v2 { PROJ_MAGIC_V2 } else { PROJ_MAGIC });
    head[8..12].copy_from_slice(&(rows.len() as u32).to_le_bytes());
    head[12..16].copy_from_slice(&(columns.len() as u32).to_le_bytes());
    let mut at = header;
    for (index, column) in columns.iter().enumerate() {
        let column = rows_of(column, rows.clone())?;
        let section = Section::of(&column)?;
        let entry = &mut out[16 + index * 16..32 + index * 16];
        entry[..4].copy_from_slice(&column.column().to_le_bytes());
        entry[4..8].copy_from_slice(&[section.kind, section.value_width, section.null_encoding, 0]);
        entry[8..12].copy_from_slice(&(at as u32).to_le_bytes());
        entry[12..16].copy_from_slice(&(section.len as u32).to_le_bytes());
        let out = out.get_mut(at..at + section.len).ok_or_else(short)?;
        write_section(&column, &section, out);
        at += section.len;
    }
    Ok(at)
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
        WcolColumn::F64 { values, .. } => {
            let slots = values_out.chunks_exact_mut(8);
            match values {
                FloatValues::F64(v) => {
                    for (slot, &value) in slots.zip(v) {
                        slot.copy_from_slice(&value.to_le_bytes());
                    }
                }
                FloatValues::F32(v) => {
                    for (slot, &value) in slots.zip(v) {
                        slot.copy_from_slice(&f64::from(value).to_le_bytes());
                    }
                }
            }
        }
        WcolColumn::DictId { ids, .. } => write_dict_ids(values_out, width, ids),
        WcolColumn::Utf8 { offsets, bytes, .. } => {
            let (base, end) = (offsets[0], offsets[offsets.len() - 1]);
            let (len, rest) = values_out.split_at_mut(4);
            len.copy_from_slice(&(end - base).to_le_bytes());
            let (starts, values) = rest.split_at_mut(offsets.len() * 4);
            for (slot, &offset) in starts.chunks_exact_mut(4).zip(offsets) {
                slot.copy_from_slice(&(offset - base).to_le_bytes());
            }
            values.copy_from_slice(&bytes[base as usize..end as usize]);
        }
    }
    write_nulls_into(nulls_out, column.nulls(), section.null_encoding);
}

fn write_nulls_into(out: &mut [u8], nulls: &[u8], null_encoding: u8) {
    match null_encoding {
        PROJ_NULL_ALL_VALID => {}
        PROJ_NULL_BITMAP => write_null_bitmap(out, nulls),
        _ => out[..nulls.len()].copy_from_slice(nulls),
    }
}

/// The batch a projection `body` holds, its columns decoded straight into it; `dictionary`
/// gives a dictionary column's values by its column id.
pub fn decode_projection(
    body: &[u8],
    mut dictionary: impl FnMut(u32) -> WcolResult<DictionaryValues>,
) -> WcolResult<OwnedWcolBatch> {
    if body.len() < 16 || (&body[..8] != PROJ_MAGIC && &body[..8] != PROJ_MAGIC_V2) {
        return Err(WcolError::from("invalid projection magic"));
    }
    // Bodies arrive from other workers: every length is checked without overflow (wasm32
    // `usize` is 32 bits) and before any allocation sized from the header.
    let rows = u32::from_le_bytes(body[8..12].try_into().unwrap()) as usize;
    let col_count = u32::from_le_bytes(body[12..16].try_into().unwrap()) as usize;
    if col_count > (body.len() - 16) / 16 {
        return Err(WcolError::from("truncated projection header"));
    }
    let mut out = OwnedWcolBatch::with_columns(col_count);
    for index in 0..col_count {
        let cursor = 16 + index * 16;
        let col_id = u32::from_le_bytes(body[cursor..cursor + 4].try_into().unwrap());
        let kind = body[cursor + 4];
        let value_width = body[cursor + 5];
        let null_encoding = body[cursor + 6];
        let offset = u32::from_le_bytes(body[cursor + 8..cursor + 12].try_into().unwrap()) as usize;
        let section_len =
            u32::from_le_bytes(body[cursor + 12..cursor + 16].try_into().unwrap()) as usize;
        if offset
            .checked_add(section_len)
            .is_none_or(|end| end > body.len())
        {
            return Err(WcolError::from("truncated projection column"));
        }

        if kind == PROJ_KIND_UTF8 {
            let (offsets, bytes, nulls) =
                decode_utf8_column(body, offset, section_len, null_encoding, rows)?;
            out.push_utf8_column(col_id, offsets, bytes, nulls);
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
        let null_raw = &body[offset + values_bytes..offset + section_len];

        match kind {
            PROJ_KIND_I64 => {
                let mut values = Vec::with_capacity(rows);
                for row in 0..rows {
                    values.push(read_i64_sign_ext(body, offset + row * vw as usize, vw));
                }
                let nulls = decode_nulls(null_raw, null_encoding, rows)?;
                out.push_i64_column(col_id, values, nulls);
            }
            PROJ_KIND_DICT_ID => {
                let mut ids = Vec::with_capacity(rows);
                for row in 0..rows {
                    ids.push(read_dict_id(body, offset + row * vw as usize, vw));
                }
                let nulls = decode_nulls(null_raw, null_encoding, rows)?;
                out.push_dict_id_column(col_id, ids, nulls, dictionary(col_id)?);
            }
            PROJ_KIND_F64 => {
                let mut values = Vec::with_capacity(rows);
                for row in 0..rows {
                    let at = offset + row * 8;
                    values.push(f64::from_le_bytes(body[at..at + 8].try_into().unwrap()));
                }
                let nulls = decode_nulls(null_raw, null_encoding, rows)?;
                out.push_f64_column(col_id, values, nulls);
            }
            _ => return Err(WcolError::from("unsupported projection column kind")),
        }
    }
    // A body without columns has no rows to keep.
    out.set_row_count(if col_count == 0 { 0 } else { rows })?;
    Ok(out)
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
    let byte_len = u32::from_le_bytes(body[offset..offset + 4].try_into().unwrap()) as usize;
    let values_bytes = header
        .checked_add(byte_len)
        .ok_or("utf8 section overflow")?;
    if section_len < values_bytes {
        return Err(WcolError::from("utf8 section too small"));
    }
    let mut offsets = Vec::with_capacity(rows + 1);
    for row in 0..=rows {
        let at = offset + 4 + row * 4;
        offsets.push(u32::from_le_bytes(body[at..at + 4].try_into().unwrap()));
    }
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
            let mut out = Vec::with_capacity(rows);
            for row in 0..rows {
                out.push(read_null_byte(null_raw, row));
            }
            Ok(out)
        }
        _ => Err(WcolError::from("unsupported null encoding")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::{DictEntries, DictRef, Entries};

    /// `body`'s first column, decoded: dictionary columns get an empty dictionary.
    fn decode_first(body: &[u8], check: impl FnOnce(WcolColumn<'_>)) {
        let batch = decode_projection(body, |column| {
            Ok(DictionaryValues {
                scope: 0,
                column,
                entries: DictEntries::byte_arrays::<&[u8]>(&[]),
            })
        })
        .unwrap();
        let mut columns = Vec::new();
        check(batch.view_with(&mut columns).columns[0]);
    }

    /// The body of every row of `columns`, as long as it was sized.
    fn encode_projection_columns(columns: &[WcolColumn<'_>]) -> WcolResult<Vec<u8>> {
        let rows = columns.first().map_or(0, |column| column.nulls().len());
        let batch = WcolBatch {
            row_count: rows,
            dict_scope: 0,
            columns,
        };
        let mut out = vec![0; projection_body_byte_len(batch, 0..rows)?];
        assert_eq!(write_projection(batch, 0..rows, &mut out)?, out.len());
        Ok(out)
    }

    fn dict_ids<'a>(column: u32, ids: &'a [u32], nulls: &'a [u8]) -> WcolColumn<'a> {
        WcolColumn::DictId {
            column,
            ids,
            nulls,
            dictionary: DictRef::Lent {
                scope: 0,
                column,
                entries: Entries::Int64(&[]),
            },
        }
    }

    /// Rows from the middle of a batch are written as those rows alone, at the widths they
    /// need, not the batch's; the search for a budget's rows finds the most that fit.
    #[test]
    fn a_row_range_is_written_as_its_rows_alone() {
        let ints = [1i64, 300, -2, 70_000, 5];
        let floats = [0.5f32, 1.0, 2.0, 3.0, 4.0];
        let ids = [3u32, 1, 2, 999, 0];
        let (offsets, bytes) = ([10u32, 12, 12, 15, 16, 20], *b"..ab.cde.f.ghij");
        let bytes = [&[0u8; 10][..], &bytes[..]].concat();
        let nulls = [1u8, 0, 1, 1, 1];
        let columns = |rows: std::ops::Range<usize>| {
            let nulls = &nulls[rows.clone()];
            [
                WcolColumn::I64 {
                    column: 0,
                    values: IntValues::I64(&ints[rows.clone()]),
                    nulls,
                },
                WcolColumn::F64 {
                    column: 1,
                    values: FloatValues::F32(&floats[rows.clone()]),
                    nulls,
                },
                dict_ids(2, &ids[rows.clone()], nulls),
                WcolColumn::Utf8 {
                    column: 3,
                    offsets: &offsets[rows.start..rows.end + 1],
                    lengths: None,
                    bytes: &bytes,
                    nulls,
                },
            ]
        };
        let whole = columns(0..5);
        let batch = WcolBatch {
            row_count: 5,
            dict_scope: 0,
            columns: &whole,
        };
        for rows in [0..0, 0..3, 1..3, 2..5, 4..5] {
            let alone = encode_projection_columns(&columns(rows.clone())).unwrap();
            let len = projection_body_byte_len(batch, rows.clone()).unwrap();
            let mut out = vec![0; len];
            assert_eq!(
                write_projection(batch, rows.clone(), &mut out).unwrap(),
                len
            );
            assert_eq!(out, alone, "{rows:?}");
            // No budget holds less than a row.
            let budgets = if rows.is_empty() {
                vec![]
            } else {
                vec![len, len + 1]
            };
            for budget in budgets {
                let (most, body) =
                    max_rows_for_body_budget(batch, rows.start, budget, &mut FrameSizes::default())
                        .unwrap();
                let fits = |n| projection_body_byte_len(batch, rows.start..rows.start + n);
                assert!(body <= budget && fits(most).unwrap() == body, "{rows:?}");
                if rows.start + most < 5 {
                    assert!(
                        fits(most + 1).unwrap() > budget,
                        "{rows:?}: {most} not the most"
                    );
                }
            }
        }
        assert!(write_projection(batch, 1..3, &mut [0; 8]).is_err());
        assert!(projection_body_byte_len(batch, 4..6).is_err());
    }

    /// The binary search the stepped sizing replaced: the most rows whose body, sized whole
    /// for each probe, fits.
    fn searched(
        view: WcolBatch<'_>,
        row_start: usize,
        budget: usize,
    ) -> WcolResult<(usize, usize)> {
        let available = view.row_count.saturating_sub(row_start);
        if available == 0 {
            return Ok((0, 0));
        }
        if budget <= header_len(view.columns.len()) {
            return Err(WcolError::from("projection body budget too small"));
        }
        let len = |rows: usize| projection_body_byte_len(view, row_start..row_start + rows);
        let (mut lo, mut hi) = (1, available);
        while lo < hi {
            let mid = (lo + hi).div_ceil(2);
            if len(mid)? <= budget {
                lo = mid;
            } else {
                hi = mid - 1;
            }
        }
        let body = len(lo)?;
        if body > budget {
            return Err(WcolError::from("single projection row exceeds body budget"));
        }
        Ok((lo, body))
    }

    /// xorshift64*: random rows without a dependency.
    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 >> 12;
            self.0 ^= self.0 << 25;
            self.0 ^= self.0 >> 27;
            self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
        }

        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }

        /// Mostly narrow values, some wider, a few of any width: a range's width changes at
        /// random rows.
        fn int(&mut self) -> i64 {
            let bits = [7, 7, 7, 7, 7, 7, 15, 15, 31, 63][self.below(10) as usize];
            // Below 2^bits, so it and its negation fit `bits + 1` bits.
            let magnitude = (self.next() >> (64 - bits)) as i64;
            if self.below(2) == 0 {
                magnitude
            } else {
                -magnitude - 1
            }
        }
    }

    /// The values of one random column of `rows` rows: what its view borrows.
    enum Values {
        I64(Vec<i64>),
        I32(Vec<i32>),
        Bools(Vec<u8>),
        F64(Vec<f64>),
        F32(Vec<f32>),
        Ids(Vec<u32>),
        Strings(Vec<u32>, Vec<u8>),
    }

    fn random_column(rng: &mut Rng, rows: usize) -> (Values, Vec<u8>) {
        let nulls_one_in = [0, 0, 2, 40][rng.below(4) as usize];
        let nulls = (0..rows)
            .map(|_| u8::from(nulls_one_in == 0 || rng.below(nulls_one_in) != 0))
            .collect();
        let values = match rng.below(7) {
            0 => Values::I64((0..rows).map(|_| rng.int()).collect()),
            1 => Values::I32((0..rows).map(|_| rng.int() as i32).collect()),
            2 => Values::Bools((0..rows).map(|_| rng.below(2) as u8).collect()),
            3 => Values::F64((0..rows).map(|_| rng.int() as f64).collect()),
            4 => Values::F32((0..rows).map(|_| rng.int() as f32).collect()),
            5 => Values::Ids((0..rows).map(|_| rng.int().unsigned_abs() as u32).collect()),
            _ => {
                // Strings after a few bytes no row holds, so offsets start past zero.
                let mut offsets = vec![rng.below(5) as u32];
                for _ in 0..rows {
                    let last = offsets[offsets.len() - 1];
                    offsets.push(last + rng.below(24) as u32);
                }
                let bytes = vec![b'x'; offsets[rows] as usize];
                Values::Strings(offsets, bytes)
            }
        };
        (values, nulls)
    }

    fn view_of<'a>(column: u32, values: &'a Values, nulls: &'a [u8]) -> WcolColumn<'a> {
        let ints = |values| WcolColumn::I64 {
            column,
            values,
            nulls,
        };
        let floats = |values| WcolColumn::F64 {
            column,
            values,
            nulls,
        };
        match values {
            Values::I64(v) => ints(IntValues::I64(v)),
            Values::I32(v) => ints(IntValues::I32(v)),
            Values::Bools(v) => ints(IntValues::Bools(v)),
            Values::F64(v) => floats(FloatValues::F64(v)),
            Values::F32(v) => floats(FloatValues::F32(v)),
            Values::Ids(ids) => dict_ids(column, ids, nulls),
            Values::Strings(offsets, bytes) => WcolColumn::Utf8 {
                column,
                offsets,
                lengths: None,
                bytes,
                nulls,
            },
        }
    }

    /// On random batches of every column kind, from random rows, for random budgets and for
    /// budgets on and just under a range's length, sizing by steps finds the rows and body the
    /// search found, or the same error. Batches run to a few steps, so frames end in a first
    /// step, a later one, and at the batch's end.
    #[test]
    fn stepped_sizing_finds_what_the_search_found() {
        let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
        let mut room = FrameSizes::default();
        for _ in 0..300 {
            let rows = 1 + rng.below(4 * SIZING_STEP as u64) as usize;
            let data: Vec<_> = (0..1 + rng.below(6))
                .map(|_| random_column(&mut rng, rows))
                .collect();
            let columns: Vec<_> = data
                .iter()
                .enumerate()
                .map(|(at, (values, nulls))| view_of(at as u32, values, nulls))
                .collect();
            let view = WcolBatch {
                row_count: rows,
                dict_scope: 0,
                columns: &columns,
            };
            for _ in 0..8 {
                let start = rng.below(rows as u64 + 1) as usize;
                let whole = projection_body_byte_len(view, start..rows).unwrap();
                let some = start + rng.below((rows - start) as u64 + 1) as usize;
                let some = projection_body_byte_len(view, start..some).unwrap();
                for budget in [1 + rng.below(whole as u64 + 64) as usize, some, some - 1] {
                    let found = max_rows_for_body_budget(view, start, budget, &mut room);
                    let want = searched(view, start, budget);
                    assert_eq!(
                        found.map_err(|err| err.as_str().to_owned()),
                        want.map_err(|err| err.as_str().to_owned()),
                        "rows {start}..{rows}, budget {budget}"
                    );
                }
            }
        }
    }

    #[test]
    fn dict_id_projection_layout() {
        let ids = [0u32, 1, 2, 3];
        let nulls = [1u8; 4];
        let body = encode_projection_columns(&[dict_ids(7, &ids, &nulls)]).unwrap();
        assert_eq!(&body[..8], PROJ_MAGIC);
        assert_eq!(u32::from_le_bytes(body[8..12].try_into().unwrap()), 4);
        assert_eq!(body[20], PROJ_KIND_DICT_ID);
        assert_eq!(body[21], 1);
        assert_eq!(body[22], PROJ_NULL_ALL_VALID);
    }

    #[test]
    fn dict_null_bitmap_size_when_sparse() {
        let rows = 32_768usize;
        let mut ids = Vec::with_capacity(rows);
        let mut nulls = Vec::with_capacity(rows);
        for row in 0..rows {
            ids.push((row % 18) as u32);
            nulls.push(if row % 3 == 0 { 0 } else { 1 });
        }
        let body = encode_projection_columns(&[dict_ids(1, &ids, &nulls)]).unwrap();
        let section_len = u32::from_le_bytes(body[28..32].try_into().unwrap()) as usize;
        assert_eq!(body[22], PROJ_NULL_BITMAP);
        assert_eq!(section_len, 36_864);
    }

    #[test]
    fn adv_engine_id_synthetic_size() {
        let rows = 32_768usize;
        let mut ids = Vec::with_capacity(rows);
        for row in 0..rows {
            ids.push((row % 18) as u32);
        }
        let nulls = vec![1u8; rows];
        let body = encode_projection_columns(&[dict_ids(1, &ids, &nulls)]).unwrap();
        let col_id = u32::from_le_bytes(body[16..20].try_into().unwrap());
        assert_eq!(col_id, 1);
        let offset = u32::from_le_bytes(body[24..28].try_into().unwrap()) as usize;
        let section_len = u32::from_le_bytes(body[28..32].try_into().unwrap()) as usize;
        assert_eq!(body[21], 1, "dict id width");
        assert_eq!(body[22], PROJ_NULL_ALL_VALID);
        assert_eq!(section_len, 32_768);
        assert_eq!(offset + section_len, body.len());
        decode_first(&body, |column| match column {
            WcolColumn::DictId { ids: back, .. } => {
                assert_eq!(back.len(), rows);
                assert_eq!(back[0], 0);
                assert_eq!(back[17], 17);
                assert_eq!(back[18], 0);
            }
            _ => panic!("expected dict column"),
        });
    }

    #[test]
    fn dict_id_width_edges() {
        for (max_id, expected_w) in [(255u32, 1u8), (256, 2), (65535, 2), (65536, 4)] {
            let ids = [0, max_id];
            let nulls = [1u8, 1];
            let body = encode_projection_columns(&[dict_ids(0, &ids, &nulls)]).unwrap();
            assert_eq!(body[21], expected_w);
            decode_first(&body, |column| match column {
                WcolColumn::DictId { ids: back, .. } => assert_eq!(back[1], max_id),
                _ => panic!("dict"),
            });
        }
    }

    /// Narrow columns are widened here, as they are written: a frame of INT32, booleans or
    /// FLOAT is the frame of the same values as `i64` and `f64`, so its readers see no width.
    #[test]
    fn narrow_columns_encode_as_their_widened_values() {
        let nulls = [1u8, 0, 1, 1];
        let encode = |column| encode_projection_columns(&[column]).unwrap();
        let ints = |values| WcolColumn::I64 {
            column: 3,
            values,
            nulls: &nulls,
        };
        let floats = |values| WcolColumn::F64 {
            column: 3,
            values,
            nulls: &nulls,
        };
        let int32 = [i32::MIN, 0, -7, i32::MAX];
        let wide = int32.map(i64::from);
        let body = encode(ints(IntValues::I32(&int32)));
        assert_eq!(body, encode(ints(IntValues::I64(&wide))));
        assert_eq!(body[21], 4, "INT32 extremes need four bytes");
        decode_first(&body, |column| match column {
            WcolColumn::I64 { values, .. } => assert_eq!(values, IntValues::I64(&wide)),
            _ => panic!("i64"),
        });
        let bools = [1u8, 0, 0, 1];
        let wide = bools.map(i64::from);
        let body = encode(ints(IntValues::Bools(&bools)));
        assert_eq!(body, encode(ints(IntValues::I64(&wide))));
        assert_eq!(body[21], 1);
        let float32 = [1.5f32, 0.0, f32::NAN, -0.1];
        let wide = float32.map(f64::from);
        let body = encode(floats(FloatValues::F32(&float32)));
        assert_eq!(body, encode(floats(FloatValues::F64(&wide))));
    }

    #[test]
    fn i64_width_roundtrip() {
        let cases: &[(i64, u8)] = &[
            (42, 1),
            (-128, 1),
            (127, 1),
            (-129, 2),
            (30_000, 2),
            (i32::MAX as i64, 4),
            (i64::MIN, 8),
        ];
        for &(value, expected_w) in cases {
            let values = [value];
            let nulls = [1u8];
            let body = encode_projection_columns(&[WcolColumn::I64 {
                column: 0,
                values: IntValues::I64(&values),
                nulls: &nulls,
            }])
            .unwrap();
            assert_eq!(body[21], expected_w, "value {value}");
            decode_first(&body, |column| match column {
                WcolColumn::I64 { values: back, .. } => assert_eq!(back.get(0), value),
                _ => panic!("i64"),
            });
        }
    }
}
