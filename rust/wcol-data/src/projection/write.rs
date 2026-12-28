//! Writing a projection body, and sizing one.

use std::mem;
use std::ops::Range;

use super::{
    PROJ_KIND_DICT_ID, PROJ_KIND_F64, PROJ_KIND_I64, PROJ_KIND_UTF8, PROJ_MAGIC,
    PROJ_NULL_ALL_VALID, PROJ_NULL_BITMAP,
};
use crate::batch::{holds_null, FloatValues, IntValues, WcolBatch, WcolColumn};
use crate::error::{WcolError, WcolResult};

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
    fn of(present: &[u8]) -> Self {
        match holds_null(present) {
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
    fn new(kind: u8, value_width: u8, values_bytes: usize, present: &[u8]) -> Self {
        let encoding = Nulls::of(present);
        Self {
            kind,
            value_width,
            nulls: encoding,
            values_bytes,
            len: values_bytes + encoding.bytes(present.len()),
        }
    }

    /// `column`'s section, its rows being the ones written ([`rows_of`]). Its widths are the
    /// narrowest that hold those rows, so a range's section is not a sum of its rows'.
    fn of(column: &WcolColumn<'_>) -> WcolResult<Self> {
        Ok(match *column {
            WcolColumn::I64 {
                values, present, ..
            } => {
                let width = int_value_width(values);
                Self::new(
                    PROJ_KIND_I64,
                    width,
                    values.len() * usize::from(width),
                    present,
                )
            }
            WcolColumn::F64 {
                values, present, ..
            } => Self::new(PROJ_KIND_F64, 8, values.len() * 8, present),
            WcolColumn::DictId { ids, present, .. } => {
                let width = dict_id_value_width(ids);
                Self::new(
                    PROJ_KIND_DICT_ID,
                    width,
                    ids.len() * usize::from(width),
                    present,
                )
            }
            WcolColumn::Utf8 {
                offsets,
                bytes,
                present,
                ..
            } => {
                let (base, end) = text_span(offsets, bytes)?;
                Self::new(
                    PROJ_KIND_UTF8,
                    4,
                    4 + offsets.len() * 4 + (end - base),
                    present,
                )
            }
        })
    }
}

/// A body's header: magic, rows and columns, then a 16-byte entry a column.
pub(super) fn header_len(columns: usize) -> usize {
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
    let present = column.present().get(rows.clone()).ok_or_else(short)?;
    Ok(match *column {
        WcolColumn::I64 { column, values, .. } if rows.end <= values.len() => WcolColumn::I64 {
            column,
            values: values.slice(rows),
            present,
        },
        WcolColumn::F64 { column, values, .. } if rows.end <= values.len() => WcolColumn::F64 {
            column,
            values: values.slice(rows),
            present,
        },
        WcolColumn::DictId {
            column,
            ids,
            dictionary,
            ..
        } => WcolColumn::DictId {
            column,
            ids: ids.get(rows).ok_or_else(short)?,
            present,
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
            present,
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
pub(super) const SIZING_STEP: usize = 256;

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
        let null = self.null || column.present()[rows.clone()].contains(&0);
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
    Ok(values.min(column.present().len()))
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

fn write_present_bitmap(out: &mut [u8], present: &[u8]) {
    for (byte, rows) in out.iter_mut().zip(present.chunks(8)) {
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
    let (values_out, present_out) = out.split_at_mut(section.values_bytes);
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
        Nulls::Bitmap => write_present_bitmap(present_out, column.present()),
    }
}
