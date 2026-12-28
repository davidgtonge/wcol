//! Reading a projection body.

use super::write::header_len;
use super::{
    PROJ_KIND_DICT_ID, PROJ_KIND_F64, PROJ_KIND_I64, PROJ_KIND_UTF8, PROJ_MAGIC,
    PROJ_NULL_ALL_VALID, PROJ_NULL_BITMAP,
};
use crate::error::{WcolError, WcolResult};
use crate::{DictEntries, OwnedColumn, OwnedWcolBatch};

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
    // Its columns' sections follow one another to its end, as they were written, so what it
    // decodes to is bounded by its length ([`crate::DECODED_PER_FRAME_BYTE`]): entries that
    // named one section would each decode it.
    let mut rest = &body[header_len(col_count)..];
    let mut columns = Vec::with_capacity(col_count);
    for &[c0, c1, c2, c3, kind, width, encoding, _, o0, o1, o2, o3, l0, l1, l2, l3] in entries {
        let column = u32::from_le_bytes([c0, c1, c2, c3]);
        let offset = u32::from_le_bytes([o0, o1, o2, o3]) as usize;
        let len = u32::from_le_bytes([l0, l1, l2, l3]) as usize;
        if offset != body.len() - rest.len() {
            return Err("a projection column that does not follow the one before".into());
        }
        let (section, after) = rest
            .split_at_checked(len)
            .ok_or("truncated projection column")?;
        rest = after;
        // The values of a section of numbers, `width` bytes a row, and its rows' presence.
        let numbers = |widths: &[u8]| {
            if !widths.contains(&width) {
                return Err(WcolError::from("invalid projection value width"));
            }
            let (values, present) = rows
                .checked_mul(width.into())
                .and_then(|len| section.split_at_checked(len))
                .ok_or("projection section too small")?;
            Ok((values, decode_present(present, encoding, rows)?))
        };
        columns.push(match kind {
            PROJ_KIND_I64 => {
                let (values, present) = numbers(&[1, 2, 4, 8])?;
                OwnedColumn::i64(column, read_ints(values, width), present)
            }
            PROJ_KIND_F64 => {
                let (values, present) = numbers(&[8])?;
                OwnedColumn::f64(column, read_each(values, f64::from_le_bytes), present)
            }
            PROJ_KIND_DICT_ID => {
                let (values, present) = numbers(&[1, 2, 4])?;
                let (ids, dictionary) = (read_dict_ids(values, width), dictionary(column)?);
                check_ids(&ids, &present, dictionary.as_entries().len())?;
                OwnedColumn::dict_id(column, ids, present, dictionary)
            }
            PROJ_KIND_UTF8 => {
                let (offsets, bytes, present) = decode_text(section, encoding, rows)?;
                OwnedColumn::utf8(column, offsets, bytes, present)
            }
            _ => return Err("unsupported projection column kind".into()),
        });
    }
    if !rest.is_empty() {
        return Err("a projection body past its last column".into());
    }
    if columns.is_empty() && rows > 0 {
        return Err("a projection body of rows without columns".into());
    }
    OwnedWcolBatch::of_columns(columns)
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
fn check_ids(ids: &[u32], present: &[u8], entries: usize) -> WcolResult<()> {
    let past = |&(&id, &present): &(&u32, &u8)| present != 0 && id as usize >= entries;
    match ids.iter().zip(present).find(past) {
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

/// The little-endian word that starts `bytes`, and what follows it.
fn take_word(bytes: &[u8]) -> Option<(u32, &[u8])> {
    let (word, rest) = bytes.split_first_chunk()?;
    Some((u32::from_le_bytes(*word), rest))
}

/// A text section's offsets, bytes and presence.
fn decode_text(
    section: &[u8],
    encoding: u8,
    rows: usize,
) -> WcolResult<(Vec<u32>, Vec<u8>, Vec<u8>)> {
    let short = "utf8 section too small";
    let offsets_len = rows.checked_add(1).and_then(|count| count.checked_mul(4));
    let offsets_len = offsets_len.ok_or("utf8 offsets overflow")?;
    let (len, rest) = take_word(section).ok_or(short)?;
    let (offsets, rest) = rest.split_at_checked(offsets_len).ok_or(short)?;
    let (bytes, present) = rest.split_at_checked(len as usize).ok_or(short)?;
    let offsets = read_each(offsets, u32::from_le_bytes);
    if offsets[0] != 0 || offsets[rows] != len {
        return Err("utf8 offsets do not cover the byte section".into());
    }
    // Every pair, without a branch, so that they are compared in vector lanes.
    let pairs = offsets.windows(2);
    if !pairs.fold(true, |ascend, pair| ascend & (pair[0] <= pair[1])) {
        return Err("utf8 offsets are not monotonic".into());
    }
    let present = decode_present(present, encoding, rows)?;
    Ok((offsets, bytes.to_vec(), present))
}

/// Whether each of `rows` rows is present, as `raw`, those rows' and no more, says.
fn decode_present(raw: &[u8], encoding: u8, rows: usize) -> WcolResult<Vec<u8>> {
    match encoding {
        PROJ_NULL_ALL_VALID if raw.is_empty() => Ok(vec![1; rows]),
        PROJ_NULL_BITMAP if raw.len() == rows.div_ceil(8) => {
            let mut out = vec![0; rows];
            for (rows, &byte) in out.chunks_mut(8).zip(raw) {
                for (bit, present) in rows.iter_mut().enumerate() {
                    *present = (byte >> bit) & 1;
                }
            }
            Ok(out)
        }
        PROJ_NULL_ALL_VALID | PROJ_NULL_BITMAP => {
            Err("projection nulls of another length than their rows".into())
        }
        _ => Err("unsupported null encoding".into()),
    }
}
