//! Reading a projection body.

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
    let mut columns = Vec::with_capacity(col_count);
    for &[c0, c1, c2, c3, kind, value_width, present_encoding, _, o0, o1, o2, o3, l0, l1, l2, l3] in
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
            let (offsets, bytes, present) =
                decode_utf8_column(body, offset, section_len, present_encoding, rows)?;
            columns.push(OwnedColumn::utf8(col_id, offsets, bytes, present));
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
        let present_raw = &body[offset + values_bytes..offset + section_len];

        match kind {
            PROJ_KIND_I64 => {
                let present = decode_present(present_raw, present_encoding, rows)?;
                columns.push(OwnedColumn::i64(col_id, read_ints(raw, vw), present));
            }
            PROJ_KIND_DICT_ID => {
                let present = decode_present(present_raw, present_encoding, rows)?;
                let (ids, dictionary) = (read_dict_ids(raw, vw), dictionary(col_id)?);
                check_ids(&ids, &present, dictionary.as_entries().len())?;
                columns.push(OwnedColumn::dict_id(col_id, ids, present, dictionary));
            }
            PROJ_KIND_F64 => {
                let present = decode_present(present_raw, present_encoding, rows)?;
                let values = read_each(raw, f64::from_le_bytes);
                columns.push(OwnedColumn::f64(col_id, values, present));
            }
            _ => return Err(WcolError::from("unsupported projection column kind")),
        }
    }
    // A body without columns has no rows to keep.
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
fn decode_utf8_column(
    body: &[u8],
    offset: usize,
    section_len: usize,
    present_encoding: u8,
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
    let present_raw = &body[offset + values_bytes..offset + section_len];
    let present = decode_present(present_raw, present_encoding, rows)?;
    Ok((offsets, bytes, present))
}

fn decode_present(present_raw: &[u8], present_encoding: u8, rows: usize) -> WcolResult<Vec<u8>> {
    match present_encoding {
        PROJ_NULL_ALL_VALID => Ok(vec![1u8; rows]),
        PROJ_NULL_BITMAP => {
            let need = rows.div_ceil(8);
            if present_raw.len() < need {
                return Err(WcolError::from("projection null bitmap truncated"));
            }
            let mut out = vec![0; rows];
            for (rows, &byte) in out.chunks_mut(8).zip(present_raw) {
                for (bit, present) in rows.iter_mut().enumerate() {
                    *present = (byte >> bit) & 1;
                }
            }
            Ok(out)
        }
        _ => Err(WcolError::from("unsupported null encoding")),
    }
}
