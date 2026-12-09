//! WCS projection payloads ↔ [`OwnedWcolBatch`].

use std::collections::HashMap;

use crate::error::{WcolError, WcolResult};
use crate::stream::projection::{decode_projection_columns, DecodedProjectionColumn};
use crate::stream::{DictionaryValues, OwnedWcolBatch};

pub fn owned_batch_from_projection_body_with_dicts(
    body: &[u8],
    dicts: &HashMap<(u32, u32), DictionaryValues>,
) -> WcolResult<OwnedWcolBatch> {
    if body.len() < 13 {
        return Err(WcolError::from("truncated data batch"));
    }
    if body[0] != 2 {
        return Err(WcolError::from("expected projection batch kind"));
    }
    let scope = u32::from_le_bytes(body[1..5].try_into().unwrap());
    let body_len = u32::from_le_bytes(body[9..13].try_into().unwrap()) as usize;
    if body.len() - 13 < body_len {
        return Err(WcolError::from("truncated projection body"));
    }
    let columns = decode_projection_columns(&body[13..13 + body_len])?;
    let rows = columns.first().map(decoded_rows).unwrap_or(0);
    let mut batch = OwnedWcolBatch::empty();
    batch.set_scope(scope);
    for col in columns {
        match col {
            DecodedProjectionColumn::I64 { id, values, nulls } => {
                batch.push_i64_column(id, values, nulls);
            }
            DecodedProjectionColumn::F64 { id, values, nulls } => {
                batch.push_f64_column(id, values, nulls);
            }
            DecodedProjectionColumn::Utf8 {
                id,
                offsets,
                bytes,
                nulls,
            } => {
                batch.push_utf8_column(id, offsets, bytes, nulls);
            }
            DecodedProjectionColumn::DictId { id, ids, nulls } => {
                let dictionary = dicts.get(&(scope, id)).cloned().ok_or_else(|| {
                    WcolError::msg(format!(
                        "dictionary frame missing for column {id} in scope {scope}"
                    ))
                })?;
                batch.push_dict_id_column(id, ids, nulls, dictionary);
            }
        }
    }
    batch.set_row_count(rows)?;
    Ok(batch)
}

fn decoded_rows(col: &DecodedProjectionColumn) -> usize {
    match col {
        DecodedProjectionColumn::I64 { values, .. } => values.len(),
        DecodedProjectionColumn::F64 { values, .. } => values.len(),
        DecodedProjectionColumn::DictId { ids, .. } => ids.len(),
        DecodedProjectionColumn::Utf8 { nulls, .. } => nulls.len(),
    }
}
