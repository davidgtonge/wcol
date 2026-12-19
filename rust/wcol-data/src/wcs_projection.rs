//! WCS projection payloads ↔ [`OwnedWcolBatch`].

use std::collections::HashMap;

use crate::error::{WcolError, WcolResult};
use crate::projection::decode_projection;
use crate::{DictionaryValues, OwnedWcolBatch};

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
    let mut batch = decode_projection(&body[13..13 + body_len], |id| {
        dicts.get(&(scope, id)).cloned().ok_or_else(|| {
            WcolError::from(format!(
                "dictionary frame missing for column {id} in scope {scope}"
            ))
        })
    })?;
    batch.set_scope(scope);
    Ok(batch)
}
