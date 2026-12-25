//! WCS projection payloads ↔ [`OwnedWcolBatch`].

use std::collections::HashMap;

use crate::error::{WcolError, WcolResult};
use crate::projection::decode_projection;
use crate::wcs::{BATCH_KIND_PROJECTION, DATA_BATCH_PREFIX};
use crate::{DictionaryValues, OwnedWcolBatch};

pub(crate) fn owned_batch_from_projection_body_with_dicts(
    body: &[u8],
    dicts: &HashMap<(u32, u32), DictionaryValues>,
) -> WcolResult<OwnedWcolBatch> {
    let Some((prefix, body)) = body.split_first_chunk::<DATA_BATCH_PREFIX>() else {
        return Err(WcolError::from("truncated data batch"));
    };
    if prefix[0] != BATCH_KIND_PROJECTION {
        return Err(WcolError::from("expected projection batch kind"));
    }
    let word = |at: usize| u32::from_le_bytes([0, 1, 2, 3].map(|byte| prefix[at + byte]));
    let (scope, body_len) = (word(1), word(9) as usize);
    let Some(body) = body.get(..body_len) else {
        return Err(WcolError::from("truncated projection body"));
    };
    let mut batch = decode_projection(body, |id| {
        dicts.get(&(scope, id)).cloned().ok_or_else(|| {
            WcolError::from(format!(
                "dictionary frame missing for column {id} in scope {scope}"
            ))
        })
    })?;
    batch.set_scope(scope);
    Ok(batch)
}
