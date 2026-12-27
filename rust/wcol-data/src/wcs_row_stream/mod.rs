//! WCS1 `DATA_BATCH` egress / ingress for hash-partitioned row exchange.

use crate::error::{ErrorClass, WcolError, WcolResult};
use crate::wcs_frame::Carry;

mod egress;
mod forward;
mod ingress;
pub use egress::{RowBatchWcsEgress, SendDictionaries};
pub use forward::RowFrameForward;
pub use ingress::{RowBatchWcsIngress, DECODED_PER_FRAME_BYTE};

/// Whether a stream whose END frame has `ended` it, or not yet, stopped there, nothing cut after.
fn ended_whole(ended: bool, carry: &Carry) -> WcolResult<()> {
    let cut = |why| Err(WcolError::new(ErrorClass::Retryable, why));
    match (ended, carry.is_empty()) {
        (false, _) => cut("WCS stream ended without END frame"),
        (true, false) => cut("WCS stream ended mid-frame"),
        (true, true) => Ok(()),
    }
}

#[cfg(test)]
mod tests;
