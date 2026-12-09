//! WCS `FRAME_PARTIAL` body encoding (`PWCL`).

use crate::stream::partial_wcs::partial_state_to_wcs_payload;
use crate::stream::partials::PartialStateWcol;

/// WCS `FRAME_PARTIAL` payload from logical partial state.
pub fn partial_state_to_wcs_bytes(state: &PartialStateWcol) -> Result<Vec<u8>, String> {
    partial_state_to_wcs_payload(state)
}
