//! Minimal WCS1 frame helpers (no LZ4). Canonical home for wire framing (I-07).

use crate::wcs_frame::Header;

pub const WCS_HEADER_BYTES: usize = 32;
/// Largest WCS1 payload. Producers split logical batches so each frame fits.
pub const WCS_MAX_PAYLOAD: usize = 64 * 1024;
pub const WCS_MAGIC: u32 = 0x3153_4357; // WCS1 little-endian
pub const WCS_VERSION: u8 = 1;

pub const FRAME_DATA_BATCH: u8 = 3;
pub const FRAME_PARTIAL: u8 = 4;
pub const FRAME_END: u8 = 5;
/// Dictionary installed once per `(dict_scope, column)` before the batches that use it.
pub const FRAME_DICTIONARY: u8 = 6;
/// The end of a source that sent dictionaries, of a stream several share, which its header's partition names: the
/// reader lets its dictionaries go. The stream's own `END` still follows.
pub const FRAME_SOURCE_END: u8 = 7;

/// A `DATA_BATCH` payload's prefix: kind, dict scope, chunk id, projection body length.
pub(crate) const DATA_BATCH_PREFIX: usize = 13;
/// The kind of a `DATA_BATCH` that holds a projection body, the only one.
pub(crate) const BATCH_KIND_PROJECTION: u8 = 2;

/// Write a frame of `payload` at the start of `out`, and return its length: `None` where no frame
/// holds the payload, or `out` the frame.
#[cfg(any(test, feature = "test-support"))]
pub fn encode_frame(
    frame_type: u8,
    sequence: u32,
    payload: &[u8],
    out: &mut [u8],
) -> Option<usize> {
    if payload.len() > WCS_MAX_PAYLOAD {
        return None;
    }
    let total = WCS_HEADER_BYTES + payload.len();
    let out = out.get_mut(..total)?;
    let header = Header {
        frame_type,
        partition: 0,
        payload: payload.len(),
        sequence,
    };
    write_header(out, header);
    out[WCS_HEADER_BYTES..].copy_from_slice(payload);
    Some(total)
}

/// Write `header`, a frame's of a payload of at most [`WCS_MAX_PAYLOAD`] bytes, at the start of
/// `out`.
pub fn write_header(out: &mut [u8], header: Header) {
    let Header {
        frame_type,
        partition,
        payload,
        sequence,
    } = header;
    debug_assert!(payload <= WCS_MAX_PAYLOAD);
    let header = &mut out[..WCS_HEADER_BYTES];
    header.fill(0);
    header[..4].copy_from_slice(&WCS_MAGIC.to_le_bytes());
    header[4] = WCS_VERSION;
    header[5] = frame_type;
    header[8..12].copy_from_slice(&(payload as u32).to_le_bytes());
    header[12..16].copy_from_slice(&partition.to_le_bytes());
    header[24..28].copy_from_slice(&sequence.to_le_bytes());
}

/// Write a `DATA_BATCH` payload's prefix, for a projection body of `body_len` bytes in chunk 0,
/// at the start of `out`.
pub(crate) fn write_data_batch_prefix(out: &mut [u8], dict_scope: u32, body_len: usize) {
    out[0] = BATCH_KIND_PROJECTION;
    out[1..5].copy_from_slice(&dict_scope.to_le_bytes());
    out[5..9].fill(0);
    out[9..13].copy_from_slice(&(body_len as u32).to_le_bytes());
}
