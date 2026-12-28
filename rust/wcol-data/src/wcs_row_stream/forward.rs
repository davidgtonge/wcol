//! Row frames passed on as they came: what a task does with a producer's rows when it changes
//! none of them.

use crate::error::{WcolError, WcolResult};
use crate::wcs::{
    write_header, FRAME_DATA_BATCH, FRAME_DICTIONARY, FRAME_END, FRAME_SOURCE_END, WCS_HEADER_BYTES,
};
use crate::wcs_frame::{self, Carry, Header};

use super::ended_whole;

/// One producer's row stream, its frames passed on in a stream it shares with others: each
/// carries its producer (its source), whose dictionaries the reader keeps apart, and a scope no
/// other producer's has. Its producer passes on no other's: only a graph's root does.
#[derive(Default)]
pub struct RowFrameForward {
    carry: Carry,
    ended: bool,
    /// The scope its last frame arrived in, and the one it left in.
    scope: Option<(u32, u32)>,
    /// Bytes of that scope's dictionaries so far.
    coming: usize,
    /// Bytes of the dictionaries the reader keeps: also those of the scope before, until rows
    /// arrive in this one.
    kept: usize,
}

impl RowFrameForward {
    /// Append the frames `input` completes to `out`, as `source`'s. A scope that starts takes
    /// `next_scope`, which the streams it shares its output with count together.
    pub fn feed(
        &mut self,
        input: &[u8],
        source: u32,
        next_scope: &mut u32,
        out: &mut Vec<u8>,
    ) -> WcolResult<()> {
        let Self {
            carry,
            ended,
            scope,
            coming,
            kept,
        } = self;
        wcs_frame::feed(carry, input, |header, payload| {
            if *ended {
                return Err(WcolError::from("WCS frame after END"));
            }
            let start = out.len();
            let mut pass = |frame_type| {
                out.resize(start + WCS_HEADER_BYTES, 0);
                let header = Header {
                    frame_type,
                    partition: source,
                    ..header
                };
                write_header(&mut out[start..], 0, header);
                out.extend_from_slice(payload);
            };
            let scope_at = match header.frame_type {
                FRAME_DICTIONARY => 0,
                // After the batch's kind.
                FRAME_DATA_BATCH => 1,
                FRAME_END => {
                    *ended = true;
                    if *kept > 0 {
                        pass(FRAME_SOURCE_END);
                    }
                    return Ok(());
                }
                other => {
                    return Err(format!("wcs: a row stream with a frame of type {other}").into())
                }
            };
            let arrived = payload
                .get(scope_at..)
                .and_then(<[u8]>::first_chunk)
                .map(|scope| u32::from_le_bytes(*scope))
                .ok_or("wcs: a row frame cut short")?;
            let left = match *scope {
                Some((from, left)) if from == arrived => left,
                _ => {
                    let left = *next_scope;
                    *next_scope = left.checked_add(1).ok_or("more scopes than a u32 holds")?;
                    (*scope, *coming) = (Some((arrived, left)), 0);
                    left
                }
            };
            match header.frame_type {
                FRAME_DICTIONARY => {
                    *coming += payload.len();
                    *kept += payload.len();
                }
                _ => *kept = *coming,
            }
            pass(header.frame_type);
            let at = start + WCS_HEADER_BYTES + scope_at;
            out[at..at + 4].copy_from_slice(&left.to_le_bytes());
            Ok(())
        })
    }

    /// Bytes of the dictionaries its frames have the reader keep for rows to come, counted as
    /// [`RowBatchWcsIngress::dictionary_bytes`](super::RowBatchWcsIngress::dictionary_bytes) does.
    pub fn dictionary_bytes(&self) -> usize {
        self.kept
    }

    /// Bytes copied from the input to complete frames its end cut.
    pub fn copied(&self) -> u64 {
        self.carry.copied()
    }

    /// Whether the stream has ended whole.
    pub fn finish_feed(&self) -> WcolResult<()> {
        ended_whole(self.ended, &self.carry)
    }
}
