//! A WCS1 stream's frames read as row batches.

use std::collections::HashMap;

use super::ended_whole;
use crate::dictionary_frame::{apply_dictionary_payload, Dictionaries};
use crate::error::{WcolError, WcolResult};
use crate::wcs::{FRAME_DATA_BATCH, FRAME_DICTIONARY, FRAME_END, FRAME_SOURCE_END};
use crate::wcs_frame::{self, Carry};
use crate::wcs_projection::owned_batch_from_projection_body_with_dicts;
use crate::{DictEntries, OwnedWcolBatch};

/// The most a reader of row frames allocates decoding them, per byte of their payloads: a
/// row frame's one-byte integer becomes an `i64` and its present flag, nine bytes, and nothing
/// else takes more. A dictionary frame's entries take at most their payload while they join
/// their table, which grows past twice its entries by at most twice them
/// ([`RowBatchWcsIngress::dictionary_bytes`]).
pub const DECODED_PER_FRAME_BYTE: usize = 9;

/// Decode one WCS1 row-batch stream.
pub struct RowBatchWcsIngress {
    carry: Carry,
    stream_complete: bool,
    batches: Vec<OwnedWcolBatch>,
    /// The dictionaries of the scope each source's last rows were in, and of its next, whose
    /// frames come before its rows. A source's rows in another scope forget its last one's, as
    /// the sender does (`RowBatchWcsEgress::scope`): a decoded batch holds its own, so none is
    /// needed again.
    pub(super) dicts: Dictionaries,
    /// The scope of the last rows of each source, by its frames' partition: one, unless a task
    /// passed on several producers' frames ([`RowFrameForward`]), no two of a scope.
    scopes: HashMap<u32, u32>,
}

impl Default for RowBatchWcsIngress {
    fn default() -> Self {
        Self::new()
    }
}

impl RowBatchWcsIngress {
    pub fn new() -> Self {
        Self {
            carry: Carry::default(),
            stream_complete: false,
            batches: Vec::new(),
            dicts: HashMap::new(),
            scopes: HashMap::new(),
        }
    }

    pub fn stream_complete(&self) -> bool {
        self.stream_complete
    }

    /// Bytes copied from the input into the decoder's own buffer: frames an input's end cut.
    pub fn copied(&self) -> u64 {
        self.carry.copied()
    }

    pub fn take_batches(&mut self) -> Vec<OwnedWcolBatch> {
        std::mem::take(&mut self.batches)
    }

    /// The bytes of the dictionaries it keeps for the rows to come. Each table's room is at
    /// most twice them (`dictionary_frame`'s `reserve_doubling`), so a reader that holds room
    /// for twice them before the next frames arrive needs at most twice those frames' entries
    /// more as they join.
    pub fn dictionary_bytes(&self) -> usize {
        self.dicts.values().map(DictEntries::byte_len).sum()
    }

    /// Decode the frames `input` completes, each read where it lies in `input`.
    pub fn feed(&mut self, input: &[u8]) -> WcolResult<()> {
        let Self {
            carry,
            stream_complete,
            batches,
            dicts,
            scopes,
        } = self;
        wcs_frame::feed(carry, input, |header, payload| {
            if *stream_complete {
                return Err(WcolError::from("WCS frame after END"));
            }
            match header.frame_type {
                FRAME_DICTIONARY => apply_dictionary_payload(dicts, payload)?,
                FRAME_DATA_BATCH => {
                    let batch = owned_batch_from_projection_body_with_dicts(payload, dicts)?;
                    let scope = batch.dict_scope();
                    let last = scopes.insert(header.partition, scope);
                    if let Some(last) = last.filter(|last| *last != scope) {
                        dicts.retain(|of, _| of.scope != last);
                    }
                    batches.push(batch);
                }
                FRAME_SOURCE_END => {
                    if let Some(last) = scopes.remove(&header.partition) {
                        dicts.retain(|of, _| of.scope != last);
                    }
                }
                FRAME_END => *stream_complete = true,
                other => {
                    return Err(format!("wcs: a row stream with a frame of type {other}").into())
                }
            }
            Ok(())
        })
    }

    /// Whether the stream has ended whole: its END frame, and nothing cut after it. One cut
    /// short is what a lost producer looks like from here.
    pub fn finish_feed(&self) -> WcolResult<()> {
        ended_whole(self.stream_complete, &self.carry)
    }
}
