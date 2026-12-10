//! WCS1 `DATA_BATCH` egress / ingress for hash-partitioned row exchange.

use std::collections::{HashMap, VecDeque};

use crate::error::{WcolError, WcolResult};

use super::wcs_frame::{CompleteFrame, WcsIngress};
use super::wcs_projection::owned_batch_from_projection_body_with_dicts;
use crate::dictionary_frame::{
    apply_dictionary_payload, encode_one_dictionary_frame, rebase_dictionary_frame,
};
use crate::projection::{
    encode_projection_columns, max_rows_for_body_budget, projection_body_byte_len,
    projection_columns_for_range,
};
use crate::wcs;
use crate::wcs::{
    FRAME_DATA_BATCH, FRAME_DICTIONARY, FRAME_END, MAX_WCS_PAYLOAD, WCS_HEADER_BYTES,
};
use crate::{DictRef, DictionaryValues, OwnedWcolBatch, WcolColumn};

/// Work that has not been encoded yet. At most one frame is materialized.
enum Staged {
    Dictionary {
        dictionary: DictionaryValues,
        next_entry: usize,
        /// Index of `dictionary`'s first entry on the wire: non-zero for a sparse chunk.
        base: usize,
        partition: u32,
    },
    Rows {
        batch: OwnedWcolBatch,
        next_row: usize,
        partition: u32,
    },
    End {
        partition: u32,
    },
}

/// Encode row batches as a standalone WCS1 stream (sequence starts at 0 per stream).
/// Dictionary and row frames are encoded one at a time, after the previous frame drains, and
/// each is written out whole: a slot holds whole frames.
pub struct RowBatchWcsEgress {
    current: Option<Vec<u8>>,
    /// The longest frame payload: the frame, header included, fits a slot.
    payload: usize,
    staged: VecDeque<Staged>,
    next_sequence: u32,
    stream_ended: bool,
    /// `(dict_scope, column)` dictionaries already fully queued on this stream.
    sent_dict_entries: HashMap<(u32, u32), usize>,
    /// Rows of each `(dict_scope, column)` sent as plain values instead of its dictionary.
    plain_rows: HashMap<(u32, u32), usize>,
    /// Partition streams only: scan dictionary id -> partition-local id, per column of
    /// `sparse_scope`. Cleared when the scan moves to its next row group.
    sparse_ids: HashMap<u32, HashMap<u32, u32>>,
    sparse_scope: Option<u32>,
    /// Bytes copied from encoded frames into callers' buffers.
    copied: u64,
}

impl RowBatchWcsEgress {
    /// Frames of up to [`MAX_WCS_PAYLOAD`] bytes of payload.
    pub fn new() -> Self {
        Self::with_frame_bytes(WCS_HEADER_BYTES + MAX_WCS_PAYLOAD)
    }

    /// Frames of at most `frame_bytes`, header included, or the longest frame if shorter: a
    /// slot's bytes, so each slot holds whole frames.
    pub fn with_frame_bytes(frame_bytes: usize) -> Self {
        Self {
            current: None,
            payload: frame_bytes
                .saturating_sub(WCS_HEADER_BYTES)
                .min(MAX_WCS_PAYLOAD),
            staged: VecDeque::new(),
            next_sequence: 0,
            stream_ended: false,
            sent_dict_entries: HashMap::new(),
            plain_rows: HashMap::new(),
            sparse_ids: HashMap::new(),
            sparse_scope: None,
            copied: 0,
        }
    }
}

impl Default for RowBatchWcsEgress {
    fn default() -> Self {
        Self::new()
    }
}

impl RowBatchWcsEgress {
    /// Bytes [`Self::poll_write`] has copied out.
    pub fn copied(&self) -> u64 {
        self.copied
    }

    pub fn stream_ended(&self) -> bool {
        self.stream_ended
    }

    pub fn has_pending_output(&self) -> bool {
        self.current.is_some() || !self.staged.is_empty()
    }

    /// Bytes of the encoded frame not yet copied out.
    /// Later frames stay as cursors until this one drains.
    pub fn pending_bytes(&self) -> usize {
        self.current.as_ref().map_or(0, Vec::len)
    }

    /// One batch of a single (unpartitioned) stream. Each dictionary is sent whole, once,
    /// but only after the stream has sent as many of its rows as it has entries: until then
    /// those rows go as plain values. A filtered or limited stream (a late read-back keeps
    /// one row of a row group) never ships a dictionary it barely uses, and a full scan
    /// sends at most twice the bytes of the cheaper choice.
    pub fn push_batch(&mut self, mut batch: OwnedWcolBatch) -> WcolResult<()> {
        let partition = 0;
        if self.stream_ended {
            return Err(WcolError::from("WCS stream already ended"));
        }
        self.plain_until_dictionary_pays(&mut batch)?;
        let mut col_view = Vec::new();
        let view = batch.view_with(&mut col_view);
        for col in view.columns {
            if let WcolColumn::DictId {
                column, dictionary, ..
            } = col
            {
                self.enqueue_dictionary(view.dict_scope, *dictionary, *column, partition)?;
            }
        }
        self.staged.push_back(Staged::Rows {
            batch,
            next_row: 0,
            partition,
        });
        self.fill_current()?;
        Ok(())
    }

    /// Expand each dictionary column of `batch` that is not yet worth sending whole.
    fn plain_until_dictionary_pays(&mut self, batch: &mut OwnedWcolBatch) -> WcolResult<()> {
        let rows = batch.row_count();
        let scope = batch.dict_scope();
        let mut plain = Vec::new();
        let mut col_view = Vec::new();
        for col in batch.view_with(&mut col_view).columns {
            let WcolColumn::DictId {
                column, dictionary, ..
            } = col
            else {
                continue;
            };
            let key = (scope, *column);
            if self.sent_dict_entries.contains_key(&key) {
                continue;
            }
            let sent = self.plain_rows.entry(key).or_default();
            if *sent + rows < dictionary.entry_count() {
                *sent += rows;
                plain.push(*column);
            }
        }
        if !plain.is_empty() {
            batch.expand_dicts(&plain).map_err(WcolError::msg)?;
        }
        Ok(())
    }

    /// One hash partition's rows, stamped with `partition`.
    ///
    /// A partition holds about 1/N of the scan's rows, so it sends only the dictionary
    /// entries those rows reference, numbered locally and appended as chunks. Sending each
    /// scan dictionary whole to every reducer moved ~216 MB of URL dictionaries into each
    /// of 64 reducers on full hits (`COUNT(DISTINCT URL)`) and held one per active scan.
    pub fn push_batch_partition(
        &mut self,
        mut batch: OwnedWcolBatch,
        partition: u32,
    ) -> WcolResult<()> {
        if self.stream_ended {
            return Err(WcolError::from("WCS stream already ended"));
        }
        let scope = batch.dict_scope();
        if self.sparse_scope != Some(scope) {
            // Row groups arrive in order, once each: no later batch references this scope.
            self.sparse_ids.clear();
            self.sparse_scope = Some(scope);
        }
        // Frames carry only ids, so the staged batch keeps the scan's dictionary handle.
        let mut chunks = Vec::new();
        batch.remap_dict_ids(|column, ids, nulls, dict| -> WcolResult<()> {
            if dict.scope != scope || dict.column != column {
                return Err(WcolError::from(
                    "dictionary scope does not match the batch column",
                ));
            }
            let local = self.sparse_ids.entry(column).or_default();
            let base = local.len();
            let mut added = Vec::new();
            for (row, id) in ids.iter_mut().enumerate() {
                // A null row's id is never read; local 0 keeps it in range.
                if nulls.get(row).copied().unwrap_or(0) == 0 {
                    continue;
                }
                *id = *local.entry(*id).or_insert_with(|| {
                    added.push(*id);
                    (base + added.len() - 1) as u32
                });
            }
            // The receiver needs this column's dictionary installed even if every row is null.
            if local.is_empty() {
                if let Some(first) = ids.first().copied() {
                    local.insert(first, 0);
                    added.push(first);
                }
            }
            for (row, id) in ids.iter_mut().enumerate() {
                if nulls.get(row).copied().unwrap_or(0) == 0 {
                    *id = 0;
                }
            }
            if !added.is_empty() {
                let chunk = dict.subset(&added).map_err(WcolError::msg)?;
                chunks.push((chunk, base));
            }
            Ok(())
        })?;
        for (dictionary, base) in chunks {
            // Fail before queueing if the next entry cannot fit in one frame.
            encode_one_dictionary_frame(&dictionary, 0, self.payload)?;
            self.staged.push_back(Staged::Dictionary {
                dictionary,
                next_entry: 0,
                base,
                partition,
            });
        }
        self.staged.push_back(Staged::Rows {
            batch,
            next_row: 0,
            partition,
        });
        self.fill_current()
    }

    pub fn push_end_partition(&mut self, partition: u32) -> WcolResult<()> {
        self.enqueue_end(partition)
    }

    fn enqueue_dictionary(
        &mut self,
        view_scope: u32,
        dictionary: DictRef<'_>,
        column: u32,
        partition: u32,
    ) -> WcolResult<()> {
        let (scope, dictionary_column, count) = dictionary.id();
        if scope != view_scope || dictionary_column != column {
            return Err(WcolError::from(
                "dictionary scope does not match the batch column",
            ));
        }
        let key = (scope, column);
        let sent = self.sent_dict_entries.get(&key).copied().unwrap_or(0);
        if sent >= count {
            return Ok(());
        }
        let dictionary = dictionary.keep();
        // Fail before queueing if the next entry cannot fit in one frame.
        encode_one_dictionary_frame(&dictionary, sent, self.payload)?;
        self.staged.push_back(Staged::Dictionary {
            dictionary,
            next_entry: sent,
            base: 0,
            partition,
        });
        self.sent_dict_entries.insert(key, count);
        Ok(())
    }

    pub fn push_end(&mut self) -> WcolResult<()> {
        self.enqueue_end(0)
    }

    fn enqueue_end(&mut self, partition: u32) -> WcolResult<()> {
        if self.stream_ended {
            return Err(WcolError::from("WCS stream already ended"));
        }
        self.staged.push_back(Staged::End { partition });
        self.stream_ended = true;
        self.fill_current()?;
        Ok(())
    }

    fn fill_current(&mut self) -> WcolResult<()> {
        if self.current.is_some() {
            return Ok(());
        }
        loop {
            let Some(stage) = self.staged.pop_front() else {
                return Ok(());
            };
            match stage {
                Staged::End { partition } => {
                    self.current = Some(self.encode_end_frame(partition)?);
                    return Ok(());
                }
                Staged::Dictionary {
                    dictionary,
                    next_entry,
                    base,
                    partition,
                } => {
                    let encoded =
                        match encode_one_dictionary_frame(&dictionary, next_entry, self.payload) {
                            Ok(encoded) => encoded,
                            Err(err) => {
                                self.staged.push_front(Staged::Dictionary {
                                    dictionary,
                                    next_entry,
                                    base,
                                    partition,
                                });
                                return Err(err);
                            }
                        };
                    let Some((mut payload, next)) = encoded else {
                        continue;
                    };
                    if base > 0 {
                        rebase_dictionary_frame(&mut payload, base)?;
                    }
                    if payload.len() > self.payload {
                        return Err(WcolError::msg(format!(
                            "wcs: dictionary_chunk_too_large (encoded={} max={})",
                            payload.len(),
                            self.payload
                        )));
                    }
                    if next < dictionary.entry_count() {
                        self.staged.push_front(Staged::Dictionary {
                            dictionary,
                            next_entry: next,
                            base,
                            partition,
                        });
                    }
                    self.current =
                        Some(self.encode_payload_frame(FRAME_DICTIONARY, partition, &payload)?);
                    return Ok(());
                }
                Staged::Rows {
                    batch,
                    next_row,
                    partition,
                } => {
                    if batch.row_count() == 0 && next_row == 0 {
                        let frame = encode_empty_row_frame(
                            &batch,
                            self.next_sequence,
                            partition,
                            self.payload,
                        )?;
                        self.next_sequence = self.next_sequence.wrapping_add(1);
                        self.current = Some(frame);
                        return Ok(());
                    }
                    if next_row >= batch.row_count() {
                        continue;
                    }
                    let sequence = self.next_sequence;
                    let (frame, next) =
                        match encode_row_frame(&batch, next_row, sequence, partition, self.payload)
                        {
                            Ok(encoded) => encoded,
                            Err(err) => {
                                self.staged.push_front(Staged::Rows {
                                    batch,
                                    next_row,
                                    partition,
                                });
                                return Err(err);
                            }
                        };
                    self.next_sequence = self.next_sequence.wrapping_add(1);
                    if next < batch.row_count() {
                        self.staged.push_front(Staged::Rows {
                            batch,
                            next_row: next,
                            partition,
                        });
                    }
                    self.current = Some(frame);
                    return Ok(());
                }
            }
        }
    }

    /// A whole-payload frame (dictionary or partial) stamped with its partition.
    fn encode_payload_frame(
        &mut self,
        frame_type: u8,
        partition: u32,
        payload: &[u8],
    ) -> WcolResult<Vec<u8>> {
        let mut scratch = vec![0u8; WCS_HEADER_BYTES + payload.len()];
        let n = wcs::encode_frame(frame_type, self.next_sequence, payload, &mut scratch)
            .ok_or("WCS frame too large")?;
        self.next_sequence = self.next_sequence.wrapping_add(1);
        scratch.truncate(n);
        scratch[12..16].copy_from_slice(&partition.to_le_bytes());
        Ok(scratch)
    }

    fn encode_end_frame(&mut self, partition: u32) -> WcolResult<Vec<u8>> {
        let mut scratch = vec![0u8; WCS_HEADER_BYTES];
        let n = wcs::encode_frame(FRAME_END, self.next_sequence, &[], &mut scratch)
            .ok_or("end frame encode failed")?;
        self.next_sequence = self.next_sequence.wrapping_add(1);
        scratch.truncate(n);
        scratch[12..16].copy_from_slice(&partition.to_le_bytes());
        Ok(scratch)
    }

    /// Write the next frame into `output` whole: its bytes, or 0 if none waits or it does not
    /// fit, when it goes in the next slot.
    pub fn poll_write(&mut self, output: &mut [u8]) -> WcolResult<usize> {
        self.fill_current()?;
        let Some(frame) = self.current.as_ref() else {
            return Ok(0);
        };
        let Some(dst) = output.get_mut(..frame.len()) else {
            return Ok(0);
        };
        dst.copy_from_slice(frame);
        let n = frame.len();
        self.copied += n as u64;
        self.current = None;
        Ok(n)
    }

    pub fn drain_to_vec(&mut self) -> WcolResult<Vec<u8>> {
        let mut out = Vec::new();
        loop {
            self.fill_current()?;
            let Some(frame) = self.current.take() else {
                return Ok(out);
            };
            out.extend_from_slice(&frame);
        }
    }
}

fn encode_empty_row_frame(
    batch: &OwnedWcolBatch,
    sequence: u32,
    partition: u32,
    max_payload: usize,
) -> WcolResult<Vec<u8>> {
    let mut col_view = Vec::new();
    let view = batch.view_with(&mut col_view);
    let columns = projection_columns_for_range(view, 0, 0)?;
    let body = encode_projection_columns(&columns)?;
    let payload_len = 13 + body.len();
    if payload_len > max_payload {
        return Err(WcolError::msg(format!(
            "wcs: row_frame_exceeds_payload (rows=0 encoded={payload_len} max={max_payload})"
        )));
    }
    let mut scratch = vec![0u8; WCS_HEADER_BYTES + payload_len];
    let n = wcs::encode_data_batch_projection(sequence, view.dict_scope, 0, &body, &mut scratch)
        .ok_or("data batch frame too large")?;
    scratch.truncate(n);
    scratch[12..16].copy_from_slice(&partition.to_le_bytes());
    Ok(scratch)
}

fn encode_row_frame(
    batch: &OwnedWcolBatch,
    start: usize,
    sequence: u32,
    partition: u32,
    max_payload: usize,
) -> WcolResult<(Vec<u8>, usize)> {
    let mut col_view = Vec::new();
    let view = batch.view_with(&mut col_view);
    let rows = row_span(view, start, max_payload)?;
    let end = start + rows;
    let columns = projection_columns_for_range(view, start, end)?;
    let body = encode_projection_columns(&columns)?;
    let payload_len = 13 + body.len();
    if payload_len > max_payload {
        if rows == 1 {
            return Err(WcolError::fatal(format!(
                "wcs: single_row_too_large (dict_scope={} rows=1 encoded={payload_len} max={max_payload})",
                view.dict_scope
            )));
        }
        return Err(WcolError::msg(format!(
            "wcs: row_frame_exceeds_payload (rows={rows} encoded={payload_len} max={max_payload})"
        )));
    }
    let mut scratch = vec![0u8; WCS_HEADER_BYTES + payload_len];
    let n = wcs::encode_data_batch_projection(sequence, view.dict_scope, 0, &body, &mut scratch)
        .ok_or("data batch frame too large")?;
    scratch.truncate(n);
    scratch[12..16].copy_from_slice(&partition.to_le_bytes());
    Ok((scratch, end))
}

fn row_span(view: crate::WcolBatch<'_>, start: usize, max_payload: usize) -> WcolResult<usize> {
    let budget = max_payload.saturating_sub(13);
    match max_rows_for_body_budget(view, start, budget) {
        Ok(rows) if rows > 0 => Ok(rows),
        Ok(_) => Err(WcolError::from("projection row range produced no rows")),
        // Decided from the row itself, not the error text: one row that cannot fit any
        // frame fails the same way on every retry.
        Err(err) if start < view.row_count && single_row_body_len(view, start)? > budget => {
            Err(WcolError::fatal(format!(
                "wcs: single_row_too_large (dict_scope={} rows=1 max={max_payload}): {err}",
                view.dict_scope
            )))
        }
        Err(err) => Err(err),
    }
}

fn single_row_body_len(view: crate::WcolBatch<'_>, row: usize) -> WcolResult<usize> {
    projection_body_byte_len(&projection_columns_for_range(view, row, row + 1)?)
}

/// Decode one WCS1 row-batch stream.
pub struct RowBatchWcsIngress {
    ingress: WcsIngress,
    stream_complete: bool,
    pub rows_received: u64,
    pub batches_received: u64,
    batches: Vec<OwnedWcolBatch>,
    dicts: HashMap<(u32, u32), DictionaryValues>,
}

impl Default for RowBatchWcsIngress {
    fn default() -> Self {
        Self::new()
    }
}

impl RowBatchWcsIngress {
    pub fn new() -> Self {
        Self {
            ingress: WcsIngress::new(),
            stream_complete: false,
            rows_received: 0,
            batches_received: 0,
            batches: Vec::new(),
            dicts: HashMap::new(),
        }
    }

    pub fn stream_complete(&self) -> bool {
        self.stream_complete
    }

    /// Bytes copied from the input into the decoder's own buffers.
    pub fn copied(&self) -> u64 {
        self.ingress.copied()
    }

    pub fn take_batches(&mut self) -> Vec<OwnedWcolBatch> {
        std::mem::take(&mut self.batches)
    }

    pub fn feed(&mut self, input: &[u8]) -> WcolResult<usize> {
        if self.stream_complete {
            return Err(WcolError::from("WCS stream already complete"));
        }
        let (consumed, frames) = self.ingress.feed(input)?;
        for frame in frames {
            self.handle_frame(frame)?;
        }
        Ok(consumed)
    }

    pub fn finish_feed(&mut self) -> WcolResult<()> {
        if !self.stream_complete {
            return Err(WcolError::from("WCS stream ended without END frame"));
        }
        Ok(())
    }

    fn handle_frame(&mut self, frame: CompleteFrame) -> WcolResult<()> {
        match frame.frame_type {
            FRAME_DICTIONARY => {
                apply_dictionary_payload(&mut self.dicts, &frame.payload)?;
            }
            FRAME_DATA_BATCH => {
                let batch =
                    owned_batch_from_projection_body_with_dicts(&frame.payload, &self.dicts)?;
                self.rows_received += batch.row_count() as u64;
                self.batches_received += 1;
                self.batches.push(batch);
            }
            FRAME_END => {
                self.stream_complete = true;
            }
            _ => {}
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
