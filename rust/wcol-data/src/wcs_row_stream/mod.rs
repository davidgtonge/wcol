//! WCS1 `DATA_BATCH` egress / ingress for hash-partitioned row exchange.

use std::collections::{HashMap, VecDeque};
use std::mem;
use std::ops::Range;

use crate::batch::emptied_views;
use crate::error::{ErrorClass, WcolError, WcolResult};

use super::wcs_projection::owned_batch_from_projection_body_with_dicts;
use crate::dictionary_frame::{apply_dictionary_payload, dictionary_chunk, write_dictionary_chunk};
use crate::projection::{
    max_rows_for_body_budget, projection_body_byte_len, write_projection, FrameSizes,
};
use crate::wcs;
use crate::wcs::{
    DATA_BATCH_PREFIX, FRAME_DATA_BATCH, FRAME_DICTIONARY, FRAME_END, FRAME_SOURCE_END,
    MAX_WCS_PAYLOAD, WCS_HEADER_BYTES,
};
use crate::wcs_frame::{self, Carry, Header};
use crate::{DictRef, DictionaryValues, OwnedWcolBatch, WcolBatch, WcolColumn};

mod forward;
pub use forward::RowFrameForward;

/// Work that has not been written yet, in frame order.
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
    /// Whole frames another stream's reader passed on ([`RowFrameForward`]).
    Frames {
        wire: Vec<u8>,
        /// Where the next one starts.
        at: usize,
    },
    End {
        partition: u32,
    },
}

/// The next frame laid out, not yet written: its payload's length, and the row or entry its
/// staged work, or the byte its passed-on frames, stand at after it.
#[derive(Clone, Copy)]
struct Next {
    payload: usize,
    end: usize,
}

impl Next {
    fn bytes(self) -> usize {
        WCS_HEADER_BYTES + self.payload
    }
}

/// Encode row batches as a standalone WCS1 stream (sequence starts at 0 per stream).
/// Each frame is laid out from the front of the staged work, then encoded straight into the
/// slot it goes in, whole: a slot holds whole frames, and nothing is encoded ahead of one.
pub struct RowBatchWcsEgress {
    /// The front of `staged` laid out, once asked for. Only writing it changes the front.
    next: Option<Next>,
    /// The longest frame payload: the frame, header included, fits a slot.
    payload: usize,
    staged: VecDeque<Staged>,
    next_sequence: u32,
    stream_ended: bool,
    /// The dictionary scope of the batch pushed last. What follows is that scope's, by
    /// column: a batch in another scope forgets it, as the receiver forgets the dictionaries
    /// of a scope once rows in another arrive (`RowBatchWcsIngress::dicts`).
    scope: Option<u32>,
    /// Entries of each column's dictionary already queued.
    sent_dict_entries: HashMap<u32, usize>,
    /// Rows of each column sent as plain values instead of its dictionary.
    plain_rows: HashMap<u32, usize>,
    /// Partition streams only: scan dictionary id -> partition-local id, per column.
    sparse_ids: HashMap<u32, HashMap<u32, u32>>,
    /// Room for a batch's column views, each frame's layout and write building them there.
    /// A view borrows a batch the egress owns, so only the room is kept, empty.
    views: Vec<WcolColumn<'static>>,
    /// Room for sizing a frame's rows, a few bytes a column.
    sizes: FrameSizes,
    /// Room for the columns of a batch sent as plain values ([`Self::push_batch`]).
    plain: Vec<u32>,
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
            next: None,
            payload: frame_bytes
                .saturating_sub(WCS_HEADER_BYTES)
                .min(MAX_WCS_PAYLOAD),
            staged: VecDeque::new(),
            next_sequence: 0,
            stream_ended: false,
            scope: None,
            sent_dict_entries: HashMap::new(),
            plain_rows: HashMap::new(),
            sparse_ids: HashMap::new(),
            views: Vec::new(),
            sizes: FrameSizes::default(),
            plain: Vec::new(),
        }
    }
}

impl Default for RowBatchWcsEgress {
    fn default() -> Self {
        Self::new()
    }
}

impl RowBatchWcsEgress {
    pub fn has_pending_output(&self) -> bool {
        !self.staged.is_empty()
    }

    /// Whether its end was pushed: nothing follows what is pending.
    pub fn ended(&self) -> bool {
        self.stream_ended
    }

    /// One batch of a single (unpartitioned) stream. Each dictionary is sent whole, once a
    /// run of its scope, but only after the run has sent as many of its rows as it has
    /// entries: until then those rows go as plain values. A filtered or limited stream (a late
    /// read-back keeps one row of a row group) never ships a dictionary it barely uses, and a
    /// full scan sends at most twice the bytes of the cheaper choice.
    pub fn push_batch(&mut self, mut batch: OwnedWcolBatch) -> WcolResult<()> {
        let partition = 0;
        if self.stream_ended {
            return Err(WcolError::from("WCS stream already ended"));
        }
        self.enter(batch.dict_scope());
        self.plain_until_dictionary_pays(&mut batch)?;
        let mut columns = mem::take(&mut self.views);
        let view = batch.view_with(&mut columns);
        for col in view.columns {
            if let WcolColumn::DictId {
                column, dictionary, ..
            } = col
            {
                self.enqueue_dictionary(view.dict_scope, *dictionary, *column, partition)?;
            }
        }
        self.views = emptied_views(columns);
        self.staged.push_back(Staged::Rows {
            batch,
            next_row: 0,
            partition,
        });
        self.lay_out_next()
    }

    /// Frames `RowFrameForward` passed on, to go as they are but for their sequence.
    pub fn push_frames(&mut self, wire: Vec<u8>) -> WcolResult<()> {
        if self.stream_ended {
            return Err(WcolError::from("WCS stream already ended"));
        }
        if !wire.is_empty() {
            self.staged.push_back(Staged::Frames { wire, at: 0 });
        }
        self.lay_out_next()
    }

    /// Make `scope` the stream's. A scan's row groups come once each, in order, so a scope
    /// it leaves is finished. Rows a finaliser forwards interleave their producers' scopes,
    /// so one can return: it starts over, its dictionary sent again once it pays.
    fn enter(&mut self, scope: u32) {
        if self.scope != Some(scope) {
            self.scope = Some(scope);
            self.sent_dict_entries.clear();
            self.plain_rows.clear();
            self.sparse_ids.clear();
        }
    }

    /// Expand each dictionary column of `batch` that is not yet worth sending whole.
    fn plain_until_dictionary_pays(&mut self, batch: &mut OwnedWcolBatch) -> WcolResult<()> {
        let rows = batch.row_count();
        self.plain.clear();
        let mut columns = mem::take(&mut self.views);
        for col in batch.view_with(&mut columns).columns {
            let WcolColumn::DictId {
                column, dictionary, ..
            } = col
            else {
                continue;
            };
            if self.sent_dict_entries.contains_key(column) {
                continue;
            }
            let sent = self.plain_rows.entry(*column).or_default();
            if *sent + rows < dictionary.entry_count() {
                *sent += rows;
                self.plain.push(*column);
            }
        }
        self.views = emptied_views(columns);
        if !self.plain.is_empty() {
            batch.expand_dicts(&self.plain).map_err(WcolError::from)?;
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
        self.enter(scope);
        // Frames carry only ids, so the staged batch keeps the scan's dictionary handle.
        let mut chunks = Vec::new();
        batch.remap_dict_ids(|column, ids, nulls, dict| -> WcolResult<()> {
            if dict.scope != scope || dict.column != column {
                return Err(WcolError::from(
                    "dictionary scope does not match the batch column",
                ));
            }
            // The receiver decodes ids against the column's dictionary, so its first rows of
            // the scope bring one, even with no entries.
            let first = !self.sparse_ids.contains_key(&column);
            let local = self.sparse_ids.entry(column).or_default();
            let base = local.len();
            let mut added = Vec::new();
            for (row, id) in ids.iter_mut().enumerate() {
                // A null row's id is never read: it goes as 0, in range or not.
                if nulls.get(row).copied().unwrap_or(0) == 0 {
                    continue;
                }
                *id = *local.entry(*id).or_insert_with(|| {
                    added.push(*id);
                    (base + added.len() - 1) as u32
                });
            }
            for (row, id) in ids.iter_mut().enumerate() {
                if nulls.get(row).copied().unwrap_or(0) == 0 {
                    *id = 0;
                }
            }
            if first || !added.is_empty() {
                let chunk = dict.subset(&added).map_err(WcolError::from)?;
                chunks.push((chunk, base));
            }
            Ok(())
        })?;
        for (dictionary, base) in chunks {
            // Fail before queueing if the next entry cannot fit in one frame.
            dictionary_chunk(&dictionary, 0, self.payload)?;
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
        self.lay_out_next()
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
        // A dictionary not yet sent goes even with no entries: the receiver decodes ids
        // against it.
        let sent = match self.sent_dict_entries.get(&column) {
            Some(&sent) if sent >= count => return Ok(()),
            Some(&sent) => sent,
            None => 0,
        };
        let dictionary = dictionary.keep();
        // Fail before queueing if the next entry cannot fit in one frame.
        dictionary_chunk(&dictionary, sent, self.payload)?;
        self.staged.push_back(Staged::Dictionary {
            dictionary,
            next_entry: sent,
            base: 0,
            partition,
        });
        self.sent_dict_entries.insert(column, count);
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
        self.lay_out_next()
    }

    /// Lay out the next frame now, so that work no frame can carry fails where it is pushed.
    fn lay_out_next(&mut self) -> WcolResult<()> {
        self.next().map(drop)
    }

    /// The next frame, laid out from the front of `staged`; `None` when nothing waits. Staged
    /// work is at least one frame, and leaves `staged` with its last ([`Self::write`]).
    fn next(&mut self) -> WcolResult<Option<Next>> {
        if self.next.is_none() {
            let Some(stage) = self.staged.front() else {
                return Ok(None);
            };
            self.next = Some(match stage {
                Staged::End { .. } => Next { payload: 0, end: 0 },
                Staged::Frames { wire, at } => {
                    let header = passed_on(&wire[*at..])?;
                    if header.payload > self.payload {
                        return Err(WcolError::from("a passed-on frame larger than its slot"));
                    }
                    Next {
                        payload: header.payload,
                        end: at + header.whole(),
                    }
                }
                Staged::Dictionary {
                    dictionary,
                    next_entry,
                    ..
                } => {
                    let chunk = dictionary_chunk(dictionary, *next_entry, self.payload)?;
                    Next {
                        payload: chunk.bytes,
                        end: chunk.entries.end,
                    }
                }
                Staged::Rows {
                    batch, next_row, ..
                } => lay_out_rows(
                    batch,
                    *next_row,
                    self.payload,
                    &mut self.views,
                    &mut self.sizes,
                )?,
            });
        }
        Ok(self.next)
    }

    /// Write `next`, the front of `staged` laid out, into `out`, exactly its bytes long, and
    /// move the front past it.
    fn write(&mut self, next: Next, out: &mut [u8]) -> WcolResult<()> {
        let (header, payload) = out.split_at_mut(WCS_HEADER_BYTES);
        let (frame_type, partition, done) = match self.staged.front_mut() {
            None => return Err(WcolError::from("no staged work to write")),
            Some(Staged::End { partition }) => (FRAME_END, *partition, true),
            Some(Staged::Frames { wire, at }) => {
                let passed = passed_on(&wire[*at..])?;
                payload.copy_from_slice(&wire[*at + WCS_HEADER_BYTES..next.end]);
                *at = next.end;
                (passed.frame_type, passed.partition, next.end == wire.len())
            }
            Some(Staged::Dictionary {
                dictionary,
                next_entry,
                base,
                partition,
            }) => {
                write_dictionary_chunk(dictionary, *next_entry..next.end, *base, payload)?;
                *next_entry = next.end;
                let done = next.end == dictionary.entry_count();
                (FRAME_DICTIONARY, *partition, done)
            }
            Some(Staged::Rows {
                batch,
                next_row,
                partition,
            }) => {
                write_rows(batch, *next_row..next.end, payload, &mut self.views)?;
                *next_row = next.end;
                (FRAME_DATA_BATCH, *partition, next.end >= batch.row_count())
            }
        };
        wcs::write_header(
            header,
            frame_type,
            self.next_sequence,
            partition,
            next.payload,
        );
        self.next_sequence = self.next_sequence.wrapping_add(1);
        self.next = None;
        if done {
            self.staged.pop_front();
        }
        Ok(())
    }

    /// Write the next frame into `output` whole: its bytes, or 0 if none waits or it does not
    /// fit, when it goes in the next slot.
    pub fn poll_write(&mut self, output: &mut [u8]) -> WcolResult<usize> {
        let Some(next) = self.next()? else {
            return Ok(0);
        };
        let Some(out) = output.get_mut(..next.bytes()) else {
            return Ok(0);
        };
        self.write(next, out)?;
        Ok(next.bytes())
    }

    pub fn drain_to_vec(&mut self) -> WcolResult<Vec<u8>> {
        let mut wire = Vec::new();
        while let Some(next) = self.next()? {
            let at = wire.len();
            wire.resize(at + next.bytes(), 0);
            self.write(next, &mut wire[at..])?;
        }
        Ok(wire)
    }
}

/// The header of the frame that starts `wire`.
fn passed_on(wire: &[u8]) -> WcolResult<Header> {
    let header = wire.first_chunk().map(wcs_frame::read_header);
    match header {
        Some(Ok(header)) if wire.len() >= header.whole() => Ok(header),
        _ => Err(WcolError::from("passed-on row frames that are not whole")),
    }
}

/// The `DATA_BATCH` frame of `batch`'s rows from `start`: as many as fit `max_payload`. An
/// empty batch is one frame of no rows, which still carries its columns.
fn lay_out_rows(
    batch: &OwnedWcolBatch,
    start: usize,
    max_payload: usize,
    views: &mut Vec<WcolColumn<'static>>,
    sizes: &mut FrameSizes,
) -> WcolResult<Next> {
    let mut columns = mem::take(views);
    let view = batch.view_with(&mut columns);
    let (rows, body) = match view.row_count {
        0 => (0, projection_body_byte_len(view, 0..0)?),
        _ => row_span(view, start, max_payload, sizes)?,
    };
    *views = emptied_views(columns);
    let payload = DATA_BATCH_PREFIX + body;
    if payload > max_payload {
        return Err(WcolError::from(format!(
            "wcs: row_frame_exceeds_payload (rows={rows} encoded={payload} max={max_payload})"
        )));
    }
    Ok(Next {
        payload,
        end: start + rows,
    })
}

/// Write `batch`'s `rows` as the `DATA_BATCH` payload `lay_out_rows` sized, filling `payload`.
fn write_rows(
    batch: &OwnedWcolBatch,
    rows: Range<usize>,
    payload: &mut [u8],
    views: &mut Vec<WcolColumn<'static>>,
) -> WcolResult<()> {
    let mut columns = mem::take(views);
    let view = batch.view_with(&mut columns);
    let (prefix, body) = payload.split_at_mut(DATA_BATCH_PREFIX);
    wcs::write_data_batch_prefix(prefix, view.dict_scope, body.len());
    let written = write_projection(view, rows, body)?;
    debug_assert_eq!(written, body.len());
    *views = emptied_views(columns);
    Ok(())
}

/// The most rows from `start` whose frame fits `max_payload`, and their projection body's length.
fn row_span(
    view: WcolBatch<'_>,
    start: usize,
    max_payload: usize,
    sizes: &mut FrameSizes,
) -> WcolResult<(usize, usize)> {
    let budget = max_payload.saturating_sub(DATA_BATCH_PREFIX);
    match max_rows_for_body_budget(view, start, budget, sizes) {
        Ok((rows, body)) if rows > 0 => Ok((rows, body)),
        Ok(_) => Err(WcolError::from("projection row range produced no rows")),
        // Decided from the row itself, not the error text: one row that cannot fit any
        // frame fails the same way on every retry.
        Err(err) if start < view.row_count => match single_row_body_len(view, start)? {
            // A row no frame holds is WCOL's limit on valid data.
            row if row > budget => Err(WcolError::new(
                ErrorClass::Refused,
                format!(
                    "a row takes {row} bytes, more than the {budget} WCOL can send in one frame"
                ),
            )),
            _ => Err(err),
        },
        Err(err) => Err(err),
    }
}

fn single_row_body_len(view: WcolBatch<'_>, row: usize) -> WcolResult<usize> {
    projection_body_byte_len(view, row..row + 1)
}

/// Decode one WCS1 row-batch stream.
/// The most a reader of row frames allocates decoding them, per byte of their payloads: a
/// row frame's one-byte integer becomes an `i64` and its present flag, nine bytes, and nothing
/// else takes more. A dictionary frame's entries take at most their payload while they join
/// their table, which grows past twice its entries by at most twice them
/// ([`RowBatchWcsIngress::dictionary_bytes`]).
pub const DECODED_PER_FRAME_BYTE: usize = 9;

pub struct RowBatchWcsIngress {
    carry: Carry,
    stream_complete: bool,
    pub rows_received: u64,
    pub batches_received: u64,
    batches: Vec<OwnedWcolBatch>,
    /// The dictionaries of the scope each source's last rows were in, and of its next, whose
    /// frames come before its rows. A source's rows in another scope forget its last one's, as
    /// the sender does (`RowBatchWcsEgress::scope`): a decoded batch holds its own, so none is
    /// needed again.
    dicts: HashMap<(u32, u32), DictionaryValues>,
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
            rows_received: 0,
            batches_received: 0,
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
    /// most twice them ([`merge_dictionary_chunk`](crate::dictionary_frame::merge_dictionary_chunk)),
    /// so a reader that holds room for twice them before the next frames arrive needs at most
    /// twice those frames' entries more as they join.
    pub fn dictionary_bytes(&self) -> usize {
        self.dicts
            .values()
            .map(|dictionary| dictionary.entries.byte_len())
            .sum()
    }

    /// Decode the frames `input` completes, each read where it lies in `input`.
    pub fn feed(&mut self, input: &[u8]) -> WcolResult<()> {
        let Self {
            carry,
            stream_complete,
            rows_received,
            batches_received,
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
                        dicts.retain(|&(scope, _), _| scope != last);
                    }
                    *rows_received += batch.row_count() as u64;
                    *batches_received += 1;
                    batches.push(batch);
                }
                FRAME_SOURCE_END => {
                    if let Some(last) = scopes.remove(&header.partition) {
                        dicts.retain(|&(scope, _), _| scope != last);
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
