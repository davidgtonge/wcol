//! Row batches written as a WCS1 stream's frames.

use std::collections::{HashMap, VecDeque};
use std::mem;
use std::ops::Range;

use crate::batch::emptied_views;
use crate::dictionary_frame::{
    chunks_hold, dictionary_chunk, write_dictionary_chunk, ScopedColumn,
};
use crate::error::{ErrorClass, WcolError, WcolResult};
use crate::projection::{
    max_rows_for_body_budget, projection_body_byte_len, write_projection, FrameSizes,
};
use crate::wcs::{
    self, DATA_BATCH_PREFIX, FRAME_DATA_BATCH, FRAME_DICTIONARY, FRAME_END, WCS_HEADER_BYTES,
    WCS_MAX_PAYLOAD,
};
use crate::wcs_frame::{self, Header};
use crate::{DictEntries, OwnedWcolBatch, WcolBatch, WcolColumn};

/// Work that has not been written yet, in frame order.
enum Staged {
    Dictionary(StagedDictionary),
    Rows {
        rows: StreamRows,
        next_row: usize,
    },
    /// Whole frames another stream's reader passed on ([`RowFrameForward`]).
    Frames {
        wire: Vec<u8>,
        /// Where the next one starts.
        at: usize,
    },
    End,
}

/// A column's dictionary entries to write into frames.
struct StagedDictionary {
    of: ScopedColumn,
    dictionary: DictEntries,
    /// The first of `dictionary` still to write: the receiver has those before it.
    next_entry: usize,
    /// Index of `dictionary`'s first entry on the wire: non-zero for a sparse chunk.
    base: usize,
}

/// Rows to write into frames, and nothing else: their dictionary ids are the ones their stream
/// gave the entries it sends, which need not be their places in the batch's own dictionaries.
struct StreamRows(OwnedWcolBatch);

/// How a row stream sends its dictionaries, fixed when it opens.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SendDictionaries {
    /// Whole, once a run of its scope, but only after the run has sent as many of its rows as
    /// it has entries: until then those rows go as plain values. A filtered or limited stream
    /// (a late read-back keeps one row of a row group) never ships a dictionary it barely uses,
    /// and a full scan sends at most twice the bytes of the cheaper choice. One with an entry no
    /// frame holds is not sent: its rows go as plain values, and only one that has that entry is
    /// refused.
    Whole,
    /// Only the entries its rows reference, appended as chunks. A partition holds about 1/N of
    /// the scan's rows: sending each scan dictionary whole to every reducer moved ~216 MB of URL
    /// dictionaries into each of 64 reducers on full hits (`COUNT(DISTINCT URL)`) and held one
    /// per active scan.
    Referenced,
}

/// What a stream has sent, by [`SendDictionaries`], of each column's dictionary in the scope of
/// the batch pushed last.
#[derive(Debug, PartialEq)]
pub(super) enum SentDictionaries {
    Whole(HashMap<u32, Sent>),
    /// The scan dictionary's ids by the id each has on the stream.
    Referenced(HashMap<u32, HashMap<u32, u32>>),
}

/// What a stream that sends its dictionaries whole has sent of a column.
#[derive(Debug, PartialEq)]
pub(super) enum Sent {
    /// So many rows, as plain values.
    PlainRows(usize),
    /// So many of its dictionary's entries.
    Entries(usize),
    /// What came before an entry no frame holds: every row from there goes as plain values.
    NoMoreEntries,
}

impl SentDictionaries {
    /// Forget the scope the stream leaves.
    fn clear(&mut self) {
        match self {
            Self::Whole(columns) => columns.clear(),
            Self::Referenced(columns) => columns.clear(),
        }
    }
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
    /// The partition its frames are stamped with.
    partition: u32,
    stream_ended: bool,
    /// The dictionary scope of the batch pushed last. What follows is that scope's, by
    /// column: a batch in another scope forgets it, as the receiver forgets the dictionaries
    /// of a scope once rows in another arrive (`RowBatchWcsIngress::dicts`).
    pub(super) scope: Option<u32>,
    pub(super) dictionaries: SentDictionaries,
    /// Room for a batch's column views, each frame's layout and write building them there.
    /// A view borrows a batch the egress owns, so only the room is kept, empty.
    pub(super) views: Vec<WcolColumn<'static>>,
    /// Room for sizing a frame's rows, a few bytes a column.
    sizes: FrameSizes,
}

impl RowBatchWcsEgress {
    /// Frames of up to [`WCS_MAX_PAYLOAD`] bytes of payload.
    pub fn new() -> Self {
        Self::with_frame_bytes(WCS_HEADER_BYTES + WCS_MAX_PAYLOAD)
    }

    /// Frames of at most `frame_bytes`, header included, or the longest frame if shorter: a
    /// slot's bytes, so each slot holds whole frames.
    pub fn with_frame_bytes(frame_bytes: usize) -> Self {
        Self::of_partition(0, frame_bytes, SendDictionaries::Whole)
    }

    /// As [`Self::with_frame_bytes`], for the rows of partition `partition`.
    pub fn of_partition(partition: u32, frame_bytes: usize, send: SendDictionaries) -> Self {
        Self {
            next: None,
            payload: frame_bytes
                .saturating_sub(WCS_HEADER_BYTES)
                .min(WCS_MAX_PAYLOAD),
            staged: VecDeque::new(),
            next_sequence: 0,
            partition,
            stream_ended: false,
            scope: None,
            dictionaries: match send {
                SendDictionaries::Whole => SentDictionaries::Whole(HashMap::new()),
                SendDictionaries::Referenced => SentDictionaries::Referenced(HashMap::new()),
            },
            views: Vec::new(),
            sizes: FrameSizes::default(),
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

    /// Queue `batch`, after what its rows need of its dictionaries. Rows in another scope start
    /// it over, forgetting the last one's. A scan's row groups come once each, in order, so a
    /// scope it leaves is finished. Rows a finaliser forwards interleave their producers'
    /// scopes, so one can return: its dictionary is sent again once it pays.
    pub fn push_batch(&mut self, batch: OwnedWcolBatch) -> WcolResult<()> {
        if self.stream_ended {
            return Err(WcolError::from("WCS stream already ended"));
        }
        let scope = batch.dict_scope();
        if self.scope.replace(scope) != Some(scope) {
            self.dictionaries.clear();
        }
        let (staged, payload) = (&mut self.staged, self.payload);
        let stage = |to_send: StagedDictionary| -> WcolResult<()> {
            // Fail before queueing if the next entry cannot fit in one frame.
            let next_entry = to_send.next_entry;
            dictionary_chunk(to_send.of, &to_send.dictionary, next_entry, payload)?;
            staged.push_back(Staged::Dictionary(to_send));
            Ok(())
        };
        let rows = match &mut self.dictionaries {
            SentDictionaries::Whole(columns) => {
                send_whole(columns, batch, payload, &mut self.views, stage)?
            }
            SentDictionaries::Referenced(columns) => send_referenced(columns, batch, stage)?,
        };
        self.staged.push_back(Staged::Rows { rows, next_row: 0 });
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

    pub fn push_end(&mut self) -> WcolResult<()> {
        if self.stream_ended {
            return Err(WcolError::from("WCS stream already ended"));
        }
        self.staged.push_back(Staged::End);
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
                Staged::End => Next { payload: 0, end: 0 },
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
                Staged::Dictionary(StagedDictionary {
                    of,
                    dictionary,
                    next_entry,
                    ..
                }) => {
                    let chunk = dictionary_chunk(*of, dictionary, *next_entry, self.payload)?;
                    Next {
                        payload: chunk.bytes,
                        end: chunk.entries.end,
                    }
                }
                Staged::Rows { rows, next_row } => {
                    rows.lay_out(*next_row, self.payload, &mut self.views, &mut self.sizes)?
                }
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
            Some(Staged::End) => (FRAME_END, self.partition, true),
            Some(Staged::Frames { wire, at }) => {
                let passed = passed_on(&wire[*at..])?;
                payload.copy_from_slice(&wire[*at + WCS_HEADER_BYTES..next.end]);
                *at = next.end;
                (passed.frame_type, passed.partition, next.end == wire.len())
            }
            Some(Staged::Dictionary(StagedDictionary {
                of,
                dictionary,
                next_entry,
                base,
            })) => {
                write_dictionary_chunk(*of, dictionary, *next_entry..next.end, *base, payload)?;
                *next_entry = next.end;
                let done = next.end == dictionary.as_entries().len();
                (FRAME_DICTIONARY, self.partition, done)
            }
            Some(Staged::Rows { rows, next_row }) => {
                rows.write(*next_row..next.end, payload, &mut self.views)?;
                *next_row = next.end;
                let done = next.end >= rows.0.row_count();
                (FRAME_DATA_BATCH, self.partition, done)
            }
        };
        let of = Header {
            frame_type,
            partition,
            payload: next.payload,
            sequence: self.next_sequence,
        };
        wcs::write_header(header, of);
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

/// `batch`'s rows to write once `stage` has each of its dictionaries that pays, from its first
/// entry not sent: the columns of the others as plain values, and those as they are, since a
/// dictionary sent whole has the scan's numbers. Its entries are asked once, before they are
/// sent, whether `max_payload` holds each.
fn send_whole(
    columns: &mut HashMap<u32, Sent>,
    mut batch: OwnedWcolBatch,
    max_payload: usize,
    views: &mut Vec<WcolColumn<'static>>,
    mut stage: impl FnMut(StagedDictionary) -> WcolResult<()>,
) -> WcolResult<StreamRows> {
    let scope = batch.dict_scope();
    let mut plain = Vec::new();
    let mut held = mem::take(views);
    let view = batch.view_with(&mut held);
    for col in view.columns {
        let WcolColumn::DictId {
            column, dictionary, ..
        } = *col
        else {
            continue;
        };
        let count = dictionary.entry_count();
        let sent = columns.entry(column).or_insert(Sent::PlainRows(0));
        let next_entry = match sent {
            Sent::PlainRows(rows) if *rows + view.row_count < count => {
                *rows += view.row_count;
                plain.push(column);
                continue;
            }
            Sent::NoMoreEntries => {
                plain.push(column);
                continue;
            }
            Sent::Entries(entries) if *entries >= count => continue,
            // It goes even with no entries: the receiver decodes ids against it.
            Sent::PlainRows(_) => 0,
            Sent::Entries(entries) => *entries,
        };
        if !chunks_hold(dictionary.as_entries(), next_entry, max_payload) {
            *sent = Sent::NoMoreEntries;
            plain.push(column);
            continue;
        }
        stage(StagedDictionary {
            of: ScopedColumn { scope, column },
            dictionary: dictionary.keep(),
            next_entry,
            base: 0,
        })?;
        *sent = Sent::Entries(count);
    }
    *views = emptied_views(held);
    if !plain.is_empty() {
        batch.expand_dicts(&plain)?;
    }
    Ok(StreamRows(batch))
}

/// `batch`'s rows to write, numbered as the stream numbers them, once `stage` has the entries
/// new to it.
fn send_referenced(
    columns: &mut HashMap<u32, HashMap<u32, u32>>,
    mut batch: OwnedWcolBatch,
    mut stage: impl FnMut(StagedDictionary) -> WcolResult<()>,
) -> WcolResult<StreamRows> {
    let scope = batch.dict_scope();
    batch.remap_dict_ids(|column, ids, present, dictionary| {
        // The receiver decodes ids against the column's dictionary, so its first rows of the
        // scope bring one, even with no entries.
        let first = !columns.contains_key(&column);
        let local = columns.entry(column).or_default();
        let base = local.len();
        let mut added = Vec::new();
        for (id, &present) in ids.iter_mut().zip(present) {
            // A null row's id is never read: it goes as 0, in range or not.
            *id = match present {
                0 => 0,
                _ => *local.entry(*id).or_insert_with(|| {
                    added.push(*id);
                    (base + added.len() - 1) as u32
                }),
            };
        }
        match first || !added.is_empty() {
            true => stage(StagedDictionary {
                of: ScopedColumn { scope, column },
                dictionary: dictionary.as_entries().subset(&added)?,
                next_entry: 0,
                base,
            }),
            false => Ok(()),
        }
    })?;
    Ok(StreamRows(batch))
}

/// The header of the frame that starts `wire`.
fn passed_on(wire: &[u8]) -> WcolResult<Header> {
    let header = wire.first_chunk().map(wcs_frame::read_header);
    match header {
        Some(Ok(header)) if wire.len() >= header.whole() => Ok(header),
        _ => Err(WcolError::from("passed-on row frames that are not whole")),
    }
}

impl StreamRows {
    /// The `DATA_BATCH` frame of its rows from `start`: as many as fit `max_payload`. An
    /// empty batch is one frame of no rows, which still carries its columns.
    fn lay_out(
        &self,
        start: usize,
        max_payload: usize,
        views: &mut Vec<WcolColumn<'static>>,
        sizes: &mut FrameSizes,
    ) -> WcolResult<Next> {
        let mut columns = mem::take(views);
        let view = self.0.view_with(&mut columns);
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

    /// Write its `rows` as the `DATA_BATCH` payload [`Self::lay_out`] sized, filling `payload`.
    fn write(
        &self,
        rows: Range<usize>,
        payload: &mut [u8],
        views: &mut Vec<WcolColumn<'static>>,
    ) -> WcolResult<()> {
        let mut columns = mem::take(views);
        let view = self.0.view_with(&mut columns);
        let (prefix, body) = payload.split_at_mut(DATA_BATCH_PREFIX);
        wcs::write_data_batch_prefix(prefix, view.dict_scope, body.len());
        let written = write_projection(view, rows, body)?;
        debug_assert_eq!(written, body.len());
        *views = emptied_views(columns);
        Ok(())
    }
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
