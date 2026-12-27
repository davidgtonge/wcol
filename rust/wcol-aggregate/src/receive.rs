//! The input streams' rows: the host lends the streams their bytes, and the frames in them are
//! taken in turn, checked, decoded a slice at a time and applied to the table.

use crate::decoded::{Decoded, Rows};
use crate::stream::{self, Frame, FrameKind, StreamError, StreamState, StreamStatus};
use crate::table::{upsert, Batch, Consumed, GroupTable, Short};
use crate::{
    bypass, frame, pack, schema, At, Error, Input, PendingFrame, Receiving, ReduceStats, Reducer,
    Scratch, Setup,
};

/// A frame came after an output frame carried the passed rows of them all.
const SENT_EARLY: Error = Error::Internal("a frame was sent before the streams ended");

/// Every stream has ended, before the groups of their rows go on.
pub(crate) fn all_ended(input: &Input) -> Result<(), Error> {
    let ended = |s| stream::inspect(s) == StreamStatus::Ended;
    match input.streams.iter().all(ended) {
        true => Ok(()),
        false => Err(Error::Internal("the output began before the streams ended")),
    }
}

/// Lend `stream` the host's next `len` bytes, from `origin`, at the start of `buf`, then step
/// with [`Event::Poll`]. The reducer reads their frames where they lie, and copies only a frame
/// a buffer's end cuts. `origin` says how much of each frame it checks ([`frame::Origin`]).
pub fn input_lend(
    r: &mut Reducer,
    stream: usize,
    buf: Box<[u8]>,
    len: usize,
    origin: frame::Origin,
) -> Result<(), Error> {
    let s = input_stream(r, stream)?;
    stream::lend(s, buf, len, origin).map_err(|error| Error::Stream { stream, error })
}

pub(crate) fn input_stream(r: &mut Reducer, stream: usize) -> Result<&mut StreamState, Error> {
    let s = r.common.input.streams.get_mut(stream);
    s.ok_or(Error::NoSuchStream(stream))
}

/// `stream`'s lent buffer back, once the reducer has read every whole frame in it. The
/// reducer asks for input only then, so a host reclaims each stream's buffer on
/// [`Action::NeedInput`].
pub fn input_reclaim(r: &mut Reducer, stream: usize) -> Option<Box<[u8]>> {
    let s = r.common.input.streams.get_mut(stream);
    s.and_then(stream::reclaim)
}

/// Bytes the reducer copied from lent buffers: frames their ends cut.
pub fn input_carried(r: &Reducer) -> u64 {
    let streams = r.common.input.streams.iter();
    streams.map(stream::carried).sum()
}

/// Why receiving stopped taking the streams' rows.
pub(crate) enum Received {
    /// The table has no room for the next.
    Short(Short),
    /// Every open stream needs bytes.
    Starved,
    /// Every stream has ended.
    Ended,
}

/// Take the streams' rows: decode the pending frame's next slice, apply the decoded rows, release
/// it once every row is applied, and take the next frame, until the table stops.
pub(crate) fn receive(
    setup: &Setup,
    input: &mut Input,
    from: &mut Receiving,
    table: &mut GroupTable,
    decoded: &mut Decoded,
    scratch: &mut Scratch,
    stats: &mut ReduceStats,
) -> Result<Received, Error> {
    loop {
        let At::Applying(f) = &mut from.at else {
            match take_frame(setup, input, from, decoded, stats)? {
                None => continue,
                Some(Received::Ended) => {}
                Some(stopped) => return Ok(stopped),
            }
            if !setup.config.schema.grouped() && table.is_empty() {
                add_null_row(setup, table, scratch)?;
            }
            return Ok(Received::Ended);
        };
        let stream = &mut input.streams[f.stream];
        match decoded.next() {
            Rows::Done => {
                stream::consume(stream, f.frame);
                let passed = input.passed_rows.ok_or(SENT_EARLY)?;
                let passed = passed.checked_add(f.header.passed_rows);
                input.passed_rows = Some(passed.ok_or(Error::PassedRowsOverflow)?);
                from.at = At::Between;
            }
            Rows::Decode(rows, out) => {
                let payload = stream::payload(stream, f.frame);
                frame::decode_rows(payload, &setup.config.schema, &f.header, rows, out);
            }
            Rows::Apply(waiting) => {
                let payload = stream::payload(stream, f.frame);
                let batch = waiting.batch(f.header.keys(payload), f.header.sketches(payload));
                let ids = &mut scratch.ids;
                let (applied, short) = apply_slice(batch, &mut from.intake, table, ids, stats)?;
                waiting.applied(applied);
                if let Some(short) = short {
                    return Ok(Received::Short(short));
                }
            }
        }
    }
}

/// Look for a frame, from the stream after the last one's, and take it, or pass it if it is an
/// End frame: why there is none, if so.
fn take_frame(
    setup: &Setup,
    input: &mut Input,
    from: &mut Receiving,
    decoded: &mut Decoded,
    stats: &mut ReduceStats,
) -> Result<Option<Received>, Error> {
    let mut found = Received::Ended;
    let n = input.streams.len();
    for stream in (input.next..n).chain(0..input.next) {
        let s = &mut input.streams[stream];
        match stream::inspect(s) {
            StreamStatus::FrameReady(frame) => {
                input.next = (stream + 1) % n;
                match frame.kind {
                    FrameKind::End => stream::consume(s, frame),
                    FrameKind::Partial => {
                        let opened = open_frame(setup, s, stream, frame, stats)?;
                        decoded.begin(opened.header.rows)?;
                        from.at = At::Applying(opened);
                    }
                    kind => return Err(Error::UnexpectedFrame { stream, kind }),
                }
                return Ok(None);
            }
            StreamStatus::NeedBytes => found = Received::Starved,
            StreamStatus::Ended => {}
            StreamStatus::Invalid(StreamError::OutOfMemory) => return Err(Error::OutOfMemory),
            StreamStatus::Invalid(error) => return Err(Error::Stream { stream, error }),
        }
    }
    Ok(Some(found))
}

/// Check `frame`, ready at the cursor of stream `stream`, `s`, whole.
fn open_frame(
    setup: &Setup,
    s: &StreamState,
    stream: usize,
    frame: Frame,
    stats: &mut ReduceStats,
) -> Result<PendingFrame, Error> {
    let payload = stream::payload(s, frame);
    let header = frame::open(payload, &setup.config.schema, stream::origin(s))
        .map_err(|error| Error::Decode { stream, error })?;
    stats.taken.note(payload.len(), header.rows);
    Ok(PendingFrame {
        stream,
        frame,
        header,
    })
}

/// Apply `batch`, the frame's rows waiting, as far as the table has room: how many, and what it
/// lacks for the next.
fn apply_slice(
    batch: Batch,
    intake: &mut bypass::Intake,
    table: &mut GroupTable,
    ids: &mut [u32],
    stats: &mut ReduceStats,
) -> Result<(usize, Option<Short>), Error> {
    let before = table.len();
    let (applied, short) = take(batch, table, ids, stats)?;
    match intake {
        bypass::Intake::ByKey { brought, saved } => {
            let fixed = bypass::fixed(table.states().row_words());
            let ends = &batch.key_offsets[..=applied];
            let (b, s) = bypass::took(ends, &ids[..applied], before, fixed);
            (*brought, *saved) = (*brought + b, *saved + s);
        }
        bypass::Intake::Append { .. } => stats.appended += applied as u64,
    }
    Ok((applied, short))
}

/// Upsert `batch`'s rows, as many as `table` has room for, their groups going in `ids`, and
/// count them in `stats`: how many, and what the table lacks for the next.
pub(crate) fn take(
    batch: Batch,
    table: &mut GroupTable,
    ids: &mut [u32],
    stats: &mut ReduceStats,
) -> Result<(usize, Option<Short>), Error> {
    let before = table.len();
    let (applied, short) = match upsert(table, batch, ids).map_err(Error::Aggregate)? {
        Consumed::All => (batch.len(), None),
        // `key_bytes` holds a longest key and `sketch_bytes` longest sketches, so an empty
        // table takes any row. One whose columns are too narrow refits ([`ask_to_widen`]).
        Consumed::Stopped(0, Short::Of(_)) if table.is_empty() => {
            return Err(Error::Internal("an empty table took no row"))
        }
        Consumed::Stopped(n, short) => (n, Some(short)),
    };
    let new = table.len().saturating_sub(before);
    stats.new_groups += new as u64;
    stats.old_groups += applied.saturating_sub(new) as u64;
    Ok((applied, short))
}

/// An ungrouped aggregate over no rows is still one row: counts 0, the rest NULL. As a pair, its
/// value is NULL, which a COUNT(DISTINCT) does not count.
fn add_null_row(setup: &Setup, table: &mut GroupTable, scratch: &mut Scratch) -> Result<(), Error> {
    let schema = &setup.config.schema;
    let (mut null, mut key) = ([0; pack::MAX_FIXED], [0; pack::MAX_FIXED]);
    let len = schema::null_key(schema, &mut null);
    let packing = schema.packing();
    let stored = packing.stored_len(&pack::CANONICAL, &null[..len]);
    packing.store(&pack::CANONICAL, &null[..len], &mut key);
    let zeros = &mut scratch.record;
    zeros.fill(0);
    let one = Batch {
        key_offsets: &[0, stored as u32],
        keys: &key,
        hashes: &[schema::key_hash(schema, &key[..stored])],
        rows: zeros,
        sketches: &[],
    };
    // Empty states fit any widths.
    upsert(table, one, &mut scratch.ids).map_err(Error::Aggregate)?;
    Ok(())
}
