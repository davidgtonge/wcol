//! WCS1 framing for one input stream, Sans-I/O.
//!
//! The host lends the stream buffers of its bytes with [`lend`], takes each back with
//! [`reclaim`] once the stream has read every whole frame in it, and calls [`end`] when its
//! transport closes. Frames are read where they lie.
//!
//! The reader asks [`inspect`] for the frame at the read cursor, borrows its [`payload`] for as
//! long as it needs it, and calls [`consume`] once it is done with it.
//!
//! A frame a lent buffer's end cuts is carried ([`Carry`]): [`reclaim`] copies its start into
//! the stream's carry, and the next [`lend`] completes it there. Those are the only bytes a
//! stream copies ([`carried`]), and the carry is the only memory it allocates: one maximal
//! frame, the first time a frame is cut. A host whose buffers hold whole frames (the native
//! host's slots) never has one allocated; one whose transport cuts frames (Workers' RPC
//! streams) holds at most [`MAX_FRAME`] more a stream. The header and the carry are the row
//! stream's too (`wcol_data::wcs_frame`).
//!
//! A [`Frame`] holds no offset, only its header, so where it lies can change without
//! invalidating one the reader holds. [`reclaim`] refuses a buffer while a whole frame in it is
//! unconsumed.
//!
//! This module knows nothing about payload contents, aggregation or memory policy.

use crate::frame::Origin;
use wcol_data::wcs::{self, FRAME_DATA_BATCH, FRAME_DICTIONARY, FRAME_END, FRAME_PARTIAL};
use wcol_data::wcs_frame::{read_header, Carry, Header, HeaderError};

pub const HEADER_BYTES: usize = wcs::WCS_HEADER_BYTES;
pub const MAX_PAYLOAD: usize = wcs::WCS_MAX_PAYLOAD;
pub const MAX_FRAME: usize = wcol_data::wcs_frame::WCS_MAX_FRAME;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FrameKind {
    DataBatch,
    Partial,
    End,
    Dictionary,
}

/// The frame at the read cursor: its payload starts [`HEADER_BYTES`] after the cursor.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Frame {
    pub kind: FrameKind,
    pub len: usize,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StreamStatus {
    FrameReady(Frame),
    /// The next frame is incomplete and the transport is still open.
    NeedBytes,
    /// The End frame has been consumed and the transport has closed.
    Ended,
    Invalid(StreamError),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StreamError {
    // `HeaderError`'s, in its order, so converting one is free.
    BadMagic,
    BadVersion(u8),
    PayloadTooLarge(usize),
    UnknownFrame(u8),
    EndWithPayload,
    DataAfterEnd,
    /// The transport closed partway through a frame.
    Truncated,
    /// The transport closed on a frame boundary without an End frame.
    MissingEnd,
    /// The host lent more bytes than its buffer holds.
    Overfilled,
    /// The host lent bytes after [`end`].
    InputAfterEof,
    /// The host reported a stream [`absent`] after it gave it bytes or ended it.
    AbsentAfterInput,
    /// The host lent bytes while the stream still held the buffer it last lent.
    StillLent,
    /// The allocator refused the carry for a cut frame.
    OutOfMemory,
}

pub struct StreamState {
    /// A frame a lent buffer's end cut, then all of it once the next buffer completes it.
    /// While it holds one, its bytes come before the lent buffer's.
    carry: Carry,
    /// The buffer the host lent.
    lent: Option<Lent>,
    /// The least trusted origin of the bytes lent so far: a frame cut across two buffers is of
    /// the less trusted.
    origin: Origin,
    life: Life,
}

/// A buffer the host lent, its first `len` bytes the stream's, the first `read` of those read.
struct Lent {
    buf: Box<[u8]>,
    read: usize,
    len: usize,
}

/// Where a stream is in its life. The End frame and the transport's close come in either
/// order; a stream that has had bytes must send its End frame.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Life {
    /// No bytes yet: the stream may still turn out [`absent`].
    Unopened,
    /// Bytes have arrived; no End frame yet.
    Open,
    /// The End frame has been consumed; the transport is still open.
    EndSeen,
    /// The transport closed before an End frame was consumed: the frames buffered can still be
    /// read, and anything short of an End frame is an error.
    Closed,
    /// The End frame consumed and the transport closed, or the stream was absent.
    Ended,
    /// The allocator refused the carry for a cut frame: the stream reads and takes nothing more.
    Failed,
}

impl StreamState {
    /// A stream that carries a cut frame in `carry`'s storage, allocating [`MAX_FRAME`] bytes
    /// the first time a frame is cut if it holds fewer: empty to allocate only then.
    pub fn new(carry: Box<[u8]>) -> Self {
        Self {
            carry: Carry::with_storage(carry.into()),
            lent: None,
            origin: Origin::Process,
            life: Life::Unopened,
        }
    }
}

/// The unconsumed bytes at the read cursor: the carried frame's, then the lent buffer's.
fn unread(s: &StreamState) -> &[u8] {
    match &s.lent {
        _ if !s.carry.is_empty() => s.carry.bytes(),
        Some(lent) => &lent.buf[lent.read..lent.len],
        None => &[],
    }
}

pub fn inspect(s: &StreamState) -> StreamStatus {
    let bytes = unread(s);
    match (s.life, bytes.is_empty()) {
        (Life::Failed, _) => return StreamStatus::Invalid(StreamError::OutOfMemory),
        (Life::EndSeen | Life::Ended, false) => {
            return StreamStatus::Invalid(StreamError::DataAfterEnd)
        }
        (Life::EndSeen, true) => return StreamStatus::NeedBytes,
        (Life::Ended, true) => return StreamStatus::Ended,
        (Life::Unopened | Life::Open | Life::Closed, _) => {}
    }
    frame_at(bytes, s.life)
}

/// The frame at the start of `bytes`, which are all the stream will have if it is
/// [`Life::Closed`].
fn frame_at(bytes: &[u8], life: Life) -> StreamStatus {
    let Some(header) = bytes.first_chunk() else {
        return match bytes.is_empty() {
            true => starved(life, StreamError::MissingEnd),
            false => starved(life, StreamError::Truncated),
        };
    };
    let frame = match parse_header(header) {
        Ok(frame) => frame,
        Err(error) => return StreamStatus::Invalid(error),
    };
    if bytes.len() < HEADER_BYTES + frame.len {
        return starved(life, StreamError::Truncated);
    }
    StreamStatus::FrameReady(frame)
}

/// The payload of `frame`, which must be the frame [`inspect`] last returned.
pub fn payload(s: &StreamState, frame: Frame) -> &[u8] {
    &unread(s)[HEADER_BYTES..HEADER_BYTES + frame.len]
}

/// Release `frame`, which must be the frame [`inspect`] last returned.
pub fn consume(s: &mut StreamState, frame: Frame) {
    debug_assert_eq!(inspect(s), StreamStatus::FrameReady(frame));
    if !s.carry.is_empty() {
        s.carry.clear();
    } else if let Some(lent) = &mut s.lent {
        lent.read += HEADER_BYTES + frame.len;
    }
    if frame.kind == FrameKind::End {
        s.life = match s.life {
            Life::Closed => Life::Ended,
            _ => Life::EndSeen,
        };
    }
}

/// Lend the stream the host's next `len` bytes, from `origin`, at the start of `buf`, until
/// [`reclaim`] gives `buf` back. The rest of a frame the last buffer's end cut is copied from
/// `buf` first.
pub fn lend(
    s: &mut StreamState,
    buf: Box<[u8]>,
    len: usize,
    origin: Origin,
) -> Result<(), StreamError> {
    if closed(s) {
        return Err(StreamError::InputAfterEof);
    }
    if s.lent.is_some() {
        return Err(StreamError::StillLent);
    }
    if len > buf.len() {
        return Err(StreamError::Overfilled);
    }
    if s.life == Life::Unopened && len > 0 {
        s.life = Life::Open;
    }
    let read = s.carry.complete(&buf[..len]);
    s.lent = Some(Lent { buf, read, len });
    s.origin = s.origin.min(origin);
    Ok(())
}

/// The lent buffer back, once no whole frame in it is unconsumed, the start of a frame its end
/// cuts carried. `None` while nothing is lent, or the stream has more to read first: a carried
/// frame, a whole frame in the buffer, or a bad header.
pub fn reclaim(s: &mut StreamState) -> Option<Box<[u8]>> {
    let lent = s.lent.as_ref()?;
    let rest = &lent.buf[lent.read..lent.len];
    if !rest.is_empty() {
        if !s.carry.is_empty() || frame_at(rest, Life::Open) != StreamStatus::NeedBytes {
            return None;
        }
        if s.carry.keep(rest).is_err() {
            s.life = Life::Failed;
        }
    }
    s.lent.take().map(|lent| lent.buf)
}

/// Where the stream's frames come from: the least trusted origin of the bytes lent to it.
pub fn origin(s: &StreamState) -> Origin {
    s.origin
}

/// Bytes the stream has copied from lent buffers: the frames their ends cut.
pub fn carried(s: &StreamState) -> u64 {
    s.carry.copied()
}

/// The host's transport has closed; no more bytes will be lent.
pub fn end(s: &mut StreamState) {
    s.life = match s.life {
        Life::Unopened | Life::Open => Life::Closed,
        Life::EndSeen | Life::Ended => Life::Ended,
        life @ (Life::Closed | Life::Failed) => life,
    };
}

/// The producer never opened this stream, so it sends nothing, not even an End frame: a
/// producer with no rows for this reducer. Only a stream that has had no input can be absent.
pub fn absent(s: &mut StreamState) -> Result<(), StreamError> {
    if s.life != Life::Unopened {
        return Err(StreamError::AbsentAfterInput);
    }
    s.life = Life::Ended;
    Ok(())
}

/// The transport has closed, or the stream has failed: it takes no more bytes.
fn closed(s: &StreamState) -> bool {
    matches!(s.life, Life::Closed | Life::Ended | Life::Failed)
}

/// Write a frame header for a `len`-byte payload into `out[..HEADER_BYTES]`.
pub fn write_header(out: &mut [u8], kind: FrameKind, len: usize) {
    let frame_type = match kind {
        FrameKind::DataBatch => FRAME_DATA_BATCH,
        FrameKind::Partial => FRAME_PARTIAL,
        FrameKind::End => FRAME_END,
        FrameKind::Dictionary => FRAME_DICTIONARY,
    };
    let header = Header {
        frame_type,
        partition: 0,
        payload: len,
    };
    wcs::write_header(out, 0, header);
}

impl From<HeaderError> for StreamError {
    fn from(error: HeaderError) -> Self {
        match error {
            HeaderError::BadMagic => StreamError::BadMagic,
            HeaderError::BadVersion(version) => StreamError::BadVersion(version),
            HeaderError::PayloadTooLarge(len) => StreamError::PayloadTooLarge(len),
        }
    }
}

/// Each frame of `bytes`, which holds whole frames and nothing else: its header, and its bytes,
/// header and payload. A bad header, or a last frame cut short, ends it with that error.
pub fn split(bytes: &[u8]) -> impl Iterator<Item = Result<(Frame, &[u8]), StreamError>> {
    let mut rest = bytes;
    std::iter::from_fn(move || {
        let bytes = rest;
        if bytes.is_empty() {
            return None;
        }
        let frame = bytes
            .first_chunk()
            .ok_or(StreamError::Truncated)
            .and_then(parse_header)
            .and_then(|frame| {
                let whole = bytes.get(..HEADER_BYTES + frame.len);
                whole
                    .map(|whole| (frame, whole))
                    .ok_or(StreamError::Truncated)
            });
        rest = match frame {
            Ok((_, whole)) => &bytes[whole.len()..],
            Err(_) => &[],
        };
        Some(frame)
    })
}

/// A stream short of a whole frame waits for bytes; closed, it will have none, and `cut` is
/// what that makes it.
fn starved(life: Life, cut: StreamError) -> StreamStatus {
    match life {
        Life::Closed => StreamStatus::Invalid(cut),
        _ => StreamStatus::NeedBytes,
    }
}

fn parse_header(header: &[u8; HEADER_BYTES]) -> Result<Frame, StreamError> {
    let header = read_header(header)?;
    let kind = match header.frame_type {
        FRAME_DATA_BATCH => FrameKind::DataBatch,
        FRAME_PARTIAL => FrameKind::Partial,
        FRAME_END => FrameKind::End,
        FRAME_DICTIONARY => FrameKind::Dictionary,
        other => return Err(StreamError::UnknownFrame(other)),
    };
    if kind == FrameKind::End && header.payload != 0 {
        return Err(StreamError::EndWithPayload);
    }
    Ok(Frame {
        kind,
        len: header.payload,
    })
}

#[cfg(test)]
mod tests;
