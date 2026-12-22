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
use wcol_data::wcs_frame::{read_header, Carry, HeaderError};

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
    frame_at(bytes, s.life == Life::Closed)
}

/// The frame at the start of `bytes`, which are all the stream will have if `closed`.
fn frame_at(bytes: &[u8], closed: bool) -> StreamStatus {
    let Some(header) = bytes.first_chunk() else {
        return starved(closed, bytes.is_empty());
    };
    let frame = match parse_header(header) {
        Ok(frame) => frame,
        Err(error) => return StreamStatus::Invalid(error),
    };
    if bytes.len() < HEADER_BYTES + frame.len {
        return starved(closed, false);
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
        if !s.carry.is_empty() || frame_at(rest, false) != StreamStatus::NeedBytes {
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
    wcs::write_header(out, frame_type, 0, 0, len);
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

fn starved(closed: bool, empty: bool) -> StreamStatus {
    match (closed, empty) {
        (false, _) => StreamStatus::NeedBytes,
        (true, true) => StreamStatus::Invalid(StreamError::MissingEnd),
        (true, false) => StreamStatus::Invalid(StreamError::Truncated),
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
mod tests {
    use super::*;
    use crate::testutil::Rng;

    fn frame(kind: u8, payload: &[u8]) -> Vec<u8> {
        let mut out = vec![0; HEADER_BYTES];
        write_header(&mut out, FrameKind::Partial, payload.len());
        out[5] = kind;
        out.extend_from_slice(payload);
        out
    }

    fn end_frame() -> Vec<u8> {
        frame(5, &[])
    }

    /// Deterministic chunk sizes in `1..=max`.
    fn chunks(seed: u64, max: usize) -> impl FnMut() -> usize {
        let mut rng = Rng::new(seed);
        move || rng.below(max as u64) as usize + 1
    }

    /// Lend `input` in buffers of sizes from `next`, each reclaimed as soon as the stream needs
    /// bytes, draining frames as they complete. Also the bytes the stream carried.
    fn run(
        input: &[u8],
        mut next: impl FnMut() -> usize,
    ) -> (Vec<(FrameKind, Vec<u8>)>, StreamStatus, u64) {
        let mut s = stream();
        let mut at = 0;
        let mut out = Vec::new();
        loop {
            match inspect(&s) {
                StreamStatus::FrameReady(f) => {
                    out.push((f.kind, payload(&s, f).to_vec()));
                    consume(&mut s, f);
                }
                StreamStatus::NeedBytes => {
                    drop(reclaim(&mut s));
                    assert!(
                        s.lent.is_none(),
                        "a buffer holding no whole frame stayed lent"
                    );
                    if at == input.len() {
                        end(&mut s);
                        continue;
                    }
                    let n = next().min(input.len() - at);
                    lend(&mut s, input[at..at + n].into(), n, Origin::Outside).unwrap();
                    at += n;
                }
                done => return (out, done, carried(&s)),
            }
        }
    }

    /// A stream whose carry is allocated only when a frame is cut.
    fn stream() -> StreamState {
        StreamState::new(Box::default())
    }

    /// Lend `bytes` as a buffer of its own.
    fn lend_all(s: &mut StreamState, bytes: &[u8]) {
        lend(s, bytes.into(), bytes.len(), Origin::Outside).unwrap();
    }

    fn ready(s: &StreamState) -> Frame {
        match inspect(s) {
            StreamStatus::FrameReady(frame) => frame,
            status => panic!("no frame ready: {status:?}"),
        }
    }

    /// Consume the frame ready.
    fn skip(s: &mut StreamState) {
        let frame = ready(s);
        consume(s, frame);
    }

    fn sample() -> (Vec<u8>, Vec<(FrameKind, Vec<u8>)>) {
        let parts = [
            (6, vec![1u8; 10]),
            (4, (0..=255).collect()),
            (3, vec![]),
            (4, vec![9; MAX_PAYLOAD]),
            (4, vec![7; 3]),
        ];
        let mut bytes = Vec::new();
        let mut expect = Vec::new();
        for (kind, body) in parts {
            bytes.extend(frame(kind, &body));
            let kind = parse_header(frame(kind, &[]).first_chunk().unwrap())
                .unwrap()
                .kind;
            expect.push((kind, body));
        }
        bytes.extend(end_frame());
        expect.push((FrameKind::End, vec![]));
        (bytes, expect)
    }

    #[test]
    fn frames_are_identical_however_buffers_cut_them() {
        let (bytes, expect) = sample();
        assert_eq!(run(&bytes, || 1).0, expect);
        for seed in 0..20 {
            for max in [7, 100, 4096, 3 * MAX_FRAME] {
                let (frames, status, _) = run(&bytes, chunks(seed, max));
                assert_eq!(
                    (frames, status),
                    (expect.clone(), StreamStatus::Ended),
                    "seed {seed} max {max}"
                );
            }
        }
    }

    /// Buffers cut only between frames are read where they lie: nothing is carried, so no
    /// carry is allocated.
    #[test]
    fn a_buffer_of_whole_frames_is_read_in_place() {
        let (bytes, expect) = sample();
        let mut s = stream();
        let mut got = Vec::new();
        for (frame, whole) in split(&bytes).map(Result::unwrap) {
            lend_all(&mut s, whole);
            assert_eq!(ready(&s), frame);
            let lent = s.lent.as_ref().unwrap().buf.as_ptr_range();
            assert!(lent.contains(&payload(&s, frame).as_ptr()) || frame.len == 0);
            got.push((frame.kind, payload(&s, frame).to_vec()));
            consume(&mut s, frame);
            assert!(reclaim(&mut s).is_some());
        }
        end(&mut s);
        assert_eq!(
            (got, inspect(&s), carried(&s)),
            (expect, StreamStatus::Ended, 0)
        );
    }

    #[test]
    fn a_buffer_stays_lent_while_a_whole_frame_in_it_is_unread() {
        let mut s = stream();
        lend_all(&mut s, &[frame(4, b"first"), frame(4, b"second")].concat());
        let first = ready(&s);
        assert!(reclaim(&mut s).is_none());
        consume(&mut s, first);
        let second = ready(&s);
        assert!(reclaim(&mut s).is_none());
        assert_eq!(payload(&s, second), b"second");
        consume(&mut s, second);
        assert!(reclaim(&mut s).is_some());
        assert!(reclaim(&mut s).is_none(), "nothing is lent");
    }

    /// A frame a buffer's end cuts is carried and completed from the next: its bytes are the
    /// only ones copied.
    #[test]
    fn a_frame_cut_by_a_buffers_end_is_carried() {
        let mut s = stream();
        let (small, cut) = (frame(4, b"small"), frame(4, &[3; 100]));
        lend_all(&mut s, &[&small[..], &cut[..10]].concat());
        skip(&mut s);
        assert!(reclaim(&mut s).is_some());
        assert_eq!(inspect(&s), StreamStatus::NeedBytes);
        lend_all(&mut s, &[&cut[10..], &end_frame()[..]].concat());
        let whole = ready(&s);
        assert_eq!(payload(&s, whole), [3; 100]);
        // The End frame behind it is still in the buffer.
        assert!(reclaim(&mut s).is_none());
        consume(&mut s, whole);
        assert_eq!(ready(&s).kind, FrameKind::End);
        assert_eq!(carried(&s), cut.len() as u64);
    }

    /// A stream's frames are of the least trusted origin lent to it, so a frame cut across an
    /// in-process buffer and one from outside is checked whole.
    #[test]
    fn a_stream_is_of_the_least_trusted_origin_lent_to_it() {
        let mut s = stream();
        let cut = frame(4, &[3; 100]);
        lend(&mut s, cut[..10].into(), 10, Origin::Process).unwrap();
        assert_eq!(origin(&s), Origin::Process);
        assert!(reclaim(&mut s).is_some());
        lend(&mut s, cut[10..].into(), cut.len() - 10, Origin::Outside).unwrap();
        assert_eq!(payload(&s, ready(&s)), [3; 100]);
        assert_eq!(origin(&s), Origin::Outside);
        skip(&mut s);
        assert!(reclaim(&mut s).is_some());
        lend(&mut s, end_frame().into(), HEADER_BYTES, Origin::Process).unwrap();
        assert_eq!(origin(&s), Origin::Outside);
    }

    /// A frame longer than several buffers is completed across them.
    #[test]
    fn a_frame_spanning_buffers_is_completed_from_each() {
        let mut s = stream();
        let long = frame(4, &[5; 1000]);
        for part in long[..long.len() - 1].chunks(300) {
            lend_all(&mut s, part);
            assert_eq!(inspect(&s), StreamStatus::NeedBytes);
            assert!(reclaim(&mut s).is_some());
        }
        lend_all(
            &mut s,
            &[&long[long.len() - 1..], &end_frame()[..]].concat(),
        );
        assert_eq!(payload(&s, ready(&s)), [5; 1000]);
        skip(&mut s);
        assert_eq!(ready(&s).kind, FrameKind::End);
    }

    #[test]
    fn the_host_cannot_give_bytes_while_a_buffer_is_lent_or_after_the_end() {
        let mut s = stream();
        assert_eq!(
            lend(&mut s, vec![0; 4].into(), 5, Origin::Outside),
            Err(StreamError::Overfilled)
        );
        lend_all(&mut s, &frame(4, b"rows"));
        assert_eq!(
            lend(&mut s, frame(4, b"more").into(), 0, Origin::Outside),
            Err(StreamError::StillLent)
        );
        assert_eq!(absent(&mut s), Err(StreamError::AbsentAfterInput));
        end(&mut s);
        skip(&mut s);
        assert!(reclaim(&mut s).is_some());
        assert_eq!(
            lend(&mut s, vec![].into(), 0, Origin::Outside),
            Err(StreamError::InputAfterEof)
        );
    }

    #[test]
    fn invalid_streams_are_reported() {
        let mut bad_magic = frame(4, b"x");
        bad_magic[0] ^= 1;
        let mut bad_version = frame(4, b"x");
        bad_version[4] = 2;
        let mut too_large = frame(4, &[]);
        too_large[8..12].copy_from_slice(&(MAX_PAYLOAD as u32 + 1).to_le_bytes());
        let whole = [frame(4, b"abc"), end_frame()].concat();
        let cases: [(&[u8], StreamError); 9] = [
            (&bad_magic, StreamError::BadMagic),
            (&bad_version, StreamError::BadVersion(2)),
            (&frame(9, &[]), StreamError::UnknownFrame(9)),
            (&too_large, StreamError::PayloadTooLarge(MAX_PAYLOAD + 1)),
            (&frame(5, b"x"), StreamError::EndWithPayload),
            (
                &[whole.as_slice(), &frame(4, b"late")].concat(),
                StreamError::DataAfterEnd,
            ),
            (&whole[..10], StreamError::Truncated),
            (&whole[..HEADER_BYTES + 1], StreamError::Truncated),
            (&whole[..HEADER_BYTES + 3], StreamError::MissingEnd),
        ];
        for (input, error) in cases {
            for max in [5, input.len().max(1)] {
                assert_eq!(run(input, || max).1, StreamStatus::Invalid(error));
            }
        }
        assert_eq!(
            run(&[], || 1).1,
            StreamStatus::Invalid(StreamError::MissingEnd)
        );
    }

    #[test]
    fn the_stream_waits_for_eof_after_its_end_frame() {
        let mut s = stream();
        lend_all(&mut s, &end_frame());
        skip(&mut s);
        assert_eq!(inspect(&s), StreamStatus::NeedBytes);
        end(&mut s);
        assert_eq!(inspect(&s), StreamStatus::Ended);
        assert!(reclaim(&mut s).is_some());
        assert_eq!(
            lend(&mut s, vec![].into(), 0, Origin::Outside),
            Err(StreamError::InputAfterEof)
        );
    }

    #[test]
    fn an_absent_stream_has_ended_but_only_a_stream_without_input_can_be_absent() {
        let mut s = stream();
        absent(&mut s).unwrap();
        assert_eq!(inspect(&s), StreamStatus::Ended);
        assert_eq!(absent(&mut s), Err(StreamError::AbsentAfterInput));

        let mut ended = stream();
        end(&mut ended);
        assert_eq!(absent(&mut ended), Err(StreamError::AbsentAfterInput));

        // Bytes already consumed still count: the stream existed, and its End is missing.
        let mut fed = stream();
        lend_all(&mut fed, &frame(4, b"rows"));
        skip(&mut fed);
        assert_eq!(absent(&mut fed), Err(StreamError::AbsentAfterInput));
    }
}
