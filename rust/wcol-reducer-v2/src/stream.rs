//! WCS1 framing for one input stream, Sans-I/O.
//!
//! The host writes into [`spare`] and reports how much with [`commit`], then [`end`] when its
//! transport closes. The reducer asks [`inspect`] for the frame at the read cursor, borrows its
//! [`payload`] for as long as it needs it, and calls [`consume`] once it is done with it.
//!
//! The buffer is linear and holds at least one maximal frame, so the first unconsumed frame is
//! always contiguous and is never copied out. [`spare`] moves the unconsumed tail to the front
//! once fewer than [`MAX_FRAME`] bytes remain after the read cursor. A [`Frame`] holds no
//! offset, only its header, so moving the tail cannot invalidate one the reducer holds.
//!
//! This module knows nothing about payload contents, aggregation or memory policy, and
//! allocates nothing: [`StreamState::new`] takes its buffer.

use crate::bytes::le_u32;

pub const HEADER_BYTES: usize = 32;
pub const MAX_PAYLOAD: usize = 64 * 1024;
pub const MAX_FRAME: usize = HEADER_BYTES + MAX_PAYLOAD;
/// "WCS1", little-endian.
const MAGIC: u32 = 0x3153_4357;
const VERSION: u8 = 1;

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
    BadMagic,
    BadVersion(u8),
    UnknownFrame(u8),
    PayloadTooLarge(usize),
    EndWithPayload,
    DataAfterEnd,
    /// The transport closed partway through a frame.
    Truncated,
    /// The transport closed on a frame boundary without an End frame.
    MissingEnd,
    /// The host committed more bytes than [`spare`] offered.
    Overfilled,
    /// The host committed bytes after [`end`].
    InputAfterEof,
    /// The host reported a stream [`absent`] after it committed bytes to it or ended it.
    AbsentAfterInput,
}

pub struct StreamState {
    buf: Box<[u8]>,
    /// Start of the first unconsumed byte.
    read: usize,
    /// End of the committed bytes.
    write: usize,
    life: Life,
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
}

impl StreamState {
    /// A stream buffering into `buf`. A buffer of `2 * MAX_FRAME` bounds the bytes [`spare`]
    /// moves to at most one per byte consumed; `MAX_FRAME` is the minimum.
    pub fn new(buf: Box<[u8]>) -> Self {
        assert!(
            buf.len() >= MAX_FRAME,
            "stream buffer cannot hold a maximal frame"
        );
        Self {
            buf,
            read: 0,
            write: 0,
            life: Life::Unopened,
        }
    }
}

pub fn inspect(s: &StreamState) -> StreamStatus {
    let bytes = &s.buf[s.read..s.write];
    match (s.life, bytes.is_empty()) {
        (Life::EndSeen | Life::Ended, false) => {
            return StreamStatus::Invalid(StreamError::DataAfterEnd)
        }
        (Life::EndSeen, true) => return StreamStatus::NeedBytes,
        (Life::Ended, true) => return StreamStatus::Ended,
        (Life::Unopened | Life::Open | Life::Closed, _) => {}
    }
    let closed = s.life == Life::Closed;
    let Some(header) = bytes.get(..HEADER_BYTES) else {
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
    let start = s.read + HEADER_BYTES;
    &s.buf[start..start + frame.len]
}

/// Release `frame`, which must be the frame [`inspect`] last returned.
pub fn consume(s: &mut StreamState, frame: Frame) {
    debug_assert_eq!(inspect(s), StreamStatus::FrameReady(frame));
    s.read += HEADER_BYTES + frame.len;
    if frame.kind == FrameKind::End {
        s.life = match s.life {
            Life::Closed => Life::Ended,
            _ => Life::EndSeen,
        };
    }
    if s.read == s.write {
        s.read = 0;
        s.write = 0;
    }
}

/// Space the host may write into before [`commit`]. Empty only once the transport has ended
/// or a complete frame is buffered: an incomplete frame always has room to finish.
pub fn spare(s: &mut StreamState) -> &mut [u8] {
    if closed(s) {
        return &mut [];
    }
    if s.read > 0 && s.buf.len() - s.read < MAX_FRAME {
        s.buf.copy_within(s.read..s.write, 0);
        s.write -= s.read;
        s.read = 0;
    }
    &mut s.buf[s.write..]
}

/// Record that the host wrote `n` bytes at the start of [`spare`].
pub fn commit(s: &mut StreamState, n: usize) -> Result<(), StreamError> {
    if closed(s) {
        return Err(StreamError::InputAfterEof);
    }
    if n > s.buf.len() - s.write {
        return Err(StreamError::Overfilled);
    }
    s.write += n;
    if s.life == Life::Unopened && n > 0 {
        s.life = Life::Open;
    }
    Ok(())
}

/// The host's transport has closed; no more bytes will be committed.
pub fn end(s: &mut StreamState) {
    s.life = match s.life {
        Life::Unopened | Life::Open => Life::Closed,
        Life::EndSeen | Life::Ended => Life::Ended,
        Life::Closed => Life::Closed,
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

/// The transport has closed.
fn closed(s: &StreamState) -> bool {
    matches!(s.life, Life::Closed | Life::Ended)
}

/// Write a frame header for a `len`-byte payload into `out[..HEADER_BYTES]`.
pub fn write_header(out: &mut [u8], kind: FrameKind, len: usize) {
    debug_assert!(len <= MAX_PAYLOAD);
    let kind = match kind {
        FrameKind::DataBatch => 3,
        FrameKind::Partial => 4,
        FrameKind::End => 5,
        FrameKind::Dictionary => 6,
    };
    let header = &mut out[..HEADER_BYTES];
    header.fill(0);
    header[..4].copy_from_slice(&MAGIC.to_le_bytes());
    header[4] = VERSION;
    header[5] = kind;
    header[8..12].copy_from_slice(&(len as u32).to_le_bytes());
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
            .get(..HEADER_BYTES)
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

fn parse_header(h: &[u8]) -> Result<Frame, StreamError> {
    if le_u32(h, 0) != MAGIC {
        return Err(StreamError::BadMagic);
    }
    if h[4] != VERSION {
        return Err(StreamError::BadVersion(h[4]));
    }
    let len = le_u32(h, 8) as usize;
    if len > MAX_PAYLOAD {
        return Err(StreamError::PayloadTooLarge(len));
    }
    let kind = match h[5] {
        3 => FrameKind::DataBatch,
        4 => FrameKind::Partial,
        5 => FrameKind::End,
        6 => FrameKind::Dictionary,
        other => return Err(StreamError::UnknownFrame(other)),
    };
    if kind == FrameKind::End && len != 0 {
        return Err(StreamError::EndWithPayload);
    }
    Ok(Frame { kind, len })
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

    /// Feed `input` in chunks from `next`, draining frames as they complete. Checks that an
    /// incomplete frame always leaves the host room to write.
    fn run(
        capacity: usize,
        input: &[u8],
        mut next: impl FnMut() -> usize,
    ) -> (Vec<(FrameKind, Vec<u8>)>, StreamStatus) {
        let mut s = StreamState::new(vec![0; capacity].into_boxed_slice());
        let mut at = 0;
        let mut out = Vec::new();
        loop {
            match inspect(&s) {
                StreamStatus::FrameReady(f) => {
                    out.push((f.kind, payload(&s, f).to_vec()));
                    consume(&mut s, f);
                }
                StreamStatus::NeedBytes if at == input.len() => end(&mut s),
                StreamStatus::NeedBytes => {
                    let room = spare(&mut s);
                    assert!(
                        !room.is_empty(),
                        "incomplete frame with no room to finish it"
                    );
                    let n = next().min(room.len()).min(input.len() - at);
                    room[..n].copy_from_slice(&input[at..at + n]);
                    commit(&mut s, n).unwrap();
                    at += n;
                }
                done => return (out, done),
            }
        }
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
            let kind = parse_header(&frame(kind, &[])).unwrap().kind;
            expect.push((kind, body));
        }
        bytes.extend(end_frame());
        expect.push((FrameKind::End, vec![]));
        (bytes, expect)
    }

    #[test]
    fn frames_are_identical_across_chunk_boundaries_and_capacities() {
        let (bytes, expect) = sample();
        for capacity in [MAX_FRAME, MAX_FRAME + 1, 2 * MAX_FRAME] {
            assert_eq!(
                run(capacity, &bytes, || 1),
                (expect.clone(), StreamStatus::Ended)
            );
            for seed in 0..20 {
                for max in [7, 100, 4096, 3 * MAX_FRAME] {
                    let got = run(capacity, &bytes, chunks(seed, max));
                    assert_eq!(
                        got,
                        (expect.clone(), StreamStatus::Ended),
                        "seed {seed} max {max}"
                    );
                }
            }
        }
    }

    #[test]
    fn an_unconsumed_frame_stays_put_while_more_bytes_arrive() {
        let mut s = StreamState::new(vec![0; MAX_FRAME + 16].into_boxed_slice());
        let bytes = [frame(4, b"first"), frame(4, b"second")].concat();
        spare(&mut s)[..bytes.len()].copy_from_slice(&bytes);
        commit(&mut s, bytes.len()).unwrap();
        let StreamStatus::FrameReady(first) = inspect(&s) else {
            panic!()
        };
        assert_eq!(inspect(&s), StreamStatus::FrameReady(first));
        assert_eq!(payload(&s, first), b"first");
        consume(&mut s, first);
        let StreamStatus::FrameReady(second) = inspect(&s) else {
            panic!()
        };
        // The tail moves to the front; the held frame still reads correctly.
        let room = spare(&mut s).len();
        assert_eq!(room, MAX_FRAME + 16 - frame(4, b"second").len());
        assert_eq!(payload(&s, second), b"second");
    }

    #[test]
    fn a_full_buffer_offers_no_room_until_its_frame_is_consumed() {
        let mut s = StreamState::new(vec![0; MAX_FRAME].into_boxed_slice());
        let bytes = frame(4, &vec![1; MAX_PAYLOAD]);
        spare(&mut s).copy_from_slice(&bytes);
        commit(&mut s, MAX_FRAME).unwrap();
        assert!(spare(&mut s).is_empty());
        assert_eq!(commit(&mut s, 1), Err(StreamError::Overfilled));
        let StreamStatus::FrameReady(f) = inspect(&s) else {
            panic!()
        };
        consume(&mut s, f);
        assert_eq!(spare(&mut s).len(), MAX_FRAME);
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
            let (_, status) = run(MAX_FRAME, input, || 5);
            assert_eq!(status, StreamStatus::Invalid(error));
        }
        assert_eq!(
            run(MAX_FRAME, &[], || 1).1,
            StreamStatus::Invalid(StreamError::MissingEnd)
        );
    }

    #[test]
    fn the_stream_waits_for_eof_after_its_end_frame() {
        let mut s = StreamState::new(vec![0; MAX_FRAME].into_boxed_slice());
        let bytes = end_frame();
        spare(&mut s)[..bytes.len()].copy_from_slice(&bytes);
        commit(&mut s, bytes.len()).unwrap();
        let StreamStatus::FrameReady(f) = inspect(&s) else {
            panic!()
        };
        consume(&mut s, f);
        assert_eq!(inspect(&s), StreamStatus::NeedBytes);
        end(&mut s);
        assert_eq!(inspect(&s), StreamStatus::Ended);
        assert!(spare(&mut s).is_empty());
        assert_eq!(commit(&mut s, 0), Err(StreamError::InputAfterEof));
    }

    #[test]
    fn an_absent_stream_has_ended_but_only_a_stream_without_input_can_be_absent() {
        let new = || StreamState::new(vec![0; MAX_FRAME].into_boxed_slice());
        let mut s = new();
        absent(&mut s).unwrap();
        assert_eq!(inspect(&s), StreamStatus::Ended);
        assert!(spare(&mut s).is_empty());
        assert_eq!(absent(&mut s), Err(StreamError::AbsentAfterInput));

        let mut ended = new();
        end(&mut ended);
        assert_eq!(absent(&mut ended), Err(StreamError::AbsentAfterInput));

        // Bytes already consumed still count: the stream existed, and its End is missing.
        let mut fed = new();
        let bytes = frame(4, b"rows");
        spare(&mut fed)[..bytes.len()].copy_from_slice(&bytes);
        commit(&mut fed, bytes.len()).unwrap();
        let StreamStatus::FrameReady(f) = inspect(&fed) else {
            panic!()
        };
        consume(&mut fed, f);
        assert_eq!(absent(&mut fed), Err(StreamError::AbsentAfterInput));
    }
}
