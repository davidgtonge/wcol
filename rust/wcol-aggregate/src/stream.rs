//! WCS1 framing for one input stream, Sans-I/O.
//!
//! The host gives the stream its bytes in one of two ways, then calls [`end`] when its
//! transport closes:
//! - it lends a buffer of them with [`lend`], and takes it back with [`reclaim`] once the
//!   stream has read every whole frame in it. Frames are read where they lie.
//! - or it copies them into [`spare`], and reports how many with [`commit`].
//!
//! The reader asks [`inspect`] for the frame at the read cursor, borrows its [`payload`] for as
//! long as it needs it, and calls [`consume`] once it is done with it.
//!
//! The stream's own buffer is linear and holds at least one maximal frame, so the first
//! unconsumed frame is always contiguous and is never copied out. It holds what the host
//! committed, and a frame a lent buffer's end cuts: [`reclaim`] carries the frame's start into
//! it, and the next [`lend`] completes it there, the only bytes a lent stream copies
//! ([`carried`]). Its bytes come before the lent buffer's. [`spare`] moves its unconsumed tail
//! to the front once fewer than [`MAX_FRAME`] bytes remain after the read cursor.
//!
//! A [`Frame`] holds no offset, only its header, so moving the tail cannot invalidate one the
//! reader holds. Nor can [`reclaim`]: it refuses a buffer while a whole frame in it is
//! unconsumed.
//!
//! This module knows nothing about payload contents, aggregation or memory policy, and
//! allocates nothing: [`StreamState::new`] takes its buffer, and the host lends the rest.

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
    /// The host committed more bytes than [`spare`] offered, or lent more than its buffer
    /// holds.
    Overfilled,
    /// The host committed or lent bytes after [`end`].
    InputAfterEof,
    /// The host reported a stream [`absent`] after it gave it bytes or ended it.
    AbsentAfterInput,
    /// The host committed or lent bytes while the stream still held the buffer it last lent.
    StillLent,
}

pub struct StreamState {
    /// The stream's own bytes.
    buf: Box<[u8]>,
    /// Start of the first unconsumed byte.
    read: usize,
    /// End of the committed bytes.
    write: usize,
    /// The buffer the host lent: its bytes follow `buf`'s.
    lent: Option<Lent>,
    life: Life,
    /// Bytes copied from lent buffers into `buf`.
    carried: u64,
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
            lent: None,
            life: Life::Unopened,
            carried: 0,
        }
    }
}

/// The unconsumed bytes at the read cursor: the stream's own, then the lent buffer's.
fn unread(s: &StreamState) -> &[u8] {
    match &s.lent {
        _ if s.read < s.write => &s.buf[s.read..s.write],
        Some(lent) => &lent.buf[lent.read..lent.len],
        None => &[],
    }
}

pub fn inspect(s: &StreamState) -> StreamStatus {
    let bytes = unread(s);
    match (s.life, bytes.is_empty()) {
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
    &unread(s)[HEADER_BYTES..HEADER_BYTES + frame.len]
}

/// Release `frame`, which must be the frame [`inspect`] last returned.
pub fn consume(s: &mut StreamState, frame: Frame) {
    debug_assert_eq!(inspect(s), StreamStatus::FrameReady(frame));
    let n = HEADER_BYTES + frame.len;
    if s.read < s.write {
        s.read += n;
        if s.read == s.write {
            s.read = 0;
            s.write = 0;
        }
        // Its own bytes may now have room to complete a frame the lent buffer continues.
        carry(s);
    } else if let Some(lent) = &mut s.lent {
        lent.read += n;
    }
    if frame.kind == FrameKind::End {
        s.life = match s.life {
            Life::Closed => Life::Ended,
            _ => Life::EndSeen,
        };
    }
}

/// Space the host may write into before [`commit`]. Empty only once the transport has ended
/// or a complete frame is buffered: an incomplete frame always has room to finish.
/// Empty too while a buffer is lent.
pub fn spare(s: &mut StreamState) -> &mut [u8] {
    if closed(s) || s.lent.is_some() {
        return &mut [];
    }
    compact(s);
    &mut s.buf[s.write..]
}

/// Move the unconsumed bytes to the front once fewer than a maximal frame's room is past the
/// read cursor, so a frame they start always has room to finish.
fn compact(s: &mut StreamState) {
    if s.read > 0 && s.buf.len() - s.read < MAX_FRAME {
        s.buf.copy_within(s.read..s.write, 0);
        s.write -= s.read;
        s.read = 0;
    }
}

/// Record that the host wrote `n` bytes at the start of [`spare`].
pub fn commit(s: &mut StreamState, n: usize) -> Result<(), StreamError> {
    if closed(s) {
        return Err(StreamError::InputAfterEof);
    }
    if s.lent.is_some() {
        return Err(StreamError::StillLent);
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

/// Lend the stream the host's next `len` bytes, at the start of `buf`, until [`reclaim`] gives
/// `buf` back. The rest of a frame the stream's own bytes end partway through is copied from
/// `buf` first.
pub fn lend(s: &mut StreamState, buf: Box<[u8]>, len: usize) -> Result<(), StreamError> {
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
    s.lent = Some(Lent { buf, read: 0, len });
    carry(s);
    Ok(())
}

/// The lent buffer back, once no whole frame in it is unconsumed, the start of a frame its end
/// cuts carried into the stream's own buffer. `None` while nothing is lent, or the stream has
/// more to read first: its own bytes, a whole frame in the buffer, or a bad header.
pub fn reclaim(s: &mut StreamState) -> Option<Box<[u8]>> {
    let lent = s.lent.as_ref()?;
    let rest = &lent.buf[lent.read..lent.len];
    if !rest.is_empty() {
        if s.read < s.write || frame_at(rest, false) != StreamStatus::NeedBytes {
            return None;
        }
        // A cut frame is shorter than a maximal one, which the stream's own buffer holds.
        s.buf[..rest.len()].copy_from_slice(rest);
        (s.read, s.write) = (0, rest.len());
        s.carried += rest.len() as u64;
    }
    s.lent.take().map(|lent| lent.buf)
}

/// Copy from the lent buffer the rest of a frame the stream's own bytes end partway through,
/// as far as they have room. They lack it only behind whole frames, so [`consume`] carries on
/// once those are read.
fn carry(s: &mut StreamState) {
    if s.lent.is_none() {
        return;
    }
    compact(s);
    let Some(lent) = &mut s.lent else {
        return;
    };
    while let Some(need) = cut(&s.buf[s.read..s.write]) {
        let n = need.min(lent.len - lent.read).min(s.buf.len() - s.write);
        if n == 0 {
            return;
        }
        s.buf[s.write..s.write + n].copy_from_slice(&lent.buf[lent.read..lent.read + n]);
        (s.write, lent.read) = (s.write + n, lent.read + n);
        s.carried += n as u64;
    }
}

/// The bytes the last frame of `bytes` lacks, if they end partway through one: to its header's
/// end while that is cut, else to its payload's. `None` on a frame boundary, or at a bad header,
/// which [`inspect`] reports.
fn cut(bytes: &[u8]) -> Option<usize> {
    let mut rest = bytes;
    while !rest.is_empty() {
        let Some(header) = rest.get(..HEADER_BYTES) else {
            return Some(HEADER_BYTES - rest.len());
        };
        let whole = HEADER_BYTES + parse_header(header).ok()?.len;
        if rest.len() < whole {
            return Some(whole - rest.len());
        }
        rest = &rest[whole..];
    }
    None
}

/// Bytes the stream has copied from lent buffers: the frames their ends cut.
pub fn carried(s: &StreamState) -> u64 {
    s.carried
}

/// The host's transport has closed; no more bytes will be committed or lent.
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

    /// [`run`], lending `input` in buffers of sizes from `next` instead, each reclaimed as soon
    /// as the stream needs bytes. Also the bytes the stream carried.
    fn run_lent(
        input: &[u8],
        mut next: impl FnMut() -> usize,
    ) -> (Vec<(FrameKind, Vec<u8>)>, StreamStatus, u64) {
        let mut s = StreamState::new(vec![0; MAX_FRAME].into_boxed_slice());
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
                    lend(&mut s, input[at..at + n].into(), n).unwrap();
                    at += n;
                }
                done => return (out, done, carried(&s)),
            }
        }
    }

    /// Lend `bytes` as a buffer of its own.
    fn lend_all(s: &mut StreamState, bytes: &[u8]) {
        lend(s, bytes.into(), bytes.len()).unwrap();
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
    fn lent_buffers_give_the_frames_copied_bytes_do() {
        let (bytes, expect) = sample();
        for seed in 0..20 {
            for max in [7, 100, 4096, 3 * MAX_FRAME] {
                let (frames, status, _) = run_lent(&bytes, chunks(seed, max));
                assert_eq!(
                    (frames, status),
                    (expect.clone(), StreamStatus::Ended),
                    "seed {seed} max {max}"
                );
            }
        }
    }

    /// Buffers cut only between frames are read where they lie: nothing is carried.
    #[test]
    fn a_buffer_of_whole_frames_is_read_in_place() {
        let (bytes, expect) = sample();
        let mut s = StreamState::new(vec![0; MAX_FRAME].into_boxed_slice());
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
        let mut s = StreamState::new(vec![0; MAX_FRAME].into_boxed_slice());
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

    /// A frame a buffer's end cuts is carried into the stream's own buffer and completed there
    /// from the next: its bytes are the only ones copied.
    #[test]
    fn a_frame_cut_by_a_buffers_end_is_carried() {
        let mut s = StreamState::new(vec![0; MAX_FRAME].into_boxed_slice());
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

    /// Committed frames may leave no room to complete one a lent buffer continues: it
    /// completes once they are read.
    #[test]
    fn a_frame_behind_committed_ones_completes_once_they_are_read() {
        let mut s = StreamState::new(vec![0; MAX_FRAME].into_boxed_slice());
        let (big, next) = (frame(4, &[1; MAX_PAYLOAD - 100]), frame(4, &[2; 1000]));
        let committed = [&big[..], &next[..40]].concat();
        spare(&mut s)[..committed.len()].copy_from_slice(&committed);
        commit(&mut s, committed.len()).unwrap();
        lend_all(&mut s, &next[40..]);
        assert_eq!(payload(&s, ready(&s)), &big[HEADER_BYTES..]);
        skip(&mut s);
        assert_eq!(payload(&s, ready(&s)), [2; 1000]);
        skip(&mut s);
        assert!(reclaim(&mut s).is_some());
    }

    #[test]
    fn the_host_cannot_give_bytes_while_a_buffer_is_lent_or_after_the_end() {
        let mut s = StreamState::new(vec![0; MAX_FRAME].into_boxed_slice());
        assert_eq!(
            lend(&mut s, vec![0; 4].into(), 5),
            Err(StreamError::Overfilled)
        );
        lend_all(&mut s, &frame(4, b"rows"));
        assert!(spare(&mut s).is_empty());
        assert_eq!(commit(&mut s, 0), Err(StreamError::StillLent));
        assert_eq!(
            lend(&mut s, frame(4, b"more").into(), 0),
            Err(StreamError::StillLent)
        );
        assert_eq!(absent(&mut s), Err(StreamError::AbsentAfterInput));
        end(&mut s);
        skip(&mut s);
        assert!(reclaim(&mut s).is_some());
        assert_eq!(
            lend(&mut s, vec![].into(), 0),
            Err(StreamError::InputAfterEof)
        );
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
            assert_eq!(run_lent(input, || 5).1, StreamStatus::Invalid(error));
        }
        assert_eq!(
            run(MAX_FRAME, &[], || 1).1,
            StreamStatus::Invalid(StreamError::MissingEnd)
        );
        assert_eq!(
            run_lent(&[], || 1).1,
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
