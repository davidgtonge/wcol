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
    let mut s = StreamState::default();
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
    let mut s = StreamState::default();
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
    let mut s = StreamState::default();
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
    let mut s = StreamState::default();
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
    let mut s = StreamState::default();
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
    let mut s = StreamState::default();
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
    let mut s = StreamState::default();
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
    let mut s = StreamState::default();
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
    let mut s = StreamState::default();
    absent(&mut s).unwrap();
    assert_eq!(inspect(&s), StreamStatus::Ended);
    assert_eq!(absent(&mut s), Err(StreamError::AbsentAfterInput));

    let mut ended = StreamState::default();
    end(&mut ended);
    assert_eq!(absent(&mut ended), Err(StreamError::AbsentAfterInput));

    // Bytes already consumed still count: the stream existed, and its End is missing.
    let mut fed = StreamState::default();
    lend_all(&mut fed, &frame(4, b"rows"));
    skip(&mut fed);
    assert_eq!(absent(&mut fed), Err(StreamError::AbsentAfterInput));
}
