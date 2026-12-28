//! Failures: corrupt runs, input no reducer takes, the host's and the allocator's refusals.

use std::ops::Range;

use crate::alloc::{live_bytes, LIMIT};
use crate::host::{
    config, run, run_tampered, FailWhen, Host, ReadAt, Request, Tamper, AS_ASKED, INTACT, NEVER,
};
use crate::inputs::{grouped_schema, input, int_stat, Keys, Rng};
use crate::partials::{frames_of, PartialAggSpec, PartialGroup, PartialSnapshot, PartialStat};
use wcol_aggregate::agg::{Agg, AggError};
use wcol_aggregate::frame::DecodeError;
use wcol_aggregate::schema::{AggKind, AggSpec, Schema};
use wcol_aggregate::stream::{FrameKind, StreamError, HEADER_BYTES, MAX_FRAME};
use wcol_aggregate::table::Batch;
use wcol_aggregate::{
    frame, input_lend, input_reclaim, schema, step, Action, Config, Error, Event, Reducer,
};
use wcol_data::wcs::{encode_frame, FRAME_DATA_BATCH, FRAME_END, FRAME_PARTIAL};

#[test]
fn a_corrupt_run_fails_the_reducer() {
    let mut rng = Rng(5);
    let keys = Keys::Strings;
    let (bytes, _) = input(&mut rng, keys, 2, 100, 400);
    let attempt = |tamper: Tamper| {
        let mut c = config(keys.schema(), 1, 20, 0);
        c.key_bytes = keys.schema().max_key_bytes();
        run_tampered(c, vec![bytes.clone()], 3, 1_000, NEVER, tamper, AS_ASKED)
    };
    assert!(attempt(INTACT).is_ok());
    // Run 0's first segment's header or blocks, or its last segment's last block, changed in
    // place: the run keeps its length.
    let cases: [(Tamper, &str); 4] = [
        (
            |run, b, _| {
                if run == 0 {
                    b[5] ^= 1;
                }
            },
            "a changed header",
        ),
        (
            |run, b, _| {
                if run == 0 {
                    set_payload(b, HEADER, u32::MAX);
                }
            },
            "a block longer than a buffer holds",
        ),
        (
            |run, b, writes| {
                if run == 0 {
                    let last = blocks(b, writes).pop().unwrap();
                    set_payload(b, last.start, (last.len() - BLOCK_HEAD + 1) as u32);
                }
            },
            "a block past its segment's end",
        ),
        (
            |run, b, _| {
                if run == 0 {
                    b[HEADER + BLOCK_HEAD + 5] ^= 1;
                }
            },
            "a changed bit of a block",
        ),
    ];
    for (tamper, case) in cases {
        assert_eq!(attempt(tamper).err(), Some(Error::CorruptRun(0)), "{case}");
    }
    // Numeric groups' blocks are LZ4: a changed bit of one's payload is caught before it is
    // decoded. Two of run 0's swapped in their segment: each passed its check where it was
    // written, so only its place gives the swap away, whatever their lengths. A block does not
    // know its segment, so a block moved into another segment's place is not caught.
    let lz4_cases: [(Tamper, &str); 2] = [
        (
            |run, b, writes| {
                if run == 0 {
                    let first = blocks(b, writes)[0].start;
                    assert_eq!(b[first + 12], LZ4, "an LZ4 block");
                    b[first + BLOCK_HEAD + 9] ^= 1;
                }
            },
            "a changed bit of an LZ4 block",
        ),
        (
            |run, b, writes| {
                if run == 0 {
                    let blocks = blocks(b, writes);
                    // A write that opens a segment starts with its header before its block.
                    let second = (1..blocks.len())
                        .find(|&i| writes[i].start == blocks[i].start)
                        .expect("two blocks in a segment");
                    let (one, two) = (&blocks[second - 1], &blocks[second]);
                    assert_eq!((b[one.start + 12], b[two.start + 12]), (LZ4, LZ4));
                    b[one.start..two.end].rotate_left(one.len());
                }
            },
            "two LZ4 blocks swapped",
        ),
    ];
    let (bytes, _) = input(&mut rng, Keys::Numeric, 2, 100, 120);
    let c = config(Keys::Numeric.schema(), 1, 20, 0);
    let intact = run_tampered(
        c.clone(),
        vec![bytes.clone()],
        3,
        1_000,
        NEVER,
        INTACT,
        AS_ASKED,
    );
    assert!(intact.is_ok());
    for (tamper, case) in lz4_cases {
        let got = run_tampered(
            c.clone(),
            vec![bytes.clone()],
            3,
            1_000,
            NEVER,
            tamper,
            AS_ASKED,
        );
        assert_eq!(got.err(), Some(Error::CorruptRun(0)), "{case}");
    }
}

#[test]
fn a_corrupt_block_past_the_first_is_caught_in_the_rebuild() {
    // The last byte of run 0 changed: found only once earlier groups of the run were taken,
    // from its earlier blocks or from the last block's buffer.
    let last: Tamper = |run, b, _| {
        if run == 0 {
            *b.last_mut().unwrap() ^= 1;
        }
    };
    // Numeric groups through buffers of under two groups: the last block arrives after refills.
    let mut rng = Rng(15);
    let (bytes, _) = input(&mut rng, Keys::Numeric, 2, 100, 120);
    let c = config(Keys::Numeric.schema(), 1, 20, 100);
    let got = run_tampered(c, vec![bytes], 3, 1_000, NEVER, last, AS_ASKED);
    assert_eq!(got.err(), Some(Error::CorruptRun(0)), "after refills");
    // A string-keyed run that fits one buffer: the last block follows others in it.
    let (bytes, _) = input(&mut rng, Keys::Strings, 2, 100, 400);
    let mut c = config(Keys::Strings.schema(), 1, 20, 0);
    c.key_bytes = Keys::Strings.schema().max_key_bytes();
    let got = run_tampered(c, vec![bytes], 3, 1_000, NEVER, last, AS_ASKED);
    assert_eq!(got.err(), Some(Error::CorruptRun(0)), "within a block");
}

/// Bytes of a segment's header for a schema of [`KINDS`]: its key framing and check, the place
/// of its partition's previous segment, and two for each of its eight state columns (COUNT's
/// count, each integer SUM and MAX's count and value, and the three float states).
const HEADER: usize = 8 + 32 + 2 * 8;

/// Bytes of a block's head: its check, group count, payload length and encoding.
const BLOCK_HEAD: usize = 13;

/// The encoding of a payload stored as LZ4.
const LZ4: u8 = 1;

/// Where each block of the run `b`, written as `writes`, lies: each write is a block, after its
/// segment's header for a segment's first.
fn blocks(b: &[u8], writes: &[Range<usize>]) -> Vec<Range<usize>> {
    let payload = |at: usize| u32::from_le_bytes(b[at + 8..at + 12].try_into().unwrap()) as usize;
    let block = |w: &Range<usize>| match BLOCK_HEAD + payload(w.start) == w.len() {
        true => w.clone(),
        false => w.start + HEADER..w.end,
    };
    writes.iter().map(block).collect()
}

/// Make the block at `at` say its payload is `len` bytes.
fn set_payload(b: &mut [u8], at: usize, len: u32) {
    b[at + 8..at + 12].copy_from_slice(&len.to_le_bytes());
}

#[test]
fn a_block_read_from_an_earlier_offset_fails_the_reducer() {
    // Numeric groups through buffers of a longest block: a read from an earlier offset gives
    // bytes that fail their block's check, or, were they a block's, its order.
    let least = Config::min_io_bytes(&Keys::Numeric.schema());
    let mut rng = Rng(15);
    let (bytes, _) = input(&mut rng, Keys::Numeric, 2, 100, 120);
    let c = config(Keys::Numeric.schema(), 1, 20, 0);
    assert_eq!(c.io_bytes, least);
    let attempt = |read_at: ReadAt| {
        run_tampered(
            c.clone(),
            vec![bytes.clone()],
            3,
            1_000,
            NEVER,
            INTACT,
            read_at,
        )
    };
    assert!(attempt(AS_ASKED).is_ok());
    // Run 0's reads after its second read the second's bytes again.
    let replay: ReadAt = |run, offset| {
        let least = Config::min_io_bytes(&Keys::Numeric.schema());
        match run == 0 && offset > least {
            true => least,
            false => offset,
        }
    };
    assert_eq!(attempt(replay).err(), Some(Error::CorruptRun(0)));
}

#[test]
fn a_key_longer_than_any_group_fails_the_reducer() {
    // With a sketch, a row whose sketch is empty has room for a key past the longest: one
    // whose row fills a frame with longest sketches.
    let specs = vec![AggSpec {
        kind: AggKind::ApproxDistinct,
        column: 1,
        agg: Agg::Sketch,
    }];
    let schema = Schema::new(1, 0, 1, specs).unwrap();
    let longest = schema.max_key_bytes() - schema.key_fixed();
    let mut key = vec![0; schema.max_key_bytes()];
    let value = vec![b'k'; longest];
    let len = schema::put_key(&schema, &[schema::Part::Bytes(&value)], &mut key).unwrap();
    // One byte more: the string's length, after the mask, and its bytes.
    let mut over = key[..len].to_vec();
    over[4..8].copy_from_slice(&(longest as u32 + 1).to_be_bytes());
    over.push(b'k');
    let batch = Batch {
        key_offsets: &[0, over.len() as u32],
        keys: &over,
        // Not a key of the schema: a frame rejects it whatever its hash.
        hashes: &[0],
        rows: &[0, 0],
        sketches: &[],
    };
    let mut frame = vec![0; 2 * MAX_FRAME];
    let n = frame::encode(&mut frame, &schema, frame::Label::NONE, 0, batch);
    let e = encode_frame(FRAME_END, 0, &[], &mut frame[n..]).unwrap();
    let c = config(schema, 1, 10, 0);
    assert_eq!(
        run(c, vec![frame[..n + e].to_vec()], 1, 1_000, NEVER).err(),
        Some(Error::Decode {
            stream: 0,
            error: DecodeError::Key
        })
    );
}

#[test]
fn failures_are_terminal_and_explicit() {
    let mut rng = Rng(9);
    let (bytes, _) = input(&mut rng, Keys::Numeric, 2, 50, 40);
    let attempt = |bytes: Vec<u8>, groups, fail| {
        let c = config(grouped_schema(), 1, groups, 4);
        run(c, vec![bytes], 5, 1_000, fail)
    };

    // Truncated mid-frame.
    let cut = bytes[..bytes.len() - 40].to_vec();
    assert!(matches!(
        attempt(cut, 1_000, NEVER),
        Err(Error::Stream {
            stream: 0,
            error: StreamError::Truncated
        })
    ));

    // A corrupt frame magic.
    let mut bad = bytes.clone();
    bad[HEADER_BYTES] ^= 0xff;
    assert_eq!(
        attempt(bad, 1_000, NEVER).err(),
        Some(Error::Decode {
            stream: 0,
            error: DecodeError::Header
        })
    );

    // A frame kind the reducer does not take.
    let mut data = vec![0; HEADER_BYTES + 1];
    encode_frame(FRAME_DATA_BATCH, 0, &[1], &mut data).unwrap();
    assert_eq!(
        attempt(data, 1_000, NEVER).err(),
        Some(Error::UnexpectedFrame {
            stream: 0,
            kind: FrameKind::DataBatch
        })
    );

    // Each kind of operation failing, with a one-group table so every kind is issued.
    let kinds: [FailWhen; 4] = [
        |q| matches!(q, Request::Write { .. }),
        |q| matches!(q, Request::Read { .. }),
        |q| matches!(q, Request::Output { .. }),
        |q| matches!(q, Request::Seal { .. }),
    ];
    for fail in kinds {
        assert!(matches!(attempt(bytes.clone(), 1, fail), Err(Error::Io(_))));
    }
}

#[test]
fn an_overflowing_sum_fails_the_reducer() {
    let specs = vec![AggSpec {
        kind: AggKind::Sum,
        column: 1,
        agg: Agg::SumInt,
    }];
    let schema = Schema::new(0, 0, 0, specs).unwrap();
    let big = PartialStat {
        sum_i: i128::MAX,
        ..int_stat(1, 0)
    };
    let snap = PartialSnapshot {
        grouped: false,
        order_groups_by_count: false,
        limit: u32::MAX,
        offset: 0,
        passed_rows: 0,
        aggs: vec![PartialAggSpec {
            kind: AggKind::Sum,
            column: 1,
        }],
        groups: vec![PartialGroup {
            key: vec![],
            stats: vec![big],
        }],
        key_len: 0,
        key_float_mask: 0,
        key_string_mask: 0,
    };
    let payload = &frames_of(&schema, &snap).unwrap()[0];
    let mut frame = vec![0; MAX_FRAME];
    let n = encode_frame(FRAME_PARTIAL, 0, payload, &mut frame).unwrap();
    let mut bytes = [&frame[..n], &frame[..n]].concat();
    let e = encode_frame(FRAME_END, 0, &[], &mut frame).unwrap();
    bytes.extend_from_slice(&frame[..e]);
    let c = config(schema, 1, 1, 4);
    assert_eq!(
        run(c, vec![bytes], 1, 100, NEVER).err(),
        Some(Error::Aggregate(AggError::Overflow))
    );
}

#[test]
fn a_refused_growth_fails_the_reducer_out_of_memory() {
    let mut rng = Rng(5);
    let (bytes, _) = input(&mut rng, Keys::Numeric, 4, 150, 120);
    let mut r = Reducer::new(config(grouped_schema(), 1, 50, 16)).unwrap();
    let mut host = Host {
        fed: vec![0],
        ended: vec![false],
        inputs: vec![bytes],
        rng: Rng(1),
        max_chunk: 1_000,
        cut: false,
        carries: 0,
    };
    let mut event = Event::Poll;
    let error = loop {
        // The reducer may take nothing more than it opened with.
        LIMIT.with(|limit| limit.set(live_bytes()));
        let action = step(&mut r, event);
        LIMIT.with(|limit| limit.set(isize::MAX));
        match action {
            Action::NeedInput => event = host.feed(&mut r).expect("input for the reducer"),
            // Granted: the allocation the growth makes is what fails.
            Action::Grow { op, .. } => event = Event::Done(op),
            Action::Failed(error) => break error,
            other => panic!("the table grows before anything else: {other:?}"),
        }
    };
    assert_eq!(error, Error::OutOfMemory);
    assert!(matches!(
        step(&mut r, Event::Poll),
        Action::Failed(Error::OutOfMemory)
    ));
}

#[test]
fn a_refused_carry_fails_the_reducer_out_of_memory() {
    let mut rng = Rng(5);
    let (bytes, _) = input(&mut rng, Keys::Numeric, 4, 150, 120);
    let mut r = Reducer::new(config(grouped_schema(), 1, 50, 16)).unwrap();
    assert!(matches!(step(&mut r, Event::Poll), Action::NeedInput));
    // A buffer that ends just past the first frame's header.
    let cut = HEADER_BYTES + 1;
    input_lend(&mut r, 0, bytes[..cut].into(), cut, frame::Origin::Outside).unwrap();
    assert!(matches!(step(&mut r, Event::Poll), Action::NeedInput));
    LIMIT.with(|limit| limit.set(live_bytes()));
    let reclaimed = input_reclaim(&mut r, 0);
    LIMIT.with(|limit| limit.set(isize::MAX));
    assert!(reclaimed.is_some(), "the host gets its buffer back");
    assert!(matches!(
        step(&mut r, Event::Poll),
        Action::Failed(Error::OutOfMemory)
    ));
}
