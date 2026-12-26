use super::*;
use crate::transport::spill::{
    decode_run_put_open, decode_run_read_open, HostAnswer, RUN_PART_BYTES,
};

const PART: usize = RUN_PART_BYTES;
const R2: RunParts = RunParts::Equal(PART);
/// The reducer's spill write size with hosting's `io_bytes`.
const WRITE: usize = 256 * 1024;
const SESSION: u64 = 3;

fn bytes(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i * 31 + i / 997) as u8).collect()
}

/// A put the host received: part number, `last`, and its body.
#[derive(Debug, PartialEq)]
struct Put {
    part: u32,
    last: bool,
    body: Vec<u8>,
}

/// Take the waiting put, checking its key and length, and complete it: its body is the part
/// buffer, or `written`, the reducer's pending write, when every write is a part.
fn take_put(spill: &mut Spill, run: u64, written: &[u8]) -> (Put, Next) {
    assert_eq!(spill.op_code(), SPILL_OP_RUN_PUT);
    let plan = decode_run_put_open(spill.plan()).unwrap();
    assert_eq!(plan.object_key, run_object_key(SESSION, run));
    assert_eq!(plan.byte_length, spill.part(written).len() as u64);
    let put = Put {
        part: plan.part,
        last: plan.last,
        body: spill.part(written).to_vec(),
    };
    (put, spill.complete(HostAnswer::run(true)).unwrap())
}

/// Write `data` to `run` in `chunk`-byte writes, as the reducer does, then seal it: the puts the
/// host received, in order.
fn write_run(spill: &mut Spill, run: u64, data: &[u8], chunk: usize) -> Vec<Put> {
    let mut puts = Vec::new();
    for piece in data.chunks(chunk) {
        let mut at = 0;
        while at < piece.len() {
            at += spill.write(run, &piece[at..]).unwrap();
            if spill.op_code() != 0 {
                let (put, next) = take_put(spill, run, &[]);
                assert_eq!(next, Next::Continue);
                puts.push(put);
            }
        }
    }
    spill.seal(run).unwrap();
    let (put, next) = take_put(spill, run, &[]);
    assert_eq!(next, Next::Host);
    puts.push(put);
    assert_eq!(spill.op_code(), SPILL_OP_RUN_COMMIT);
    assert_eq!(spill.complete(HostAnswer::run(true)).unwrap(), Next::Done);
    assert_eq!(spill.op_code(), 0);
    puts
}

#[test]
fn parts_are_equal_and_full_but_the_last_which_is_never_empty() {
    for (len, sizes) in [
        (1000, vec![1000]),
        (PART, vec![PART]),
        (PART + 1, vec![PART, 1]),
        (2 * PART, vec![PART, PART]),
        (2 * PART + PART / 2, vec![PART, PART, PART / 2]),
    ] {
        let data = bytes(len);
        let mut spill = Spill::new(SESSION, R2);
        let puts = write_run(&mut spill, 7, &data, WRITE);
        let got: Vec<_> = puts.iter().map(|p| p.body.len()).collect();
        assert_eq!(got, sizes, "run of {len} bytes");
        for (i, put) in puts.iter().enumerate() {
            assert_eq!(put.part, i as u32 + 1);
            assert_eq!(put.last, i + 1 == puts.len());
        }
        assert_eq!(
            puts.into_iter().flat_map(|p| p.body).collect::<Vec<_>>(),
            data
        );
    }
}

#[test]
fn writes_that_straddle_a_part_boundary_split_across_parts() {
    // 3 MiB writes do not divide a 5 MiB part.
    let data = bytes(3 * PART / 2 * 2 + 12345);
    let mut spill = Spill::new(SESSION, R2);
    let puts = write_run(&mut spill, 1, &data, 3 * 1024 * 1024);
    assert_eq!(puts.len(), 4);
    assert!(puts[..3].iter().all(|p| p.body.len() == PART));
    assert_eq!(
        puts.into_iter().flat_map(|p| p.body).collect::<Vec<_>>(),
        data
    );
}

#[test]
fn a_read_names_its_segments_end() {
    let mut spill = Spill::new(SESSION, R2);
    write_run(&mut spill, 4, &bytes(PART + 99), WRITE);
    write_run(&mut spill, 5, &bytes(10), WRITE);
    spill.read(4, 4096, 1000, 9000).unwrap();
    assert_eq!(spill.op_code(), SPILL_OP_RUN_READ);
    let plan = decode_run_read_open(spill.plan()).unwrap();
    assert_eq!(plan.object_key, run_object_key(SESSION, 4));
    assert_eq!((plan.until, plan.offset, plan.length), (9000, 4096, 1000));
    assert!(spill.part(&[]).is_empty());
    assert_eq!(spill.complete(HostAnswer::run(true)).unwrap(), Next::Done);
    spill.read(5, 0, 10, 10).unwrap();
}

#[test]
fn a_failed_host_operation_fails_the_waiting_one() {
    let mut spill = Spill::new(SESSION, R2);
    spill.write(1, &bytes(10)).unwrap();
    spill.seal(1).unwrap();
    assert_eq!(
        spill.complete(HostAnswer::run(false)).unwrap(),
        Next::Failed
    );
    assert_eq!(spill.op_code(), 0);
    assert!(spill.complete(HostAnswer::run(true)).is_err());
}

/// A read answered as a growth, or a growth as a read, is the host's bug, whatever it says of it.
#[test]
fn an_answer_to_another_operation_is_a_bug() {
    let plan = GrowPlan {
        extra_bytes: 1,
        temporary_bytes: 0,
        or_spill_rows: false,
    };
    for ok in [true, false] {
        let mut spill = Spill::new(SESSION, R2);
        spill.read(1, 0, 1, 1).unwrap();
        let error = spill.complete(HostAnswer::growth(ok)).unwrap_err();
        assert_eq!(error.class(), ErrorClass::Bug, "{error}");
        spill.grow(plan);
        let error = spill.complete(HostAnswer::run(ok)).unwrap_err();
        assert_eq!(error.class(), ErrorClass::Bug, "{error}");
    }
}

#[test]
fn runs_out_of_order_are_errors() {
    let mut spill = Spill::new(SESSION, R2);
    spill.write(1, &bytes(10)).unwrap();
    assert!(spill.write(2, &bytes(10)).is_err());
    assert!(spill.seal(2).is_err());
    assert!(spill.read(1, 0, 1, 1).is_err(), "not sealed yet");
    assert!(Spill::new(SESSION, R2).seal(1).is_err(), "never written");
}

#[test]
fn on_a_host_that_takes_parts_of_any_size_each_write_is_a_part_from_the_reducers_block() {
    let mut spill = Spill::new(SESSION, RunParts::Any);
    let data = bytes(3 * WRITE + 77);
    let mut parts = Vec::new();
    for (i, write) in data.chunks(WRITE).enumerate() {
        // Nothing is taken into a buffer: the put reads the reducer's block, and completing it
        // completes the reducer's write.
        assert_eq!(spill.write(9, write).unwrap(), 0);
        let (put, next) = take_put(&mut spill, 9, write);
        assert_eq!(next, Next::Done);
        assert_eq!((put.part, put.last), (i as u32 + 1, false));
        parts.extend(put.body);
    }
    assert_eq!(parts, data);
    assert_eq!(spill.part.capacity(), 0, "no part buffer");
    // The seal only commits: every byte is already put.
    spill.seal(9).unwrap();
    assert_eq!(spill.op_code(), SPILL_OP_RUN_COMMIT);
    assert_eq!(spill.complete(HostAnswer::run(true)).unwrap(), Next::Done);
    spill.read(9, 0, 10, data.len() as u64).unwrap();
    let plan = decode_run_read_open(spill.plan()).unwrap();
    assert_eq!(plan.until, data.len() as u64);
}
