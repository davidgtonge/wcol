use super::*;
use wcol_engine::for_v2::spill::{decode_run_put_open, decode_run_read_open};

const PART: usize = RUN_PART_BYTES;
/// v2's spill write size with hosting's `io_bytes`.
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

/// Take the waiting put, checking its key and length, and complete it.
fn take_put(spill: &mut Spill, run: u64) -> (Put, Next) {
    assert_eq!(spill.op_code(), SPILL_OP_RUN_PUT);
    let plan = decode_run_put_open(spill.plan()).unwrap();
    assert_eq!(plan.object_key, run_object_key(SESSION, run));
    assert_eq!(plan.byte_length, spill.part().len() as u64);
    let put = Put {
        part: plan.part,
        last: plan.last,
        body: spill.part().to_vec(),
    };
    (put, spill.complete(true).unwrap())
}

/// Write `data` to `run` in `chunk`-byte writes, as v2 does, then seal it: the puts the host
/// received, in order.
fn write_run(spill: &mut Spill, run: u64, data: &[u8], chunk: usize) -> Vec<Put> {
    let mut puts = Vec::new();
    for piece in data.chunks(chunk) {
        let mut at = 0;
        while at < piece.len() {
            at += spill.write(run, &piece[at..]).unwrap();
            if spill.op_code() != 0 {
                let (put, next) = take_put(spill, run);
                assert_eq!(next, Next::Continue);
                puts.push(put);
            }
        }
    }
    spill.seal(run).unwrap();
    let (put, next) = take_put(spill, run);
    assert_eq!(next, Next::Host);
    puts.push(put);
    assert_eq!(spill.op_code(), SPILL_OP_RUN_COMMIT);
    assert_eq!(spill.complete(true).unwrap(), Next::Done);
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
        let mut spill = Spill::new(SESSION);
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
        assert_eq!(spill.runs_sealed(), 1);
    }
}

#[test]
fn writes_that_straddle_a_part_boundary_split_across_parts() {
    // 3 MiB writes do not divide a 5 MiB part.
    let data = bytes(3 * PART / 2 * 2 + 12345);
    let mut spill = Spill::new(SESSION);
    let puts = write_run(&mut spill, 1, &data, 3 * 1024 * 1024);
    assert_eq!(puts.len(), 4);
    assert!(puts[..3].iter().all(|p| p.body.len() == PART));
    assert_eq!(
        puts.into_iter().flat_map(|p| p.body).collect::<Vec<_>>(),
        data
    );
}

#[test]
fn a_read_names_the_sealed_runs_length_until_it_is_discarded() {
    let mut spill = Spill::new(SESSION);
    write_run(&mut spill, 4, &bytes(PART + 99), WRITE);
    write_run(&mut spill, 5, &bytes(10), WRITE);
    spill.read(4, 4096, 1000).unwrap();
    assert_eq!(spill.op_code(), SPILL_OP_RUN_READ);
    let plan = decode_run_read_open(spill.plan()).unwrap();
    assert_eq!(plan.object_key, run_object_key(SESSION, 4));
    assert_eq!(
        (plan.byte_length, plan.offset, plan.length),
        ((PART + 99) as u64, 4096, 1000)
    );
    assert!(spill.part().is_empty());
    assert_eq!(spill.complete(true).unwrap(), Next::Done);
    spill.discard(4);
    assert!(spill.read(4, 0, 1).is_err());
    spill.read(5, 0, 10).unwrap();
    assert_eq!(spill.runs_sealed(), 2);
}

#[test]
fn a_failed_host_operation_fails_the_waiting_one() {
    let mut spill = Spill::new(SESSION);
    spill.write(1, &bytes(10)).unwrap();
    spill.seal(1).unwrap();
    assert_eq!(spill.complete(false).unwrap(), Next::Failed);
    assert_eq!(spill.op_code(), 0);
    assert!(spill.complete(true).is_err());
}

#[test]
fn runs_out_of_order_are_errors() {
    let mut spill = Spill::new(SESSION);
    spill.write(1, &bytes(10)).unwrap();
    assert!(spill.write(2, &bytes(10)).is_err());
    assert!(spill.seal(2).is_err());
    assert!(spill.read(1, 0, 1).is_err(), "not sealed yet");
    assert!(Spill::new(SESSION).seal(1).is_err(), "never written");
}
