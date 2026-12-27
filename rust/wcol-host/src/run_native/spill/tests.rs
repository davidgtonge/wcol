use wcol_data::error::ErrorClass;

use wcol_exec::transport::spill::{encode_grow, encode_run_put_open, encode_run_read_open};

use super::*;

/// As a task whose growth is done has.
pub fn grown() -> Grown {
    Grown(())
}

/// `bytes`, lent as a put's or a read's.
fn lent(bytes: &mut [u8]) -> Lent {
    Lent::new(bytes.as_mut_ptr(), bytes.len()).unwrap()
}

fn put(spill: &mut Spill, key: &str, mut bytes: Vec<u8>) -> WcolResult<()> {
    spill.put(key, lent(&mut bytes))?.run()
}

fn read(spill: &Spill, key: &str, offset: u64, buf: &mut [u8]) -> WcolResult<()> {
    spill.read(key, offset, lent(buf))?.run()
}

/// Runs written one after another read back from their own extents, and a read past a run's
/// end, or of a run never written, fails.
#[test]
fn runs_read_back_from_their_extents() {
    let mut spill = Spill::default();
    put(&mut spill, "a", b"hello ".to_vec()).unwrap();
    put(&mut spill, "a", b"world".to_vec()).unwrap();
    put(&mut spill, "b", b"second".to_vec()).unwrap();
    assert_eq!(spill.bytes, 17);
    let mut buf = [0u8; 5];
    read(&spill, "a", 6, &mut buf).unwrap();
    assert_eq!(&buf, b"world");
    read(&spill, "b", 1, &mut buf).unwrap();
    assert_eq!(&buf, b"econd");
    let out_of_range = |key, offset| {
        let mut buf = [0u8; 5];
        let err = spill.read(key, offset, lent(&mut buf)).err().unwrap();
        let why = format!("read of run {key} at {offset}+5 is out of range");
        assert_eq!((err.class(), err.to_string()), (ErrorClass::Bug, why));
    };
    out_of_range("b", 2);
    out_of_range("b", u64::MAX);
    out_of_range("c", 0);
    // A run is one extent, so it cannot grow once another has started.
    let err = spill.put("a", lent(&mut [1])).err().unwrap();
    let why = "run a is written to after another run".to_string();
    assert_eq!((err.class(), err.to_string()), (ErrorClass::Bug, why));
    let err = Lent::new(std::ptr::null_mut(), 1).err().unwrap();
    let why = "a spill op lent no bytes".to_string();
    assert_eq!((err.class(), err.to_string()), (ErrorClass::Bug, why));
}

/// A growth holds its temporary bytes from its grant until the step that grows; a growth
/// refused is over at its answer.
#[test]
fn only_a_granted_growth_outlives_its_answer() {
    use SpillOp::{Asked, Granted, None, Out};
    assert!(Out.pending() && Asked.pending());
    assert!(!None.pending() && !Granted.pending());
    assert_eq!(SpillOp::grown(Grant::Granted), Granted);
    assert_eq!(SpillOp::grown(Grant::Refused), None);
}

/// Ops are placed when they are taken and may run later, in any order, on any thread: a put
/// placed after another lands after it, and the file is made by whichever runs first.
#[test]
fn placed_ops_run_in_any_order_on_any_thread() {
    let mut spill = Spill::default();
    let (mut first, mut second) = (vec![1u8; 4096], vec![2u8; 100]);
    let ops = [
        spill.put("a", lent(&mut first)).unwrap(),
        spill.put("a", lent(&mut second)).unwrap(),
    ];
    std::thread::scope(|scope| {
        for op in ops.into_iter().rev() {
            scope.spawn(move || op.run()).join().unwrap().unwrap();
        }
    });
    let mut back = vec![0u8; 4196];
    read(&spill, "a", 0, &mut back).unwrap();
    assert!(back[..4096].iter().all(|&b| b == 1) && back[4096..].iter().all(|&b| b == 2));
    assert_eq!(spill.bytes, 4196);
}

/// Storage that fails a put or a read is not the engine's bug: the op fails as one another
/// attempt may finish, and says why.
#[test]
fn a_spill_file_that_fails_may_be_retried() {
    let mut spill = Spill::default();
    put(&mut spill, "a", vec![1; 8]).unwrap();
    spill.file.file().unwrap().set_len(4).unwrap();
    let cut = read(&spill, "a", 0, &mut [0; 8]).unwrap_err();
    assert!(cut.as_str().starts_with("spill read at 0: "), "{cut}");

    // Any file opened for reads alone: this test's own program.
    let unwritable = File::open(std::env::current_exe().unwrap()).unwrap();
    let mut spill = Spill {
        file: Arc::new(RunFile(OnceLock::from(unwritable))),
        ..Spill::default()
    };
    let refused = put(&mut spill, "a", vec![1; 8]).unwrap_err();
    assert!(
        refused.as_str().starts_with("spill write at 0: "),
        "{refused}"
    );
    assert_eq!(
        [cut, refused].map(|err| err.class()),
        [ErrorClass::Retryable; 2]
    );
}

/// A growth and a commit are the host's own to answer, a put and a read go to the I/O pool, each
/// as its payload says, and any other op, or a payload cut short, is refused.
#[test]
fn each_spill_op_has_its_step() {
    let grow = GrowPlan {
        extra_bytes: 1,
        temporary_bytes: 2,
        or_spill_rows: true,
    };
    let payload = encode_grow(grow);
    let step = spill_step(SPILL_OP_GROW, &payload).unwrap();
    assert!(matches!(step, SpillStep::Grow(plan) if plan == grow));
    assert!(spill_step(SPILL_OP_GROW, &payload[1..]).is_err());

    let step = spill_step(SPILL_OP_RUN_COMMIT, &[]).unwrap();
    assert!(matches!(step, SpillStep::Commit));

    let payload = encode_run_put_open(&RunPutPlan {
        object_key: "a".into(),
        part: 1,
        last: true,
        byte_length: 3,
    })
    .unwrap();
    let step = spill_step(SPILL_OP_RUN_PUT, &payload).unwrap();
    let SpillStep::Run(RunOp::Put(put)) = step else {
        panic!("{step:?}");
    };
    assert_eq!((put.object_key.as_str(), put.byte_length), ("a", 3));
    assert!(spill_step(SPILL_OP_RUN_PUT, &payload[1..]).is_err());

    let payload = encode_run_read_open(&RunReadPlan {
        object_key: "b".into(),
        until: 9,
        offset: 4,
        length: 5,
    })
    .unwrap();
    let step = spill_step(SPILL_OP_RUN_READ, &payload).unwrap();
    let SpillStep::Run(RunOp::Read(read)) = step else {
        panic!("{step:?}");
    };
    let named = (read.object_key.as_str(), read.offset, read.length);
    assert_eq!(named, ("b", 4, 5));
    assert!(spill_step(SPILL_OP_RUN_READ, &payload[1..]).is_err());

    for unknown in [0, u8::MAX] {
        assert!(spill_step(unknown, &[]).is_err());
    }
}
