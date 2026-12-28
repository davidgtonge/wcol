use wcol_data::error::ErrorClass;

use super::*;

/// As a task whose growth is done has.
pub fn grown() -> Grown {
    Grown(())
}

/// `bytes`, in a block that has others on both sides.
fn lent(bytes: &[u8]) -> RunBlock {
    let block = [&[7], bytes, &[7]].concat();
    RunBlock::new(block, 1..1 + bytes.len()).unwrap()
}

fn put(spill: &mut Spill, run: u64, bytes: &[u8]) -> WcolResult<()> {
    spill.put(Run(run), lent(bytes))?.run().map(drop)
}

fn read(spill: &Spill, run: u64, offset: u64, buf: &mut [u8]) -> WcolResult<()> {
    let read = spill.read(Run(run), offset, lent(buf))?.run()?;
    buf.copy_from_slice(&read);
    Ok(())
}

/// Runs written one after another read back from their own extents, and a read past a run's
/// end, or of a run never written, fails.
#[test]
fn runs_read_back_from_their_extents() {
    let mut spill = Spill::default();
    put(&mut spill, 0, b"hello ").unwrap();
    put(&mut spill, 0, b"world").unwrap();
    put(&mut spill, 1, b"second").unwrap();
    assert_eq!(spill.bytes, 17);
    let mut buf = [0u8; 5];
    read(&spill, 0, 6, &mut buf).unwrap();
    assert_eq!(&buf, b"world");
    read(&spill, 1, 1, &mut buf).unwrap();
    assert_eq!(&buf, b"econd");
    let out_of_range = |spill: &Spill, run, offset| {
        let err = spill.read(Run(run), offset, lent(&[0; 5])).err().unwrap();
        let why = format!("read of run {run} at {offset}+5 is out of range");
        assert_eq!((err.class(), err.to_string()), (ErrorClass::Bug, why));
    };
    out_of_range(&spill, 1, 2);
    out_of_range(&spill, 1, u64::MAX);
    // Runs 2 and 3 never reach the host: the reducer kept them in memory.
    put(&mut spill, 4, b"fifth").unwrap();
    read(&spill, 4, 0, &mut buf).unwrap();
    assert_eq!(&buf, b"fifth");
    // Nor is a run the host never heard of one without rows: a read of no bytes fails too.
    for run in [2, 3, 5, u64::MAX] {
        for wanted in [&[0; 5][..], &[]] {
            let err = spill.read(Run(run), 0, lent(wanted)).err().unwrap();
            let why = format!("read of run {run}, which was never written");
            assert_eq!((err.class(), err.to_string()), (ErrorClass::Bug, why));
        }
    }
    // A run is one extent, so it cannot grow once another has started.
    for run in [0, 3] {
        let err = spill.put(Run(run), lent(&[1])).err().unwrap();
        let why = format!("run {run} is written to after another run");
        assert_eq!((err.class(), err.to_string()), (ErrorClass::Bug, why));
    }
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
    let ops = [
        spill.put(Run(0), lent(&[1; 4096])).unwrap(),
        spill.put(Run(0), lent(&[2; 100])).unwrap(),
    ];
    std::thread::scope(|scope| {
        for op in ops.into_iter().rev() {
            scope.spawn(move || op.run()).join().unwrap().unwrap();
        }
    });
    let mut back = vec![0u8; 4196];
    read(&spill, 0, 0, &mut back).unwrap();
    assert!(back[..4096].iter().all(|&b| b == 1) && back[4096..].iter().all(|&b| b == 2));
    assert_eq!(spill.bytes, 4196);
}

/// Storage that fails a put or a read is not the engine's bug: the op fails as one another
/// attempt may finish, and says why.
#[test]
fn a_spill_file_that_fails_may_be_retried() {
    let mut spill = Spill::default();
    put(&mut spill, 0, &[1; 8]).unwrap();
    spill.file.file().unwrap().set_len(4).unwrap();
    let cut = read(&spill, 0, 0, &mut [0; 8]).unwrap_err();
    assert!(cut.as_str().starts_with("spill read at 0: "), "{cut}");

    // Any file opened for reads alone: this test's own program.
    let unwritable = File::open(std::env::current_exe().unwrap()).unwrap();
    let mut spill = Spill {
        file: Arc::new(RunFile(OnceLock::from(unwritable))),
        ..Spill::default()
    };
    let refused = put(&mut spill, 0, &[1; 8]).unwrap_err();
    assert!(
        refused.as_str().starts_with("spill write at 0: "),
        "{refused}"
    );
    assert_eq!(
        [cut, refused].map(|err| err.class()),
        [ErrorClass::Retryable; 2]
    );
}
