use super::*;

/// Every slot in these tests: an edge's two buffers are this size.
const SLOT: u32 = 64;

fn echo(id: u32, sink: bool) -> Task<Vec<u8>> {
    let session = StreamPoolSession::open_echo(1, 1, SLOT, SLOT).unwrap();
    let ports = TaskPorts {
        inputs: 1,
        outputs: 1,
        sink,
        tier: 0,
    };
    Task {
        id,
        session,
        ports,
        outs: Vec::new(),
        ins: Vec::new(),
        spill: SpillDir::new().spill(id),
        sink: sink.then(Vec::new),
        measured: Measured::default(),
    }
}

/// Task 0 feeding task 1 on one edge, both open already.
fn chain(mut producer: Task<Vec<u8>>, mut consumer: Task<Vec<u8>>) -> Vec<Slot<Vec<u8>>> {
    let (out, into) = edge::edge(0, 0, 1, 0);
    producer.outs.push(out);
    consumer.ins.push(into);
    vec![Slot::Parked(producer), Slot::Parked(consumer)]
}

/// An executor running a graph of tasks with no sources and no claims.
type Executes = fn(Vec<Slot<Vec<u8>>>) -> Result<(), NativeError>;

/// Both executors.
fn executors() -> [(&'static str, Executes); 2] {
    [
        ("one thread", |tasks| {
            let pool = unbounded(tasks.len());
            single::run(tasks, Claims::new(&[]), pool, &[], Order::Tiers).map(drop)
        }),
        ("threads", |tasks| {
            let pool = unbounded(tasks.len());
            threads::run(tasks, Claims::new(&[]), pool, &[], Threads::new(3)).map(drop)
        }),
    ]
}

/// A pool for `tasks` tasks that grants every growth.
fn unbounded(tasks: usize) -> Pool {
    Pool::new(u64::MAX, 0, vec![Floor::default(); tasks]).unwrap()
}

/// A graph that cannot finish fails with what each task waits on, rather than hanging, on
/// either executor.
#[test]
fn a_stalled_graph_fails_with_each_tasks_wait() {
    for (name, run) in executors() {
        // The producer's own input is fed by no edge, so it never ends.
        let tasks = chain(echo(1, false), echo(2, true));
        assert_eq!(
            run(tasks),
            Err(NativeError::Stalled {
                waiting: vec![(1, Wait::Nothing), (2, Wait::Input)]
            }),
            "{name}"
        );

        // The consumer's output goes nowhere: it fills it, and waits.
        let mut producer = echo(1, false);
        let session = &mut producer.session;
        // SAFETY: a free input slot has `SLOT` writable bytes until `input_commit`.
        unsafe { std::ptr::copy_nonoverlapping([7u8; 10].as_ptr(), session.input_ptr(0), 10) };
        session.input_commit(0, 10).unwrap();
        // An input slot takes its end only once its bytes are read.
        session.step(STEP_WORK);
        session.input_end(0).unwrap();
        let tasks = chain(producer, echo(2, false));
        assert_eq!(
            run(tasks),
            Err(NativeError::Stalled {
                waiting: vec![(2, Wait::Output)]
            }),
            "{name}"
        );
    }
}

/// A file and the same bytes in memory read alike, into a buffer of the read's length, and a
/// read past the end fails as out of range from either.
#[test]
fn a_file_reads_as_its_bytes_in_memory() {
    let bytes: Vec<u8> = (0..=255u8).cycle().take(10_000).collect();
    let path = std::env::temp_dir().join(format!("wcol-source-{}.bin", std::process::id()));
    std::fs::write(&path, &bytes).unwrap();
    let file = File::open(&path).unwrap();
    std::fs::remove_file(&path).unwrap();
    for source in [Source::File(&file), Source::Memory(&bytes)] {
        let mut buf = [0u8; 300];
        source.read_exact_at(&mut buf, 9_000).unwrap();
        assert_eq!(buf, bytes[9_000..9_300], "{source:?}");
        let past = source.read_exact_at(&mut buf, 9_800).unwrap_err();
        assert!(past.contains("out of range"), "{source:?}: {past}");
    }
}
