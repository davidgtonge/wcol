use super::*;

/// Every slot in these tests: an edge's two buffers are this size.
const SLOT: u32 = 64;

fn echo(id: u32, sink: bool) -> Task {
    let session = StreamPoolSession::open_echo(1, 1, SLOT, SLOT).unwrap();
    let ports = TaskPorts {
        inputs: 1,
        outputs: 1,
        sink,
        tier: 0,
    };
    Task::new(id, session, ports, 0)
}

/// Task 0 feeding task 1 on one edge.
fn chain(producer: Task, consumer: Task) -> Vec<Task> {
    let mut tasks = vec![producer, consumer];
    let wire = Wire {
        from: 0,
        output: 0,
        to: 1,
        input: 0,
    };
    connect(&mut tasks, &[wire]).unwrap();
    tasks
}

/// An executor running a graph of tasks with no sources and no claims.
type Executes = fn(Vec<Task>) -> Result<(), NativeError>;

/// Both executors.
fn executors() -> [(&'static str, Executes); 2] {
    [
        ("one thread", |tasks| {
            single::run(tasks, Claims::new(&[]), &[], Order::Tiers).map(drop)
        }),
        ("threads", |tasks| {
            threads::run(tasks, Claims::new(&[]), &[], Threads::new(3)).map(drop)
        }),
    ]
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
