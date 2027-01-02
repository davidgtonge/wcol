#[cfg(feature = "native")]
use std::alloc::{GlobalAlloc, Layout};
#[cfg(feature = "native")]
use std::sync::atomic::AtomicPtr;
use std::sync::atomic::AtomicUsize;
use std::sync::mpsc::channel;

#[cfg(feature = "native")]
use mimalloc::MiMalloc;
use wcol_data::error::{ErrorClass, WcolError};
use wcol_exec::program::types::{KeyOrder, SortKey, SortTarget};
use wcol_exec::tasks::finalise::coordinator::CoordinatorStep;
use wcol_exec::transport::spill::{Grant, RunBlock};

use super::super::claims::Claims;
use super::super::io::{RangeRead, Read};
use super::super::memory::tests::budget;
use super::super::memory::{Floor, Pool, ScanFloor, Turns};
use super::super::run::Life;
use super::super::spill::tests::grown;
use super::super::spill::SpillOp;
use super::super::table::{Landed, ReadyPlace};
use super::super::tests::{
    holding, numbering, parked, passing, scanning, unbounded, unopenable, unopened,
    waiting_for_input,
};
use super::super::Wait;
use super::state::IoThreads;
use super::*;

/// As when a worker takes over a task that another opened. mimalloc 3.3 crashed here on macOS and
/// Windows, each time (microsoft/mimalloc#1304).
#[cfg(feature = "native")]
#[test]
fn a_threads_first_allocator_call_may_be_a_realloc_that_fits() {
    let [layout, fitted] =
        [4096, 4000].map(|size| Layout::from_size_align(size, 1).expect("a small layout"));
    // SAFETY: the layout is not empty.
    let block = AtomicPtr::new(unsafe { MiMalloc.alloc(layout) });
    std::thread::scope(|scope| {
        let refit = || {
            let old = block.load(Ordering::Relaxed);
            // SAFETY: `old` is `layout`'s, and no other thread uses it until this one ends.
            let new = unsafe { MiMalloc.realloc(old, layout, fitted.size()) };
            block.store(new, Ordering::Relaxed);
        };
        start_thread(scope, refit).expect("a thread");
    });
    // SAFETY: the block is `fitted`'s since the thread ended.
    unsafe { MiMalloc.dealloc(block.into_inner(), fitted) };
}

#[test]
fn an_io_thread_starts_only_for_an_op_no_idle_one_takes() {
    let pool = |started, idle| IoThreads { started, idle };
    assert!(pool(0, 0).grows(1, 16));
    assert!(!pool(1, 1).grows(1, 16));
    // The idle one takes the first op, and has yet to wake.
    assert!(pool(1, 1).grows(2, 16));
    assert!(!pool(16, 0).grows(1, 16));
    assert!(pool(0, 0).grows(1, 0), "a pool of none runs its ops on one");
}

/// The state of a run of `tasks`, two workers' and with a growth always granted, before any
/// thread of it starts.
fn shared<'a>(
    tasks: Vec<Slot<Vec<u8>>>,
    sources: &'a [Source<'a>],
    stop: &'a AtomicBool,
) -> Shared<'a, Vec<u8>> {
    let pool = unbounded(tasks.len());
    shared_within(pool, tasks, sources, stop)
}

/// [`shared`], growths granted from `pool`.
fn shared_within<'a>(
    pool: Pool,
    tasks: Vec<Slot<Vec<u8>>>,
    sources: &'a [Source<'a>],
    stop: &'a AtomicBool,
) -> Shared<'a, Vec<u8>> {
    let table = Table::new(tasks, None, Claims::new(&[]), pool);
    Shared::new(table, 0, sources, Threads::new(2), stop)
}

/// A task that fails to open, or to run, is back in its slot when its worker leaves it, so that
/// it is dropped only once the run has stopped: a neighbour would else find its edge ends gone.
#[test]
fn a_task_that_failed_is_kept_in_the_table() {
    let going = AtomicBool::new(false);
    let unopened = shared(unopenable(), &[], &going);
    std::thread::scope(|scope| work(scope, &unopened));
    let state = unopened.lock();
    assert!(matches!(state.failed, Some(NativeError::Open { .. })));
    assert!(state.over() && unopened.signals.over());
    assert!(matches!(state.table.slots()[0], Life::Unopened { .. }));

    let stopped = AtomicBool::new(true);
    let open = shared(vec![parked(passing(1, true))], &[], &stopped);
    std::thread::scope(|scope| work(scope, &open));
    let state = open.lock();
    assert_eq!(state.failed, Some(NativeError::Cancelled));
    assert!(matches!(state.table.slots()[0], Life::Parked { .. }));
}

/// A task that ends once another has failed to open queues that one again, as a scan that waits
/// its turn. No worker takes it: the run is over.
#[test]
fn a_task_that_failed_to_open_is_queued_again_and_never_run() {
    let going = AtomicBool::new(false);
    let shared = shared(unopenable(), &[], &going);
    // Another worker runs the consumer.
    let started = shared.change(&mut shared.lock(), |state| state.table.start(ReadyPlace(1)));
    let started = started.unwrap().expect("there is room");
    let Taken::Open(consumer) = started.task else {
        panic!("the consumer is open");
    };
    std::thread::scope(|scope| work(scope, &shared));

    let passed = shared.change(&mut shared.lock(), |state| {
        state.table.passed(1, consumer, Ran::Finished)
    });
    let Passed::End(consumer) = passed.unwrap().0 else {
        panic!("it has finished");
    };
    let (freed, end) = consumer.end().unwrap();
    shared
        .change(&mut shared.lock(), |state| state.table.ended(1, freed, end))
        .unwrap();
    std::thread::scope(|scope| work(scope, &shared));
    let state = shared.lock();
    assert!(matches!(
        state.failed,
        Some(NativeError::Open { task: 0, .. })
    ));
    // Taken, it would fail to open again, and be off the queue.
    assert_eq!(state.table.ready(), [0]);
    assert!(matches!(
        state.table.slots()[0],
        Life::Unopened { queued: true, .. }
    ));
}

/// A task woken as it ran makes no further pass once the run is over, by another task's failure or
/// its caller's wish. That is so whether its pass saw it, as one that makes progress does, or
/// ended before it would have asked, as one that finds nothing to do does.
#[test]
fn a_task_woken_as_it_ran_makes_no_pass_once_the_run_is_over() {
    type Ends = fn(&Shared<'_, Vec<u8>>);
    let goes_on: Ends = |_| {};
    let failed: Ends = |shared| shared.fail(&mut shared.lock(), NativeError::Cancelled);
    let stopped: Ends = |shared| shared.stop.store(true, Ordering::Relaxed);
    let ran = |task: Task<Vec<u8>>, ends: Ends| {
        let going = AtomicBool::new(false);
        let before = task.session.pipeline_stats().reduce_wait_polls;
        let shared = shared(vec![parked(task)], &[], &going);
        let started = shared.change(&mut shared.lock(), |state| state.table.start(ReadyPlace(0)));
        let Ok(Some(Started {
            task: Taken::Open(task),
            ..
        })) = started
        else {
            panic!("the task, which is open, starts");
        };
        shared.change(&mut shared.lock(), |state| state.table.wake(0));
        ends(&shared);
        std::thread::scope(|scope| drop(run_task(scope, &shared, 0, task)));
        let state = shared.lock();
        let moved = shared.passes.load(Ordering::Relaxed);
        match &state.table.slots()[0] {
            Life::Parked {
                task,
                queued: false,
            } => (
                task.session.pipeline_stats().reduce_wait_polls - before,
                moved,
            ),
            slot => panic!("the task is not in its slot: {:?}", slot.state()),
        }
    };
    // It looks for input once a pass.
    assert_eq!(ran(waiting_for_input(), goes_on), (2, 0));
    for ends in [failed, stopped] {
        assert_eq!(ran(waiting_for_input(), ends), (1, 0));
        // It would write its rows in several rounds, and stops after one.
        assert_eq!(ran(holding(0, numbering()), ends).1, 1);
    }
}

/// A run stopped, or refused memory, while a task's spill op is out fails with that, and the
/// task, whose memory the op uses, stays in its slot.
#[test]
fn a_run_that_ends_with_a_spill_op_out_says_why_it_ended() {
    let sort = CoordinatorStep::Sort(vec![SortKey {
        target: SortTarget::Column(0),
        order: KeyOrder {
            descending: true,
            nulls_first: false,
        },
    }]);
    for refused in [false, true] {
        let mut tasks = vec![parked(holding(1, numbering()))];
        if refused {
            // It cannot spill, so a refusal fails it.
            tasks.push(parked(holding(2, sort.clone())));
        }
        let pool = Pool::new(budget(0), vec![Floor::default(); tasks.len()]).unwrap();
        let stop = AtomicBool::new(false);
        let shared = shared_within(pool, tasks, &[], &stop);
        // As if every I/O thread were busy, so the op stays out.
        shared.change(&mut shared.lock(), |state| {
            state.io.started = shared.threads.io;
        });
        std::thread::scope(|scope| {
            let shared = &shared;
            scope.spawn(move || work(scope, shared));
            assert!(within(TEN_SECONDS, || shared.lock().submitted() > 0));
            if !refused {
                stop.store(true, Ordering::Relaxed);
                shared.change(&mut shared.lock(), |state| state.table.wake(0));
            }
            let ended = within(TEN_SECONDS, || shared.lock().failed.is_some());
            // Else a worker nothing wakes would hold the test for ever.
            shared.fail(&mut shared.lock(), NativeError::Closed("it went on".into()));
            assert!(ended);
        });
        let state = shared.lock();
        match &state.failed {
            Some(NativeError::Cancelled) => assert!(!refused),
            Some(NativeError::Task { task: 2, error }) => {
                assert!(refused);
                assert_eq!(error.class(), ErrorClass::Refused, "{error}");
            }
            other => panic!("refused: {refused}: {other:?}"),
        }
        assert_eq!(state.submitted(), 1);
        let Life::Parked { task, .. } = &state.table.slots()[0] else {
            panic!("the task is in its slot");
        };
        assert_eq!(task.spill.op, SpillOp::Out);
    }
}

/// A task that finds no place free leaves its op with its session, not taken, and parks: a place
/// that comes free wakes it, and its op goes out. A spill op, and the run then goes to its end.
#[test]
fn a_task_takes_no_spill_op_until_it_has_a_place() {
    let task = parked(holding(1, numbering()));
    let untaken = |task: &Task<_>| task.spill.op == SpillOp::None;
    assert_eq!(with_no_place(task, &[], untaken), (Some(true), None));
}

/// And a read, which fails, and the run with it.
#[test]
fn a_task_takes_no_read_until_it_has_a_place() {
    let gone = Late {
        fails: true,
        answered: AtomicBool::new(false),
    };
    let untaken = |task: &Task<_>| task.session.read_at().is_some();
    let ran = with_no_place(scanning(1), &[Source::Remote(&gone)], untaken);
    assert!(
        matches!(&ran, (Some(true), Some(NativeError::Task { task: 1, error })) if error.as_str() == "gone"),
        "{ran:?}"
    );
}

/// A run of `task` with every place of its I/O held until it parks: what `untaken` says of it
/// then, if it does, and what the run failed with.
fn with_no_place(
    task: Slot<Vec<u8>>,
    sources: &[Source<'_>],
    untaken: impl Fn(&Task<Vec<u8>>) -> bool,
) -> (Option<bool>, Option<NativeError>) {
    let pool = Pool::new(budget(0), vec![Floor::default()]).unwrap();
    let going = AtomicBool::new(false);
    let shared = shared_within(pool, vec![task], sources, &going);
    let places = shared.threads.places();
    // Held as by I/O in flight.
    shared.change(&mut shared.lock(), |state| {
        assert!((0..places).all(|_| state.reserve(0)));
    });
    let left = std::thread::scope(|scope| {
        let shared = &shared;
        scope.spawn(move || work(scope, shared));
        let left = || match shared.lock().table.slots() {
            [Life::Parked {
                task,
                queued: false,
            }] => Some(untaken(task)),
            _ => None,
        };
        within(TEN_SECONDS, || left().is_some());
        let left = left();
        shared.change(&mut shared.lock(), |state| {
            (0..places).for_each(|_| state.free_place());
        });
        if !within(TEN_SECONDS, || shared.signals.over()) {
            // Else a worker nothing wakes would hold the test for ever.
            shared.fail(&mut shared.lock(), NativeError::Cancelled);
        }
        left
    });
    let failed = shared.lock().failed.clone();
    (left, failed)
}

/// A transition the table refuses is a scheduler bug, and fails the run: a parked task is no
/// worker's to give back.
#[test]
fn a_refused_transition_fails_the_run() {
    let going = AtomicBool::new(false);
    let shared = shared(vec![parked(passing(1, true))], &[], &going);
    let mut state = shared.lock();
    let given_back = Taken::Open(passing(1, true));
    let refused = shared.transition(&mut state, |state| state.table.failed(0, given_back));
    assert!(refused.is_none() && state.over());
    assert!(matches!(state.failed, Some(NativeError::Scheduler(_))));
}

/// An answer to a spill op that its task does not wait for is a bug, and fails the run: the
/// session would go on from an op it never offered.
#[test]
fn an_answer_no_spill_op_waits_for_fails_the_run() {
    let spilled = || Completion::Spilled {
        block: RunBlock::new(Vec::new(), 0..0).unwrap(),
        waited: Duration::ZERO,
    };
    let grown = || Completion::Grown(Grant::Granted);
    let wrong: [(SpillOp, fn() -> Completion); 6] = [
        (SpillOp::None, spilled),
        (SpillOp::Asked, spilled),
        (SpillOp::Granted, spilled),
        (SpillOp::None, grown),
        (SpillOp::Out, grown),
        (SpillOp::Granted, grown),
    ];
    for (op, answer) in wrong {
        let mut task = passing(1, true);
        task.spill.op = op;
        let going = AtomicBool::new(false);
        let shared = shared(vec![parked(task)], &[], &going);
        let landed = shared.change(&mut shared.lock(), |state| state.table.landed(0, answer()));
        assert!(matches!(landed, Ok(Landed::Waits)));
        std::thread::scope(|scope| work(scope, &shared));
        let failed = shared.lock().failed.clone();
        match failed {
            Some(NativeError::Task { task: 1, error }) => {
                assert_eq!(error.class(), ErrorClass::Bug, "{error}");
                assert!(
                    error.to_string().contains("an answer to a spill op"),
                    "{error}"
                );
            }
            other => panic!("{op:?}: {other:?}"),
        }
    }
}

/// Bytes elsewhere that answer a read late, or fail it.
#[derive(Debug)]
struct Late {
    fails: bool,
    answered: AtomicBool,
}

impl RangeRead for Late {
    fn read_exact_at(&self, _: &mut [u8], _: u64) -> WcolResult<()> {
        // Long enough that the worker waits by then: sooner, the test sees less.
        std::thread::sleep(Duration::from_millis(50));
        self.answered.store(true, Ordering::Relaxed);
        match self.fails {
            true => Err(WcolError::new(ErrorClass::Retryable, "gone")),
            false => Ok(()),
        }
    }
}

/// A read that lands, or fails, for a task that has ended may be the last thing a worker waits
/// for. It gives its place back and tells a worker, which finds what is left to do: here to
/// fail a run whose other task waits for ever, as elsewhere to refuse a growth that waits. The
/// read's own failure is neither the run's nor a scheduler bug.
#[test]
fn a_read_that_lands_for_an_ended_task_lets_the_run_go_on() {
    for fails in [false, true] {
        let late = Late {
            fails,
            answered: AtomicBool::new(false),
        };
        let sources = [Source::Remote(&late)];
        let going = AtomicBool::new(false);
        let shared = shared(
            vec![parked(passing(1, true)), parked(passing(2, true))],
            &sources,
            &going,
        );
        {
            let mut state = shared.lock();
            let Ok(Some(Started {
                at: 0,
                task: Taken::Open(task),
                ..
            })) = shared.change(&mut state, |state| state.table.start(ReadyPlace(0)))
            else {
                panic!("the first task, which is open, starts");
            };
            let passed = shared.change(&mut state, |state| {
                state.table.passed(0, task, Ran::Finished)
            });
            let Ok((Passed::End(task), _)) = passed else {
                panic!("a finished task is its worker's to end");
            };
            let (freed, end) = task.end().unwrap();
            let ended = shared.change(&mut state, |state| state.table.ended(0, freed, end));
            assert_eq!(ended, Ok(()));
            let read = Read {
                ticket: 0,
                source: 0,
                offset: 0,
                len: 8,
                into: Box::new([0; 8]),
            };
            shared.change(&mut state, |state| {
                assert!(state.reserve(0));
                state.submit(0, Io::Read(read), 1);
            });
        }
        let (over, ended) = channel();
        let ended = std::thread::scope(|scope| {
            let (shared, late) = (&shared, &late);
            scope.spawn(move || {
                // The I/O thread has the read by then, and holds its place.
                within(TEN_SECONDS, || shared.lock().submitted() == 0);
                work(scope, shared);
                over.send(late.answered.load(Ordering::Relaxed))
            });
            scope.spawn(|| io(shared, None));
            let ended = ended.recv_timeout(Duration::from_secs(10));
            // Else a worker nothing wakes would hold the test for ever.
            shared.fail(&mut shared.lock(), NativeError::Cancelled);
            ended
        });
        let state = shared.lock();
        // It stalls no sooner: until the read has landed, its place is taken.
        assert_eq!(ended, Ok(true), "read fails: {fails}");
        let waiting = vec![(2, Wait::Nothing)];
        assert_eq!(state.failed, Some(NativeError::Stalled { waiting }));
        assert_eq!(state.out(), 0);
    }
}

/// What lets a task run while another is in its pass, whose own worker may be long in it, has a
/// waiting worker take it at once: a wake, the room a growth has given back, or an event from
/// outside.
#[test]
fn a_waiting_worker_takes_a_task_as_soon_as_it_may_run() {
    let plan = GrowPlan {
        extra_bytes: 1,
        temporary_bytes: 8,
        or_spill_rows: false,
    };
    let scan = Floor {
        scan: Some(ScanFloor::default()),
        ..Floor::default()
    };
    type Does = fn(&mut Worker<'_, '_, '_, Vec<u8>>);
    let lets_it_run: [(&str, Does); 3] = [
        ("a wake", |worker| worker.wake(&[1])),
        ("a growth done", |worker| worker.grown(0, grown()).unwrap()),
        ("an event from outside", |worker| {
            let (events, from) = channel();
            events.send(Message::Event(Event::Wake(1))).unwrap();
            drop(events);
            from_outside(worker.shared, from);
        }),
    ];
    for (name, let_it_run) in lets_it_run {
        let going = AtomicBool::new(false);
        let tasks = [1, 2].map(|id| parked(passing(id, true))).into();
        let pool = Pool::new(budget(10), vec![scan; 2]).unwrap();
        let shared = shared_within(pool, tasks, &[], &going);
        {
            let mut state = shared.lock();
            // The second is blocked, on a growth there is room for once the first has grown.
            let Ok(Some(Started {
                at: 1,
                task: Taken::Open(task),
                ..
            })) = shared.change(&mut state, |state| state.table.start(ReadyPlace(1)))
            else {
                panic!("the second task, which is open, starts");
            };
            let passed = shared.change(&mut state, |state| {
                state.table.passed(1, task, Ran::Blocked)
            });
            assert!(matches!(passed, Ok((Passed::Parked, _))));
            // The first runs, on this thread.
            let first = shared.change(&mut state, |state| state.table.start(ReadyPlace(0)));
            assert!(matches!(first, Ok(Some(Started { at: 0, .. }))));
        }
        let taken = std::thread::scope(|scope| {
            let shared = &shared;
            let mut worker = Worker { scope, shared };
            assert!(worker.grow(0, plan).is_some());
            assert!(worker.grow(1, plan).is_none(), "it waits");
            scope.spawn(move || work(scope, shared));
            // Long enough that the worker waits by then: sooner, the test sees less.
            std::thread::sleep(Duration::from_millis(50));
            let_it_run(&mut worker);
            let taken = within(TEN_SECONDS, || shared.lock().table.ready().is_empty());
            // Else a worker nothing wakes would hold the test for ever.
            shared.fail(&mut shared.lock(), NativeError::Cancelled);
            taken
        });
        assert!(taken, "{name}");
    }
}

/// A crossing end is all that could wake the run's one task, and it is released: the worker that
/// waits is told, and fails the run.
#[test]
fn a_released_crossing_end_lets_a_waiting_worker_fail_the_run() {
    let going = AtomicBool::new(false);
    let shared = shared(vec![parked(passing(1, true))], &[], &going);
    shared.change(&mut shared.lock(), |state| state.held = 1);
    let ended = std::thread::scope(|scope| {
        let shared = &shared;
        scope.spawn(move || work(scope, shared));
        // Long enough that the worker waits by then: sooner, the test sees less.
        std::thread::sleep(Duration::from_millis(50));
        assert!(!shared.signals.over(), "the end may yet wake the task");
        let (events, from) = channel();
        events.send(Message::Event(Event::Release)).unwrap();
        drop(events);
        from_outside(shared, from);
        let ended = within(TEN_SECONDS, || shared.signals.over());
        // Else a worker nothing wakes would hold the test for ever.
        shared.fail(&mut shared.lock(), NativeError::Cancelled);
        ended
    });
    assert!(ended);
    let waiting = vec![(1, Wait::Nothing)];
    let failed = shared.lock().failed.clone();
    assert_eq!(failed, Some(NativeError::Stalled { waiting }));
}

const TEN_SECONDS: Duration = Duration::from_secs(10);

/// Whether `done` is so before `limit` is up.
fn within(limit: Duration, done: impl Fn() -> bool) -> bool {
    let began = Instant::now();
    while !done() {
        if began.elapsed() > limit {
            return false;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    true
}

/// A sink whose first write waits for that of each of `writers` sinks.
struct Together {
    writers: usize,
    writing: Arc<AtomicUsize>,
    wrote: bool,
}

impl Write for Together {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if !std::mem::replace(&mut self.wrote, true) {
            // Long enough that a worker with no task waits by then: sooner, the test sees less.
            std::thread::sleep(Duration::from_millis(50));
            self.writing.fetch_add(1, Ordering::Relaxed);
            let all = || self.writing.load(Ordering::Relaxed) >= self.writers;
            if !within(TEN_SECONDS, all) {
                return Err(io::Error::other("the others never ran"));
            }
        }
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Two scans that found no room beside a third run at once when it ends, each on its worker.
/// Each writes only once the other does too, so that one after the other they would fail.
#[test]
fn scans_a_tasks_end_makes_room_for_run_side_by_side() {
    let scan = |bytes| Floor {
        bytes,
        scan: Some(ScanFloor {
            asks: 0,
            turns: Turns::Allowed,
        }),
        ..Floor::default()
    };
    // 140 for turns: the first leaves too little for either other, which fit together.
    let floors = vec![scan(100), scan(50), scan(50)];
    let pool = Pool::new(budget(160), floors).unwrap();
    let pair = Arc::default();
    let writes = |at: usize, writers, writing: &Arc<AtomicUsize>| {
        let sink = Together {
            writers,
            writing: Arc::clone(writing),
            wrote: false,
        };
        unopened(at as u32, at, sink)
    };
    let tasks = vec![
        writes(0, 1, &Arc::default()),
        writes(1, 2, &pair),
        writes(2, 2, &pair),
    ];
    let going = AtomicBool::new(false);
    let prepared = Prepared {
        tasks,
        waits: None,
        claims: Claims::new(&[]),
        pool,
        executor: Threads::new(2),
    };
    let ran = run(prepared, &[], None, &going);
    assert_eq!(ran.err(), None);
}
