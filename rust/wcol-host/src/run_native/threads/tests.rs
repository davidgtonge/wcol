#[cfg(feature = "native")]
use std::alloc::{GlobalAlloc, Layout};
#[cfg(feature = "native")]
use std::sync::atomic::AtomicPtr;
use std::sync::mpsc::channel;

#[cfg(feature = "native")]
use mimalloc::MiMalloc;
use wcol_data::error::{ErrorClass, WcolError};

use super::super::io::{RangeRead, Read};
use super::super::run::Life;
use super::super::tests::{parked, passing, unbounded, unopenable};
use super::super::Wait;
use super::*;

/// Without [`crate::alloc_track::init_thread`] this crashes on macOS and Windows, each time.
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

/// The state of a run of `tasks`, two workers', before any thread of it starts.
fn shared<'a>(
    tasks: Vec<Slot<Vec<u8>>>,
    sources: &'a [Source<'a>],
    stop: &'a AtomicBool,
) -> Shared<'a, Vec<u8>> {
    let pool = unbounded(tasks.len());
    let table = Table::new(tasks, Claims::new(&[]), pool);
    Shared::new(table, 0, sources, Threads::new(2), stop)
}

/// A task that fails to open, or to run, is back in its slot when its worker leaves it, so that
/// it is dropped only once the I/O threads have stopped: a spill op of its own may still use
/// its memory.
#[test]
fn a_task_that_failed_is_kept_in_the_table() {
    let going = AtomicBool::new(false);
    let unopened = shared(unopenable(), &[], &going);
    std::thread::scope(|scope| work(scope, &unopened));
    let state = unopened.lock();
    assert!(matches!(state.failed, Some(NativeError::Open { .. })));
    assert!(matches!(state.table.slots()[0], Life::Unopened(_)));

    let stopped = AtomicBool::new(true);
    let open = shared(vec![parked(passing(1, true))], &[], &stopped);
    std::thread::scope(|scope| work(scope, &open));
    let state = open.lock();
    assert_eq!(state.failed, Some(NativeError::Cancelled));
    assert!(matches!(state.table.slots()[0], Life::Parked { .. }));
}

/// Bytes elsewhere that answer a read late, or fail it.
#[derive(Debug)]
struct Late {
    fails: bool,
}

impl RangeRead for Late {
    fn read_exact_at(&self, _: &mut [u8], _: u64) -> WcolResult<()> {
        // Long enough that the worker waits by then: sooner, the test sees less.
        std::thread::sleep(Duration::from_millis(50));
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
        let late = Late { fails };
        let sources = [Source::Remote(&late)];
        let going = AtomicBool::new(false);
        let shared = shared(
            vec![parked(passing(1, true)), parked(passing(2, true))],
            &sources,
            &going,
        );
        {
            let mut state = shared.lock();
            let Ok(Some((0, Taken::Open(task)))) = state.table.start(0) else {
                panic!("the first task, which is open, starts");
            };
            let Ok((Passed::End(task), _)) = state.table.passed(0, task, true) else {
                panic!("a finished task is its worker's to end");
            };
            let end = task.end().unwrap();
            assert_eq!(state.table.ended(0, |_| end), Ok(0));
            state.free_places -= 1;
            let read = Read {
                ticket: 0,
                source: 0,
                offset: 0,
                len: 8,
                into: Box::new([0; 8]),
            };
            state.submitted.push_back((0, Io::Read(read)));
        }
        let (over, ended) = channel();
        let ended = std::thread::scope(|scope| {
            let shared = &shared;
            scope.spawn(move || {
                work(scope, shared);
                over.send(())
            });
            scope.spawn(|| io(shared, None));
            let ended = ended.recv_timeout(Duration::from_secs(10));
            // Else a worker nothing wakes would hold the test for ever.
            shared.end(&mut shared.lock());
            ended
        });
        let state = shared.lock();
        assert_eq!(ended, Ok(()), "read fails: {fails}");
        let waiting = vec![(2, Wait::Nothing)];
        assert_eq!(state.failed, Some(NativeError::Stalled { waiting }));
        assert_eq!(state.free_places, shared.places);
    }
}
