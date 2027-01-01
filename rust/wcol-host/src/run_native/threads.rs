//! The threaded executor (`docs/native-host.md` sections 2, 3 and 5): workers that each run a
//! task until it is blocked, and the I/O pool, threads that run its reads and spill ops.
//!
//! - **It starts the threads its work needs:** a worker a task at most, the calling thread one
//!   of them, and an I/O thread when an op finds none idle ([`IoThreads`]). A query over a small
//!   file is done in less time than twenty threads take to start.
//! - **One mutex guards the scheduling state:** the tasks' slots, the ready queue, each task's
//!   completions, the claim queues, and the I/O submission queue with its places. A state
//!   change and its queue insertion happen under it together. It is never held while a task
//!   steps or a read runs.
//! - **One call changes that state,** [`Signals::change`], and tells the threads that wait for
//!   what came about: a task ready, I/O to run, nothing more to wait for, the run's end. What
//!   only takes from it, and so brings nothing about, goes past that ([`Guarded`]).
//! - **A worker owns the task it runs.** Dispatch takes the task out of the table and parking
//!   puts it back, so no lock guards a session, and kernels take none. A task's first dispatch
//!   opens its session, outside the lock, so tasks open in parallel and a worker starts as soon
//!   as its first task is open. A task that finishes is ended by its worker, outside the lock,
//!   and only its end goes back: its memory is freed before it counts as finished.
//! - **A place in the submission queue is reserved before I/O is taken.** A task that finds
//!   none is not given the read or spill op, waits for room and parks; a freed place wakes every
//!   waiting task. The op's buffer, the scan's or the reducer's own, moves with it and comes
//!   back with its completion, which the worker that next runs the task applies. An I/O thread
//!   never touches a session, and a worker never waits on a file: a task whose op is out parks.
//! - **The pool answers growths under the mutex** ([`super::memory`]); the task grows in its
//!   next step, outside it, and its temporary bytes go back under it once that step returns.
//!   An ended task's memory is credited once its worker has freed it.
//! - **A failed or stalled run stops every thread,** and the scope joins them all, with the
//!   I/O in flight, before it returns. A task that failed, opening or running, keeps its edge
//!   ends until then, so the run's error is its own, not a neighbour's at an end gone.
//! - **Threads outside the executor** (the reducer server's transport, which holds the far
//!   halves of the edges that cross to other processes) send it [`Event`]s, applied under the
//!   lock by one more thread. A run is not stalled while any crossing end is held: one may
//!   still wake a task.

use std::collections::VecDeque;
use std::io::{self, Write};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::Receiver;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, TryLockError};
use std::thread::{Builder, Scope};
use std::time::{Duration, Instant};

use wcol_data::error::WcolResult;
use wcol_exec::transport::spill::GrowPlan;

use super::error::task_error;
use super::events::{Event, Message, Outside};
use super::io::{run_io, Completion, Io};
use super::measure::{Ended, Waited};
use super::memory::Memory;
use super::pick::{earliest_tier, SplitMix};
use super::recording;
use super::run::{BadTransition, Idle, Passed, Ran, Taken};
use super::spill::Grown;
use super::table::Started;
use super::task::{ended, waiting, Host, Slot, Submitted, Table, Task};
use super::{NativeError, Prepared, Source};

use state::{Guarded, Signals, State};

mod state;

/// Places in the I/O submission queue by default: sixty-four reads in flight, eight scans'
/// widest read windows (`WINDOW_BUFFERS`).
pub const IO_PLACES: usize = 64;

/// The most I/O threads by default. Measured on full hits, four workers on an M4 (2026-12-12): one,
/// two and four threads gave the spilling queries 35.5, 33.9 and 32.7 s at 1 GiB, and Q33's
/// workers sat idle 19.2, 11.2 and 6.8 s, waiting on spill puts and reads. With partitioned
/// spill (2026-12-14, 2 GiB, five runs each, interleaved): four, eight and sixteen threads gave
/// Q33 medians of 6.82, 6.53 and 5.94 s, its workers idle 10, 6 and 5 s; Q32, Q16 and Q13 did
/// not move. A spill op or read holds a thread while the file cache or the disk serves it, and
/// a rebuild's reads come one a reducer, so their throughput is the pool's: the workers leave
/// cores free to serve sixteen at once.
pub const IO_THREADS: usize = 16;

/// The threaded executor's settings.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Threads {
    /// The most workers that run tasks.
    pub workers: usize,
    /// The most I/O threads that run reads and spill ops: the I/O pool.
    pub io: usize,
    /// Places in the I/O submission queue: reads and spill ops reserved, queued or in flight.
    pub io_places: usize,
    /// Delay each op by a random time under the duration, from the seed: storage that answers
    /// late and out of order, as the single-thread executor's seeded order does. A test's.
    #[cfg(feature = "test-support")]
    pub io_jitter: Option<(u64, Duration)>,
}

impl Threads {
    /// `workers` workers, with I/O on at most [`IO_THREADS`] threads and [`IO_PLACES`] places.
    pub const fn new(workers: usize) -> Self {
        Self {
            workers,
            io: IO_THREADS,
            io_places: IO_PLACES,
            #[cfg(feature = "test-support")]
            io_jitter: None,
        }
    }

    /// The places of the submission queue, at least one.
    pub(super) fn places(&self) -> usize {
        self.io_places.max(1)
    }

    /// What delays the ops of I/O thread `thread`, if a test asks for it: each thread's from its
    /// own seed.
    #[cfg(feature = "test-support")]
    fn jitter(&self, thread: usize) -> Option<(SplitMix, Duration)> {
        self.io_jitter
            .map(|(seed, most)| (SplitMix(seed.wrapping_add(thread as u64)), most))
    }

    #[cfg(not(feature = "test-support"))]
    fn jitter(&self, _thread: usize) -> Option<(SplitMix, Duration)> {
        None
    }
}

/// Run the tasks of `prepared`, each unopened or parked, to their end, with events from
/// `outside`: the tasks, the time threads waited, and what the pool did.
pub(super) fn run<W: Write + Send>(
    prepared: Prepared<W, Threads>,
    sources: &[Source],
    outside: Option<Outside>,
    stop: &AtomicBool,
) -> Result<(Vec<Ended<W>>, Waited, Memory), NativeError> {
    let Prepared {
        tasks,
        claims,
        pool,
        executor: threads,
    } = prepared;
    let count = tasks.len();
    let (events, own, held, passes) = match outside {
        Some(Outside {
            events,
            own,
            held,
            passes,
        }) => (Some(events), Some(own), held, passes),
        None => (None, None, 0, Arc::default()),
    };
    let table = Table::new(tasks, claims, pool);
    let shared = Shared {
        passes,
        signals: Signals::new(own),
        ..Shared::new(table, held, sources, threads, stop)
    };
    for (at, slot) in shared.lock().table.slots().iter().enumerate() {
        recording::note("task", at, slot.tier());
    }
    std::thread::scope(|scope| {
        // A run with no task is over before it starts, so nothing would stop a thread that
        // reads events.
        let events = events.filter(|_| count > 0);
        if let Err(why) = start_threads(scope, &shared, count, events) {
            // The threads already started see the run is over, and leave.
            shared.fail(&mut shared.lock(), refused(&why));
        }
        work(scope, &shared);
    });
    recording::save();
    let state = shared
        .state
        .into_inner()
        .unwrap_or_else(PoisonError::into_inner)
        .into_state();
    if let Some(failed) = state.failed {
        return Err(failed);
    }
    // Each worker puts its task, or its end, back before it leaves, and the scope has joined
    // them all.
    let waited = Waited {
        idle: state.idle,
        lock: Duration::from_nanos(shared.lock_wait.into_inner()),
    };
    let (slots, pool) = state.table.into_slots();
    Ok((ended(slots)?, waited, pool.memory()))
}

/// Start the threads a run of `tasks` tasks begins with in `scope`: the one that applies
/// `events`, and the workers besides the calling thread. An error if the OS refuses one, as a
/// container's process limit does.
fn start_threads<'scope, W: Write + Send>(
    scope: &'scope Scope<'scope, '_>,
    shared: &'scope Shared<W>,
    tasks: usize,
    events: Option<Receiver<Message>>,
) -> io::Result<()> {
    if let Some(events) = events {
        start_thread(scope, move || from_outside(shared, events))?;
    }
    for _ in 1..shared.threads.workers.min(tasks) {
        start_thread(scope, move || work(scope, shared))?;
    }
    Ok(())
}

/// Start I/O thread `thread` of the run in `scope`.
fn start_io<'scope, W: Send>(
    scope: &'scope Scope<'scope, '_>,
    shared: &'scope Shared<W>,
    thread: usize,
) -> io::Result<()> {
    let jitter = shared.threads.jitter(thread);
    start_thread(scope, move || io(shared, jitter))
}

fn refused(why: &io::Error) -> NativeError {
    NativeError::Host(format!("start a thread: {why}"))
}

/// Start a thread of `scope` that runs `run`.
fn start_thread<'scope>(
    scope: &'scope Scope<'scope, '_>,
    run: impl FnOnce() + Send + 'scope,
) -> io::Result<()> {
    Builder::new().spawn_scoped(scope, run).map(drop)
}

struct Shared<'a, W> {
    state: Mutex<Guarded<W>>,
    signals: Signals,
    /// [`Table::pending`], read without the lock.
    pending: Arc<[AtomicBool]>,
    /// Its caller wants no answer: the next task to stop fails the run with
    /// [`NativeError::Cancelled`].
    stop: &'a AtomicBool,
    /// Nanoseconds threads waited for `state`'s lock, summed: the scheduler's contention.
    lock_wait: AtomicU64,
    /// Passes that made progress, for [`Events::passes`].
    passes: Arc<AtomicU64>,
    tiers: Vec<u32>,
    threads: Threads,
    sources: &'a [Source<'a>],
}

impl<'a, W> Shared<'a, W> {
    /// A run of the tasks in `table`, none of them started, with nothing to tell a thread that
    /// reads events.
    fn new(
        table: Table<W>,
        held: usize,
        sources: &'a [Source<'a>],
        threads: Threads,
        stop: &'a AtomicBool,
    ) -> Self {
        Self {
            tiers: table.slots().iter().map(Slot::tier).collect(),
            pending: table.pending(),
            state: Mutex::new(Guarded::new(State::new(table, threads.places(), held))),
            signals: Signals::default(),
            stop,
            lock_wait: AtomicU64::new(0),
            passes: Arc::default(),
            threads,
            sources,
        }
    }

    /// Lock the scheduling state, timing the wait only when another thread holds it.
    fn lock(&self) -> MutexGuard<'_, Guarded<W>> {
        match self.state.try_lock() {
            Ok(state) => state,
            Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
            Err(TryLockError::WouldBlock) => {
                let waited = Instant::now();
                let state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
                let nanos = waited.elapsed().as_nanos().min(u64::MAX as u128) as u64;
                self.lock_wait.fetch_add(nanos, Ordering::Relaxed);
                state
            }
        }
    }

    /// Make `change`, and tell the threads that wait for what comes about ([`Signals::change`]).
    fn change<T>(&self, state: &mut Guarded<W>, change: impl FnOnce(&mut State<W>) -> T) -> T {
        self.signals.change(state, change)
    }

    /// [`Self::change`], by a transition of the table's: `None` if it is refused, a scheduler bug,
    /// which fails the run.
    fn transition<T>(
        &self,
        state: &mut Guarded<W>,
        change: impl FnOnce(&mut State<W>) -> Result<T, BadTransition>,
    ) -> Option<T> {
        self.change(state, change)
            .map_err(|bad| self.fail(state, bad.into()))
            .ok()
    }

    /// Fail the run with `error`, unless it failed already.
    fn fail(&self, state: &mut Guarded<W>, error: NativeError) {
        self.change(state, |state| {
            state.failed.get_or_insert(error);
        });
    }
}

/// A worker: take the ready task of the earliest tier, run it until it is blocked, put it
/// back; wait when none is ready, and fail the run when nothing can ever be.
fn work<'scope, W: Write + Send>(scope: &'scope Scope<'scope, '_>, shared: &'scope Shared<W>) {
    recording::thread('w');
    let mut state = shared.lock();
    loop {
        if state.over() {
            return;
        }
        let Some(place) = earliest_tier(state.table.ready(), &shared.tiers) else {
            match state.idles() {
                // The worker that ended the last task has stopped the run.
                Idle::Done => return,
                Idle::RefuseGrowths => {
                    shared.transition(&mut state, |state| state.table.refuse_growths());
                }
                // Some task is parked, or waits its turn for room that no scan holds any more:
                // a pool bug.
                Idle::Stalled => {
                    let waiting = waiting(state.table.slots());
                    shared.fail(&mut state, NativeError::Stalled { waiting });
                    return;
                }
                Idle::Wait => {
                    recording::note("idle", 0, "");
                    state = shared.signals.wait_for_task(state);
                }
            }
            continue;
        };
        let started = shared.transition(&mut state, |state| state.table.start(place));
        // None there is room for, or none a slot gave, and then the run is over.
        let Some(Started { at, task, room }) = started.flatten() else {
            continue;
        };
        recording::note("start", at, state.table.ready().len());
        drop(state);
        // Opened here if it never ran, outside the lock.
        let task = match task {
            Taken::Open(task) => task,
            Taken::Unopened(unopened) => match caught(unopened.id, || unopened.session(room)) {
                Ok(session) => unopened.opened(session),
                Err(error) => {
                    state = shared.lock();
                    shared.fail(&mut state, error);
                    let failed = Taken::Unopened(unopened);
                    shared.transition(&mut state, |state| state.table.failed(at, failed));
                    continue;
                }
            },
        };
        state = run_task(scope, shared, at, task);
    }
}

/// Run task `at` until it is blocked, again while an event came as it ran, then park it, or
/// end it if it finished, outside the lock: its memory is freed before it counts as ended. Once
/// the run is over it is put back as it is. The scheduling state, locked.
fn run_task<'scope, W: Write + Send>(
    scope: &'scope Scope<'scope, '_>,
    shared: &'scope Shared<W>,
    at: usize,
    mut task: Task<W>,
) -> MutexGuard<'scope, Guarded<W>> {
    loop {
        let ran = caught(task.id, || {
            task.run_until_blocked(at, &mut Worker { scope, shared })
        });
        let mut state = shared.lock();
        if shared.stop.load(Ordering::Relaxed) {
            shared.fail(&mut state, NativeError::Cancelled);
        }
        let ran = match ran {
            // Asked here, under the lock: the run may have failed since the pass last asked.
            Ok(_) if state.over() => Ran::Stopped,
            Ok(ran) => ran,
            Err(error) => {
                shared.fail(&mut state, error);
                let failed = Taken::Open(task);
                shared.transition(&mut state, |state| state.table.failed(at, failed));
                return state;
            }
        };
        let wait = format!("{:?}", task.wait());
        let passed = shared.transition(&mut state, |state| state.table.passed(at, task, ran));
        let what = match &passed {
            Some((Passed::Again(_), _)) => "again",
            Some((Passed::Parked, _)) | None => "stop",
            Some((Passed::End(_), _)) => "end",
        };
        recording::note(what, at, wait);
        match passed {
            // Woken while it ran: run it again, with the lock released.
            Some((Passed::Again(again), _)) => task = again,
            Some((Passed::Parked, _)) | None => return state,
            Some((Passed::End(task), late)) => {
                drop(state);
                // The reads that landed for it since its last pass.
                drop(late);
                let end = caught(task.id, || task.end());
                state = shared.lock();
                match end {
                    Ok((freed, end)) => {
                        shared.transition(&mut state, |state| state.table.ended(at, freed, end));
                        recording::note("freed", at, "");
                    }
                    Err(error) => shared.fail(&mut state, error),
                }
                return state;
            }
        }
    }
}

/// Make `call` for task `id`, a panic in it the task's error: a worker that unwound past its
/// task would leave the other threads waiting on it for ever.
fn caught<T>(id: u32, call: impl FnOnce() -> Result<T, NativeError>) -> Result<T, NativeError> {
    catch_unwind(AssertUnwindSafe(call))
        .unwrap_or_else(|panic| Err(task_error(id, panicked(&*panic))))
}

fn panicked(panic: &(dyn std::any::Any + Send)) -> String {
    let message = panic
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| panic.downcast_ref::<String>().map(String::as_str));
    format!("panicked: {}", message.unwrap_or("?"))
}

/// An I/O thread: run each submitted read or spill op, outside the lock, then queue its
/// completion, wake its task, and free its place, waking every task that waited for room.
fn io<W>(shared: &Shared<W>, mut jitter: Option<(SplitMix, Duration)>) {
    recording::thread('r');
    let mut state = shared.lock();
    while let Some((at, job)) = shared.signals.next_io(state) {
        recording::note("read", at, "");
        if let Some((rng, most)) = &mut jitter {
            let most = most.as_nanos().min(u64::MAX as u128) as u64;
            std::thread::sleep(Duration::from_nanos(rng.below(most + 1)));
        }
        // Panicking I/O still returns its place and wakes its task, which then fails.
        let completion = catch_unwind(AssertUnwindSafe(|| run_io(shared.sources, job)))
            .unwrap_or_else(|panic| {
                Completion::Failed(format!("I/O {}", panicked(&*panic)).into())
            });
        state = shared.lock();
        recording::note("landed", at, "");
        let late = shared
            .transition(&mut state, |state| state.landed(at, completion))
            .flatten();
        if late.is_some() {
            // Its task has ended: its buffer is freed here, with the lock released.
            drop(state);
            drop(late);
            state = shared.lock();
        }
    }
}

/// The thread that applies events from outside the executor, each under the lock, until the
/// run is over.
fn from_outside<W>(shared: &Shared<W>, events: Receiver<Message>) {
    for message in events {
        let Message::Event(event) = message else {
            return;
        };
        let mut state = shared.lock();
        if state.over() {
            return;
        }
        match event {
            Event::Wake(at) if at < state.table.slots().len() => {
                shared.change(&mut state, |state| state.table.wake(at))
            }
            Event::Wake(at) => {
                let error = NativeError::Graph(format!("a wake for task {at}, which is not here"));
                shared.fail(&mut state, error);
            }
            Event::Release => match state.held.checked_sub(1) {
                Some(held) => shared.change(&mut state, |state| state.held = held),
                None => {
                    let error = NativeError::Graph("a crossing end released twice".into());
                    shared.fail(&mut state, error);
                }
            },
            Event::Fail(error) => shared.fail(&mut state, error),
        }
    }
}

/// What a worker's task asks of the run, each answer under the lock.
struct Worker<'scope, 'env, 'a, W> {
    /// Where it starts the I/O threads its reads and spill ops need.
    scope: &'scope Scope<'scope, 'env>,
    shared: &'scope Shared<'a, W>,
}

impl<W: Send> Host for Worker<'_, '_, '_, W> {
    fn completions(&mut self, at: usize) -> VecDeque<Completion> {
        if !self.shared.pending[at].load(Ordering::Acquire) {
            return VecDeque::new();
        }
        self.shared.lock().completions(at)
    }

    fn wake(&mut self, tasks: &[usize]) {
        let state = &mut self.shared.lock();
        self.shared.change(state, |state| {
            tasks.iter().for_each(|&at| state.table.wake(at))
        });
    }

    fn claim(&mut self, task: u32) -> WcolResult<Option<u32>> {
        let state = &mut self.shared.lock();
        self.shared.change(state, |state| state.table.claim(task))
    }

    fn progressed(&mut self) {
        self.shared.passes.fetch_add(1, Ordering::Relaxed);
    }

    fn submit(&mut self, at: usize, make: impl FnOnce() -> WcolResult<Io>) -> Submitted {
        let shared = self.shared;
        if !shared.lock().reserve(at) {
            return Submitted::NoPlace;
        }
        let io = match make() {
            Ok(io) => io,
            Err(error) => {
                shared.change(&mut shared.lock(), State::free_place);
                return Submitted::Done(Completion::Failed(error));
            }
        };
        recording::note("ask", at, "");
        let most = shared.threads.io;
        let start = shared.change(&mut shared.lock(), |state| state.submit(at, io, most));
        if let Some(thread) = start {
            if let Err(why) = start_io(self.scope, shared, thread) {
                shared.fail(&mut shared.lock(), refused(&why));
            }
        }
        Submitted::Out
    }

    fn grow(&mut self, at: usize, plan: GrowPlan) -> Option<Completion> {
        let state = &mut self.shared.lock();
        Completion::to_growth(
            self.shared
                .change(state, |state| state.table.grow(at, plan)),
        )
    }

    fn grown(&mut self, at: usize, grown: Grown) -> Result<(), BadTransition> {
        let state = &mut self.shared.lock();
        self.shared
            .change(state, |state| state.table.grown(at, grown))
    }

    fn cancelled(&self) -> bool {
        self.shared.signals.over() || self.shared.stop.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests;
