//! The scheduling state the threaded executor's mutex guards, and who is told of a change to it.

use std::collections::VecDeque;
use std::ops::Deref;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::SyncSender;
use std::sync::{Condvar, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use super::super::events::Message;
use super::super::io::{Completion, Io};
use super::super::run::{BadTransition, Idle};
use super::super::table::Landed;
use super::super::task::Table;
use super::super::NativeError;

/// Everything the mutex guards.
pub(super) struct State<W> {
    pub table: Table<W>,
    /// I/O submitted, which no I/O thread has taken yet: at most a place each, so allocated once.
    submitted: VecDeque<(usize, Io)>,
    /// Places in the submission queue, and those free: I/O reserved, queued or in flight holds the
    /// rest.
    places: usize,
    free_places: usize,
    /// Tasks that found no place: a freed place wakes them all.
    waiting_for_room: Vec<usize>,
    pub io: IoThreads,
    /// Crossing ends that may still wake a task: the run is not stalled while any is held.
    pub held: usize,
    /// What the run failed with first.
    pub failed: Option<NativeError>,
    /// Time workers waited for a task, summed.
    pub idle: Duration,
}

/// The I/O pool's threads: those started, and those of them that wait for an op.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct IoThreads {
    pub started: usize,
    pub idle: usize,
}

impl IoThreads {
    /// Whether the pool, of at most `most` threads, starts one more for the `queued` ops: when
    /// they are more than its idle threads, each of which takes one.
    pub fn grows(self, queued: usize, most: usize) -> bool {
        queued > self.idle && self.started < most.max(1)
    }
}

impl<W> State<W> {
    /// The state of a run of the tasks in `table`, none of them started, with `places` places for
    /// I/O and `held` crossing ends held.
    pub fn new(table: Table<W>, places: usize, held: usize) -> Self {
        Self {
            table,
            submitted: VecDeque::with_capacity(places),
            places,
            free_places: places,
            waiting_for_room: Vec::new(),
            io: IoThreads::default(),
            held,
            failed: None,
            idle: Duration::ZERO,
        }
    }

    /// Whether every task has ended, or the run failed: each thread leaves.
    pub fn over(&self) -> bool {
        self.failed.is_some() || self.table.unfinished() == 0
    }

    /// Reads and spill ops reserved, queued or in flight.
    pub fn out(&self) -> usize {
        self.places - self.free_places
    }

    /// I/O no thread has taken yet.
    pub fn submitted(&self) -> usize {
        self.submitted.len()
    }

    /// What a worker does with no task ready.
    pub fn idles(&self) -> Idle {
        self.table.idle(self.out(), self.held)
    }

    /// A place for I/O of task `at`, unless none is free: the task then waits for one.
    pub fn reserve(&mut self, at: usize) -> bool {
        if self.free_places > 0 {
            self.free_places -= 1;
            return true;
        }
        if !self.waiting_for_room.contains(&at) {
            self.waiting_for_room.push(at);
        }
        false
    }

    /// Queue task `at`'s `io` in the place reserved for it: the I/O thread to start for it, by
    /// number, if the pool, of at most `most`, has none idle.
    pub fn submit(&mut self, at: usize, io: Io, most: usize) -> Option<usize> {
        self.submitted.push_back((at, io));
        self.io.grows(self.submitted(), most).then(|| {
            self.io.started += 1;
            self.io.started - 1
        })
    }

    /// Task `at`'s I/O is done, and its place free: a read's completion back, to drop, if the task
    /// has ended.
    pub fn landed(
        &mut self,
        at: usize,
        completion: Completion,
    ) -> Result<Option<Completion>, BadTransition> {
        self.free_place();
        Ok(match self.table.landed(at, completion)? {
            Landed::Waits => None,
            Landed::Late(late) => Some(late),
        })
    }

    /// A place is free again: every task that waits for one looks.
    pub fn free_place(&mut self) {
        self.free_places += 1;
        for at in std::mem::take(&mut self.waiting_for_room) {
            self.table.wake(at);
        }
    }

    fn seen(&self) -> Seen {
        Seen {
            queued: self.table.queued(),
            out: self.out(),
            held: self.held,
            submitted: self.submitted(),
            io_threads: self.io.started,
        }
    }
}

/// What of the state a waiting thread waits for.
struct Seen {
    /// Tasks put on the ready queue since the run began. Not that queue's length: a change that
    /// takes one task and queues another leaves the length as it was.
    queued: usize,
    out: usize,
    held: usize,
    submitted: usize,
    io_threads: usize,
}

/// The state, read as it is and changed only by [`Signals::change`], so that nothing a thread
/// waits for comes about with no thread told. What only takes from it is here, and in
/// [`Signals::next_io`]: it brings nothing about, and is spared the look at what did.
pub(super) struct Guarded<W>(State<W>);

impl<W> Guarded<W> {
    pub fn new(state: State<W>) -> Self {
        Self(state)
    }

    pub fn into_state(self) -> State<W> {
        self.0
    }

    /// [`State::reserve`].
    pub fn reserve(&mut self, at: usize) -> bool {
        self.0.reserve(at)
    }

    /// [`Table::completions`].
    pub fn completions(&mut self, at: usize) -> VecDeque<Completion> {
        self.0.table.completions(at)
    }
}

impl<W> Deref for Guarded<W> {
    type Target = State<W>;

    fn deref(&self) -> &State<W> {
        &self.0
    }
}

/// How the run's threads are told of a change.
#[derive(Default)]
pub(super) struct Signals {
    /// Idle workers wait here for a ready task.
    workers: Condvar,
    /// Idle I/O threads wait here for I/O.
    io: Condvar,
    /// [`State::over`], for a running task to read without the lock, and stop at its next pass.
    over: AtomicBool,
    /// Stops the thread that reads events from outside, if any.
    outside: Option<SyncSender<Message>>,
}

impl Signals {
    pub fn new(outside: Option<SyncSender<Message>>) -> Self {
        Self {
            outside,
            ..Self::default()
        }
    }

    /// Whether the run is over.
    pub fn over(&self) -> bool {
        self.over.load(Ordering::Relaxed)
    }

    /// Make `change`, then tell the threads that wait for what came about:
    ///
    /// - the run is over: every thread;
    /// - tasks were queued: a worker for each;
    /// - none was, but the last of what was out has come back, and leaves a worker something to
    ///   do, to refuse the growths that wait or to fail a run that stalled: one worker;
    /// - I/O was submitted, and no thread is started for it: an I/O thread.
    pub fn change<W, T>(
        &self,
        guarded: &mut Guarded<W>,
        change: impl FnOnce(&mut State<W>) -> T,
    ) -> T {
        let state = &mut guarded.0;
        let before = state.seen();
        let changed = change(state);
        if state.over() {
            if !self.over() {
                self.end();
            }
            return changed;
        }
        let now = state.seen();
        for _ in before.queued..now.queued {
            self.workers.notify_one();
        }
        let came_back = now.out < before.out || now.held < before.held;
        if now.queued == before.queued && came_back && now.out == 0 && state.idles() != Idle::Wait {
            self.workers.notify_one();
        }
        if now.submitted > before.submitted && now.io_threads == before.io_threads {
            self.io.notify_one();
        }
        changed
    }

    /// Stop every thread.
    fn end(&self) {
        self.over.store(true, Ordering::Relaxed);
        self.workers.notify_all();
        self.io.notify_all();
        // A full channel needs no message: its reader sees the run is over at its next event.
        if let Some(outside) = &self.outside {
            let _ = outside.try_send(Message::Over);
        }
    }

    /// A worker waits for a task, its time added to the run's.
    pub fn wait_for_task<'a, W>(
        &self,
        state: MutexGuard<'a, Guarded<W>>,
    ) -> MutexGuard<'a, Guarded<W>> {
        let waited = Instant::now();
        let mut state = wait(&self.workers, state);
        state.0.idle += waited.elapsed();
        state
    }

    /// The I/O a thread runs next, the state let go: waited for while there is none, and `None`
    /// once the run is over.
    pub fn next_io<W>(&self, mut state: MutexGuard<'_, Guarded<W>>) -> Option<(usize, Io)> {
        while !state.over() {
            if let Some(io) = state.0.submitted.pop_front() {
                return Some(io);
            }
            state.0.io.idle += 1;
            state = wait(&self.io, state);
            state.0.io.idle -= 1;
        }
        None
    }
}

fn wait<'a, T>(on: &Condvar, state: MutexGuard<'a, T>) -> MutexGuard<'a, T> {
    on.wait(state).unwrap_or_else(PoisonError::into_inner)
}
