//! The threaded executor (`docs/native-host.md` sections 2, 3 and 5): workers that each run a
//! task until it is blocked, and the I/O pool, threads that run its reads and spill ops.
//!
//! - **One mutex guards the scheduling state:** the run states, the ready queue, each task's
//!   completions, the claim queues, and the I/O submission queue with its places. A state
//!   change and its queue insertion happen under it together. It is never held while a task
//!   steps or a read runs.
//! - **A worker owns the task it runs.** Dispatch takes the task out of the table and parking
//!   puts it back, so no lock guards a session, and kernels take none. A task's first dispatch
//!   opens its session, outside the lock, so tasks open in parallel and a worker starts as soon
//!   as its first task is open. A task that finishes is ended by its worker, outside the lock,
//!   and only its end goes back: its memory is freed before it counts as finished.
//! - **A place in the submission queue is reserved before I/O is taken.** A task that finds
//!   none is not given the read or spill op, waits for room and parks; a freed place wakes every
//!   waiting task. The op's buffer, the scan's or the reducer's own, is lent with it until its
//!   completion, which the worker that next runs the task applies. An I/O thread never touches
//!   a session, and a worker never waits on a file: a task whose op is out parks.
//! - **The pool answers growths under the mutex** ([`super::memory`]); the task grows in its
//!   next step, outside it, and its temporary bytes go back under it once that step returns.
//!   An ended task's memory is credited once its worker has freed it.
//! - **A failed or stalled run stops every thread,** and the scope joins them all, with the
//!   I/O in flight, before any task or lent buffer is dropped. A task that failed, opening or
//!   running, keeps its edge ends until then, so the run's error is its own, not a
//!   neighbour's at an end gone.
//! - **Threads outside the executor** (the multiprocess host's transport, which holds the far
//!   halves of the edges that cross to other processes) send it [`Event`]s, applied under the
//!   lock by one more thread. A run is not stalled while any crossing end is held: one may
//!   still wake a task. Whether a stall crosses processes is the coordinator's to judge, from
//!   each process's answer to a probe ([`Probed`]).

use std::collections::VecDeque;
use std::io::Write;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{sync_channel, Receiver, SyncSender};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError, TryLockError};
use std::time::{Duration, Instant};

use wcol_exec::transport::spill::GrowPlan;

use super::claims::Claims;
use super::memory::{Memory, Pool};
use super::run::{finish, park, start, wake, BadTransition, Enqueue};
use super::{
    earliest_tier, ended, run_io, task_error, Completion, Ended, Host, Io, NativeError, Run, Slot,
    Source, SplitMix, Task, Wait, Waited,
};

/// Places in the I/O submission queue by default: eight scans' read windows (`fetch_depth`).
pub const IO_PLACES: usize = 64;

/// I/O threads by default. Measured on full hits with four workers on an M4 (2026-12-12): one,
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
pub struct Threads {
    /// Workers that run tasks.
    pub workers: usize,
    /// I/O threads that run reads and spill ops: the I/O pool.
    pub io: usize,
    /// Places in the I/O submission queue: reads and spill ops reserved, queued or in flight.
    pub io_places: usize,
    /// Delay each op by a random time under the duration, from the seed: storage that answers
    /// late and out of order, as the single-thread executor's seeded order does.
    pub io_jitter: Option<(u64, Duration)>,
}

impl Threads {
    /// `workers` workers, with I/O on [`IO_THREADS`] threads and [`IO_PLACES`] places.
    pub fn new(workers: usize) -> Self {
        Self {
            workers,
            io: IO_THREADS,
            io_places: IO_PLACES,
            io_jitter: None,
        }
    }
}

/// What a thread outside the executor tells it.
pub enum Event {
    /// An edge end of task `at` moved: wake it.
    Wake(usize),
    /// A crossing end can wake no task again.
    Release,
    /// The outside failed: fail the run.
    Fail(NativeError),
    /// Answer how the executor stands, unless the run is over.
    Probe(SyncSender<Probed>),
}

/// How a probe from outside finds the executor.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Probed {
    /// A task runs or is ready, or a read is outstanding.
    Busy,
    /// Nothing moves until an event from outside: whether a task is still unfinished.
    Quiet { waiting: bool },
}

/// Where threads outside the executor send it [`Event`]s, until the run is over, and how far
/// it has got.
#[derive(Clone)]
pub struct Events {
    events: SyncSender<Message>,
    passes: Arc<AtomicU64>,
}

/// The executor's side of [`Events`].
pub struct Outside {
    events: Receiver<Message>,
    /// For the executor to stop the thread that reads `events` once the run is over.
    own: SyncSender<Message>,
    /// Crossing ends that may still wake a task, each until its [`Event::Release`].
    held: usize,
    passes: Arc<AtomicU64>,
}

enum Message {
    Event(Event),
    /// The run is over: sent by the executor itself.
    Over,
}

/// A channel of `capacity` events from outside the executor, for a run whose `held` crossing
/// ends may each wake a task until released. A full channel makes its sender wait.
pub fn outside(held: usize, capacity: usize) -> (Events, Outside) {
    let (tx, rx) = sync_channel(capacity.max(1));
    let passes = Arc::new(AtomicU64::new(0));
    let outside = Outside {
        events: rx,
        own: tx.clone(),
        held,
        passes: Arc::clone(&passes),
    };
    (Events { events: tx, passes }, outside)
}

impl Events {
    /// Send `event`: `false` once the run is over, when nothing reads it.
    pub fn send(&self, event: Event) -> bool {
        self.events.send(Message::Event(event)).is_ok()
    }

    /// The tasks' passes so far that made progress: moved data on an edge, took or completed
    /// I/O, or stepped. It rises while the run works, its spill included, and stops while
    /// every task waits, or one hangs.
    pub fn passes(&self) -> u64 {
        self.passes.load(Ordering::Relaxed)
    }
}

/// Run `tasks`, each unopened or parked, to their end, granting growths from `pool`, with
/// events from `outside`: the tasks, the time threads waited, and what the pool did.
pub(super) fn run<W: Write + Send>(
    tasks: Vec<Slot<W>>,
    claims: Claims,
    pool: Pool,
    sources: &[Source],
    threads: Threads,
    outside: Option<Outside>,
) -> Result<(Vec<Ended<W>>, Waited, Memory), NativeError> {
    let count = tasks.len();
    if trace::on() {
        trace::now();
    }
    let places = threads.io_places.max(1);
    let (events, own, held, passes) = match outside {
        Some(Outside {
            events,
            own,
            held,
            passes,
        }) => (Some(events), Some(own), held, passes),
        None => (None, None, 0, Arc::default()),
    };
    let shared = Shared {
        tiers: tasks.iter().map(Slot::tier).collect(),
        state: Mutex::new(State {
            run: vec![Run::Queued; count],
            tasks,
            ready: (0..count).collect(),
            completions: (0..count).map(|_| VecDeque::new()).collect(),
            claims,
            pool,
            submitted: VecDeque::with_capacity(places),
            free_places: places,
            waiting_for_room: Vec::new(),
            running: 0,
            unfinished: count,
            held,
            over: count == 0,
            failed: None,
            idle: Duration::ZERO,
        }),
        workers: Condvar::new(),
        io: Condvar::new(),
        pending: (0..count).map(|_| AtomicBool::new(false)).collect(),
        cancelled: AtomicBool::new(false),
        lock_wait: AtomicU64::new(0),
        passes,
        own,
        places,
        sources,
    };
    std::thread::scope(|scope| {
        // A run with no task is over before it starts, so nothing would stop this thread.
        if let Some(events) = events.filter(|_| count > 0) {
            let shared = &shared;
            scope.spawn(move || from_outside(shared, events));
        }
        for thread in 0..threads.io.max(1) {
            let jitter = threads
                .io_jitter
                .map(|(seed, most)| (SplitMix(seed.wrapping_add(thread as u64)), most));
            let shared = &shared;
            scope.spawn(move || io(shared, jitter));
        }
        for _ in 0..threads.workers.max(1) {
            scope.spawn(|| work(&shared));
        }
    });
    let state = shared
        .state
        .into_inner()
        .unwrap_or_else(PoisonError::into_inner);
    trace::flush(threads.workers.max(1));
    if let Some(failed) = state.failed {
        return Err(failed);
    }
    // Each worker puts its task, or its end, back before it leaves, and the scope has joined
    // them all.
    let waited = Waited {
        idle: state.idle,
        lock: Duration::from_nanos(shared.lock_wait.into_inner()),
    };
    Ok((ended(state.tasks)?, waited, state.pool.memory()))
}

// MEASUREMENT ONLY (sub-row-group-units): a timeline of claims, finishes, busy and idle spans.
pub(super) mod trace {
    use std::sync::Mutex;
    use std::time::Instant;
    pub static EVENTS: Mutex<Vec<(char, i64, u128, u128)>> = Mutex::new(Vec::new());
    pub static BASE: Mutex<Option<Instant>> = Mutex::new(None);
    pub fn on() -> bool {
        std::env::var_os("WCOL_TIMELINE").is_some()
    }
    pub fn now() -> u128 {
        BASE.lock()
            .unwrap()
            .get_or_insert_with(Instant::now)
            .elapsed()
            .as_micros()
    }
    pub fn push(kind: char, id: i64, a: u128, b: u128) {
        if on() {
            EVENTS.lock().unwrap().push((kind, id, a, b));
        }
    }
    pub fn flush(workers: usize) {
        if !on() {
            return;
        }
        let events = std::mem::take(&mut *EVENTS.lock().unwrap());
        *BASE.lock().unwrap() = None;
        let path = std::env::var("WCOL_TIMELINE").unwrap();
        let mut out = format!("{{\"workers\":{workers},\"events\":[");
        for (i, (k, id, a, b)) in events.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            out.push_str(&format!("[\"{k}\",{id},{a},{b}]"));
        }
        out.push_str("]}\n");
        use std::io::Write;
        let mut f = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .unwrap();
        f.write_all(out.as_bytes()).unwrap();
    }
}

struct Shared<'a, W> {
    state: Mutex<State<W>>,
    /// Idle workers wait here for a ready task.
    workers: Condvar,
    /// Idle I/O threads wait here for I/O.
    io: Condvar,
    /// A completion waits for the task: read without the lock, so a step need not take it to
    /// find none; set and cleared under it. A completion also wakes its task, so one missed
    /// here is seen when the task runs again.
    pending: Vec<AtomicBool>,
    /// The run is over: a running task stops at its next pass.
    cancelled: AtomicBool,
    /// Nanoseconds threads waited for `state`'s lock, summed: the scheduler's contention.
    lock_wait: AtomicU64,
    /// Passes that made progress, for [`Events::passes`].
    passes: Arc<AtomicU64>,
    /// Stops the thread that reads events from outside, if any.
    own: Option<SyncSender<Message>>,
    tiers: Vec<u32>,
    places: usize,
    sources: &'a [Source<'a>],
}

/// Everything the mutex guards.
struct State<W> {
    run: Vec<Run>,
    tasks: Vec<Slot<W>>,
    ready: Vec<usize>,
    completions: Vec<VecDeque<Completion>>,
    claims: Claims,
    pool: Pool,
    /// I/O submitted, which no I/O thread has taken yet: at most a place each, so allocated once.
    submitted: VecDeque<(usize, Io)>,
    /// Free places in the submission queue: I/O reserved, queued or in flight holds the rest.
    free_places: usize,
    /// Tasks that found no place: a freed place wakes them all.
    waiting_for_room: Vec<usize>,
    running: usize,
    unfinished: usize,
    /// Crossing ends that may still wake a task: the run is not stalled while any is held.
    held: usize,
    /// Every task finished, or the run failed: each thread leaves.
    over: bool,
    failed: Option<NativeError>,
    /// Time workers waited for a task, summed.
    idle: Duration,
}

impl<W> Shared<'_, W> {
    /// Lock the scheduling state, timing the wait only when another thread holds it.
    fn lock(&self) -> MutexGuard<'_, State<W>> {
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

    fn wake(&self, state: &mut State<W>, at: usize) {
        let (run, enqueue) = wake(state.run[at]);
        state.run[at] = run;
        if enqueue == Enqueue::Yes {
            state.ready.push(at);
            self.workers.notify_one();
        }
    }

    /// Fail the run with `error`, unless it failed already, and stop every thread.
    fn fail(&self, state: &mut State<W>, error: NativeError) {
        state.failed.get_or_insert(error);
        self.end(state);
    }

    fn end(&self, state: &mut State<W>) {
        state.over = true;
        self.cancelled.store(true, Ordering::Relaxed);
        self.workers.notify_all();
        self.io.notify_all();
        // A full channel needs no message: its reader sees the run is over at its next event.
        if let Some(own) = &self.own {
            let _ = own.try_send(Message::Over);
        }
    }
}

/// A worker: take the ready task of the earliest tier, run it until it is blocked, put it
/// back; wait when none is ready, and fail the run when nothing can ever be.
fn work<W: Write>(shared: &Shared<W>) {
    let mut state = shared.lock();
    loop {
        if state.over {
            return;
        }
        let Some(index) = earliest_tier(&state.ready, &shared.tiers) else {
            if state.running == 0 && state.free_places == shared.places && state.held == 0 {
                // No task runs, none is ready, and no I/O or crossing end is outstanding:
                // nothing can wake one.
                let waiting: Vec<(u32, Wait)> = state
                    .tasks
                    .iter()
                    .filter_map(|slot| match slot {
                        Slot::Parked(task) => Some((task.id, task.wait())),
                        // Queued until it first runs, so never what a stall waits on.
                        Slot::Unopened(_) | Slot::Running | Slot::Ended(_) => None,
                    })
                    .collect();
                shared.fail(&mut state, NativeError::Stalled { waiting });
                return;
            }
            let waited = Instant::now();
            let t0 = if trace::on() { trace::now() } else { 0 };
            state = shared
                .workers
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
            state.idle += waited.elapsed();
            if trace::on() {
                trace::push('i', -1, t0, trace::now());
            }
            continue;
        };
        let at = state.ready.swap_remove(index);
        let held = start(state.run[at]).map(|run| {
            state.run[at] = run;
            std::mem::replace(&mut state.tasks[at], Slot::Running)
        });
        let mut slot = match held {
            Ok(slot @ (Slot::Unopened(_) | Slot::Parked(_))) => slot,
            Ok(other) => {
                state.tasks[at] = other;
                let bad = BadTransition {
                    from: Run::Queued,
                    to: "start, while another worker holds it or once ended",
                };
                shared.fail(&mut state, bad.into());
                return;
            }
            Err(bad) => {
                shared.fail(&mut state, bad.into());
                return;
            }
        };
        state.running += 1;
        drop(state);
        let mut task = match slot.take_task() {
            Ok(task) => task,
            Err(error) => {
                state = shared.lock();
                shared.fail(&mut state, error);
                // Its edge ends drop with the run, now that it has failed.
                state.tasks[at] = slot;
                state.running -= 1;
                continue;
            }
        };
        let t0 = if trace::on() { trace::now() } else { 0 };
        state = run_task(shared, at, &mut task);
        if trace::on() {
            trace::push('b', at as i64, t0, trace::now());
        }
        if state.run[at] == Run::Finished {
            trace::push(
                'f',
                at as i64,
                if trace::on() { trace::now() } else { 0 },
                0,
            );
            drop(state);
            let end = task.end();
            state = shared.lock();
            match end {
                Ok(mut end) => {
                    end.held = state.pool.ended(at);
                    state.tasks[at] = Slot::Ended(end);
                }
                Err(error) => shared.fail(&mut state, error),
            }
            state.unfinished -= 1;
            if state.unfinished == 0 {
                shared.end(&mut state);
            }
        } else {
            state.tasks[at] = Slot::Parked(task);
        }
        state.running -= 1;
    }
}

/// Run task `at` until it is blocked, again while an event came as it ran, and set its run
/// state: the scheduling state, locked. A finished task is the caller's to end.
fn run_task<'s, W: Write>(
    shared: &'s Shared<W>,
    at: usize,
    task: &mut Task<W>,
) -> MutexGuard<'s, State<W>> {
    loop {
        let ran = catch_unwind(AssertUnwindSafe(|| {
            task.run_until_blocked(at, &mut Worker { shared })
        }))
        .unwrap_or_else(|panic| Err(task_error(task.id, panicked(&*panic))));
        let mut state = shared.lock();
        let run = state.run[at];
        let next = ran.and_then(|finished| Ok(if finished { finish(run)? } else { park(run)? }));
        match next {
            Ok(next) => {
                state.run[at] = next;
                if next == Run::Running {
                    // Woken while it ran: run it again, with the lock released.
                    continue;
                }
            }
            Err(error) => shared.fail(&mut state, error),
        }
        return state;
    }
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
    let mut state = shared.lock();
    loop {
        if state.over {
            return;
        }
        let Some((at, job)) = state.submitted.pop_front() else {
            state = shared
                .io
                .wait(state)
                .unwrap_or_else(PoisonError::into_inner);
            continue;
        };
        drop(state);
        if let Some((rng, most)) = &mut jitter {
            let most = most.as_nanos().min(u64::MAX as u128) as u64;
            std::thread::sleep(Duration::from_nanos(rng.below(most + 1)));
        }
        // Panicking I/O still returns its place and wakes its task, which then fails.
        let completion = catch_unwind(AssertUnwindSafe(|| run_io(shared.sources, job)))
            .unwrap_or_else(|panic| Completion::Failed(format!("I/O {}", panicked(&*panic))));
        state = shared.lock();
        state.completions[at].push_back(completion);
        shared.pending[at].store(true, Ordering::Release);
        state.free_places += 1;
        shared.wake(&mut state, at);
        for waiting in std::mem::take(&mut state.waiting_for_room) {
            shared.wake(&mut state, waiting);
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
        if state.over {
            return;
        }
        match event {
            Event::Wake(at) if at < state.run.len() => shared.wake(&mut state, at),
            Event::Wake(at) => {
                let error = NativeError::Graph(format!("a wake for task {at}, which is not here"));
                shared.fail(&mut state, error);
            }
            Event::Release => match state.held.checked_sub(1) {
                Some(held) => {
                    state.held = held;
                    if held == 0 {
                        // Idle workers check again whether anything can wake a task.
                        shared.workers.notify_all();
                    }
                }
                None => {
                    let error = NativeError::Graph("a crossing end released twice".into());
                    shared.fail(&mut state, error);
                }
            },
            Event::Fail(error) => shared.fail(&mut state, error),
            Event::Probe(answer) => {
                let quiet = state.running == 0
                    && state.ready.is_empty()
                    && state.free_places == shared.places;
                let probed = match quiet {
                    true => Probed::Quiet {
                        waiting: state.unfinished > 0,
                    },
                    false => Probed::Busy,
                };
                // Its one place is the answer's: a prober that stopped waiting needs none.
                let _ = answer.try_send(probed);
            }
        }
    }
}

/// What a worker's task asks of the run, each answer under the lock.
struct Worker<'s, 'a, W> {
    shared: &'s Shared<'a, W>,
}

impl<W> Host for Worker<'_, '_, W> {
    fn completions(&mut self, at: usize) -> VecDeque<Completion> {
        if !self.shared.pending[at].load(Ordering::Acquire) {
            return VecDeque::new();
        }
        let mut state = self.shared.lock();
        self.shared.pending[at].store(false, Ordering::Relaxed);
        std::mem::take(&mut state.completions[at])
    }

    fn wake(&mut self, tasks: &[usize]) {
        let mut state = self.shared.lock();
        for &at in tasks {
            self.shared.wake(&mut state, at);
        }
    }

    fn claim(&mut self, task: u32) -> Result<Option<u32>, String> {
        let got = self.shared.lock().claims.next(task);
        if trace::on() {
            let unit = match &got {
                Ok(Some(u)) => *u as u128,
                _ => u128::MAX,
            };
            trace::push('c', task as i64, trace::now(), unit);
        }
        got
    }

    fn progressed(&mut self) {
        self.shared.passes.fetch_add(1, Ordering::Relaxed);
    }

    fn reserve(&mut self, at: usize) -> bool {
        let mut state = self.shared.lock();
        if state.free_places > 0 {
            state.free_places -= 1;
            return true;
        }
        if !state.waiting_for_room.contains(&at) {
            state.waiting_for_room.push(at);
        }
        false
    }

    fn submit(&mut self, at: usize, job: Io) {
        self.shared.lock().submitted.push_back((at, job));
        self.shared.io.notify_one();
    }

    /// The op needs no I/O, so it is done: its task, running, applies the completion at its
    /// next pass, which the op's progress guarantees.
    fn spilled(&mut self, at: usize) {
        let done = Completion::Spill {
            ok: true,
            waited: Duration::ZERO,
        };
        self.shared.lock().completions[at].push_back(done);
        self.shared.pending[at].store(true, Ordering::Release);
    }

    fn grow(&mut self, at: usize, plan: GrowPlan) -> bool {
        let mut state = self.shared.lock();
        let ok = state.pool.grant(at, plan);
        let waited = Duration::ZERO;
        state.completions[at].push_back(Completion::Spill { ok, waited });
        self.shared.pending[at].store(true, Ordering::Release);
        ok
    }

    fn grown(&mut self, at: usize) {
        self.shared.lock().pool.grown(at);
    }

    fn cancelled(&self) -> bool {
        self.shared.cancelled.load(Ordering::Relaxed)
    }
}
