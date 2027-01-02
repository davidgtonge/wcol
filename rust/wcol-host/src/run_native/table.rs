//! The scheduling table an executor owns (`docs/native-host.md`, sections 3 and 6): each task's
//! slot, the ready queue, the completions that wait for each task, the scans' claim queues and
//! the memory pool, with what every executor does to them together. An executor adds what is
//! its own: the threaded one its lock, its workers and its I/O queue, the one on a thread its
//! clock.
//!
//! - **A task is on the ready queue exactly while its slot says so:** unopened or parked, and
//!   queued.
//! - **A completion waits only for a task that will apply it:** one that lands wakes its task in
//!   the same call, and a read that lands for a task finished already comes back to the caller
//!   to drop. A task finishes with no other op out, so any other completion for one is a
//!   scheduler bug, as [`super::run`]'s transitions have theirs. What is done as it is asked
//!   for never comes here: the task's host gives it back at once ([`super::task::Host`]).

use std::collections::VecDeque;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use wcol_data::error::WcolResult;
use wcol_exec::transport::spill::{Grant, GrowPlan};

use wcol_plan::plan::execution_graph::SentKeys;

use super::claims::Claims;
use super::io::Completion;
use super::memory::{Freed, Pool, Room};
use super::run::{
    idle, Asked, BadTransition, Enqueue, Idle, Life, Outstanding, Passed, Ran, Taken,
};
use super::spill::Grown;

/// Tasks that open once others have ended, by their places in the graph.
#[derive(Clone, Debug)]
pub(super) struct Waits {
    pub tasks: Range<usize>,
    pub ends: Range<usize>,
}

impl Waits {
    /// The probe side's scans, for the build side's, which tell it of `keys`.
    pub fn of(keys: &SentKeys) -> Self {
        let [ends, tasks] = keys.places();
        Self { tasks, ends }
    }
}

/// The table of tasks not opened yet `U`, open `T` and ended `E`.
pub(super) struct Table<U, T, E> {
    slots: Vec<Life<U, T, E>>,
    waits: Option<Waits>,
    ready: Vec<usize>,
    /// Tasks ever put on `ready` since the run began, with it ([`Self::queue`]).
    queued: usize,
    completions: Vec<VecDeque<Completion>>,
    /// Whether any of a task's `completions` wait, set and cleared with them.
    pending: Arc<[AtomicBool]>,
    claims: Claims,
    pool: Pool,
    /// Tasks not ended yet.
    unfinished: usize,
}

/// A place in the ready queue, as it is now: not a task, which the table's other calls take. To
/// find a task's place there took up to 0.1% more instructions with 128 reducers.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct ReadyPlace(pub usize);

/// A task taken to run.
pub(super) struct Started<U, T> {
    /// Where it is in the table.
    pub at: usize,
    pub task: Taken<U, T>,
    /// The room it opens in, if it has not.
    pub room: Room,
}

/// What became of a completion.
pub(super) enum Landed {
    /// It waits for its task, which is woken.
    Waits,
    /// Its task has finished and nothing will apply it: the caller's to drop, where that costs
    /// no other thread.
    Late(Completion),
}

impl<U, T, E> Table<U, T, E> {
    /// `slots`, each unopened or parked and queued, all ready but those that `waits` has wait.
    pub fn new(
        slots: Vec<Life<U, T, E>>,
        waits: Option<Waits>,
        claims: Claims,
        pool: Pool,
    ) -> Self {
        Self {
            ready: (0..slots.len()).collect(),
            queued: 0,
            completions: slots.iter().map(|_| VecDeque::new()).collect(),
            pending: slots.iter().map(|_| AtomicBool::new(false)).collect(),
            unfinished: slots.len(),
            slots,
            waits,
            claims,
            pool,
        }
    }

    /// Whether task `at` is to open only once others have ended, and not all have.
    fn waits(&self, at: usize) -> bool {
        let runs = |ends: &Range<usize>| {
            let has_ended = |life: &Life<U, T, E>| matches!(life, Life::Ended(_));
            !self.slots[ends.clone()].iter().all(has_ended)
        };
        (self.waits.as_ref()).is_some_and(|waits| waits.tasks.contains(&at) && runs(&waits.ends))
    }

    pub fn slots(&self) -> &[Life<U, T, E>] {
        &self.slots
    }

    /// The tasks to run, each once.
    pub fn ready(&self) -> &[usize] {
        &self.ready
    }

    /// How many times a task was put on the ready queue since the run began, for an executor
    /// that tells a worker of each.
    pub fn queued(&self) -> usize {
        self.queued
    }

    fn queue(&mut self, at: usize) {
        self.ready.push(at);
        self.queued += 1;
    }

    /// Whether completions wait for each task, to read where the table is locked away: a pass
    /// need not take the lock to find none. One that lands wakes its task, so one missed here
    /// is seen when the task runs again.
    pub fn pending(&self) -> Arc<[AtomicBool]> {
        self.pending.clone()
    }

    pub fn unfinished(&self) -> usize {
        self.unfinished
    }

    /// The run's end: every slot, and the pool.
    pub fn into_slots(self) -> (Vec<Life<U, T, E>>, Pool) {
        (self.slots, self.pool)
    }

    /// An event for task `at`. Kept out of a task's pass: inlined there, a wake, which is rare, took
    /// registers from its loop of steps, and Q13 and Q16 took 0.05% more instructions on arm64.
    #[inline(never)]
    pub fn wake(&mut self, at: usize) {
        if self.slots[at].wake() == Enqueue::Yes {
            self.queue(at);
        }
    }

    /// Take the task at `place` off the ready queue to run: `None` for a scan that waits its turn,
    /// which is queued again once a task ends ([`Pool::open`]).
    pub fn start(&mut self, place: ReadyPlace) -> Result<Option<Started<U, T>>, BadTransition> {
        let at = self.ready.swap_remove(place.0);
        let room = match self.waits(at) {
            true => None,
            false => self.pool.open(at),
        };
        let Some(room) = room else {
            self.slots[at].turned_away()?;
            return Ok(None);
        };
        let task = self.slots[at].start()?;
        Ok(Some(Started { at, task, room }))
    }

    /// A pass of `task`, task `at`, is over: what became of it, and, of a finished one, the
    /// completions that waited for it, for the caller to drop.
    pub fn passed(
        &mut self,
        at: usize,
        task: T,
        ran: Ran,
    ) -> Result<(Passed<T>, VecDeque<Completion>), BadTransition> {
        let passed = self.slots[at].passed(task, ran)?;
        let late = match passed {
            Passed::End(_) => self.completions(at),
            Passed::Again(_) | Passed::Parked => VecDeque::new(),
        };
        Ok((passed, late))
    }

    /// Task `at` failed to open, or to run: it is kept until the run it failed has stopped.
    pub fn failed(&mut self, at: usize, task: Taken<U, T>) -> Result<(), BadTransition> {
        self.slots[at].failed(task)
    }

    /// What the run does with no task ready, `io` reads and spill ops out, and `held` crossing
    /// ends held.
    pub fn idle(&self, io: usize, held: usize) -> Idle {
        let runs = |life: &&Life<U, T, E>| matches!(life, Life::Running { .. } | Life::Ending);
        let running = self.slots.iter().filter(runs).count();
        let out = Outstanding { running, io, held };
        idle(self.unfinished, self.pool.growths_wait(), out)
    }

    /// Task `at` is `freed`, its memory credited now, and its `end` made of the most it held of
    /// the budget: the scans there is room for are ready, and the growths there is room for
    /// granted.
    pub fn ended(
        &mut self,
        at: usize,
        freed: Freed,
        end: impl FnOnce(u64) -> E,
    ) -> Result<(), BadTransition> {
        let Some(held) = self.pool.ended(at, freed) else {
            return Err(self.slots[at].bad(Asked::End));
        };
        self.slots[at].ended(end(held))?;
        self.unfinished -= 1;
        // Each end tries all that wait, and each try goes over the ready queue: the cube of the
        // scans, 2 ms for 128, and a graph has no more (`MAX_SCANS` in `wcol-plan`), as a task
        // takes an input stream from each.
        for at in 0..self.slots.len() {
            if self.slots[at].try_again() == Enqueue::Yes {
                self.queue(at);
            }
        }
        self.grant_growths()
    }

    /// The completions that wait for task `at`, oldest first.
    pub fn completions(&mut self, at: usize) -> VecDeque<Completion> {
        if self.completions[at].is_empty() {
            return VecDeque::new();
        }
        self.pending[at].store(false, Ordering::Relaxed);
        std::mem::take(&mut self.completions[at])
    }

    /// A completion for task `at`, of I/O or of a growth that waited: it waits for the task,
    /// which is woken to apply it, unless the task has finished.
    pub fn landed(&mut self, at: usize, completion: Completion) -> Result<Landed, BadTransition> {
        match (&self.slots[at], &completion) {
            (Life::Unopened { .. }, _) => Err(self.slots[at].bad(Asked::Land)),
            (Life::Parked { .. } | Life::Running { .. }, _) => {
                self.completions[at].push_back(completion);
                self.pending[at].store(true, Ordering::Release);
                self.wake(at);
                Ok(Landed::Waits)
            }
            (Life::Ending | Life::Ended(_), Completion::Read { .. } | Completion::Failed(_)) => {
                Ok(Landed::Late(completion))
            }
            (Life::Ending | Life::Ended(_), Completion::Spilled { .. } | Completion::Grown(_)) => {
                Err(self.slots[at].bad(Asked::Land))
            }
        }
    }

    /// The next unit for scan `task`, `None` when its group has none left.
    pub fn claim(&mut self, task: u32) -> WcolResult<Option<u32>> {
        self.claims.next(task)
    }

    /// The pool's answer to task `at`'s growth: `None` for one that waits, and lands for the task
    /// once memory comes back ([`Pool::grow`]).
    pub fn grow(&mut self, at: usize, plan: GrowPlan) -> WcolResult<Option<Grant>> {
        self.pool.grow(at, plan)
    }

    /// Task `at` has grown: its temporary bytes go back, and the growths there is then room for
    /// are granted.
    pub fn grown(&mut self, at: usize, grown: Grown) -> Result<(), BadTransition> {
        self.pool.grown(at, grown);
        self.grant_growths()
    }

    /// Grant the waiting growths that memory given back has room for.
    fn grant_growths(&mut self) -> Result<(), BadTransition> {
        let granted = self.pool.granted();
        self.answer_growths(granted, Grant::Granted)
    }

    /// Refuse the waiting growths, as no task runs that could give memory back: their scans are
    /// ready, each to fail.
    pub fn refuse_growths(&mut self) -> Result<(), BadTransition> {
        let refused = self.pool.refuse_waiting();
        self.answer_growths(refused, Grant::Refused)
    }

    fn answer_growths(&mut self, tasks: Vec<usize>, grant: Grant) -> Result<(), BadTransition> {
        for at in tasks {
            self.landed(at, Completion::Grown(grant))?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
