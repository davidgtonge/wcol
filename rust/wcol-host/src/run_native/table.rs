//! The scheduling table an executor owns (`docs/native-host.md`, sections 3 and 6): each task's
//! slot, the ready queue, the completions that wait for each task, the scans' claim queues and
//! the memory pool, with what every executor does to them together. An executor adds what is
//! its own: the threaded one its lock, its workers and its I/O queue, the one on a thread its
//! clock.
//!
//! - **A task is on the ready queue exactly while its slot says so:** unopened and not waiting
//!   its turn, or parked and queued.
//! - **A completion waits only for a task that will apply it:** one that lands wakes its task in
//!   the same call, and a read that lands for a task finished already comes back to the caller
//!   to drop. A task finishes with no other op out, and is answered only while it runs: any
//!   other is a scheduler bug, as [`super::run`]'s transitions have theirs.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use wcol_exec::transport::spill::Grant;

use super::claims::Claims;
use super::io::Completion;
use super::memory::Pool;
use super::run::{BadTransition, Enqueue, Life, Passed, Taken};

/// The table of tasks not opened yet `U`, open `T` and ended `E`.
pub(super) struct Table<U, T, E> {
    slots: Vec<Life<U, T, E>>,
    ready: Vec<usize>,
    completions: Vec<VecDeque<Completion>>,
    /// Whether any of a task's `completions` wait, set and cleared with them.
    pending: Arc<[AtomicBool]>,
    pub claims: Claims,
    pub pool: Pool,
    /// Tasks not ended yet.
    unfinished: usize,
}

/// What became of a completion.
pub(super) enum Landed {
    /// It waits for its task, which a wake may have put on the ready queue.
    Waits(Enqueue),
    /// Its task has finished and nothing will apply it: the caller's to drop, where that costs
    /// no other thread.
    Late(Completion),
}

impl<U, T, E> Table<U, T, E> {
    /// `slots`, each unopened or parked and queued, all ready.
    pub fn new(slots: Vec<Life<U, T, E>>, claims: Claims, pool: Pool) -> Self {
        Self {
            ready: (0..slots.len()).collect(),
            completions: slots.iter().map(|_| VecDeque::new()).collect(),
            pending: slots.iter().map(|_| AtomicBool::new(false)).collect(),
            unfinished: slots.len(),
            slots,
            claims,
            pool,
        }
    }

    pub fn slots(&self) -> &[Life<U, T, E>] {
        &self.slots
    }

    /// The tasks to run, each once.
    pub fn ready(&self) -> &[usize] {
        &self.ready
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

    /// An event for task `at`.
    pub fn wake(&mut self, at: usize) -> Enqueue {
        let enqueue = self.slots[at].wake();
        if enqueue == Enqueue::Yes {
            self.ready.push(at);
        }
        enqueue
    }

    /// Take the ready queue's task at `index` to run, and where it is in the table: `None` for
    /// a scan that waits its turn, which is queued again once a task ends ([`Pool::open`]).
    pub fn start(&mut self, index: usize) -> Result<Option<(usize, Taken<U, T>)>, BadTransition> {
        let at = self.ready.swap_remove(index);
        if !self.pool.open(at) {
            return Ok(None);
        }
        Ok(Some((at, self.slots[at].start()?)))
    }

    /// A pass of task `at` is over, `finished` or blocked: what its worker does next, and, of a
    /// finished task, the completions that waited for it, for the caller to drop.
    pub fn passed(
        &mut self,
        at: usize,
        finished: bool,
    ) -> Result<(Passed, VecDeque<Completion>), BadTransition> {
        let passed = self.slots[at].passed(finished)?;
        let late = match passed {
            Passed::End => self.completions(at),
            Passed::Again | Passed::Park => VecDeque::new(),
        };
        Ok((passed, late))
    }

    /// Put the blocked task `at` back.
    pub fn park(&mut self, at: usize, task: T) -> Result<(), BadTransition> {
        self.slots[at].park(task)
    }

    /// Task `at` failed to open, or to run: it is kept until the run it failed has stopped.
    pub fn failed(&mut self, at: usize, task: Taken<U, T>) -> Result<(), BadTransition> {
        self.slots[at].failed(task)
    }

    /// Task `at` is freed, its memory credited now, and its `end` made of the most it held of
    /// the budget: the scans there is room for are ready, and the growths there is room for
    /// granted. How many tasks that put on the ready queue.
    pub fn ended(&mut self, at: usize, end: impl FnOnce(u64) -> E) -> Result<usize, BadTransition> {
        let pool = &mut self.pool;
        self.slots[at].ended(|| end(pool.ended(at)))?;
        self.unfinished -= 1;
        let woken = self.pool.woken();
        self.ready.extend(&woken);
        Ok(woken.len() + self.grant_growths()?)
    }

    /// The completions that wait for task `at`, oldest first.
    pub fn completions(&mut self, at: usize) -> VecDeque<Completion> {
        self.pending[at].store(false, Ordering::Relaxed);
        std::mem::take(&mut self.completions[at])
    }

    fn keep(&mut self, at: usize, completion: Completion) {
        self.completions[at].push_back(completion);
        self.pending[at].store(true, Ordering::Release);
    }

    /// A completion for task `at` from outside its pass, as I/O that landed: it waits for the
    /// task, which is woken to apply it, unless the task has finished.
    pub fn landed(&mut self, at: usize, completion: Completion) -> Result<Landed, BadTransition> {
        match (&self.slots[at], &completion) {
            (Life::Unopened(_), _) => Err(self.slots[at].bad("take a completion")),
            (Life::Parked { .. } | Life::Running { .. }, _) => {
                self.keep(at, completion);
                Ok(Landed::Waits(self.wake(at)))
            }
            (Life::Ending | Life::Ended(_), Completion::Read { .. } | Completion::Failed(_)) => {
                Ok(Landed::Late(completion))
            }
            (Life::Ending | Life::Ended(_), Completion::Spilled { .. } | Completion::Grown(_)) => {
                Err(self.slots[at].bad("take a completion"))
            }
        }
    }

    /// The answer to what task `at` asked in the pass it is running, which goes on to apply
    /// it: no wake.
    pub fn answer(&mut self, at: usize, completion: Completion) -> Result<(), BadTransition> {
        match &self.slots[at] {
            Life::Running { .. } => {
                self.keep(at, completion);
                Ok(())
            }
            other @ (Life::Unopened(_) | Life::Parked { .. } | Life::Ending | Life::Ended(_)) => {
                Err(other.bad("take an answer"))
            }
        }
    }

    /// Grant the waiting growths that memory given back has room for: how many tasks that put
    /// on the ready queue.
    pub fn grant_growths(&mut self) -> Result<usize, BadTransition> {
        let granted = self.pool.granted();
        self.answer_growths(granted, Grant::Granted)
    }

    /// Refuse the waiting growths, as no task runs that could give memory back: how many tasks
    /// that put on the ready queue.
    pub fn refuse_growths(&mut self) -> Result<usize, BadTransition> {
        let refused = self.pool.refuse_waiting();
        self.answer_growths(refused, Grant::Refused)
    }

    fn answer_growths(&mut self, tasks: Vec<usize>, grant: Grant) -> Result<usize, BadTransition> {
        let before = self.ready.len();
        for at in tasks {
            self.landed(at, Completion::Grown(grant))?;
        }
        Ok(self.ready.len() - before)
    }
}

#[cfg(test)]
mod tests;
