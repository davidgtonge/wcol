//! The scheduling table an executor owns (`docs/native-host.md`, sections 3 and 6): each task's
//! slot, the ready queue, the completions that wait for each task, the scans' claim queues and
//! the memory pool, with what every executor does to them together. An executor adds what is
//! its own: the threaded one its lock, its workers and its I/O queue, the one on a thread its
//! clock.
//!
//! - **A task is on the ready queue exactly while its slot says so:** unopened and not waiting
//!   its turn, or parked and queued.
//! - **A completion waits only for a task that will apply it:** one that lands for a task
//!   finished already comes back to the caller to drop, and one that lands for any other
//!   wakes it in the same call, so none waits with a task that nothing will run.

use std::collections::VecDeque;

use wcol_exec::transport::spill::Grant;

use super::claims::Claims;
use super::io::Completion;
use super::memory::Pool;
use super::run::{
    ended, park, passed, start, unopen, wake, BadTransition, Enqueue, Life, Passed, Started,
};

/// The table of tasks not opened yet `U`, open `T` and ended `E`.
pub(super) struct Table<U, T, E> {
    slots: Vec<Life<U, T, E>>,
    ready: Vec<usize>,
    completions: Vec<VecDeque<Completion>>,
    pub claims: Claims,
    pub pool: Pool,
    /// Tasks not ended yet.
    unfinished: usize,
}

/// Growths answered after they waited: their tasks, each with the answer among its completions,
/// and how many tasks the answers and the room freed put on the ready queue.
pub(super) struct Answered {
    pub tasks: Vec<usize>,
    pub queued: usize,
}

/// What became of a completion.
pub(super) enum Landed {
    /// It waits for its task, which a wake may have put on the ready queue.
    Waits(Enqueue),
    /// Its task has finished and nothing will apply it: the caller's to drop, where that costs
    /// no other thread.
    Late(Completion),
}

/// The task an executor took from the ready queue, and where it is in the table.
pub(super) struct Taken<U, T> {
    pub at: usize,
    pub task: Started<U, T>,
}

impl<U, T, E> Table<U, T, E> {
    /// `slots`, each unopened or parked and queued, all ready.
    pub fn new(slots: Vec<Life<U, T, E>>, claims: Claims, pool: Pool) -> Self {
        Self {
            ready: (0..slots.len()).collect(),
            completions: slots.iter().map(|_| VecDeque::new()).collect(),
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

    pub fn unfinished(&self) -> usize {
        self.unfinished
    }

    /// The run's end: every slot, and the pool.
    pub fn into_slots(self) -> (Vec<Life<U, T, E>>, Pool) {
        (self.slots, self.pool)
    }

    /// An event for task `at`.
    pub fn wake(&mut self, at: usize) -> Enqueue {
        let enqueue = wake(&mut self.slots[at]);
        if enqueue == Enqueue::Yes {
            self.ready.push(at);
        }
        enqueue
    }

    /// Take the ready queue's task at `index` to run: `None` for a scan that waits its turn,
    /// which is queued again once a task ends ([`Pool::open`]).
    pub fn start(&mut self, index: usize) -> Result<Option<Taken<U, T>>, BadTransition> {
        let at = self.ready.swap_remove(index);
        if !self.pool.open(at) {
            return Ok(None);
        }
        start(&mut self.slots[at]).map(|task| Some(Taken { at, task }))
    }

    /// Task `at`'s open failed: it is kept, unopened, until the run it failed has stopped.
    pub fn unopen(&mut self, at: usize, task: U) -> Result<(), BadTransition> {
        unopen(&mut self.slots[at], task)
    }

    /// A pass of task `at` is over, `finished` or blocked: what its worker does next, and, of a
    /// finished task, the completions that waited for it, for the caller to drop.
    pub fn passed(
        &mut self,
        at: usize,
        finished: bool,
    ) -> Result<(Passed, VecDeque<Completion>), BadTransition> {
        let passed = passed(&mut self.slots[at], finished)?;
        let late = match passed {
            Passed::End => std::mem::take(&mut self.completions[at]),
            Passed::Again | Passed::Park => VecDeque::new(),
        };
        Ok((passed, late))
    }

    /// Put task `at` back: blocked, or kept until the run its pass failed has stopped.
    pub fn park(&mut self, at: usize, task: T) -> Result<(), BadTransition> {
        park(&mut self.slots[at], task)
    }

    /// Task `at` is freed, its memory credited now: the scans there is room for are ready, and
    /// the growths there is room for granted.
    pub fn ended(&mut self, at: usize, end: E) -> Result<Answered, BadTransition> {
        let held = self.pool.ended(at);
        ended(&mut self.slots[at], end, held)?;
        self.unfinished -= 1;
        let woken = self.pool.woken();
        self.ready.extend(&woken);
        let mut answered = self.grant_growths();
        answered.queued += woken.len();
        Ok(answered)
    }

    /// The completions that wait for task `at`, oldest first.
    pub fn completions(&mut self, at: usize) -> VecDeque<Completion> {
        std::mem::take(&mut self.completions[at])
    }

    /// A completion for task `at` from outside its pass, as I/O that landed: it waits for the
    /// task, which is woken to apply it, unless the task has finished.
    pub fn landed(&mut self, at: usize, completion: Completion) -> Landed {
        match self.slots[at] {
            Life::Ending | Life::Ended { .. } => Landed::Late(completion),
            Life::Unopened(_) | Life::Parked { .. } | Life::Running { .. } => {
                self.completions[at].push_back(completion);
                Landed::Waits(self.wake(at))
            }
        }
    }

    /// The answer to what task `at` asked in the pass it is running, which goes on to apply
    /// it: no wake. Were the task in any other state, the answer has landed.
    pub fn answer(&mut self, at: usize, completion: Completion) -> Landed {
        match self.slots[at] {
            Life::Running { .. } => {
                self.completions[at].push_back(completion);
                Landed::Waits(Enqueue::No)
            }
            Life::Unopened(_) | Life::Parked { .. } | Life::Ending | Life::Ended { .. } => {
                self.landed(at, completion)
            }
        }
    }

    /// Grant the waiting growths that memory given back has room for.
    pub fn grant_growths(&mut self) -> Answered {
        let granted = self.pool.granted();
        self.answer_growths(granted, Grant::Granted)
    }

    /// Refuse the waiting growths: no task runs that could give memory back.
    pub fn refuse_growths(&mut self) -> Answered {
        let refused = self.pool.refuse_waiting();
        self.answer_growths(refused, Grant::Refused)
    }

    fn answer_growths(&mut self, tasks: Vec<usize>, grant: Grant) -> Answered {
        let mut queued = 0;
        for &at in &tasks {
            let landed = self.landed(at, Completion::Grown(grant));
            queued += usize::from(matches!(landed, Landed::Waits(Enqueue::Yes)));
        }
        Answered { tasks, queued }
    }
}

#[cfg(test)]
mod tests;
