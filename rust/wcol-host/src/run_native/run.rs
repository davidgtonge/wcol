//! A task's life in an executor's table (`docs/native-host.md`, section 3), apart from its
//! session: one record of where it is ([`Life`]), and the pure transitions every executor
//! makes, so the invariants hold whatever synchronises them.
//!
//! - A task is never queued twice: only `wake` on one parked and blocked enqueues it, and
//!   `try_again` on one that waits its turn to open.
//! - A wakeup is never lost: a wake while it runs is kept as `woken`, and its pass's end then
//!   runs it again: it does not park.
//! - A finished task never runs again: nothing leaves `Ending` but its end.
//!
//! Each state, and what each event makes of it. Any pair left empty is a scheduler bug, a
//! [`BadTransition`] that fails the run and leaves the state as it was:
//!
//! | state              | `wake` | `start`   | `passed`, blocked | `passed`, finished | `passed`, stopped | `failed` | `ended` | `turned_away` | `try_again` |
//! |--------------------|--------|-----------|-------------------|--------------------|-------------------|----------|---------|---------------|-------------|
//! | `Unopened`, queued | stays  | `Running` |                   |                    |                   |          |         | waits         | stays       |
//! | `Unopened`, waits  | stays  |           |                   |                    |                   |          |         |               | queued      |
//! | `Parked`, queued   | stays  | `Running` |                   |                    |                   |          |         |               | stays       |
//! | `Parked`, blocked  | queued |           |                   |                    |                   |          |         |               | stays       |
//! | `Running`          | woken  |           | `Parked`, blocked | `Ending`           | `Parked`, blocked | put back |         |               | stays       |
//! | `Running`, woken   | stays  |           | `Running`, again  | `Ending`           | `Parked`, blocked | put back |         |               | stays       |
//! | `Ending`           | stays  |           |                   |                    |                   |          | `Ended` |               | stays       |
//! | `Ended`            | stays  |           |                   |                    |                   |          |         |               | stays       |
//!
//! There is no failed state, as a failed task ends the whole run: one that fails to open or to
//! run is put back as it was taken, `Unopened` or `Parked`, and kept until the run has stopped,
//! and one that fails as it is freed stays `Ending`. The threaded executor keeps the failure
//! beside the table and stops the other workers' tasks, each put back as its pass ends. One that
//! had finished by then still ends, and memory it gives back queues a task that failed to open
//! again, as if it waited its turn. It is not run: the failure is there before the task is back in
//! its slot, and a worker runs no task, one it has or one it would take, before it has asked,
//! under the same lock, whether the run is over.

/// A task's place in an executor's table, and the one record of where it is in its life. `U`
/// is a task not opened yet, `T` one open, and `E` one's end.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Life<U, T, E> {
    /// Not run yet: `queued`, on the ready queue once, or, a scan there was no room for, waiting
    /// its turn to open. Its session opens where it first runs.
    Unopened { task: U, queued: bool },
    /// Unfinished, and no thread runs it: blocked, or, `queued`, on the ready queue once.
    /// `queued`, here and above, repeats what the queue holds, as asking the queue took up to
    /// 0.17% more instructions on one thread: only [`Table`](super::table::Table) changes them,
    /// together.
    Parked { task: T, queued: bool },
    /// A worker holds it. `woken` since its pass began, it runs again before it parks.
    Running { woken: bool },
    /// Finished: its worker frees it, and it never runs again.
    Ending,
    /// Freed: what is kept of it.
    Ended(E),
}

/// Where a task is in its life, alone.
pub type State = Life<(), (), ()>;

/// An executor asked for a transition its task's state does not allow: a scheduler bug.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BadTransition {
    pub from: State,
    pub asked: Asked,
}

/// What an executor asked of a task's state, in a [`BadTransition`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Asked {
    Start,
    /// To wait its turn to open.
    TurnAway,
    /// To end a pass.
    Pass,
    Fail,
    End,
    /// To take a completion that landed.
    Land,
    /// To have ended, as the run has.
    HaveEnded,
}

/// Whether a wake put the task on the ready queue.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Enqueue {
    Yes,
    No,
}

/// A task out of its slot, in the hands of the worker that runs it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Taken<U, T> {
    Unopened(U),
    Open(T),
}

/// How a pass of a task came to its end, but for one that failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Ran {
    /// It can do no more until an event comes for it.
    Blocked,
    /// Its session is done, and every output it held is taken.
    Finished,
    /// The run is over, however far the task is.
    Stopped,
}

/// What became of a task once a pass of it is over.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Passed<T> {
    /// An event came while it ran: run it again.
    Again(T),
    /// It is blocked, or the run is over, and it is back in its slot.
    Parked,
    /// It finished: free it, then say it [`Life::ended`].
    End(T),
}

impl<U, T, E> Life<U, T, E> {
    pub(super) fn state(&self) -> State {
        match *self {
            Life::Unopened { queued, .. } => Life::Unopened { task: (), queued },
            Life::Parked { queued, .. } => Life::Parked { task: (), queued },
            Life::Running { woken } => Life::Running { woken },
            Life::Ending => Life::Ending,
            Life::Ended(_) => Life::Ended(()),
        }
    }

    /// The scheduler bug of asking this of the state.
    pub(super) fn bad(&self, asked: Asked) -> BadTransition {
        let from = self.state();
        BadTransition { from, asked }
    }

    /// An event for the task: an edge moved, an input ended, or I/O completed. Spurious wakes
    /// are fine: the task steps, makes no progress, and parks.
    pub(super) fn wake(&mut self) -> Enqueue {
        match self {
            Life::Parked {
                queued: queued @ false,
                ..
            } => {
                *queued = true;
                return Enqueue::Yes;
            }
            Life::Running { woken } => *woken = true,
            // Queued already, waiting for room and not for an event, or never to run again.
            Life::Unopened { .. }
            | Life::Parked { queued: true, .. }
            | Life::Ending
            | Life::Ended(_) => {}
        }
        Enqueue::No
    }

    /// An executor took the task, not opened yet, from the ready queue, and there is no room to
    /// open it: it waits its turn.
    pub(super) fn turned_away(&mut self) -> Result<(), BadTransition> {
        match self {
            Life::Unopened {
                queued: queued @ true,
                ..
            } => {
                *queued = false;
                Ok(())
            }
            Life::Unopened { queued: false, .. }
            | Life::Parked { .. }
            | Life::Running { .. }
            | Life::Ending
            | Life::Ended(_) => Err(self.bad(Asked::TurnAway)),
        }
    }

    /// Memory came back: a task that waits its turn to open is to be tried again.
    pub(super) fn try_again(&mut self) -> Enqueue {
        match self {
            Life::Unopened {
                queued: queued @ false,
                ..
            } => {
                *queued = true;
                Enqueue::Yes
            }
            Life::Unopened { queued: true, .. }
            | Life::Parked { .. }
            | Life::Running { .. }
            | Life::Ending
            | Life::Ended(_) => Enqueue::No,
        }
    }

    /// An executor took the task from the ready queue: the task, its slot left running.
    pub(super) fn start(&mut self) -> Result<Taken<U, T>, BadTransition> {
        match std::mem::replace(self, Life::Running { woken: false }) {
            Life::Unopened { task, queued: true } => Ok(Taken::Unopened(task)),
            Life::Parked { task, queued: true } => Ok(Taken::Open(task)),
            other @ (Life::Unopened { queued: false, .. }
            | Life::Parked { queued: false, .. }
            | Life::Running { .. }
            | Life::Ending
            | Life::Ended(_)) => {
                *self = other;
                Err(self.bad(Asked::Start))
            }
        }
    }

    /// A pass of `task` is over. Blocked, it goes back in its slot unless an event came while it
    /// ran; stopped, it does whatever came, as nothing runs it again.
    pub(super) fn passed(&mut self, task: T, ran: Ran) -> Result<Passed<T>, BadTransition> {
        match (&*self, ran) {
            (Life::Running { .. }, Ran::Finished) => {
                *self = Life::Ending;
                Ok(Passed::End(task))
            }
            (Life::Running { woken: true }, Ran::Blocked) => {
                *self = Life::Running { woken: false };
                Ok(Passed::Again(task))
            }
            (Life::Running { woken: false }, Ran::Blocked)
            | (Life::Running { .. }, Ran::Stopped) => {
                let queued = false;
                *self = Life::Parked { task, queued };
                Ok(Passed::Parked)
            }
            (Life::Unopened { .. } | Life::Parked { .. } | Life::Ending | Life::Ended(_), _) => {
                Err(self.bad(Asked::Pass))
            }
        }
    }

    /// The task failed to open, or to run: put it back with its edge ends until the run it
    /// failed has stopped, so that no neighbour fails first at an end gone.
    pub(super) fn failed(&mut self, task: Taken<U, T>) -> Result<(), BadTransition> {
        match self {
            Life::Running { .. } => {
                let queued = false;
                *self = match task {
                    Taken::Unopened(task) => Life::Unopened { task, queued },
                    Taken::Open(task) => Life::Parked { task, queued },
                };
                Ok(())
            }
            Life::Unopened { .. } | Life::Parked { .. } | Life::Ending | Life::Ended(_) => {
                Err(self.bad(Asked::Fail))
            }
        }
    }

    /// The finished task is freed: `end` gives what is kept of it.
    pub(super) fn ended(&mut self, end: impl FnOnce() -> E) -> Result<(), BadTransition> {
        match self {
            Life::Ending => {
                *self = Life::Ended(end());
                Ok(())
            }
            Life::Unopened { .. } | Life::Parked { .. } | Life::Running { .. } | Life::Ended(_) => {
                Err(self.bad(Asked::End))
            }
        }
    }
}

/// What may still wake a task of a run that has none ready.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Outstanding {
    /// Tasks a worker runs.
    pub running: usize,
    /// Reads and spill ops reserved, queued or in flight.
    pub io: usize,
    /// Crossing ends that may still wake a task.
    pub held: usize,
}

/// What a worker does when no task is ready.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(super) enum Idle {
    /// Every task has ended.
    Done,
    /// Something outstanding may still wake a task.
    Wait,
    /// No task runs and no I/O is out, so no memory comes back for a growth that waits: each
    /// is refused, which wakes its task.
    RefuseGrowths,
    /// Nothing can wake a task: the run fails.
    Stalled,
}

/// What a run does with no task ready, `unfinished` of its tasks left, growths waiting for
/// memory or none, and `out` outstanding.
pub(super) fn idle(unfinished: usize, growths_wait: bool, out: Outstanding) -> Idle {
    if unfinished == 0 {
        Idle::Done
    } else if out.running > 0 || out.io > 0 {
        Idle::Wait
    } else if growths_wait {
        Idle::RefuseGrowths
    } else if out.held > 0 {
        Idle::Wait
    } else {
        Idle::Stalled
    }
}

#[cfg(test)]
mod tests;
