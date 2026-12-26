//! A task's life in an executor's table (`docs/native-host.md`, section 3), apart from its
//! session: one record of where it is ([`Life`]), and the pure transitions every executor
//! makes, so the invariants hold whatever synchronises them.
//!
//! - A task is never queued twice: only `wake` on one parked and blocked enqueues it.
//! - A wakeup is never lost: a wake while it runs is kept as `woken`, and its pass's end then
//!   runs it again: it does not park.
//! - A finished task never runs again: nothing leaves `Ending` but its end.
//!
//! Each state, and what each event makes of it. Any pair left empty is a scheduler bug, a
//! [`BadTransition`] that fails the run and leaves the state as it was:
//!
//! | state             | `wake` | `start`   | `passed`, blocked | `passed`, finished | `park`            | `failed` | `ended` |
//! |-------------------|--------|-----------|-------------------|--------------------|-------------------|----------|---------|
//! | `Unopened`        | stays  | `Running` |                   |                    |                   |          |         |
//! | `Parked`, queued  | stays  | `Running` |                   |                    |                   |          |         |
//! | `Parked`, blocked | queued |           |                   |                    |                   |          |         |
//! | `Running`         | woken  |           | stays, to park    | `Ending`           | `Parked`, blocked | put back |         |
//! | `Running`, woken  | stays  |           | `Running`, again  | `Ending`           |                   | put back |         |
//! | `Ending`          | stays  |           |                   |                    |                   |          | `Ended` |
//! | `Ended`           | stays  |           |                   |                    |                   |          |         |
//!
//! There is no failed state, as a failed task ends the whole run: one that fails to open or to
//! run is put back as it was taken, `Unopened` or `Parked`, and kept until the run has stopped,
//! and one that fails as it is freed stays `Ending`. The threaded executor keeps the failure
//! beside the table and cancels the other workers' tasks.

/// A task's place in an executor's table, and the one record of where it is in its life. `U`
/// is a task not opened yet, `T` one open, and `E` one's end.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Life<U, T, E> {
    /// Not run yet: on the ready queue, or waiting its turn to open. Its session opens where
    /// it first runs.
    Unopened(U),
    /// Unfinished, and no thread runs it: blocked, or, `queued`, on the ready queue once.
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
    /// To end a pass blocked, or finished.
    Block,
    Finish,
    Park,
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

/// What the worker that holds a task does once a pass of it is over.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Passed {
    /// An event came while it ran: run it again.
    Again,
    /// It is blocked: [`Life::park`] it.
    Park,
    /// It finished: free it, then say it [`Life::ended`].
    End,
}

impl<U, T, E> Life<U, T, E> {
    pub(super) fn state(&self) -> State {
        match *self {
            Life::Unopened(_) => Life::Unopened(()),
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
            // Queued already, or never to run again.
            Life::Unopened(_)
            | Life::Parked { queued: true, .. }
            | Life::Ending
            | Life::Ended(_) => {}
        }
        Enqueue::No
    }

    /// An executor took the task from the ready queue: the task, its slot left running.
    pub(super) fn start(&mut self) -> Result<Taken<U, T>, BadTransition> {
        match std::mem::replace(self, Life::Running { woken: false }) {
            Life::Unopened(task) => Ok(Taken::Unopened(task)),
            Life::Parked { task, queued: true } => Ok(Taken::Open(task)),
            other @ (Life::Parked { queued: false, .. }
            | Life::Running { .. }
            | Life::Ending
            | Life::Ended(_)) => {
                *self = other;
                Err(self.bad(Asked::Start))
            }
        }
    }

    /// A pass of the task is over: `finished`, its session done and every output it holds
    /// taken, or blocked.
    pub(super) fn passed(&mut self, finished: bool) -> Result<Passed, BadTransition> {
        match (&*self, finished) {
            (Life::Running { .. }, true) => {
                *self = Life::Ending;
                Ok(Passed::End)
            }
            (Life::Running { woken: true }, false) => {
                *self = Life::Running { woken: false };
                Ok(Passed::Again)
            }
            (Life::Running { woken: false }, false) => Ok(Passed::Park),
            (Life::Unopened(_) | Life::Parked { .. } | Life::Ending | Life::Ended(_), _) => {
                Err(self.bad(if finished {
                    Asked::Finish
                } else {
                    Asked::Block
                }))
            }
        }
    }

    /// Put the blocked `task` back in its slot.
    pub(super) fn park(&mut self, task: T) -> Result<(), BadTransition> {
        match self {
            Life::Running { woken: false } => {
                let queued = false;
                *self = Life::Parked { task, queued };
                Ok(())
            }
            Life::Running { woken: true }
            | Life::Unopened(_)
            | Life::Parked { .. }
            | Life::Ending
            | Life::Ended(_) => Err(self.bad(Asked::Park)),
        }
    }

    /// The task failed to open, or to run: put it back with its edge ends until the run it
    /// failed has stopped, so that no neighbour fails first at an end gone.
    pub(super) fn failed(&mut self, task: Taken<U, T>) -> Result<(), BadTransition> {
        match self {
            Life::Running { .. } => {
                let queued = false;
                *self = match task {
                    Taken::Unopened(task) => Life::Unopened(task),
                    Taken::Open(task) => Life::Parked { task, queued },
                };
                Ok(())
            }
            Life::Unopened(_) | Life::Parked { .. } | Life::Ending | Life::Ended(_) => {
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
            Life::Unopened(_) | Life::Parked { .. } | Life::Running { .. } | Life::Ended(_) => {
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
