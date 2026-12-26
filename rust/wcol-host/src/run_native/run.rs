//! A task's life in an executor's table (`docs/native-host.md`, section 3), apart from its
//! session: one record of where it is ([`Life`]), and the pure transitions every executor
//! makes, so the invariants hold whatever synchronises them.
//!
//! - A task is never queued twice: only `wake` on one parked and not queued enqueues it.
//! - A wakeup is never lost: a wake while it runs is kept as `woken`, and its pass's end then
//!   runs it again instead of parking it.
//! - A finished task never runs again: nothing leaves `Ending` but its end.
//!
//! Each state, and what each event does to it. Any other pair is a scheduler bug, a
//! [`BadTransition`] that fails the run and changes nothing:
//!
//! | state             | `wake`      | `start`   | `passed` blocked | `passed` finished | other        |
//! |-------------------|-------------|-----------|------------------|-------------------|--------------|
//! | `Unopened`        | stays       | `Running` |                  |                   |              |
//! | `Parked`, queued  | stays       | `Running` |                  |                   |              |
//! | `Parked`, blocked | queued      |           |                  |                   |              |
//! | `Running`         | woken       |           | `park`: `Parked`, blocked | `Ending` | `unopen`: `Unopened` |
//! | `Running`, woken  | stays       |           | `Running`, again | `Ending`          | `unopen`: `Unopened` |
//! | `Ending`          | stays       |           |                  |                   | `ended`: `Ended` |
//! | `Ended`           | stays       |           |                  |                   |              |
//!
//! A failed task ends the whole run, so there is no failed state here: its task is parked, or
//! put back unopened, and kept until the run has stopped. The threaded executor keeps the
//! failure beside the table and cancels the other workers' tasks.

/// A task's place in an executor's table, and the one record of where it is in its life. `U`
/// is a task not opened yet, `T` one open, and `E` one's end.
pub(super) enum Life<U, T, E> {
    /// Not run yet: on the ready queue, or waiting its turn to open. Its session opens where
    /// it first runs.
    Unopened(U),
    /// Unfinished, and no thread runs it: blocked, or, `queued`, on the ready queue once.
    Parked { task: T, queued: bool },
    /// A worker holds it. `woken` since its pass began, it runs again before it parks.
    Running { woken: bool },
    /// Finished: its worker frees it, and it never runs again.
    Ending,
    /// Freed: what is kept of it, and the most it `held` of the budget, as the pool says.
    Ended { end: E, held: u64 },
}

/// What a scheduler error calls the state of a task's [`Life`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Run {
    /// Blocked, and not queued.
    Idle,
    /// On the ready queue, once.
    Queued,
    Running,
    /// Running, and woken since it started: it runs again before it idles.
    Notified,
    Finished,
}

impl<U, T, E> Life<U, T, E> {
    pub(super) fn run(&self) -> Run {
        match self {
            Life::Unopened(_) | Life::Parked { queued: true, .. } => Run::Queued,
            Life::Parked { queued: false, .. } => Run::Idle,
            Life::Running { woken: false } => Run::Running,
            Life::Running { woken: true } => Run::Notified,
            Life::Ending | Life::Ended { .. } => Run::Finished,
        }
    }

    /// The scheduler bug of asking this state for `to`.
    pub(super) fn bad(&self, to: &'static str) -> BadTransition {
        BadTransition {
            from: self.run(),
            to,
        }
    }
}

/// Whether a wake put the task on the ready queue.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Enqueue {
    Yes,
    No,
}

/// An executor asked for a transition its task's state does not allow: a scheduler bug.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BadTransition {
    pub from: Run,
    pub to: &'static str,
}

/// An event for the task: an edge moved, an input ended, or I/O completed. Spurious wakes are
/// fine: the task steps, makes no progress, and parks.
pub(super) fn wake<U, T, E>(life: &mut Life<U, T, E>) -> Enqueue {
    match life {
        Life::Parked {
            queued: queued @ false,
            ..
        } => {
            *queued = true;
            Enqueue::Yes
        }
        Life::Running { woken } => {
            *woken = true;
            Enqueue::No
        }
        // Queued already, or never to run again.
        Life::Unopened(_)
        | Life::Parked { queued: true, .. }
        | Life::Ending
        | Life::Ended { .. } => Enqueue::No,
    }
}

/// A task an executor took from the ready queue to run.
pub(super) enum Started<U, T> {
    Unopened(U),
    Parked(T),
}

/// An executor took the task from the ready queue: the task, its slot left running.
pub(super) fn start<U, T, E>(life: &mut Life<U, T, E>) -> Result<Started<U, T>, BadTransition> {
    match std::mem::replace(life, Life::Running { woken: false }) {
        Life::Unopened(unopened) => Ok(Started::Unopened(unopened)),
        Life::Parked { task, queued: true } => Ok(Started::Parked(task)),
        other @ (Life::Parked { queued: false, .. }
        | Life::Running { .. }
        | Life::Ending
        | Life::Ended { .. }) => {
            let bad = other.bad("start");
            *life = other;
            Err(bad)
        }
    }
}

/// The task's open failed: it goes back in its slot, with its edge ends, until the run it
/// failed has stopped.
pub(super) fn unopen<U, T, E>(life: &mut Life<U, T, E>, task: U) -> Result<(), BadTransition> {
    match life {
        Life::Running { .. } => {
            *life = Life::Unopened(task);
            Ok(())
        }
        Life::Unopened(_) | Life::Parked { .. } | Life::Ending | Life::Ended { .. } => {
            Err(life.bad("open"))
        }
    }
}

/// What the worker that holds a task does once a pass of it is over.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Passed {
    /// An event came while it ran: run it again.
    Again,
    /// It is blocked: [`park`] it.
    Park,
    /// It finished: free it, then say it [`ended`].
    End,
}

/// A pass of the task is over: `finished`, its session done and every output it holds taken,
/// or blocked.
pub(super) fn passed<U, T, E>(
    life: &mut Life<U, T, E>,
    finished: bool,
) -> Result<Passed, BadTransition> {
    match life {
        Life::Running { .. } if finished => {
            *life = Life::Ending;
            Ok(Passed::End)
        }
        Life::Running { woken: true } => {
            *life = Life::Running { woken: false };
            Ok(Passed::Again)
        }
        Life::Running { woken: false } => Ok(Passed::Park),
        Life::Unopened(_) | Life::Parked { .. } | Life::Ending | Life::Ended { .. } => {
            Err(life.bad(if finished { "finish" } else { "park" }))
        }
    }
}

/// Put the blocked `task` back in its slot. A task whose pass failed is kept the same way,
/// with its edge ends, until the run it failed has stopped.
pub(super) fn park<U, T, E>(life: &mut Life<U, T, E>, task: T) -> Result<(), BadTransition> {
    match life {
        Life::Running { .. } => {
            *life = Life::Parked {
                task,
                queued: false,
            };
            Ok(())
        }
        Life::Unopened(_) | Life::Parked { .. } | Life::Ending | Life::Ended { .. } => {
            Err(life.bad("park"))
        }
    }
}

/// The finished task is freed: `end` is what is kept of it, and `held` the most it held of the
/// budget.
pub(super) fn ended<U, T, E>(
    life: &mut Life<U, T, E>,
    end: E,
    held: u64,
) -> Result<(), BadTransition> {
    match life {
        Life::Ending => {
            *life = Life::Ended { end, held };
            Ok(())
        }
        Life::Unopened(_) | Life::Parked { .. } | Life::Running { .. } | Life::Ended { .. } => {
            Err(life.bad("end"))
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
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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
