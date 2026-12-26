//! A task's run state (`docs/native-host.md`, section 3), apart from its session: the pure
//! transitions every executor makes, so the invariants hold whatever synchronises them.
//!
//! - A task is never queued twice: only `wake` on `Idle` enqueues it.
//! - A wakeup is never lost: a wake while it runs is kept as `Notified`, and `park` then runs
//!   it again instead of idling it.
//! - A finished task never runs again: nothing leaves `Finished`.
//!
//! A failed task ends the whole run, so there is no failed state here. The threaded executor
//! keeps the failure beside the run states and cancels the other workers' tasks.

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
pub(super) fn wake(run: Run) -> (Run, Enqueue) {
    match run {
        Run::Idle => (Run::Queued, Enqueue::Yes),
        Run::Running => (Run::Notified, Enqueue::No),
        Run::Queued | Run::Notified | Run::Finished => (run, Enqueue::No),
    }
}

/// An executor took the task from the ready queue.
pub(super) fn start(run: Run) -> Result<Run, BadTransition> {
    match run {
        Run::Queued => Ok(Run::Running),
        from => Err(BadTransition { from, to: "start" }),
    }
}

/// The task is blocked. It idles, unless an event came while it ran: then it runs again.
pub(super) fn park(run: Run) -> Result<Run, BadTransition> {
    match run {
        Run::Running => Ok(Run::Idle),
        Run::Notified => Ok(Run::Running),
        from => Err(BadTransition { from, to: "park" }),
    }
}

/// The task's session finished and every output it holds is taken.
pub(super) fn finish(run: Run) -> Result<Run, BadTransition> {
    match run {
        Run::Running | Run::Notified => Ok(Run::Finished),
        from => Err(BadTransition { from, to: "finish" }),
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

impl Outstanding {
    /// No task runs and no I/O is out, so no memory comes back for a growth that waits: each
    /// is refused, which wakes its task.
    pub(super) fn frees_no_memory(self) -> bool {
        self.running == 0 && self.io == 0
    }

    /// No task runs, and no I/O or crossing end is outstanding: nothing can wake a task, so a
    /// run with none ready is stalled.
    pub(super) fn wakes_no_task(self) -> bool {
        self.frees_no_memory() && self.held == 0
    }
}

#[cfg(test)]
mod tests;
