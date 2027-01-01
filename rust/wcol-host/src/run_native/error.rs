//! How a run fails ([`NativeError`]), what each failure means for the job, and what a task of a
//! stalled run waits on ([`Wait`]).

use wcol_data::error::{ErrorClass, WcolError};

use super::run::BadTransition;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NativeError {
    /// Not a graph, or one whose edges the ports cannot carry.
    Graph(String),
    /// The host could not do what the run needs of it: start a thread.
    Host(String),
    /// A task did not open: its own error, or its host's (a host's is unclassed, a
    /// [`ErrorClass::Bug`]).
    Open {
        task: u32,
        error: WcolError,
    },
    /// A task failed, or its host answered it wrongly: as [`Self::Open`].
    Task {
        task: u32,
        error: WcolError,
    },
    /// The caller's sink of a task could not be made, and nothing ran, or it took no more: its own
    /// error, which a sink's writer gives in its [`std::io::Error`].
    Sink(WcolError),
    /// Tasks are unfinished, but none is runnable and no I/O is outstanding.
    Stalled {
        waiting: Vec<(u32, Wait)>,
    },
    Scheduler(BadTransition),
    /// The tasks' floors and the host's own structures, summed, exceed the host's budget:
    /// nothing opened.
    OverBudget {
        floors: u64,
        budget: u64,
    },
    /// The caller stopped the run ([`run_until_stopped`](super::run_until_stopped)).
    Cancelled,
    /// An edge from another process closed before it ended, or its connection failed: what that
    /// process's end, whatever ended it, looks like from here.
    Closed(String),
    /// Counted, a task's heap passed what it held of the budget, its floor and grants: memory
    /// the budget did not count.
    OverHeld {
        task: u32,
        heap: u64,
        held: u64,
    },
}

/// What an unfinished task waits on when a run stalls. No I/O is outstanding then, so it is
/// an edge, room that another task holds, or nothing the graph can give.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Wait {
    /// An output it filled, which no consumer takes, or a free buffer no consumer gives back.
    Output,
    /// An input edge that has not ended.
    Input,
    /// Room in the budget to open, which only another task's end gives back.
    Room,
    /// None of these: its program waits on something the graph does not give it.
    Nothing,
}

impl core::fmt::Display for NativeError {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        match self {
            Self::Graph(why) => write!(f, "graph: {why}"),
            Self::Host(why) => write!(f, "host: {why}"),
            Self::Open { task, error } => write!(f, "task {task} did not open: {error}"),
            Self::Task { task, error } => write!(f, "task {task}: {error}"),
            Self::Sink(error) => write!(f, "{error}"),
            Self::Stalled { waiting } => write!(f, "stalled: (task, wait) {waiting:?}"),
            Self::Scheduler(bad) => write!(f, "scheduler: {bad:?}"),
            Self::OverBudget { floors, budget } => write!(
                f,
                "the tasks' floors and the host's structures are {floors} bytes, over the host's budget of {budget}"
            ),
            Self::OverHeld { task, heap, held } => write!(
                f,
                "task {task}'s heap reached {heap} bytes, past the {held} its floor and grants hold"
            ),
            Self::Cancelled => f.write_str("cancelled"),
            Self::Closed(why) => f.write_str(why),
        }
    }
}

impl NativeError {
    /// What the failure means for the job: a task's error keeps the class it was given.
    pub fn class(&self) -> ErrorClass {
        match self {
            Self::Open { error, .. } | Self::Task { error, .. } | Self::Sink(error) => {
                error.class()
            }
            // The same graph's floors exceed the same budget again.
            Self::OverBudget { .. } => ErrorClass::Refused,
            Self::Host(_) | Self::Closed(_) | Self::Cancelled => ErrorClass::Retryable,
            Self::Graph(_) | Self::Stalled { .. } | Self::Scheduler(_) | Self::OverHeld { .. } => {
                ErrorClass::Bug
            }
        }
    }
}

impl From<NativeError> for WcolError {
    fn from(error: NativeError) -> Self {
        let (class, message) = (error.class(), error.to_string());
        match error {
            NativeError::Open { error, .. } | NativeError::Task { error, .. } => {
                error.saying(message)
            }
            NativeError::Sink(error) => error,
            _ => WcolError::new(class, message),
        }
    }
}

impl From<BadTransition> for NativeError {
    fn from(bad: BadTransition) -> Self {
        Self::Scheduler(bad)
    }
}

pub(super) fn task_error(task: u32, error: impl Into<WcolError>) -> NativeError {
    NativeError::Task {
        task,
        error: error.into(),
    }
}
