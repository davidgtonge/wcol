//! The multiprocess native host (`docs/native-host.md` section 9): one graph run by several
//! processes, each with its own workers, on `run_native`'s scheduler, task contract and edges.
//!
//! - **The coordinator places, the processes run.** [`placement`] puts each task on a process
//!   and splits the budget, a pure function of the plan and the process count, before any
//!   process starts: a graph over its budget starts none. Each process then reserves its own
//!   tasks' floors from its share before it opens any (`run_native::prepare`).
//! - **One runner.** A process runs its part on `run_native`'s threaded executor: an edge
//!   between two of its tasks is a `run_native` edge, and one to a task elsewhere keeps its
//!   end here and gives the far half of its queues to the link to that process.
//! - **One link per pair of processes** (`link`): a Unix socket the coordinator creates and
//!   both inherit, carrying every edge between them under the same contract: two buffers per
//!   edge, the end behind the data, a credit per frame, and nothing that grows.
//! - **A process that dies fails the run with its cause:** its peers' links close before their
//!   `Bye` and fail their runs, and the coordinator reports the process that ended without a
//!   report, with its exit status, before the failures it caused.
//! - **A stall across processes fails the run** with [`ProcsError::Stalled`]. A crossing end
//!   may still wake a task, so a process never counts itself stalled while one is held. The
//!   coordinator probes instead, a round at a time: each process answers whether anything in
//!   it can move without a message, whether a task waits, and how many messages its links
//!   have sent and taken in. Two rounds alike, all quiet, with every message taken in, and the
//!   run is stalled.

mod coordinator;
mod link;
mod message;
mod place;
mod worker;

use std::fmt;
use std::process::ExitStatus;
use std::time::Duration;

use wcol_data::error::WcolResult;

use crate::native_job::RanGraph;
use crate::run_native::{Memory, NativeError, SinkOutput};

pub use coordinator::{run_procs, start, Procs, Running};
pub use place::{placement, Placement};
pub use worker::serve;

/// A graph's run across processes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProcsRun {
    /// Each sink's bytes, in plan order.
    pub sinks: Vec<SinkOutput<Vec<u8>>>,
    pub placement: Placement,
    /// What each process measured, by process.
    pub processes: Vec<ProcessRun>,
}

impl RanGraph for ProcsRun {
    fn root(&self) -> WcolResult<&[u8]> {
        match self.sinks.as_slice() {
            [root] => Ok(&root.out),
            sinks => Err(format!("{} sinks where the root is one", sinks.len()).into()),
        }
    }
}

/// What one process measured of its part of a run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ProcessRun {
    /// Its share of the budget, its tasks' floors, and what its pool granted: engine memory.
    pub memory: Memory,
    /// The process's resident peak, from the kernel: what it held, engine memory or not.
    pub resident_peak: u64,
    /// From reading its job to its tasks' and links' end.
    pub run_time: Duration,
    /// The process's CPU time, user and system, from its start.
    pub cpu_time: Duration,
    pub traffic: Traffic,
}

/// What a process's links carried, summed over its connections.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Traffic {
    pub frames_sent: u64,
    /// Frame bytes, headers not counted.
    pub bytes_sent: u64,
    pub credits_sent: u64,
    pub frames_received: u64,
    pub bytes_received: u64,
    /// Time writing to sockets, headers and frames: waiting on a full socket included.
    pub write_time: Duration,
    /// Time reading frames' bytes, once their header has come.
    pub read_time: Duration,
    /// Calls writing to sockets, and reading from them: each is one system call.
    pub writes: u64,
    pub reads: u64,
    /// Doorbell rings: a task here publishing or giving a buffer back, or a credit taken in.
    pub rings: u64,
    /// Times a writer waited for its doorbell: each ends in a thread's wake.
    pub sleeps: u64,
    /// Wakes and releases sent to the executor: each wakes its events thread if it waits.
    pub events: u64,
}

/// Why a run across processes failed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ProcsError {
    /// Refused before any process started: not a graph.
    Native(NativeError),
    /// Refused before any process started: what the processes reserve, their tasks' floors
    /// and the host's structures for them, and their links' send buffers exceed the budget.
    OverBudget {
        engine: u64,
        transport: u64,
        budget: u64,
    },
    /// The processes could not be started.
    Start(String),
    /// A process's run failed.
    Failed { process: u32, error: String },
    /// A process ended without reporting.
    Died { process: u32, status: ExitStatus },
    /// Every process was quiet, with no message in flight between them, while tasks on
    /// `waiting` still waited: on one another, as nothing else can move them.
    Stalled { waiting: Vec<u32> },
}

impl fmt::Display for ProcsError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ProcsError::Native(error) => write!(f, "{error}"),
            ProcsError::OverBudget {
                engine,
                transport,
                budget,
            } => write!(
                f,
                "the processes reserve {engine} bytes of engine memory and {transport} of \
                 transport, over the budget of {budget}"
            ),
            ProcsError::Start(error) => write!(f, "starting the processes: {error}"),
            ProcsError::Failed { process, error } => write!(f, "process {process}: {error}"),
            ProcsError::Died { process, status } => write!(f, "process {process} died: {status}"),
            ProcsError::Stalled { waiting } => write!(
                f,
                "stalled: processes {waiting:?} wait, with nothing in flight between processes"
            ),
        }
    }
}
