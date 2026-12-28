//! A task's spill runs as the host's R2 run operations (`SPILL_OP_RUN_*`), one at a time, and
//! its growths as the host's grants (`SPILL_OP_GROW`): a reducer's, and the runs of the rows
//! a finaliser or a join spills.
//!
//! A task writes a run in pieces, and the host says how it takes a run's parts ([`RunParts`]).
//! R2 takes a run as one put, or as multipart parts that are all equal and at least
//! [`RUN_PART_BYTES`](crate::transport::spill::RUN_PART_BYTES) but the last. So writes collect
//! in one part buffer, and a full part goes to the host only once more bytes follow: the last
//! part, sent when the task seals the run, is never empty. A file takes parts of any size, so
//! each write is a part the host writes from the task's own block, where its pending write
//! lies (a reducer's is [`Reducer::pending_write`]), and the seal only commits. A read names
//! its segment's end, up to which the host may read ahead. Runs are never deleted: the host
//! sweeps the task's runs when it ends (hosting decision 3), so nothing here lists them.
//!
//! [`Reducer::pending_write`]: wcol_aggregate::Reducer::pending_write

use crate::transport::spill::{
    encode_grow, encode_run_put_open, encode_run_read_open, run_object_key, Grant, GrowPlan,
    HostAnswer, RunOutcome, RunParts, RunPutPlan, RunReadPlan, SPILL_OP_GROW, SPILL_OP_RUN_COMMIT,
    SPILL_OP_RUN_PUT, SPILL_OP_RUN_READ,
};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};

pub(crate) struct Spill {
    session: u64,
    parts: RunParts,
    /// The written run's bytes not yet sent to the host: at most one part. Never allocated
    /// when the host takes parts of any size.
    part: Vec<u8>,
    writing: Option<Writing>,
    /// The host operation the host runs next.
    exposed: Option<Exposed>,
}

#[derive(Clone, Copy, Debug)]
struct Writing {
    run: u64,
    parts_sent: u32,
}

/// A host operation for the host to run.
struct Exposed {
    plan: Vec<u8>,
    then: Then,
}

/// What a host operation's completion means for the task.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Next {
    /// The host operation failed: so does the task's.
    Failed,
    /// The task's write continues with its remaining bytes.
    Continue,
    /// The task's operation is done.
    Done,
    /// The host refused the task's growth: it spills instead.
    Refused,
    /// Another host operation follows.
    Host,
}

/// A host operation, by what follows it when it succeeds.
#[derive(Clone, Copy, Debug)]
enum Then {
    /// A full part is sent: the task's write continues.
    Write,
    /// The task's write is put from its block: the write is done.
    Put,
    /// The last part is sent: the host commits the run.
    Commit,
    /// The run is committed: the task's seal is done.
    Sealed,
    /// The read is filled: the task's read is done.
    Filled,
    /// The growth is granted: the task grows.
    Grown,
}

impl Then {
    /// The operation the host runs, a `SPILL_OP_*`.
    fn code(self) -> u8 {
        match self {
            Self::Write | Self::Put | Self::Commit => SPILL_OP_RUN_PUT,
            Self::Sealed => SPILL_OP_RUN_COMMIT,
            Self::Filled => SPILL_OP_RUN_READ,
            Self::Grown => SPILL_OP_GROW,
        }
    }
}

impl Spill {
    pub(crate) fn new(session: u64, parts: RunParts) -> Self {
        Self {
            session,
            parts,
            part: Vec::new(),
            writing: None,
            exposed: None,
        }
    }

    /// The host operation waiting for the host, a `SPILL_OP_RUN_*`; 0 when none is.
    pub(crate) fn op_code(&self) -> u8 {
        self.exposed.as_ref().map_or(0, |e| e.then.code())
    }

    /// Whether an operation waits for the host.
    #[inline]
    pub(crate) fn waits(&self) -> bool {
        self.exposed.is_some()
    }

    /// The waiting operation's encoded plan.
    pub(crate) fn plan(&self) -> &[u8] {
        self.exposed.as_ref().map_or(&[], |e| &e.plan)
    }

    /// The part a waiting put uploads: the part buffer, or `written`, the task's pending
    /// write where it lies, when every write is a part.
    pub(crate) fn part<'a>(&'a self, written: &'a [u8]) -> &'a [u8] {
        match (self.op_code(), self.parts) {
            (SPILL_OP_RUN_PUT, RunParts::Equal(_)) => &self.part,
            (SPILL_OP_RUN_PUT, RunParts::Any) => written,
            _ => &[],
        }
    }

    /// Whether the waiting operation is on the task's own block: a read, or a put when every write
    /// is a part.
    #[cfg(feature = "native")]
    pub(crate) fn in_block(&self) -> bool {
        match self.op_code() {
            SPILL_OP_RUN_READ => true,
            SPILL_OP_RUN_PUT => matches!(self.parts, RunParts::Any),
            _ => false,
        }
    }

    /// Take what fits the part of `bytes`, the rest of a task's write to `run`, and say how much
    /// that was. Nothing fits a full part: it goes to the host first. When every write is a part,
    /// `bytes` is put where it lies and nothing is taken: the task's write is done once the
    /// put is.
    pub(crate) fn write(&mut self, run: u64, bytes: &[u8]) -> WcolResult<usize> {
        let writing = match self.writing {
            Some(w) if w.run == run => w,
            Some(w) => {
                return Err(WcolError::from(format!(
                    "the reducer wrote run {run} while run {} was unsealed",
                    w.run
                )))
            }
            None => Writing { run, parts_sent: 0 },
        };
        let size = match self.parts {
            RunParts::Equal(size) => size,
            RunParts::Any => {
                self.writing = Some(writing);
                self.put(writing, bytes.len(), Then::Put)?;
                return Ok(0);
            }
        };
        // Allocated by the first spill only, and kept: a resident task never pays it.
        if self.part.capacity() < size {
            self.part
                .try_reserve_exact(size)
                .map_err(|_| WcolError::new(ErrorClass::Retryable, "no memory for a spill part"))?;
        }
        if self.part.len() == size {
            self.put(writing, size, Then::Write)?;
            return Ok(0);
        }
        let n = bytes.len().min(size - self.part.len());
        self.part.extend_from_slice(&bytes[..n]);
        self.writing = Some(writing);
        Ok(n)
    }

    /// Seal `run`: its last part, then its commit; only its commit when every write was a part.
    pub(crate) fn seal(&mut self, run: u64) -> WcolResult<()> {
        match (self.writing, self.parts) {
            (Some(w), RunParts::Equal(_)) if w.run == run => {
                self.put(w, self.part.len(), Then::Commit)
            }
            (Some(w), RunParts::Any) if w.run == run => {
                self.expose(Vec::new(), Then::Sealed);
                Ok(())
            }
            _ => Err(WcolError::from(format!(
                "the reducer sealed run {run}, which it is not writing"
            ))),
        }
    }

    /// Read `len` bytes of `run` from `offset`, the task reading on up to `until`. The host
    /// bounds a read by the run's object.
    pub(crate) fn read(&mut self, run: u64, offset: u64, len: usize, until: u64) -> WcolResult<()> {
        if self.writing.is_some_and(|w| w.run == run) {
            return Err(WcolError::from(format!(
                "the reducer read run {run}, not sealed"
            )));
        }
        let plan = encode_run_read_open(&RunReadPlan {
            object_key: run_object_key(self.session, run),
            until,
            offset,
            length: u32::try_from(len).map_err(|_| WcolError::from("run read over 4 GiB"))?,
        })?;
        self.expose(plan, Then::Filled);
        Ok(())
    }

    /// Ask the host for `plan`'s bytes, for the task's table to grow.
    pub(crate) fn grow(&mut self, plan: GrowPlan) {
        self.expose(encode_grow(plan), Then::Grown);
    }

    /// The host has run the waiting operation.
    #[inline]
    pub(crate) fn complete(&mut self, answer: HostAnswer) -> WcolResult<Next> {
        let Exposed { then, .. } = self
            .exposed
            .take()
            .ok_or_else(|| WcolError::from("spill complete with no pending op"))?;
        match (answer, then) {
            (HostAnswer::Growth(Grant::Granted), Then::Grown)
            | (HostAnswer::Run(RunOutcome::Done), Then::Filled) => Ok(Next::Done),
            (HostAnswer::Growth(Grant::Refused), Then::Grown) => Ok(Next::Refused),
            (HostAnswer::Growth(_), _) | (HostAnswer::Run(_), Then::Grown) => {
                Err("the host answered another operation than the one that waits".into())
            }
            (HostAnswer::Run(RunOutcome::Failed), _) => Ok(Next::Failed),
            (HostAnswer::Run(RunOutcome::Done), Then::Write | Then::Put | Then::Commit) => {
                let w = self.writing()?;
                self.writing = Some(Writing {
                    parts_sent: w.parts_sent + 1,
                    ..w
                });
                self.part.clear();
                match then {
                    Then::Write => Ok(Next::Continue),
                    Then::Put => Ok(Next::Done),
                    _ => {
                        self.expose(Vec::new(), Then::Sealed);
                        Ok(Next::Host)
                    }
                }
            }
            (HostAnswer::Run(RunOutcome::Done), Then::Sealed) => {
                self.writing()?;
                self.writing = None;
                Ok(Next::Done)
            }
        }
    }

    fn writing(&self) -> WcolResult<Writing> {
        self.writing
            .ok_or_else(|| WcolError::from("spill put with no run being written"))
    }

    /// Put the next part of `w`'s run, `len` bytes, `then` saying what follows: the last part
    /// is the one the commit follows.
    fn put(&mut self, w: Writing, len: usize, then: Then) -> WcolResult<()> {
        let plan = encode_run_put_open(&RunPutPlan {
            object_key: run_object_key(self.session, w.run),
            part: w.parts_sent + 1,
            last: matches!(then, Then::Commit),
            byte_length: len as u64,
        })?;
        self.expose(plan, then);
        Ok(())
    }

    #[inline]
    fn expose(&mut self, plan: Vec<u8>, then: Then) {
        self.exposed = Some(Exposed { plan, then });
    }
}

#[cfg(test)]
mod tests;
