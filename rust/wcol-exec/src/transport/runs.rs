//! A task's spill runs as the host's R2 run operations ([`HostOp`]), one at a time, and
//! its growths as the host's grants: a reducer's, and the runs of the rows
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
    Grant, GrowPlan, HostAnswer, HostOp, Run, RunOutcome, RunParts, RunPut, RunRead,
};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};

pub(crate) struct Spill {
    parts: RunParts,
    /// The written run's bytes not yet sent to the host: at most one part. Never allocated
    /// when the host takes parts of any size.
    part: Vec<u8>,
    writing: Option<Writing>,
    /// The operation the host runs next.
    waiting: Option<HostOp>,
}

#[derive(Clone, Copy, Debug)]
struct Writing {
    run: u64,
    parts_sent: u32,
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

impl Spill {
    pub(crate) fn new(parts: RunParts) -> Self {
        Self {
            parts,
            part: Vec::new(),
            writing: None,
            waiting: None,
        }
    }

    /// The operation waiting for the host.
    pub(crate) fn op(&self) -> Option<HostOp> {
        self.waiting
    }

    /// Whether an operation waits for the host.
    #[inline]
    pub(crate) fn waits(&self) -> bool {
        self.waiting.is_some()
    }

    /// The part a waiting put uploads: the part buffer, or `written`, the task's pending
    /// write where it lies, when every write is a part.
    pub(crate) fn part<'a>(&'a self, written: &'a [u8]) -> &'a [u8] {
        match (self.waiting, self.parts) {
            (Some(HostOp::Put(_)), RunParts::Equal(_)) => &self.part,
            (Some(HostOp::Put(_)), RunParts::Any) => written,
            _ => &[],
        }
    }

    /// Whether the waiting operation is on the task's own block: a read, or a put when every write
    /// is a part.
    #[cfg(feature = "native")]
    pub(crate) fn in_block(&self) -> bool {
        match self.waiting {
            Some(HostOp::Read(_)) => true,
            Some(HostOp::Put(_)) => matches!(self.parts, RunParts::Any),
            Some(HostOp::Commit | HostOp::Grow(_)) | None => false,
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
                self.put(writing, bytes.len(), false);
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
            self.put(writing, size, false);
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
            (Some(w), RunParts::Equal(_)) if w.run == run => self.put(w, self.part.len(), true),
            (Some(w), RunParts::Any) if w.run == run => self.waiting = Some(HostOp::Commit),
            _ => {
                return Err(WcolError::from(format!(
                    "the reducer sealed run {run}, which it is not writing"
                )))
            }
        }
        Ok(())
    }

    /// Read `len` bytes of `run` from `offset`, the task reading on up to `until`. The host
    /// bounds a read by the run's object.
    pub(crate) fn read(&mut self, run: u64, offset: u64, len: usize, until: u64) -> WcolResult<()> {
        if self.writing.is_some_and(|w| w.run == run) {
            return Err(WcolError::from(format!(
                "the reducer read run {run}, not sealed"
            )));
        }
        self.waiting = Some(HostOp::Read(RunRead {
            run: Run(run),
            until,
            offset,
            length: u32::try_from(len).map_err(|_| WcolError::from("run read over 4 GiB"))?,
        }));
        Ok(())
    }

    /// Ask the host for `plan`'s bytes, for the task's table to grow.
    pub(crate) fn grow(&mut self, plan: GrowPlan) {
        self.waiting = Some(HostOp::Grow(plan));
    }

    /// The host has run the waiting operation.
    #[inline]
    pub(crate) fn complete(&mut self, answer: HostAnswer) -> WcolResult<Next> {
        let op = self
            .waiting
            .take()
            .ok_or_else(|| WcolError::from("spill complete with no pending op"))?;
        match (answer, op) {
            (HostAnswer::Growth(Grant::Granted), HostOp::Grow(_))
            | (HostAnswer::Run(RunOutcome::Done), HostOp::Read(_)) => Ok(Next::Done),
            (HostAnswer::Growth(Grant::Refused), HostOp::Grow(_)) => Ok(Next::Refused),
            (HostAnswer::Growth(_), _) | (HostAnswer::Run(_), HostOp::Grow(_)) => {
                Err("the host answered another operation than the one that waits".into())
            }
            (HostAnswer::Run(RunOutcome::Failed), _) => Ok(Next::Failed),
            (HostAnswer::Run(RunOutcome::Done), HostOp::Put(put)) => {
                let w = self.writing()?;
                self.writing = Some(Writing {
                    parts_sent: put.part,
                    ..w
                });
                self.part.clear();
                Ok(match (put.last, self.parts) {
                    (true, _) => {
                        self.waiting = Some(HostOp::Commit);
                        Next::Host
                    }
                    (false, RunParts::Equal(_)) => Next::Continue,
                    (false, RunParts::Any) => Next::Done,
                })
            }
            (HostAnswer::Run(RunOutcome::Done), HostOp::Commit) => {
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

    /// Put the next part of `w`'s run, `len` bytes, its `last` or not: the commit follows the
    /// last.
    fn put(&mut self, w: Writing, len: usize, last: bool) {
        self.waiting = Some(HostOp::Put(RunPut {
            run: Run(w.run),
            part: w.parts_sent + 1,
            last,
            byte_length: len as u64,
        }));
    }
}

#[cfg(test)]
mod tests;
