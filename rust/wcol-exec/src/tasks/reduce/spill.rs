//! The reducer's spill runs as the host's R2 run operations (`SPILL_OP_RUN_*`), one at a time,
//! and its growths as the host's grants (`SPILL_OP_GROW`).
//!
//! The reducer writes a run in pieces of its `io_bytes`, and the host says how it takes a run's
//! parts ([`RunParts`]). R2 takes a run as one put, or as multipart parts that are all equal and
//! at least [`RUN_PART_BYTES`](crate::transport::spill::RUN_PART_BYTES) but the last. So writes
//! collect in one part buffer, and a full part goes to the host only once more bytes follow: the
//! last part, sent when the reducer seals the run, is never empty. A file takes parts of any
//! size, so each write is a part the host writes from the reducer's own block, which the
//! reducer's pending write names ([`Reducer::pending_write`]), and the seal only commits. A read
//! goes to the host with the run's length, which only the writes know. Runs are never deleted
//! here: the host sweeps the task's runs when it ends (hosting decision 3).
//!
//! [`Reducer::pending_write`]: wcol_aggregate::Reducer::pending_write

use crate::transport::spill::{
    encode_grow, encode_run_put_open, encode_run_read_open, run_object_key, GrowPlan, RunParts,
    RunPutPlan, RunReadPlan, SPILL_OP_GROW, SPILL_OP_RUN_COMMIT, SPILL_OP_RUN_PUT,
    SPILL_OP_RUN_READ,
};
use wcol_data::error::{WcolError, WcolResult};

pub(crate) struct Spill {
    session: u64,
    parts: RunParts,
    /// The written run's bytes not yet sent to the host: at most one part. Never allocated
    /// when the host takes parts of any size.
    part: Vec<u8>,
    writing: Option<Writing>,
    /// Sealed runs and their lengths, until the reducer discards them.
    sealed: Vec<(u64, u64)>,
    /// The host operation the host runs next.
    exposed: Option<Exposed>,
}

#[derive(Clone, Copy, Debug)]
struct Writing {
    run: u64,
    parts_sent: u32,
    bytes: u64,
}

/// A host operation for the host to run.
struct Exposed {
    code: u8,
    plan: Vec<u8>,
    then: Then,
}

/// What a host operation's completion means for the reducer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Next {
    /// The host operation failed: so does the reducer's.
    Failed,
    /// The reducer's write continues with its remaining bytes.
    Continue,
    /// The reducer's operation is done.
    Done,
    /// The host refused the reducer's growth: it spills instead.
    Refused,
    /// Another host operation follows.
    Host,
}

/// What follows a host operation that succeeded.
#[derive(Clone, Copy, Debug)]
enum Then {
    /// A full part is sent: the reducer's write continues.
    Write,
    /// The reducer's write is put from its block: the write is done.
    Put,
    /// The last part is sent: the host commits the run.
    Commit,
    /// The run is committed: the reducer's seal is done.
    Sealed,
    /// The read is filled: the reducer's read is done.
    Filled,
    /// The growth is granted: the reducer grows.
    Grown,
}

impl Spill {
    pub(crate) fn new(session: u64, parts: RunParts) -> Self {
        Self {
            session,
            parts,
            part: Vec::new(),
            writing: None,
            sealed: Vec::new(),
            exposed: None,
        }
    }

    /// The host operation waiting for the host, a `SPILL_OP_RUN_*`; 0 when none is.
    pub(crate) fn op_code(&self) -> u8 {
        self.exposed.as_ref().map_or(0, |e| e.code)
    }

    /// The waiting operation's encoded plan.
    pub(crate) fn plan(&self) -> &[u8] {
        self.exposed.as_ref().map_or(&[], |e| &e.plan)
    }

    /// The part a waiting put uploads: the part buffer, or `written`, the reducer's pending
    /// write where it lies, when every write is a part.
    pub(crate) fn part<'a>(&'a self, written: &'a [u8]) -> &'a [u8] {
        match (self.op_code(), self.parts) {
            (SPILL_OP_RUN_PUT, RunParts::Equal(_)) => &self.part,
            (SPILL_OP_RUN_PUT, RunParts::Any) => written,
            _ => &[],
        }
    }

    /// Take what fits the part of `bytes`, the rest of a reducer write to `run`, and say how much
    /// that was. Nothing fits a full part: it goes to the host first. When every write is a part,
    /// `bytes` is put where it lies and nothing is taken: the reducer's write is done once the
    /// put is.
    pub(crate) fn write(&mut self, run: u64, bytes: &[u8]) -> WcolResult<usize> {
        let writing = match self.writing {
            Some(w) if w.run == run => w,
            Some(w) => {
                return Err(WcolError::msg(format!(
                    "the reducer wrote run {run} while run {} was unsealed",
                    w.run
                )))
            }
            None => Writing {
                run,
                parts_sent: 0,
                bytes: 0,
            },
        };
        let size = match self.parts {
            RunParts::Equal(size) => size,
            RunParts::Any => {
                self.writing = Some(Writing {
                    bytes: writing.bytes + bytes.len() as u64,
                    ..writing
                });
                self.put(writing, bytes.len(), Then::Put)?;
                return Ok(0);
            }
        };
        // Allocated by the first spill only, and kept: a resident task never pays it.
        if self.part.capacity() < size {
            self.part
                .try_reserve_exact(size)
                .map_err(|_| WcolError::from("no memory for a spill part"))?;
        }
        if self.part.len() == size {
            self.put(writing, size, Then::Write)?;
            return Ok(0);
        }
        let n = bytes.len().min(size - self.part.len());
        self.part.extend_from_slice(&bytes[..n]);
        self.writing = Some(Writing {
            bytes: writing.bytes + n as u64,
            ..writing
        });
        Ok(n)
    }

    /// Seal `run`: its last part, then its commit; only its commit when every write was a part.
    pub(crate) fn seal(&mut self, run: u64) -> WcolResult<()> {
        match (self.writing, self.parts) {
            (Some(w), RunParts::Equal(_)) if w.run == run => {
                self.put(w, self.part.len(), Then::Commit)
            }
            (Some(w), RunParts::Any) if w.run == run => {
                self.expose(SPILL_OP_RUN_COMMIT, Vec::new(), Then::Sealed);
                Ok(())
            }
            _ => Err(WcolError::msg(format!(
                "the reducer sealed run {run}, which it is not writing"
            ))),
        }
    }

    /// Read `len` bytes of `run` from `offset`, the reducer reading on up to `until`.
    pub(crate) fn read(&mut self, run: u64, offset: u64, len: usize, until: u64) -> WcolResult<()> {
        let &(_, byte_length) = self
            .sealed
            .iter()
            .find(|(sealed, _)| *sealed == run)
            .ok_or_else(|| WcolError::msg(format!("the reducer read run {run}, not sealed")))?;
        if until > byte_length {
            return Err(WcolError::msg(format!(
                "the reducer read run {run} past its end"
            )));
        }
        let plan = encode_run_read_open(&RunReadPlan {
            object_key: run_object_key(self.session, run),
            until,
            offset,
            length: u32::try_from(len).map_err(|_| WcolError::from("run read over 4 GiB"))?,
        })
        .map_err(WcolError::msg)?;
        self.expose(SPILL_OP_RUN_READ, plan, Then::Filled);
        Ok(())
    }

    /// Ask the host for `plan`'s bytes, for the reducer's table to grow.
    pub(crate) fn grow(&mut self, plan: GrowPlan) {
        self.expose(SPILL_OP_GROW, encode_grow(plan), Then::Grown);
    }

    /// The reducer never reads `run` again. Its object stays until the host sweeps the task's runs.
    pub(crate) fn discard(&mut self, run: u64) {
        self.sealed.retain(|(sealed, _)| *sealed != run);
    }

    /// The host has run the waiting operation.
    pub(crate) fn complete(&mut self, ok: bool) -> WcolResult<Next> {
        let Exposed { then, .. } = self
            .exposed
            .take()
            .ok_or_else(|| WcolError::from("spill complete with no pending op"))?;
        if !ok {
            return Ok(match then {
                Then::Grown => Next::Refused,
                _ => Next::Failed,
            });
        }
        match then {
            Then::Write | Then::Put | Then::Commit => {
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
                        self.expose(SPILL_OP_RUN_COMMIT, Vec::new(), Then::Sealed);
                        Ok(Next::Host)
                    }
                }
            }
            Then::Sealed => {
                let w = self.writing()?;
                self.writing = None;
                self.sealed.push((w.run, w.bytes));
                Ok(Next::Done)
            }
            Then::Filled | Then::Grown => Ok(Next::Done),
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
            // Only R2 metadata, and the reducer does not count a run's records.
            record_count: 0,
        })
        .map_err(WcolError::msg)?;
        self.expose(SPILL_OP_RUN_PUT, plan, then);
        Ok(())
    }

    fn expose(&mut self, code: u8, plan: Vec<u8>, then: Then) {
        self.exposed = Some(Exposed { code, plan, then });
    }
}

#[cfg(test)]
mod tests;
