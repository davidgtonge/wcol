//! Reducer v2's spill runs as the host's R2 run operations (`SPILL_OP_RUN_*`), one at a time.
//!
//! v2 writes a run in pieces of its `io_bytes`. R2 takes a run as one put, or as multipart
//! parts that are all equal and at least [`RUN_PART_BYTES`] but the last. So writes collect in
//! one part buffer, and a full part goes to the host only once more bytes follow: the last
//! part, sent when v2 seals the run, is never empty. A read goes to the host with the run's
//! length, which only the writes know. Runs are never deleted here: the host sweeps the task's
//! runs when it ends (hosting decision 3).

use wcol_engine::for_v2::error::{WcolError, WcolResult};
use wcol_engine::for_v2::spill::{
    encode_run_put_open, encode_run_read_open, run_object_key, RunPutPlan, RunReadPlan,
    RUN_PART_BYTES, SPILL_OP_RUN_COMMIT, SPILL_OP_RUN_PUT, SPILL_OP_RUN_READ,
};

pub(crate) struct Spill {
    session: u64,
    /// The written run's bytes not yet sent to the host: at most one part.
    part: Vec<u8>,
    writing: Option<Writing>,
    /// Sealed runs and their lengths, until v2 discards them.
    sealed: Vec<(u64, u64)>,
    /// The host operation the host runs next.
    exposed: Option<Exposed>,
    runs_sealed: u64,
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

/// What a host operation's completion means for v2.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Next {
    /// The host operation failed: so does v2's.
    Failed,
    /// v2's write continues with its remaining bytes.
    Continue,
    /// v2's operation is done.
    Done,
    /// Another host operation follows.
    Host,
}

/// What follows a host operation that succeeded.
#[derive(Clone, Copy, Debug)]
enum Then {
    /// A full part is sent: v2's write continues.
    Write,
    /// The last part is sent: the host commits the run.
    Commit,
    /// The run is committed: v2's seal is done.
    Sealed,
    /// The read is filled: v2's read is done.
    Filled,
}

impl Spill {
    pub(crate) fn new(session: u64) -> Self {
        Self {
            session,
            part: Vec::new(),
            writing: None,
            sealed: Vec::new(),
            exposed: None,
            runs_sealed: 0,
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

    /// The part a waiting put uploads.
    pub(crate) fn part(&self) -> &[u8] {
        match self.op_code() {
            SPILL_OP_RUN_PUT => &self.part,
            _ => &[],
        }
    }

    pub(crate) fn runs_sealed(&self) -> u64 {
        self.runs_sealed
    }

    /// Take what fits the part of `bytes`, the rest of a v2 write to `run`, and say how much
    /// that was. Nothing fits a full part: it goes to the host first.
    pub(crate) fn write(&mut self, run: u64, bytes: &[u8]) -> WcolResult<usize> {
        let writing = match self.writing {
            Some(w) if w.run == run => w,
            Some(w) => {
                return Err(WcolError::msg(format!(
                    "reducer v2 wrote run {run} while run {} was unsealed",
                    w.run
                )))
            }
            None => {
                // Allocated by the first spill only, and kept: a resident task never pays it.
                if self.part.capacity() < RUN_PART_BYTES {
                    self.part
                        .try_reserve_exact(RUN_PART_BYTES)
                        .map_err(|_| WcolError::from("no memory for a spill part"))?;
                }
                Writing {
                    run,
                    parts_sent: 0,
                    bytes: 0,
                }
            }
        };
        if self.part.len() == RUN_PART_BYTES {
            self.put(writing, false)?;
            return Ok(0);
        }
        let n = bytes.len().min(RUN_PART_BYTES - self.part.len());
        self.part.extend_from_slice(&bytes[..n]);
        self.writing = Some(Writing {
            bytes: writing.bytes + n as u64,
            ..writing
        });
        Ok(n)
    }

    /// Seal `run`: its last part, then its commit.
    pub(crate) fn seal(&mut self, run: u64) -> WcolResult<()> {
        match self.writing {
            Some(w) if w.run == run => self.put(w, true),
            _ => Err(WcolError::msg(format!(
                "reducer v2 sealed run {run}, which it is not writing"
            ))),
        }
    }

    /// Read `len` bytes of `run` from `offset`.
    pub(crate) fn read(&mut self, run: u64, offset: u64, len: usize) -> WcolResult<()> {
        let &(_, byte_length) = self
            .sealed
            .iter()
            .find(|(sealed, _)| *sealed == run)
            .ok_or_else(|| WcolError::msg(format!("reducer v2 read run {run}, not sealed")))?;
        let plan = encode_run_read_open(&RunReadPlan {
            object_key: run_object_key(self.session, run),
            byte_length,
            offset,
            length: u32::try_from(len).map_err(|_| WcolError::from("run read over 4 GiB"))?,
        })
        .map_err(WcolError::msg)?;
        self.expose(SPILL_OP_RUN_READ, plan, Then::Filled);
        Ok(())
    }

    /// v2 never reads `run` again. Its object stays until the host sweeps the task's runs.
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
            return Ok(Next::Failed);
        }
        match then {
            Then::Write | Then::Commit => {
                let w = self.writing()?;
                self.writing = Some(Writing {
                    parts_sent: w.parts_sent + 1,
                    ..w
                });
                self.part.clear();
                if let Then::Write = then {
                    return Ok(Next::Continue);
                }
                self.expose(SPILL_OP_RUN_COMMIT, Vec::new(), Then::Sealed);
                Ok(Next::Host)
            }
            Then::Sealed => {
                let w = self.writing()?;
                self.writing = None;
                self.sealed.push((w.run, w.bytes));
                self.runs_sealed += 1;
                Ok(Next::Done)
            }
            Then::Filled => Ok(Next::Done),
        }
    }

    fn writing(&self) -> WcolResult<Writing> {
        self.writing
            .ok_or_else(|| WcolError::from("spill put with no run being written"))
    }

    fn put(&mut self, w: Writing, last: bool) -> WcolResult<()> {
        let plan = encode_run_put_open(&RunPutPlan {
            object_key: run_object_key(self.session, w.run),
            part: w.parts_sent + 1,
            last,
            byte_length: self.part.len() as u64,
            // Only R2 metadata, and v2 does not count a run's records.
            record_count: 0,
        })
        .map_err(WcolError::msg)?;
        let then = if last { Then::Commit } else { Then::Write };
        self.expose(SPILL_OP_RUN_PUT, plan, then);
        Ok(())
    }

    fn expose(&mut self, code: u8, plan: Vec<u8>, then: Then) {
        self.exposed = Some(Exposed { code, plan, then });
    }
}

#[cfg(test)]
mod tests;
