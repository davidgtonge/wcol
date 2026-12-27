//! Spill runs on disk (`docs/native-host.md` section 5): each task's runs in one temporary
//! file ([`temp_file`]), served through the task's own spill ops (`SPILL_OP_RUN_*`), so a
//! reducer, or a window's rows, see what they see on R2.
//!
//! - **A run is one extent of its task's file.** A task writes one run at a time (it seals a
//!   run before it starts the next), so a run's parts arrive in order at the file's
//!   end, and a read of a run is a read of its extent.
//! - **The worker plans, the I/O pool writes and reads.** [`Spill`] places each put and read in
//!   the file on the worker that takes the op, and the I/O pool runs it ([`SpillIo`]), so no
//!   worker waits on a file. The first put makes the file, on the I/O thread that runs it.
//! - **Nothing outlives the task,** failed or killed: its file goes with its last handle.
//! - **No copy:** a put is written from the task's own spill block, and a read lands in its
//!   own block too ([`Lent`]). Buffered `pwrite` and `pread`, no `fsync`: a run lives only
//!   as long as its task.

use std::collections::HashMap;
use std::fs::File;
use std::ptr::NonNull;
use std::sync::{Arc, OnceLock};

use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_exec::stream_pool::StreamPoolSession;
use wcol_exec::transport::spill::{
    decode_grow, decode_run_put_open, decode_run_read_open, Grant, GrowPlan, RunPutPlan,
    RunReadPlan, SPILL_OP_GROW, SPILL_OP_RUN_COMMIT, SPILL_OP_RUN_PUT, SPILL_OP_RUN_READ,
};

use crate::file_at::{read_exact_at, storage_failed, temp_file, write_all_at};

/// What the host does with a spill op a task offers.
#[derive(Clone, Debug)]
pub(super) enum SpillStep {
    /// The pool answers a growth.
    Grow(GrowPlan),
    /// A commit is done at once.
    Commit,
    /// The I/O pool runs a put or read, into a place reserved first.
    Run(RunOp),
}

#[derive(Clone, Debug)]
pub(super) enum RunOp {
    Put(RunPutPlan),
    Read(RunReadPlan),
}

/// What the host does with spill op `op`, which `payload` describes.
pub(super) fn spill_step(op: u8, payload: &[u8]) -> WcolResult<SpillStep> {
    Ok(match op {
        SPILL_OP_GROW => SpillStep::Grow(decode_grow(payload)?),
        SPILL_OP_RUN_COMMIT => SpillStep::Commit,
        SPILL_OP_RUN_PUT => SpillStep::Run(RunOp::Put(decode_run_put_open(payload)?)),
        SPILL_OP_RUN_READ => SpillStep::Run(RunOp::Read(decode_run_read_open(payload)?)),
        _ => return Err(format!("unknown spill op {op}").into()),
    })
}

/// A task's spill runs: where each lies in its file, which its first put makes.
#[derive(Default)]
pub(super) struct Spill {
    file: Arc<RunFile>,
    /// Each run's extent: where it starts in the file, and how long it is.
    runs: HashMap<String, (u64, u64)>,
    /// Bytes placed in the file: where the next part goes.
    pub bytes: u64,
    pub op: SpillOp,
}

/// How far the host is with the spill op a task offered. A task has one out at a time.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) enum SpillOp {
    #[default]
    None,
    /// A put, read or commit is served, and waits for its completion.
    Out,
    /// A growth is asked for, and waits for the pool's answer.
    Asked,
    /// A growth was granted: its temporary bytes are held until the task has grown, in the
    /// step after its answer is applied.
    Granted,
}

impl SpillOp {
    /// Whether an op waits for its completion: the task offers no other until then.
    pub fn pending(self) -> bool {
        matches!(self, Self::Out | Self::Asked)
    }

    /// What it is once the pool has answered its growth: only a granted one goes on.
    pub fn grown(grant: Grant) -> Self {
        match grant {
            Grant::Granted => Self::Granted,
            Grant::Refused => Self::None,
        }
    }
}

/// A task has grown, and holds its growth's temporary bytes no more. Only [`Spill::step`] makes one,
/// so the pool has them back ([`Pool::grown`](super::memory::Pool::grown)) no sooner.
pub(super) struct Grown(());

impl Spill {
    /// Step `session`, the task's, for `work`: its status, and the growth done if one was granted,
    /// as it is in the step after its answer is applied.
    // Left to itself, the compiler puts the session's whole step in here, and a round in two: 0.04%
    // of Q16's instructions.
    #[inline(always)]
    pub fn step(&mut self, session: &mut StreamPoolSession, work: u32) -> (u32, Option<Grown>) {
        let status = session.step(work);
        if self.op != SpillOp::Granted {
            return (status, None);
        }
        self.op = SpillOp::None;
        (status, Some(Grown(())))
    }

    /// The answer to an op that is `waits` came, and it is `next`. One the task does not wait for
    /// is a bug: its session would go on from an op it never offered.
    pub fn answered(&mut self, waits: SpillOp, next: SpillOp) -> WcolResult<()> {
        if self.op != waits {
            return Err(not_asked(waits, self.op));
        }
        self.op = next;
        Ok(())
    }

    /// The I/O of `run`, the op `session` offers, in the task's own block, lent until the op
    /// completes ([`Lent`]): a put writes its part from where it lies there
    /// ([`Sizes::run_parts`](super::wiring::Sizes)), and a read lands there.
    pub fn lend(&mut self, session: &mut StreamPoolSession, run: &RunOp) -> WcolResult<SpillIo> {
        match run {
            RunOp::Put(put) => {
                let body = session.spill_run_upload_body();
                if body.len() as u64 != put.byte_length {
                    let why = format!(
                        "run {} part is {} bytes, not {}",
                        put.object_key,
                        body.len(),
                        put.byte_length
                    );
                    return Err(why.into());
                }
                let from = Lent::new(body.as_ptr().cast_mut(), body.len())?;
                self.put(&put.object_key, from)
            }
            RunOp::Read(read) => {
                let len = read.length as usize;
                let into = Lent::new(session.spill_run_read_slot(len)?, len)?;
                self.read(&read.object_key, read.offset, into)
            }
        }
    }

    /// Place a part of `len` bytes at the end of run `key`, which must be the run written last:
    /// the put that writes `from` there.
    fn put(&mut self, key: &str, from: Lent) -> WcolResult<SpillIo> {
        let end = self.bytes;
        let (start, len) = self.runs.get(key).copied().unwrap_or((end, 0));
        if start + len != end {
            return Err(bug(format!("run {key} is written to after another run")));
        }
        let grown = from.len as u64;
        self.runs.insert(key.to_string(), (start, len + grown));
        self.bytes += grown;
        Ok(SpillIo::Put {
            file: Arc::clone(&self.file),
            at: end,
            from,
        })
    }

    /// The read that fills `into` from run `key` at `offset`.
    fn read(&self, key: &str, offset: u64, into: Lent) -> WcolResult<SpillIo> {
        let len = into.len as u64;
        let out_of_range = || {
            bug(format!(
                "read of run {key} at {offset}+{len} is out of range"
            ))
        };
        let (start, run) = self.runs.get(key).copied().ok_or_else(out_of_range)?;
        if offset.checked_add(len).is_none_or(|end| end > run) {
            return Err(out_of_range());
        }
        Ok(SpillIo::Read {
            file: Arc::clone(&self.file),
            at: start + offset,
            into,
        })
    }
}

/// An answer that is not to the op the task waits for. Out of the way of the ops that complete,
/// which are many.
#[cold]
fn not_asked(waits: SpillOp, op: SpillOp) -> WcolError {
    bug(format!(
        "an answer to a spill op {waits:?}, where it is {op:?}"
    ))
}

/// A spill op the task's own session offered that no run of its file answers: the session
/// and the host disagree, which is a bug of ours.
fn bug(why: String) -> WcolError {
    WcolError::new(ErrorClass::Bug, why)
}

/// A task's spill file, made by the first put that runs. A task has one spill op out at a
/// time, so no two threads make it at once.
#[derive(Default)]
pub(super) struct RunFile(OnceLock<File>);

impl RunFile {
    fn file(&self) -> std::io::Result<&File> {
        if let Some(file) = self.0.get() {
            return Ok(file);
        }
        let made = temp_file()?;
        Ok(self.0.get_or_init(|| made))
    }
}

/// Bytes of a task's own block, which the host holds while the spill op naming them is out:
/// the pending put's write in a reducer's spill block or a row spill's, or the pending read's
/// room in its merge block or the row spill's (`StreamPoolSession::spill_run_upload_body`,
/// `spill_run_read_slot`). The task cannot reach them until the op completes: its session steps
/// no reducer, nor a finaliser's rows, while a spill op waits on the host.
///
/// No type says that they outlive the op. Two things the host does see to it: the task stays in
/// the executor's table until the op lands, as one that finishes with an op out fails its run
/// (`Task::check_done`), and a run that fails, or is stopped, joins its I/O threads before it
/// drops any task.
pub(super) struct Lent {
    at: NonNull<u8>,
    len: usize,
}

#[expect(
    unsafe_code,
    reason = "a task's buffer, lent to one I/O thread for one read or write"
)]
// SAFETY: the bytes are the I/O thread's alone while the op is out (see `Lent`), and a block
// is plain memory any thread may read and write.
unsafe impl Send for Lent {}

impl Lent {
    /// `len` bytes at `at`, which the session lends until it completes the op.
    pub fn new(at: *mut u8, len: usize) -> WcolResult<Self> {
        let at = NonNull::new(at).ok_or_else(|| bug("a spill op lent no bytes".into()))?;
        Ok(Self { at, len })
    }
}

/// A spill op the I/O pool runs: a put from, or a read into, a task's own block.
pub(super) enum SpillIo {
    Put {
        file: Arc<RunFile>,
        at: u64,
        from: Lent,
    },
    Read {
        file: Arc<RunFile>,
        at: u64,
        into: Lent,
    },
}

impl SpillIo {
    /// Write or read the file, on whichever thread runs it.
    #[expect(
        unsafe_code,
        reason = "a task's buffer, lent to one I/O thread for one read or write"
    )]
    pub fn run(self) -> WcolResult<()> {
        match self {
            SpillIo::Put { file, at, from } => {
                // SAFETY: the bytes are lent for the op ([`Lent`]), which this is.
                let bytes = unsafe { std::slice::from_raw_parts(from.at.as_ptr(), from.len) };
                file.file()
                    .and_then(|f| write_all_at(f, bytes, at))
                    .map_err(|err| storage_failed(format_args!("spill write at {at}"), err))
            }
            SpillIo::Read { file, at, into } => {
                // SAFETY: as for a put; the read alone writes them until it completes.
                let bytes = unsafe { std::slice::from_raw_parts_mut(into.at.as_ptr(), into.len) };
                file.file()
                    .and_then(|f| read_exact_at(f, bytes, at))
                    .map_err(|err| storage_failed(format_args!("spill read at {at}"), err))
            }
        }
    }
}

#[cfg(test)]
pub(super) mod tests;
