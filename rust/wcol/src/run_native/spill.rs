//! Spill runs on disk (`docs/native-host.md` section 5): each task's runs in one file of the
//! run's spill directory, served through the reducer's own spill ops (`SPILL_OP_RUN_*`), so the
//! reducer sees what it sees on R2.
//!
//! - **A run is one extent of its task's file.** A task writes one run at a time (the reducer
//!   seals a run before it starts the next), so a run's parts arrive in order at the file's
//!   end, and a read of a run is a read of its extent.
//! - **The worker plans, the I/O pool writes and reads.** [`Spill`] places each put and read in
//!   the file on the worker that takes the op, and the I/O pool runs it ([`SpillIo`]), so no
//!   worker waits on a file. The first put makes the file, on the I/O thread that runs it.
//! - **One directory per run of a graph,** made at the first spill and removed when the run
//!   ends, failed or not: nothing outlives the run.
//! - **No copy:** a put is written from the reducer's own spill block, and a read lands in its
//!   own merge block ([`Lent`]). Buffered `pwrite` and `pread`, no `fsync`: a run lives only
//!   as long as its task.

use std::collections::HashMap;
use std::fs::{self, File};
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::ptr::NonNull;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use crate::file_at::{read_exact_at, write_all_at};

/// The run's spill directory, under the system's temporary directory (`TMPDIR`), made by the
/// first task that spills: a run that never spills names it and nothing more. [`SpillDir::remove`]
/// removes it when the run succeeds; dropped without that, on failure or a panic, it is removed
/// all the same.
pub(super) struct SpillDir {
    run: u64,
    removed: bool,
}

impl SpillDir {
    pub fn new() -> Self {
        // Names must differ between runs of one process, which tests run at once on several
        // threads, before any directory exists: a count is the one shared state that gives that.
        static RUNS: AtomicU64 = AtomicU64::new(0);
        Self {
            run: RUNS.fetch_add(1, Ordering::Relaxed),
            removed: false,
        }
    }

    /// Task `id`'s runs, kept in this directory.
    pub fn spill(&self, id: u32) -> Spill {
        Spill {
            file: Arc::new(RunFile {
                path: dir(self.run).join(format!("task-{id}.runs")),
                file: OnceLock::new(),
            }),
            runs: HashMap::new(),
            bytes: 0,
            pending: false,
            growing: false,
        }
    }

    /// Remove the directory, if a task made it.
    pub fn remove(mut self) -> Result<(), String> {
        self.removed = true;
        remove(&dir(self.run))
    }
}

impl Drop for SpillDir {
    /// The run failed, and its error is the one to report: removing is best effort.
    fn drop(&mut self) {
        if !self.removed {
            let _ = remove(&dir(self.run));
        }
    }
}

fn dir(run: u64) -> PathBuf {
    let name = format!("wcol-native-spill-{}-{run}", std::process::id());
    std::env::temp_dir().join(name)
}

fn remove(dir: &Path) -> Result<(), String> {
    match fs::remove_dir_all(dir) {
        Err(err) if err.kind() != ErrorKind::NotFound => {
            Err(format!("spill directory {}: {err}", dir.display()))
        }
        _ => Ok(()),
    }
}

/// A task's spill runs: where each lies in its file, which its first put makes.
pub(super) struct Spill {
    file: Arc<RunFile>,
    /// Each run's extent: where it starts in the file, and how long it is.
    runs: HashMap<String, (u64, u64)>,
    /// Bytes placed in the file: where the next part goes.
    pub bytes: u64,
    /// An op is served, and waits for its completion.
    pub pending: bool,
    /// A growth was granted, and its temporary bytes are held until the task has grown.
    pub growing: bool,
}

impl Spill {
    /// Place a part of `len` bytes at the end of run `key`, which must be the run written last:
    /// the put that writes `from` there.
    pub fn put(&mut self, key: &str, from: Lent) -> Result<SpillIo, String> {
        let end = self.bytes;
        let (start, len) = self.runs.get(key).copied().unwrap_or((end, 0));
        if start + len != end {
            return Err(format!("run {key} is written to after another run"));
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
    pub fn read(&self, key: &str, offset: u64, into: Lent) -> Result<SpillIo, String> {
        let len = into.len as u64;
        let out_of_range = || format!("read of run {key} at {offset}+{len} is out of range");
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

    /// The task has ended, with no op out: remove its file, the host's sweep of its runs
    /// (hosting decision 3), and say how many bytes it spilled.
    pub fn end(self) -> Result<u64, String> {
        if self.file.file.get().is_some() {
            let path = &self.file.path;
            fs::remove_file(path).map_err(|err| format!("spill file {}: {err}", path.display()))?;
        }
        Ok(self.bytes)
    }
}

/// A task's spill file, made by the first put that runs. A task has one spill op out at a
/// time, so no two threads make it at once.
pub(super) struct RunFile {
    path: PathBuf,
    file: OnceLock<File>,
}

impl RunFile {
    fn file(&self) -> std::io::Result<&File> {
        if let Some(file) = self.file.get() {
            return Ok(file);
        }
        let made = create(&self.path)?;
        Ok(self.file.get_or_init(|| made))
    }
}

/// A new file at `path`, and its directory if it has none yet.
fn create(path: &Path) -> std::io::Result<File> {
    if let Some(dir) = path.parent() {
        fs::create_dir_all(dir)?;
    }
    File::options()
        .read(true)
        .write(true)
        .create_new(true)
        .open(path)
}

/// Bytes of a reducer's own block, which the host holds while the spill op naming them is
/// out: the pending put's write in its spill block, or the pending read's room in its merge
/// block (`StreamPoolSession::spill_run_upload_body`, `spill_run_read_slot`). The reducer
/// cannot reach them until the op completes: its session steps no reducer while a spill op
/// waits on the host (`step_reduce`), and the host keeps the session until every op it took
/// has completed (a task with an op out never finishes; a failed run joins the I/O threads
/// before it drops any task).
pub(super) struct Lent {
    at: NonNull<u8>,
    len: usize,
}

// SAFETY: the bytes are the I/O thread's alone while the op is out (see `Lent`), and a block
// is plain memory any thread may read and write.
unsafe impl Send for Lent {}

impl Lent {
    /// `len` bytes at `at`, which the session lends until it completes the op.
    pub fn new(at: *mut u8, len: usize) -> Result<Self, String> {
        let at = NonNull::new(at).ok_or("a spill op lent no bytes")?;
        Ok(Self { at, len })
    }
}

/// A spill op the I/O pool runs: a put from, or a read into, a reducer's own block.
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
    pub fn run(self) -> Result<(), String> {
        match self {
            // SAFETY: the bytes are lent for the op ([`Lent`]), which this is.
            SpillIo::Put { file, at, from } => {
                let bytes = unsafe { std::slice::from_raw_parts(from.at.as_ptr(), from.len) };
                file.file()
                    .and_then(|f| write_all_at(f, bytes, at))
                    .map_err(|err| format!("spill write at {at}: {err}"))
            }
            // SAFETY: as for a put; the read alone writes them until it completes.
            SpillIo::Read { file, at, into } => {
                let bytes = unsafe { std::slice::from_raw_parts_mut(into.at.as_ptr(), into.len) };
                file.file()
                    .and_then(|f| read_exact_at(f, bytes, at))
                    .map_err(|err| format!("spill read at {at}: {err}"))
            }
        }
    }
}

#[cfg(test)]
mod tests;
