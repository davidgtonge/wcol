//! Spill runs on disk (`docs/native-host.md` section 5): each task's runs in one file of the
//! run's spill directory, served through the reducer's own spill ops (`SPILL_OP_RUN_*`), so the
//! reducer sees what it sees on R2.
//!
//! - **A run is one extent of its task's file.** A task writes one run at a time (the reducer
//!   seals a run before it starts the next), so a run's parts arrive in order at the file's
//!   end, and a read of a run is a read of its extent.
//! - **One directory per run of a graph,** made at the first spill and removed when the run
//!   ends, failed or not: nothing outlives the run.
//! - **No copy:** each of the reducer's writes is a part, written from its own spill block (a
//!   file takes parts of any size), and a read lands in the reducer's own merge block.

use std::collections::HashMap;
use std::fs::{self, File};
use std::io::ErrorKind;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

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
            run: self.run,
            task: id,
            file: None,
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

/// A task's spill runs, in its file of its run's directory, made at its first put.
pub(super) struct Spill {
    run: u64,
    task: u32,
    file: Option<File>,
    /// Each run's extent: where it starts in the file, and how long it is.
    runs: HashMap<String, (u64, u64)>,
    /// Bytes in the file: where the next part goes.
    pub bytes: u64,
    /// An op is served, and waits for its completion.
    pub pending: bool,
    /// A growth was granted, and its temporary bytes are held until the task has grown.
    pub growing: bool,
}

impl Spill {
    /// Append `part` to run `key`, which must be the run written last.
    pub fn put(&mut self, key: &str, part: &[u8]) -> Result<(), String> {
        let end = self.bytes;
        let (start, len) = self.runs.get(key).copied().unwrap_or((end, 0));
        if start + len != end {
            return Err(format!("run {key} is written to after another run"));
        }
        self.file()?
            .write_all_at(part, end)
            .map_err(|err| format!("spill write of run {key}: {err}"))?;
        let grown = part.len() as u64;
        self.runs.insert(key.to_string(), (start, len + grown));
        self.bytes += grown;
        Ok(())
    }

    /// Fill `buf` from run `key` at `offset`.
    pub fn read(&self, key: &str, offset: u64, buf: &mut [u8]) -> Result<(), String> {
        let out_of_range = || {
            format!(
                "read of run {key} at {offset}+{} is out of range",
                buf.len()
            )
        };
        let (start, len) = self.runs.get(key).copied().ok_or_else(out_of_range)?;
        let (Some(file), true) = (&self.file, offset + buf.len() as u64 <= len) else {
            return Err(out_of_range());
        };
        file.read_exact_at(buf, start + offset)
            .map_err(|err| format!("spill read of run {key}: {err}"))
    }

    /// The task has ended: remove its file, the host's sweep of its runs (hosting decision 3),
    /// and say how many bytes it spilled.
    pub fn end(self) -> Result<u64, String> {
        if self.file.is_some() {
            let path = self.path();
            drop(self.file);
            fs::remove_file(&path)
                .map_err(|err| format!("spill file {}: {err}", path.display()))?;
        }
        Ok(self.bytes)
    }

    fn path(&self) -> PathBuf {
        dir(self.run).join(format!("task-{}.runs", self.task))
    }

    fn file(&mut self) -> Result<&File, String> {
        let file = match self.file.take() {
            Some(file) => file,
            None => {
                let path = self.path();
                create(&path).map_err(|err| format!("spill file {}: {err}", path.display()))?
            }
        };
        Ok(self.file.insert(file))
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

#[cfg(test)]
mod tests;
