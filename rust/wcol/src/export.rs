//! A query's rows as Parquet files on this machine's disk: one file, or a folder of them. The
//! plan and its tasks are those of
//! [a job that exports to a bucket](https://github.com/davidgtonge/wcol/blob/main/docs/job-api.md);
//! only where each task writes is decided here.
//!
//! - **Each task that writes has its file,** or, by [`Folder::partition_by`], one or more for each
//!   value, in a hidden folder beside the target.
//! - **Nothing has the target's name until it is whole.** A folder is then renamed to it. For one
//!   file, the others' pages are first copied after those of the first, which gets the name. If the
//!   run fails, the hidden folder goes with all it holds.

mod join;
mod split;

use std::ffi::OsStr;
use std::fs::{self, File};
use std::io::{self, ErrorKind, Write};
use std::num::{NonZeroU32, NonZeroU64};
use std::path::{Path, PathBuf, MAIN_SEPARATOR};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_plan::plan::job::{Dialect, ExportFiles, ExportTo, Job, JobRequest, PlannerHints};
use wcol_plan::plan::job_plan::{self, plan_next_within, JobPlan, ParquetGraph, PlanRequest};
use wcol_plan::plan::output_plan::OutputLayout;
use wcol_plan::plan::ExecutionPlan;

use crate::footer::footer_counts;
use crate::native_job::{run_steps, NativeTable, Runner};
use crate::open_file::path_failed;
use split::SplitFiles;
use wcol_host::file_at::{storage_failed, write_next};

/// Rows of a scan's batches, a quarter of a JSON job's: a scan that writes Parquet holds five
/// batches' room from the start (`parquet_sink_bytes`), so they decide how little memory a wide
/// export runs in. One thread exports ClickBench's 105 columns from Parquet within 320 MiB, most
/// of it the reader's.
#[doc(hidden)]
pub const BATCH_ROWS: u32 = 8192;

/// Where an export goes: a name that nothing has yet.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Target {
    /// One Parquet file.
    File(PathBuf),
    /// Parquet files in a folder.
    Folder(Folder),
}

/// A folder that an export makes, and how its rows are split into files.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Folder {
    /// Where it goes.
    pub path: PathBuf,
    /// The result's columns its files are split by, each value in a folder of its own.
    pub partition_by: Vec<String>,
    /// The bytes its files are planned to have. Without it every scan writes one.
    pub file_bytes: Option<NonZeroU64>,
}

impl Folder {
    /// The folder `path`, of a file for each scan, or other task that writes.
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            partition_by: Vec::new(),
            file_bytes: None,
        }
    }
}

impl Target {
    /// What `name` asks for: a folder if it ends in a separator, else one file.
    pub fn named(name: PathBuf) -> Self {
        let end = name.as_os_str().as_encoded_bytes().last();
        match end.is_some_and(|&end| end == b'/' || char::from(end) == MAIN_SEPARATOR) {
            true => Self::Folder(Folder::new(name)),
            false => Self::File(name),
        }
    }

    fn path(&self) -> &Path {
        match self {
            Self::File(path) | Self::Folder(Folder { path, .. }) => path,
        }
    }
}

/// The rows a row group has at most unless its export says: as DuckDB's, which reads a file a row
/// group to a thread.
const ROW_GROUP_ROWS: u32 = 122_880;

/// The job that exports `sql` over `tables` to `target`, in row groups of at most `row_group_rows`,
/// or as large as DuckDB's: as [`json_job`](crate::native_job::json_job) asks for one that answers
/// in JSON.
#[doc(hidden)]
pub fn parquet_job(
    tables: &[NativeTable<'_>],
    sql: &str,
    target: &Target,
    row_group_rows: Option<NonZeroU32>,
    hints: PlannerHints,
) -> Job {
    let (files, file_bytes) = match target {
        Target::File(_) => (ExportFiles::Single, None),
        Target::Folder(folder) => match folder.partition_by.is_empty() {
            true => (ExportFiles::Partitioned, folder.file_bytes),
            false => (
                ExportFiles::By(folder.partition_by.clone()),
                folder.file_bytes,
            ),
        },
    };
    Job {
        request: JobRequest::Parquet {
            idempotency_key: None,
            sources: tables.iter().map(NativeTable::source).collect(),
            sql: Some(sql.into()),
            to: ExportTo::Host,
            files,
            // The planner takes as many scans as files of this size need. One byte needs them all.
            target_file_bytes: file_bytes.map_or(1, NonZeroU64::get),
            target_row_group_rows: row_group_rows.map_or(ROW_GROUP_ROWS, NonZeroU32::get),
        },
        dialect: Dialect::default(),
        home: Vec::new(),
        now: None,
        hints,
    }
}

/// How far a command's work is, shared with the threads that may end the process before that is
/// done. One lock is held as an export gets its target's name, which makes the work done, and as
/// such a thread removes its hidden folder. So an export that has its name is not ended, the folder
/// gets no name as it is removed, and no other thread ends the process with half of it there.
#[doc(hidden)]
#[derive(Clone, Default)]
pub struct Progress(Arc<Mutex<Work>>);

/// A command's work, by how far it is.
#[derive(Debug, Default, PartialEq, Eq)]
enum Work {
    /// It has no export, or none that has begun.
    #[default]
    Running,
    /// It has an export, whose hidden folder is there: what removes the folder says otherwise
    /// first, as the folder's name may then be another run's.
    Unfinished(PathBuf),
    /// An export has its target's name, or the work ended otherwise: with an answer or a failure.
    Done,
    /// A thread is ending the process: no export begins, and none gets its name.
    Ending,
}

impl Progress {
    fn work(&self) -> MutexGuard<'_, Work> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Have it be ending unless it is done, and `remove` the hidden folder of an export that is
    /// unfinished: whether it is ending. A second thread waits here until the folder is gone.
    pub fn end(&self, remove: impl FnOnce(&Path)) -> bool {
        let mut work = self.work();
        if *work == Work::Done {
            return false;
        }
        if let Work::Unfinished(folder) = std::mem::replace(&mut *work, Work::Ending) {
            remove(&folder);
        }
        true
    }

    /// Have it be done, unless a thread is ending the process: whether it is.
    pub fn done(&self) -> bool {
        let mut work = self.work();
        if *work != Work::Ending {
            *work = Work::Done;
        }
        *work == Work::Done
    }
}

/// Why `to`, which the user named, is no target.
fn bad(to: &Path, why: &str) -> WcolError {
    WcolError::new(ErrorClass::BadInput, format!("{}: {why}", to.display()))
}

/// Why nothing gets the name of `to`, if anything has it. It is looked for without the separator
/// that a folder's name may end in, which hides a file that has it.
fn taken(to: &Path) -> Option<WcolError> {
    let there = to.with_file_name(to.file_name()?).symlink_metadata();
    let why = || bad(to, "exists, and an export replaces nothing");
    there.is_ok().then(why)
}

fn ending() -> WcolError {
    WcolError::new(ErrorClass::Retryable, "the process is ending")
}

/// An export that is not whole yet: its files, in a hidden folder beside its target. Dropped, the
/// folder is removed with what is left in it.
#[doc(hidden)]
pub struct Unfinished {
    folder: PathBuf,
    target: Target,
    progress: Progress,
}

impl Unfinished {
    /// Begin the export to `target`: refused if anything has its name, or its folder is not
    /// there. `progress` has its hidden folder from when that is there.
    pub fn begin(target: Target, progress: &Progress) -> WcolResult<Self> {
        let mut work = progress.work();
        if matches!(*work, Work::Ending) {
            return Err(ending());
        }
        let to = target.path();
        let bad = |why: &str| bad(to, why);
        let name = to.file_name().ok_or_else(|| bad("names no file"))?;
        if let Some(why) = taken(to) {
            return Err(why);
        }
        let folder = hidden_folder(to, name).map_err(|err| match err.kind() {
            ErrorKind::NotFound => bad("the folder it goes in does not exist"),
            ErrorKind::AlreadyExists => bad(&format!(
                "{MOST_HIDDEN} hidden folders of other exports are in the way, such as {}: \
                 delete those that no export writes to",
                to.with_file_name(hidden_name(name)).display()
            )),
            _ => path_failed(to, err),
        })?;
        *work = Work::Unfinished(folder.clone());
        drop(work);
        Ok(Self {
            folder,
            target,
            progress: progress.clone(),
        })
    }

    /// Where the `at`th of the tasks that write writes, as `layout` says.
    fn out(&self, layout: &OutputLayout, at: usize) -> io::Result<Out> {
        Ok(match layout {
            OutputLayout::SingleFile | OutputLayout::Partitioned => {
                Out::File(new_file(&self.file(at))?)
            }
            OutputLayout::Hive => Out::Split(SplitFiles::new(self.folder.clone(), at)),
        })
    }

    /// The path of the `at`th task's file.
    fn file(&self, at: usize) -> PathBuf {
        self.folder.join(format!("part-{at:05}.parquet"))
    }

    /// Give it its target's name, unless something took that while it was written, or the
    /// process is ending: the folder, or its first file.
    fn finish(self) -> WcolResult<()> {
        // Held until it has the name: what ends the process then finds no folder to remove.
        let mut work = self.progress.work();
        if matches!(*work, Work::Ending) {
            return Err(ending());
        }
        let named = match &self.target {
            // A link fails on a name taken, where a rename would replace the file that has it.
            Target::File(to) => fs::hard_link(self.file(0), to)
                .or_else(|err| {
                    match err.kind() == ErrorKind::AlreadyExists || to.symlink_metadata().is_ok() {
                        true => Err(err),
                        // A file system with no links.
                        false => fs::rename(self.file(0), to),
                    }
                })
                // Before it is done, as a process that ends then leaves what is there.
                .inspect(|()| remove(&self.folder)),
            // A rename replaces an empty folder, and on Windows a file: std has none that never
            // does. So the name is looked for first, which leaves the instant between.
            Target::Folder(Folder { path: to, .. }) => match taken(to) {
                Some(_) => Err(ErrorKind::AlreadyExists.into()),
                None => fs::rename(&self.folder, to),
            },
        };
        let to = self.target.path();
        // The system has many errors for a name taken: what counts is whether it is.
        named.map_err(|err| taken(to).unwrap_or_else(|| storage_failed(to.display(), err)))?;
        *work = Work::Done;
        Ok(())
    }
}

impl Drop for Unfinished {
    fn drop(&mut self) {
        let mut work = self.progress.work();
        if let Work::Unfinished(folder) = &*work {
            remove(folder);
            *work = Work::Running;
        }
    }
}

/// What a hidden folder's name begins with, for the export to `name` by this process.
fn hidden_name(name: &OsStr) -> String {
    format!(".{}.wcol-{}", name.to_string_lossy(), std::process::id())
}

/// The most hidden folders that exports to one target have. Each may be as large as an export, so
/// where every run is killed they must not fill the disk unsaid.
const MOST_HIDDEN: u32 = 10;

/// A new hidden folder beside `to`, which is to be `name`. An export that was killed left its own,
/// and may have had this process's id, as in a container: that is kept, and this gets a number.
fn hidden_folder(to: &Path, name: &OsStr) -> io::Result<PathBuf> {
    let first = hidden_name(name);
    let made = |at: u32| {
        let folder = to.with_file_name(match at {
            0 => first.clone(),
            _ => format!("{first}-{at}"),
        });
        match fs::create_dir(&folder) {
            Err(err) if err.kind() == ErrorKind::AlreadyExists => None,
            made => Some(made.map(|()| folder)),
        }
    };
    let taken = || Err(ErrorKind::AlreadyExists.into());
    (0..MOST_HIDDEN).find_map(made).unwrap_or_else(taken)
}

/// Remove a hidden folder, with what is left in it.
fn remove(folder: &Path) {
    let _ = fs::remove_dir_all(folder);
}

/// A new file at `path`, to write and to read back.
fn new_file(path: &Path) -> io::Result<File> {
    let mut options = File::options();
    options.read(true).write(true).create_new(true).open(path)
}

/// Where a task that writes Parquet writes it.
enum Out {
    File(File),
    /// The files `partitionBy` splits its rows into.
    Split(SplitFiles),
}

impl Out {
    /// Its one file. The plan of an export to one file ([`Target::File`]) has nothing to split its
    /// rows by, so a split here is a fault of ours.
    fn whole(self) -> WcolResult<File> {
        match self {
            Self::File(file) => Ok(file),
            Self::Split(_) => Err("an export to one file that is split".into()),
        }
    }
}

impl Write for Out {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        match self {
            Self::File(file) => write_next(file, bytes).map(|()| bytes.len()),
            Self::Split(files) => files.write(bytes),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::File(file) => file.flush(),
            Self::Split(files) => files.flush(),
        }
    }
}

/// What was written.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Written {
    /// The answer's rows.
    pub rows: u64,
    /// The bytes of all the files.
    pub bytes: u64,
    /// How many files there are.
    pub files: usize,
}

impl Written {
    fn and(self, other: Self) -> Self {
        Self {
            rows: self.rows + other.rows,
            bytes: self.bytes + other.bytes,
            files: self.files + other.files,
        }
    }

    /// What one whole Parquet file holds, by its footer.
    fn file(file: &File) -> WcolResult<Self> {
        let bytes = file
            .metadata()
            .map_err(|err| storage_failed("export", err))?;
        Ok(Self {
            rows: footer_counts(file)?.rows,
            bytes: bytes.len(),
            files: 1,
        })
    }
}

/// What an export did.
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub struct Exported {
    /// What it wrote.
    pub written: Written,
    /// The tasks it ran.
    pub tasks: usize,
    /// If the memory had room for fewer tasks than usual, the most it let a stage have: more
    /// memory may make such an export faster.
    pub most_tasks: Option<u32>,
}

/// An export all of whose files are whole, and that has yet to get its target's name.
pub(crate) struct Whole {
    to: Unfinished,
    exported: Exported,
}

impl Whole {
    /// Give it the name ([`Unfinished::finish`]).
    pub fn name(self) -> WcolResult<Exported> {
        self.to.finish()?;
        Ok(self.exported)
    }
}

/// Run `job`, which `request` planned of a [`parquet_job`], and write its rows to `to`, which then
/// has its target's name. For tests that plan a job of their own: programs have [`Query::export`].
///
/// [`Query::export`]: crate::query::Query::export
#[cfg(feature = "test-support")]
#[doc(hidden)]
pub fn run_export(
    on: &Runner,
    request: &PlanRequest,
    job: &JobPlan,
    to: Unfinished,
) -> WcolResult<Exported> {
    write_export(on, request, job, to)?.name()
}

/// Run `job`, which `request` planned of a [`parquet_job`], and write its rows to `to`, which has
/// yet to get its target's name. If it fails, nothing is left of it.
pub(crate) fn write_export(
    on: &Runner,
    request: &PlanRequest,
    job: &JobPlan,
    to: Unfinished,
) -> WcolResult<Whole> {
    let steps = run_steps(
        job,
        |steps, most_tasks| plan_next_within(request, steps, most_tasks),
        |job, held| on.check(job, held),
        |exec, tables| on.run_graph(exec, tables),
    )?;
    let JobPlan::Parquet(job_plan::Stage::Last, ParquetGraph { exec, .. }) =
        steps.last.as_ref().unwrap_or(job)
    else {
        return Err("not a job that exports Parquet".into());
    };
    let ExecutionPlan::Graph(graph) = exec else {
        return Err("an export with no graph".into());
    };
    let output = (graph.output.as_ref()).ok_or("an export with no output plan")?;
    // By id: the order their rows have where the export is sorted.
    let mut writers: Vec<u32> = graph.sinks().map(|task| task.id).collect();
    writers.sort_unstable();
    let failed = |err| storage_failed(to.folder.display(), err);
    let mut run = on.run(exec, &steps.tables, |task| {
        let at = writers.partition_point(|&before| before < task);
        to.out(&output.layout, at).map_err(failed)
    })?;
    run.sinks.sort_unstable_by_key(|sink| sink.task);
    let outs = run.sinks.into_iter().map(|sink| sink.out);
    let written = match &to.target {
        Target::File(_) => {
            let files = outs.map(Out::whole).collect::<WcolResult<Vec<File>>>()?;
            let [file, parts @ ..] = &files[..] else {
                return Err("an export that no task writes".into());
            };
            join::join(file, parts, on)?;
            Written::file(file)?
        }
        // Each file is closed once counted: Windows renames no folder that has one open.
        Target::Folder { .. } => outs
            .map(|out| match out {
                Out::File(file) => Written::file(&file),
                Out::Split(files) => files.written(),
            })
            .try_fold(Written::default(), |all, one| WcolResult::Ok(all.and(one?)))?,
    };
    let ran: usize = steps.graphs.iter().map(|graph| graph.kinds.len()).sum();
    let tasks = ran + graph.tasks.len();
    let limits = (steps.graphs.iter().filter_map(|graph| graph.most_tasks)).chain(steps.most_tasks);
    Ok(Whole {
        to,
        exported: Exported {
            written,
            tasks,
            most_tasks: limits.min(),
        },
    })
}
