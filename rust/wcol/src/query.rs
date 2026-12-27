//! One SQL query over tables of Parquet or CSV files, or of Arrow's in memory, for the `wcol`
//! command and for a program that has WCOL inside it. The files are on this machine's disk, or, for
//! the command, in S3 or at URLs (`remote`). Its answer is the JSON a caller gets ([`Query::json`]), Parquet files
//! ([`Query::export`]), or its rows as they are made, a batch of typed columns at a time
//! ([`Query::rows`]).

mod rows;

use std::fs::File;
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use wcol_data::catalog::Logical;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::stop::Until;
use wcol_data::OwnedColumn;
use wcol_exec::tasks::scan::held::HeldTable;
use wcol_plan::plan::job::{check_table_names, Job, NamedObject, PlannerHints};
use wcol_plan::plan::job_plan::PlanRequest;
use wcol_plan::plan::{ResultType, TableFile};

use crate::arrow_c::ArrowTable;
use crate::export::{self, parquet_job, write_export, Exported, Options, Target, Unfinished};
use crate::file_version::FileVersion;
use crate::footer::table_file;
use crate::native_job::{
    default_scans, json_job, plan, remote_scans, run_job, JobRun, NativeTable, Runner, NEVER,
};
use wcol_host::run_native::{Executor, RangeRead, Source, Threads, IO_PLACES};

/// Rows of a scan's batches (`plan-dispatch.ts`), but for an export's ([`export::BATCH_ROWS`]).
const BATCH_ROWS: u32 = 32_768;

/// The most threads that read files elsewhere, each of which waits for a server and not for this
/// machine's disk: as many as a run has places for reads.
pub(crate) const REMOTE_READS: usize = IO_PLACES;

/// A table a query reads.
#[derive(Clone, Debug)]
pub struct Table {
    /// Its name in the SQL.
    pub name: String,
    /// Its files, in order, of one schema.
    pub files: Vec<PathBuf>,
    /// What columns hold that the files do not say, or their samples say wrong
    /// ([`source_type`](wcol_plan::plan::job::source_type)), by name.
    pub types: Vec<(String, Logical)>,
    /// Whether a CSV file of it is read as one split ([`TableFile::uncut`]).
    pub uncut: bool,
}

/// How much of the machine a query's graphs take.
#[derive(Clone, Copy)]
pub struct Limits {
    /// The most scans a graph has ([`Tables::scans`]).
    pub scans: u32,
    /// Bytes each graph runs within.
    pub memory: u64,
}

/// Tables of files, open and what planning needs of them read, and tables in memory, for any
/// number of queries.
pub struct Tables {
    tables: Vec<Named>,
    /// The tables' files, table by table, a table in memory as one.
    files: Vec<OpenFile>,
}

/// A table as a job names it.
struct Named {
    name: String,
    /// How many of [`Tables::files`] are its own.
    files: usize,
    types: Vec<(String, Logical)>,
}

/// A file to open.
#[derive(Clone, Copy)]
pub(crate) struct ToOpen<'a> {
    pub path: &'a Path,
    /// Whether, if it is CSV, it is read as one split ([`Table::uncut`]).
    pub uncut: bool,
}

pub(crate) struct OpenFile {
    /// What planning reads of it.
    pub read: TableFile,
    pub from: Place,
}

/// Where an open file is.
pub(crate) enum Place {
    Here {
        path: PathBuf,
        file: File,
        /// The version that was opened.
        version: FileVersion,
    },
    /// A read of it fails if it is no longer the version that was opened.
    #[cfg_attr(
        not(feature = "remote"),
        expect(dead_code, reason = "only the `remote` feature opens a file elsewhere")
    )]
    Elsewhere {
        name: String,
        file: Box<dyn RemoteVersion>,
    },
    /// In memory, which nothing writes to while it is held.
    Memory(Arc<dyn HeldTable>),
}

/// One version of a file elsewhere.
pub trait RemoteVersion: RangeRead {
    /// What no other bytes have: what is kept of it may be kept under this. Not for a message, as
    /// it may hold a signature.
    fn identity(&self) -> &str;
    fn size(&self) -> u64;
    /// Whether its server, which is asked `until` then, has this version still.
    fn is_current(&self, until: &Until) -> WcolResult<bool>;
    /// [`RangeRead::read_exact_at`], waited for `until` then.
    fn read_until(&self, buf: &mut [u8], offset: u64, until: &Until) -> WcolResult<()>;
}

/// One of a query's files, while it is read.
#[derive(Clone, Copy)]
pub enum Lent<'a> {
    Here(Source<'a>),
    Elsewhere(&'a dyn RemoteVersion),
}

impl<'a> Lent<'a> {
    fn source(self) -> Source<'a> {
        match self {
            Self::Here(source) => source,
            Self::Elsewhere(file) => Source::Remote(file),
        }
    }
}

/// A query. It may run more than once. Each run ends with an error if one of its files was written
/// to since it was opened ([`ErrorClass::Retryable`]).
pub struct Query {
    pub tables: Arc<Tables>,
    pub sql: String,
    pub limits: Limits,
}

/// A column of an answer. Its type never depends on the rows ([`ResultType`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Column {
    pub name: String,
    pub ty: ResultType,
}

/// Rows of an answer, by value: one vector of values for each of its [`Column`]s, in their
/// order, none of them a dictionary's. A column whose rows here are all NULL may come as
/// integers, whatever its type.
pub struct Batch {
    pub rows: usize,
    pub columns: Vec<OwnedColumn>,
}

impl Tables {
    /// Open `tables`, whose files are on this machine. A name in S3 or a URL is refused: a program
    /// may be given names by those it answers, whom it would let send requests from its network
    /// and with its credentials.
    pub fn open(tables: Vec<Table>) -> WcolResult<Self> {
        Self::open_with(tables, |files| files.map(OpenFile::here).collect())
    }

    /// Open `tables`, their files by `open`, which is given each one in the tables' order.
    pub(crate) fn open_with(
        tables: Vec<Table>,
        open: impl FnOnce(&mut dyn Iterator<Item = ToOpen<'_>>) -> WcolResult<Vec<OpenFile>>,
    ) -> WcolResult<Self> {
        check_table_names(tables.iter().map(|table| table.name.as_str()))?;
        let files = open(&mut tables.iter().flat_map(|table| {
            let uncut = table.uncut;
            (table.files.iter()).map(move |path| ToOpen { path, uncut })
        }))?;
        let named = |table: Table| Named {
            name: table.name,
            files: table.files.len(),
            types: table.types,
        };
        Ok(Self {
            files,
            tables: tables.into_iter().map(named).collect(),
        })
    }

    /// These and `table`, as `name`: an Arrow table, whose columns queries read where they lie.
    /// What it holds is not of a query's memory.
    pub fn with_arrow(mut self, name: impl Into<String>, table: ArrowTable) -> WcolResult<Self> {
        self.tables.push(Named {
            name: name.into(),
            files: 1,
            types: Vec::new(),
        });
        check_table_names(self.tables.iter().map(|table| table.name.as_str()))?;
        let (file, held) = table.into_parts();
        self.files.push(OpenFile {
            read: TableFile::Held(Arc::new(file)),
            from: Place::Memory(Arc::new(held)),
        });
        Ok(self)
    }

    /// Whether each file is still the one its path names, with nothing written to it. Of one that
    /// is elsewhere only its server knows, so that is no ([`Stores::is_current`] asks).
    ///
    /// [`Stores::is_current`]: crate::remote::Stores::is_current
    pub fn current(&self) -> bool {
        !self.any_elsewhere() && self.current_here()
    }

    /// [`Self::current`], of the files on this machine alone.
    pub(crate) fn current_here(&self) -> bool {
        self.files.iter().all(|open| match &open.from {
            Place::Here { path, version, .. } => {
                let now = std::fs::metadata(path).and_then(|file| FileVersion::of(&file));
                now.is_ok_and(|now| now == *version)
            }
            Place::Elsewhere { .. } | Place::Memory(_) => true,
        })
    }

    /// `why` a query of these failed, led by the name of the file it is about, if it is about one:
    /// the tables a job's steps wrote come after these, and have none.
    fn naming(&self, why: WcolError) -> WcolError {
        let source = why.source().map(usize::from);
        match source
            .and_then(|at| self.files.get(at))
            .map(|open| &open.from)
        {
            Some(Place::Here { path, .. }) => why.context(path.display()),
            Some(Place::Elsewhere { name, .. }) => why.context(name),
            Some(Place::Memory(_)) | None => why,
        }
    }

    /// Whether any file is not on this machine.
    pub fn any_elsewhere(&self) -> bool {
        (self.files.iter()).any(|open| matches!(open.from, Place::Elsewhere { .. }))
    }

    /// The scans of a query on `workers` within `memory` bytes, if it is not told.
    pub fn scans(&self, workers: usize, memory: u64) -> u32 {
        match self.any_elsewhere() {
            true => remote_scans(workers, memory),
            false => default_scans(workers),
        }
    }

    /// The threads of a query on `workers`.
    pub fn threads(&self, workers: usize) -> Threads {
        let threads = Threads::new(workers);
        Threads {
            io: match self.any_elsewhere() {
                true => REMOTE_READS,
                false => threads.io,
            },
            ..threads
        }
    }

    /// What planning reads of each file, table by table.
    pub fn files(&self) -> impl Iterator<Item = &TableFile> {
        self.files.iter().map(|open| &open.read)
    }

    /// What is open of each file elsewhere.
    #[cfg(feature = "remote")]
    pub(crate) fn elsewhere(&self) -> impl Iterator<Item = &dyn RemoteVersion> {
        self.files.iter().filter_map(|open| match &open.from {
            Place::Elsewhere { file, .. } => Some(&**file),
            Place::Here { .. } | Place::Memory(_) => None,
        })
    }

    /// The tables as a job names them.
    pub fn named_objects(&self) -> impl Iterator<Item = NamedObject> + '_ {
        self.named().into_iter().map(|table| table.source())
    }

    fn named(&self) -> Vec<NativeTable<'_>> {
        let tables = self.tables.iter().map(|table| NativeTable {
            name: &table.name,
            files: table.files,
            types: table.types.clone(),
        });
        tables.collect()
    }
}

impl Query {
    /// The hints of its jobs: planned for this host, within its memory.
    fn hints(&self) -> PlannerHints {
        PlannerHints::native(Some(self.limits.memory))
    }

    /// The job whose answer is its rows, at most `row_cap` of them (0: all).
    fn rows_job(&self, row_cap: u32) -> Job {
        json_job(&self.tables.named(), &self.sql, row_cap, self.hints())
    }

    fn request(&self, job: Job, batch_rows: u32) -> PlanRequest {
        PlanRequest {
            max_nodes: self.limits.scans,
            batch_rows,
            job,
            files: self.tables.files().cloned().collect(),
            iceberg: Vec::new(),
            append: None,
            min_bytes_per_node: None,
            hash_reducers: None,
        }
    }

    /// What `run` plans and gives of its files, [`read`] on `executor` until `stop` is set. A
    /// failure is led by the name of the file it is about.
    fn run<T>(
        &self,
        executor: Executor,
        stop: &AtomicBool,
        run: impl FnOnce(&Runner) -> WcolResult<T>,
    ) -> WcolResult<T> {
        let ran = read(&[&self.tables], |files| {
            let sources: Vec<Source> = files.iter().map(|file| file.source()).collect();
            run(&Runner {
                memory: self.limits.memory,
                stop,
                ..Runner::new(&sources, executor)
            })
        });
        ran.map_err(|why| self.tables.naming(why))
    }

    /// Run it on `executor`: the answer as JSON, of at most `row_cap` rows (0: all of them).
    pub fn json(&self, row_cap: u32, executor: Executor) -> WcolResult<JobRun> {
        let request = self.request(self.rows_job(row_cap), BATCH_ROWS);
        self.run(executor, &NEVER, |on| {
            run_job(on, &request, &plan(&request)?)
        })
    }

    /// Run it on `executor`, writing its rows as Parquet to `target`, as `options` say. Once it
    /// is planned `begin` gives the place to write them, one [`Unfinished::begin`] of `target`:
    /// a caller may have to see that nothing is left of it should the process stop.
    pub fn export(
        &self,
        target: &Target,
        options: &Options,
        executor: Executor,
        begin: impl FnOnce() -> WcolResult<Unfinished>,
    ) -> WcolResult<Exported> {
        let job = parquet_job(
            &self.tables.named(),
            &self.sql,
            target,
            options,
            self.hints(),
        );
        let request = self.request(job, export::BATCH_ROWS);
        let whole = self.run(executor, &NEVER, |on| {
            let job = plan(&request)?;
            write_export(on, &request, &job, begin()?)
        })?;
        // Not before the files it read are known not to have changed.
        whole.name()
    }
}

/// What `read` makes of the files of `tables`, which are given as sources here alone, one after
/// another. What was made of a file that was written to since it was opened, answer or failure, is
/// refused, as some of it may be the old file's and some the new one's: the error is of that source.
/// Each read of one that is elsewhere has said so itself, in the same words.
pub fn read<T>(tables: &[&Tables], read: impl FnOnce(&[Lent]) -> WcolResult<T>) -> WcolResult<T> {
    let files = || tables.iter().flat_map(|tables| &tables.files);
    let lent: Vec<Lent> = files().map(OpenFile::lent).collect();
    let made = read(&lent);
    for (at, open) in files().enumerate() {
        if open.is_written_to() {
            let why = WcolError::new(ErrorClass::Retryable, "it changed while a query read it");
            return Err(match u16::try_from(at) {
                Ok(at) => why.of_source(at),
                Err(_) => why,
            });
        }
    }
    made
}

impl OpenFile {
    fn lent(&self) -> Lent<'_> {
        match &self.from {
            Place::Here { file, .. } => Lent::Here(Source::File(file)),
            Place::Elsewhere { file, .. } => Lent::Elsewhere(&**file),
            Place::Memory(table) => Lent::Here(Source::Held(table)),
        }
    }

    /// Whether it was written to since it was opened, as far as this machine knows.
    fn is_written_to(&self) -> bool {
        match &self.from {
            Place::Here { file, version, .. } => {
                let now = file.metadata().and_then(|file| FileVersion::of(&file));
                !now.is_ok_and(|now| now.same_bytes(version))
            }
            Place::Elsewhere { .. } | Place::Memory(_) => false,
        }
    }

    pub fn here(ToOpen { path, uncut }: ToOpen<'_>) -> WcolResult<Self> {
        if is_elsewhere(path) {
            // Without its name, as a URL's query may be a signature.
            let why =
                "files in S3 and at URLs are read only for one who runs WCOL, not by a library";
            return Err(WcolError::new(ErrorClass::Refused, why));
        }
        let failed = |err| path_failed(path, err);
        // Asked first: Unix opens a folder as a file, and Windows says of one that access is denied.
        if path.is_dir() {
            return Err(failed(ErrorKind::IsADirectory.into()));
        }
        let file = File::open(path).map_err(failed)?;
        // Before it is read: a file written to in between is then not current.
        let version = file.metadata().and_then(|file| FileVersion::of(&file));
        let version = version.map_err(failed)?;
        let read = table_file(path, &file).map_err(|why| why.context(path.display()))?;
        Ok(Self {
            read: if uncut { read.uncut() } else { read },
            from: Place::Here {
                path: path.into(),
                file,
                version,
            },
        })
    }
}

/// Why nothing was opened or made at `path`, which the user named: their mistake if `err` is of
/// that name or of what they may do there, and otherwise the system's, as where too many files are
/// open, which may pass.
pub(crate) fn path_failed(path: &Path, err: io::Error) -> WcolError {
    let class = match err.kind() {
        ErrorKind::NotFound
        | ErrorKind::PermissionDenied
        | ErrorKind::ReadOnlyFilesystem
        | ErrorKind::IsADirectory
        | ErrorKind::NotADirectory
        | ErrorKind::InvalidFilename
        | ErrorKind::InvalidInput => ErrorClass::BadInput,
        // A name in bytes that a file system of text, as macOS's is, does not take.
        _ if cfg!(unix) && err.raw_os_error() == Some(libc::EILSEQ) => ErrorClass::BadInput,
        _ => ErrorClass::Retryable,
    };
    WcolError::new(class, err.to_string()).context(path.display())
}

/// The name of a file that is not on this machine, by what its scheme says reads it.
#[cfg_attr(
    not(any(feature = "remote", test)),
    expect(dead_code, reason = "only the `remote` feature opens a file elsewhere")
)]
pub(crate) enum Elsewhere<'a> {
    S3(&'a str),
    Web(&'a str),
}

/// `path` as the name of a file in S3 or at a URL, if it is one, and not of one on this machine.
pub(crate) fn elsewhere(path: &Path) -> Option<Elsewhere<'_>> {
    let name = path.to_str()?;
    let (scheme, _) = name.split_once("://")?;
    let is_any = |of: &[&str]| of.iter().any(|known| scheme.eq_ignore_ascii_case(known));
    if is_any(&["s3", "s3a", "s3n"]) {
        Some(Elsewhere::S3(name))
    } else if is_any(&["https", "http"]) {
        Some(Elsewhere::Web(name))
    } else {
        None
    }
}

/// Whether `path` names a file in S3 or at a URL, and not one on this machine.
pub fn is_elsewhere(path: &Path) -> bool {
    elsewhere(path).is_some()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_scheme_says_what_reads_a_file_that_is_elsewhere() {
        let s3 = ["s3://b/k.parquet", "S3A://b/k.parquet", "s3n://b/k.parquet"];
        for name in s3 {
            let found = elsewhere(Path::new(name));
            assert!(matches!(found, Some(Elsewhere::S3(found)) if found == name));
        }
        for name in ["https://h/k.parquet", "HTTP://h/k.parquet"] {
            let found = elsewhere(Path::new(name));
            assert!(matches!(found, Some(Elsewhere::Web(found)) if found == name));
        }
        // A scheme that nothing reads, and a name that only starts as one does, are files here.
        for name in [
            "ftp://h/k.parquet",
            "http/k.parquet",
            "s3.parquet",
            "/a/b.parquet",
        ] {
            assert!(!is_elsewhere(Path::new(name)), "{name}");
        }
    }
}
