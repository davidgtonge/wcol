//! One SQL query over tables of Parquet or CSV files, or of Arrow's in memory, for the `wcol`
//! command and for a program that has WCOL inside it. The files are on this machine's disk, or, for
//! the command, in S3 or at URLs (`remote`). Its answer is its rows, a batch of typed columns at a
//! time, which a program takes ([`Query::answer`]) or is given as they are made ([`Query::rows`]);
//! the same through Arrow's C interface ([`Query::arrow_stream`]); or Parquet files
//! ([`Query::export`]).

mod rows;

use std::num::NonZeroU32;
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use wcol_data::catalog::Logical;
use wcol_data::error::{ErrorClass, TooLarge, WcolError, WcolResult};
use wcol_data::OwnedColumn;
#[cfg(feature = "iceberg")]
use wcol_parquet::footer_plan::Plan;
use wcol_plan::plan::iceberg_table::IcebergTable;
use wcol_plan::plan::job::{
    check_table_names, Dialect, IcebergName, Job, JobTime, NamedObject, Params, PlannerHints,
    TableLocation,
};
use wcol_plan::plan::job_plan::{answer_types, table_statistics, JobPlan, PlanRequest};
use wcol_plan::plan::physical_plan::ParquetMetadataCatalog;
use wcol_plan::plan::{ExecutionPlan, ResultType, TableFile};

use crate::arrow_c::ArrowTable;
use crate::delta::DeltaFolder;
use crate::export::{self, parquet_job, write_export, Exported, Progress, Target, Unfinished};
use crate::file_version::FileVersion;
use crate::native_job::{
    clock, default_scans, json_job, plan, remote_scans, run_job_within, Ahead, JobRun, NativeTable,
    Runner, LOCAL_GRAPH_ROWS, NEVER,
};
#[doc(hidden)]
pub use crate::open_file::{check_written_here, is_elsewhere, Lent, RemoteVersion};
use crate::open_file::{OpenFile, Place, ToOpen};
use wcol_host::run_native::{Executor, RangeRead, Source, Threads, IO_PLACES};

pub use rows::Planned;

/// Rows of a scan's batches (`plan-dispatch.ts`), but for an export's ([`export::BATCH_ROWS`]).
#[doc(hidden)]
pub const BATCH_ROWS: u32 = 32_768;

/// The most threads that read files elsewhere, each of which waits for a server and not for this
/// machine's disk: as many as a run has places for reads.
pub(crate) const REMOTE_READS: usize = IO_PLACES;

/// A table a query reads.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct Table {
    /// Its name in the SQL.
    pub name: String,
    /// Its files, in order, of one schema. With the feature `delta`, the folder of a Delta table
    /// alone stands for the files of its newest version.
    pub files: Vec<PathBuf>,
    /// What columns hold that the files do not say, or their samples say wrong, by name:
    /// [`Logical::Date`], [`Logical::String`], or a [`Logical::Timestamp`] in seconds and not in UTC.
    pub types: Vec<(String, Logical)>,
    /// Whether a CSV file of it is read as one split, on one thread: for one whose quoted text
    /// looks like rows.
    pub uncut: bool,
}

impl Table {
    /// The table `name` of `files`, whose columns are what the files say.
    pub fn new(name: impl Into<String>, files: Vec<PathBuf>) -> Self {
        Self {
            name: name.into(),
            files,
            types: Vec::new(),
            uncut: false,
        }
    }
}

/// How much of the machine a query's graphs take.
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub struct Limits {
    /// The most scans a graph has ([`Tables::scans`]).
    pub scans: u32,
    /// Bytes each graph runs within.
    pub memory: u64,
}

impl Limits {
    /// At most `scans` scans a graph, each graph within `memory` bytes.
    pub const fn new(scans: u32, memory: u64) -> Self {
        Self { scans, memory }
    }
}

/// Tables of files, open and what planning needs of them read, and tables in memory, for any
/// number of queries.
pub struct Tables {
    /// Shared with the tables of single queries over them ([`Tables::joined`]).
    tables: Vec<Arc<Named>>,
    through: Option<Arc<dyn Through>>,
}

/// What reads those of a query's files that are elsewhere, in place of the files themselves, and
/// reads ahead of its scans. It is one query's own.
#[doc(hidden)]
pub trait Through: Ahead + Send {
    /// What reads the file at `source` among the query's, if it is elsewhere.
    fn file(&self, source: usize) -> Option<&dyn RangeRead>;
}

/// A table as a job names it.
struct Named {
    name: String,
    /// Its files, in order, a table in memory as one.
    files: Vec<OpenFile>,
    types: Vec<(String, Logical)>,
    /// Of files of Parquet, what planning would else derive from their footers for each query.
    statistics: Option<Arc<ParquetMetadataCatalog>>,
    /// Of a Delta table, the file whose being there says that it has a newer version than this.
    newer: Option<PathBuf>,
    /// Of an Iceberg table, its name in its catalog, and its metadata as planning takes it.
    iceberg: Option<(IcebergName, Arc<IcebergTable>)>,
}

/// A query. It may run more than once. Each run ends with an error if one of its files was written
/// to since it was opened ([`ErrorClass::Retryable`]).
#[non_exhaustive]
pub struct Query {
    /// The tables it may name.
    pub tables: Arc<Tables>,
    /// Its text.
    pub sql: String,
    /// What each run keeps to.
    pub limits: Limits,
    /// What its text's `?`, `$1` and `$name` stand for, each a value and never SQL: `None` of a
    /// program that takes none, for which they are refused. WCOL's packages set it.
    #[doc(hidden)]
    pub params: Option<Params>,
    #[doc(hidden)]
    pub reading: Reading,
}

/// How a query's text is read: as DuckDB's SQL, of tables in no schema, at the time it is planned.
#[doc(hidden)]
#[derive(Clone, Debug, Default)]
pub struct Reading {
    pub dialect: Dialect,
    /// The catalog and schema that its tables are all in, or empty.
    pub home: Vec<String>,
    /// What it reads the clock as, if that is not for its planning to say. Files of an Iceberg table
    /// are picked for it by what it reads the clock as, and at another time it may want others.
    pub now: Option<JobTime>,
}

/// A query whose answer is JSON, with its first graph planned.
#[doc(hidden)]
pub struct PlannedJson<'q> {
    query: &'q Query,
    request: PlanRequest,
    first: JobPlan,
}

impl PlannedJson<'_> {
    /// The graph it begins with: its last too, unless another is planned from what this one gives.
    pub fn first_graph(&self) -> &ExecutionPlan {
        self.first.exec()
    }

    /// Run it on `executor` until `stop` is set, its answer of at most `most` bytes. A failure says
    /// which file it is about by its place alone ([`WcolError::source_index`]).
    pub fn run(
        &self,
        most: u64,
        executor: Executor,
        stop: &AtomicBool,
    ) -> WcolResult<Result<JobRun, TooLarge>> {
        let ran = self.query.run_unnamed(executor, stop, |on| {
            let on = Runner {
                answer: most,
                ..*on
            };
            run_job_within(&on, &self.request, &self.first)
        })?;
        Ok(ran.and_then(|ran| match ran.json.len() as u64 <= most {
            true => Ok(ran),
            false => Err(TooLarge(most)),
        }))
    }

    /// The types of the columns that `ran`, a run of it, gave.
    pub fn types(&self, ran: &JobRun) -> WcolResult<Vec<ResultType>> {
        answer_types(&self.request, &ran.columns)
    }
}

impl Query {
    /// `sql` over `tables`, within `limits`.
    pub fn new(tables: Arc<Tables>, sql: impl Into<String>, limits: Limits) -> Self {
        Self {
            tables,
            sql: sql.into(),
            limits,
            params: None,
            reading: Reading::default(),
        }
    }
}

/// A column of an answer. Its type never depends on the rows ([`ResultType`]).
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Column {
    /// Its name in the query, or the one SQL gives it.
    pub name: String,
    /// What its values mean.
    pub ty: ResultType,
}

impl Column {
    /// The column `name`, of values of `ty`.
    pub fn new(name: impl Into<String>, ty: ResultType) -> Self {
        Self {
            name: name.into(),
            ty,
        }
    }
}

/// Rows of an answer, by value: one vector of values for each of its [`Column`]s, in their
/// order, none of them a dictionary's. A column whose rows here are all NULL may come as
/// integers, whatever its type.
#[derive(Debug)]
#[non_exhaustive]
pub struct Batch {
    /// How many rows there are.
    pub rows: usize,
    /// Their values, a column after the other.
    pub columns: Vec<OwnedColumn>,
}

impl Batch {
    /// `rows` rows, each of `columns` with a value or a NULL for every one.
    pub fn new(rows: usize, columns: Vec<OwnedColumn>) -> Self {
        Self { rows, columns }
    }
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
        mut tables: Vec<Table>,
        open: impl FnOnce(&mut dyn Iterator<Item = ToOpen<'_>>) -> WcolResult<Vec<OpenFile>>,
    ) -> WcolResult<Self> {
        check_table_names(tables.iter().map(|table| table.name.as_str()))?;
        let found = tables.iter_mut().map(DeltaFolder::find);
        let deltas: Vec<Option<DeltaFolder>> = found.collect::<WcolResult<_>>()?;
        let mut files = open(&mut tables.iter().flat_map(|table| {
            let uncut = table.uncut;
            (table.files.iter()).map(move |path| ToOpen { path, uncut })
        }))?
        .into_iter();
        let named = |(table, delta): (Table, Option<DeltaFolder>)| {
            let mut files: Vec<OpenFile> = files.by_ref().take(table.files.len()).collect();
            if let Some(delta) = &delta {
                files = delta.data_files(files)?;
            }
            let read: Vec<TableFile> = files.iter().map(|open| open.read.clone()).collect();
            Ok(Arc::new(Named {
                statistics: table_statistics(&table.name, &read),
                files,
                name: table.name,
                types: table.types,
                newer: delta.map(|delta| delta.next_commit()),
                iceberg: None,
            }))
        };
        let tables = tables.into_iter().zip(deltas).map(named);
        Ok(Self {
            tables: tables.collect::<WcolResult<_>>()?,
            through: None,
        })
    }

    /// The Iceberg table `name`, which its catalog has as `of`: its metadata and its data files, as
    /// they were found for one query, each with its footer.
    #[cfg(feature = "iceberg")]
    #[doc(hidden)]
    pub fn of_iceberg(
        name: String,
        of: IcebergName,
        table: IcebergTable,
        files: impl Iterator<Item = (Arc<dyn RemoteVersion>, Arc<Plan>)>,
    ) -> Self {
        let files = files.map(|(file, footer)| OpenFile {
            read: TableFile::Parquet(footer),
            from: Place::Elsewhere(file),
        });
        Self {
            tables: vec![Arc::new(Named {
                name,
                files: files.collect(),
                types: Vec::new(),
                // A footer counts the rows that the table deleted, too.
                statistics: None,
                newer: None,
                iceberg: Some((of, Arc::new(table))),
            })],
            through: None,
        }
    }

    /// The tables of all `parts`, for a query over them.
    #[doc(hidden)]
    pub fn joined(parts: &[Arc<Self>]) -> WcolResult<Self> {
        let tables = parts.iter().flat_map(|part| part.tables.iter().cloned());
        let tables: Vec<Arc<Named>> = tables.collect();
        check_table_names(tables.iter().map(|table| table.name.as_str()))?;
        Ok(Self {
            tables,
            through: None,
        })
    }

    /// These, for the one query whose files elsewhere are read `through` that.
    #[doc(hidden)]
    pub fn read_through(self, through: Arc<dyn Through>) -> Self {
        Self {
            through: Some(through),
            ..self
        }
    }

    /// These and `table`, as `name`: an Arrow table, whose columns queries read where they lie.
    /// What it holds is not of a query's memory.
    pub fn with_arrow(mut self, name: impl Into<String>, table: ArrowTable) -> WcolResult<Self> {
        let (file, held) = table.into_parts();
        self.tables.push(Arc::new(Named {
            name: name.into(),
            files: vec![OpenFile {
                read: TableFile::Held(Arc::new(file)),
                from: Place::Memory(Arc::new(held)),
            }],
            types: Vec::new(),
            statistics: None,
            newer: None,
            iceberg: None,
        }));
        check_table_names(self.tables.iter().map(|table| table.name.as_str()))?;
        Ok(self)
    }

    /// The tables' files, table by table: a job's sources, in their order.
    fn open_files(&self) -> impl Iterator<Item = &OpenFile> {
        self.tables.iter().flat_map(|table| &table.files)
    }

    /// Whether each file is still the one its path names, with nothing written to it, and no Delta
    /// table has a newer version. Of a file that is elsewhere only its server knows, so that is no
    /// (`remote::Stores::is_current` asks).
    pub fn current(&self) -> bool {
        !self.any_elsewhere() && self.current_here()
    }

    /// [`Self::current`], of the files on this machine alone.
    pub(crate) fn current_here(&self) -> bool {
        let mut newer = self.tables.iter().filter_map(|table| table.newer.as_ref());
        // One that cannot be asked for may be there.
        let newest = newer.all(|commit| matches!(commit.try_exists(), Ok(false)));
        newest
            && self.open_files().all(|open| match &open.from {
                Place::Here { path, version, .. } => {
                    let now = std::fs::metadata(path).and_then(|file| FileVersion::of(&file));
                    now.is_ok_and(|now| now == *version)
                }
                Place::Elsewhere(_) | Place::Memory(_) => true,
            })
    }

    /// `why` a query of these failed, led by the name of the file it is about, if it is about one:
    /// the tables a job's steps wrote come after these, and have none.
    fn naming(&self, why: WcolError) -> WcolError {
        let source = why.source_index().map(usize::from);
        match source
            .and_then(|at| self.open_files().nth(at))
            .map(|open| &open.from)
        {
            Some(Place::Here { path, .. }) => why.context(path.display()),
            Some(Place::Elsewhere(file)) => why.context(file.name()),
            Some(Place::Memory(_)) | None => why,
        }
    }

    /// Each file, if it is not on this machine, table by table.
    #[doc(hidden)]
    pub fn elsewhere(&self) -> impl Iterator<Item = Option<&Arc<dyn RemoteVersion>>> {
        self.open_files().map(|open| match &open.from {
            Place::Elsewhere(file) => Some(file),
            Place::Here { .. } | Place::Memory(_) => None,
        })
    }

    #[doc(hidden)]
    pub fn any_elsewhere(&self) -> bool {
        self.elsewhere().any(|file| file.is_some())
    }

    /// What a query of them has left of `memory` bytes, beside what is kept there of files elsewhere.
    #[doc(hidden)]
    pub fn memory_beside(&self, memory: u64) -> u64 {
        let held = self.elsewhere().flatten().map(|file| file.held_bytes());
        memory.saturating_sub(held.sum())
    }

    /// The scans of a query on `workers` within `memory` bytes, if it is not told: more if a file is
    /// in S3 or at a URL.
    pub fn scans(&self, workers: usize, memory: u64) -> u32 {
        match self.any_elsewhere() {
            true => remote_scans(workers, memory),
            false => default_scans(workers),
        }
    }

    /// The threads of a query on `workers`: more to read with if a file is in S3 or at a URL.
    pub fn threads(&self, workers: usize) -> Threads {
        let mut threads = Threads::new(workers);
        if self.any_elsewhere() {
            threads.io = REMOTE_READS;
        }
        threads
    }

    /// What planning reads of each file, table by table.
    #[doc(hidden)]
    pub fn files(&self) -> impl Iterator<Item = &TableFile> {
        self.open_files().map(|open| &open.read)
    }

    /// What planning keeps of each table's files ([`table_statistics`]), table by table.
    #[doc(hidden)]
    pub fn statistics(&self) -> impl Iterator<Item = Option<Arc<ParquetMetadataCatalog>>> + '_ {
        self.tables.iter().map(|table| table.statistics.clone())
    }

    /// The tables as a job names them.
    #[doc(hidden)]
    pub fn named_objects(&self) -> impl Iterator<Item = NamedObject> + '_ {
        self.named().into_iter().map(|table| table.source())
    }

    fn named(&self) -> Vec<NativeTable<'_>> {
        let location = |table: &Named| match &table.iceberg {
            Some((of, _)) => TableLocation::Iceberg(of.clone()),
            None => TableLocation::Host {
                files: table.files.len(),
            },
        };
        let tables = self.tables.iter().map(|table| NativeTable {
            name: &table.name,
            location: location(table),
            types: table.types.clone(),
        });
        tables.collect()
    }

    /// What reads `open`, the file at `at` of theirs.
    fn source<'a>(&'a self, at: usize, open: &'a OpenFile) -> WcolResult<Source<'a>> {
        match (&self.through, &open.from) {
            (Some(through), Place::Elsewhere(_)) => {
                let none = || WcolError::new(ErrorClass::Bug, "nothing reads a query's file");
                through.file(at).map(Source::Remote).ok_or_else(none)
            }
            _ => Ok(open.source()),
        }
    }

    /// What `read` makes of their files, which are given as sources here alone. What was made of a
    /// file that was written to since it was opened, answer or failure, is refused, as some of it
    /// may be the old file's and some the new one's: the error is of that source. Each read of one
    /// that is elsewhere has said so itself, in the same words.
    fn read<T>(&self, read: impl FnOnce(&[Source]) -> WcolResult<T>) -> WcolResult<T> {
        let files = || self.open_files().enumerate();
        let sources = files().map(|(at, open)| self.source(at, open));
        let made = read(&sources.collect::<WcolResult<Vec<_>>>()?);
        for (at, open) in files() {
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
}

impl Query {
    /// The hints of its jobs: planned for this host, to run on `workers` within its memory.
    fn hints(&self, workers: usize) -> PlannerHints {
        PlannerHints {
            graph_rows: (!self.tables.any_elsewhere()).then_some(LOCAL_GRAPH_ROWS),
            threads: u32::try_from(workers).ok(),
            ..PlannerHints::native(Some(self.memory()))
        }
    }

    /// What each of its graphs runs within.
    fn memory(&self) -> u64 {
        self.tables.memory_beside(self.limits.memory)
    }

    /// The job whose answer is its rows, at most `row_cap` of them (0: all), to run on `workers`.
    fn rows_job(&self, row_cap: u32, workers: usize) -> Job {
        json_job(
            &self.tables.named(),
            &self.sql,
            row_cap,
            self.hints(workers),
        )
    }

    /// `job` as it is asked for now: each run is of its own time, unless the query has one.
    fn request(&self, job: Job, batch_rows: u32) -> PlanRequest {
        let Reading { dialect, home, now } = self.reading.clone();
        let job = Job {
            dialect,
            home,
            now: now.or_else(clock),
            params: self.params.clone(),
            ..job
        };
        let tables = || self.tables.tables.iter();
        let iceberg = tables().filter_map(|table| table.iceberg.as_ref());
        PlanRequest {
            max_nodes: self.limits.scans,
            batch_rows,
            job,
            files: self.tables.files().cloned().collect(),
            statistics: tables().map(|table| table.statistics.clone()).collect(),
            iceberg: iceberg.map(|(_, table)| Arc::clone(table)).collect(),
            append: None,
            min_bytes_per_node: None,
            hash_reducers: None,
        }
    }

    /// What `run` plans and gives of its files, read on `executor` until `stop` is set. A
    /// failure is led by the name of the file it is about.
    fn run<T>(
        &self,
        executor: Executor,
        stop: &AtomicBool,
        run: impl FnOnce(&Runner) -> WcolResult<T>,
    ) -> WcolResult<T> {
        let ran = self.run_unnamed(executor, stop, run);
        ran.map_err(|why| self.tables.naming(why))
    }

    /// [`Self::run`], but a failure says which file it is about by its place alone.
    fn run_unnamed<T>(
        &self,
        executor: Executor,
        stop: &AtomicBool,
        run: impl FnOnce(&Runner) -> WcolResult<T>,
    ) -> WcolResult<T> {
        let through = self.tables.through.as_deref();
        self.tables.read(|sources| {
            run(&Runner {
                memory: self.memory(),
                stop,
                ahead: through.map(|through| through as &dyn Ahead),
                ..Runner::new(sources, executor)
            })
        })
    }

    /// Plan it, to answer in JSON with at most `row_cap` rows (0: all of them), on `workers`, but run
    /// none of it.
    #[doc(hidden)]
    pub fn plan_json(&self, row_cap: u32, workers: usize) -> WcolResult<PlannedJson<'_>> {
        let request = self.request(self.rows_job(row_cap, workers), BATCH_ROWS);
        let first = plan(&request)?;
        Ok(PlannedJson {
            query: self,
            request,
            first,
        })
    }

    /// Run it on `executor`: the answer as JSON, of at most `row_cap` rows (0: all of them). For
    /// the `wcol` command, which prints it: programs take rows ([`Query::answer`]).
    #[doc(hidden)]
    pub fn json(&self, row_cap: u32, executor: Executor) -> WcolResult<JobRun> {
        let named = |why| self.tables.naming(why);
        let planned = self.plan_json(row_cap, executor.workers()).map_err(named)?;
        let ran = planned.run(u64::MAX, executor, &NEVER).map_err(named)?;
        Ok(ran?)
    }

    /// Run it on `threads` until `stop` is set, writing its rows as Parquet to `target`, in row
    /// groups of at most `row_group_rows`, or as large as DuckDB's.
    pub fn export(
        &self,
        target: Target,
        row_group_rows: Option<NonZeroU32>,
        threads: Threads,
        stop: &AtomicBool,
    ) -> WcolResult<Exported> {
        let begin = |target| Unfinished::begin(target, &Progress::default());
        self.export_from(target, row_group_rows, threads.into(), stop, begin)
    }

    /// [`Self::export`] on `executor`. Once it is planned `begin` is given `target`, and gives the
    /// place to write its rows ([`Unfinished::begin`]): the `wcol` command has to see that nothing is
    /// left of it should the process stop.
    #[doc(hidden)]
    pub fn export_from(
        &self,
        target: Target,
        row_group_rows: Option<NonZeroU32>,
        executor: Executor,
        stop: &AtomicBool,
        begin: impl FnOnce(Target) -> WcolResult<Unfinished>,
    ) -> WcolResult<Exported> {
        let job = parquet_job(
            &self.tables.named(),
            &self.sql,
            &target,
            row_group_rows,
            self.hints(executor.workers()),
        );
        let request = self.request(job, export::BATCH_ROWS);
        let whole = self.run(executor, stop, |on| {
            let job = plan(&request)?;
            write_export(on, &request, &job, begin(target)?)
        })?;
        // Not before the files it read are known not to have changed.
        whole.name()
    }
}

/// What `read` makes of the files of `tables`, which are given as sources here alone, one after
/// another. What was made of a file that was written to since it was opened, answer or failure, is
/// refused, as some of it may be the old file's and some the new one's: the error is of that source.
/// Each read of one that is elsewhere has said so itself, in the same words.
#[doc(hidden)]
pub fn read<T>(tables: &[&Tables], read: impl FnOnce(&[Lent]) -> WcolResult<T>) -> WcolResult<T> {
    let files = || tables.iter().flat_map(|tables| tables.open_files());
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
