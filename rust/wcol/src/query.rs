//! One SQL query over tables of Parquet or CSV files, or of Arrow's in memory, for the `wcol`
//! command and for a program that has WCOL inside it. The files are on this machine's disk, or, for
//! the command, in S3 or at URLs (`remote`). Its answer is the JSON a caller gets ([`Query::json`]), Parquet files
//! ([`Query::export`]), or its rows as they are made, a batch of typed columns at a time
//! ([`Query::rows`]).

use std::fs::File;
use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, OnceLock};

use wcol_data::catalog::Logical;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_data::{FloatVec, IntVec, OwnedColumn, OwnedData, OwnedWcolBatch, RowBatchWcsIngress};
use wcol_exec::program::result_columns::{Print, ResultColumn};
use wcol_exec::tasks::finalise::json::check_time_of_day;
use wcol_exec::tasks::scan::held::HeldTable;
use wcol_plan::plan::job::{check_table_names, Job, PlannerHints};
use wcol_plan::plan::job_plan::{answer_columns, answer_types, plan_rows, PlanRequest};
use wcol_plan::plan::{ExecutionPlan, ResultType, TableFile};

use crate::arrow_c::ArrowTable;
use crate::export::{self, parquet_job, write_export, Exported, Options, Target, Unfinished};
use crate::file_version::FileVersion;
use crate::native_job::{
    self, default_scans, graph_run, json_job, last_graph, plan, remote_scans, run_job, run_steps,
    table_file, JobRun, NativeTable,
};
use wcol_host::run_native::{run_until_stopped, Executor, RangeRead, Source, Threads, IO_PLACES};

/// Rows of a scan's batches (`plan-dispatch.ts`), but for an export's ([`export::BATCH_ROWS`]).
const BATCH_ROWS: u32 = 32_768;

/// The most rows of a batch [`Query::rows`] gives, and bytes, where its memory allows them: a
/// library that reads batches takes about as long for a small one as for a large one.
const ANSWER_ROWS: usize = 65_536;
const ANSWER_BYTES: u64 = 4 << 20;
/// The most of its memory that all of an answer's batches take, as one part of so many.
const ANSWER_PART: u64 = 8;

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
        file: Box<dyn RangeRead>,
    },
    /// In memory, which nothing writes to while it is held.
    Memory(Arc<dyn HeldTable>),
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
    /// is elsewhere only its server knows, so that is no.
    pub fn current(&self) -> bool {
        self.files.iter().all(|open| match &open.from {
            Place::Here { path, version, .. } => {
                let now = std::fs::metadata(path).and_then(|file| FileVersion::of(&file));
                now.is_ok_and(|now| now == *version)
            }
            Place::Elsewhere { .. } => false,
            Place::Memory(_) => true,
        })
    }

    /// What `read` made of the files, which are given as sources nowhere else: what was read of
    /// one that was written to since it was opened, answer or failure, is refused, as some of it
    /// may be the old file's and some the new one's.
    fn read<T>(&self, read: impl FnOnce(&[Source]) -> WcolResult<T>) -> WcolResult<T> {
        let sources: Vec<Source> = (self.files.iter())
            .map(|open| match &open.from {
                Place::Here { file, .. } => Source::File(file),
                Place::Elsewhere { file, .. } => Source::Remote(&**file),
                Place::Memory(table) => Source::Held(table),
            })
            .collect();
        let made = read(&sources);
        self.check_unwritten().and(made)
    }

    /// Refuse files that were written to since they were opened. Each read of one that is
    /// elsewhere has said so itself, in the same words.
    fn check_unwritten(&self) -> WcolResult<()> {
        self.files.iter().try_for_each(|open| match &open.from {
            Place::Here {
                path,
                file,
                version,
            } => {
                let now = file.metadata().and_then(|file| FileVersion::of(&file));
                if now.is_ok_and(|now| now.same_bytes(version)) {
                    return Ok(());
                }
                let why = "it changed while a query read it";
                Err(WcolError::new(ErrorClass::Retryable, why).context(path.display()))
            }
            Place::Elsewhere { .. } | Place::Memory(_) => Ok(()),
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

    fn any_elsewhere(&self) -> bool {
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
            files: (self.tables.files.iter())
                .map(|open| open.read.clone())
                .collect(),
            iceberg: Vec::new(),
            append: None,
            min_bytes_per_node: None,
            hash_reducers: None,
        }
    }

    /// Run it on `executor`: the answer as JSON, of at most `row_cap` rows (0: all of them).
    pub fn json(&self, row_cap: u32, executor: Executor) -> WcolResult<JobRun> {
        let request = self.request(self.rows_job(row_cap), BATCH_ROWS);
        let naming = |why| self.tables.naming(why);
        let job = plan(&request).map_err(naming)?;
        let memory = Some(self.limits.memory);
        self.tables
            .read(|sources| run_job(sources, &request, &job, executor, memory).map_err(naming))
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
        let naming = |why| self.tables.naming(why);
        let job = plan(&request).map_err(naming)?;
        let to = begin()?;
        let memory = Some(self.limits.memory);
        let whole = self.tables.read(|sources| {
            write_export(sources, &request, &job, executor, memory, to).map_err(naming)
        })?;
        // Not before the files it read are known not to have changed.
        whole.name()
    }

    /// The columns of its answer, planning it but running none of it: `None` where a subquery
    /// runs before the rest can be planned. [`Self::rows`] gives those too.
    pub fn columns(&self) -> WcolResult<Option<Vec<Column>>> {
        let request = self.request(self.rows_job(0), BATCH_ROWS);
        let Some(columns) = answer_columns(&request)? else {
            return Ok(None);
        };
        let types = answer_types(&request, &columns)?;
        Ok(Some(named(&columns, &types)))
    }

    /// Run it on `threads`. `begin` is given the answer's columns, once they are known, and what
    /// it returns each batch of its rows as it is made: in order, from one thread at a time, if
    /// the query orders them, else from several at once. A thread waits while its call does, the
    /// run holding no more than its memory, and it ends early, with an error, once `stop` is set
    /// or a call fails.
    pub fn rows<To: Fn(Batch) -> WcolResult<()> + Sync>(
        &self,
        threads: Threads,
        stop: &AtomicBool,
        begin: impl FnOnce(Vec<Column>) -> WcolResult<To>,
    ) -> WcolResult<()> {
        let request = self.request(self.rows_job(0), BATCH_ROWS);
        let memory = self.limits.memory;
        let naming = |why| self.tables.naming(why);
        let next = |steps: &[&[u8]]| plan_rows(&request, steps).map_err(naming);
        let job = next(&[])?;
        self.tables.read(|files| {
            let steps = run_steps(&job, next, |exec, tables| {
                let outs = tables.outs(exec)?;
                let sources: Vec<Source> = files.iter().copied().chain(tables.sources()).collect();
                let run = run_until_stopped(exec, &sources, threads, memory, stop, outs);
                graph_run(exec, run.map_err(|why| naming(why.into()))?)
            })?;
            let last = last_graph(steps.last.as_ref().unwrap_or(&job))?;
            let types = answer_types(&request, &last.columns)?;
            let batch_bytes = answer_batch_bytes(memory, sinks(&last.exec));
            let answer = Reader {
                batch_bytes: batch_bytes as usize,
                to: begin(named(&last.columns, &types))?,
                ids: last.columns.iter().map(|column| column.column).collect(),
                types: (types.into_iter().zip(&last.columns))
                    .map(|(ty, column)| (ty, column.print))
                    .collect(),
                failed: OnceLock::new(),
            };
            let rows = || Rows {
                frames: RowBatchWcsIngress::new(),
                filling: None,
                answer: &answer,
            };
            let ran = match &last.exec {
                ExecutionPlan::Footer(frames) => {
                    let mut rows = rows();
                    rows.take(frames).and_then(|()| rows.hand_over())
                }
                graph => {
                    let sources: Vec<Source> = files
                        .iter()
                        .copied()
                        .chain(steps.tables.sources())
                        .collect();
                    let memory = memory - 2 * batch_bytes * sinks(graph);
                    run_until_stopped(graph, &sources, threads, memory, stop, |_| rows())
                        .map(drop)
                        .map_err(|why| naming(why.into()))
                }
            };
            // Why it took no more, which the run's own error says only in words.
            answer.failed.into_inner().map_or(ran, Err)
        })
    }
}

impl OpenFile {
    pub fn here(ToOpen { path, uncut }: ToOpen<'_>) -> WcolResult<Self> {
        if is_elsewhere(path) {
            // Without its name, as a URL's query may be a signature.
            let why = "only the `wcol` command reads files in S3 and at URLs";
            return Err(WcolError::new(ErrorClass::Refused, why));
        }
        let failed = |err| path_failed(path, err);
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
pub(crate) fn is_elsewhere(path: &Path) -> bool {
    elsewhere(path).is_some()
}

/// `columns`, each with its type.
fn named(columns: &[ResultColumn], types: &[ResultType]) -> Vec<Column> {
    let named = |(column, ty): (&ResultColumn, &ResultType)| Column {
        name: column.name.clone(),
        ty: *ty,
    };
    columns.iter().zip(types).map(named).collect()
}

/// How many of `exec`'s tasks send their rows to its caller: those no other reads.
fn sinks(exec: &ExecutionPlan) -> u64 {
    match exec {
        ExecutionPlan::Footer(_) => 1,
        ExecutionPlan::Graph { tasks, edges, .. } => native_job::sinks(tasks, edges).count() as u64,
    }
}

/// The most bytes of a batch, of an answer in `memory` that `sinks` make: each has one it fills
/// and one that waits for the reader, within [`ANSWER_PART`] of the memory.
fn answer_batch_bytes(memory: u64, sinks: u64) -> u64 {
    ANSWER_BYTES.min(memory / (ANSWER_PART * 2 * sinks.max(1)))
}

/// Where a graph's sinks' rows go.
struct Reader<To> {
    /// The most bytes of a batch, unless one frame has more.
    batch_bytes: usize,
    to: To,
    /// The answer's columns, by the ids their rows carry. One may be there twice.
    ids: Vec<u32>,
    /// The type of each, and how its plan prints it.
    types: Vec<(ResultType, Print)>,
    /// Why it first took no more, which the run's own error says only in words.
    failed: OnceLock<WcolError>,
}

/// Where a sink writes its row frames, which fill one batch after another.
struct Rows<'a, To> {
    frames: RowBatchWcsIngress,
    filling: Option<OwnedWcolBatch>,
    answer: &'a Reader<To>,
}

impl<To: Fn(Batch) -> WcolResult<()>> Rows<'_, To> {
    fn take(&mut self, frames: &[u8]) -> WcolResult<()> {
        self.frames.feed(frames)?;
        for frame in self.frames.take_batches() {
            let fits = |filling: &OwnedWcolBatch| {
                filling.row_count() + frame.row_count() <= ANSWER_ROWS
                    && filling.plain_bytes() + frame.plain_bytes() <= self.answer.batch_bytes
            };
            if !self.filling.as_ref().is_some_and(fits) {
                self.hand_over()?;
            }
            let filling = match &mut self.filling {
                Some(filling) => filling,
                None => {
                    let row = (frame.plain_bytes() / frame.row_count().max(1)).max(1);
                    let rows = ANSWER_ROWS.min(self.answer.batch_bytes / row);
                    self.filling.insert(frame.with_room(rows)?)
                }
            };
            filling.append(&frame)?;
        }
        Ok(())
    }

    /// Give the reader the batch that was filling, if it has rows.
    fn hand_over(&mut self) -> WcolResult<()> {
        let Reader { to, ids, types, .. } = self.answer;
        let Some(mut batch) = self.filling.take().filter(|batch| batch.row_count() > 0) else {
            return Ok(());
        };
        batch.shrink();
        let Batch { rows, columns } = in_order(batch, ids)?;
        let columns = (columns.into_iter().zip(types))
            .map(|(column, (ty, print))| typed(column, *ty, *print))
            .collect::<WcolResult<_>>()?;
        to(Batch { rows, columns })
    }

    /// Keep why it took no more, if it is the first to: the run's own error says it in words.
    fn told(&self, done: WcolResult<()>) -> io::Result<()> {
        done.map_err(|why| {
            // Only the first is kept.
            let _ = self.answer.failed.set(why.clone());
            io::Error::other(why)
        })
    }
}

impl<To: Fn(Batch) -> WcolResult<()>> io::Write for Rows<'_, To> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let taken = self.take(bytes);
        self.told(taken).map(|()| bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        let handed = self.hand_over();
        self.told(handed)
    }
}

/// `column`, which its plan prints as `print`, held as `ty` is. A subquery without a row is a
/// NULL of no type to the plan, which holds an integer beside it as one.
fn typed(column: OwnedColumn, ty: ResultType, print: Print) -> WcolResult<OwnedColumn> {
    let past = || WcolError::new(ErrorClass::Refused, PAST);
    let data = match (&column.data, ty) {
        (OwnedData::I64(values), ResultType::Float64) => {
            let values = values.view().iter().map(|value| value as f64);
            OwnedData::F64(FloatVec::F64(values.collect()))
        }
        (OwnedData::I64(values), ResultType::Decimal { scale, .. }) if print == Print::Plain => {
            let units = 10i64.checked_pow(scale.into()).ok_or_else(past)?;
            let scaled = |(value, valid): (i64, &u8)| match valid {
                0 => Ok(0),
                _ => value.checked_mul(units).ok_or_else(past),
            };
            let values = values.view().iter().zip(&column.nulls).map(scaled);
            OwnedData::I64(IntVec::I64(values.collect::<WcolResult<_>>()?))
        }
        (OwnedData::F64(_), ResultType::Decimal { .. }) if has_value(&column.nulls) => {
            return Err(past())
        }
        _ => {
            check(&column, ty, print)?;
            return Ok(column);
        }
    };
    Ok(OwnedColumn { data, ..column })
}

/// Why a DECIMAL that JSON prints as the double nearest it is no typed value.
const PAST: &str = "a DECIMAL past 64 bits as a typed value: write CAST(x AS DOUBLE)";

/// Whether a presence vector marks a row that is not NULL.
fn has_value(nulls: &[u8]) -> bool {
    nulls.iter().any(|valid| *valid != 0)
}

/// Refuse the values of a column of `ty`, printed as `print`, that no reader should have to: a
/// time outside the day, as the JSON does, and, of a type that is not what the plan prints, any
/// but NULL.
fn check(column: &OwnedColumn, ty: ResultType, print: Print) -> WcolResult<()> {
    if ty.print() != print && has_value(&column.nulls) {
        return Err(format!("a column of {ty:?} has values that print as {print:?}").into());
    }
    let (ResultType::Time { unit, .. }, OwnedData::I64(values)) = (ty, &column.data) else {
        return Ok(());
    };
    (values.view().iter().zip(&column.nulls))
        .filter(|(_, valid)| **valid != 0)
        .try_for_each(|(value, _)| check_time_of_day(value, unit))
}

/// `batch`'s columns in the order of `ids`.
fn in_order(batch: OwnedWcolBatch, ids: &[u32]) -> WcolResult<Batch> {
    let rows = batch.row_count();
    let mut held = batch.into_columns();
    let columns = ids.iter().enumerate().map(|(at, id)| {
        let found = held.iter().position(|column| column.column == *id);
        let found = found.ok_or_else(|| format!("the rows have no column {id}"))?;
        Ok(match ids[at + 1..].contains(id) {
            true => held[found].clone(),
            false => held.swap_remove(found),
        })
    });
    Ok(Batch {
        rows,
        columns: columns.collect::<WcolResult<_>>()?,
    })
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
