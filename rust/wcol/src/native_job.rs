//! A job of rows on the native host (`docs/native-host.md` stage 3): its hints ask for a native
//! plan, so edges between slots move between threads; its graphs run through `run_native`, each
//! step's before the next is planned from its rows or the table it wrote ([`StepTables`]); and
//! its answer is the JSON a caller gets. The bench and the `wcol` command share it. A job
//! whose answer is Parquet files runs its steps here too, and its last graph in
//! [`export`](crate::export).

use std::fs::File;
use std::io::{self, Write};
use std::ops::Range;
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;

use compact_parquet_thrift::parquet::scan_footer;
use wcol_data::catalog::Logical;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_exec::program::result_columns::ResultColumn;
use wcol_exec::tasks::finalise::json::rows_json;
use wcol_exec::transport::ports::MAX_STREAM_INPUT_PORTS;
use wcol_parquet::footer::metadata_range;
use wcol_parquet::{plan_footer, Plan};
#[cfg(feature = "csv")]
use wcol_plan::plan::csv::CsvFile;
use wcol_plan::plan::execution_graph::result_json;
use wcol_plan::plan::execution_graph::{ExecutionEdge, RootOutputKind};
use wcol_plan::plan::job::{
    Dialect, Job, JobRequest, NamedObject, ObjectLocation, PlannerHints, TableLocation,
};
use wcol_plan::plan::job_plan::{plan_next, JobPlan, PlanRequest};
use wcol_plan::plan::{ExecutionPlan, ExecutionTask, TableFile, TaskProgram};

use wcol_host::file_at::{read_exact_at, storage_failed, temp_file, write_next};
use wcol_host::run_native::{
    run_native, run_until_stopped, Executor, NativeRun, SinkOutput, Source, Threads,
};

/// One graph's run: each task's kind, in plan order, beside what `run_native` measured. A JSON
/// job's root writes into memory, as its answer is decoded whole; a table step's tasks write
/// their files.
pub struct GraphRun {
    pub kinds: Vec<&'static str>,
    pub run: NativeRun<Out>,
}

impl GraphRun {
    /// The rows the graph's one sink, its root, printed.
    fn root(&self) -> WcolResult<&[u8]> {
        match self.run.sinks.as_slice() {
            [SinkOutput {
                out: Out::Rows { rows, .. },
                ..
            }] => Ok(rows),
            sinks => Err(format!("{} sinks where the root's rows are one", sinks.len()).into()),
        }
    }
}

/// Where a sink writes: rows into memory, `most` bytes of them, for the host to read, or a table
/// step's Parquet into its file.
pub enum Out {
    Rows { rows: Vec<u8>, most: u64 },
    Table(File),
}

impl Write for Out {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            Self::Rows { rows, most } => {
                if (rows.len() + buf.len()) as u64 > *most {
                    return Err(io::Error::other(too_large(*most)));
                }
                rows.write(buf)
            }
            Self::Table(file) => write_next(file, buf).map(|()| buf.len()),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Rows { .. } => Ok(()),
            Self::Table(file) => file.flush(),
        }
    }
}

/// The tables a job's steps wrote, one temporary file for each object, in the order written:
/// the job's graphs read them after its own sources. They go when the job ends ([`temp_file`]).
#[derive(Default)]
pub struct StepTables {
    files: Vec<File>,
}

impl StepTables {
    /// The tables' files as sources, after the job's own.
    pub(crate) fn sources(&self) -> impl Iterator<Item = Source<'_>> {
        self.files.iter().map(Source::File)
    }

    /// Where each sink of `exec` writes, by task id: for a table step a new file each, kept
    /// here, else memory, up to `most` bytes.
    pub(crate) fn outs(
        &mut self,
        exec: &ExecutionPlan,
        most: u64,
    ) -> WcolResult<impl FnMut(u32) -> Out> {
        let mut files = Vec::new();
        if writes_table(exec) {
            let ExecutionPlan::Graph { tasks, edges, .. } = exec else {
                unreachable!("a table step is a graph");
            };
            for task in sinks(tasks, edges) {
                let failed = |err| storage_failed("a step's file", err);
                let file = temp_file().map_err(failed)?;
                files.push((task, file.try_clone().map_err(failed)?));
                self.files.push(file);
            }
        }
        Ok(
            move |task| match files.iter().position(|(id, _)| *id == task) {
                Some(at) => Out::Table(files.swap_remove(at).1),
                None => Out::Rows {
                    rows: Vec::new(),
                    most,
                },
            },
        )
    }

    /// The files from `from` on, as the planner reads a table step's: their count, then each
    /// one's size and footer.
    fn footers(&self, from: usize) -> WcolResult<Vec<u8>> {
        let files = &self.files[from..];
        let mut out = (files.len() as u32).to_le_bytes().to_vec();
        for file in files {
            let (size, footer) = footer_bytes(file)?;
            out.extend(size.to_le_bytes());
            out.extend((footer.len() as u32).to_le_bytes());
            out.extend(footer);
        }
        Ok(out)
    }
}

/// The tasks with no outgoing edge, in plan order: each writes to the host.
pub(crate) fn sinks<'a>(
    tasks: &'a [ExecutionTask],
    edges: &'a [ExecutionEdge],
) -> impl Iterator<Item = u32> + 'a {
    let ids = tasks.iter().map(|task| task.id);
    ids.filter(|id| edges.iter().all(|edge| edge.from != *id))
}

/// Whether `exec`, a step's graph, writes a table: one that writes Parquet.
fn writes_table(exec: &ExecutionPlan) -> bool {
    let parquet = RootOutputKind::Parquet;
    matches!(exec, ExecutionPlan::Graph { root_output, .. } if *root_output == parquet)
}

/// A job's answer, as the JSON a caller gets, and the graphs run for it in order: none for an
/// answer from the footer, its steps' before its last.
pub struct JobRun {
    pub json: String,
    /// The answer's columns.
    pub columns: Vec<ResultColumn>,
    pub graphs: Vec<GraphRun>,
}

/// A table of a native job: its name, how many files it has, and its columns read as other
/// types. A job's files are listed table by table, in the tables' order.
pub struct NativeTable<'a> {
    pub name: &'a str,
    pub files: usize,
    pub types: Vec<(String, Logical)>,
}

impl<'a> NativeTable<'a> {
    /// Table `name` of one file, its columns as the file types them.
    pub fn one(name: &'a str) -> Self {
        Self {
            name,
            files: 1,
            types: Vec::new(),
        }
    }

    /// The table as a job names it. Its files' names are for the request alone: the host opens
    /// them itself.
    pub(crate) fn source(&self) -> NamedObject {
        let file = |at| ObjectLocation::Url(format!("http://x/{}/{at}.parquet", self.name));
        NamedObject {
            table: self.name.into(),
            location: TableLocation::Objects((0..self.files).map(file).collect()),
            types: self.types.clone(),
        }
    }
}

/// The job of `sql`'s rows, at most `row_cap` of them, over `tables`, whose names
/// [`check_table_names`](wcol_plan::plan::job::check_table_names) allows. A host that runs each
/// graph within a budget hints it ([`PlannerHints::native`]), so that the graphs' floors are
/// planned to fit.
pub fn json_job(tables: &[NativeTable<'_>], sql: &str, row_cap: u32, hints: PlannerHints) -> Job {
    Job {
        request: JobRequest::Json {
            idempotency_key: None,
            sources: tables.iter().map(NativeTable::source).collect(),
            sql: sql.into(),
            row_cap,
        },
        dialect: Dialect::default(),
        hints,
    }
}

/// What planning reads of a table's `file`, at `path`: samples of a CSV file, by its name, or
/// else a Parquet file's footer.
pub fn table_file(path: &Path, file: &File) -> WcolResult<TableFile> {
    #[cfg(feature = "csv")]
    if is_csv(path) {
        let about = file.metadata().map_err(|err| storage_failed("CSV", err))?;
        if !about.is_file() {
            let why = "CSV: a pipe is not read, only a file";
            return Err(WcolError::new(ErrorClass::Refused, why));
        }
        let csv = CsvFile::open(about.len(), |offset, len| {
            let mut bytes = vec![0; len];
            read_exact_at(file, &mut bytes, offset).map_err(|err| storage_failed("CSV", err))?;
            Ok(bytes)
        })?;
        return Ok(TableFile::Csv(Arc::new(csv)));
    }
    #[cfg(not(feature = "csv"))]
    let _ = path;
    Ok(TableFile::Parquet(footer(file)?))
}

/// Whether `path` names a CSV file, or a compressed one, which is then refused as such.
#[cfg(feature = "csv")]
pub(crate) fn is_csv(path: &Path) -> bool {
    let name = path.to_string_lossy().to_ascii_lowercase();
    let compressed = name.strip_suffix(".gz").or(name.strip_suffix(".zst"));
    let plain = compressed.unwrap_or(&name);
    plain.ends_with(".csv") || plain.ends_with(".tsv")
}

/// A Parquet file's footer, read from its tail and parsed: its length and magic, then the
/// footer itself. A failure keeps its class: a read's may pass, a file that WCOL does not read
/// is refused, and one that is damaged is its sender's.
pub fn footer(file: &File) -> WcolResult<Arc<Plan>> {
    let (n, bytes) = footer_bytes(file)?;
    Ok(Arc::new(plan_footer(&bytes, n)?))
}

/// What a Parquet file's footer counts.
pub(crate) struct FooterCounts {
    pub rows: u64,
    pub chunks: u64,
    /// The footer's own bytes.
    pub bytes: u64,
}

/// What the footer of `file` counts, without its plan, which takes several times its bytes. For
/// a file this process wrote: one that is not Parquet is then WCOL's fault, and no sender's.
pub(crate) fn footer_counts(file: &File) -> WcolResult<FooterCounts> {
    let ours = |why: WcolError| match why.class() {
        ErrorClass::BadInput => WcolError::from(why.to_string()),
        _ => why,
    };
    let (_, bytes) = footer_bytes(file).map_err(ours)?;
    let footer = scan_footer(&bytes, |_| Ok(())).map_err(|err| format!("footer: {err}"))?;
    let rows = footer.num_rows.and_then(|rows| u64::try_from(rows).ok());
    Ok(FooterCounts {
        rows: rows.ok_or("a footer without its rows")?,
        chunks: footer.columns,
        bytes: bytes.len() as u64,
    })
}

/// Where the footer lies in a Parquet file of `size` bytes that ends in `trailer`, which says how
/// long the footer before it is.
pub(crate) fn footer_range(trailer: &[u8; 8], size: u64) -> WcolResult<Range<u64>> {
    metadata_range(size, trailer).map_err(|_| not_parquet())
}

pub(crate) fn not_parquet() -> WcolError {
    WcolError::new(ErrorClass::BadInput, "not a Parquet file")
}

/// A Parquet file's size and footer bytes, read from its tail.
fn footer_bytes(file: &File) -> WcolResult<(u64, Vec<u8>)> {
    let failed = |err| storage_failed("footer", err);
    let read = |buf: &mut [u8], offset: u64| read_exact_at(file, buf, offset).map_err(failed);
    let n = file.metadata().map_err(failed)?.len();
    let mut trailer = [0u8; 8];
    let Some(trailer_at) = n.checked_sub(trailer.len() as u64) else {
        return Err(not_parquet());
    };
    read(&mut trailer, trailer_at)?;
    let at = footer_range(&trailer, n)?;
    let mut bytes = vec![0; (at.end - at.start) as usize];
    read(&mut bytes, at.start)?;
    Ok((n, bytes))
}

/// Scans for a run on `threads` workers when none are asked for: one a worker, at most the
/// host's input streams a node ([`MAX_STREAM_INPUT_PORTS`]), at least one. Workers above it run
/// the reducers and finalisers.
pub fn default_scans(threads: usize) -> u32 {
    threads.clamp(1, MAX_STREAM_INPUT_PORTS) as u32
}

/// A scan of remote files mostly waits for their server, so each worker has several to run. On four
/// cores, with the server 10 ms away, four took 16 to 32% off four of five queries of ten million
/// rows. Eight were 2 to 11% slower than four there, and took 18 to 27% off three of five queries
/// of a server 100 ms away.
const REMOTE_SCANS_PER_WORKER: usize = 4;
/// The least memory for each scan of remote files past one a worker: a page must fit in a scan's
/// share, and ClickBench's URLs have pages of 21 MB.
const REMOTE_SCAN_BYTES: u64 = 64 << 20;

/// As [`default_scans`], of files that are elsewhere, for a run within `memory` bytes.
pub fn remote_scans(threads: usize, memory: u64) -> u32 {
    let most = default_scans(threads.saturating_mul(REMOTE_SCANS_PER_WORKER));
    let fit = u32::try_from(memory / REMOTE_SCAN_BYTES).unwrap_or(u32::MAX);
    most.min(fit).max(default_scans(threads))
}

/// Plan `request`'s job.
pub fn plan(request: &PlanRequest) -> WcolResult<JobPlan> {
    plan_next(request, &[])
}

/// Run `job`, which `request` planned, over `sources` on `executor`, each graph within `budget`
/// (none: no limit), and refused before it opens if its tasks' floors exceed it. A failure
/// keeps its class ([`wcol_host::run_native::NativeError::class`]).
pub fn run_job(
    sources: &[Source],
    request: &PlanRequest,
    job: &JobPlan,
    executor: Executor,
    budget: Option<u64>,
) -> WcolResult<JobRun> {
    run_job_on(request, job, |exec, tables| {
        run_graph(sources, exec, executor, budget, tables)
    })
}

/// Run `job`, which `request` planned, each of its graphs through `run_graph`, given the tables
/// its steps wrote so far, and print its last one's rows.
pub fn run_job_on(
    request: &PlanRequest,
    job: &JobPlan,
    mut run_graph: impl FnMut(&ExecutionPlan, &mut StepTables) -> WcolResult<GraphRun>,
) -> WcolResult<JobRun> {
    let Steps {
        mut tables,
        mut graphs,
        last,
    } = run_steps(job, |steps| plan_next(request, steps), &mut run_graph)?;
    let LastGraph {
        exec,
        columns,
        row_cap,
    } = last_graph(last.as_ref().unwrap_or(job))?;
    let json = match exec {
        ExecutionPlan::Footer(rows) => rows_json(columns, rows, row_cap)?,
        ExecutionPlan::Graph { .. } => {
            let graph = run_graph(exec, &mut tables)?;
            let json = result_json(exec, columns, graph.root()?, row_cap)?;
            graphs.push(graph);
            json
        }
    };
    Ok(JobRun {
        json,
        columns: columns.to_vec(),
        graphs,
    })
}

/// A JSON job's last graph, whose root gives the answer.
pub(crate) struct LastGraph<'a> {
    pub exec: &'a ExecutionPlan,
    pub columns: &'a [ResultColumn],
    pub row_cap: u32,
}

/// `job` as the last graph of a JSON job.
pub(crate) fn last_graph(job: &JobPlan) -> WcolResult<LastGraph<'_>> {
    match job {
        JobPlan::Json {
            exec,
            columns,
            row_cap,
            ..
        } => Ok(LastGraph {
            exec,
            columns,
            row_cap: *row_cap,
        }),
        _ => Err("not a JSON job".into()),
    }
}

/// What a job's steps left: the tables they wrote, their graphs, and the graph planned after
/// them, `None` where the job has no step.
pub(crate) struct Steps {
    pub tables: StepTables,
    pub graphs: Vec<GraphRun>,
    pub last: Option<JobPlan>,
}

/// Run `job`'s steps, each through `run_graph`, and `plan` after each the job's next graph from
/// the rows they printed and the tables they wrote, until the job's last is planned.
pub(crate) fn run_steps(
    job: &JobPlan,
    plan: impl Fn(&[&[u8]]) -> WcolResult<JobPlan>,
    mut run_graph: impl FnMut(&ExecutionPlan, &mut StepTables) -> WcolResult<GraphRun>,
) -> WcolResult<Steps> {
    let mut tables = StepTables::default();
    let mut graphs = Vec::new();
    let mut steps: Vec<Vec<u8>> = Vec::new();
    let mut last = None;
    while let JobPlan::StepJson { exec, .. } | JobPlan::StepParquet { exec, .. } =
        last.as_ref().unwrap_or(job)
    {
        let kept = tables.files.len();
        let graph = run_graph(exec, &mut tables)?;
        steps.push(if writes_table(exec) {
            tables.footers(kept)?
        } else {
            graph.root()?.to_vec()
        });
        graphs.push(graph);
        let ran: Vec<&[u8]> = steps.iter().map(Vec::as_slice).collect();
        last = Some(plan(&ran)?);
    }
    Ok(Steps {
        tables,
        graphs,
        last,
    })
}

pub(crate) fn run_graph(
    sources: &[Source],
    exec: &ExecutionPlan,
    executor: Executor,
    budget: Option<u64>,
    tables: &mut StepTables,
) -> WcolResult<GraphRun> {
    let budget = budget.unwrap_or(u64::MAX);
    let outs = tables.outs(exec, u64::MAX)?;
    let sources: Vec<Source> = sources.iter().copied().chain(tables.sources()).collect();
    graph_run(exec, run_native(exec, &sources, executor, budget, outs)?)
}

/// Run `exec`, a graph of a job over `sources`, whose steps have written `tables`, until `stop`
/// is set ([`run_until_stopped`]). It is refused if its rows are over `most` bytes.
pub fn run_graph_until_stopped(
    sources: &[Source],
    exec: &ExecutionPlan,
    threads: Threads,
    budget: u64,
    tables: &mut StepTables,
    stop: &AtomicBool,
    most: u64,
) -> WcolResult<GraphRun> {
    let outs = tables.outs(exec, most)?;
    let sources: Vec<Source> = sources.iter().copied().chain(tables.sources()).collect();
    let run = run_until_stopped(exec, &sources, threads, budget, stop, outs)?;
    graph_run(exec, run)
}

/// Why rows of over `most` bytes, or their JSON, are no answer.
pub fn too_large(most: u64) -> WcolError {
    let why = format!("the answer, or a subquery's, is over the limit of {most} bytes");
    WcolError::new(ErrorClass::Refused, why)
}

/// `exec`'s `run`, each task beside its kind.
pub(crate) fn graph_run(exec: &ExecutionPlan, run: NativeRun<Out>) -> WcolResult<GraphRun> {
    let ExecutionPlan::Graph { tasks, .. } = exec else {
        return Err("a footer answer has no graph".into());
    };
    Ok(GraphRun {
        kinds: tasks.iter().map(|task| task_kind(&task.program)).collect(),
        run,
    })
}

pub fn task_kind(program: &TaskProgram) -> &'static str {
    match program {
        TaskProgram::Scan(_) => "scan",
        TaskProgram::Reducer(_) => "reducer",
        TaskProgram::Finaliser(_) => "finaliser",
        TaskProgram::Join(_) => "join",
    }
}

#[cfg(test)]
mod tests {
    use compact_parquet_thrift::{SliceSink, WireType, Writer};

    use super::*;

    /// A file of `tail`'s bytes after the magic a Parquet file starts with.
    fn file_ending(tail: &[u8]) -> File {
        let mut file = temp_file().unwrap();
        file.write_all(&[b"PAR1", tail].concat()).unwrap();
        file
    }

    /// A Parquet file of `metadata`, with no pages.
    fn file_of(metadata: &[u8]) -> File {
        let len = (metadata.len() as u32).to_le_bytes();
        file_ending(&[metadata, &len, b"PAR1"].concat())
    }

    /// The metadata of a file of one column, whose one chunk is in another file.
    fn chunk_elsewhere() -> Vec<u8> {
        let mut buffer = [0u8; 256];
        let mut w = Writer::new(SliceSink::new(&mut buffer));
        w.structure(|w| {
            w.field_i32(1, 2)?;
            w.field_header(2, WireType::List)?;
            w.list_header(WireType::Struct, 2)?;
            w.structure(|w| {
                w.field_binary(4, b"schema")?;
                w.field_i32(5, 1)
            })?;
            w.structure(|w| {
                w.field_i32(1, 2)?;
                w.field_i32(3, 0)?;
                w.field_binary(4, b"id")
            })?;
            w.field_i64(3, 1)?;
            w.field_header(4, WireType::List)?;
            w.list_header(WireType::Struct, 1)?;
            w.structure(|w| {
                w.field_header(1, WireType::List)?;
                w.list_header(WireType::Struct, 1)?;
                w.structure(|w| {
                    w.field_binary(1, b"other.parquet")?;
                    w.field_i64(2, 0)
                })?;
                w.field_i64(2, 0)?;
                w.field_i64(3, 1)
            })
        })
        .unwrap();
        w.into_inner().as_written().to_vec()
    }

    fn classed<T>(failed: WcolResult<T>) -> (ErrorClass, String) {
        let why = failed.err().expect("a failure");
        (why.class(), why.to_string())
    }

    fn table(file: &File) -> WcolResult<TableFile> {
        table_file(Path::new("x.parquet"), file)
    }

    #[test]
    fn a_file_that_is_not_parquet_is_bad_input_and_a_bug_if_wcol_wrote_it() {
        let bad = (ErrorClass::BadInput, "not a Parquet file".to_string());
        let ours = (ErrorClass::Bug, "not a Parquet file".to_string());
        let trailer = |len: u32, magic: &[u8; 4]| [len.to_le_bytes(), *magic].concat();
        let files = [
            file_ending(b""),
            file_ending(b"some words, and no trailer"),
            file_ending(&trailer(0, b"PAR2")),
            // A footer longer than the file, and one that would hold the file's first magic.
            file_ending(&trailer(100, b"PAR1")),
            file_ending(&trailer(1, b"PAR1")),
        ];
        for (at, file) in files.iter().enumerate() {
            assert_eq!(classed(table(file)), bad, "file {at}");
            assert_eq!(classed(footer_counts(file)), ours, "file {at}");
        }
    }

    #[test]
    fn a_damaged_footer_is_bad_input_and_a_bug_if_wcol_wrote_it() {
        let file = file_of(&[0xff; 16]);
        let (class, why) = classed(table(&file));
        assert_eq!(class, ErrorClass::BadInput, "{why}");
        // In words, and not as Rust prints the error's parts (`Footer(Thrift(..))`).
        assert!(
            why.starts_with("Parquet footer: its Thrift is not well-formed: "),
            "{why}"
        );
        assert!(!why.contains(['(', '{']), "{why}");
        let (class, why) = classed(footer_counts(&file));
        assert_eq!(class, ErrorClass::Bug, "{why}");
        assert!(why.starts_with("footer: "), "{why}");
    }

    #[test]
    fn chunks_in_another_file_are_refused() {
        let why = "Parquet footer: column chunks are stored in another file";
        let refused = (ErrorClass::Refused, why.to_string());
        assert_eq!(classed(table(&file_of(&chunk_elsewhere()))), refused);
    }

    /// No read succeeds of a file that is open only to be written.
    #[test]
    fn a_read_that_fails_is_retryable() {
        let name = format!("wcol-test-unread-{}", std::process::id());
        let path = std::env::temp_dir().join(name);
        let mut unread = (File::options().write(true).create_new(true).open(&path)).unwrap();
        std::fs::remove_file(&path).unwrap();
        unread.write_all(&[0; 16]).unwrap();
        let (class, why) = classed(table(&unread));
        assert_eq!(class, ErrorClass::Retryable, "{why}");
        assert!(why.starts_with("footer: "), "{why}");
        assert_eq!(classed(footer_counts(&unread)).0, class);
    }

    #[test]
    fn remote_files_get_more_scans_where_the_memory_holds_them() {
        assert_eq!(remote_scans(4, 4 << 30), 16);
        assert_eq!(remote_scans(4, 512 << 20), 8);
        // Never fewer than files here get, nor more than a node has inputs.
        assert_eq!(remote_scans(4, 1), 4);
        assert_eq!(remote_scans(1, 96 << 20), 1);
        assert_eq!(remote_scans(192, u64::MAX), 128);
    }
}
