//! A job of rows on the native host (`docs/native-host.md` stage 3): its hints ask for a native
//! plan, so edges between slots move between threads; its graphs run through `run_native`, each
//! step's before the next is planned from its rows or the table it wrote ([`StepTables`]); and
//! its answer is the JSON a caller gets. The bench and the `wcol` command share it. A job
//! whose answer is Parquet files runs its steps here too, and its last graph in
//! [`export`](crate::export).

use std::fs::File;
use std::io::{self, Write};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use wcol_data::catalog::Logical;
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_exec::program::result_columns::ResultColumn;
use wcol_exec::tasks::finalise::json::rows_json;
use wcol_exec::transport::ports::MAX_STREAM_INPUT_PORTS;
use wcol_plan::plan::execution_graph::result_json;
use wcol_plan::plan::execution_graph::RootOutputKind;
use wcol_plan::plan::job::{Dialect, Job, JobRequest, NamedObject, PlannerHints, TableLocation};
use wcol_plan::plan::job_plan::{plan_next, JobPlan, JsonGraph, ParquetGraph, PlanRequest, Stage};
use wcol_plan::plan::{ExecutionGraph, ExecutionPlan, TaskProgram};

use crate::footer::footer_bytes;
pub use crate::footer::{footer, table_file};
use wcol_host::file_at::{storage_failed, temp_file, write_next};
use wcol_host::run_native::{
    run_native, run_until_stopped, Executor, NativeRun, SinkOutput, Source,
};

/// The stop of a run that nothing ends early.
pub(crate) static NEVER: AtomicBool = AtomicBool::new(false);

/// What a job's graphs, its steps' and its last, run over, on and within.
#[derive(Clone, Copy)]
pub struct Runner<'a> {
    pub sources: &'a [Source<'a>],
    pub executor: Executor,
    /// The bytes each graph runs within, `u64::MAX` for no limit: one whose tasks' floors exceed
    /// them is refused before it opens.
    pub memory: u64,
    /// The most bytes of rows that a graph leaves in memory, outside those: more are refused
    /// ([`TooLarge`]).
    pub answer: u64,
    /// Once it is set, from any thread, a job on [`Executor::Threads`] ends with an error.
    pub stop: &'a AtomicBool,
}

impl<'a> Runner<'a> {
    /// Without limits, and which nothing stops.
    pub fn new(sources: &'a [Source<'a>], executor: Executor) -> Self {
        Self {
            sources,
            executor,
            memory: u64::MAX,
            answer: u64::MAX,
            stop: &NEVER,
        }
    }

    /// Run `exec`, a graph of a job whose steps wrote `tables`, each sink writing to `sink` of its
    /// task's id.
    pub(crate) fn run<W: Write + Send>(
        &self,
        exec: &ExecutionPlan,
        tables: &StepTables,
        sink: impl FnMut(u32) -> W,
    ) -> WcolResult<NativeRun<W>> {
        let written = tables.files.iter().map(Source::File);
        let sources: Vec<Source> = self.sources.iter().copied().chain(written).collect();
        let Self { memory, stop, .. } = *self;
        let ran = match self.executor {
            Executor::Threads(threads) => {
                run_until_stopped(exec, &sources, threads, memory, stop, sink)
            }
            Executor::Single(order) => run_native(exec, &sources, order, memory, sink),
        };
        Ok(ran?)
    }

    /// Run `exec`, a step's graph or the one a JSON job ends with, each task's run beside its kind.
    pub fn run_graph(
        &self,
        exec: &ExecutionPlan,
        tables: &mut StepTables,
    ) -> WcolResult<Result<GraphRun, TooLarge>> {
        let ExecutionPlan::Graph(graph) = exec else {
            return Err("a footer answer has no graph".into());
        };
        let passed = Arc::default();
        let outs = tables.outs(exec, self.answer, &passed)?;
        let ran = self.run(exec, tables, outs);
        // Which the run's own error says only in words.
        if passed.load(Ordering::Relaxed) {
            return Ok(Err(TooLarge(self.answer)));
        }
        Ok(Ok(GraphRun {
            kinds: (graph.tasks.iter())
                .map(|task| task_kind(&task.program))
                .collect(),
            run: ran?,
        }))
    }
}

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
    Rows {
        rows: Vec<u8>,
        most: u64,
        /// Set where there were more.
        passed: Arc<AtomicBool>,
    },
    Table(File),
}

impl Write for Out {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            Self::Rows { rows, most, passed } => {
                if (rows.len() + buf.len()) as u64 > *most {
                    passed.store(true, Ordering::Relaxed);
                    return Err(io::Error::other("over its limit"));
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
    /// Where each sink of `exec` writes, by task id: for a table step a new file each, kept
    /// here, else memory, up to `most` bytes, past which `passed` is set.
    fn outs(
        &mut self,
        exec: &ExecutionPlan,
        most: u64,
        passed: &Arc<AtomicBool>,
    ) -> WcolResult<impl FnMut(u32) -> Out> {
        let mut files = Vec::new();
        if let Some(graph) = table_graph(exec) {
            for task in graph.sinks() {
                let failed = |err| storage_failed("a step's file", err);
                let file = temp_file().map_err(failed)?;
                files.push((task.id, file.try_clone().map_err(failed)?));
                self.files.push(file);
            }
        }
        let passed = Arc::clone(passed);
        Ok(
            move |task| match files.iter().position(|(id, _)| *id == task) {
                Some(at) => Out::Table(files.swap_remove(at).1),
                None => Out::Rows {
                    rows: Vec::new(),
                    most,
                    passed: Arc::clone(&passed),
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

/// `exec`, a step's, if it writes a table: a graph that writes Parquet.
fn table_graph(exec: &ExecutionPlan) -> Option<&ExecutionGraph> {
    match exec {
        ExecutionPlan::Graph(graph) if graph.root_output == RootOutputKind::Parquet => Some(graph),
        ExecutionPlan::Graph(_) | ExecutionPlan::Footer(_) => None,
    }
}

/// Rows, or their JSON, that are no answer, as they are of more bytes than this. It is no error of a
/// run's, so that whoever set the limit can tell it from those.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TooLarge(pub u64);

impl From<TooLarge> for WcolError {
    fn from(TooLarge(most): TooLarge) -> Self {
        let why = format!("the answer is over the limit of {most} bytes");
        Self::new(ErrorClass::Refused, why)
    }
}

/// A job's answer, as the JSON a caller gets, and the graphs run for it in order: none for an
/// answer from the footer, its steps' before its last.
pub struct JobRun {
    pub json: String,
    /// The answer's columns.
    pub columns: Vec<ResultColumn>,
    pub graphs: Vec<GraphRun>,
}

impl JobRun {
    /// Memory that holds the answer, whole: its rows as each graph's root wrote them, and their
    /// JSON. It is the caller's, in no reservation.
    pub fn answer_bytes(&self) -> u64 {
        let sinks = self.graphs.iter().flat_map(|graph| &graph.run.sinks);
        let rows = sinks.map(|sink| match &sink.out {
            Out::Rows { rows, .. } => rows.capacity(),
            Out::Table(_) => 0,
        });
        (rows.sum::<usize>() + self.json.capacity()) as u64
    }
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

    /// The table as a job names it.
    pub(crate) fn source(&self) -> NamedObject {
        NamedObject {
            table: self.name.into(),
            location: TableLocation::Host { files: self.files },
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

/// Run `job`, which `request` planned, and print its last graph's rows. A failure keeps its class
/// ([`wcol_host::run_native::NativeError::class`]).
pub fn run_job(on: &Runner, request: &PlanRequest, job: &JobPlan) -> WcolResult<JobRun> {
    Ok(run_job_on(request, job, |exec, tables| {
        on.run_graph(exec, tables)
    })??)
}

/// Run `job`, which `request` planned, each of its graphs through `run_graph`, given the tables
/// its steps wrote so far, and print its last one's rows. Only those are its answer: a step's that
/// are too large are an error.
pub fn run_job_on(
    request: &PlanRequest,
    job: &JobPlan,
    mut run_graph: impl FnMut(&ExecutionPlan, &mut StepTables) -> WcolResult<Result<GraphRun, TooLarge>>,
) -> WcolResult<Result<JobRun, TooLarge>> {
    let Steps {
        mut tables,
        mut graphs,
        last,
    } = run_steps(job, |steps| plan_next(request, steps), &mut run_graph)?;
    let JsonGraph {
        exec,
        columns,
        row_cap,
        ..
    } = last_graph(last.as_ref().unwrap_or(job))?;
    let json = match exec {
        ExecutionPlan::Footer(rows) => rows_json(columns, rows, *row_cap)?,
        ExecutionPlan::Graph(_) => {
            let graph = match run_graph(exec, &mut tables)? {
                Ok(graph) => graph,
                Err(too_large) => return Ok(Err(too_large)),
            };
            let json = result_json(exec, columns, graph.root()?, *row_cap)?;
            graphs.push(graph);
            json
        }
    };
    Ok(Ok(JobRun {
        json,
        columns: columns.to_vec(),
        graphs,
    }))
}

/// `job` as the last graph of a JSON job, whose root gives the answer.
pub(crate) fn last_graph(job: &JobPlan) -> WcolResult<&JsonGraph> {
    match job {
        JobPlan::Json(Stage::Last, graph) => Ok(graph),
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
    mut run_graph: impl FnMut(&ExecutionPlan, &mut StepTables) -> WcolResult<Result<GraphRun, TooLarge>>,
) -> WcolResult<Steps> {
    let mut tables = StepTables::default();
    let mut graphs = Vec::new();
    let mut steps: Vec<Vec<u8>> = Vec::new();
    let mut last = None;
    while let JobPlan::Json(Stage::Step, JsonGraph { exec, .. })
    | JobPlan::Parquet(Stage::Step, ParquetGraph { exec, .. }) = last.as_ref().unwrap_or(job)
    {
        let kept = tables.files.len();
        let graph = run_graph(exec, &mut tables)?
            .map_err(|too_large| WcolError::from(too_large).context("a subquery"))?;
        steps.push(if table_graph(exec).is_some() {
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
    use super::*;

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
