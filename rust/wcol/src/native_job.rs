//! A JSON job on the native host (`docs/native-host.md` stage 3): its body asks for a native
//! plan, so edges between slots move between threads; its graphs run through `run_native`, or
//! across processes through `run_procs`, each step's before the next is planned from its rows
//! or the table it wrote ([`StepTables`]); and its answer is the JSON a caller gets. The bench and the `native_run` and `native_procs` commands share
//! it, and a host that answers many jobs keeps its files' parsed footers in a [`FooterCache`](crate::footer_cache::FooterCache).

use std::fs::{self, File};
use std::io::{self, Write};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use serde_json::{json, Map, Value};
use wcol_data::error::WcolResult;
use wcol_exec::tasks::finalise::json::rows_json;
use wcol_exec::transport::stream_pool::MAX_STREAM_INPUT_PORTS;
use wcol_parquet::{plan_footer, Plan};
use wcol_plan::plan::execution_graph::result_json;
use wcol_plan::plan::execution_graph::RootOutputKind;
use wcol_plan::plan::job_plan::{plan_next, JobPlan, PlanRequest};
use wcol_plan::plan::{ExecutionPlan, TaskProgram};

use crate::file_at::read_exact_at;
use crate::run_native::{run_native, Executor, NativeRun, SinkOutput, Source};

/// One graph's run: each task's kind, in plan order, beside what `run_native` measured. A JSON
/// job's root writes into memory, as its answer is decoded whole; a table step's tasks write
/// their files.
pub struct GraphRun {
    pub kinds: Vec<&'static str>,
    pub run: NativeRun<Out>,
}

/// Where a sink writes: rows into memory, for the host to read, or a table step's Parquet into
/// its file.
pub enum Out {
    Rows(Vec<u8>),
    Table(File),
}

impl Write for Out {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            Self::Rows(rows) => rows.write(buf),
            Self::Table(file) => file.write(buf),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Rows(_) => Ok(()),
            Self::Table(file) => file.flush(),
        }
    }
}

/// The tables a job's steps wrote, one temporary file for each object, in the order written:
/// the job's graphs read them after its own sources. Their directory goes when the job ends,
/// failed or not.
pub struct StepTables {
    dir: PathBuf,
    files: Vec<File>,
}

impl StepTables {
    fn new() -> Self {
        // Names differ between the jobs of a process, which tests run at once.
        static JOBS: AtomicU64 = AtomicU64::new(0);
        let job = JOBS.fetch_add(1, Ordering::Relaxed);
        let name = format!("wcol-native-steps-{}-{job}", std::process::id());
        Self {
            dir: std::env::temp_dir().join(name),
            files: Vec::new(),
        }
    }

    /// The tables' files as sources, after the job's own.
    fn sources(&self) -> impl Iterator<Item = Source<'_>> {
        self.files.iter().map(Source::File)
    }

    /// Where each sink of `exec` writes, by task id: for a table step a new file each, kept
    /// here, else memory.
    fn outs(&mut self, exec: &ExecutionPlan) -> WcolResult<impl FnMut(u32) -> Out> {
        let mut files = Vec::new();
        if writes_table(exec) {
            let ExecutionPlan::Graph { tasks, edges, .. } = exec else {
                unreachable!("a table step is a graph");
            };
            fs::create_dir_all(&self.dir).map_err(|err| err.to_string())?;
            let sinks = tasks
                .iter()
                .filter(|task| edges.iter().all(|edge| edge.from != task.id));
            for task in sinks {
                let path = self.dir.join(format!("{}.parquet", self.files.len()));
                let mut options = File::options();
                options.create_new(true).read(true).append(true);
                let file = options.open(&path).map_err(|err| err.to_string())?;
                files.push((task.id, file.try_clone().map_err(|err| err.to_string())?));
                self.files.push(file);
            }
        }
        Ok(
            move |task| match files.iter().position(|(id, _)| *id == task) {
                Some(at) => Out::Table(files.swap_remove(at).1),
                None => Out::Rows(Vec::new()),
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

impl Drop for StepTables {
    /// Best effort, and none made for a job of no table: the job's own error, if it failed, is
    /// the one to report.
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.dir);
    }
}

/// Whether `exec` is a table step's graph: one that writes Parquet in a JSON job.
pub fn writes_table(exec: &ExecutionPlan) -> bool {
    let parquet = RootOutputKind::Parquet;
    matches!(exec, ExecutionPlan::Graph { root_output, .. } if *root_output == parquet)
}

/// A job's answer, as the JSON a caller gets, and the graphs run for it in order: none for an
/// answer from the footer, its steps' before its last.
pub struct JobRun<G = GraphRun> {
    pub json: String,
    pub graphs: Vec<G>,
}

/// A graph's run, on one process or across several: what a JSON job reads its answer from.
pub trait RanGraph {
    /// The rows a graph's one sink, its root, printed.
    fn root(&self) -> WcolResult<&[u8]>;
}

impl RanGraph for GraphRun {
    fn root(&self) -> WcolResult<&[u8]> {
        match self.run.sinks.as_slice() {
            [SinkOutput {
                out: Out::Rows(rows),
                ..
            }] => Ok(rows),
            sinks => Err(format!("{} sinks where the root's rows are one", sinks.len()).into()),
        }
    }
}

/// The body of a JSON job of `sql` over one Parquet `table`, of at most `row_cap` rows, planned
/// for the native host, with planner `hints` (`hashReducers`, `targetGroupBytes`, ...). A host
/// that runs each graph within `memory` bytes (none: no limit) plans its graphs' floors to fit
/// it (`memoryBytes`), and sizes its reducers' tables to it when it opens each graph.
pub fn json_body(
    table: &str,
    sql: &str,
    row_cap: u32,
    memory: Option<u64>,
    hints: &Map<String, Value>,
) -> String {
    let mut body = hints.clone();
    body.extend(memory.map(|bytes| ("memoryBytes".into(), json!(bytes))));
    body.extend([
        ("host".into(), json!("native")),
        (
            "sources".into(),
            json!({ table: {"key": format!("http://x/{table}.parquet")} }),
        ),
        ("sql".into(), json!(sql)),
        (
            "output".into(),
            json!({"format": "json", "rowCap": row_cap}),
        ),
    ]);
    Value::Object(body).to_string()
}

/// A Parquet file's footer, read from its tail and parsed: its length and magic, then the
/// footer itself.
pub fn footer(file: &File) -> Result<Arc<Plan>, String> {
    let (n, bytes) = footer_bytes(file)?;
    let plan = plan_footer(&bytes, n).map_err(|err| format!("{err:?}"))?;
    Ok(Arc::new(plan))
}

/// A Parquet file's size and footer bytes, read from its tail.
fn footer_bytes(file: &File) -> Result<(u64, Vec<u8>), String> {
    let read =
        |buf: &mut [u8], offset: u64| read_exact_at(file, buf, offset).map_err(|e| e.to_string());
    let n = file.metadata().map_err(|err| err.to_string())?.len();
    let mut tail = [0u8; 8];
    if n < 12 {
        return Err("not a Parquet file".into());
    }
    read(&mut tail, n - 8)?;
    if &tail[4..] != b"PAR1" {
        return Err("not a Parquet file".into());
    }
    let len = u32::from_le_bytes(tail[..4].try_into().expect("4 bytes"));
    let start = n
        .checked_sub(8 + u64::from(len))
        .ok_or("footer longer than the file")?;
    let mut bytes = vec![0; len as usize];
    read(&mut bytes, start)?;
    Ok((n, bytes))
}

/// Scans for a run on `threads` workers when none are asked for: one a worker, at most the
/// host's input streams a node ([`MAX_STREAM_INPUT_PORTS`]), at least one. Workers above it run
/// the reducers and finalisers.
pub fn default_scans(threads: usize) -> u32 {
    threads.clamp(1, MAX_STREAM_INPUT_PORTS) as u32
}

/// Plan `request`'s job.
pub fn plan(request: &PlanRequest<'_>) -> WcolResult<JobPlan> {
    plan_next(request, &[])
}

/// Run `job`, which `request` planned, over `sources` on `executor`, each graph within `budget`
/// (none: no limit), and refused before it opens if its tasks' floors exceed it. A failure
/// keeps its class ([`crate::run_native::NativeError::class`]).
pub fn run_job(
    sources: &[Source],
    request: &PlanRequest<'_>,
    job: &JobPlan,
    executor: Executor,
    budget: Option<u64>,
) -> WcolResult<JobRun> {
    run_job_on(request, job, |exec, tables| {
        run_graph(sources, exec, executor, budget, tables)
    })
}

/// Run `job`, which `request` planned, each of its graphs through `run_graph`, given the tables
/// its steps wrote so far: each step, and the graph [`plan_next`] plans from the rows it
/// printed or the table it wrote, until the job's last.
pub fn run_job_on<G: RanGraph>(
    request: &PlanRequest<'_>,
    job: &JobPlan,
    mut run_graph: impl FnMut(&ExecutionPlan, &mut StepTables) -> WcolResult<G>,
) -> WcolResult<JobRun<G>> {
    let mut tables = StepTables::new();
    let mut graphs = Vec::new();
    let mut steps: Vec<Vec<u8>> = Vec::new();
    let mut next = None;
    loop {
        match next.as_ref().unwrap_or(job) {
            JobPlan::StepJson { exec, .. } => {
                let kept = tables.files.len();
                let graph = run_graph(exec, &mut tables)?;
                steps.push(if writes_table(exec) {
                    tables.footers(kept)?
                } else {
                    graph.root()?.to_vec()
                });
                graphs.push(graph);
            }
            JobPlan::Json {
                exec: ExecutionPlan::Footer(rows),
                columns,
                row_cap,
                ..
            } => {
                let json = rows_json(columns, rows, *row_cap)?;
                return Ok(JobRun { json, graphs });
            }
            JobPlan::Json {
                exec,
                columns,
                row_cap,
                ..
            } => {
                let graph = run_graph(exec, &mut tables)?;
                let json = result_json(exec, columns, graph.root()?, *row_cap)?;
                graphs.push(graph);
                return Ok(JobRun { json, graphs });
            }
            JobPlan::Parquet { .. } | JobPlan::StepParquet { .. } | JobPlan::CreateModel { .. } => {
                return Err("not a JSON job".into())
            }
        }
        let ran: Vec<&[u8]> = steps.iter().map(Vec::as_slice).collect();
        next = Some(plan_next(request, &ran)?);
    }
}

fn run_graph(
    sources: &[Source],
    exec: &ExecutionPlan,
    executor: Executor,
    budget: Option<u64>,
    tables: &mut StepTables,
) -> WcolResult<GraphRun> {
    let ExecutionPlan::Graph { tasks, .. } = exec else {
        return Err("a footer answer has no graph".into());
    };
    let budget = budget.unwrap_or(u64::MAX);
    let outs = tables.outs(exec)?;
    let sources: Vec<Source> = sources.iter().copied().chain(tables.sources()).collect();
    let run = run_native(exec, &sources, executor, budget, outs)?;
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
    }
}
