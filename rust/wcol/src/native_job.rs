//! A JSON job on the native host (`docs/native-host.md` stage 3): its body asks for a native
//! plan, so edges between slots move between threads; its graphs run through `run_native`, or
//! across processes through `run_procs`, a late job's read-back after its pick; and its answer
//! is the JSON a caller gets. The bench and the `native_run` and `native_procs` commands share
//! it.

use std::fs::File;
use std::os::unix::fs::FileExt;

use serde_json::{json, Map, Value};
use wcol_data::error::WcolResult;
use wcol_exec::tasks::finalise::json::rows_json;
use wcol_parquet::{plan_footer, Plan};
use wcol_plan::plan::execution_graph::result_json;
use wcol_plan::plan::job_plan::{job_sources, plan_job, plan_job_late_read, JobPlan, PlanRequest};
use wcol_plan::plan::{ExecutionPlan, TaskProgram};

use crate::run_native::{run_native, Executor, NativeRun, SinkOutput, Source};
use crate::run_procs::ProcsRun;

/// One graph's run: each task's kind, in plan order, beside what `run_native` measured. A JSON
/// job's root writes into memory, as its answer is decoded whole.
pub struct GraphRun {
    pub kinds: Vec<&'static str>,
    pub run: NativeRun<Vec<u8>>,
}

/// A job's answer, as the JSON a caller gets, and the graphs run for it: none for an answer
/// from the footer, two for rows read late.
pub struct JobRun<G = GraphRun> {
    pub json: String,
    pub graphs: Vec<G>,
}

/// A graph's run, on one process or across several: what a JSON job reads its answer from.
pub trait RanGraph {
    /// Each sink's bytes, in plan order.
    fn sinks(&self) -> &[SinkOutput<Vec<u8>>];
}

impl RanGraph for GraphRun {
    fn sinks(&self) -> &[SinkOutput<Vec<u8>>] {
        &self.run.sinks
    }
}

impl RanGraph for ProcsRun {
    fn sinks(&self) -> &[SinkOutput<Vec<u8>>] {
        &self.sinks
    }
}

/// The body of a JSON job of `sql` over one Parquet `table`, of at most `row_cap` rows, planned
/// for the native host, which sizes its reducers' tables to its budget when it opens each
/// graph, with planner `hints` (`hashReducers`, `targetGroupBytes`, ...).
pub fn json_body(table: &str, sql: &str, row_cap: u32, hints: &Map<String, Value>) -> String {
    let mut body = hints.clone();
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

/// A Parquet file's footer, read from its tail: its length and magic, then the footer itself.
pub fn footer(file: &File) -> Result<Plan, String> {
    let read =
        |buf: &mut [u8], offset: u64| file.read_exact_at(buf, offset).map_err(|e| e.to_string());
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
    plan_footer(&bytes, n).map_err(|err| format!("{err:?}"))
}

/// Plan `request`'s job.
pub fn plan(request: &PlanRequest<'_>) -> WcolResult<JobPlan> {
    let (job, _) = job_sources(request.body)?;
    plan_job(
        &job,
        &request.footers,
        request.max_nodes,
        request.batch_rows,
        request.min_bytes_per_node,
        request.hash_reducers,
        request.body,
    )
}

/// Run `job`, which `request` planned, over `sources` on `executor`, each graph within `budget`
/// (none: no limit), and refused before it opens if its tasks' floors exceed it.
pub fn run_job(
    sources: &[Source],
    request: &PlanRequest<'_>,
    job: &JobPlan,
    executor: Executor,
    budget: Option<u64>,
) -> Result<JobRun, String> {
    run_job_on(request, job, |exec| {
        run_graph(sources, exec, executor, budget)
    })
}

/// Run `job`, which `request` planned, each of its graphs through `run_graph`.
pub fn run_job_on<G: RanGraph>(
    request: &PlanRequest<'_>,
    job: &JobPlan,
    mut run_graph: impl FnMut(&ExecutionPlan) -> Result<G, String>,
) -> Result<JobRun<G>, String> {
    match job {
        JobPlan::Json {
            exec: ExecutionPlan::Footer(rows),
            columns,
            row_cap,
            ..
        } => Ok(JobRun {
            json: rows_json(columns, rows, *row_cap).map_err(|why| why.to_string())?,
            graphs: Vec::new(),
        }),
        JobPlan::Json {
            exec,
            columns,
            row_cap,
            ..
        } => {
            let graph = run_graph(exec)?;
            let json = result_json(exec, columns, sink(&graph)?, *row_cap)
                .map_err(|why| why.to_string())?;
            Ok(JobRun {
                json,
                graphs: vec![graph],
            })
        }
        JobPlan::LateJson { exec, row_cap, .. } => {
            let pick = run_graph(exec)?;
            let (exec, columns) =
                plan_job_late_read(request, sink(&pick)?).map_err(|e| e.to_string())?;
            let read = run_graph(&exec)?;
            let json = result_json(&exec, &columns, sink(&read)?, *row_cap)
                .map_err(|why| why.to_string())?;
            Ok(JobRun {
                json,
                graphs: vec![pick, read],
            })
        }
        JobPlan::Parquet { .. } | JobPlan::LateParquet { .. } | JobPlan::CreateModel { .. } => {
            Err("not a JSON job".into())
        }
    }
}

fn run_graph(
    sources: &[Source],
    exec: &ExecutionPlan,
    executor: Executor,
    budget: Option<u64>,
) -> Result<GraphRun, String> {
    let ExecutionPlan::Graph { tasks, .. } = exec else {
        return Err("a footer answer has no graph".into());
    };
    let budget = budget.unwrap_or(u64::MAX);
    let run = run_native(exec, sources, executor, budget, |_| Vec::new())
        .map_err(|err| err.to_string())?;
    Ok(GraphRun {
        kinds: tasks.iter().map(|task| task_kind(&task.program)).collect(),
        run,
    })
}

/// A JSON graph's one sink: its root.
fn sink(graph: &impl RanGraph) -> Result<&[u8], String> {
    match graph.sinks() {
        [root] => Ok(&root.out),
        sinks => Err(format!("{} sinks where the root is one", sinks.len())),
    }
}

pub fn task_kind(program: &TaskProgram) -> &'static str {
    match program {
        TaskProgram::Scan(_) => "scan",
        TaskProgram::Reducer(_) => "reducer",
        TaskProgram::Finaliser(_) => "finaliser",
    }
}
