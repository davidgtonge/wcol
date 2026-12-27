//! Jobs as Workers run them: `plan_next` plans the request's graphs, and `run_native` runs
//! every task of each.

#![expect(
    dead_code,
    reason = "each test crate that includes this module uses part of it"
)]

use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use std::time::Duration;

use wcol::native_job::{self, run_job, NativeTable, Runner};
use wcol_data::error::{WcolError, WcolResult};
use wcol_exec::stream_pool::{
    PoolPorts, StreamPoolSession, STEP_FAILED, STEP_FINISHED, STEP_SPILL_EXEC,
};
use wcol_exec::tasks::finalise::json::rows_json;
use wcol_exec::transport::port_budget::Slots;
use wcol_exec::transport::spill::{HostAnswer, RunParts, SPILL_OP_GROW};
use wcol_host::run_native::{run_native, Executor, Order, Source, Threads};
use wcol_parquet::{plan_footer, Plan};
use wcol_plan::plan::execution_graph::result_json;
use wcol_plan::plan::job::{source_type, PlannerHints};
use wcol_plan::plan::job_plan::{job_sources, plan_next, JobPlan, JsonGraph, PlanRequest, Stage};
use wcol_plan::plan::{ExecutionPlan, TableFile};

/// The rows of a scan's batch, as jobs read them unless a test says otherwise.
pub const BATCH_ROWS: u32 = 1024;

pub fn fixture_path(name: &str) -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures")
        .join(name)
}

pub fn hits_subset_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../data/hits_subset_500k.parquet")
}

/// The footer bytes of a whole Parquet file (`... footer len PAR1`).
pub fn footer_bytes(file: &[u8]) -> &[u8] {
    let n = file.len();
    let len = u32::from_le_bytes(file[n - 8..n - 4].try_into().unwrap()) as usize;
    &file[n - 8 - len..n - 8]
}

pub fn footer(file: &[u8]) -> Arc<Plan> {
    Arc::new(plan_footer(footer_bytes(file), file.len() as u64).unwrap())
}

/// `body` planned for the native host, whose edges between slots move between threads.
pub fn for_native(body: &str) -> String {
    let mut job: serde_json::Value = serde_json::from_str(body).expect("a JSON job body");
    job["host"] = "native".into();
    job.to_string()
}

/// `body`'s request over `files` for the native host, one file per source, on at most `nodes`
/// scans of `batch_rows` rows.
pub fn request(
    body: &str,
    files: &[&[u8]],
    nodes: u32,
    batch_rows: u32,
) -> WcolResult<PlanRequest> {
    let (job, sources) = job_sources(&for_native(body))?;
    assert_eq!(sources.len(), files.len());
    let files = files.iter().map(|file| TableFile::Parquet(footer(file)));
    Ok(PlanRequest {
        max_nodes: nodes,
        batch_rows,
        job,
        files: files.collect(),
        iceberg: Vec::new(),
        append: None,
        min_bytes_per_node: None,
        hash_reducers: None,
    })
}

/// The first graph of `body`'s [`request`].
pub fn plan(body: &str, files: &[&[u8]], nodes: u32, batch_rows: u32) -> WcolResult<JobPlan> {
    plan_next(&request(body, files, nodes, batch_rows)?, &[])
}

pub fn job(body: &str, files: &[&[u8]], nodes: u32) -> JobPlan {
    plan(body, files, nodes, BATCH_ROWS).unwrap_or_else(|err| panic!("{body}: {err}"))
}

/// The JSON job body for `sql` over table `t`, with `hints` (`,"name":value...`).
pub fn json_body(sql: &str, hints: &str) -> String {
    format!(
        r#"{{"sources":{{"t":{{"key":"http://x/t.parquet"}}}},"sql":{sql:?},"output":{{"format":"json"}}{hints}}}"#
    )
}

/// The JSON job body for `sql` over table `t`, its answer at most `row_cap` rows. Past the cap,
/// an answer without ORDER BY may print any of its rows.
pub fn capped_json_body(sql: &str, row_cap: u32) -> String {
    format!(
        r#"{{"sources":{{"t":{{"key":"http://x/t.parquet"}}}},"sql":{sql:?},"output":{{"format":"json","rowCap":{row_cap}}}}}"#
    )
}

/// The JSON job for `sql` over `file` (table `t`), with `hints` (`,"name":value...`).
pub fn json_job(file: &[u8], sql: &str, nodes: u32, hints: &str) -> JobPlan {
    job(&json_body(sql, hints), &[file], nodes)
}

/// The last graph of the JSON job for `sql` over `file` (table `t`), with `hints`: each step
/// before it runs on `executor`, and the next is planned from the rows its root printed.
pub fn last_json_job(
    file: &[u8],
    sql: &str,
    nodes: u32,
    hints: &str,
    executor: impl Into<Executor>,
) -> JobPlan {
    let executor = executor.into();
    let request = request(&json_body(sql, hints), &[file], nodes, BATCH_ROWS).unwrap();
    let mut steps: Vec<Vec<u8>> = Vec::new();
    loop {
        let ran: Vec<&[u8]> = steps.iter().map(Vec::as_slice).collect();
        match plan_next(&request, &ran).unwrap_or_else(|err| panic!("{sql}: {err}")) {
            JobPlan::Json(Stage::Step, JsonGraph { exec, .. }) => {
                steps.push(native(file, &exec, executor).remove(0))
            }
            last => return last,
        }
    }
}

/// Every sink's bytes, in plan order, as `run_native` writes them.
pub fn native(file: &[u8], exec: &ExecutionPlan, executor: impl Into<Executor>) -> Vec<Vec<u8>> {
    let executor = executor.into();
    run_native(exec, &[Source::Memory(file)], executor, u64::MAX, |_| {
        Vec::new()
    })
    .unwrap_or_else(|err| panic!("{executor:?}: {err}"))
    .sinks
    .into_iter()
    .map(|sink| sink.out)
    .collect()
}

/// A JSON job's answer over `file`, its tasks run natively on `executor`.
pub fn native_answer(file: &[u8], plan: &JobPlan, executor: impl Into<Executor>) -> String {
    let JobPlan::Json(
        Stage::Last,
        JsonGraph {
            exec,
            columns,
            row_cap,
            ..
        },
    ) = plan
    else {
        panic!("expected a json plan");
    };
    match exec {
        ExecutionPlan::Footer(rows) => rows_json(columns, rows, *row_cap).unwrap(),
        exec => {
            let root = native(file, exec, executor).remove(0);
            result_json(exec, columns, root, *row_cap).unwrap()
        }
    }
}

/// The answer to `sql` over `file` (table `t`) on at most `nodes` scans, in tier order.
pub fn query(file: &[u8], sql: &str, nodes: u32) -> String {
    native_answer(file, &json_job(file, sql, nodes, ""), Order::Tiers)
}

/// The budget [`file_answer`] runs a job within.
pub const FILE_BUDGET: u64 = 256 << 20;

/// How [`table_answer`] runs a query over one Parquet file: the table's name, its batches'
/// rows, its scans, the executor and the budget each graph runs within (none: no limit).
pub struct FileRun<'a> {
    pub table: &'a str,
    /// The table's integer columns the job reads as other types, and those types' names.
    pub types: &'a [(&'a str, &'a str)],
    pub batch_rows: u32,
    pub nodes: u32,
    pub executor: Executor,
    pub budget: Option<u64>,
    /// The reducers, and window tasks, a job's exchanges fix ([`PlanRequest::hash_reducers`]).
    pub hash_reducers: Option<u32>,
}

/// The answer to `sql` over the Parquet file at `path` (table `t`) as `wcol` gives it, or
/// why it is refused: the footer read from the file, one scan of `batch_rows`-row batches, run
/// by the single-thread executor in tier order within [`FILE_BUDGET`].
pub fn file_answer(path: &Path, sql: &str, batch_rows: u32) -> Result<String, String> {
    let run = FileRun {
        table: "t",
        types: &[],
        batch_rows,
        nodes: 1,
        executor: Executor::Single(Order::Tiers),
        budget: Some(FILE_BUDGET),
        hash_reducers: None,
    };
    table_answer(path, sql, &run).map_err(|err| err.as_str().to_owned())
}

/// The answer to `sql` over the Parquet file at `path` as `wcol` gives it, run as `run`
/// says, or why it failed, with the failure's class: planning's, or a task's.
pub fn table_answer(path: &Path, sql: &str, run: &FileRun<'_>) -> WcolResult<String> {
    staged_answer(path, sql, run).map_err(|(_, err)| err)
}

/// Where [`staged_answer`] failed: planning the job, or running it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Failed {
    Planning,
    Running,
}

/// [`table_answer`], its failure said to be planning's or running's.
pub fn staged_answer(
    path: &Path,
    sql: &str,
    run: &FileRun<'_>,
) -> Result<String, (Failed, WcolError)> {
    let tables = [(run.table, vec![path.to_path_buf()])];
    staged_tables_answer(&tables, sql, run)
}

/// [`staged_answer`] of `sql` over `tables`, each its name and its files, in the order of their
/// names; `run.types` are those of table `run.table`.
pub fn staged_tables_answer<'a>(
    tables: &[(&'a str, Vec<PathBuf>)],
    sql: &str,
    run: &FileRun<'_>,
) -> Result<String, (Failed, WcolError)> {
    let planning = |err: WcolError| (Failed::Planning, err);
    let failed = |err: String| planning(err.into());
    let paths = tables.iter().flat_map(|(_, paths)| paths);
    let files = paths.map(|path| File::open(path).map_err(|err| failed(err.to_string())));
    let files: Vec<File> = files.collect::<Result<_, _>>()?;
    let paths = tables.iter().flat_map(|(_, paths)| paths);
    let read = (paths.zip(&files)).map(|(path, file)| native_job::table_file(path, file));
    let read = read.collect::<Result<_, _>>().map_err(planning)?;
    let types = |name: &str| match name == run.table {
        true => run.types,
        false => &[],
    };
    let named = |(name, paths): &(&'a str, Vec<PathBuf>)| NativeTable {
        name,
        files: paths.len(),
        types: (types(name).iter())
            .map(|&(column, ty)| (column.into(), source_type(ty).expect("a source's type")))
            .collect(),
    };
    let tables: Vec<_> = tables.iter().map(named).collect();
    let hints = PlannerHints::native(run.budget);
    let job = native_job::json_job(&tables, sql, 100_000, hints);
    let request = PlanRequest {
        max_nodes: run.nodes,
        batch_rows: run.batch_rows,
        job,
        files: read,
        iceberg: Vec::new(),
        append: None,
        min_bytes_per_node: None,
        hash_reducers: run.hash_reducers,
    };
    let job = native_job::plan(&request).map_err(planning)?;
    let sources: Vec<_> = files.iter().map(Source::File).collect();
    let on = Runner {
        memory: run.budget.unwrap_or(u64::MAX),
        ..Runner::new(&sources, run.executor)
    };
    let ran = run_job(&on, &request, &job);
    Ok(ran.map_err(|err| (Failed::Running, err))?.json)
}

/// `run_native`'s orders: tier priority, and seeds that pick tasks and delay I/O at random.
pub fn native_orders() -> impl Iterator<Item = Order> {
    std::iter::once(Order::Tiers).chain((0..20).map(Order::Seeded))
}

/// The threaded executor's runs every job agrees with: 1, 2, 4 and 8 workers; storage that
/// answers late and out of order; and a submission queue of one place, so reads wait for room.
pub fn thread_counts() -> impl Iterator<Item = Threads> {
    [1, 2, 4, 8].into_iter().map(Threads::new).chain([
        Threads {
            io_jitter: Some((7, Duration::from_micros(300))),
            ..Threads::new(4)
        },
        Threads {
            io: 1,
            io_places: 1,
            ..Threads::new(3)
        },
    ])
}

/// Every executor: the single-thread executor in each of its orders, then the threaded runs.
pub fn executors() -> impl Iterator<Item = Executor> {
    native_orders()
        .map(Executor::from)
        .chain(thread_counts().map(Executor::from))
}

/// A JSON answer's rows, sorted when `sorted`: an unordered query promises a multiset.
pub fn json_rows(json: &str, sorted: bool) -> Vec<String> {
    let value: serde_json::Value = serde_json::from_str(json).unwrap();
    let mut rows: Vec<String> = value["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row.to_string())
        .collect();
    if sorted {
        rows.sort();
    }
    rows
}

/// Whether any `LIMIT` rows of `sql`'s answer are a right one: a LIMIT with no ORDER BY, as
/// ClickBench's Q17. Two runs may keep different rows, so their answers are not compared; the
/// ClickBench ladder checks such rows as members of DuckDB's (`scripts/clickbench-oracle.ts`).
pub fn any_rows_at_limit(sql: &str) -> bool {
    let sql = sql.to_lowercase();
    sql.contains(" limit ") && !sql.contains(" order by ")
}

/// Whether two answers have the same rows, in order when `ordered`: integers exactly, floats
/// within a relative 1e-9, as float sums differ in their last bits when scans add in another
/// order.
pub fn same_answer(a: &str, b: &str, ordered: bool) -> bool {
    fn close(a: &serde_json::Value, b: &serde_json::Value) -> bool {
        use serde_json::Value;
        match (a, b) {
            (Value::Number(x), Value::Number(y)) if x.is_f64() || y.is_f64() => {
                let (x, y) = (x.as_f64().unwrap(), y.as_f64().unwrap());
                x == y || (x - y).abs() <= 1e-9 * x.abs().max(y.abs())
            }
            (Value::Array(x), Value::Array(y)) => {
                x.len() == y.len() && x.iter().zip(y).all(|(x, y)| close(x, y))
            }
            _ => a == b,
        }
    }
    let rows = |json: &str| {
        let value: serde_json::Value = serde_json::from_str(json).unwrap();
        let mut rows = value["rows"].as_array().unwrap().clone();
        if !ordered {
            rows.sort_by_key(|row| row.to_string());
        }
        rows
    };
    let (a, b) = (rows(a), rows(b));
    a.len() == b.len() && a.iter().zip(&b).all(|(a, b)| close(a, b))
}

/// Run finaliser `program` in a stream pool, as Workers and `run_native` do, over `streams`, one
/// input port each, every stream ended once fed: its rows, or its error. Every growth it asks
/// for is granted, as Workers grant them.
pub fn run_finaliser(program: &[u8], streams: &[Vec<u8>]) -> Result<Vec<u8>, String> {
    const SLOT: usize = 64 << 10;
    let ports = streams.len() as u32;
    let mut pool = StreamPoolSession::open_graph(
        program,
        PoolPorts {
            inputs: ports,
            outputs: 1,
            slots: Slots {
                input: SLOT,
                output: SLOT,
            },
        },
        1,
        RunParts::Any,
    )
    .map_err(|err| err.to_string())?;
    let mut fed = vec![0; streams.len()];
    let mut ended = vec![false; streams.len()];
    let mut out = Vec::new();
    loop {
        for (port, stream) in streams.iter().enumerate() {
            let at = port as u32;
            if ended[port] || pool.input_free(at) == 0 {
                continue;
            }
            if fed[port] == stream.len() {
                pool.input_end(at).map_err(|err| err.to_string())?;
                ended[port] = true;
                continue;
            }
            let take = SLOT.min(stream.len() - fed[port]);
            // SAFETY: a free slot has `SLOT` writable bytes until `input_commit`.
            let slot = unsafe { std::slice::from_raw_parts_mut(pool.input_ptr(at), take) };
            slot.copy_from_slice(&stream[fed[port]..fed[port] + take]);
            pool.input_commit(at, take as u32)
                .map_err(|err| err.to_string())?;
            fed[port] += take;
        }
        let status = pool.step(100);
        if status & STEP_FAILED != 0 {
            return Err(pool.error().map_or("failed", WcolError::as_str).to_string());
        }
        if status & STEP_SPILL_EXEC != 0 && pool.spill_op() == SPILL_OP_GROW {
            pool.complete_spill(HostAnswer::growth(true))
                .map_err(|err| err.to_string())?;
            continue;
        }
        let bytes = pool.output(0);
        if !bytes.is_empty() {
            out.extend_from_slice(bytes);
            pool.output_release(0).map_err(|err| err.to_string())?;
        } else if status & STEP_FINISHED != 0 {
            return Ok(out);
        }
    }
}
