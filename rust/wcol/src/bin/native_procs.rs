//! ClickBench across processes (`docs/native-host.md` section 9): each query planned for the
//! native host on procs × threads scans, then run by `--procs` processes of `--threads` workers
//! each through `run_procs`; or, with `--host threads`, by one process of procs × threads
//! workers through `run_native`, to tell what processes cost from what their edges cost.
//!
//! ```text
//! cargo run --release -p wcol --features native --bin native_procs -- \
//!     data/hits_subset_500k.parquet --procs 2 --threads 2 [--runs 3] [--memory BYTES] \
//!     [--host procs|threads]
//! ```
//! Queries come on stdin, one `{"name": …, "sql": …}` a line, and each prints one JSON line: its
//! answer and each run's time, with each graph's processes: their tasks and scan units, engine
//! memory (budget, floors, the most reserved) beside resident peak, CPU time, and what their
//! links carried; or why it did not run. With `--host threads`, the one process's engine
//! memory, and its resident peak so far, which only grows.
//!
//! `native_procs --worker <control fd> <peer fds>` is one process of a run, as its coordinator
//! starts it.

use std::fs::File;
use std::io::{BufRead, Write};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::Deserialize;
use serde_json::{json, Map, Value};
use wcol::alloc_track;
use wcol::native_job::{footer, json_body, plan, run_job, run_job_on, writes_table, GraphRun};
use wcol::run_native::{Executor, Source, Threads};
use wcol::run_procs::{run_procs, serve, Placement, Procs, ProcsRun};
use wcol::usage::usage;
use wcol_parquet::Plan;
use wcol_plan::plan::job_plan::PlanRequest;
use wcol_plan::plan::ExecutionPlan;

/// mimalloc, which `native_bench` measures; built with `alloc-track-native`, the counting
/// allocator that wraps it (`wcol::alloc_track`) is the global one instead.
#[cfg(not(feature = "alloc-track-native"))]
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// Workers' batch rows (`plan-dispatch.ts`).
const BATCH_ROWS: u32 = 32_768;
/// Rows an answer may hold, as `native_bench` checks them.
const ROW_CAP: u32 = 100_000;
const USAGE: &str = "usage: native_procs <file.parquet> [--procs N] [--threads N] [--runs N] \
                     [--memory BYTES] [--host procs|threads]";

#[derive(Deserialize)]
struct Query {
    name: String,
    sql: String,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Host {
    Procs,
    Threads,
}

struct Args {
    path: PathBuf,
    procs: u32,
    threads: u32,
    runs: usize,
    budget: Option<u64>,
    host: Host,
}

fn parse_args(args: &[String]) -> Result<Args, String> {
    let mut args = args.iter();
    let (mut path, mut procs, mut threads, mut runs) = (None, 2, 2, 1);
    let (mut budget, mut host) = (None, Host::Procs);
    let number = |value: Option<&String>, flag: &str| {
        value
            .and_then(|v| v.parse::<u64>().ok())
            .ok_or(format!("{flag} needs a number"))
    };
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--procs" => procs = number(args.next(), "--procs")? as u32,
            "--threads" => threads = number(args.next(), "--threads")? as u32,
            "--runs" => runs = number(args.next(), "--runs")? as usize,
            "--memory" => budget = Some(number(args.next(), "--memory")?),
            "--host" => {
                host = match args.next().map(String::as_str) {
                    Some("procs") => Host::Procs,
                    Some("threads") => Host::Threads,
                    _ => return Err("--host is procs or threads".into()),
                }
            }
            _ if path.is_none() => path = Some(PathBuf::from(arg)),
            other => return Err(format!("unexpected argument {other}\n{USAGE}")),
        }
    }
    if procs == 0 || threads == 0 || runs == 0 {
        return Err("--procs, --threads and --runs must be positive".into());
    }
    Ok(Args {
        path: path.ok_or(USAGE)?,
        procs,
        threads,
        runs,
        budget,
        host,
    })
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let done = match args.first().map(String::as_str) {
        Some("--worker") => serve(&args[1..]),
        _ => parse_args(&args).and_then(|args| {
            alloc_track::fit_pages_to_budget(args.budget);
            bench(&args)
        }),
    };
    if let Err(why) = done {
        eprintln!("native_procs: {why}");
        std::process::exit(1);
    }
}

fn bench(args: &Args) -> Result<(), String> {
    let file = File::open(&args.path).map_err(|err| format!("{}: {err}", args.path.display()))?;
    let footer = footer(&file)?;
    let worker = std::env::current_exe().map_err(|err| err.to_string())?;
    let mut out = std::io::stdout().lock();
    for input in std::io::stdin().lock().lines() {
        let input = input.map_err(|err| err.to_string())?;
        if input.trim().is_empty() {
            continue;
        }
        let query: Query = serde_json::from_str(&input).map_err(|err| err.to_string())?;
        let mut line = run_query(&file, &footer, &query.sql, &worker, args);
        line.insert("name".into(), json!(query.name));
        writeln!(out, "{}", Value::Object(line)).map_err(|err| err.to_string())?;
        out.flush().map_err(|err| err.to_string())?;
    }
    Ok(())
}

/// Plan `sql`, run it `args.runs` times on `args.host`, and report: its answer and each run.
fn run_query(
    file: &File,
    footer: &Arc<Plan>,
    sql: &str,
    worker: &std::path::Path,
    args: &Args,
) -> Map<String, Value> {
    let body = json_body("hits", sql, ROW_CAP, None, &Map::new());
    let request = PlanRequest {
        max_nodes: args.procs * args.threads,
        batch_rows: BATCH_ROWS,
        body: &body,
        footers: vec![footer.clone()],
        min_bytes_per_node: None,
        hash_reducers: None,
    };
    let job = match plan(&request) {
        Ok(job) => job,
        Err(why) => return status("not planned", why.to_string()),
    };
    let mut line = status("ok", String::new());
    let mut runs = Vec::with_capacity(args.runs);
    for _ in 0..args.runs {
        let started = Instant::now();
        let ran = match args.host {
            Host::Procs => run_on_procs(&request, &job, worker, args),
            Host::Threads => run_on_threads(file, &request, &job, args),
        };
        match ran {
            Ok((json, mut run)) => {
                run.insert("ms".into(), json!(ms(started.elapsed())));
                runs.push(Value::Object(run));
                line.insert("answer".into(), json!(json));
            }
            Err(why) => return status("failed", why),
        }
    }
    line.remove("why");
    line.insert("runs".into(), Value::Array(runs));
    line
}

fn run_on_procs(
    request: &PlanRequest<'_>,
    job: &wcol_plan::plan::job_plan::JobPlan,
    worker: &std::path::Path,
    args: &Args,
) -> Result<(String, Map<String, Value>), String> {
    let procs = Procs {
        worker,
        processes: args.procs,
        threads: args.threads,
    };
    let sources = [args.path.clone()];
    let budget = args.budget.unwrap_or(u64::MAX);
    let cpu = usage().cpu;
    let mut graphs = Vec::new();
    let ran = run_job_on(request, job, |exec, _| {
        if writes_table(exec) {
            return Err("a step that writes a table runs on one process, not across them".into());
        }
        let ran = run_procs(exec, &sources, &procs, budget).map_err(|err| err.to_string())?;
        graphs.push(procs_graph(exec, &ran));
        Ok(ran)
    })
    .map_err(|err| err.to_string())?;
    let mut run = Map::new();
    run.insert("coordinator_cpu_ms".into(), json!(ms(usage().cpu - cpu)));
    run.insert("graphs".into(), Value::Array(graphs));
    Ok((ran.json, run))
}

/// A graph's processes, each with what it was given and what it measured.
fn procs_graph(exec: &ExecutionPlan, ran: &ProcsRun) -> Value {
    let (tasks, units) = shares(exec, &ran.placement);
    let processes: Vec<Value> = ran
        .processes
        .iter()
        .enumerate()
        .map(|(at, process)| {
            let (memory, traffic) = (&process.memory, &process.traffic);
            json!({
                "tasks": tasks[at],
                "units": units[at],
                "budget_bytes": memory.budget,
                "floor_bytes": memory.floors,
                "host_bytes": memory.host,
                "reserved_peak_bytes": memory.peak,
                "grants": memory.grants,
                "refusals": memory.refusals,
                "transport_bytes": ran.placement.transport[at],
                "resident_peak_bytes": process.resident_peak,
                "run_ms": ms(process.run_time),
                "cpu_ms": ms(process.cpu_time),
                "frames_sent": traffic.frames_sent,
                "bytes_sent": traffic.bytes_sent,
                "credits_sent": traffic.credits_sent,
                "frames_received": traffic.frames_received,
                "bytes_received": traffic.bytes_received,
                "write_ms": ms(traffic.write_time),
                "read_ms": ms(traffic.read_time),
                "socket_writes": traffic.writes,
                "socket_reads": traffic.reads,
                "rings": traffic.rings,
                "writer_sleeps": traffic.sleeps,
                "events": traffic.events,
            })
        })
        .collect();
    json!({ "processes": processes })
}

/// Each process's tasks, and the scan units planned for them.
fn shares(exec: &ExecutionPlan, placement: &Placement) -> (Vec<u32>, Vec<u64>) {
    let count = placement.budgets.len();
    let (mut tasks, mut units) = (vec![0; count], vec![0; count]);
    if let ExecutionPlan::Graph { tasks: planned, .. } = exec {
        for (task, &process) in planned.iter().zip(&placement.process) {
            tasks[process as usize] += 1;
            units[process as usize] += task.work.as_ref().map_or(0, |w| w.own_units.len() as u64);
        }
    }
    (tasks, units)
}

fn run_on_threads(
    file: &File,
    request: &PlanRequest<'_>,
    job: &wcol_plan::plan::job_plan::JobPlan,
    args: &Args,
) -> Result<(String, Map<String, Value>), String> {
    let workers = (args.procs * args.threads) as usize;
    let cpu = usage().cpu;
    let ran = run_job(
        &[Source::File(file)],
        request,
        job,
        Executor::Threads(Threads::new(workers)),
        args.budget,
    )
    .map_err(|why| why.to_string())?;
    let graphs: Vec<Value> = ran.graphs.iter().map(threads_graph).collect();
    let mut run = Map::new();
    let usage = usage();
    run.insert("cpu_ms".into(), json!(ms(usage.cpu - cpu)));
    run.insert(
        "resident_peak_so_far_bytes".into(),
        json!(usage.resident_peak),
    );
    run.insert("graphs".into(), Value::Array(graphs));
    Ok((ran.json, run))
}

fn threads_graph(graph: &GraphRun) -> Value {
    let memory = &graph.run.memory;
    json!({
        "tasks": graph.kinds.len(),
        "budget_bytes": memory.budget,
        "floor_bytes": memory.floors,
        "host_bytes": memory.host,
        "reserved_peak_bytes": memory.peak,
        "grants": memory.grants,
        "refusals": memory.refusals,
    })
}

fn status(status: &str, why: String) -> Map<String, Value> {
    let mut map = Map::new();
    map.insert("status".into(), json!(status));
    map.insert("why".into(), json!(why));
    map
}

fn ms(time: Duration) -> f64 {
    time.as_secs_f64() * 1000.0
}
