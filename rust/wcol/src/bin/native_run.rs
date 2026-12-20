//! Run one SQL query over a Parquet file on the native host (`docs/native-host.md` stage 3).
//!
//! ```text
//! cargo run --release -p wcol --features native --bin native_run -- \
//!     data/hits_subset_500k.parquet 'SELECT COUNT(*) FROM hits' [--threads N] [--nodes N] \
//!     [--table hits] [--memory BYTES]
//! ```
//! The query is planned for the native host on at most `--nodes` scans (default: one a worker)
//! and run on `--threads` workers (default: one a core); `--threads 0` runs the single-thread
//! executor in tier order. A graph runs within `--memory` bytes (default: three quarters of the
//! machine's physical memory): refused before any task opens if its tasks' floors exceed it,
//! and its reducers grow from the rest or spill.
//!
//! The answer prints as the JSON a caller gets, and then the time goes to stderr: from opening
//! the file to the answer written, so it counts reading and parsing the footer, as a process
//! that starts with nothing cached must. ClickBench's entry (`clickbench/wcol`) runs one
//! process a try and reports this time.
//!
//! `native_run --version` prints the crate's version and exits, touching no file: the cold
//! bench (`.github/workflows/cold-bench.yml`) times it as the process's own start.

use std::fs::File;
use std::io::Write;
use std::time::Instant;

use serde_json::Map;
use wcol::native_job::{footer, json_body, plan, run_job};
use wcol::run_native::{Executor, Order, Source, Threads};
use wcol_plan::plan::job_plan::PlanRequest;

/// mimalloc, which `native_bench` measures; built with `alloc-track-native`, the counting
/// allocator that wraps it (`wcol::alloc_track`) is the global one instead.
#[cfg(not(feature = "alloc-track-native"))]
#[global_allocator]
static ALLOCATOR: mimalloc::MiMalloc = mimalloc::MiMalloc;

/// Workers' batch rows (`plan-dispatch.ts`).
const BATCH_ROWS: u32 = 32_768;
/// Rows an answer may hold before it is cut short and marked truncated.
const ROW_CAP: u32 = 100_000;
const USAGE: &str = "usage: native_run <file.parquet> <sql> [--threads N] [--nodes N] \
                     [--table NAME] [--memory BYTES]";

struct Args {
    path: String,
    sql: String,
    table: String,
    threads: usize,
    nodes: u32,
    budget: u64,
}

fn parse_args() -> Result<Args, String> {
    let mut args = std::env::args().skip(1);
    let mut positional = Vec::new();
    let mut table = "hits".to_string();
    let mut threads = std::thread::available_parallelism().map_or(1, |n| n.get());
    let mut nodes = None;
    let mut budget = None;
    let number = |value: Option<String>, flag: &str| {
        value
            .and_then(|v| v.parse::<usize>().ok())
            .ok_or(format!("{flag} needs a number"))
    };
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--threads" => threads = number(args.next(), "--threads")?,
            "--nodes" => nodes = Some(number(args.next(), "--nodes")? as u32),
            "--table" => table = args.next().ok_or("--table needs a name")?,
            "--memory" => budget = Some(number(args.next(), "--memory")? as u64),
            _ => positional.push(arg),
        }
    }
    let [path, sql]: [String; 2] = positional.try_into().map_err(|_| USAGE.to_string())?;
    let nodes = nodes.unwrap_or(threads.max(1) as u32);
    if nodes == 0 {
        return Err("--nodes must be positive".into());
    }
    let budget = match budget {
        Some(budget) => budget,
        None => default_budget()?,
    };
    Ok(Args {
        path,
        sql,
        table,
        threads,
        nodes,
        budget,
    })
}

/// Three quarters of the machine's physical memory: the budget unless `--memory` gives one. The
/// rest is for what the budget does not count (stacks, the allocator's free pages, the footer),
/// the page cache that holds the file, and the OS; DuckDB's default `memory_limit` is 80%.
fn default_budget() -> Result<u64, String> {
    // SAFETY: `sysconf` only reads the system's configuration.
    let (pages, page) = unsafe {
        (
            libc::sysconf(libc::_SC_PHYS_PAGES),
            libc::sysconf(libc::_SC_PAGESIZE),
        )
    };
    match (u64::try_from(pages), u64::try_from(page)) {
        (Ok(pages), Ok(page)) if pages > 0 && page > 0 => Ok(pages.saturating_mul(page) / 4 * 3),
        _ => Err("cannot read the machine's memory: give --memory".into()),
    }
}

/// Run the query and write its answer to `out`, then its time to stderr.
fn run(args: &Args, out: &mut impl Write) -> Result<(), String> {
    let started = Instant::now();
    let file = File::open(&args.path).map_err(|err| format!("{}: {err}", args.path))?;
    let body = json_body(&args.table, &args.sql, ROW_CAP, &Map::new());
    let request = PlanRequest {
        max_nodes: args.nodes,
        batch_rows: BATCH_ROWS,
        body: &body,
        footers: vec![footer(&file).map_err(|why| format!("{}: {why}", args.path))?],
        min_bytes_per_node: None,
        hash_reducers: None,
    };
    let executor = match args.threads {
        0 => Executor::Single(Order::Tiers),
        workers => Executor::Threads(Threads::new(workers)),
    };
    let job = plan(&request).map_err(|why| why.to_string())?;
    let ran = run_job(
        &[Source::File(&file)],
        &request,
        &job,
        executor,
        Some(args.budget),
    )
    .map_err(|why| why.to_string())?;
    writeln!(out, "{}", ran.json)
        .and_then(|()| out.flush())
        .map_err(|err| format!("writing the answer: {err}"))?;
    let ms = started.elapsed().as_secs_f64() * 1000.0;
    let tasks: usize = ran.graphs.iter().map(|graph| graph.kinds.len()).sum();
    let on = match args.threads {
        0 => "one thread".to_string(),
        workers => format!("{workers} workers"),
    };
    eprintln!("{ms:.1} ms, {tasks} tasks on {on}");
    Ok(())
}

fn main() {
    if std::env::args().nth(1).as_deref() == Some("--version") {
        println!("native_run {}", env!("CARGO_PKG_VERSION"));
        return;
    }
    let ran = parse_args().and_then(|args| run(&args, &mut std::io::stdout().lock()));
    if let Err(why) = ran {
        eprintln!("{why}");
        std::process::exit(1);
    }
}
