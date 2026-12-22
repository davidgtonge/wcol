//! Run one SQL query over a Parquet file on the native host (`docs/native-host.md` stage 3).
//!
//! ```text
//! cargo run --release -p wcol --features native --bin native_run -- \
//!     data/hits_subset_500k.parquet 'SELECT COUNT(*) FROM hits' [--threads N] [--nodes N] \
//!     [--table hits] [--memory BYTES]
//! ```
//! The query is planned for the native host on at most `--nodes` scans (default:
//! `native_job::default_scans`, one a worker up to the host's 128 input streams) and run on
//! `--threads` workers (default: one a core); `--threads 0` runs the single-thread
//! executor in tier order. A graph runs within `--memory` bytes (default: three quarters of the
//! memory it may use, or all but 1 GiB past 4 GiB, `budget_of`): refused before any task opens
//! if its tasks' floors exceed it, and its reducers grow from the rest or spill.
//!
//! The answer prints as the JSON a caller gets, and then the time goes to stderr: from opening
//! the file to the answer written, so it counts reading and parsing the footer, as a process
//! that starts with nothing cached must. ClickBench's entry (`clickbench/wcol`) runs one
//! process a try and reports this time.

use std::fs::File;
use std::io::Write;
use std::time::Instant;

use serde_json::Map;
use wcol::alloc_track;
use wcol::native_job::{default_scans, footer, json_body, plan, run_job};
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
    let nodes = nodes.unwrap_or(default_scans(threads));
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

/// The budget unless `--memory` gives one: `budget_of` the memory this process may use, the
/// machine's physical memory or its cgroup's `memory.max` where that is less.
fn default_budget() -> Result<u64, String> {
    let physical = physical_memory().ok_or("cannot read the machine's memory: give --memory")?;
    Ok(budget_of(
        cgroup_limit().map_or(physical, |limit| limit.min(physical)),
    ))
}

/// The machine's physical memory in bytes, or `None` where the system does not say.
#[cfg(unix)]
fn physical_memory() -> Option<u64> {
    // SAFETY: `sysconf` only reads the system's configuration.
    let (pages, page) = unsafe {
        (
            libc::sysconf(libc::_SC_PHYS_PAGES),
            libc::sysconf(libc::_SC_PAGESIZE),
        )
    };
    let bytes = u64::try_from(pages)
        .ok()?
        .checked_mul(u64::try_from(page).ok()?)?;
    (bytes > 0).then_some(bytes)
}

#[cfg(windows)]
fn physical_memory() -> Option<u64> {
    /// `MEMORYSTATUSEX`: its size, the percentage in use, then seven sizes in bytes, physical
    /// memory's first.
    #[repr(C)]
    struct MemoryStatus {
        size: u32,
        load: u32,
        bytes: [u64; 7],
    }
    #[link(name = "kernel32")]
    extern "system" {
        fn GlobalMemoryStatusEx(status: *mut MemoryStatus) -> i32;
    }
    let mut status = MemoryStatus {
        size: std::mem::size_of::<MemoryStatus>() as u32,
        load: 0,
        bytes: [0; 7],
    };
    // SAFETY: the call only fills the struct, whose layout and size are what it expects.
    let filled = unsafe { GlobalMemoryStatusEx(&mut status) } != 0;
    filled.then_some(status.bytes[0])
}

/// Three quarters of `limit`, or all but 1 GiB of it where that is more (past 4 GiB). The rest is
/// for what the budget does not count (stacks, the allocator's free pages and huge pages, the
/// footer), the page cache that holds the file, and the OS: under cgroup limits that came to at
/// most about 125 MiB up to 4 GiB, and huge pages added 100–200 MiB past it, so a fixed 1 GiB
/// covers a large machine without leaving a quarter of it idle.
fn budget_of(limit: u64) -> u64 {
    (limit / 4 * 3).max(limit.saturating_sub(1 << 30))
}

/// This process's cgroup v2 `memory.max`, if it has one: `None` on cgroup v1, outside Linux, or
/// where it is `max`.
fn cgroup_limit() -> Option<u64> {
    let cgroups = std::fs::read_to_string("/proc/self/cgroup").ok()?;
    let path = cgroups.lines().find_map(|line| line.strip_prefix("0::"))?;
    std::fs::read_to_string(format!("/sys/fs/cgroup{path}/memory.max"))
        .ok()?
        .trim()
        .parse()
        .ok()
}

/// Run the query and write its answer to `out`, then its time to stderr.
fn run(args: &Args, out: &mut impl Write) -> Result<(), String> {
    let started = Instant::now();
    let file = File::open(&args.path).map_err(|err| format!("{}: {err}", args.path))?;
    let body = json_body(
        &args.table,
        &args.sql,
        ROW_CAP,
        Some(args.budget),
        &Map::new(),
    );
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
    let ran = parse_args().and_then(|args| {
        alloc_track::fit_pages_to_budget(Some(args.budget));
        run(&args, &mut std::io::stdout().lock())
    });
    if let Err(why) = ran {
        eprintln!("{why}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::budget_of;

    const GIB: u64 = 1 << 30;

    #[test]
    fn budget_is_three_quarters_up_to_4_gib_then_all_but_1_gib() {
        assert_eq!(budget_of(GIB), 3 * GIB / 4);
        assert_eq!(budget_of(2 * GIB), 3 * GIB / 2);
        assert_eq!(budget_of(4 * GIB), 3 * GIB);
        assert_eq!(budget_of(8 * GIB), 7 * GIB);
        assert_eq!(budget_of(32 * GIB), 31 * GIB);
        assert_eq!(budget_of(0), 0);
    }
}
