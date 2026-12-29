//! ClickBench natively (`docs/native-host.md` stages 0 and 4): each query planned for the
//! native host and run through `run_native` (`wcol::native_job`), its scans reading the file by
//! byte range, on one thread in tier order or on a pool of workers.
//!
//! ```text
//! cargo run --release -p wcol --features native,alloc-track-native --bin native_bench -- \
//!     data/hits_subset_500k.parquet --runs 3 --nodes 1 [--threads 4] [--io 2] \
//!     [--hints '{"hashReducers": 4}'] [--memory BYTES] [--reread-footer] [--instructions]
//! ```
//! `--threads N` runs the threaded executor on N workers, its reads and spill ops on `--io`
//! I/O threads (the executor's default without it); without `--threads`, or with 0, the
//! single-thread executor runs. `--hints` adds planner hints to each job's body, as a job
//! request would carry them. With `--memory`, a graph runs within it: refused before any task
//! opens if its tasks' floors exceed it, and its reducers grow from the rest or spill.
//! The process reads and parses the file's footer once and keeps it for every run, as a
//! long-lived host does; with `--reread-footer` every run reads and parses it again, as a
//! process started for each run would.
//! With `--instructions` each query has its counted run and no timed one, and every zeroed
//! allocation is cleared ([`alloc_track::clear_zeroed`]): the speed gate's run under cachegrind.
//! Queries come on stdin, one `{"name": …, "sql": …}` a line, and each prints one JSON line:
//! its answer, the refusal, or the error that stopped it.
//!
//! - **`counted`, from one run of each query that counts every allocation,** before any timed
//!   run: peak engine memory (live heap above the run's start), allocations, and the heap each
//!   task's session took at open. Counting then stops for the rest of the process
//!   ([`alloc_track::stop_counting`]), since it costs each allocation a microsecond on ten
//!   threads at once.
//! - **`counted.process`, the process's memory over that run as the OS counts it,** sampled
//!   every millisecond, apart from engine memory:
//!   - the physical footprint, the process measure: at the run's start, at its peak, and the
//!     engine's bytes at that peak. The footprint above the engine's bytes there is the
//!     margin: the process before the run (binary, footer, plan), the allocator's own overhead
//!     and thread stacks, less engine memory not yet touched;
//!   - resident pages, at the run's start and at their peak, and the reclaimable pages at that
//!     peak (resident less footprint): pages the allocator has freed, which the OS takes back
//!     only when it needs them, so resident does not fall when the engine frees.
//!
//!   `null` where the OS does not say: only macOS's is read.
//! - **`runs`, each timed with counting off:** its time, the process's CPU time, floors, the
//!   most the host reserved, growths granted and refused, spilled bytes, the time tasks waited
//!   on their spill puts and reads, workers' idle time,
//!   and where the time went: taking the footer and planning, opening the sessions, the tasks'
//!   passes by kind, the host's copies on their edges included, and the rest (scheduling, reads, spill, sinks).
//!   Each run plans, from the footer the process read and parsed when it started, before any
//!   run, as DuckDB's executions in one process share their Parquet metadata under
//!   `parquet_metadata_cache`.
//!
//! `scripts/native-bench.ts` checks the answers against DuckDB and times it.

#![warn(clippy::unwrap_used)]

#[path = "native_bench/timing.rs"]
mod timing;

use std::fs::File;
use std::io::{BufRead, Write};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{json, Map, Value};
use wcol::native_job::{footer, json_job, plan, run_job, NativeTable, Runner, LOCAL_GRAPH_ROWS};
use wcol::query::BATCH_ROWS;
use wcol_data::error::ErrorClass;
use wcol_host::alloc_track;
use wcol_host::run_native::{Executor, Order, Source, TaskRun, Threads};
use wcol_host::usage::usage;
use wcol_parquet::Plan;
use wcol_plan::plan::job::{parse_hints, Host, Job, PlannerHints};
use wcol_plan::plan::job_plan::PlanRequest;
use wcol_plan::plan::TableFile;

use timing::{ms, timing};

/// Rows an answer may hold, so a checked answer is never cut short (the ladder's oracle cap).
const ROW_CAP: u32 = 100_000;
/// How often the counted run samples the process's memory.
const SAMPLE_EVERY: Duration = Duration::from_millis(1);

struct Query {
    name: String,
    sql: String,
}

impl Query {
    /// A line of stdin: `{"name": …, "sql": …}`.
    fn parse(line: &str) -> Option<Self> {
        let query: Value = serde_json::from_str(line).ok()?;
        let field = |name: &str| Some(query.get(name)?.as_str()?.to_owned());
        Some(Self {
            name: field("name")?,
            sql: field("sql")?,
        })
    }
}

struct Args {
    path: String,
    runs: usize,
    nodes: u32,
    executor: Executor,
    /// The jobs' hints: the native host's, its budget, and what `--hints` adds.
    hints: PlannerHints,
    budget: Option<u64>,
    reread_footer: bool,
    /// The process's instructions are counted: no timed runs.
    instructions: bool,
}

impl Args {
    /// What a query of `sources` runs on.
    fn runner<'a>(&self, sources: &'a [Source<'a>]) -> Runner<'a> {
        Runner {
            memory: self.budget.unwrap_or(u64::MAX),
            ..Runner::new(sources, self.executor)
        }
    }
}

fn parse_args() -> Result<Args, String> {
    let mut args = std::env::args().skip(1);
    let mut path = None;
    let mut runs = 3;
    let mut nodes = 1;
    let mut workers = 0;
    let mut io = None;
    let mut hints = PlannerHints::default();
    let mut budget = None;
    let mut reread_footer = false;
    let mut instructions = false;
    let number = |value: Option<String>, flag: &str| {
        value
            .and_then(|v| v.parse().ok())
            .ok_or(format!("{flag} needs a number"))
    };
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--runs" => runs = number(args.next(), "--runs")?,
            "--nodes" => {
                nodes = u32::try_from(number(args.next(), "--nodes")?)
                    .map_err(|_| format!("--nodes is at most {}", u32::MAX))?;
            }
            "--threads" => workers = number(args.next(), "--threads")?,
            "--io" => io = Some(number(args.next(), "--io")?),
            "--memory" => budget = Some(number(args.next(), "--memory")? as u64),
            "--reread-footer" => reread_footer = true,
            "--instructions" => instructions = true,
            "--hints" => {
                let given: Map<String, Value> = args
                    .next()
                    .and_then(|v| serde_json::from_str(&v).ok())
                    .ok_or("--hints needs a JSON object")?;
                hints = parse_hints(&Value::Object(given)).map_err(|why| why.to_string())?;
            }
            _ if path.is_none() => path = Some(arg),
            other => return Err(format!("unexpected argument {other}")),
        }
    }
    if runs == 0 || nodes == 0 || io == Some(0) {
        return Err("--runs, --nodes and --io must be positive".into());
    }
    let path = path.ok_or(
        "usage: native_bench <file.parquet> [--runs N] [--nodes N] [--threads N] [--io N] \
         [--hints JSON] [--memory BYTES] [--reread-footer] [--instructions]",
    )?;
    let executor = match workers {
        0 => Executor::Single(Order::Tiers),
        workers => {
            let mut threads = Threads::new(workers);
            threads.io = io.unwrap_or(threads.io);
            Executor::Threads(threads)
        }
    };
    Ok(Args {
        path,
        runs: if instructions { 0 } else { runs },
        nodes,
        executor,
        hints: PlannerHints {
            host: Host::Native,
            graph_rows: Some(LOCAL_GRAPH_ROWS),
            threads: u32::try_from(executor.workers()).ok(),
            memory_bytes: budget.or(hints.memory_bytes).filter(|&bytes| bytes > 0),
            ..hints
        },
        budget,
        reread_footer,
        instructions,
    })
}

fn main() {
    let args = parse_args().unwrap_or_else(|why| {
        eprintln!("{why}");
        std::process::exit(2);
    });
    alloc_track::fit_pages(args.budget);
    if args.instructions {
        alloc_track::clear_zeroed();
    }
    let file = File::open(&args.path).unwrap_or_else(|err| {
        eprintln!("{}: {err}", args.path);
        std::process::exit(2);
    });
    let first = footer(&file).unwrap_or_else(|why| {
        eprintln!("{}: {why}", args.path);
        std::process::exit(2);
    });
    let kept = (!args.reread_footer).then_some(first);
    let queries: Vec<Query> = std::io::stdin()
        .lock()
        .lines()
        .map(|input| input.expect("stdin"))
        .filter(|input| !input.trim().is_empty())
        .map(|input| Query::parse(&input).expect("a {name, sql} line"))
        .collect();
    // Every query's counted run comes first: once counting stops, it cannot start again.
    let counted: Vec<_> = queries
        .iter()
        .map(|query| counted(&file, kept.as_ref(), &query.sql, &args))
        .collect();
    alloc_track::stop_counting();
    let mut out = std::io::stdout().lock();
    for (query, counted) in queries.iter().zip(counted) {
        let (mut report, answer) = match counted {
            Ok(counted) => timed(&file, kept.as_ref(), counted, &args),
            Err(report) => (report, None),
        };
        report.insert("name".into(), json!(query.name));
        writeln!(out, "{}", line(report, answer.as_deref())).expect("stdout");
        out.flush().expect("stdout");
    }
}

/// A query's line. The answer goes in as the host printed it: parsed again, its floats could
/// round differently (serde_json's default parser is not exact), and the check is of the
/// host's own text.
fn line(report: Map<String, Value>, answer: Option<&str>) -> String {
    let head = Value::Object(report).to_string();
    match answer {
        Some(answer) => format!("{},\"answer\":{answer}}}", &head[..head.len() - 1]),
        None => head,
    }
}

/// A query planned, and its counted run: what it allocated, and its answer's JSON.
struct Counted {
    job: Job,
    plan_ms: f64,
    memory: Value,
    answer: String,
}

/// The plan request for `job` over the file whose footer is `footer`.
fn request(job: Job, footer: Arc<Plan>, args: &Args) -> PlanRequest {
    PlanRequest {
        max_nodes: args.nodes,
        batch_rows: BATCH_ROWS,
        job,
        files: vec![TableFile::Parquet(footer)],
        iceberg: Vec::new(),
        append: None,
        statistics: Vec::new(),
        min_bytes_per_node: None,
        hash_reducers: None,
    }
}

/// The footer a run plans from: the one `kept`, else read from `file` again.
fn run_footer(file: &File, kept: Option<&Arc<Plan>>) -> Result<Arc<Plan>, String> {
    let read = || footer(file).map_err(|why| why.to_string());
    kept.map_or_else(read, |kept| Ok(Arc::clone(kept)))
}

/// Plan `sql` over `file`, whose footer is `kept` or read again, and run it once, counting its
/// allocations; or the report of why it did not run.
fn counted(
    file: &File,
    kept: Option<&Arc<Plan>>,
    sql: &str,
    args: &Args,
) -> Result<Counted, Map<String, Value>> {
    let job = json_job(&[NativeTable::one("hits")], sql, ROW_CAP, args.hints);
    let footer = run_footer(file, kept).map_err(|why| report("run failed", why))?;
    let request = request(job, footer, args);
    let planning = Instant::now();
    let planned = plan(&request);
    let plan_ms = ms(planning.elapsed());
    let job = match planned {
        Ok(job) => job,
        // A query WCOL refuses is listed, not failed.
        Err(why) => {
            let status = match why.class() {
                ErrorClass::Refused => "refused",
                ErrorClass::BadInput | ErrorClass::Retryable | ErrorClass::Bug => "plan failed",
            };
            return Err(report(status, why.to_string()));
        }
    };
    let ((ran, before, after), process) = sampled(|| {
        alloc_track::reset_peak();
        let before = alloc_track::snapshot();
        let ran = run_job(&args.runner(&[Source::File(file)]), &request, &job);
        (ran, before, alloc_track::snapshot())
    });
    let ran = ran.map_err(|why| report("run failed", why.to_string()))?;
    let per_task = |field: fn(&TaskRun) -> u64| -> Vec<u64> {
        (ran.graphs.iter())
            .flat_map(|graph| graph.run.tasks.iter().map(field))
            .collect()
    };
    // Every byte the engine allocates is counted in a reservation: a task's floor and grants,
    // or the host's own. A job's peak past its graphs' reservations, and past its answer, which
    // this program keeps whole, twice over while a buffer of it grows, is memory none counted.
    let peak = after.peak_bytes.saturating_sub(before.live_bytes) as u64;
    let reserved = ran.graphs.iter().map(|graph| graph.run.memory.peak).max();
    let answer = 2 * ran.json.capacity() as u64;
    if let Some(reserved) = reserved.filter(|&reserved| peak > reserved + answer) {
        let why = format!("the engine's peak, {peak} bytes, passed the {reserved} reserved and {answer} for its answer");
        return Err(report("run failed", why));
    }
    let memory = json!({
        "peak_bytes": peak,
        "allocations": after.allocations - before.allocations,
        "task_open_bytes": per_task(|task| task.open_bytes),
        "task_heap_bytes": per_task(|task| task.heap_bytes),
        "task_held_bytes": per_task(|task| task.held_bytes),
        "process": process.map(|process| process.json(before.live_bytes)),
    });
    Ok(Counted {
        job: request.job,
        plan_ms,
        memory,
        answer: ran.json,
    })
}

/// Run a counted query `args.runs` times more, counting off, each run taking the footer
/// ([`run_footer`]) and planning: the report, and the answer's JSON.
fn timed(
    file: &File,
    kept: Option<&Arc<Plan>>,
    counted: Counted,
    args: &Args,
) -> (Map<String, Value>, Option<String>) {
    let mut runs = Vec::with_capacity(args.runs);
    for _ in 0..args.runs {
        let (started, cpu, paged) = (Instant::now(), usage().cpu, paging());
        let footer = match run_footer(file, kept) {
            Ok(footer) => footer,
            Err(why) => return (report("run failed", why), None),
        };
        let request = request(counted.job.clone(), footer, args);
        let job = match plan(&request) {
            Ok(job) => job,
            Err(why) => return (report("plan failed", why.to_string()), None),
        };
        let planned = started.elapsed();
        let ran = match run_job(&args.runner(&[Source::File(file)]), &request, &job) {
            Ok(ran) => ran,
            Err(why) => return (report("run failed", why.to_string()), None),
        };
        let (wall, cpu) = (started.elapsed(), usage().cpu.saturating_sub(cpu));
        let mut timed = timing(wall, planned, &ran.graphs);
        timed["cpu_ms"] = json!(ms(cpu));
        timed["paging"] = paged
            .zip(paging())
            .map_or(Value::Null, |(at, to)| to.since(at));
        runs.push(timed);
    }
    let mut done = Map::new();
    done.insert("status".into(), json!("ok"));
    done.insert("plan_ms".into(), json!(counted.plan_ms));
    done.insert("counted".into(), counted.memory);
    done.insert("runs".into(), Value::Array(runs));
    (done, Some(counted.answer))
}

/// The process's memory over a run, as the OS counts it: the physical footprint, and resident
/// pages, which also hold the pages the allocator has freed and the OS may take back.
#[derive(Clone, Copy, Debug, Default)]
struct Process {
    footprint_start: u64,
    footprint_peak: u64,
    /// The live heap at the sample of highest footprint.
    live_at_footprint_peak: usize,
    resident_start: u64,
    resident_peak: u64,
    /// The footprint at the sample of highest resident.
    footprint_at_resident_peak: u64,
}

impl Process {
    fn sample(&mut self, now: OsMemory) {
        if now.footprint > self.footprint_peak {
            self.footprint_peak = now.footprint;
            self.live_at_footprint_peak = alloc_track::snapshot().live_bytes;
        }
        if now.resident > self.resident_peak {
            self.resident_peak = now.resident;
            self.footprint_at_resident_peak = now.footprint;
        }
    }

    /// The report, with engine bytes counted above `live_before`, the heap at the run's start.
    fn json(&self, live_before: usize) -> Value {
        json!({
            "footprint_start_bytes": self.footprint_start,
            "footprint_peak_bytes": self.footprint_peak,
            "engine_at_footprint_peak_bytes":
                self.live_at_footprint_peak.saturating_sub(live_before),
            "resident_start_bytes": self.resident_start,
            "resident_peak_bytes": self.resident_peak,
            "reclaimable_at_resident_peak_bytes":
                self.resident_peak.saturating_sub(self.footprint_at_resident_peak),
        })
    }
}

/// Run `work` while another thread samples the process's memory every [`SAMPLE_EVERY`], and
/// once more when it ends: `None` where the OS does not say.
fn sampled<T>(work: impl FnOnce() -> T) -> (T, Option<Process>) {
    let Some(start) = os_memory() else {
        return (work(), None);
    };
    let done = AtomicBool::new(false);
    let (out, process) = std::thread::scope(|scope| {
        let sampler = scope.spawn(|| {
            let mut process = Process {
                footprint_start: start.footprint,
                resident_start: start.resident,
                ..Process::default()
            };
            while !done.load(Ordering::Relaxed) {
                os_memory().into_iter().for_each(|now| process.sample(now));
                std::thread::sleep(SAMPLE_EVERY);
            }
            process
        });
        let out = {
            let _stop = Stop(&done);
            work()
        };
        (out, sampler.join())
    });
    let process = process.ok().map(|mut process| {
        os_memory().into_iter().for_each(|now| process.sample(now));
        process
    });
    (out, process)
}

/// Sets its flag when dropped, so the sampler stops, and the scope ends, even if the run panics.
struct Stop<'a>(&'a AtomicBool);

impl Drop for Stop<'_> {
    fn drop(&mut self) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// The process's memory in bytes, as the OS counts it.
#[derive(Clone, Copy)]
struct OsMemory {
    resident: u64,
    footprint: u64,
}

#[cfg(target_os = "macos")]
fn os_memory() -> Option<OsMemory> {
    // SAFETY: `proc_pid_rusage` only writes the struct it is given, and zeroes are a valid one.
    let info = unsafe {
        let mut info: libc::rusage_info_v4 = std::mem::zeroed();
        let buffer = (&mut info as *mut libc::rusage_info_v4).cast();
        (libc::proc_pid_rusage(libc::getpid(), libc::RUSAGE_INFO_V4, buffer) == 0).then_some(info)
    }?;
    Some(OsMemory {
        resident: info.ri_resident_size,
        footprint: info.ri_phys_footprint,
    })
}

#[cfg(not(target_os = "macos"))]
fn os_memory() -> Option<OsMemory> {
    None
}

/// The machine's paging counters by name, in pages: every process's paging moves them, so a run's
/// deltas say what the machine was doing while it ran, not what the run cost.
#[derive(Clone, Copy)]
struct Paging([(&'static str, u64); 6]);

impl Paging {
    fn since(&self, at: Paging) -> Value {
        let deltas = self.0.iter().zip(at.0);
        Value::Object(
            deltas
                .map(|(&(name, to), (_, at))| (name.to_string(), json!(to.saturating_sub(at))))
                .collect(),
        )
    }
}

#[cfg(target_os = "macos")]
fn paging() -> Option<Paging> {
    // SAFETY: `host_statistics64` writes at most `count` words of the struct it is given, and
    // zeroes are a valid one. The host port is this task's own.
    let s = unsafe {
        let mut s: libc::vm_statistics64 = std::mem::zeroed();
        let mut count = libc::HOST_VM_INFO64_COUNT;
        #[expect(
            deprecated,
            reason = "deprecated in libc for the mach2 crate, which this crate does not use"
        )]
        let host = libc::mach_host_self();
        let out = (&mut s as *mut libc::vm_statistics64).cast();
        let read = libc::host_statistics64(host, libc::HOST_VM_INFO64, out, &mut count);
        (read == libc::KERN_SUCCESS).then_some(s)
    }?;
    Some(Paging([
        ("pageins", s.pageins),
        ("pageouts", s.pageouts),
        ("compressions", s.compressions),
        ("decompressions", s.decompressions),
        ("swapins", s.swapins),
        ("swapouts", s.swapouts),
    ]))
}

#[cfg(not(target_os = "macos"))]
fn paging() -> Option<Paging> {
    None
}

fn report(status: &str, why: String) -> Map<String, Value> {
    let mut map = Map::new();
    map.insert("status".into(), json!(status));
    map.insert("why".into(), json!(why));
    map
}
