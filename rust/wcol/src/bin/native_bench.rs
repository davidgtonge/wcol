//! ClickBench natively (`docs/native-host.md` stages 0 and 4): each query planned for the
//! native host and run through `run_native` (`wcol::native_job`), its scans reading the file by
//! byte range, on one thread in tier order or on a pool of workers. The footer is read once.
//!
//! ```text
//! cargo run --release -p wcol --features native,alloc-track-native --bin native_bench -- \
//!     data/hits_subset_500k.parquet --runs 3 --nodes 1 [--threads 4] [--io 2] \
//!     [--hints '{"hashReducers": 4}'] [--memory BYTES]
//! ```
//! `--threads N` runs the threaded executor on N workers, its reads and spill ops on `--io`
//! I/O threads (the executor's default without it); without `--threads`, or with 0, the
//! single-thread executor runs. `--hints` adds planner hints to each job's body, as a job
//! request would carry them. With `--memory`, a graph runs within it: refused before any task
//! opens if its tasks' floors exceed it, and its reducers grow from the rest or spill.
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
//!   and where the time went: opening the sessions, steps by task kind, the host's copies on
//!   edges, and the rest (scheduling, reads, spill, sinks).
//!
//! `scripts/native-bench.ts` checks the answers against DuckDB and times it.

use std::fs::File;
use std::io::{BufRead, Write};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use serde::Deserialize;
use serde_json::{json, Map, Value};
use wcol::alloc_track;
use wcol::native_job::{footer, json_body, plan, run_job, GraphRun};
use wcol::run_native::{Executor, Memory, NativeRun, Order, Source, Threads};
use wcol::usage::usage;
use wcol_data::error::ErrorClass;
use wcol_parquet::Plan;
use wcol_plan::plan::job_plan::{JobPlan, PlanRequest};

/// Workers' batch rows (`plan-dispatch.ts`).
const BATCH_ROWS: u32 = 32_768;
/// Rows an answer may hold, so a checked answer is never cut short (the ladder's oracle cap).
const ROW_CAP: u32 = 100_000;
/// How often the counted run samples the process's memory.
const SAMPLE_EVERY: Duration = Duration::from_millis(1);

#[derive(Deserialize)]
struct Query {
    name: String,
    sql: String,
}

struct Args {
    path: String,
    runs: usize,
    nodes: u32,
    executor: Executor,
    hints: Map<String, Value>,
    budget: Option<u64>,
    /// `--cold`: no counted run, and each run's time includes planning, the first run's also
    /// the footer's read and parse: a query as a fresh process, or a server's first, sees it.
    cold: bool,
}

fn parse_args() -> Result<Args, String> {
    let mut args = std::env::args().skip(1);
    let mut path = None;
    let mut runs = 3;
    let mut nodes = 1;
    let mut workers = 0;
    let mut io = None;
    let mut hints = Map::new();
    let mut budget = None;
    let mut cold = false;
    let number = |value: Option<String>, flag: &str| {
        value
            .and_then(|v| v.parse().ok())
            .ok_or(format!("{flag} needs a number"))
    };
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--runs" => runs = number(args.next(), "--runs")?,
            "--nodes" => nodes = number(args.next(), "--nodes")? as u32,
            "--threads" => workers = number(args.next(), "--threads")?,
            "--io" => io = Some(number(args.next(), "--io")?),
            "--memory" => budget = Some(number(args.next(), "--memory")? as u64),
            "--cold" => cold = true,
            "--hints" => {
                hints = args
                    .next()
                    .and_then(|v| serde_json::from_str(&v).ok())
                    .ok_or("--hints needs a JSON object")?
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
         [--hints JSON] [--memory BYTES]",
    )?;
    let executor = match workers {
        0 => Executor::Single(Order::Tiers),
        workers => {
            let threads = Threads::new(workers);
            Executor::Threads(Threads {
                io: io.unwrap_or(threads.io),
                ..threads
            })
        }
    };
    Ok(Args {
        path,
        runs,
        nodes,
        executor,
        hints,
        budget,
        cold,
    })
}

fn main() {
    let args = parse_args().unwrap_or_else(|why| {
        eprintln!("{why}");
        std::process::exit(2);
    });
    let file = File::open(&args.path).unwrap_or_else(|err| {
        eprintln!("{}: {err}", args.path);
        std::process::exit(2);
    });
    if args.cold {
        return cold_main(&file, &args);
    }
    let footer = footer(&file).unwrap_or_else(|why| {
        eprintln!("{}: {why}", args.path);
        std::process::exit(2);
    });
    let queries: Vec<Query> = std::io::stdin()
        .lock()
        .lines()
        .map(|input| input.expect("stdin"))
        .filter(|input| !input.trim().is_empty())
        .map(|input| serde_json::from_str(&input).expect("a {name, sql} line"))
        .collect();
    // Every query's counted run comes first: once counting stops, it cannot start again.
    let counted: Vec<_> = queries
        .iter()
        .map(|query| counted(&file, &footer, &query.sql, &args))
        .collect();
    alloc_track::stop_counting();
    let mut out = std::io::stdout().lock();
    for (query, counted) in queries.iter().zip(counted) {
        let (mut report, answer) = match counted {
            Ok(counted) => timed(&file, &footer, counted, &args),
            Err(report) => (report, None),
        };
        report.insert("name".into(), json!(query.name));
        writeln!(out, "{}", line(report, answer.as_deref())).expect("stdout");
        out.flush().expect("stdout");
    }
}

/// `--cold`: each query's runs, timed from before its plan, the first from before the footer's
/// read; the footer is then kept for the process's later runs and queries, as a server would.
fn cold_main(file: &File, args: &Args) {
    alloc_track::stop_counting();
    let mut kept: Option<Plan> = None;
    let mut out = std::io::stdout().lock();
    for input in std::io::stdin().lock().lines() {
        let input = input.expect("stdin");
        if input.trim().is_empty() {
            continue;
        }
        let query: Query = serde_json::from_str(&input).expect("a {name, sql} line");
        let (mut report, answer) = cold_runs(file, &mut kept, &query.sql, args);
        report.insert("name".into(), json!(query.name));
        writeln!(out, "{}", line(report, answer.as_deref())).expect("stdout");
        out.flush().expect("stdout");
    }
}

fn cold_runs(
    file: &File,
    kept: &mut Option<Plan>,
    sql: &str,
    args: &Args,
) -> (Map<String, Value>, Option<String>) {
    let body = json_body("hits", sql, ROW_CAP, &args.hints);
    let mut runs = Vec::with_capacity(args.runs);
    let mut answer = None;
    for _ in 0..args.runs {
        let (started, at) = (Instant::now(), Rusage::now());
        if kept.is_none() {
            match footer(file) {
                Ok(footer) => *kept = Some(footer),
                Err(why) => return (report("run failed", why), None),
            }
        }
        let footer_ms = ms(started.elapsed());
        let request = request(&body, kept.as_ref().expect("read above"), args);
        let job = match plan(&request) {
            Ok(job) => job,
            Err(why) => return (report("plan failed", why.to_string()), None),
        };
        let plan_ms = ms(started.elapsed()) - footer_ms;
        let ran = match run_job(
            &[Source::File(file)],
            &request,
            &job,
            args.executor,
            args.budget,
        ) {
            Ok(ran) => ran,
            Err(why) => return (report("run failed", why), None),
        };
        let mut timed = timing(started.elapsed(), &ran.graphs);
        timed["footer_ms"] = json!(footer_ms);
        timed["plan_ms"] = json!(plan_ms);
        timed["rusage"] = Rusage::now().since(&at);
        answer = Some(ran.json);
        runs.push(timed);
    }
    let mut done = Map::new();
    done.insert("status".into(), json!("ok"));
    done.insert("runs".into(), Value::Array(runs));
    (done, answer)
}

/// This process's CPU time by mode, page faults and context switches (`getrusage`).
struct Rusage(libc::rusage);

impl Rusage {
    fn now() -> Self {
        // SAFETY: `getrusage` only writes the struct it is given, and zeroes are a valid one.
        Rusage(unsafe {
            let mut usage: libc::rusage = std::mem::zeroed();
            libc::getrusage(libc::RUSAGE_SELF, &mut usage);
            usage
        })
    }

    fn since(&self, at: &Rusage) -> Value {
        let t = |v: libc::timeval| v.tv_sec as f64 * 1e3 + v.tv_usec as f64 / 1e3;
        let (a, b) = (&at.0, &self.0);
        json!({
            "user_ms": t(b.ru_utime) - t(a.ru_utime),
            "sys_ms": t(b.ru_stime) - t(a.ru_stime),
            "minflt": b.ru_minflt - a.ru_minflt,
            "majflt": b.ru_majflt - a.ru_majflt,
            "nvcsw": b.ru_nvcsw - a.ru_nvcsw,
            "nivcsw": b.ru_nivcsw - a.ru_nivcsw,
        })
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
    body: String,
    plan_ms: f64,
    job: JobPlan,
    memory: Value,
    answer: String,
}

/// The plan request for a job `body` over the file whose footer is `footer`.
fn request<'a>(body: &'a str, footer: &Plan, args: &Args) -> PlanRequest<'a> {
    PlanRequest {
        max_nodes: args.nodes,
        batch_rows: BATCH_ROWS,
        body,
        footers: vec![footer.clone()],
        min_bytes_per_node: None,
        hash_reducers: None,
    }
}

/// Plan `sql` over `file`, whose footer is `footer`, and run it once, counting its
/// allocations; or the report of why it did not run.
fn counted(
    file: &File,
    footer: &Plan,
    sql: &str,
    args: &Args,
) -> Result<Counted, Map<String, Value>> {
    let body = json_body("hits", sql, ROW_CAP, &args.hints);
    let request = request(&body, footer, args);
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
        let ran = run_job(
            &[Source::File(file)],
            &request,
            &job,
            args.executor,
            args.budget,
        );
        (ran, before, alloc_track::snapshot())
    });
    let ran = ran.map_err(|why| report("run failed", why))?;
    let per_task = |field: fn(&NativeRun<Vec<u8>>) -> &Vec<u64>| -> Vec<u64> {
        ran.graphs
            .iter()
            .flat_map(|graph| field(&graph.run).iter().copied())
            .collect()
    };
    // Every byte the engine allocates is counted in a reservation: a task's floor and grants,
    // or the host's own. A job's peak past its graphs' reservations is memory none counted.
    let peak = after.peak_bytes.saturating_sub(before.live_bytes) as u64;
    let reserved = ran.graphs.iter().map(|graph| graph.run.memory.peak).max();
    if let Some(reserved) = reserved.filter(|&reserved| peak > reserved) {
        let why = format!("the engine's peak, {peak} bytes, passed the {reserved} reserved");
        return Err(report("run failed", why));
    }
    let memory = json!({
        "peak_bytes": peak,
        "allocations": after.allocations - before.allocations,
        "task_open_bytes": per_task(|run| &run.task_open_bytes),
        "task_heap_bytes": per_task(|run| &run.task_heap_bytes),
        "task_held_bytes": per_task(|run| &run.task_held_bytes),
        "process": process.map(|process| process.json(before.live_bytes)),
    });
    Ok(Counted {
        body,
        plan_ms,
        job,
        memory,
        answer: ran.json,
    })
}

/// Run a counted query `args.runs` times more, counting off: the report, and the answer's JSON.
fn timed(
    file: &File,
    footer: &Plan,
    counted: Counted,
    args: &Args,
) -> (Map<String, Value>, Option<String>) {
    let request = request(&counted.body, footer, args);
    let mut runs = Vec::with_capacity(args.runs);
    for _ in 0..args.runs {
        let (started, cpu, paged) = (Instant::now(), usage().cpu, paging());
        let ran = match run_job(
            &[Source::File(file)],
            &request,
            &counted.job,
            args.executor,
            args.budget,
        ) {
            Ok(ran) => ran,
            Err(why) => return (report("run failed", why), None),
        };
        let (wall, cpu) = (started.elapsed(), usage().cpu.saturating_sub(cpu));
        let mut timed = timing(wall, &ran.graphs);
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
    fn sample(&mut self, (resident, footprint): (u64, u64)) {
        if footprint > self.footprint_peak {
            self.footprint_peak = footprint;
            self.live_at_footprint_peak = alloc_track::snapshot().live_bytes;
        }
        if resident > self.resident_peak {
            self.resident_peak = resident;
            self.footprint_at_resident_peak = footprint;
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
    let Some((resident_start, footprint_start)) = os_memory() else {
        return (work(), None);
    };
    let done = AtomicBool::new(false);
    let (out, process) = std::thread::scope(|scope| {
        let sampler = scope.spawn(|| {
            let mut process = Process {
                footprint_start,
                resident_start,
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

/// The process's resident bytes and physical footprint, from the OS.
#[cfg(target_os = "macos")]
fn os_memory() -> Option<(u64, u64)> {
    // SAFETY: `proc_pid_rusage` only writes the struct it is given, and zeroes are a valid one.
    let info = unsafe {
        let mut info: libc::rusage_info_v4 = std::mem::zeroed();
        let buffer = (&mut info as *mut libc::rusage_info_v4).cast();
        (libc::proc_pid_rusage(libc::getpid(), libc::RUSAGE_INFO_V4, buffer) == 0).then_some(info)
    }?;
    Some((info.ri_resident_size, info.ri_phys_footprint))
}

#[cfg(not(target_os = "macos"))]
fn os_memory() -> Option<(u64, u64)> {
    None
}

/// The machine's paging counters, in pages: every process's paging moves them, so a run's
/// deltas say what the machine was doing while it ran, not what the run cost.
#[derive(Clone, Copy)]
struct Paging([u64; 6]);

impl Paging {
    const NAMES: [&'static str; 6] = [
        "pageins",
        "pageouts",
        "compressions",
        "decompressions",
        "swapins",
        "swapouts",
    ];

    fn since(&self, at: Paging) -> Value {
        let deltas = Self::NAMES.iter().zip(self.0.iter().zip(at.0));
        Value::Object(
            deltas
                .map(|(name, (to, at))| (name.to_string(), json!(to.saturating_sub(at))))
                .collect(),
        )
    }
}

#[cfg(target_os = "macos")]
fn paging() -> Option<Paging> {
    // SAFETY: `host_statistics64` writes at most `count` words of the struct it is given, and
    // zeroes are a valid one. The host port is this task's own; `mach_host_self` is
    // deprecated in libc for the mach2 crate, which this crate does not use.
    let s = unsafe {
        let mut s: libc::vm_statistics64 = std::mem::zeroed();
        let mut count = libc::HOST_VM_INFO64_COUNT;
        #[allow(deprecated)]
        let host = libc::mach_host_self();
        let out = (&mut s as *mut libc::vm_statistics64).cast();
        let read = libc::host_statistics64(host, libc::HOST_VM_INFO64, out, &mut count);
        (read == libc::KERN_SUCCESS).then_some(s)
    }?;
    Some(Paging([
        s.pageins,
        s.pageouts,
        s.compressions,
        s.decompressions,
        s.swapins,
        s.swapouts,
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

/// Group tables' bytes at their fullest, summed over the tables: groups, and each part's
/// allocated and live bytes (`wcol_aggregate::table::TableMemory`). A macro, as this crate does
/// not depend on `wcol-aggregate` to name the type.
macro_rules! table_memory {
    ($m:expr) => {{
        let m = &$m;
        let part = |allocated: u64, live: u64| json!({ "allocated": allocated, "live": live });
        let (total, s) = (m.total(), &m.states);
        json!({
            "tables": m.tables,
            "groups": m.groups,
            "capacity": m.capacity,
            "total": part(total.allocated, total.live),
            "index": part(m.index.allocated, m.index.live),
            "index_least": m.index_least,
            "hashes": part(m.hashes.allocated, m.hashes.live),
            "offsets": part(m.offsets.allocated, m.offsets.live),
            "keys": part(m.keys.allocated, m.keys.live),
            "key_fixed": m.key_fixed,
            "rows": part(m.rows.allocated, m.rows.live),
            "states": {
                "count": s.count,
                "sum_int": s.sum_int,
                "sum_float": s.sum_float,
                "min_max_int": s.min_max_int,
                "min_max_float": s.min_max_float,
                "sketch": s.sketch,
                "min_max_text": s.min_max_text,
            },
            "sketches": part(m.sketches.allocated, m.sketches.live),
            "order": part(m.order.allocated, m.order.live),
        })
    }};
}

/// A reducer's spill counters, or their sum across reducers, as JSON: a macro, since this binary
/// reaches `wcol_aggregate::SpillStats` only through the stats that hold it.
macro_rules! spill {
    ($s:expr) => {{
        let s = $s;
        let volume = |runs: u64, records: u64, bytes: u64| {
            json!({ "runs": runs, "records": records, "bytes": bytes })
        };
        let triggers = |t: [u64; 4]| {
            json!({ "groups": t[0], "keys": t[1], "sketches": t[2], "widen": t[3] })
        };
        json!({
            "spilled": volume(s.spilled.runs, s.spilled.records, s.spilled.bytes),
            "read": volume(s.read.runs, s.read.records, s.read.bytes),
            "refused": triggers([s.refused.groups, s.refused.keys, s.refused.sketches, s.refused.widen]),
            "at_size": triggers([s.at_size.groups, s.at_size.keys, s.at_size.sketches, s.at_size.widen]),
            "in_memory": s.in_memory,
            "rebuilt": s.rebuilt,
            "split": s.split,
            "peak_run_bytes": s.peak_run_bytes,
        })
    }};
}

/// A run's time, spill, and split: opening the sessions, each task kind's steps, the host's
/// copies on edges, and the rest of the wall time.
fn timing(wall: Duration, graphs: &[GraphRun]) -> Value {
    let mut split = Map::new();
    let mut counted = Duration::ZERO;
    let mut add = |name: String, time: Duration| {
        counted += time;
        let at = split.entry(name).or_insert(json!(0.0));
        *at = json!(at.as_f64().unwrap_or(0.0) + ms(time));
    };
    for graph in graphs {
        for (op, time) in graph.kinds.iter().zip(&graph.run.step_time) {
            add(op.to_string(), *time);
        }
        add("open".into(), graph.run.open_time);
        add("edges".into(), graph.run.edge_time);
    }
    split.insert("other".into(), json!(ms(wall.saturating_sub(counted))));
    let tasks: usize = graphs.iter().map(|graph| graph.kinds.len()).sum();
    let spilled: u64 = graphs.iter().map(|graph| graph.run.spilled_bytes).sum();
    let idle: Duration = graphs.iter().map(|graph| graph.run.idle_time).sum();
    let spill_wait: Duration = graphs.iter().map(|graph| graph.run.spill_wait).sum();
    let lock_wait: Duration = graphs.iter().map(|graph| graph.run.lock_wait).sum();
    let most = |of: fn(&Memory) -> u64| graphs.iter().map(|g| of(&g.run.memory)).max();
    let sum = |of: fn(&Memory) -> u64| graphs.iter().map(|g| of(&g.run.memory)).sum::<u64>();
    let floor_bytes = most(|memory| memory.floors).unwrap_or(0);
    let host_bytes = most(|memory| memory.host).unwrap_or(0);
    let reserved_peak = most(|memory| memory.peak).unwrap_or(0);
    let ns = |n: u64| n as f64 / 1e6;
    let mut pipeline = wcol_exec::transport::stream_pool::PipelineStats::default();
    let mut task_combine_bytes = Vec::new();
    let mut task_reduce_bytes = Vec::new();
    let mut task_table_groups = Vec::new();
    let mut task_table_bytes = Vec::new();
    let mut task_grow_ms = Vec::new();
    let mut task_kind = Vec::new();
    let mut task_input_bytes: Vec<u64> = Vec::new();
    let mut task_output_bytes: Vec<u64> = Vec::new();
    let mut spilled_reducers = Vec::new();
    for graph in graphs {
        pipeline.absorb(graph.run.pipeline);
        task_kind.extend(graph.kinds.iter().map(|op| op.to_string()));
        task_input_bytes.extend(&graph.run.task_input_bytes);
        task_output_bytes.extend(&graph.run.task_output_bytes);
        for stats in &graph.run.task_pipeline {
            if stats.reduce.spill.spilled.runs > 0 {
                let mut reducer = spill!(stats.reduce.spill);
                reducer["task"] = json!(task_combine_bytes.len());
                spilled_reducers.push(reducer);
            }
            task_combine_bytes.push(stats.combine.sent.bytes);
            task_reduce_bytes.push(stats.reduce.taken.bytes);
            task_table_groups.push(stats.reduce.table.groups);
            task_table_bytes.push(stats.reduce.table.total().allocated);
            task_grow_ms.push(ns(stats.reduce.grow_ns));
        }
    }
    let avg = |bytes: u64, n: u64| if n == 0 { 0.0 } else { bytes as f64 / n as f64 };
    let (scanner, sent, taken) = (
        &pipeline.scanner,
        pipeline.combine.sent,
        pipeline.reduce.taken,
    );
    let batch_avg = avg(scanner.batch_rows, scanner.batches);
    let combine_table = table_memory!(pipeline.combine.table);
    let reduce_table = table_memory!(pipeline.reduce.table);
    let mut spill = spill!(pipeline.reduce.spill);
    spill["reducers"] = json!(spilled_reducers);
    let reduce = json!({
        "frames": taken.frames,
        "rows": taken.rows,
        "bytes": taken.bytes,
        "frame_bytes_min": taken.bytes_min,
        "frame_bytes_max": taken.bytes_max,
        "frame_bytes_avg": avg(taken.bytes, taken.frames),
        "new_groups": pipeline.reduce.new_groups,
        "old_groups": pipeline.reduce.old_groups,
        "appended": pipeline.reduce.appended,
        "apply_ms": ns(pipeline.reduce.apply_ns),
        "inspect_ms": ns(pipeline.reduce.inspect_ns),
        "open_ms": ns(pipeline.reduce.open_ns),
        "decode_ms": ns(pipeline.reduce.decode_ns),
        "upsert_ms": ns(pipeline.reduce.upsert_ns),
        "grow_ms": ns(pipeline.reduce.grow_ns),
        "grow_reserve_ms": ns(pipeline.reduce.grow_reserve_ns),
        "grow_slots_ms": ns(pipeline.reduce.grow_slots_ns),
        "grow_reindex_ms": ns(pipeline.reduce.grow_reindex_ns),
        "widenings": pipeline.reduce.widenings,
        "widen_ms": ns(pipeline.reduce.widen_ns),
        "refits": pipeline.reduce.refits,
        "release_ms": ns(pipeline.reduce.release_ns),
        "output_ms": ns(pipeline.reduce.output_ns),
        "finalize_ms": ns(pipeline.reduce.finalize_ns),
        "other_ms": ns(pipeline.reduce.other_ns),
        "accounted_ms": ns(pipeline.reduce.accounted_ns()),
        "step_ms": ns(pipeline.reduce.step_ns),
        "clocks": pipeline.reduce.clocks,
        "wait_polls": pipeline.reduce_wait_polls,
        "wait_ms": ns(pipeline.reduce_wait_ns),
        "input_ms": ns(pipeline.reduce_input_ns),
        "port_output_ms": ns(pipeline.reduce_output_ns),
        "spill": spill,
        "table": reduce_table,
    });
    let mut out = json!({
        "ms": ms(wall),
        "floor_bytes": floor_bytes,
        "host_bytes": host_bytes,
        "spilled_bytes": spilled,
        "idle_ms": ms(idle),
        "spill_wait_ms": ms(spill_wait),
        "lock_wait_ms": ms(lock_wait),
        "tasks": tasks,
        "split_ms": split,
        "pipeline": {
            "combine": {
                "rows": pipeline.combine.rows,
                "inserted": pipeline.combine.inserted,
                "updated": pipeline.combine.updated,
                "frames": sent.frames,
                "frame_rows": sent.rows,
                "bytes": sent.bytes,
                "frame_bytes_min": sent.bytes_min,
                "frame_bytes_max": sent.bytes_max,
                "frame_bytes_avg": avg(sent.bytes, sent.frames),
                "flushes": pipeline.combine.flushes,
                "table": combine_table,
            },
            "keying": {
                "keys_built": pipeline.keying.keys_built,
                "keys_hashed": pipeline.keying.keys_hashed,
                "rows": pipeline.keying.rows,
            },
            "scan": {
                "source_ms": ns(pipeline.scan.source),
                "decompress_ms": ns(pipeline.scan.decompress),
                "decode_ms": ns(pipeline.scan.decode),
                "filter_ms": ns(pipeline.scan.filter),
                "key_ms": ns(pipeline.scan.key),
                "lookup_ms": ns(pipeline.scan.lookup),
                "update_ms": ns(pipeline.scan.update),
                "flush_ms": ns(pipeline.scan.flush),
                "write_ms": ns(pipeline.scan.write),
                "resume_ms": ns(pipeline.scan.resume),
            },
            "reduce": reduce,
            "copy": {
                "edge_moves": graphs.iter().map(|graph| graph.run.edge_moves).sum::<u64>(),
                "read_bytes": pipeline.read_copy_bytes,
                "input_bytes": pipeline.input_copy_bytes,
                "decompressed_bytes": scanner.decompressed_bytes,
                "rows_decoded": scanner.rows_decoded,
                "materialized_bytes": scanner.materialized_bytes,
                "value_bytes": scanner.value_bytes,
                "key_bytes_constructed": pipeline.keying.key_bytes_constructed,
                "frame_bytes_emitted": sent.bytes,
                "batches": scanner.batches,
                "batch_rows": scanner.batch_rows,
                "batch_rows_avg": batch_avg,
            },
            "scan_memory": scan_memory(&pipeline.scan_memory, scanner),
        },
    });
    out["reserved_peak_bytes"] = json!(reserved_peak);
    out["grants"] = json!(sum(|memory| memory.grants));
    out["refusals"] = json!(sum(|memory| memory.refusals));
    out["granted_bytes"] = json!(sum(|memory| memory.granted_bytes));
    out["task_kind"] = json!(task_kind);
    out["task_input_bytes"] = json!(task_input_bytes);
    out["task_output_bytes"] = json!(task_output_bytes);
    out["task_combine_bytes"] = json!(task_combine_bytes);
    out["task_reduce_bytes"] = json!(task_reduce_bytes);
    out["task_table_groups"] = json!(task_table_groups);
    out["task_table_bytes"] = json!(task_table_bytes);
    out["task_grow_ms"] = json!(task_grow_ms);
    out
}

/// Each scan memory part's reservation beside the most of it a scan held (`null` where use
/// is not measured: those parts are used whole).
fn scan_memory(m: &wcol_exec::tasks::scan::ScanMemory, scanner: &wcol_parquet::Counters) -> Value {
    let r = m.reserved;
    let part = |reserved: usize, peak: Option<u64>| json!({ "reserved": reserved, "peak": peak });
    json!({
        "pages": part(r.pages, Some(scanner.page_arena_peak)),
        "dictionaries": part(r.dictionaries, Some(scanner.dictionary_peak)),
        "dictionary_copy": part(m.dictionary_copy_reserved, Some(m.dictionary_copy_peak)),
        "strings": part(r.strings, Some(scanner.string_peak)),
        "outputs": part(r.outputs, None),
        "reads": part(r.reads, Some(scanner.read_peak)),
        "header": part(r.header, None),
        "row_ids": part(m.row_ids_reserved, None),
        "bookkeeping": part(r.bookkeeping, None),
    })
}

fn ms(time: Duration) -> f64 {
    time.as_secs_f64() * 1000.0
}
