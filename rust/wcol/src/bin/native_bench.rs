//! ClickBench natively (`docs/native-host.md` stages 0 and 4): each query planned for the
//! native host and run through `run_native` (`wcol::native_job`), its scans reading the file by
//! byte range, on one thread in tier order or on a pool of workers. The footer is read once.
//!
//! ```text
//! cargo run --release -p wcol --features native,alloc-track-native --bin native_bench -- \
//!     data/hits_subset_500k.parquet --runs 3 --nodes 1 [--threads 4] [--hints '{"hashReducers": 4}'] \
//!     [--memory BYTES]
//! ```
//! `--threads N` runs the threaded executor on N workers; without it, or with 0, the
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
//! - **`runs`, each timed with counting off:** its time, the process's CPU time, floors, the
//!   most the host reserved, growths granted and refused, spilled bytes, workers' idle time,
//!   and where the time went: opening the sessions, steps by task kind, the host's copies on
//!   edges, and the rest (scheduling, reads, spill, sinks).
//!
//! `scripts/native-bench.ts` checks the answers against DuckDB and times it.

use std::fs::File;
use std::io::{BufRead, Write};
use std::time::{Duration, Instant};

use serde::Deserialize;
use serde_json::{json, Map, Value};
use wcol::alloc_track;
use wcol::native_job::{footer, json_body, plan, run_job, GraphRun};
use wcol::run_native::{Executor, Memory, Order, Source, Threads};
use wcol_parquet::Plan;
use wcol_plan::plan::job_plan::{JobPlan, PlanRequest};

/// Workers' batch rows (`plan-dispatch.ts`).
const BATCH_ROWS: u32 = 32_768;
/// Rows an answer may hold, so a checked answer is never cut short (the ladder's oracle cap).
const ROW_CAP: u32 = 100_000;
/// How a `Refusal` begins: a query WCOL refuses is listed, not failed.
const REFUSAL: &str = "WCOL cannot run this job";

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
}

fn parse_args() -> Result<Args, String> {
    let mut args = std::env::args().skip(1);
    let mut path = None;
    let mut runs = 3;
    let mut nodes = 1;
    let mut executor = Executor::Single(Order::Tiers);
    let mut hints = Map::new();
    let mut budget = None;
    let number = |value: Option<String>, flag: &str| {
        value
            .and_then(|v| v.parse().ok())
            .ok_or(format!("{flag} needs a number"))
    };
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--runs" => runs = number(args.next(), "--runs")?,
            "--nodes" => nodes = number(args.next(), "--nodes")? as u32,
            "--threads" => {
                executor = match number(args.next(), "--threads")? {
                    0 => Executor::Single(Order::Tiers),
                    workers => Executor::Threads(Threads::new(workers)),
                }
            }
            "--memory" => budget = Some(number(args.next(), "--memory")? as u64),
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
    if runs == 0 || nodes == 0 {
        return Err("--runs and --nodes must be positive".into());
    }
    let path = path.ok_or(
        "usage: native_bench <file.parquet> [--runs N] [--nodes N] [--threads N] [--hints JSON] \
         [--memory BYTES]",
    )?;
    Ok(Args {
        path,
        runs,
        nodes,
        executor,
        hints,
        budget,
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
        Err(why) if why.starts_with(REFUSAL) => return Err(report("refused", why)),
        Err(why) => return Err(report("plan failed", why)),
    };
    alloc_track::reset_peak();
    let before = alloc_track::snapshot();
    let ran = run_job(
        &[Source::File(file)],
        &request,
        &job,
        args.executor,
        args.budget,
    )
    .map_err(|why| report("run failed", why))?;
    let after = alloc_track::snapshot();
    let task_open_bytes: Vec<u64> = ran
        .graphs
        .iter()
        .flat_map(|graph| graph.run.task_open_bytes.iter().copied())
        .collect();
    let memory = json!({
        "peak_bytes": after.peak_bytes.saturating_sub(before.live_bytes),
        "allocations": after.allocations - before.allocations,
        "task_open_bytes": task_open_bytes,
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
        let (started, cpu) = (Instant::now(), cpu_time());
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
        let (wall, cpu) = (started.elapsed(), cpu_time().saturating_sub(cpu));
        let mut timed = timing(wall, &ran.graphs);
        timed["cpu_ms"] = json!(ms(cpu));
        runs.push(timed);
    }
    let mut done = Map::new();
    done.insert("status".into(), json!("ok"));
    done.insert("plan_ms".into(), json!(counted.plan_ms));
    done.insert("counted".into(), counted.memory);
    done.insert("runs".into(), Value::Array(runs));
    (done, Some(counted.answer))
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
            },
            "sketches": part(m.sketches.allocated, m.sketches.live),
            "order": part(m.order.allocated, m.order.live),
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
    let lock_wait: Duration = graphs.iter().map(|graph| graph.run.lock_wait).sum();
    let most = |of: fn(&Memory) -> u64| graphs.iter().map(|g| of(&g.run.memory)).max();
    let sum = |of: fn(&Memory) -> u64| graphs.iter().map(|g| of(&g.run.memory)).sum::<u64>();
    let floor_bytes = most(|memory| memory.floors).unwrap_or(0);
    let reserved_peak = most(|memory| memory.peak).unwrap_or(0);
    let mut pipeline = wcol_exec::transport::stream_pool::PipelineStats::default();
    let mut task_combine_bytes = Vec::new();
    let mut task_reduce_bytes = Vec::new();
    let mut task_table_groups = Vec::new();
    let mut task_kind = Vec::new();
    for graph in graphs {
        pipeline.absorb(graph.run.pipeline);
        task_kind.extend(graph.kinds.iter().map(|op| op.to_string()));
        for stats in &graph.run.task_pipeline {
            task_combine_bytes.push(stats.combine.sent.bytes);
            task_reduce_bytes.push(stats.reduce.taken.bytes);
            task_table_groups.push(stats.reduce.table.groups);
        }
    }
    let ns = |n: u64| n as f64 / 1e6;
    let avg = |bytes: u64, n: u64| if n == 0 { 0.0 } else { bytes as f64 / n as f64 };
    let (scanner, sent, taken) = (
        &pipeline.scanner,
        pipeline.combine.sent,
        pipeline.reduce.taken,
    );
    let batch_avg = avg(scanner.batch_rows, scanner.batches);
    let combine_table = table_memory!(pipeline.combine.table);
    let reduce_table = table_memory!(pipeline.reduce.table);
    let mut out = json!({
        "ms": ms(wall),
        "floor_bytes": floor_bytes,
        "spilled_bytes": spilled,
        "idle_ms": ms(idle),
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
                "dict_hits": pipeline.keying.dict_hits,
                "cache_bytes": pipeline.keying.cache_bytes,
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
            "reduce": {
                "frames": taken.frames,
                "rows": taken.rows,
                "bytes": taken.bytes,
                "frame_bytes_min": taken.bytes_min,
                "frame_bytes_max": taken.bytes_max,
                "frame_bytes_avg": avg(taken.bytes, taken.frames),
                "new_groups": pipeline.reduce.new_groups,
                "old_groups": pipeline.reduce.old_groups,
                "apply_ms": ns(pipeline.reduce.apply_ns),
                "inspect_ms": ns(pipeline.reduce.inspect_ns),
                "open_ms": ns(pipeline.reduce.open_ns),
                "decode_ms": ns(pipeline.reduce.decode_ns),
                "upsert_ms": ns(pipeline.reduce.upsert_ns),
                "grow_ms": ns(pipeline.reduce.grow_ns),
                "grow_reserve_ms": ns(pipeline.reduce.grow_reserve_ns),
                "grow_slots_ms": ns(pipeline.reduce.grow_slots_ns),
                "grow_reindex_ms": ns(pipeline.reduce.grow_reindex_ns),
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
                "table": reduce_table,
            },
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
    out["task_combine_bytes"] = json!(task_combine_bytes);
    out["task_reduce_bytes"] = json!(task_reduce_bytes);
    out["task_table_groups"] = json!(task_table_groups);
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

/// CPU time this process has used, every thread's, in user and system mode.
fn cpu_time() -> Duration {
    // SAFETY: `getrusage` only writes the struct it is given, and zeroes are a valid `rusage`.
    let usage = unsafe {
        let mut usage: libc::rusage = std::mem::zeroed();
        libc::getrusage(libc::RUSAGE_SELF, &mut usage);
        usage
    };
    let time = |t: libc::timeval| {
        Duration::from_secs(t.tv_sec.max(0) as u64) + Duration::from_micros(t.tv_usec.max(0) as u64)
    };
    time(usage.ru_utime) + time(usage.ru_stime)
}

fn ms(time: Duration) -> f64 {
    time.as_secs_f64() * 1000.0
}
