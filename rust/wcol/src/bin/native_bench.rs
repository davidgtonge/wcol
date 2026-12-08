//! ClickBench on the v2 host, natively (`docs/native-host.md` stage 0): each query planned
//! with `"host":"v2"` and run through `run_native` in tier order, with the file in memory.
//!
//! ```text
//! cargo run --release -p wcol --features native,alloc-track-native --bin native_bench -- \
//!     data/hits_subset_500k.parquet --runs 3 --nodes 1 [--hints '{"hashReducers": 4}']
//! ```
//! `--hints` adds planner hints to each job's body, as a job request would carry them.
//! Queries come on stdin, one `{"name": …, "sql": …}` a line, and each prints one JSON line:
//! its answer, the v2 host's refusal, or the error that stopped it; with each run's time,
//! peak engine memory (live heap above the run's start), spilled bytes, and where the time
//! went: opening the sessions, steps by task kind, the host's copies on edges, and the rest
//! (scheduling, reads, spill, sinks). `scripts/native-bench.ts` checks the answers against
//! DuckDB and times it.

use std::io::{BufRead, Write};
use std::time::{Duration, Instant};

use serde::Deserialize;
use serde_json::{json, Map, Value};
use wcol::formats::parquet::{alloc_track, plan_footer};
use wcol::plan::job_plan::{
    job_sources, plan_job, plan_job_late_read, JobFooter, JobPlan, PlanRequest,
};
use wcol::plan::late_rows::LateRead;
use wcol::plan::result::{i64_column_values, partial_json, rows_by_id_json, rows_json};
use wcol::plan::{run_native, ExecutionPlan, NativeRun, Order};
use wcol::program::stream_program::{
    OP_COORDINATOR_FRAGMENT, OP_FINALISE_V2, OP_HASH_REDUCER_V2, OP_SCAN_V2,
};

/// Workers' batch rows (`plan-dispatch.ts`).
const BATCH_ROWS: u32 = 32_768;
/// Rows an answer may hold, so a checked answer is never cut short (the ladder's oracle cap).
const ROW_CAP: u32 = 100_000;
/// How `V2Refusal` begins: a query the v2 host refuses is listed, not failed.
const REFUSAL: &str = "the v2 host cannot run this job";

#[derive(Deserialize)]
struct Query {
    name: String,
    sql: String,
}

struct Args {
    path: String,
    runs: usize,
    nodes: u32,
    hints: Map<String, Value>,
}

fn parse_args() -> Result<Args, String> {
    let mut args = std::env::args().skip(1);
    let mut path = None;
    let mut runs = 3;
    let mut nodes = 1;
    let mut hints = Map::new();
    let number = |value: Option<String>, flag: &str| {
        value
            .and_then(|v| v.parse().ok())
            .ok_or(format!("{flag} needs a number"))
    };
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--runs" => runs = number(args.next(), "--runs")?,
            "--nodes" => nodes = number(args.next(), "--nodes")? as u32,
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
    let path =
        path.ok_or("usage: native_bench <file.parquet> [--runs N] [--nodes N] [--hints JSON]")?;
    Ok(Args {
        path,
        runs,
        nodes,
        hints,
    })
}

fn main() {
    let args = parse_args().unwrap_or_else(|why| {
        eprintln!("{why}");
        std::process::exit(2);
    });
    let file = std::fs::read(&args.path).unwrap_or_else(|err| {
        eprintln!("{}: {err}", args.path);
        std::process::exit(2);
    });
    if let Err(why) = footer(&file) {
        eprintln!("{}: {why}", args.path);
        std::process::exit(2);
    }
    let mut out = std::io::stdout().lock();
    for input in std::io::stdin().lock().lines() {
        let input = input.expect("stdin");
        if input.trim().is_empty() {
            continue;
        }
        let query: Query = serde_json::from_str(&input).expect("a {name, sql} line");
        let (mut report, answer) = bench(&file, &query.sql, &args);
        report.insert("name".into(), json!(query.name));
        writeln!(out, "{}", line(report, answer.as_deref())).expect("stdout");
        out.flush().expect("stdout");
    }
}

fn footer(file: &[u8]) -> Result<JobFooter, String> {
    let n = file.len();
    if n < 12 || &file[n - 4..] != b"PAR1" {
        return Err("not a Parquet file".into());
    }
    let len = u32::from_le_bytes(file[n - 8..n - 4].try_into().expect("4 bytes")) as usize;
    let bytes = file
        .get(n.saturating_sub(8 + len)..n - 8)
        .ok_or("footer longer than the file")?;
    Ok(JobFooter {
        file_size: n as u64,
        plan: plan_footer(bytes).map_err(|err| format!("{err:?}"))?,
        footer: bytes.to_vec(),
    })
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

/// Plan `sql` on the v2 host and run it `args.runs` times: the report, and the answer's JSON.
fn bench(file: &[u8], sql: &str, args: &Args) -> (Map<String, Value>, Option<String>) {
    let mut body = args.hints.clone();
    body.extend([
        (
            "sources".into(),
            json!({"hits": {"key": "http://x/hits.parquet"}}),
        ),
        ("sql".into(), json!(sql)),
        (
            "output".into(),
            json!({"format": "json", "rowCap": ROW_CAP}),
        ),
        ("host".into(), json!("v2")),
    ]);
    let body = Value::Object(body).to_string();
    let request = PlanRequest {
        max_nodes: args.nodes,
        batch_rows: BATCH_ROWS,
        body: &body,
        footers: match footer(file) {
            Ok(footer) => vec![footer],
            Err(why) => return (report("plan failed", why), None),
        },
        min_bytes_per_node: None,
        hash_reducers: None,
    };
    let planning = Instant::now();
    let planned = job_sources(&body).and_then(|(job, _)| {
        plan_job(
            &job,
            &request.footers,
            args.nodes,
            BATCH_ROWS,
            None,
            None,
            &body,
        )
    });
    let plan_ms = ms(planning.elapsed());
    let job = match planned {
        Ok(job) => job,
        Err(why) if why.starts_with(REFUSAL) => return (report("refused", why), None),
        Err(why) => return (report("plan failed", why), None),
    };
    let mut answer = None;
    let mut runs = Vec::with_capacity(args.runs);
    for _ in 0..args.runs {
        alloc_track::reset_peak();
        let live = alloc_track::snapshot().live_bytes;
        let started = Instant::now();
        let ran = match run(file, &request, &job) {
            Ok(ran) => ran,
            Err(why) => return (report("run failed", why), None),
        };
        let wall = started.elapsed();
        let peak = alloc_track::snapshot().peak_bytes.saturating_sub(live);
        runs.push(timing(wall, peak, &ran.graphs));
        answer.get_or_insert(ran.json);
    }
    let mut done = Map::new();
    done.insert("status".into(), json!("ok"));
    done.insert("plan_ms".into(), json!(plan_ms));
    done.insert("runs".into(), Value::Array(runs));
    (done, answer)
}

fn report(status: &str, why: String) -> Map<String, Value> {
    let mut map = Map::new();
    map.insert("status".into(), json!(status));
    map.insert("why".into(), json!(why));
    map
}

/// One graph's run: each task's op, in plan order, beside what `run_native` measured.
struct Graph {
    ops: Vec<u8>,
    run: NativeRun,
}

/// A job's answer, as the JSON a caller gets, and the graphs run for it.
struct Ran {
    json: String,
    graphs: Vec<Graph>,
}

fn run(file: &[u8], request: &PlanRequest<'_>, job: &JobPlan) -> Result<Ran, String> {
    match job {
        JobPlan::Json {
            exec: ExecutionPlan::MetadataPartial(partial),
            columns,
            ..
        } => Ok(Ran {
            json: partial_json(columns, partial)?,
            graphs: Vec::new(),
        }),
        JobPlan::Json {
            exec,
            columns,
            row_cap,
            ..
        } => {
            let graph = run_graph(file, exec)?;
            let json = rows_json(columns, sink(&graph)?, *row_cap)?;
            Ok(Ran {
                json,
                graphs: vec![graph],
            })
        }
        JobPlan::LateRows {
            exec,
            columns,
            row_cap,
            ..
        } => {
            let pick = run_graph(file, exec)?;
            let picked = sink(&pick)?;
            let row_id = columns.first().ok_or("a late read picks no column")?.column;
            let order = i64_column_values(picked, row_id)?;
            let (json, read) = match plan_job_late_read(request, picked)? {
                LateRead::Nothing(columns) => (
                    rows_by_id_json(&columns, row_id, &order, &[], *row_cap)?,
                    None,
                ),
                LateRead::Graph(exec, columns) => {
                    let read = run_graph(file, &exec)?;
                    let json = rows_by_id_json(&columns, row_id, &order, sink(&read)?, *row_cap)?;
                    (json, Some(read))
                }
            };
            Ok(Ran {
                json,
                graphs: std::iter::once(pick).chain(read).collect(),
            })
        }
        JobPlan::Parquet { .. } | JobPlan::CreateModel { .. } => Err("not a JSON job".into()),
    }
}

fn run_graph(file: &[u8], exec: &ExecutionPlan) -> Result<Graph, String> {
    let ExecutionPlan::Graph { tasks, .. } = exec else {
        return Err("a footer answer has no graph".into());
    };
    let run = run_native(exec, &[file], Order::Tiers).map_err(|err| err.to_string())?;
    Ok(Graph {
        ops: tasks.iter().map(|task| task.program[5]).collect(),
        run,
    })
}

/// A JSON graph's one sink: its root.
fn sink(graph: &Graph) -> Result<&[u8], String> {
    match graph.run.sinks.as_slice() {
        [root] => Ok(&root.bytes),
        sinks => Err(format!("{} sinks where the root is one", sinks.len())),
    }
}

fn kind(op: u8) -> String {
    match op {
        OP_SCAN_V2 => "scan".into(),
        OP_HASH_REDUCER_V2 => "reducer".into(),
        OP_FINALISE_V2 => "finaliser".into(),
        OP_COORDINATOR_FRAGMENT => "coordinator".into(),
        other => format!("op {other}"),
    }
}

/// A run's time, peak engine memory, spill, and split: opening the sessions, each task
/// kind's steps, the host's copies on edges, and the rest of the wall time.
fn timing(wall: Duration, peak_bytes: usize, graphs: &[Graph]) -> Value {
    let mut split = Map::new();
    let mut counted = Duration::ZERO;
    let mut add = |name: String, time: Duration| {
        counted += time;
        let at = split.entry(name).or_insert(json!(0.0));
        *at = json!(at.as_f64().unwrap_or(0.0) + ms(time));
    };
    for graph in graphs {
        for (op, time) in graph.ops.iter().zip(&graph.run.step_time) {
            add(kind(*op), *time);
        }
        add("open".into(), graph.run.open_time);
        add("edges".into(), graph.run.edge_time);
    }
    split.insert("other".into(), json!(ms(wall.saturating_sub(counted))));
    let tasks: usize = graphs.iter().map(|graph| graph.ops.len()).sum();
    let spilled: u64 = graphs.iter().map(|graph| graph.run.spilled_bytes).sum();
    let mut pipeline = wcol_engine_v2::stream_pool::PipelineStats::default();
    let mut task_open_bytes = Vec::new();
    let mut task_combine_bytes = Vec::new();
    let mut task_reduce_bytes = Vec::new();
    let mut task_kind = Vec::new();
    for graph in graphs {
        pipeline.absorb(graph.run.pipeline);
        for (op, bytes) in graph.ops.iter().zip(&graph.run.task_open_bytes) {
            task_kind.push(kind(*op));
            task_open_bytes.push(*bytes);
        }
        for stats in &graph.run.task_pipeline {
            task_combine_bytes.push(stats.combine.bytes_emitted);
            task_reduce_bytes.push(stats.reduce.bytes);
        }
    }
    let ns = |n: u64| n as f64 / 1e6;
    let avg = |bytes: u64, n: u64| if n == 0 { 0.0 } else { bytes as f64 / n as f64 };
    let batch_avg = avg(pipeline.batch_rows, pipeline.batches);
    let mut out = json!({
        "ms": ms(wall),
        "peak_bytes": peak_bytes,
        "spilled_bytes": spilled,
        "tasks": tasks,
        "split_ms": split,
        "pipeline": {
            "combine": {
                "rows": pipeline.combine.rows,
                "inserted": pipeline.combine.inserted,
                "updated": pipeline.combine.updated,
                "frames": pipeline.combine.frames,
                "frame_rows": pipeline.combine.frame_rows,
                "bytes": pipeline.combine.bytes_emitted,
                "frame_bytes_min": pipeline.combine.frame_bytes_min,
                "frame_bytes_max": pipeline.combine.frame_bytes_max,
                "frame_bytes_avg": avg(pipeline.combine.bytes_emitted, pipeline.combine.frames),
                "flushes": pipeline.combine.flushes,
            },
            "keying": {
                "keys_built": pipeline.keying.keys_built,
                "keys_hashed": pipeline.keying.keys_hashed,
                "dict_hits": pipeline.keying.dict_hits,
                "group_probes": pipeline.keying.group_probes,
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
                "frames": pipeline.reduce.frames,
                "rows": pipeline.reduce.rows,
                "bytes": pipeline.reduce.bytes,
                "frame_bytes_min": pipeline.reduce.frame_bytes_min,
                "frame_bytes_max": pipeline.reduce.frame_bytes_max,
                "frame_bytes_avg": avg(pipeline.reduce.bytes, pipeline.reduce.frames),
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
            },
            "copy": {
                "decompressed_bytes": pipeline.copy.decompressed_bytes,
                "materialized_bytes": pipeline.copy.materialized_bytes,
                "key_bytes_constructed": pipeline.copy.key_bytes_constructed,
                "key_bytes_retained": pipeline.copy.key_bytes_retained,
                "frame_bytes_emitted": pipeline.copy.frame_bytes_emitted,
                "batches": pipeline.batches,
                "batch_rows": pipeline.batch_rows,
                "batch_rows_avg": batch_avg,
                "page_arena_peak": pipeline.page_arena_peak,
            },
            "scan_memory": scan_memory(&pipeline.scan_memory),
        },
    });
    out["task_kind"] = json!(task_kind);
    out["task_open_bytes"] = json!(task_open_bytes);
    out["task_combine_bytes"] = json!(task_combine_bytes);
    out["task_reduce_bytes"] = json!(task_reduce_bytes);
    out
}

/// Each scan memory part's reservation beside the most of it a scan held (`null` where use
/// is not measured: those parts are used whole).
fn scan_memory(m: &wcol_engine_v2::scan_task::ScanMemory) -> Value {
    let r = m.reserved;
    let part = |reserved: usize, peak: Option<u64>| json!({ "reserved": reserved, "peak": peak });
    json!({
        "pages": part(r.pages, Some(m.page_peak)),
        "dictionaries": part(r.dictionaries, Some(m.dictionary_peak)),
        "dictionary_copy": part(m.dictionary_copy_reserved, Some(m.dictionary_copy_peak)),
        "strings": part(r.strings, Some(m.string_peak)),
        "outputs": part(r.outputs, None),
        "reads": part(r.reads, Some(m.read_peak)),
        "header": part(r.header, None),
        "row_ids": part(m.row_ids_reserved, None),
        "bookkeeping": part(r.bookkeeping, None),
    })
}

fn ms(time: Duration) -> f64 {
    time.as_secs_f64() * 1000.0
}
