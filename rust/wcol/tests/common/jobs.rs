//! Jobs as Workers run them: `plan_job` plans the request, and `run_native` runs every task
//! of its graph.

// Each test crate that includes this module uses part of it.
#![allow(dead_code)]

use std::path::PathBuf;

use wcol::run_native::{run_native, Order};
use wcol_exec::tasks::finalise::json::rows_json;
use wcol_exec::transport::stream_pool::{StreamPoolSession, STEP_FAILED, STEP_FINISHED};
use wcol_parquet::plan_footer;
use wcol_plan::plan::execution_graph::result_json;
use wcol_plan::plan::job_plan::{job_sources, plan_job, JobFooter, JobPlan};
use wcol_plan::plan::ExecutionPlan;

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

pub fn footer(file: &[u8]) -> JobFooter {
    JobFooter {
        file_size: file.len() as u64,
        plan: plan_footer(footer_bytes(file), file.len() as u64).unwrap(),
        footer: footer_bytes(file).to_vec(),
    }
}

/// `body`'s plan over `files`, one per source, on at most `nodes` scans of `batch_rows` rows.
pub fn plan(body: &str, files: &[&[u8]], nodes: u32, batch_rows: u32) -> Result<JobPlan, String> {
    let (request, sources) = job_sources(body)?;
    assert_eq!(sources.len(), files.len());
    let footers: Vec<JobFooter> = files.iter().map(|file| footer(file)).collect();
    plan_job(&request, &footers, nodes, batch_rows, None, None, body)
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

/// The JSON job for `sql` over `file` (table `t`), with `hints` (`,"name":value...`).
pub fn json_job(file: &[u8], sql: &str, nodes: u32, hints: &str) -> JobPlan {
    job(&json_body(sql, hints), &[file], nodes)
}

/// Every sink's bytes, in plan order, as `run_native` writes them.
pub fn native(file: &[u8], exec: &ExecutionPlan, order: Order) -> Vec<Vec<u8>> {
    run_native(exec, &[file], order)
        .unwrap_or_else(|err| panic!("{order:?}: {err}"))
        .sinks
        .into_iter()
        .map(|sink| sink.bytes)
        .collect()
}

/// A JSON job's answer over `file`, its tasks run natively in `order`.
pub fn native_answer(file: &[u8], plan: &JobPlan, order: Order) -> String {
    let JobPlan::Json {
        exec,
        columns,
        row_cap,
        ..
    } = plan
    else {
        panic!("expected a json plan");
    };
    match exec {
        ExecutionPlan::Footer(rows) => rows_json(columns, rows, *row_cap).unwrap(),
        exec => result_json(exec, columns, &native(file, exec, order)[0], *row_cap).unwrap(),
    }
}

/// The answer to `sql` over `file` (table `t`) on at most `nodes` scans, in tier order.
pub fn query(file: &[u8], sql: &str, nodes: u32) -> String {
    native_answer(file, &json_job(file, sql, nodes, ""), Order::Tiers)
}

/// `run_native`'s orders: tier priority, and seeds that pick tasks and delay I/O at random.
pub fn native_orders() -> impl Iterator<Item = Order> {
    std::iter::once(Order::Tiers).chain((0..20).map(Order::Seeded))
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
/// input port each, every stream ended once fed: its rows, or its error.
pub fn run_finaliser(program: &[u8], streams: &[Vec<u8>]) -> Result<Vec<u8>, String> {
    const SLOT: usize = 64 << 10;
    let ports = streams.len() as u32;
    let mut pool = StreamPoolSession::open_graph(program, ports, 1, SLOT as u32, SLOT as u32, 1)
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
            return Err(pool.error().unwrap_or("failed").to_string());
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
