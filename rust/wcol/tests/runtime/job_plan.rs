//! `POST /jobs` plans run natively: json, parquet export (per-node parts, a root-written file,
//! an aggregate), and the finaliser's concat. Exported files are read back through the engine and compared
//! with the same query run directly.

#[path = "../common/claims.rs"]
mod claims;

use std::path::PathBuf;

use wcol::formats::parquet::plan_footer;
use wcol::open_wcol_plan;
use wcol::plan::job_plan::{
    job_sources, plan_job, plan_job_late_read, JobFooter, JobPlan, PlanRequest,
};
use wcol::plan::late_rows::LateRead;
use wcol::plan::result::{i64_column_values, rows_by_id_json, rows_json};
use wcol::plan::{run_native, ExecutionPlan, NativeError, Order, RootOutputKind, Wait};
use wcol::program::coordinator::{decode_coordinator_steps, CoordinatorStep};
use wcol::program::stream_program::{
    OP_COORDINATOR_FRAGMENT, OP_FINALISE_V2, OP_FINALIZE_FRAGMENT, OP_HASH_REDUCER, OP_SCAN_V2,
    PLAN_V2,
};
use wcol::stream::core::Action;
use wcol_engine_v2::stream_pool::{StreamPoolSession, STEP_FAILED, STEP_FINISHED, STEP_PROGRESS};

const RING: usize = 256 * 1024;

fn fixture() -> Vec<u8> {
    std::fs::read(
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/duckdb_nulls.parquet"),
    )
    .unwrap()
}

/// The footer bytes of a whole Parquet file (`... footer len PAR1`).
fn footer_bytes(file: &[u8]) -> &[u8] {
    let n = file.len();
    let len = u32::from_le_bytes(file[n - 8..n - 4].try_into().unwrap()) as usize;
    &file[n - 8 - len..n - 8]
}

fn footer(file: &[u8]) -> JobFooter {
    JobFooter {
        file_size: file.len() as u64,
        plan: plan_footer(footer_bytes(file)).unwrap(),
        footer: footer_bytes(file).to_vec(),
    }
}

/// Run one task. `sources[i]` answers ReadAt source `i`; `input` is its edge bytes.
fn run_task(sources: &[&[u8]], program: &[u8], own_units: &[u32], wires: &[Vec<u8>]) -> Vec<u8> {
    let mut claims = claims::Claims::new(own_units);
    let mut pipe = open_wcol_plan(program, RING).unwrap();
    let mut out = Vec::new();
    let mut at = vec![0usize; wires.len()];
    let mut eof = vec![false; wires.len()];
    let mut ended = false;
    let mut rr = 0usize;
    loop {
        match pipe.poll() {
            Action::ReadAt => {
                let (ticket, source, offset, len) = pipe.read_at();
                if let Some(unit) = claims.answer(source) {
                    pipe.input()[..4].copy_from_slice(&unit);
                    pipe.commit_input(4).unwrap();
                    pipe.complete_read(ticket).unwrap();
                    continue;
                }
                let file = sources[source as usize];
                let slice = &file[offset as usize..offset as usize + len as usize];
                for part in slice.chunks(RING) {
                    pipe.input()[..part.len()].copy_from_slice(part);
                    pipe.commit_input(part.len()).unwrap();
                    pipe.complete_read(ticket).unwrap();
                }
            }
            Action::NeedInput => {
                if wires.is_empty() {
                    if !ended {
                        pipe.end_input().unwrap();
                        ended = true;
                    }
                } else {
                    let nports = wires.len();
                    let mut fed = false;
                    for step in 0..nports {
                        let port = (rr + step) % nports;
                        if at[port] < wires[port].len() {
                            let dst = pipe.input();
                            if dst.is_empty() {
                                break;
                            }
                            let n = dst.len().min(wires[port].len() - at[port]);
                            dst[..n].copy_from_slice(&wires[port][at[port]..at[port] + n]);
                            pipe.commit_input_port(port as u32, n).unwrap();
                            at[port] += n;
                            rr = port + 1;
                            fed = true;
                            break;
                        }
                    }
                    if !fed {
                        if let Some(port) = eof.iter().position(|done| !done) {
                            pipe.end_input_port(port as u32).unwrap();
                            eof[port] = true;
                        }
                    }
                }
            }
            Action::Yield => {}
            Action::HaveOutput => {
                out.extend_from_slice(pipe.output());
                pipe.consume_output(pipe.output().len()).unwrap();
            }
            Action::Finished => return out,
            Action::SpillExec => panic!("{}", wcol::stream::native_poll::SPILL_EXEC_NATIVE),
            Action::Failed => panic!("{}", pipe.error().unwrap_or("task failed")),
        }
    }
}

/// The hint that runs a job's tasks on the v2 host.
const V2: &str = r#","host":"v2""#;

/// How many of `plan`'s tasks run a v2 scan program.
fn scan_programs(plan: &JobPlan) -> usize {
    match plan {
        JobPlan::Json { exec, .. } => scan_programs_in(exec),
        _ => 0,
    }
}

/// Where each of `exec`'s v2 scan tasks sends its rows.
fn scan_sends(exec: &ExecutionPlan) -> Vec<wcol_engine_v2::scan_task::program::RowSend> {
    use wcol_engine_v2::scan_task::program::{decode_scan_program, ScanOutput};
    let ExecutionPlan::Graph { tasks, .. } = exec else {
        return Vec::new();
    };
    tasks
        .iter()
        .filter(|task| task.program[5] == OP_SCAN_V2)
        .map(|task| {
            let mut cur = wcol::program::PlanCursor::new(&task.program[6..]);
            match decode_scan_program(&mut cur).unwrap().output {
                ScanOutput::Rows(rows) => rows.send,
                ScanOutput::Combine(_) => panic!("a scan combines"),
            }
        })
        .collect()
}

/// How many of `exec`'s tasks run a v2 scan program.
fn scan_programs_in(exec: &ExecutionPlan) -> usize {
    match exec {
        ExecutionPlan::Graph { tasks, .. } => {
            tasks.iter().filter(|t| t.program[5] == OP_SCAN_V2).count()
        }
        _ => 0,
    }
}

/// Run a v2 scan task in a stream pool, as Workers and `run_native` do: every read it offers
/// is taken and answered, and its output slot drained, until it finishes.
fn run_scan_task(file: &[u8], program: &[u8], own_units: &[u32]) -> Vec<u8> {
    run_pool(file, program, own_units, 1).remove(0)
}

/// Every port's bytes of a scan run in a stream pool with `ports` outputs: a v2 scan task or
/// the engine's scan program. Each read it offers is taken and answered, and each slot
/// drained, until it finishes.
fn run_pool(file: &[u8], program: &[u8], own_units: &[u32], ports: u32) -> Vec<Vec<u8>> {
    let mut claims = claims::Claims::new(own_units);
    let mut pool =
        StreamPoolSession::open_graph(program, RING, 0, ports, 64 << 10, 64 << 10, 1).unwrap();
    let mut out = vec![Vec::new(); ports as usize];
    loop {
        let status = pool.step(100);
        assert_eq!(status & STEP_FAILED, 0, "{:?}", pool.error());
        let mut drained = false;
        for (port, out) in out.iter_mut().enumerate() {
            let bytes = pool.output(port as u32);
            if !bytes.is_empty() {
                out.extend_from_slice(bytes);
                pool.output_release(port as u32).unwrap();
                drained = true;
            }
        }
        let (ticket, source, offset, length) = pool.read_at();
        if ticket != 0 {
            pool.take_read_at();
            let bytes = match claims.answer(source) {
                Some(unit) => unit.to_vec(),
                None => file[offset as usize..][..length as usize].to_vec(),
            };
            pool.complete_read_at(ticket, bytes).unwrap();
        } else if status & STEP_FINISHED != 0 && !drained {
            return out;
        } else {
            assert!(drained || status & STEP_PROGRESS != 0, "the scan is stuck");
        }
    }
}

/// Run a v2 finaliser in a stream pool, one input port per wire, as Workers and `run_native`
/// do: each wire fed a slot at a time, then ended, or absent when it is empty, and the output
/// slot drained until it finishes.
fn run_finaliser(program: &[u8], wires: &[Vec<u8>]) -> Vec<u8> {
    const SLOT: usize = 64 << 10;
    let ports = wires.len() as u32;
    let mut pool =
        StreamPoolSession::open_graph(program, RING, ports, 1, SLOT as u32, SLOT as u32, 1)
            .unwrap();
    let (mut fed, mut ended) = (vec![0; wires.len()], vec![false; wires.len()]);
    let mut out = Vec::new();
    loop {
        for (port, wire) in wires.iter().enumerate() {
            let at = port as u32;
            if ended[port] || pool.input_free(at) == 0 {
                continue;
            }
            if fed[port] == wire.len() {
                match wire.is_empty() {
                    true => pool.input_absent(at).unwrap(),
                    false => pool.input_end(at).unwrap(),
                }
                ended[port] = true;
                continue;
            }
            let take = SLOT.min(wire.len() - fed[port]);
            // SAFETY: a free slot has `SLOT` writable bytes until `input_commit`.
            let slot = unsafe { std::slice::from_raw_parts_mut(pool.input_ptr(at), take) };
            slot.copy_from_slice(&wire[fed[port]..fed[port] + take]);
            pool.input_commit(at, take as u32).unwrap();
            fed[port] += take;
        }
        let status = pool.step(100);
        assert_eq!(status & STEP_FAILED, 0, "{:?}", pool.error());
        let bytes = pool.output(0);
        if !bytes.is_empty() {
            out.extend_from_slice(bytes);
            pool.output_release(0).unwrap();
        } else if status & STEP_FINISHED != 0 {
            return out;
        } else {
            let waiting = ended.iter().any(|ended| !ended);
            assert!(
                waiting || status & STEP_PROGRESS != 0,
                "the finaliser is stuck"
            );
        }
    }
}

fn job(body: &str, files: &[&[u8]], nodes: u32) -> JobPlan {
    let (request, sources) = job_sources(body).unwrap();
    assert_eq!(sources.len(), files.len());
    let footers: Vec<JobFooter> = files.iter().map(|file| footer(file)).collect();
    plan_job(&request, &footers, nodes, 1024, None, None, body).unwrap()
}

/// Run a graph: (root output, or each task's output when there are no edges).
fn run_graph(file: &[u8], exec: &ExecutionPlan) -> (RootOutputKind, Vec<Vec<u8>>) {
    let ExecutionPlan::Graph {
        tasks,
        edges,
        root_task_id,
        root_output,
        ..
    } = exec
    else {
        panic!("expected a graph");
    };
    if edges.is_empty() {
        return (
            *root_output,
            tasks
                .iter()
                .map(|t| {
                    run_task(
                        &[file],
                        &t.program,
                        t.work.as_ref().map_or(&[][..], |work| &work.own_units),
                        &[],
                    )
                })
                .collect(),
        );
    }
    let mut wires = Vec::new();
    for edge in edges.iter().filter(|e| e.to == *root_task_id) {
        let task = tasks.iter().find(|t| t.id == edge.from).unwrap();
        let own_units = task.work.as_ref().map_or(&[][..], |work| &work.own_units);
        wires.push(if task.program[5] == OP_SCAN_V2 {
            run_scan_task(file, &task.program, own_units)
        } else {
            run_task(&[file], &task.program, own_units, &[])
        });
    }
    let root = tasks.iter().find(|t| t.id == *root_task_id).unwrap();
    let output = match root.program[5] {
        OP_FINALISE_V2 => run_finaliser(&root.program, &wires),
        _ => run_task(&[file], &root.program, &[], &wires),
    };
    (*root_output, vec![output])
}

/// The JSON job for `sql` over `file` (table `t`), with `hints` (`,"name":value...`).
fn json_job(file: &[u8], sql: &str, nodes: u32, hints: &str) -> JobPlan {
    let body = format!(
        r#"{{"sources":{{"t":{{"key":"http://x/t.parquet"}}}},"sql":{sql:?},"output":{{"format":"json"}}{hints}}}"#
    );
    job(&body, &[file], nodes)
}

/// JSON for `sql` over `file` (table `t`).
fn query(file: &[u8], sql: &str, nodes: u32) -> String {
    json_answer(file, json_job(file, sql, nodes, ""))
}

/// A JSON plan's answer over `file`.
fn json_answer(file: &[u8], plan: JobPlan) -> String {
    match plan {
        JobPlan::Json {
            exec: ExecutionPlan::Footer(rows),
            columns,
            row_cap,
            ..
        } => rows_json(&columns, &rows, row_cap).unwrap(),
        JobPlan::Json {
            exec,
            columns,
            row_cap,
            ..
        } => {
            let (_, out) = run_graph(file, &exec);
            rows_json(&columns, &out[0], row_cap).unwrap()
        }
        _ => panic!("expected a json plan"),
    }
}

fn export(file: &[u8], sql: Option<&str>, nodes: u32) -> (RootOutputKind, Vec<Vec<u8>>) {
    export_sized(file, sql, nodes, 512 << 20)
}

fn export_sized(
    file: &[u8],
    sql: Option<&str>,
    nodes: u32,
    target_file_bytes: u64,
) -> (RootOutputKind, Vec<Vec<u8>>) {
    run_graph(file, &export_job(file, sql, nodes, target_file_bytes))
}

fn export_job(file: &[u8], sql: Option<&str>, nodes: u32, target_file_bytes: u64) -> ExecutionPlan {
    export_plan(file, sql, nodes, target_file_bytes, "", "", None)
}

/// An export's graph, with `output` (`,"name":value...`) added to its output and `hints` to
/// its body, planned with the host's `min_bytes_per_node`.
fn export_plan(
    file: &[u8],
    sql: Option<&str>,
    nodes: u32,
    target_file_bytes: u64,
    output: &str,
    hints: &str,
    min_bytes_per_node: Option<u64>,
) -> ExecutionPlan {
    let sql = sql
        .map(|sql| format!(r#""sql":{sql:?},"#))
        .unwrap_or_default();
    let body = format!(
        r#"{{"sources":{{"t":{{"bucket":"output","key":"t.parquet"}}}},{sql}"output":{{"format":"parquet","bucket":"output","prefix":"out/","targetRowGroupRows":4096,"targetFileBytes":{target_file_bytes}{output}}}{hints}}}"#
    );
    let (request, _) = job_sources(&body).unwrap();
    let footers = [footer(file)];
    let plan = plan_job(
        &request,
        &footers,
        nodes,
        1024,
        min_bytes_per_node,
        None,
        &body,
    );
    let Ok(JobPlan::Parquet { exec, prefix, .. }) = plan else {
        panic!("expected a parquet plan");
    };
    assert_eq!(prefix, "out/");
    exec
}

fn root_limit_fetch(exec: &ExecutionPlan) -> u64 {
    let ExecutionPlan::Graph {
        tasks,
        root_task_id,
        ..
    } = exec
    else {
        panic!("expected a graph");
    };
    let root = tasks.iter().find(|task| task.id == *root_task_id).unwrap();
    assert_eq!(root.program.first(), Some(&PLAN_V2));
    let opcode = root.program[5];
    assert!(opcode == OP_FINALIZE_FRAGMENT || opcode == OP_COORDINATOR_FRAGMENT);
    let body_len = u32::from_le_bytes(root.program[10..14].try_into().unwrap()) as usize;
    let steps = decode_coordinator_steps(&root.program[14..14 + body_len]).unwrap();
    steps
        .into_iter()
        .find_map(|step| match step {
            CoordinatorStep::Limit { fetch, .. } => fetch,
            _ => None,
        })
        .expect("root has a limit")
}

#[test]
fn json_row_cap_keeps_one_extra_row_and_respects_sql_limit() {
    let file = fixture();
    let capped = r#"{"sources":{"t":{"key":"http://x/t.parquet"}},"sql":"SELECT d, COUNT(*) AS c FROM t GROUP BY d ORDER BY d","output":{"format":"json","rowCap":2}}"#;
    let JobPlan::Json {
        exec,
        columns,
        row_cap,
        ..
    } = job(capped, &[&file], 4)
    else {
        panic!("expected json");
    };
    assert_eq!(row_cap, 2);
    assert_eq!(root_limit_fetch(&exec), 3, "cap 2 asks the root for 3 rows");
    let (_, out) = run_graph(&file, &exec);
    assert_eq!(
        rows_json(&columns, &out[0], row_cap).unwrap(),
        r#"{"columns":["d","c"],"rows":[[0,188],[1,188]],"truncated":true}"#
    );

    let limited = r#"{"sources":{"t":{"key":"http://x/t.parquet"}},"sql":"SELECT d FROM t ORDER BY d LIMIT 1","output":{"format":"json","rowCap":1000}}"#;
    let JobPlan::Json { exec, .. } = job(limited, &[&file], 1) else {
        panic!("expected json");
    };
    assert_eq!(
        root_limit_fetch(&exec),
        1,
        "SQL LIMIT 1 wins over rowCap 1000"
    );
}

#[test]
fn json_job_caps_rows() {
    let file = fixture();
    let body = r#"{"sources":{"t":{"key":"http://x/t.parquet"}},"sql":"SELECT d, COUNT(*) AS c FROM t GROUP BY d ORDER BY d","output":{"format":"json","rowCap":2}}"#;
    let JobPlan::Json {
        exec,
        columns,
        row_cap,
        ..
    } = job(body, &[&file], 4)
    else {
        panic!("expected json");
    };
    assert_eq!(row_cap, 2);
    let (_, out) = run_graph(&file, &exec);
    assert_eq!(
        rows_json(&columns, &out[0], row_cap).unwrap(),
        r#"{"columns":["d","c"],"rows":[[0,188],[1,188]],"truncated":true}"#
    );
}

#[test]
fn identity_export_keeps_every_row() {
    let file = fixture();
    let (output, parts) = export(&file, None, 4);
    assert_eq!(output, RootOutputKind::Parquet);
    let rows: i64 = parts
        .iter()
        .map(|part| plan_footer(footer_bytes(part)).unwrap().rows)
        .sum();
    assert_eq!(rows, 10_000);
    let check = "SELECT COUNT(*), COUNT(d), SUM(p), MIN(d), MAX(p) FROM t";
    assert_eq!(query(&parts[0], check, 1), query(&file, check, 1));
}

/// A scan export fans out: each node writes its own part, and the parts union to the query.
#[test]
fn scan_export_writes_one_part_per_node() {
    let path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../data/hits_subset_500k.parquet");
    let file = std::fs::read(&path).expect("committed hits sample");
    let file = file.as_slice();
    let body = r#"{"sources":{"hits":{"bucket":"output","key":"hits.parquet"}},"sql":"SELECT CounterID, UserID, RegionID FROM hits WHERE RegionID = 229","output":{"format":"parquet","bucket":"output","prefix":"out/","targetFileBytes":1}}"#;
    let JobPlan::Parquet { exec, .. } = job(body, &[file], 4) else {
        panic!("expected parquet");
    };
    let (output, parts) = run_graph(file, &exec);
    assert_eq!(output, RootOutputKind::Parquet);
    assert!(parts.len() > 1, "{} part(s)", parts.len());
    let sum = |bytes: &[u8], sql: &str| -> (i64, String) {
        let body = format!(
            r#"{{"sources":{{"hits":{{"key":"http://x/h.parquet"}}}},"sql":{sql:?},"output":{{"format":"json"}}}}"#
        );
        let JobPlan::Json { exec, columns, .. } = job(&body, &[bytes], 1) else {
            panic!("json")
        };
        let json = match exec {
            ExecutionPlan::Footer(rows) => rows_json(&columns, &rows, 0).unwrap(),
            exec => rows_json(&columns, &run_graph(bytes, &exec).1[0], 0).unwrap(),
        };
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        (
            v["rows"][0][0].as_i64().unwrap(),
            v["rows"][0][1].to_string(),
        )
    };
    let (rows, _) = parts
        .iter()
        .map(|part| sum(part, "SELECT COUNT(*), SUM(CounterID) FROM hits"))
        .fold((0, String::new()), |(n, _), (m, s)| (n + m, s));
    let (expected, _) = sum(
        file,
        "SELECT COUNT(*), SUM(CounterID) FROM hits WHERE RegionID = 229",
    );
    assert_eq!(rows, expected);
}

#[test]
fn ordered_export_is_one_root_file() {
    let file = fixture();
    let sql = "SELECT d, p FROM t WHERE d = 7 ORDER BY p DESC LIMIT 5";
    let (output, parts) = export(&file, Some(sql), 4);
    assert_eq!((output, parts.len()), (RootOutputKind::Parquet, 1));
    assert_eq!(
        query(&parts[0], "SELECT d, p FROM t", 1),
        query(&file, sql, 4),
        "exported rows differ from the query"
    );
}

#[test]
fn aggregate_export_is_written_by_the_finalizer() {
    let file = fixture();
    let sql = "SELECT COUNT(*) AS n, d, SUM(p) AS s, AVG(p) AS a FROM t GROUP BY d ORDER BY n DESC, d LIMIT 7";
    let (output, parts) = export(&file, Some(sql), 4);
    assert_eq!((output, parts.len()), (RootOutputKind::Parquet, 1));
    let names: Vec<String> = plan_footer(footer_bytes(&parts[0]))
        .unwrap()
        .leaves
        .into_iter()
        .map(|leaf| leaf.name)
        .collect();
    assert_eq!(names, ["n", "d", "s", "a"]);
    assert_eq!(
        query(&parts[0], "SELECT n, d, s, a FROM t", 1),
        query(&file, sql, 4)
    );
}

#[test]
fn finaliser_concat_copies_every_input_into_one_file() {
    let file = fixture();
    // Page copy needs plain pages: export the plain BIGINT column first.
    let (_, parts) = export(&file, Some("SELECT p FROM t"), 1);
    let input = parts[0].as_slice();
    let plans: Vec<_> = [input, input]
        .iter()
        .map(|file| footer(file).plan)
        .collect();
    let program = wcol::plan::parquet_concat::concat_program_from_footers(&plans).unwrap();
    // Both inputs are the same file, so one file answers every source's reads.
    let merged = run_pool(input, &program, &[], 1).remove(0);
    let read = |bytes: &[u8]| -> serde_json::Value {
        serde_json::from_str(&query(bytes, "SELECT COUNT(*), SUM(p), COUNT(p) FROM t", 1)).unwrap()
    };
    let (one, two) = (read(input), read(&merged));
    for column in 0..3 {
        assert_eq!(
            two["rows"][0][column].as_i64().unwrap(),
            2 * one["rows"][0][column].as_i64().unwrap()
        );
    }
}

#[test]
fn distinct_group_job_plans_hash_reducers() {
    let file = fixture();
    let body = r#"{"sources":{"t":{"key":"http://x/t.parquet"}},"sql":"SELECT d, COUNT(DISTINCT p) AS c FROM t GROUP BY d","output":{"format":"json"},"hashReducers":2,"groupSpill":true}"#;
    let (request, _) = job_sources(body).unwrap();
    let footers = vec![footer(&file)];
    let JobPlan::Json { exec, .. } =
        plan_job(&request, &footers, 2, 1024, Some(1), Some(2), body).unwrap()
    else {
        panic!("expected json");
    };
    let ExecutionPlan::Graph { tasks, .. } = exec else {
        panic!("expected graph");
    };
    assert!(
        tasks
            .iter()
            .any(|task| task.program.get(5) == Some(&OP_HASH_REDUCER)),
        "distinct job planned no hash reducers"
    );
}

#[test]
fn create_model_plans_its_select_as_a_row_graph() {
    let file = fixture();
    let body = r#"{"sources":{"t":{"key":"http://x/t.parquet"}},"sql":"CREATE MODEL m OPTIONS (model_type='kmeans', num_clusters=2) AS SELECT d, p FROM t WHERE d > 0"}"#;
    let plan = job(body, &[&file], 2);
    let JobPlan::CreateModel {
        exec,
        name,
        options,
        ..
    } = plan
    else {
        panic!("expected iterative model plan");
    };
    assert_eq!(name, "m");
    assert_eq!(options.clusters, 2);
    let ExecutionPlan::Graph {
        tasks, root_output, ..
    } = exec
    else {
        panic!("model input should be a physical row graph");
    };
    assert!(!tasks.is_empty());
    assert_eq!(root_output, RootOutputKind::Rows);
}

#[test]
fn resident_graph_retains_rows_and_resumes_through_the_stream_pool() {
    let engine = resident_run("");
    assert_eq!(
        resident_run(V2),
        engine,
        "the v2 scan's resident answers as the engine's graph"
    );
}

/// A model's one task on `host`, loaded through the stream pool, then two rounds run on it:
/// its moments and sample, then the rounds' partials.
fn resident_run(host: &str) -> (Vec<u8>, Vec<u8>) {
    use wcol::ops::iterative::{wire, IterativeKernel, KMeansConfig, KMeansKernel};
    use wcol_engine_v2::stream_pool::{StreamPoolSession, STEP_RESIDENT_READY};
    let file = fixture();
    let body = format!(
        r#"{{"sources":{{"t":{{"key":"http://x/t.parquet"}}}},"sql":"CREATE MODEL m OPTIONS (model_type='kmeans', num_clusters=2) AS SELECT d, p FROM t WHERE d > 0"{host}}}"#
    );
    let JobPlan::CreateModel {
        exec: ExecutionPlan::Graph { tasks, edges, .. },
        ..
    } = job(&body, &[&file], 1)
    else {
        panic!("expected resident graph");
    };
    assert!(edges.is_empty());
    assert_eq!(tasks.len(), 1);
    assert_eq!(tasks[0].program[5] == OP_SCAN_V2, host == V2);
    let mut pool =
        StreamPoolSession::open_graph(&tasks[0].program, RING, 0, 1, 64 * 1024, 128 * 1024, 1)
            .unwrap();
    assert!(pool.is_resident());
    let mut reads = 0;
    for _ in 0..10_000 {
        let status = pool.step(100);
        assert_eq!(status & 8, 0, "{:?}", pool.error());
        assert_eq!(
            status & 4,
            0,
            "resident input EOF must not complete the graph"
        );
        assert_eq!(
            pool.output_len(0),
            0,
            "resident rows must not be encoded on a WCS edge"
        );
        if status & STEP_RESIDENT_READY != 0 {
            break;
        }
        let (ticket, _, offset, len) = pool.read_at();
        if len > 0 {
            pool.take_read_at();
            pool.complete_read_at(
                ticket,
                file[offset as usize..offset as usize + len as usize].to_vec(),
            )
            .unwrap();
            reads += 1;
        }
    }
    assert!(reads > 0);
    assert!(pool.resident_ready());
    assert_eq!(pool.output_done(0), 1);
    let loaded = pool.resident_response().to_vec();
    let (moments, sample) = wire::decode_kmeans_moments(&loaded, 2).unwrap();
    let (means, scales) = wire::kmeans_normalization(&moments);
    let kernel = KMeansKernel {
        config: KMeansConfig {
            clusters: 2,
            dimensions: 2,
            max_iterations: 100,
            tolerance: 1e-4,
        },
    };
    let state = kernel
        .seeded_centroids(&moments.standardize(&sample).unwrap(), 42)
        .unwrap();
    pool.resident_command(1, &wire::encode_kmeans_normalization(&means, &scales))
        .unwrap();
    assert!(!pool.resident_ready());
    assert_eq!(pool.step(100) & STEP_RESIDENT_READY, STEP_RESIDENT_READY);
    let encoded = kernel.encode_state(&state).unwrap();
    let mut first = Vec::new();
    for round in 0..2 {
        pool.resident_command(2, &encoded).unwrap();
        assert_eq!(pool.step(100) & STEP_RESIDENT_READY, STEP_RESIDENT_READY);
        assert_eq!(
            pool.read_at().3,
            0,
            "rounds must reuse resident data without reads"
        );
        if round == 0 {
            first = pool.resident_response().to_vec();
        } else {
            assert_eq!(pool.resident_response(), first);
        }
        assert!(
            kernel
                .decode_partial(pool.resident_response())
                .unwrap()
                .counts
                .iter()
                .sum::<u64>()
                > 0
        );
    }
    assert_eq!(pool.step(100) & 1, 0, "an idle resident graph must park");
    (loaded, first)
}

/// Exchange keys of the one hash exchange in `sql`'s plan on the 500k hits subset.
const FULL_HITS_FOOTER: &str =
    "needs data/hits.footer.bin, the footer of the full ClickBench hits.parquet (gitignored); \
     the 500k sample plans these queries differently";

/// The full hits footer: these planner decisions depend on its row groups and statistics.
fn full_hits_footer() -> wcol::formats::parquet::Plan {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../data/hits.footer.bin");
    let bytes = std::fs::read(&path).expect(FULL_HITS_FOOTER);
    plan_footer(&bytes).unwrap()
}

fn hits_exchange_keys(sql: &str) -> Vec<u32> {
    use wcol::plan::physical_plan::OpKind;
    use wcol::plan::{plan_query_job, PhysicalPlannerConfig};
    let path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../data/hits_subset_500k.parquet");
    let (_, footer) = wcol::formats::parquet::open_plan(&path).unwrap();
    let mut config = PhysicalPlannerConfig::for_coordinator(32);
    config.hash_aggregate.reducers = Some(4);
    let (_, plan, _) = plan_query_job(sql, &[("hits", &footer)], 32, 1024, &config).unwrap();
    plan.operators
        .iter()
        .find_map(|op| match &op.kind {
            OpKind::HashExchange { keys, .. } => Some(keys.clone()),
            _ => None,
        })
        .unwrap_or_else(|| panic!("{sql}: no hash exchange\n{}", plan.canonical_text()))
}

#[test]
fn distinct_keeps_many_groups_whole_and_spreads_few() {
    // Q13: SearchPhrase has no footer bound, so each phrase stays on one reducer, its count is
    // final there, and reducers rank before the finalizer.
    let q13 = "SELECT SearchPhrase, COUNT(DISTINCT UserID) AS u FROM hits \
               WHERE SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY u DESC LIMIT 10";
    assert_eq!(hits_exchange_keys(q13).len(), 1);
    // Q8: RegionID's range is small; one region's users must spread over the reducers.
    let q8 = "SELECT RegionID, COUNT(DISTINCT UserID) AS u FROM hits \
              GROUP BY RegionID ORDER BY u DESC LIMIT 10";
    assert_eq!(hits_exchange_keys(q8).len(), 2);
}

/// A job that asks for scanner v2 has each node's scan sized at dispatch, from the node's own
/// chunks and the planner's reads; a scan over the limit is a plan error, not the engine's scan.
#[test]
fn scanner_v2_scans_are_sized_at_dispatch_or_refused() {
    use wcol::exec::colocated_plan::{open_fragment_graph, SCANNER_V2_ON_OLD_HOST};
    use wcol::plan::{plan_query_job, PhysicalPlannerConfig, QueryDispatch};
    use wcol::program::{decode_node_fragment_program, ParquetScanner, Scan};
    let path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../data/hits_subset_500k.parquet");
    let (_, footer) = wcol::formats::parquet::open_plan(&path).unwrap();
    let fragments = |sql: &str, config: &PhysicalPlannerConfig| {
        let (dispatch, _, _) = plan_query_job(sql, &[("hits", &footer)], 32, 32_768, config)?;
        let QueryDispatch::Nodes(programs) = dispatch else {
            panic!("{sql}: node programs");
        };
        Ok::<_, String>(
            programs
                .iter()
                .map(|p| decode_node_fragment_program(&p.program).unwrap())
                .collect::<Vec<_>>(),
        )
    };
    let scans = |sql: &str, config: &PhysicalPlannerConfig| {
        let fragments = fragments(sql, config)?;
        Ok::<_, String>(
            fragments
                .into_iter()
                .map(|(_, _, f)| f.scan)
                .collect::<Vec<_>>(),
        )
    };
    let q1 = "SELECT COUNT(*) FROM hits WHERE AdvEngineID <> 0";
    let q23 = "SELECT * FROM hits WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10";
    let mut config = PhysicalPlannerConfig::for_coordinator(32);
    assert!(scans(q1, &config)
        .unwrap()
        .iter()
        .all(|scan| *scan == Scan::Engine));

    config.parquet_scanner = ParquetScanner::V2;
    let sized = scans(q1, &config).unwrap();
    assert!(!sized.is_empty());
    for scan in sized {
        let Scan::V2(scan) = scan else {
            panic!("a v2 job's scans are v2's");
        };
        assert!(scan.page_bytes > 0);
        // AdvEngineID holds numbers: the scan needs no string buffer.
        assert_eq!(scan.string_bytes, 0);
        // Within the planner's 8 reads of 2 MiB, the window holds what AdvEngineID's chunks
        // need: a read of each row group's chunk, the longest 6397 bytes.
        let reads = (scan.window, scan.read_bytes, scan.gap_bytes);
        assert_eq!(reads, (5, 6397, 128 << 10));
    }
    // Only the v2 host's scan task runs them: GraphHost refuses, and does not scan them its way.
    let (_, catalog, fragment) = fragments(q1, &config).unwrap().remove(0);
    let opened = open_fragment_graph(32_768, catalog, &fragment, Default::default());
    assert_eq!(opened.err().as_deref(), Some(SCANNER_V2_ON_OLD_HOST));
    // Scanner v2's footer is built from the reads, so each read carries its chunk's footer
    // fields as the file has them.
    let q = "SELECT SearchPhrase, COUNT(*) FROM hits WHERE AdvEngineID <> 0 GROUP BY SearchPhrase";
    let mut dictionaries = 0;
    for (_, catalog, fragment) in fragments(q, &config).unwrap() {
        for read in &fragment.logical_reads {
            let name = &catalog[read.column as usize].name;
            let leaf = footer
                .leaves
                .iter()
                .position(|leaf| &leaf.name == name)
                .unwrap();
            let chunk = footer
                .chunks
                .iter()
                .find(|c| c.row_group == read.row_group && c.leaf as usize == leaf)
                .unwrap();
            let fields = (read.uncompressed, read.encodings, read.dictionary_bytes);
            assert_eq!(
                fields,
                (
                    chunk.uncompressed_size,
                    chunk.encodings,
                    chunk.dictionary_bytes
                )
            );
            dictionaries += usize::from(read.dictionary_bytes.is_some());
        }
    }
    assert!(dictionaries > 0, "SearchPhrase's chunks have dictionaries");
    // A scan whose reads and batch outputs alone reach the limit is refused: every column, in
    // batches of 65,536 rows.
    let refused = plan_query_job(q23, &[("hits", &footer)], 32, 65_536, &config).unwrap_err();
    assert!(
        refused.contains("resource limit: scanner v2 needs"),
        "{refused}"
    );
}

/// Scanner v2 reads a wide row top-k late when one pass does not fit it whole, where the
/// engine's scanner goes by `wide_bytes`, and reads its rows back in small batches.
#[test]
fn scanner_v2_reads_wide_rows_late_when_one_pass_does_not_fit() {
    use wcol::exec::operators::RowBatchWcsEgress;
    use wcol::plan::late_rows::{plan_late_pick, plan_late_read, LateRead, READ_BACK_BATCH_ROWS};
    use wcol::plan::{ExecutionPlan, PhysicalPlannerConfig};
    use wcol::program::row_id::{row_id, RowPosition};
    use wcol::program::{decode_node_fragment_program, ParquetScanner, Scan};
    let path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../data/hits_subset_500k.parquet");
    let (_, footer) = wcol::formats::parquet::open_plan(&path).unwrap();
    let objects = [("hits", &footer)];
    let engine = PhysicalPlannerConfig::for_coordinator(32);
    let v2 = PhysicalPlannerConfig {
        parquet_scanner: ParquetScanner::V2,
        ..engine.clone()
    };
    let late = |sql, config| plan_late_pick(sql, &objects, 32_768, config).unwrap();
    let q23 = "SELECT * FROM hits WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10";
    let narrow = "SELECT WatchID, EventTime FROM hits ORDER BY EventTime LIMIT 10";
    // The subset's printed-only columns are under `wide_bytes`, but scanner v2 cannot hold
    // every column's pages and dictionaries at once.
    assert!(late(q23, &engine).is_none());
    let (_, _, pick) = late(q23, &v2).expect("scanner v2 reads Q23 late");
    assert!(late(narrow, &v2).is_none(), "a narrow top-k is one pass");

    // A pick of a row in every row group: each read-back scan is scanner v2's, in small batches.
    let mut row_groups: Vec<u32> = footer.chunks.iter().map(|c| c.row_group).collect();
    row_groups.dedup();
    let ids: Vec<i64> = row_groups
        .iter()
        .map(|&row_group| {
            row_id(RowPosition {
                source: 0,
                row_group,
                row: 0,
            })
            .unwrap()
        })
        .collect();
    let mut batch = wcol::OwnedWcolBatch::empty();
    let rows = ids.len();
    batch.push_i64_column(pick[0].column, ids, vec![1; rows]);
    batch.set_row_count(rows).unwrap();
    let mut egress = RowBatchWcsEgress::new();
    egress.push_batch(batch).unwrap();
    egress.push_end().unwrap();
    let (mut picked, mut buf) = (Vec::new(), vec![0u8; 64 << 10]);
    while egress.has_pending_output() {
        let n = egress.poll_write(&mut buf).unwrap();
        picked.extend_from_slice(&buf[..n]);
    }
    let read_back = |config| {
        let LateRead::Graph(
            ExecutionPlan::Graph {
                tasks,
                root_task_id,
                ..
            },
            _,
        ) = plan_late_read(q23, &objects, &picked, 32_768, config).unwrap()
        else {
            panic!("a read-back graph");
        };
        let scans: Vec<_> = tasks
            .iter()
            .filter(|task| task.id != root_task_id)
            .map(|task| decode_node_fragment_program(&task.program).unwrap())
            .collect();
        assert!(scans.len() > 1, "column groups");
        scans
    };
    for (batch_rows, _, fragment) in read_back(&v2) {
        assert_eq!(batch_rows, READ_BACK_BATCH_ROWS);
        assert!(matches!(fragment.scan, Scan::V2(_)));
    }
    // The engine's scanner reads back in the job's batches.
    let mut wide = engine.clone();
    wide.late_rows.wide_bytes = 0;
    for (batch_rows, _, fragment) in read_back(&wide) {
        assert_eq!(batch_rows, 32_768);
        assert_eq!(fragment.scan, Scan::Engine);
    }
}

/// Distinct exchange keys on the full hits footer at the hosted shape (32 scans, 64 reducers).
#[test]
#[ignore = "needs data/hits.footer.bin (full ClickBench footer, gitignored)"]
fn full_hits_distinct_exchange_keys() {
    use wcol::plan::physical_plan::OpKind;
    use wcol::plan::{plan_query_job, PhysicalPlannerConfig};
    let footer = full_hits_footer();
    let mut config = PhysicalPlannerConfig::for_coordinator(32);
    config.hash_aggregate.reducers = Some(64);
    let keys = |sql: &str| {
        let (_, plan, _) = plan_query_job(sql, &[("hits", &footer)], 32, 1024, &config).unwrap();
        plan.operators
            .iter()
            .find_map(|op| match &op.kind {
                OpKind::HashExchange { keys, .. } => Some(keys.len()),
                _ => None,
            })
            .expect("hash exchange")
    };
    // Q13: millions of phrases, each kept whole on one reducer so reducers can rank.
    assert_eq!(
        keys(
            "SELECT SearchPhrase, COUNT(DISTINCT UserID) AS u FROM hits \
              WHERE SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY u DESC LIMIT 10"
        ),
        1
    );
    // Q10/Q11: a few hundred models (dictionary pages under 1 KB), so users spread too.
    assert_eq!(
        keys(
            "SELECT MobilePhoneModel, COUNT(DISTINCT UserID) AS u FROM hits \
              WHERE MobilePhoneModel <> '' GROUP BY MobilePhoneModel ORDER BY u DESC LIMIT 10"
        ),
        2
    );
    assert_eq!(
        keys(
            "SELECT MobilePhone, MobilePhoneModel, COUNT(DISTINCT UserID) AS u FROM hits \
              WHERE MobilePhoneModel <> '' GROUP BY MobilePhone, MobilePhoneModel \
              ORDER BY u DESC LIMIT 10"
        ),
        3
    );
}

/// Q23 prints all 105 columns of its ten rows: on the full hits footer it picks rows from
/// URL and EventTime alone, then reads the rest back in column groups. Q24–Q26 print one
/// column and stay one pass.
#[test]
#[ignore = "needs data/hits.footer.bin (full ClickBench footer, gitignored)"]
fn full_hits_wide_topk_reads_rows_late() {
    use wcol::exec::operators::RowBatchWcsEgress;
    use wcol::plan::late_rows::{plan_late_pick, plan_late_read, LateRead};
    use wcol::plan::physical_plan::OpKind;
    use wcol::plan::PhysicalPlannerConfig;
    use wcol::program::row_id::{row_id, RowPosition};
    use wcol::stream::OwnedWcolBatch;
    let footer = full_hits_footer();
    let objects = [("hits", &footer)];
    let config = PhysicalPlannerConfig::for_coordinator(32);
    let q24 = "SELECT * FROM hits WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10";
    let (_, plan, columns) = plan_late_pick(q24, &objects, 1024, &config)
        .unwrap()
        .expect("Q23 reads its rows late");
    let row_id_column = columns[0].column;
    let decoded = plan
        .operators
        .iter()
        .find_map(|op| match &op.kind {
            OpKind::Decode { groups } => groups.first().map(|group| group.columns.clone()),
            _ => None,
        })
        .unwrap();
    let names: Vec<&str> = decoded
        .iter()
        .filter(|&&column| column != row_id_column)
        .map(|&column| footer.leaves[column as usize].name.as_str())
        .collect();
    assert_eq!(names, ["EventTime", "URL"]);
    for sql in [
        "SELECT SearchPhrase FROM hits WHERE SearchPhrase <> '' ORDER BY EventTime LIMIT 10",
        "SELECT SearchPhrase FROM hits WHERE SearchPhrase <> '' ORDER BY SearchPhrase LIMIT 10",
        "SELECT SearchPhrase FROM hits WHERE SearchPhrase <> '' \
          ORDER BY EventTime, SearchPhrase LIMIT 10",
    ] {
        assert!(
            plan_late_pick(sql, &objects, 1024, &config)
                .unwrap()
                .is_none(),
            "{sql}"
        );
    }
    // Ten winners in the largest row groups: each read-back scan stays near its budget.
    let ids: Vec<i64> = (0..10u32)
        .map(|index| {
            row_id(RowPosition {
                source: 0,
                row_group: index * 20,
                row: u64::from(index),
            })
            .unwrap()
        })
        .collect();
    let mut batch = OwnedWcolBatch::empty();
    batch.push_i64_column(row_id_column, ids.clone(), vec![1; ids.len()]);
    batch.set_row_count(ids.len()).unwrap();
    let mut egress = RowBatchWcsEgress::new();
    egress.push_batch(batch.clone()).unwrap();
    egress.push_end().unwrap();
    let mut picked = Vec::new();
    let mut buf = vec![0u8; 4096];
    while egress.has_pending_output() {
        let n = egress.poll_write(&mut buf).unwrap();
        picked.extend_from_slice(&buf[..n]);
    }
    let LateRead::Graph(ExecutionPlan::Graph { tasks, edges, .. }, columns) =
        plan_late_read(q24, &objects, &picked, 1024, &config).unwrap()
    else {
        panic!("Q23 reads its rows back in a graph");
    };
    assert_eq!(columns.len(), footer.leaves.len());
    let scans = edges.len();
    assert!((8..=32).contains(&scans), "{scans} read-back scans");
    let slots: std::collections::BTreeSet<_> = tasks.iter().map(|task| task.slot).collect();
    assert_eq!(slots.len(), tasks.len(), "every task has its own slot");
    // Scans of one column group balance among themselves; each group's catalog is its own.
    let groups: std::collections::BTreeSet<u32> = tasks
        .iter()
        .filter_map(|task| task.work.as_ref().map(|work| work.group))
        .collect();
    assert!(groups.len() > 1, "column groups share one work group");
}

/// A grouped `approx_count_distinct` charges each group a dense sketch: on the gather plan
/// every scan would ship every region's sketch to one merge (52 MB for A2 on full hits),
/// so RegionID partitions. A few OS values stay gathered.
#[test]
#[ignore = "needs data/hits.footer.bin (full ClickBench footer, gitignored)"]
fn full_hits_grouped_sketches_partition_by_size() {
    use wcol::plan::{plan_query_job, PhysicalPlannerConfig};
    let footer = full_hits_footer();
    let config = PhysicalPlannerConfig::for_coordinator(32);
    let reducers = |sql: &str| {
        let (_, plan, _) = plan_query_job(sql, &[("hits", &footer)], 32, 1024, &config).unwrap();
        plan.metrics.hash_reducers
    };
    assert!(
        reducers(
            "SELECT RegionID, approx_count_distinct(UserID) AS u FROM hits \
              GROUP BY RegionID ORDER BY u DESC LIMIT 10"
        ) > 1
    );
    assert!(
        reducers(
            "SELECT RegionID, SUM(AdvEngineID), COUNT(*) AS c, AVG(ResolutionWidth), \
              approx_count_distinct(UserID) FROM hits GROUP BY RegionID"
        ) > 1
    );
    assert_eq!(
        reducers(
            "SELECT OS, approx_count_distinct(ClientIP), approx_count_distinct(RegionID) \
              FROM hits WHERE EventDate > '2013-07-02' GROUP BY OS"
        ),
        1
    );
    // Without a sketch RegionID's groups fit the gather plan, as before.
    assert_eq!(
        reducers(
            "SELECT RegionID, COUNT(*) AS c FROM hits GROUP BY RegionID ORDER BY c DESC LIMIT 10"
        ),
        1
    );
}

/// A hash Parquet shard export streams its reducer's groups to Parquet frame by frame
/// instead of merging them first. Fed the same one-producer partial stream, it writes the
/// rows the merging finalizer writes.
#[test]
fn shard_export_streams_the_rows_a_finalizer_merges() {
    use wcol::program::coordinator::encode_shard_export_program;
    let file = fixture();
    let sql = "SELECT d, COUNT(*) AS c, SUM(p) AS s, AVG(p) AS a FROM t GROUP BY d";
    let body = format!(
        r#"{{"sources":{{"t":{{"bucket":"output","key":"t.parquet"}}}},"sql":{sql:?},"output":{{"format":"parquet","bucket":"output","prefix":"out/","targetRowGroupRows":16}}}}"#
    );
    let JobPlan::Parquet {
        exec:
            ExecutionPlan::Graph {
                tasks,
                edges,
                root_task_id,
                ..
            },
        ..
    } = job(&body, &[&file], 1)
    else {
        panic!("expected a parquet graph");
    };
    let root = tasks.iter().find(|task| task.id == root_task_id).unwrap();
    assert_eq!(root.program[5], OP_FINALIZE_FRAGMENT);
    let [edge] = edges.as_slice() else {
        panic!("one producer feeds the finalizer");
    };
    let producer = tasks.iter().find(|task| task.id == edge.from).unwrap();
    let partials = run_task(
        &[&file],
        &producer.program,
        producer
            .work
            .as_ref()
            .map_or(&[][..], |work| &work.own_units),
        &[],
    );
    let steps = decode_coordinator_steps(&root.program[14..]).unwrap();
    let merged = run_task(
        &[&file],
        &root.program,
        &[],
        std::slice::from_ref(&partials),
    );
    let streamed = run_task(
        &[&file],
        &encode_shard_export_program(&steps),
        &[],
        &[partials],
    );
    let rows = |parquet: &[u8]| query(parquet, "SELECT d, c, s, a FROM t ORDER BY d", 1);
    assert_eq!(rows(&streamed), rows(&merged));
    assert_eq!(
        rows(&streamed),
        query(&file, &format!("{sql} ORDER BY d"), 1)
    );
}

#[test]
fn json_job_reports_the_aggregate_memory_estimate() {
    let file = fixture();
    let grouped = r#"{"sources":{"t":{"key":"http://x/t.parquet"}},"sql":"SELECT d, COUNT(*) AS c FROM t GROUP BY d","output":{"format":"json"}}"#;
    let JobPlan::Json { group_bytes, .. } = job(grouped, &[&file], 4) else {
        panic!("expected json");
    };
    assert!(
        group_bytes > 0,
        "a GROUP BY carries its group-state estimate"
    );

    let rows = r#"{"sources":{"t":{"key":"http://x/t.parquet"}},"sql":"SELECT d FROM t LIMIT 3","output":{"format":"json"}}"#;
    let JobPlan::Json { group_bytes, .. } = job(rows, &[&file], 4) else {
        panic!("expected json");
    };
    assert_eq!(group_bytes, 0, "a plan without an aggregate has none");
}

#[test]
fn min_and_max_come_from_the_footer_and_match_a_scan() {
    let file = fixture();
    let body = |sql: &str| {
        format!(
            r#"{{"sources":{{"t":{{"key":"http://x/t.parquet"}}}},"sql":{sql:?},"output":{{"format":"json"}}}}"#
        )
    };
    let footer_only = |sql: &str| {
        matches!(
            job(&body(sql), &[&file], 4),
            JobPlan::Json {
                exec: ExecutionPlan::Footer(_),
                ..
            }
        )
    };
    assert!(footer_only("SELECT MIN(d), MAX(d), COUNT(*) FROM t"));
    // DuckDB: min 0, max 49 over 9411 non-null values of 10000 rows.
    assert_eq!(
        query(&file, "SELECT MIN(d), MAX(d), COUNT(*) FROM t", 4),
        r#"{"columns":["min(d)","max(d)","count_star()"],"rows":[[0,49,10000]]}"#
    );
    // A filter that keeps every non-null value forces a scan; both answers agree.
    for (footer, scanned) in [
        (
            "SELECT MIN(d), MAX(d) FROM t",
            "SELECT MIN(d), MAX(d) FROM t WHERE d > -2147483648",
        ),
        (
            "SELECT MIN(p), MAX(p) FROM t",
            "SELECT MIN(p), MAX(p) FROM t WHERE p > -9223372036854775807",
        ),
    ] {
        assert!(!footer_only(scanned), "{scanned} reads rows");
        assert_eq!(
            query(&file, footer, 4),
            query(&file, scanned, 4),
            "{footer}"
        );
    }
    // Anything the footer cannot answer still reads rows.
    assert!(!footer_only("SELECT SUM(d) FROM t"));
    assert!(!footer_only("SELECT MIN(d) FROM t WHERE p > 3"));
}

/// A v2 job's row queries give the engine host's rows: its scans are the v2 host's scan tasks,
/// run in a stream pool, on one node and on three that claim their units.
#[test]
fn a_v2_row_job_gives_the_engine_hosts_rows() {
    let file = fixture();
    for sql in [
        "SELECT * FROM t",
        "SELECT p, d FROM t WHERE d > 30",
        "SELECT * FROM t WHERE p > 1000000 ORDER BY p DESC LIMIT 7 OFFSET 2",
        "SELECT d FROM t WHERE p < 5000000 LIMIT 20",
    ] {
        for nodes in [1, 3] {
            let engine = query(&file, sql, nodes);
            assert!(engine.len() > 10, "{sql}: {engine}");
            let v2 = json_job(&file, sql, nodes, V2);
            assert!(scan_programs(&v2) > 0, "{sql}: no scan task on the v2 host");
            assert_eq!(json_answer(&file, v2), engine, "{sql} on {nodes} nodes");
        }
    }
}

/// `run_native`'s orders: tier priority, and seeds that pick tasks and delay I/O at random.
fn native_orders() -> impl Iterator<Item = Order> {
    std::iter::once(Order::Tiers).chain((0..20).map(Order::Seeded))
}

/// Every sink's bytes, in plan order, as `run_native` writes them.
fn native(file: &[u8], exec: &ExecutionPlan, order: Order) -> Vec<Vec<u8>> {
    run_native(exec, &[file], order)
        .unwrap_or_else(|err| panic!("{order:?}: {err}"))
        .sinks
        .into_iter()
        .map(|sink| sink.bytes)
        .collect()
}

/// A JSON answer's rows, sorted when `sorted`: an unordered query promises a multiset.
fn json_rows(json: &str, sorted: bool) -> Vec<String> {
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

/// What two runs of a job must agree on.
type Same = Box<dyn Fn(&[Vec<u8>]) -> Vec<String>>;

/// On every job `run_graph` can run, every order of `run_native` writes what it does: json
/// aggregates, rows and top-k, a scan export's parts, an ordered file and an aggregate one.
/// An ordered answer has the same rows in the same order; an unordered one the same rows.
/// Bytes can differ: producers' streams interleave, so frames are cut, and scans claim
/// units, in the order the tasks run.
#[test]
fn run_native_writes_what_run_graph_does_in_every_order() {
    let file = fixture();
    let parts = |sorted: bool| -> Same {
        Box::new(move |parts| {
            let mut rows: Vec<String> = parts
                .iter()
                .flat_map(|part| json_rows(&query(part, "SELECT * FROM t", 1), false))
                .collect();
            if sorted {
                rows.sort();
            }
            rows
        })
    };
    let mut cases: Vec<(String, ExecutionPlan, Same)> = Vec::new();
    for nodes in [1, 3] {
        for (sql, ordered) in [
            (
                "SELECT d, COUNT(*) AS c, SUM(p) AS s, AVG(p) AS a FROM t GROUP BY d ORDER BY d",
                true,
            ),
            ("SELECT COUNT(DISTINCT p) AS c FROM t WHERE d > 3", true),
            ("SELECT d, p FROM t ORDER BY p DESC, d LIMIT 7", true),
            ("SELECT d, MAX(p) AS m FROM t GROUP BY d", false),
            // Under the 1000-row cap: a capped unordered answer may keep any of its rows.
            ("SELECT d, p FROM t WHERE d < 3", false),
        ] {
            let JobPlan::Json {
                exec,
                columns,
                row_cap,
                ..
            } = json_job(&file, sql, nodes, "")
            else {
                panic!("expected json");
            };
            let same: Same = Box::new(move |out| {
                json_rows(&rows_json(&columns, &out[0], row_cap).unwrap(), !ordered)
            });
            cases.push((format!("{sql} on {nodes}"), exec, same));
        }
        for (sql, same) in [
            (None, parts(true)),
            (Some("SELECT d, p FROM t ORDER BY p, d"), parts(false)),
            (
                Some("SELECT d, COUNT(*) AS c FROM t GROUP BY d"),
                parts(true),
            ),
        ] {
            let exec = export_job(&file, sql, nodes, 512 << 20);
            cases.push((format!("export {sql:?} on {nodes}"), exec, same));
        }
    }
    for (name, exec, same) in &cases {
        let (_, expected) = run_graph(&file, exec);
        let expected = same(&expected);
        for order in native_orders() {
            assert!(
                same(&native(&file, exec, order)) == expected,
                "{name}, {order:?}"
            );
        }
    }
}

/// `run_native` runs a v2 row job's scan tasks: in every order, its rows are the engine
/// host's, on one node and on three that claim their units. An ordered answer has them in
/// the same order.
#[test]
fn run_native_runs_v2_row_jobs_to_the_engine_hosts_rows() {
    let file = fixture();
    // Unordered answers stay under the 1000-row cap, which may keep any of their rows.
    for (sql, ordered) in [
        ("SELECT * FROM t WHERE d < 3", false),
        ("SELECT p, d FROM t WHERE d > 30 AND p < 200000000", false),
        ("SELECT d, p FROM t ORDER BY p DESC, d LIMIT 7", true),
        (
            "SELECT * FROM t WHERE p > 1000000 ORDER BY p, d LIMIT 9 OFFSET 2",
            true,
        ),
    ] {
        for nodes in [1, 3] {
            let expected = json_rows(&query(&file, sql, nodes), !ordered);
            assert!(
                (1..1000).contains(&expected.len()),
                "{sql}: {} rows",
                expected.len()
            );
            let JobPlan::Json {
                exec,
                columns,
                row_cap,
                ..
            } = json_job(&file, sql, nodes, V2)
            else {
                panic!("expected json");
            };
            for order in native_orders() {
                let out = native(&file, &exec, order);
                let rows = json_rows(&rows_json(&columns, &out[0], row_cap).unwrap(), !ordered);
                assert_eq!(rows, expected, "{sql} on {nodes}, {order:?}");
            }
        }
    }
}

/// Every row of Parquet `file`, as JSON, under a cap no fixture reaches.
fn every_row(file: &[u8]) -> Vec<String> {
    let body = r#"{"sources":{"t":{"key":"http://x/t.parquet"}},"sql":"SELECT * FROM t","output":{"format":"json","rowCap":1000000}}"#;
    json_rows(&json_answer(file, job(body, &[file], 1)), false)
}

/// v2 exports write the engine host's bytes: each scan's file, partitioned files, and
/// ordered files, sorted at the root on one node and by range workers on two and three. In
/// every order of `run_native` their rows are the same; in tier order, so are their bytes.
#[test]
fn v2_exports_write_the_engine_hosts_files() {
    use wcol_engine_v2::scan_task::program::RowSend;
    type Sends = fn(&RowSend) -> bool;
    let file = fixture();
    let parquet: Sends = |send| matches!(send, RowSend::Parquet { partition_columns, .. } if partition_columns.is_empty());
    let partitioned: Sends = |send| matches!(send, RowSend::Parquet { partition_columns, .. } if !partition_columns.is_empty());
    let cases: [(Option<&str>, &str, Option<Sends>); 5] = [
        (None, "", Some(parquet)),
        (
            Some("SELECT p, d FROM t WHERE p > 1000000"),
            "",
            Some(parquet),
        ),
        (
            Some("SELECT d, p FROM t WHERE d < 10"),
            r#","partitionBy":["d"]"#,
            Some(partitioned),
        ),
        // Ordered: sorted at the root on one node, else split by range.
        (Some("SELECT d, p FROM t ORDER BY p, d"), "", None),
        (
            Some("SELECT p, d FROM t WHERE d > 5 ORDER BY d DESC, p"),
            "",
            None,
        ),
    ];
    // A target file of one byte spreads every export over all its nodes.
    for nodes in [1, 2, 3] {
        for (sql, output, sends) in cases {
            let sends = sends.unwrap_or(if nodes == 1 {
                |send| matches!(send, RowSend::Coordinator)
            } else {
                |send| matches!(send, RowSend::Ranges { .. })
            });
            let name = format!("{sql:?}{output} on {nodes}");
            let engine = export_plan(&file, sql, nodes, 1, output, "", Some(1));
            let v2 = export_plan(&file, sql, nodes, 1, output, V2, Some(1));
            let sent = scan_sends(&v2);
            assert_eq!(sent.len(), nodes as usize, "{name}: {sent:?}");
            assert!(sent.iter().all(sends), "{name}: {sent:?}");
            let expected = native(&file, &engine, Order::Tiers);
            assert!(expected.iter().any(|bytes| !bytes.is_empty()), "{name}");
            assert!(
                native(&file, &v2, Order::Tiers) == expected,
                "{name}: bytes"
            );
            let rows = |parts: &[Vec<u8>]| -> Vec<String> {
                let mut rows: Vec<String> = parts
                    .iter()
                    // Partitioned frames are compared as bytes; a node whose rows were all
                    // filtered out writes a file with no row groups.
                    .filter(|part| {
                        part.starts_with(b"PAR1") && !footer(part).plan.chunks.is_empty()
                    })
                    .flat_map(|part| every_row(part))
                    .collect();
                rows.sort();
                rows
            };
            let expected = rows(&expected);
            for order in native_orders() {
                assert_eq!(
                    rows(&native(&file, &v2, order)),
                    expected,
                    "{name}, {order:?}"
                );
            }
        }
    }
}

/// v2 scans that split their rows by range send each range the rows the engine's scan
/// sends it, port by port: what each range worker reads is the same on either host.
#[test]
fn v2_range_scans_send_the_engine_hosts_rows() {
    use wcol::plan::result::ResultColumn;
    use wcol_engine_v2::scan_task::program::{decode_scan_program, RowSend, ScanOutput};
    let file = fixture();
    // The last query's rows all sort before the split, so its upper range gets nothing.
    for (sql, reached) in [
        ("SELECT d, p FROM t ORDER BY p, d", 2),
        ("SELECT p, d FROM t WHERE d > 5 ORDER BY d DESC, p", 2),
        ("SELECT p, d FROM t WHERE p < 100000000 ORDER BY p", 1),
    ] {
        let engine = export_plan(&file, Some(sql), 3, 1, "", "", Some(1));
        let v2 = export_plan(&file, Some(sql), 3, 1, "", V2, Some(1));
        let (ExecutionPlan::Graph { tasks: old, .. }, ExecutionPlan::Graph { tasks: new, .. }) =
            (&engine, &v2)
        else {
            panic!("graphs");
        };
        let scans: Vec<_> = new
            .iter()
            .filter(|task| task.program[5] == OP_SCAN_V2)
            .collect();
        assert_eq!(scans.len(), 3, "{sql}");
        for (task, old) in scans.into_iter().zip(old) {
            let mut cur = wcol::program::PlanCursor::new(&task.program[6..]);
            let ScanOutput::Rows(rows) = decode_scan_program(&mut cur).unwrap().output else {
                panic!("{sql}: a scan combines");
            };
            let RowSend::Ranges { splits, .. } = &rows.send else {
                panic!("{sql}: {:?}", rows.send);
            };
            let ports = splits.len() as u32 + 1;
            let columns: Vec<ResultColumn> = rows
                .columns
                .iter()
                .map(|&column| ResultColumn {
                    name: column.to_string(),
                    column,
                })
                .collect();
            let ranges = |bytes: Vec<Vec<u8>>| -> Vec<Vec<String>> {
                bytes
                    .iter()
                    .map(|port| {
                        let mut rows = json_rows(&rows_json(&columns, port, 0).unwrap(), true);
                        rows.sort();
                        rows
                    })
                    .collect()
            };
            let own_units = |task: &wcol::plan::ExecutionTask| {
                task.work
                    .as_ref()
                    .map_or(Vec::new(), |work| work.own_units.clone())
            };
            let old_bytes = run_pool(&file, &old.program, &own_units(old), ports);
            let new_bytes = run_pool(&file, &task.program, &own_units(task), ports);
            let expected = ranges(old_bytes.clone());
            let ranges_reached = expected.iter().filter(|rows| !rows.is_empty()).count();
            assert_eq!(ranges_reached, reached, "{sql}");
            assert_eq!(
                ranges(new_bytes.clone()),
                expected,
                "{sql}, task {}",
                task.id
            );
            assert!(new_bytes == old_bytes, "{sql}, task {}: bytes", task.id);
            let short = StreamPoolSession::open_graph(
                &task.program,
                RING,
                0,
                ports - 1,
                64 << 10,
                64 << 10,
                1,
            );
            assert!(short.is_err(), "{sql}: a pool short of a port opened");
        }
    }
}

/// The tasks that write a single-file export's shards are its Parquet sinks: a gather's
/// root or a range sort's range workers, never a hash reducer, which sends on. A hash
/// export finds none: the engine host tags its parts with the reducer's id, not the shard
/// export task's, so a concat over the shard export tasks would miss them.
#[test]
fn shard_writers_are_the_parquet_sinks() {
    use wcol::plan::execution_graph::parquet_export_shard_task_ids;
    use wcol::plan::output_plan::OutputFinalizer;
    let file = fixture();
    let group = "SELECT d, COUNT(*) AS c FROM t GROUP BY d";
    for (sql, hints, nodes, writers) in [
        (group, "", 3, 1),
        (group, r#","hashReducers":2"#, 3, 0),
        ("SELECT d, p FROM t ORDER BY p, d", "", 2, 2),
        ("SELECT d, p FROM t ORDER BY p, d", "", 3, 2),
    ] {
        let single_file = r#","layout":"single_file""#;
        let exec = export_plan(&file, Some(sql), nodes, 1, single_file, hints, Some(1));
        let ExecutionPlan::Graph {
            tasks,
            edges,
            root_task_id,
            finalizer,
            ..
        } = &exec
        else {
            panic!("{sql}: a graph");
        };
        let shards = parquet_export_shard_task_ids(tasks, edges);
        match finalizer {
            OutputFinalizer::ConcatParquet { partition_order } if writers > 1 => {
                assert_eq!(partition_order, &shards, "{sql}{hints}: concat order")
            }
            OutputFinalizer::None if writers <= 1 => {}
            other => panic!("{sql}{hints} on {nodes}: {other:?}"),
        }
        assert_eq!(shards.len(), writers, "{sql}{hints} on {nodes}: {shards:?}");
        for id in &shards {
            assert!(
                !edges.iter().any(|edge| edge.from == *id),
                "{sql}: {id} sends on"
            );
            let task = tasks.iter().find(|task| task.id == *id).unwrap();
            assert_ne!(task.program[5], OP_HASH_REDUCER, "{sql}: a reducer writes");
        }
        if writers == 0 {
            continue;
        }
        if writers == 1 {
            assert_eq!(shards, [*root_task_id], "{sql}: the gather's root");
        } else {
            let fed: Vec<u32> = shards
                .iter()
                .map(|id| edges.iter().filter(|edge| edge.to == *id).count() as u32)
                .collect();
            assert!(fed.iter().all(|&inputs| inputs > 0), "{sql}: {fed:?}");
        }
    }
}

/// A late row job's answer, as the coordinator gets it: `run` runs the pick graph, then the
/// read-back graph planned from its rows, and the rows are joined by row id in pick order.
/// Its scans read the job's batches of 32,768 rows; a v2 read-back's scan tasks read
/// `READ_BACK_BATCH_ROWS`.
fn late_answer(
    file: &[u8],
    body: &str,
    nodes: u32,
    run: &dyn Fn(&ExecutionPlan) -> Vec<u8>,
) -> String {
    use wcol::plan::late_rows::READ_BACK_BATCH_ROWS;
    use wcol_engine_v2::scan_task::program::decode_scan_program;
    const BATCH_ROWS: u32 = 32_768;
    let request = PlanRequest {
        max_nodes: nodes,
        batch_rows: BATCH_ROWS,
        body,
        footers: vec![footer(file)],
        min_bytes_per_node: None,
        hash_reducers: None,
    };
    let (job, _) = job_sources(body).unwrap();
    let JobPlan::LateRows {
        exec,
        columns,
        row_cap,
        ..
    } = plan_job(&job, &request.footers, nodes, BATCH_ROWS, None, None, body).unwrap()
    else {
        panic!("{body}: rows are not read late");
    };
    let picked = run(&exec);
    let row_id = columns[0].column;
    let order = i64_column_values(&picked, row_id).unwrap();
    let (columns, rows) = match plan_job_late_read(&request, &picked).unwrap() {
        LateRead::Nothing(columns) => (columns, Vec::new()),
        LateRead::Graph(exec, columns) => {
            let ExecutionPlan::Graph { tasks, .. } = &exec else {
                panic!("a read-back graph");
            };
            let reads: Vec<u32> = tasks
                .iter()
                .filter(|task| task.program[5] == OP_SCAN_V2)
                .map(|task| {
                    let mut cur = wcol::program::PlanCursor::new(&task.program[6..]);
                    decode_scan_program(&mut cur).unwrap().batch_rows
                })
                .collect();
            assert!(!reads.is_empty(), "{body}: no scan task reads back");
            assert!(
                reads.iter().all(|&rows| rows == READ_BACK_BATCH_ROWS),
                "{reads:?}"
            );
            (columns, run(&exec))
        }
    };
    rows_by_id_json(&columns, row_id, &order, &rows, row_cap).unwrap()
}

/// Q23 on the v2 host reads its rows late, as scanner v2 must: the pick graph's scans and the
/// read-back's are scan tasks, and its rows are the engine host's one-pass rows, through
/// `run_graph` and through `run_native` in tier order and a seeded one.
#[test]
fn q23_reads_its_rows_late_on_the_v2_host() {
    let file = std::fs::read(
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../data/hits_subset_500k.parquet"),
    )
    .unwrap();
    let sql = "SELECT * FROM t WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10";
    let nodes = 4;
    let expected = query(&file, sql, nodes);
    assert!(expected.contains("google"), "{expected}");
    let body = format!(
        r#"{{"sources":{{"t":{{"key":"http://x/t.parquet"}}}},"sql":{sql:?},"output":{{"format":"json"}}{V2}}}"#
    );
    let graph = |exec: &ExecutionPlan| {
        assert!(scan_programs_in(exec) > 0, "no scan task picks");
        run_graph(&file, exec).1.remove(0)
    };
    assert_eq!(
        late_answer(&file, &body, nodes, &graph),
        expected,
        "run_graph"
    );
    for order in [Order::Tiers, Order::Seeded(7)] {
        let native = |exec: &ExecutionPlan| native(&file, exec, order).remove(0);
        assert_eq!(
            late_answer(&file, &body, nodes, &native),
            expected,
            "{order:?}"
        );
    }
}

/// How many of `exec`'s v2 scan tasks combine.
fn combines_in(exec: &ExecutionPlan) -> usize {
    use wcol_engine_v2::scan_task::program::{decode_scan_program, ScanOutput};
    let ExecutionPlan::Graph { tasks, .. } = exec else {
        return 0;
    };
    tasks
        .iter()
        .filter(|task| task.program[5] == OP_SCAN_V2)
        .filter(|task| {
            let mut cur = wcol::program::PlanCursor::new(&task.program[6..]);
            let program = decode_scan_program(&mut cur).unwrap();
            matches!(program.output, ScanOutput::Combine(_))
        })
        .count()
}

/// A JSON job's answer over `file`, its tasks run natively in `order`.
fn native_answer(file: &[u8], plan: &JobPlan, order: Order) -> String {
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
        exec => rows_json(columns, &native(file, exec, order)[0], *row_cap).unwrap(),
    }
}

/// Whether two answers have the same rows, in order when `ordered`: integers exactly, floats
/// within a relative 1e-9, as float sums differ in their last bits when scans add in another
/// order.
fn same_answer(a: &str, b: &str, ordered: bool) -> bool {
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
            (Value::Object(x), Value::Object(y)) => {
                x.len() == y.len() && x.iter().all(|(k, v)| y.get(k).is_some_and(|w| close(v, w)))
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

/// v2 aggregate jobs, their scans combining, give the engine host's rows natively in every
/// order: on one node and three, through hash reducers or straight to the finaliser, with
/// NULL keys and inputs, offsets, COUNT(DISTINCT) pairs, approx distinct and filters.
#[test]
fn run_native_runs_v2_aggregate_jobs_to_the_engine_hosts_rows() {
    let file = fixture();
    let queries = [
        "SELECT d, COUNT(*) AS c, COUNT(p) AS n, SUM(p) AS s, AVG(p) AS a, MIN(p) AS lo, MAX(p) AS hi FROM t GROUP BY d",
        "SELECT COUNT(*) AS c, SUM(p) AS s, MIN(d) AS lo FROM t WHERE p > 1000",
        "SELECT COUNT(*) AS c, COUNT(p) AS n, SUM(p) AS s, SUM(p + 3) AS s3, SUM(p - 7) AS s7, MIN(p + 1) AS lo, MAX(p - 2) AS hi, AVG(p + 5) AS a FROM t",
        "SELECT d, SUM(p + 3) AS s, MIN(p + 1) AS lo FROM t GROUP BY d ORDER BY d",
        "SELECT d, COUNT(DISTINCT p) AS c, COUNT(*) AS n FROM t GROUP BY d ORDER BY d",
        "SELECT COUNT(DISTINCT p) AS c FROM t WHERE d > 3",
        "SELECT d, APPROX_COUNT_DISTINCT(p) AS a FROM t GROUP BY d",
        "SELECT p, COUNT(*) AS c FROM t GROUP BY p ORDER BY c DESC, p LIMIT 5",
    ];
    for sql in queries {
        for nodes in [1, 3] {
            for hints in ["", r#","hashReducers":2"#] {
                let engine = json_job(&file, sql, nodes, hints);
                let expected = native_answer(&file, &engine, Order::Tiers);
                let v2 = json_job(&file, sql, nodes, &format!("{hints}{V2}"));
                let JobPlan::Json { exec, .. } = &v2 else {
                    panic!("expected json");
                };
                assert!(combines_in(exec) > 0, "{sql}: no scan combines");
                let ordered = sql.contains("ORDER BY");
                for order in native_orders() {
                    let answer = native_answer(&file, &v2, order);
                    assert!(
                        same_answer(&answer, &expected, ordered),
                        "{sql} on {nodes}{hints}, {order:?}:\n{answer}\n{expected}"
                    );
                }
            }
        }
    }
}

/// Every ClickBench query whose scans combine, on the hits subset: the v2 host's rows
/// natively are the engine host's on 1, 2 and 4 nodes, with strings, floats, pairs and
/// sketches.
#[test]
fn clickbench_aggregates_on_the_v2_host_are_the_engine_hosts() {
    let file = std::fs::read(
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../data/hits_subset_500k.parquet"),
    )
    .unwrap();
    let tsv = std::fs::read_to_string(
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../scripts/clickbench-queries.tsv"),
    )
    .unwrap();
    let plan = |sql: &str, nodes: u32, hints: &str| {
        let body = format!(
            r#"{{"sources":{{"t":{{"key":"http://x/t.parquet"}}}},"sql":{sql:?},"output":{{"format":"json"}}{hints}}}"#
        );
        let (request, _) = job_sources(&body).unwrap();
        plan_job(&request, &[footer(&file)], nodes, 1024, None, None, &body)
    };
    let (mut ran, mut differ, mut refused) = (Vec::new(), Vec::new(), Vec::new());
    for (label, sql) in tsv.lines().filter_map(|line| line.split_once('\t')) {
        let sql = sql
            .trim()
            .trim_end_matches(';')
            .replace("FROM hits", "FROM t");
        // What the engine host cannot plan is not the v2 host's to run.
        let Ok(engine) = plan(&sql, 2, "") else {
            continue;
        };
        let expected = native_answer(&file, &engine, Order::Tiers);
        let mut combined = false;
        for nodes in [1, 2, 4] {
            let v2 = match plan(&sql, nodes, V2) {
                Ok(v2) => v2,
                Err(err) => {
                    refused.push(format!("{label} on {nodes}: {err}"));
                    continue;
                }
            };
            let JobPlan::Json { exec, .. } = &v2 else {
                continue;
            };
            if combines_in(exec) == 0 {
                continue;
            }
            combined = true;
            let answer = native_answer(&file, &v2, Order::Tiers);
            if !same_answer(&answer, &expected, sql.contains("ORDER BY")) {
                differ.push(format!(
                    "{label} on {nodes}: {sql}\n  v2:     {answer:.400}\n  engine: {expected:.400}"
                ));
            }
        }
        if combined {
            ran.push(label);
        }
    }
    println!("refused by v2: {refused:#?}");
    assert!(
        differ.is_empty(),
        "{} differ:\n{}",
        differ.len(),
        differ.join("\n")
    );
    assert!(ran.len() > 20, "{ran:?}");
    println!("{} ClickBench aggregates: {ran:?}", ran.len());
}

/// Filters the scanner evaluates, INT compares (Q19 Eq, Q1 and Q7 Ne) and LIKE (Q20), give the
/// engine host's answers.
#[test]
fn clickbench_fused_filters_give_the_engine_hosts_answers() {
    let file = std::fs::read(
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../data/hits_subset_500k.parquet"),
    )
    .unwrap();
    let queries = [
        (
            "Q1",
            "SELECT COUNT(*) FROM t WHERE AdvEngineID <> 0",
            false,
        ),
        (
            "Q19",
            "SELECT UserID FROM t WHERE UserID = 435090932899640449",
            true,
        ),
        (
            "Q20",
            "SELECT COUNT(*) FROM t WHERE URL LIKE '%google%'",
            false,
        ),
        (
            "Q7",
            "SELECT AdvEngineID, COUNT(*) FROM t WHERE AdvEngineID <> 0 GROUP BY AdvEngineID ORDER BY COUNT(*) DESC",
            true,
        ),
    ];
    let plan = |sql: &str, hints: &str| {
        let body = format!(
            r#"{{"sources":{{"t":{{"key":"http://x/t.parquet"}}}},"sql":{sql:?},"output":{{"format":"json"}}{hints}}}"#
        );
        let (request, _) = job_sources(&body).unwrap();
        plan_job(&request, &[footer(&file)], 1, 1024, None, None, &body)
            .unwrap_or_else(|err| panic!("{sql}: {err}"))
    };
    for (label, sql, order) in queries {
        let v2 = native_answer(&file, &plan(sql, V2), Order::Tiers);
        let engine = native_answer(&file, &plan(sql, ""), Order::Tiers);
        assert!(
            same_answer(&v2, &engine, order),
            "{label} differs\n  v2:     {v2:.400}\n  engine: {engine:.400}"
        );
    }
}

/// A hash job's scans, reducers and finaliser give the rows its gather does, in every order,
/// spilling or not. `run_graph` runs two tiers, so it cannot run this graph.
#[test]
fn run_native_runs_a_hash_job_to_its_gathers_rows() {
    let file = fixture();
    let sql = "SELECT d, COUNT(DISTINCT p) AS c, SUM(p) AS s FROM t GROUP BY d ORDER BY d";
    let expected = query(&file, sql, 1);
    for (hints, spills) in [
        (r#","hashReducers":2"#, false),
        (
            r#","hashReducers":4,"groupSpill":true,"targetGroupBytes":2048,"hardGroupBytes":1048576"#,
            true,
        ),
    ] {
        let body = format!(
            r#"{{"sources":{{"t":{{"key":"http://x/t.parquet"}}}},"sql":{sql:?},"output":{{"format":"json"}}{hints}}}"#
        );
        let (request, _) = job_sources(&body).unwrap();
        let JobPlan::Json {
            exec,
            columns,
            row_cap,
            ..
        } = plan_job(&request, &[footer(&file)], 3, 1024, Some(1), None, &body).unwrap()
        else {
            panic!("expected json");
        };
        let ExecutionPlan::Graph { tasks, .. } = &exec else {
            panic!("expected a graph");
        };
        assert!(
            tasks.iter().any(|t| t.program[5] == OP_HASH_REDUCER),
            "{hints}: no hash reducer"
        );
        for order in native_orders() {
            let run = run_native(&exec, &[&file], order).unwrap();
            assert_eq!(run.spilled_bytes > 0, spills, "{hints}, {order:?}");
            let [root] = run.sinks.as_slice() else {
                panic!("one root");
            };
            assert_eq!(
                rows_json(&columns, &root.bytes, row_cap).unwrap(),
                expected,
                "{hints}, {order:?}"
            );
        }
    }
}

/// A graph that cannot finish fails with `Stalled`, naming what each task waits on, rather
/// than hanging. Here one scan of a hash job is gone, so its reducers wait on a stream that
/// never comes.
#[test]
fn run_native_fails_a_graph_that_cannot_finish() {
    let file = fixture();
    let sql = "SELECT d, COUNT(*) AS c FROM t GROUP BY d";
    let body = format!(
        r#"{{"sources":{{"t":{{"key":"http://x/t.parquet"}}}},"sql":{sql:?},"output":{{"format":"json"}},"hashReducers":2}}"#
    );
    let (request, _) = job_sources(&body).unwrap();
    let JobPlan::Json { mut exec, .. } =
        plan_job(&request, &[footer(&file)], 3, 1024, Some(1), None, &body).unwrap()
    else {
        panic!("expected json");
    };
    let ExecutionPlan::Graph { tasks, edges, .. } = &mut exec else {
        panic!("expected a graph");
    };
    let gone = tasks.iter().find(|task| task.work.is_some()).unwrap().id;
    tasks.retain(|task| task.id != gone);
    edges.retain(|edge| edge.from != gone);
    // The reducers' streams from the other scans have ended: their programs wait on the
    // missing one, which has no port. The root waits on the reducers.
    let expected: Vec<(u32, Wait)> = tasks
        .iter()
        .filter(|task| task.work.is_none())
        .map(|task| {
            let reducer = task.program[5] == OP_HASH_REDUCER;
            (task.id, if reducer { Wait::Nothing } else { Wait::Input })
        })
        .collect();
    assert_eq!(expected.len(), 3);
    for order in native_orders() {
        assert_eq!(
            run_native(&exec, &[&file], order),
            Err(NativeError::Stalled {
                waiting: expected.clone()
            }),
            "{order:?}"
        );
    }
}

/// One row group of `rows` distinct `i64`s in column `v`, shuffled: big enough that edges
/// carry more than a slot and spill runs take more than one read.
fn big_fixture(rows: usize) -> Vec<u8> {
    use compact_parquet_thrift::encode::{
        scratch_len, write_file, ChunkPlace, Column, ColumnValues, SNAPPY,
    };
    let values: Vec<i64> = (0..rows as i64)
        .map(|i| (i * 7_919) % rows as i64)
        .collect();
    let column = Column {
        name: "v",
        rows,
        codec: SNAPPY,
        present: None,
        values: ColumnValues::I64(&values),
    };
    let mut places = [ChunkPlace::default()];
    let mut scratch = vec![0u8; scratch_len(rows, rows * 8).unwrap()];
    let mut table = vec![0u32; 256];
    let mut file = vec![0u8; rows * 16 + (1 << 20)];
    let n = write_file(
        &mut file,
        rows as i64,
        std::slice::from_ref(&column),
        &mut places,
        &mut scratch,
        &mut table,
    )
    .unwrap();
    file.truncate(n);
    file
}

/// Streams longer than a slot: an edge copies a 128 KiB output slot in pieces its consumer's
/// 64 KiB input slot holds, and a scan finishes with more output than one slot.
#[test]
fn run_native_carries_streams_longer_than_a_slot() {
    let file = big_fixture(200_000);
    let exec = export_job(&file, Some("SELECT v FROM t ORDER BY v"), 1, 512 << 20);
    let (_, expected) = run_graph(&file, &exec);
    let ExecutionPlan::Graph { edges, .. } = &exec else {
        panic!("expected a graph");
    };
    assert!(!edges.is_empty());
    let rows = |parts: &[Vec<u8>]| {
        query(
            &parts[0],
            "SELECT COUNT(*), MIN(v), MAX(v), SUM(v) FROM t",
            1,
        )
    };
    for order in [Order::Tiers, Order::Seeded(0), Order::Seeded(1)] {
        let got = native(&file, &exec, order);
        assert_eq!(got.len(), 1);
        assert!(got[0].len() > 1 << 20, "{} bytes", got[0].len());
        assert_eq!(rows(&got), rows(&expected), "{order:?}");
        let order_by = "SELECT v FROM t LIMIT 3 OFFSET 150000";
        assert_eq!(
            query(&got[0], order_by, 1),
            query(&expected[0], order_by, 1)
        );
    }
}

/// A hash job whose reducers spill runs longer than one run read gives the right rows.
#[test]
fn run_native_reads_long_spill_runs_back() {
    let file = big_fixture(200_000);
    let sql = "SELECT v, COUNT(*) AS c FROM t GROUP BY v ORDER BY v LIMIT 5 OFFSET 123456";
    // Every value is distinct, so each counts once. (The runtime tests' `run_task` cannot read
    // this file: it splits a read at its ring size, and the column chunk is larger.)
    let expected =
        r#"{"columns":["v","c"],"rows":[[123456,1],[123457,1],[123458,1],[123459,1],[123460,1]]}"#;
    let body = format!(
        r#"{{"sources":{{"t":{{"key":"http://x/t.parquet"}}}},"sql":{sql:?},"output":{{"format":"json"}},"hashReducers":2,"groupSpill":true,"targetGroupBytes":1048576,"hardGroupBytes":2097152}}"#
    );
    let (request, _) = job_sources(&body).unwrap();
    let JobPlan::Json {
        exec,
        columns,
        row_cap,
        ..
    } = plan_job(&request, &[footer(&file)], 1, 1024, Some(1), None, &body).unwrap()
    else {
        panic!("expected json");
    };
    for order in [Order::Tiers, Order::Seeded(0), Order::Seeded(1)] {
        let run = run_native(&exec, &[&file], order).unwrap();
        assert!(
            run.spilled_bytes > 1 << 20,
            "{order:?}: {}",
            run.spilled_bytes
        );
        let [root] = run.sinks.as_slice() else {
            panic!("one root");
        };
        assert_eq!(
            rows_json(&columns, &root.bytes, row_cap).unwrap(),
            expected,
            "{order:?}"
        );
    }
}
