//! `POST /jobs` plans run natively: json, parquet export (per-node parts, a root-written file,
//! an aggregate), and the finaliser's concat. Exported files are read back by a job over them.
//! Answers are DuckDB's on the same file.

#[path = "../common/claims.rs"]
mod claims;
#[path = "../common/duckdb.rs"]
mod duckdb;
#[path = "../common/jobs.rs"]
mod jobs;

use std::path::PathBuf;
use std::sync::Arc;

use duckdb::duckdb_answers;
use jobs::{
    any_rows_at_limit, capped_json_body, executors, fixture_path, footer, footer_bytes, for_native,
    hits_subset_path, job, json_body, json_job, json_rows, native, native_answer, native_orders,
    plan, query, request, same_answer, table_answer, thread_counts, FileRun, BATCH_ROWS,
};
use wcol::native_job::{run_job, Runner};
use wcol_data::error::{ErrorClass, WcolError};
use wcol_exec::program::result_columns::ResultColumn;
use wcol_exec::stream_pool::{
    PoolPorts, ReadAt, StreamPoolSession, STEP_FAILED, STEP_FINISHED, STEP_PROGRESS,
};
use wcol_exec::tasks::finalise::coordinator::CoordinatorStep;
use wcol_exec::tasks::finalise::json::rows_json;
use wcol_exec::tasks::scan::program::ScanProgram;
use wcol_exec::transport::port_budget::{Slots, EDGE_BYTES};
use wcol_exec::transport::spill::RunParts;
use wcol_host::run_native::{
    check_budget, run_native, Executor, Memory, NativeError, Order, Source, Threads,
};
use wcol_parquet::{plan_footer, Plan};
use wcol_plan::plan::execution_graph::{result_json, EdgeTransport};
use wcol_plan::plan::job_plan::{
    job_sources, plan_next, plan_rows, JobPlan, JsonGraph, ParquetGraph, PlanRequest, Stage,
};
use wcol_plan::plan::output_plan::OutputDestination;
use wcol_plan::plan::{
    concat_program_from_footers, ExecutionGraph, ExecutionPlan, ExecutionTask, RootOutputKind,
    TableFile, TaskProgram,
};

const NULLS: &str = "duckdb_nulls.parquet";

fn fixture() -> Vec<u8> {
    std::fs::read(fixture_path(NULLS)).unwrap()
}

fn hits_subset() -> Vec<u8> {
    std::fs::read(hits_subset_path()).expect("committed hits sample")
}

/// The first graph of `body`'s job over `file`, as many of its `nodes` scans as it has row groups.
fn spread_job(body: &str, file: &[u8], nodes: u32) -> JobPlan {
    let request = PlanRequest {
        min_bytes_per_node: Some(1),
        ..request(body, &[file], nodes, BATCH_ROWS).unwrap()
    };
    plan_next(&request, &[]).unwrap()
}

/// How many of `plan`'s tasks run a scan program.
fn scan_programs(plan: &JobPlan) -> usize {
    match plan {
        JobPlan::Json(Stage::Last, JsonGraph { exec, .. }) => scan_programs_in(exec),
        _ => 0,
    }
}

/// `exec`'s scan tasks, each with its program.
fn scan_tasks(exec: &ExecutionPlan) -> Vec<(&ExecutionTask, &ScanProgram)> {
    let ExecutionPlan::Graph(ExecutionGraph { tasks, .. }) = exec else {
        return Vec::new();
    };
    tasks
        .iter()
        .filter_map(|task| match &task.program {
            TaskProgram::Scan(scan) => Some((task, scan)),
            _ => None,
        })
        .collect()
}

fn is_reducer(task: &ExecutionTask) -> bool {
    matches!(task.program, TaskProgram::Reducer(_))
}

/// Where each of `exec`'s scan tasks sends its rows.
fn scan_sends(exec: &ExecutionPlan) -> Vec<wcol_exec::tasks::scan::program::RowSend> {
    use wcol_exec::tasks::scan::program::ScanOutput;
    scan_tasks(exec)
        .into_iter()
        .map(|(_, scan)| match &scan.output {
            ScanOutput::Rows(rows) => rows.send.clone(),
            ScanOutput::Combine(_) => panic!("a scan combines"),
        })
        .collect()
}

/// The graph whose sinks give the rows of `sql` over the hits sample.
fn rows_graph(sql: &str) -> ExecutionPlan {
    use wcol::native_job::{json_job as native_job, NativeTable};
    use wcol_plan::plan::job::PlannerHints;

    let request = PlanRequest {
        max_nodes: 2,
        batch_rows: 1024,
        job: native_job(&[NativeTable::one("t")], sql, 0, PlannerHints::native(None)),
        files: vec![TableFile::Parquet(footer(&hits_subset()))],
        iceberg: Vec::new(),
        append: None,
        min_bytes_per_node: None,
        hash_reducers: None,
    };
    let JobPlan::Json(Stage::Last, JsonGraph { exec, .. }) = plan_rows(&request, &[]).unwrap()
    else {
        panic!("one graph gives the rows");
    };
    exec
}

/// Rows whose scans send just the columns asked for, whatever their order, need no root: each
/// scan is a sink, for its host to read beside the others. What takes every scan's rows
/// together has a root.
#[test]
fn rows_in_no_order_have_no_root() {
    for sql in [
        "SELECT UserID, EventTime, RegionID FROM t",
        "SELECT UserID, UserID AS u, EventTime FROM t WHERE RegionID = 229",
    ] {
        let ExecutionPlan::Graph(ExecutionGraph { tasks, edges, .. }) = rows_graph(sql) else {
            panic!("{sql}: a metadata answer");
        };
        assert_eq!((tasks.len(), edges.len()), (2, 0), "{sql}");
        let scan = |task: &ExecutionTask| matches!(task.program, TaskProgram::Scan(_));
        assert!(tasks.iter().all(scan), "{sql}");
    }
    let sorted = root_steps(&rows_graph("SELECT UserID FROM t ORDER BY EventTime"));
    let projects = |step: &CoordinatorStep| matches!(step, CoordinatorStep::Project(_));
    assert!(sorted.iter().any(projects), "{sorted:?}");
    let limited = root_steps(&rows_graph("SELECT UserID FROM t LIMIT 5"));
    let limits = |step: &CoordinatorStep| matches!(step, CoordinatorStep::Limit { .. });
    assert!(limited.iter().any(limits), "{limited:?}");
}

/// How many of `exec`'s tasks run a scan program.
fn scan_programs_in(exec: &ExecutionPlan) -> usize {
    scan_tasks(exec).len()
}

/// Every port's bytes of a scan task run in a stream pool with `ports` outputs, as Workers and
/// `run_native` run it. Each read it offers is taken and answered from the file of `files` its
/// source names, and each slot drained, until it finishes.
fn run_pool(files: &[&[u8]], program: &[u8], own_units: &[u32], ports: u32) -> Vec<Vec<u8>> {
    let mut claims = claims::Claims::new(own_units);
    let parts = RunParts::Any;
    let mut pool = StreamPoolSession::open_graph(
        program,
        PoolPorts {
            inputs: 0,
            outputs: ports,
            slots: Slots {
                input: 64 << 10,
                output: 64 << 10,
            },
        },
        1,
        parts,
    )
    .unwrap();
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
        if let Some(ReadAt {
            ticket,
            source,
            offset,
            len: length,
        }) = pool.read_at()
        {
            pool.take_read_at();
            match claims.answer(source) {
                Some(unit) => pool.complete_read_at(ticket, unit.to_vec()).unwrap(),
                None => land_read(
                    &mut pool,
                    ticket,
                    &files[source as usize][offset as usize..][..length as usize],
                ),
            }
        } else if status & STEP_FINISHED != 0 && !drained {
            return out;
        } else {
            assert!(drained || status & STEP_PROGRESS != 0, "the scan is stuck");
        }
    }
}

/// Give a read its bytes as a Workers host does: a scan's written where it lands, its own read
/// buffer; a page copy's in a buffer the copy keeps.
fn land_read(pool: &mut StreamPoolSession, ticket: u32, bytes: &[u8]) {
    match pool.read_room(ticket, bytes.len()).unwrap() {
        Some(room) => {
            room.copy_from_slice(bytes);
            pool.read_landed(ticket, bytes.len()).unwrap();
        }
        None => pool.complete_read_at(ticket, bytes.to_vec()).unwrap(),
    }
}

/// Run a graph natively in tier order: its root's output kind, and each sink's bytes.
fn run_graph(file: &[u8], exec: &ExecutionPlan) -> (RootOutputKind, Vec<Vec<u8>>) {
    (root_output(exec), native(file, exec, Order::Tiers))
}

fn root_output(exec: &ExecutionPlan) -> RootOutputKind {
    let ExecutionPlan::Graph(ExecutionGraph { root_output, .. }) = exec else {
        panic!("expected a graph");
    };
    *root_output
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

/// Where the exports of these tests ask to go.
fn under_out() -> OutputDestination {
    OutputDestination::Prefix {
        bucket: "output".into(),
        prefix: "out/".into(),
    }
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
    let request = PlanRequest {
        min_bytes_per_node,
        ..request(&body, &[file], nodes, BATCH_ROWS).unwrap()
    };
    let Ok(JobPlan::Parquet(Stage::Last, ParquetGraph { exec, to, .. })) = plan_next(&request, &[])
    else {
        panic!("expected a parquet plan");
    };
    assert_eq!(to, under_out());
    exec
}

fn root_steps(exec: &ExecutionPlan) -> Vec<CoordinatorStep> {
    let ExecutionPlan::Graph(ExecutionGraph {
        tasks,
        root_task_id,
        ..
    }) = exec
    else {
        panic!("expected a graph");
    };
    let root = tasks.iter().find(|task| task.id == *root_task_id).unwrap();
    let TaskProgram::Finaliser(finaliser) = root.program.clone() else {
        panic!("the root is a finaliser");
    };
    finaliser.steps
}

fn root_limit_fetch(exec: &ExecutionPlan) -> u64 {
    root_steps(exec)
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
    let JobPlan::Json(
        Stage::Last,
        JsonGraph {
            exec,
            columns,
            row_cap,
            ..
        },
    ) = job(capped, &[&file], 4)
    else {
        panic!("expected json");
    };
    assert_eq!(row_cap, 2);
    assert_eq!(root_limit_fetch(&exec), 3, "cap 2 asks the root for 3 rows");
    let (_, out) = run_graph(&file, &exec);
    assert_eq!(
        result_json(&exec, &columns, out[0].clone(), row_cap).unwrap(),
        r#"{"columns":["d","c"],"rows":[[0,188],[1,188]],"truncated":true}"#
    );

    // No cap: the plan asks for every row, and reserves nothing to pick among them.
    let uncapped = capped.replace(r#""rowCap":2"#, r#""rowCap":0"#);
    let JobPlan::Json(
        Stage::Last,
        JsonGraph {
            exec,
            columns,
            row_cap,
            ..
        },
    ) = job(&uncapped, &[&file], 4)
    else {
        panic!("expected json");
    };
    assert!(!root_steps(&exec)
        .iter()
        .any(|step| matches!(step, CoordinatorStep::Limit { .. })));
    let (_, out) = run_graph(&file, &exec);
    let all = result_json(&exec, &columns, out[0].clone(), row_cap).unwrap();
    assert!(all.starts_with(r#"{"columns":["d","c"],"rows":[[0,188],[1,188],["#));
    assert!(!all.contains("truncated"));

    let limited = r#"{"sources":{"t":{"key":"http://x/t.parquet"}},"sql":"SELECT d FROM t ORDER BY d LIMIT 1","output":{"format":"json","rowCap":1000}}"#;
    let JobPlan::Json(Stage::Last, JsonGraph { exec, .. }) = job(limited, &[&file], 1) else {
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
    let JobPlan::Json(
        Stage::Last,
        JsonGraph {
            exec,
            columns,
            row_cap,
            ..
        },
    ) = job(body, &[&file], 4)
    else {
        panic!("expected json");
    };
    assert_eq!(row_cap, 2);
    let (_, out) = run_graph(&file, &exec);
    assert_eq!(
        result_json(&exec, &columns, out[0].clone(), row_cap).unwrap(),
        r#"{"columns":["d","c"],"rows":[[0,188],[1,188]],"truncated":true}"#
    );
}

#[test]
fn identity_export_keeps_every_row() {
    let file = fixture();
    let (output, parts) = export(&file, None, 4);
    assert_eq!(output, RootOutputKind::Parquet);
    let rows: u64 = parts
        .iter()
        .map(|part| {
            plan_footer(footer_bytes(part), part.len() as u64)
                .unwrap()
                .rows
        })
        .sum();
    assert_eq!(rows, 10_000);
    let check = "SELECT COUNT(*), COUNT(d), SUM(p), MIN(d), MAX(p) FROM t";
    assert_eq!(query(&parts[0], check, 1), query(&file, check, 1));
}

/// An export without SQL reads its table by the name its job gives it, whatever the name.
#[test]
fn an_identity_export_reads_a_table_of_any_name() {
    let file = fixture();
    let exported = |table: &str| {
        let body = format!(
            r#"{{"sources":{{{table:?}:{{"bucket":"output","key":"t.parquet"}}}},"output":{{"format":"parquet","bucket":"output","prefix":"out/"}}}}"#
        );
        let JobPlan::Parquet(Stage::Last, ParquetGraph { exec, .. }) = job(&body, &[&file], 1)
        else {
            panic!("expected parquet");
        };
        exec
    };
    for table in ["my-table", "2024 hits", "order", "Select"] {
        assert_eq!(exported(table), exported("t"), "{table}");
    }
}

/// An export takes no more scans than have the host's fewest bytes each to read, as a query
/// does.
#[test]
fn an_export_gives_each_scan_the_hosts_fewest_bytes() {
    let file = fixture();
    let sql = Some("SELECT p, d FROM t WHERE p > 1000000");
    // A target file of one byte asks for every node.
    let scans = |fewest| scan_programs_in(&export_plan(&file, sql, 3, 1, "", "", fewest));
    assert_eq!(scans(Some(1)), 3);
    assert_eq!(scans(Some(1 << 30)), 1);
}

/// A scan export fans out: each node writes its own part, and the parts union to the query.
#[test]
fn scan_export_writes_one_part_per_node() {
    let path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../data/hits_subset_500k.parquet");
    let file = std::fs::read(&path).expect("committed hits sample");
    let file = file.as_slice();
    let body = r#"{"sources":{"hits":{"bucket":"output","key":"hits.parquet"}},"sql":"SELECT CounterID, UserID, RegionID FROM hits WHERE RegionID = 229","output":{"format":"parquet","bucket":"output","prefix":"out/","targetFileBytes":1}}"#;
    let JobPlan::Parquet(Stage::Last, ParquetGraph { exec, .. }) = job(body, &[file], 4) else {
        panic!("expected parquet");
    };
    let (output, parts) = run_graph(file, &exec);
    assert_eq!(output, RootOutputKind::Parquet);
    assert!(parts.len() > 1, "{} part(s)", parts.len());
    let sum = |bytes: &[u8], sql: &str| -> (i64, String) {
        let body = format!(
            r#"{{"sources":{{"hits":{{"key":"http://x/h.parquet"}}}},"sql":{sql:?},"output":{{"format":"json"}}}}"#
        );
        let JobPlan::Json(Stage::Last, JsonGraph { exec, columns, .. }) = job(&body, &[bytes], 1)
        else {
            panic!("json")
        };
        let json = match exec {
            ExecutionPlan::Footer(rows) => rows_json(&columns, &rows, 0).unwrap(),
            exec => result_json(&exec, &columns, run_graph(bytes, &exec).1[0].clone(), 0).unwrap(),
        };
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        (
            v["rows"][0][0].as_i64().unwrap(),
            v["rows"][0][1].to_string(),
        )
    };
    // A node whose rows were all filtered out writes a file with no row groups.
    let (rows, _) = parts
        .iter()
        .filter(|part| !footer(part).chunks.is_empty())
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
    let names: Vec<String> = plan_footer(footer_bytes(&parts[0]), parts[0].len() as u64)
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

/// An export of distinct counts beside other aggregates, and alone, writes one file of few
/// groups, whose values are spread over the partitions, and none of its rows where the filter
/// keeps none. Of many groups it writes a shard for each partition, each group whole and in one
/// shard; with a HAVING, which the finalisers apply, those each partition keeps.
#[test]
fn an_export_of_distinct_counts_writes_each_partitions_groups() {
    use serde_json::Value;
    let (nulls, hits) = (fixture(), hits_subset());
    let rows = |file: &[u8], sql: &str| -> Vec<String> {
        let answer: Value = serde_json::from_str(&query(file, sql, 1)).unwrap();
        let rows = answer["rows"].as_array().unwrap();
        rows.iter().map(Value::to_string).collect()
    };
    let hints = r#","hashReducers":4,"groupSpill":true"#;
    let every = "SELECT d, COUNT(*) AS n, COUNT(DISTINCT p) AS u, SUM(p) AS s FROM t";
    let alone = "SELECT d, COUNT(DISTINCT d) AS n, COUNT(DISTINCT p) AS u, 0 AS s FROM t";
    let users = "SELECT UserID AS d, COUNT(*) AS n, COUNT(DISTINCT URLHash) AS u, \
                   SUM(OS) AS s FROM t";
    for (file, sql, files, kept) in [
        (&nulls, format!("{every} GROUP BY d"), 1, 51),
        (&nulls, format!("{alone} GROUP BY d"), 1, 51),
        (&nulls, format!("{every} WHERE d < 0 GROUP BY d"), 1, 0),
        (
            &nulls,
            format!("{every} GROUP BY d HAVING COUNT(DISTINCT p) > 180"),
            1,
            14,
        ),
        (
            &hits,
            format!("{users} WHERE RegionID = 226 GROUP BY UserID"),
            4,
            543,
        ),
        (
            &hits,
            format!(
                "{users} GROUP BY UserID HAVING COUNT(DISTINCT URLHash) > 9 AND SUM(OS) > 9999"
            ),
            4,
            93,
        ),
    ] {
        let sql = sql.as_str();
        let exec = export_plan(file, Some(sql), 4, 1, "", hints, Some(1));
        let (output, parts) = run_graph(file, &exec);
        assert_eq!(
            (output, parts.len()),
            (RootOutputKind::Parquet, files),
            "{sql}"
        );
        let mut written: Vec<String> = parts
            .iter()
            .flat_map(|part| rows(part, "SELECT d, n, u, s FROM t"))
            .collect();
        written.sort();
        let mut asked = rows(file, sql);
        asked.sort();
        assert_eq!(written, asked, "{sql}");
        assert_eq!(asked.len(), kept, "{sql}");
    }
}

/// A DATE exports as a DATE and a TIMESTAMP as one of its unit, from a scan and from a
/// finalizer, and they concatenate; WCOL's Parquet writer annotates no other logical type, so
/// exporting any other typed column, or concatenating a file holding one, or splitting files by
/// one, is refused as it is planned.
#[test]
fn dates_and_timestamps_export_as_such_and_other_typed_columns_are_refused() {
    use wcol_data::catalog::{Logical, TimeUnit};
    let file = std::fs::read(fixture_path("types/duckdb_types.parquet")).unwrap();
    let logicals = |part: &[u8]| -> Vec<Logical> {
        footer(part)
            .leaves
            .iter()
            .map(|leaf| leaf.logical)
            .collect()
    };
    let timestamp = |unit, utc| Logical::Timestamp { unit, utc };
    let typed = "i, d, ts, ts_ms, tz";
    let sql = format!("SELECT {typed} FROM t WHERE i < 12");
    let (_, parts) = export(&file, Some(&sql), 1);
    assert_eq!(
        logicals(&parts[0]),
        [
            Logical::None,
            Logical::Date,
            timestamp(TimeUnit::Micros, false),
            timestamp(TimeUnit::Millis, false),
            timestamp(TimeUnit::Micros, true),
        ]
    );
    assert_eq!(
        query(&parts[0], &format!("SELECT {typed} FROM t ORDER BY i"), 1),
        query(&file, &format!("{sql} ORDER BY i"), 1)
    );
    assert!(concat_program_from_footers(&[(*footer(&parts[0])).clone()]).is_ok());
    let err = concat_program_from_footers(&[(*footer(&file)).clone()]).unwrap_err();
    assert_eq!(err.class(), ErrorClass::BadInput);
    assert!(
        err.as_str().contains("which page copy cannot annotate"),
        "{err}"
    );
    let sql =
        "SELECT d, MAX(d) AS hi, MIN(ts_ms) AS lo, COUNT(*) AS n FROM t GROUP BY d ORDER BY d";
    let (_, parts) = export(&file, Some(sql), 2);
    let (date, lo) = (Logical::Date, timestamp(TimeUnit::Millis, false));
    assert_eq!(logicals(&parts[0]), [date, date, lo, Logical::None]);
    assert_eq!(
        query(&parts[0], "SELECT d, hi, lo, n FROM t", 1),
        query(&file, sql, 1)
    );
    for sql in [
        "SELECT dec4 FROM t",
        "SELECT d, t FROM t WHERE i < 3",
        "SELECT d, MIN(t) AS lo FROM t GROUP BY d",
        "SELECT SUM(dec18) AS s FROM t",
        "SELECT MIN(t) AS lo FROM t WHERE i > 2",
        "SELECT uuid FROM t ORDER BY i",
    ] {
        let body = format!(
            r#"{{"sources":{{"t":{{"bucket":"output","key":"t.parquet"}}}},"sql":{sql:?},"output":{{"format":"parquet","bucket":"output","prefix":"out/"}}}}"#
        );
        let err = plan(&body, &[&file], 2, BATCH_ROWS)
            .err()
            .unwrap_or_else(|| panic!("{sql} was planned"));
        let message = err.as_str();
        assert_eq!(err.class(), ErrorClass::Refused, "{sql}: {message}");
        assert!(message.contains("cannot export"), "{sql}: {message}");
    }
    // A Hive path would hold a DATE's days.
    let body = r#"{"sources":{"t":{"bucket":"output","key":"t.parquet"}},"sql":"SELECT i, d FROM t","output":{"format":"parquet","bucket":"output","prefix":"out/","partitionBy":["d"]}}"#;
    let err = plan(body, &[&file], 2, BATCH_ROWS).err();
    assert!(err.is_some_and(|err| err.as_str().contains("partitionBy d is a DATE")));
}

/// A single-file export run by several scans is their shards' pages joined into one file, those
/// of a column the shards wrote with a dictionary too.
#[test]
fn a_single_file_exports_shards_join_with_their_dictionaries() {
    use wcol_plan::plan::output_plan::OutputFinalizer;
    let file = fixture();
    let single_file = r#","layout":"single_file""#;
    let sql = "SELECT d, p FROM t";
    let exec = export_plan(&file, Some(sql), 2, 1, single_file, "", Some(1));
    let ExecutionPlan::Graph(ExecutionGraph { finalizer, .. }) = &exec else {
        panic!("a graph");
    };
    let OutputFinalizer::ConcatParquet { partition_order } = finalizer else {
        panic!("{finalizer:?}");
    };
    let (_, shards) = run_graph(&file, &exec);
    assert_eq!((partition_order.len(), shards.len()), (2, 2));
    let footers: Vec<_> = shards
        .iter()
        .map(|shard| (*footer(shard)).clone())
        .collect();
    let dictionaries = |plan: &wcol_parquet::Plan| -> Vec<(u32, bool)> {
        let chunks = plan.chunks.iter();
        chunks
            .map(|chunk| (chunk.leaf, chunk.pages.dictionary.is_some()))
            .collect()
    };
    let written: Vec<_> = footers.iter().flat_map(dictionaries).collect();
    assert!(written.contains(&(0, true)) && written.contains(&(1, false)));
    let program = concat_program_from_footers(&footers).unwrap();
    let inputs: Vec<&[u8]> = shards.iter().map(Vec::as_slice).collect();
    let joined = run_pool(&inputs, &program, &[], 1).remove(0);
    assert_eq!(dictionaries(&footer(&joined)), written);
    let rows = "SELECT d, p, COUNT(*) AS c FROM t GROUP BY d, p ORDER BY d, p";
    assert_eq!(query(&joined, rows, 1), query(&file, rows, 1));
}

#[test]
fn distinct_group_job_plans_hash_reducers() {
    let file = fixture();
    let body = r#"{"sources":{"t":{"key":"http://x/t.parquet"}},"sql":"SELECT d, COUNT(DISTINCT p) AS c FROM t GROUP BY d","output":{"format":"json"},"hashReducers":2,"groupSpill":true}"#;
    let request = PlanRequest {
        min_bytes_per_node: Some(1),
        hash_reducers: Some(2),
        ..request(body, &[&file], 2, BATCH_ROWS).unwrap()
    };
    let JobPlan::Json(Stage::Last, JsonGraph { exec, .. }) = plan_next(&request, &[]).unwrap()
    else {
        panic!("expected json");
    };
    let ExecutionPlan::Graph(ExecutionGraph { tasks, .. }) = exec else {
        panic!("expected graph");
    };
    assert!(
        tasks.iter().any(is_reducer),
        "distinct job planned no hash reducers"
    );
}

#[cfg(feature = "kmeans")]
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
    let ExecutionPlan::Graph(ExecutionGraph {
        tasks, root_output, ..
    }) = exec
    else {
        panic!("model input should be a physical row graph");
    };
    assert!(!tasks.is_empty());
    assert_eq!(root_output, RootOutputKind::Rows);
}

/// A model's one task, loaded through the stream pool, then two rounds run on it: its moments
/// and sample, then the rounds' partials, without reads.
#[cfg(feature = "kmeans")]
#[test]
fn resident_graph_retains_rows_and_resumes_through_the_stream_pool() {
    use wcol_exec::kernels::kmeans::{standardize, wire, KMeansConfig, KMeansKernel};
    use wcol_exec::stream_pool::STEP_RESIDENT_READY;
    let file = fixture();
    let body = r#"{"sources":{"t":{"key":"http://x/t.parquet"}},"sql":"CREATE MODEL m OPTIONS (model_type='kmeans', num_clusters=2) AS SELECT d, p FROM t WHERE d > 0"}"#;
    let JobPlan::CreateModel {
        exec: ExecutionPlan::Graph(ExecutionGraph { tasks, edges, .. }),
        ..
    } = job(body, &[&file], 1)
    else {
        panic!("expected resident graph");
    };
    assert!(edges.is_empty());
    assert_eq!(tasks.len(), 1);
    assert!(matches!(tasks[0].program, TaskProgram::Scan(_)));
    let program = tasks[0].program.encode();
    let parts = RunParts::Any;
    let mut pool = StreamPoolSession::open_graph(
        &program,
        PoolPorts {
            inputs: 0,
            outputs: 1,
            slots: Slots {
                input: 64 * 1024,
                output: 128 * 1024,
            },
        },
        1,
        parts,
    )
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
        if let Some(read) = pool.read_at() {
            pool.take_read_at();
            let bytes = &file[read.offset as usize..][..read.len as usize];
            land_read(&mut pool, read.ticket, bytes);
            reads += 1;
        }
    }
    assert!(reads > 0);
    assert!(pool.resident_ready());
    assert_eq!(pool.output_done(0), 1);
    let loaded = pool.resident_response().to_vec();
    let (moments, sample) = wire::decode_kmeans_moments(&loaded, 2).unwrap();
    let (means, scales) = moments.normalization();
    let kernel = KMeansKernel {
        config: KMeansConfig {
            clusters: 2,
            dimensions: 2,
            max_iterations: 100,
            tolerance: 1e-4,
        },
    };
    let state = kernel
        .seeded_centroids(&standardize(&sample, &means, &scales), 42)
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
            pool.read_at(),
            None,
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
}

/// Exchange keys of the one hash exchange in `sql`'s plan on the 500k hits subset.
const FULL_HITS_FOOTER: &str =
    "needs data/hits.footer.bin, the footer of the full ClickBench hits.parquet (gitignored); \
     the 500k sample plans these queries differently";

/// The full hits footer: these planner decisions depend on its row groups and statistics.
fn full_hits_footer() -> wcol_parquet::Plan {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../data/hits.footer.bin");
    let bytes = std::fs::read(&path).expect(FULL_HITS_FOOTER);
    // The file's size is not in a cached footer: its chunks are taken to lie in the file.
    plan_footer(&bytes, u64::MAX).unwrap()
}

fn hits_exchange_keys(sql: &str) -> wcol_plan::plan::HashKeys {
    use wcol_plan::plan::{
        plan_query_job, FixedReducers, PhysicalPlannerConfig, ScanPlan, Shape, WcolPhysicalPlan,
    };
    let path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../data/hits_subset_500k.parquet");
    let (_, footer) = wcol_parquet::open_plan(&path).unwrap();
    let mut config = PhysicalPlannerConfig::for_coordinator(32);
    config.hash_aggregate.reducers = Some(FixedReducers::new(4).unwrap());
    let (_, plan, _) = plan_query_job(sql, &[("hits", &footer)], 32, 1024, &config).unwrap();
    match plan {
        WcolPhysicalPlan::Scans(ScanPlan {
            shape: Shape::Hash { keys, .. },
            ..
        }) => keys,
        other => panic!("{sql}: no hash exchange\n{other:#?}"),
    }
}

#[test]
fn distinct_keeps_many_groups_whole_and_spreads_few() {
    use wcol_plan::plan::HashKeys;
    // Q13: SearchPhrase has no footer bound, so each phrase stays on one reducer, its count is
    // final there, and reducers rank before the finalizer.
    let q13 = "SELECT SearchPhrase, COUNT(DISTINCT UserID) AS u FROM hits \
               WHERE SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY u DESC LIMIT 10";
    assert_eq!(hits_exchange_keys(q13), HashKeys::Groups);
    // Q8: RegionID's range is small; one region's users must spread over the reducers.
    let q8 = "SELECT RegionID, COUNT(DISTINCT UserID) AS u FROM hits \
              GROUP BY RegionID ORDER BY u DESC LIMIT 10";
    assert!(matches!(
        hits_exchange_keys(q8),
        HashKeys::GroupsAndValue(_)
    ));
}

/// Each node's scan is sized at dispatch, from the node's own chunks and the planner's reads;
/// a scan over the limit is a plan error.
#[test]
fn scans_are_sized_at_dispatch_or_refused() {
    use wcol_plan::plan::{plan_query_job, PhysicalPlannerConfig};
    let path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../data/hits_subset_500k.parquet");
    let (_, footer) = wcol_parquet::open_plan(&path).unwrap();
    let config = PhysicalPlannerConfig::for_coordinator(32);
    let scans = |sql: &str| {
        let (exec, _, _) = plan_query_job(sql, &[("hits", &footer)], 32, 32_768, &config).unwrap();
        let scans = scan_tasks(&exec);
        scans
            .into_iter()
            .map(|(_, scan)| scan.clone())
            .collect::<Vec<_>>()
    };
    let q1 = "SELECT COUNT(*) FROM hits WHERE AdvEngineID <> 0";
    let sized = scans(q1);
    assert!(!sized.is_empty());
    for scan in &sized {
        let scan = scan.source.input.parquet().unwrap().scan;
        assert!(scan.page_bytes > 0);
        // AdvEngineID holds numbers: the scan needs no string buffer.
        assert_eq!(scan.string_bytes, 0);
        // Within the planner's 8 reads of 2 MiB, the window holds what AdvEngineID's chunks
        // need: a read of each row group's chunk, the longest 6397 bytes.
        let reads = (scan.window, scan.read_bytes, scan.gap_bytes);
        assert_eq!(reads, (5, 6397, 128 << 10));
    }
    // The scanner's footer is built from the scan's chunks, so each carries its chunk's footer
    // fields as the file has them.
    let q = "SELECT SearchPhrase, COUNT(*) FROM hits WHERE AdvEngineID <> 0 GROUP BY SearchPhrase";
    let mut dictionaries = 0;
    for scan in scans(q) {
        for group in scan.source.input.row_groups() {
            for read in &group.chunks {
                let name = &scan.catalog[read.column as usize].name;
                let leaf = footer
                    .leaves
                    .iter()
                    .position(|leaf| &leaf.name == name)
                    .unwrap();
                let chunk = footer
                    .chunks
                    .iter()
                    .find(|c| c.row_group == group.row_group && c.leaf as usize == leaf)
                    .unwrap();
                let fields = (read.uncompressed, read.encodings, read.dictionary_bytes);
                assert_eq!(
                    fields,
                    (
                        chunk.pages.uncompressed,
                        chunk.pages.encodings,
                        chunk.pages.dictionary
                    )
                );
                dictionaries += usize::from(read.dictionary_bytes.is_some());
            }
        }
    }
    assert!(dictionaries > 0, "SearchPhrase's chunks have dictionaries");
    // A scan whose reads and batch outputs alone reach the limit is refused: every column, in
    // batches of 65,536 rows.
    let q23 = "SELECT * FROM hits WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10";
    let refused = plan_query_job(q23, &[("hits", &footer)], 32, 65_536, &config).unwrap_err();
    // The scanner's own message and class, led by the node it was sized for.
    let (needs, limit) = (
        "node 0: resource limit: the scanner needs ",
        " bytes for the scan before its pages and dictionaries, and the limit is 62914560",
    );
    assert!(
        refused.as_str().starts_with(needs) && refused.as_str().ends_with(limit),
        "{refused}"
    );
    assert_eq!(refused.class(), ErrorClass::Refused);
}

/// A wide row top-k is read late when one pass does not fit the scanner whole, and its rows are
/// read back in small batches.
#[test]
fn wide_rows_are_read_late_when_one_pass_does_not_fit() {
    use wcol_data::RowBatchWcsEgress;
    use wcol_exec::program::row_id::{row_id, RowPosition};
    use wcol_plan::plan::late_rows::{plan_late_pick, plan_late_read, READ_BACK_BATCH_ROWS};
    use wcol_plan::plan::{plan_sql, ExecutionPlan, PhysicalPlannerConfig};
    let path =
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../data/hits_subset_500k.parquet");
    let (_, footer) = wcol_parquet::open_plan(&path).unwrap();
    let objects = [("hits", &footer)];
    let config = PhysicalPlannerConfig::for_coordinator(32);
    let late = |sql| {
        let planned = plan_sql(sql, &footer).unwrap();
        plan_late_pick(&planned, &objects, 0, 32_768, &config).unwrap()
    };
    let q23 = "SELECT * FROM hits WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10";
    let narrow = "SELECT WatchID, EventTime FROM hits ORDER BY EventTime LIMIT 10";
    // The scanner cannot hold every column's pages and dictionaries at once.
    let (_, _, pick) = late(q23).expect("Q23 is read late");
    assert!(late(narrow).is_none(), "a narrow top-k is one pass");

    // A pick of a row in every row group: each read-back scan is in small batches.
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
    let rows = ids.len();
    let ids = wcol_data::OwnedColumn::i64(pick[0].column, ids, vec![1; rows]);
    let batch = wcol_data::OwnedWcolBatch::of_columns(vec![ids]).unwrap();
    let mut egress = RowBatchWcsEgress::new();
    egress.push_batch(batch).unwrap();
    egress.push_end().unwrap();
    let picked = egress.drain_to_vec().unwrap();
    let planned = plan_sql(q23, &footer).unwrap();
    let (
        ExecutionPlan::Graph(ExecutionGraph {
            tasks,
            root_task_id,
            ..
        }),
        _,
    ) = plan_late_read(
        &planned,
        &objects,
        0,
        &picked,
        32_768,
        &config,
        wcol_plan::plan::Sink::ROWS,
    )
    .unwrap()
    else {
        panic!("a read-back graph");
    };
    let scans: Vec<_> = tasks
        .iter()
        .filter(|task| task.id != root_task_id)
        .map(|task| match &task.program {
            TaskProgram::Scan(scan) => scan,
            other => panic!("a read-back scan: {other:?}"),
        })
        .collect();
    assert!(scans.len() > 1, "column groups");
    assert!(scans
        .iter()
        .all(|scan| scan.batch_rows == READ_BACK_BATCH_ROWS));
}

/// Distinct exchange keys on the full hits footer at the hosted shape (32 scans, 64 reducers).
#[test]
#[ignore = "needs data/hits.footer.bin (full ClickBench footer, gitignored)"]
fn full_hits_distinct_exchange_keys() {
    use wcol_plan::plan::{
        plan_query_job, FixedReducers, HashKeys, PhysicalPlannerConfig, ScanPlan, Shape,
        WcolPhysicalPlan,
    };
    let footer = full_hits_footer();
    let mut config = PhysicalPlannerConfig::for_coordinator(32);
    config.hash_aggregate.reducers = Some(FixedReducers::new(64).unwrap());
    let keys = |sql: &str| {
        let (_, plan, _) = plan_query_job(sql, &[("hits", &footer)], 32, 1024, &config).unwrap();
        match plan {
            WcolPhysicalPlan::Scans(ScanPlan {
                shape: Shape::Hash { keys, .. },
                ..
            }) => keys,
            other => panic!("no hash exchange: {other:?}"),
        }
    };
    // Q13: millions of phrases, each kept whole on one reducer so reducers can rank.
    assert_eq!(
        keys(
            "SELECT SearchPhrase, COUNT(DISTINCT UserID) AS u FROM hits \
              WHERE SearchPhrase <> '' GROUP BY SearchPhrase ORDER BY u DESC LIMIT 10"
        ),
        HashKeys::Groups
    );
    // Q10/Q11: a few hundred models (dictionary pages under 1 KB), so users spread too.
    assert!(matches!(
        keys(
            "SELECT MobilePhoneModel, COUNT(DISTINCT UserID) AS u FROM hits \
              WHERE MobilePhoneModel <> '' GROUP BY MobilePhoneModel ORDER BY u DESC LIMIT 10"
        ),
        HashKeys::GroupsAndValue(_)
    ));
    assert!(matches!(
        keys(
            "SELECT MobilePhone, MobilePhoneModel, COUNT(DISTINCT UserID) AS u FROM hits \
              WHERE MobilePhoneModel <> '' GROUP BY MobilePhone, MobilePhoneModel \
              ORDER BY u DESC LIMIT 10"
        ),
        HashKeys::GroupsAndValue(_)
    ));
}

/// A step's root frames of ten rows, one in each of ten row groups spread over the full hits
/// file ([`picks`]).
fn ten_picks(columns: &[ResultColumn]) -> Vec<u8> {
    picks(columns, |index| index * 20)
}

/// Ten picked rows, the `index`th in row group `row_group(index)`: each of `columns`, the
/// step's, holds the rows' ids. A late read's pick prints them alone; a fingerprint query's
/// groups print their counts before them, which no two share here.
fn picks(columns: &[ResultColumn], row_group: impl Fn(u32) -> u32) -> Vec<u8> {
    use wcol_data::{OwnedColumn, OwnedWcolBatch, RowBatchWcsEgress};
    use wcol_exec::program::row_id::{row_id, RowPosition};
    let ids: Vec<i64> = (0..10u32)
        .map(|index| {
            let row_group = row_group(index);
            let row = u64::from(index);
            row_id(RowPosition {
                source: 0,
                row_group,
                row,
            })
            .unwrap()
        })
        .collect();
    let mut made = Vec::new();
    for column in columns {
        made.push(OwnedColumn::i64(
            column.column,
            ids.clone(),
            vec![1; ids.len()],
        ));
    }
    let batch = OwnedWcolBatch::of_columns(made).unwrap();
    let mut egress = RowBatchWcsEgress::new();
    egress.push_batch(batch).unwrap();
    egress.push_end().unwrap();
    egress.drain_to_vec().unwrap()
}

/// Each ClickBench query, by its label, as the native host's request over the full hits
/// footer on four threads, within `memory` bytes if any.
fn full_hits_requests(memory: Option<u64>) -> Vec<(String, PlanRequest)> {
    use wcol::native_job::{json_job as native_job, NativeTable};
    use wcol_plan::plan::job::PlannerHints;
    let footer = Arc::new(full_hits_footer());
    let tsv = std::fs::read_to_string(
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../scripts/clickbench-queries.tsv"),
    )
    .unwrap();
    let clickbench = |label: &str| {
        let number = label.strip_prefix('Q').and_then(|n| n.parse::<u32>().ok());
        number.is_some_and(|n| n < 43)
    };
    let queries = tsv.lines().filter_map(|line| line.split_once('\t'));
    let requests = queries.filter(|(label, _)| clickbench(label));
    let requests = requests.map(|(label, sql)| {
        let sql = sql.trim().trim_end_matches(';');
        let hints = PlannerHints::native(memory);
        let request = PlanRequest {
            max_nodes: 4,
            batch_rows: 32_768,
            job: native_job(&[NativeTable::one("hits")], sql, 100_000, hints),
            files: vec![TableFile::Parquet(Arc::clone(&footer))],
            iceberg: Vec::new(),
            append: None,
            min_bytes_per_node: None,
            hash_reducers: None,
        };
        (label.to_string(), request)
    });
    requests.collect()
}

/// Every ClickBench query plans within 256 MiB on four threads on the full hits footer: the
/// host's budget in the job body (`memoryBytes`) sizes the reducers and scans, so every task's
/// floor and the host's structures fit it at once. A step's next graph, Q23's read-back or a
/// fingerprint query's, is planned from ten picks.
#[test]
#[ignore = "needs data/hits.footer.bin (full ClickBench footer, gitignored)"]
fn full_hits_plans_within_256_mib() {
    use wcol::native_job::plan;
    const MEMORY: u64 = 256 << 20;
    let requests = full_hits_requests(Some(MEMORY));
    assert_eq!(requests.len(), 43);
    for (label, request) in &requests {
        let graphs = match plan(request).unwrap_or_else(|err| panic!("{label}: {err}")) {
            JobPlan::Json(Stage::Last, JsonGraph { exec, .. }) => vec![exec],
            JobPlan::Json(Stage::Step, JsonGraph { exec, columns, .. }) => {
                let picked = ten_picks(&columns);
                let Ok(JobPlan::Json(Stage::Last, JsonGraph { exec: read, .. })) =
                    plan_next(request, &[&picked])
                else {
                    panic!("{label}: the read-back is not the job's last graph");
                };
                vec![exec, read]
            }
            _ => panic!("{label}: not a JSON job"),
        };
        for exec in graphs
            .iter()
            .filter(|exec| matches!(exec, ExecutionPlan::Graph(_)))
        {
            check_budget(exec, Threads::new(4), MEMORY)
                .unwrap_or_else(|err| panic!("{label}: {err}"));
        }
    }
}

/// Of ClickBench's counts of a text key's most counted groups, those that read every row of
/// full hits run in steps, by fingerprint: Q12, Q33 and Q34 (Q23's step reads its rows late).
/// Q36 and Q37 read the 1.4 million rows of the row groups their filter leaves, too few to
/// repay a second graph, which cost them 4 to 11 ms.
#[test]
#[ignore = "needs data/hits.footer.bin (full ClickBench footer, gitignored)"]
fn full_hits_groups_by_fingerprint_where_it_reads_many_rows() {
    use wcol::native_job::plan;
    let requests = full_hits_requests(None);
    let steps = requests
        .iter()
        .filter(|(_, request)| matches!(plan(request), Ok(JobPlan::Json(Stage::Step, _))));
    let mut steps: Vec<&str> = steps.map(|(label, _)| label.as_str()).collect();
    steps.sort_unstable();
    assert_eq!(steps, ["Q12", "Q23", "Q33", "Q34"]);
}

/// Q23's read-back plans each of its scans as if alone in the memory, as the host runs them in
/// turns where they do not fit together: 128 MiB plans the scans that 12 GiB does, a page a
/// chunk (the sample's Title: 27 MiB) or not.
#[test]
fn a_read_back_plans_each_scan_as_if_alone() {
    let scans = |memory: u64| {
        let (_, footer) = wcol_parquet::open_plan(&hits_subset_path()).expect("hits sample");
        let exec = q23_read_back(footer, memory, |index| index % 5);
        let scans = scan_tasks(&exec);
        assert!(scans.len() > 1);
        (scans.into_iter())
            .map(|(_, program)| program.source.input.parquet().unwrap().scan)
            .collect::<Vec<_>>()
    };
    assert_eq!(scans(128 << 20), scans(12 << 30));
}

/// Within a budget that does not hold Q23's read-back scans at once, they take turns, on every
/// executor. Sharing 128 MiB out gave the group holding Referer, whose page is its 10.7 MB
/// chunk, 15 MB for two such pages, and it failed when the second came (`PageTooLarge`).
#[test]
fn a_read_back_answers_in_a_budget_its_scans_do_not_fit_together() {
    for executor in [
        Order::Tiers.into(),
        Threads::new(1).into(),
        Threads::new(4).into(),
    ] {
        let run = FileRun {
            table: "t",
            types: &[],
            batch_rows: LATE_BATCH_ROWS,
            nodes: 4,
            executor,
            budget: Some(128 << 20),
            hash_reducers: None,
        };
        let answer = table_answer(&hits_subset_path(), Q23, &run)
            .unwrap_or_else(|err| panic!("{executor:?}: {err}"));
        assert_q23_rows(&answer);
    }
}

/// Q23's read-back on `footer` within `memory` bytes, its ten picks in row groups
/// `row_group(index)`.
fn q23_read_back(
    footer: wcol_parquet::Plan,
    memory: u64,
    row_group: impl Fn(u32) -> u32,
) -> ExecutionPlan {
    use std::sync::Arc;
    use wcol::native_job::{json_job as native_job, plan, NativeTable};
    use wcol_plan::plan::job::PlannerHints;
    let sql = "SELECT * FROM hits WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10";
    let job = native_job(
        &[NativeTable::one("hits")],
        sql,
        100_000,
        PlannerHints::native(Some(memory)),
    );
    let request = PlanRequest {
        max_nodes: 4,
        batch_rows: 32_768,
        job,
        files: vec![TableFile::Parquet(Arc::new(footer))],
        iceberg: Vec::new(),
        append: None,
        min_bytes_per_node: None,
        hash_reducers: None,
    };
    let Ok(JobPlan::Json(Stage::Step, JsonGraph { columns, .. })) = plan(&request) else {
        panic!("Q23 reads its rows late");
    };
    let picked = picks(&columns, row_group);
    let Ok(JobPlan::Json(Stage::Last, JsonGraph { exec, .. })) = plan_next(&request, &[&picked])
    else {
        panic!("Q23's read-back is the job's last graph");
    };
    exec
}

/// Q23 prints all 105 columns of its ten rows: on the full hits footer it picks rows from
/// URL and EventTime alone, then reads the rest back in column groups. Q24–Q26 print one
/// column and stay one pass.
#[test]
#[ignore = "needs data/hits.footer.bin (full ClickBench footer, gitignored)"]
fn full_hits_wide_topk_reads_rows_late() {
    use wcol_plan::plan::late_rows::{plan_late_pick, plan_late_read};
    use wcol_plan::plan::{plan_sql, PhysicalPlannerConfig};
    let footer = full_hits_footer();
    let objects = [("hits", &footer)];
    let config = PhysicalPlannerConfig::for_coordinator(32);
    let q24 = "SELECT * FROM hits WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10";
    let planned = plan_sql(q24, &footer).unwrap();
    let (_, plan, columns) = plan_late_pick(&planned, &objects, 0, 1024, &config)
        .unwrap()
        .expect("Q23 reads its rows late");
    let row_id_column = columns[0].column;
    let names: Vec<&str> = plan
        .columns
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
            plan_late_pick(&plan_sql(sql, &footer).unwrap(), &objects, 0, 1024, &config)
                .unwrap()
                .is_none(),
            "{sql}"
        );
    }
    // Ten winners in the largest row groups: each read-back scan stays near its budget.
    let picked = ten_picks(&columns);
    let (ExecutionPlan::Graph(ExecutionGraph { tasks, edges, .. }), columns) = plan_late_read(
        &planned,
        &objects,
        0,
        &picked,
        1024,
        &config,
        wcol_plan::plan::Sink::ROWS,
    )
    .unwrap() else {
        panic!("Q23 reads its rows back in a graph");
    };
    assert_eq!(columns.len(), footer.leaves.len());
    let scans = edges.len();
    assert!((8..=32).contains(&scans), "{scans} read-back scans");
    let slots: std::collections::BTreeSet<_> = tasks.iter().map(|task| task.slot).collect();
    assert_eq!(slots.len(), tasks.len(), "every task has its own slot");
    // Scans of one column group balance among themselves; each group's catalog is its own.
    let groups: std::collections::BTreeSet<_> = tasks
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
    use wcol_plan::plan::{
        plan_query_job, PhysicalPlannerConfig, ScanPlan, Shape, WcolPhysicalPlan,
    };
    let footer = full_hits_footer();
    let config = PhysicalPlannerConfig::for_coordinator(32);
    let reducers = |sql: &str| {
        let (_, plan, _) = plan_query_job(sql, &[("hits", &footer)], 32, 1024, &config).unwrap();
        match plan {
            WcolPhysicalPlan::Scans(ScanPlan {
                shape: Shape::Hash { partitions, .. },
                ..
            }) => partitions,
            _ => 1,
        }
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

/// A hash Parquet export's shard exports each stream their reducer's groups to Parquet frame
/// by frame instead of merging them first: together they write the rows the gather's
/// finaliser writes, which are DuckDB's.
#[test]
fn shard_exports_write_the_rows_a_gather_writes() {
    let file = fixture();
    let sql = "SELECT d, COUNT(*) AS c, SUM(p) AS s, AVG(p) AS a FROM t GROUP BY d";
    let rows = |hints: &str| {
        let exec = export_plan(&file, Some(sql), 3, 512 << 20, "", hints, Some(1));
        let ExecutionPlan::Graph(ExecutionGraph { tasks, .. }) = &exec else {
            panic!("a graph");
        };
        let reducers = tasks.iter().filter(|task| is_reducer(task)).count();
        let parts = native(&file, &exec, Order::Tiers);
        (reducers, parts.len(), parts_rows(&parts))
    };
    let (reducers, files, gathered) = rows("");
    assert_eq!((reducers, files), (0, 1), "a gather writes one file");
    let (reducers, files, sharded) = rows(r#","hashReducers":2"#);
    assert_eq!((reducers, files), (2, 2), "a shard export per reducer");
    assert_eq!(sharded, gathered);
    let [expected] = &duckdb_answers(&fixture_path(NULLS), "job_plan_shard_export", &[sql])[..]
    else {
        unreachable!()
    };
    assert!(same_answer(&answer_of(&gathered), expected, false));
}

#[test]
fn json_job_reports_the_aggregate_memory_estimate() {
    use wcol_plan::plan::physical_plan::GroupBytes;
    let file = fixture();
    let grouped = r#"{"sources":{"t":{"key":"http://x/t.parquet"}},"sql":"SELECT d, COUNT(*) AS c FROM t GROUP BY d","output":{"format":"json"}}"#;
    let JobPlan::Json(Stage::Last, JsonGraph { group_bytes, .. }) = job(grouped, &[&file], 4)
    else {
        panic!("expected json");
    };
    assert!(
        matches!(group_bytes, GroupBytes::Estimate(1..)),
        "a GROUP BY carries its group-state estimate: {group_bytes:?}"
    );

    let rows = r#"{"sources":{"t":{"key":"http://x/t.parquet"}},"sql":"SELECT d FROM t LIMIT 3","output":{"format":"json"}}"#;
    let JobPlan::Json(Stage::Last, JsonGraph { group_bytes, .. }) = job(rows, &[&file], 4) else {
        panic!("expected json");
    };
    let none = "a plan without an aggregate has none";
    assert_eq!(group_bytes, GroupBytes::NONE, "{none}");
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
            JobPlan::Json(
                Stage::Last,
                JsonGraph {
                    exec: ExecutionPlan::Footer(_),
                    ..
                }
            )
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
    // An ungrouped aggregate is one row, which a limit keeps or drops: the footer's still.
    let none = r#"{"columns":["count_star()"],"rows":[]}"#;
    for (sql, answer) in [
        ("SELECT COUNT(*) FROM t LIMIT 0", none),
        ("SELECT COUNT(*) FROM t LIMIT 5 OFFSET 1", none),
        (
            "SELECT MIN(d), COUNT(*) FROM t LIMIT 1",
            r#"{"columns":["min(d)","count_star()"],"rows":[[0,10000]]}"#,
        ),
    ] {
        assert!(footer_only(sql), "{sql}");
        for nodes in [1, 4] {
            assert_eq!(query(&file, sql, nodes), answer, "{sql} on {nodes} nodes");
        }
    }
    // Anything the footer cannot answer still reads rows.
    assert!(!footer_only("SELECT SUM(d) FROM t"));
    assert!(!footer_only("SELECT MIN(d) FROM t WHERE p > 3"));
}

/// Row jobs give DuckDB's rows on every executor of `run_native`, on one node and on three that
/// claim their units: their scans are scan tasks, run in a stream pool, through filters,
/// projections and top-k with offsets. An ordered answer has them in order.
#[test]
fn row_jobs_give_duckdbs_rows_in_every_order() {
    let file = fixture();
    // Unordered answers stay under the 1000-row cap, which may keep any of their rows.
    let queries = [
        ("SELECT * FROM t WHERE d < 3", false),
        ("SELECT p, d FROM t WHERE d > 30 AND p < 200000000", false),
        ("SELECT d, p FROM t ORDER BY p DESC, d LIMIT 7", true),
        (
            "SELECT * FROM t WHERE p > 1000000 ORDER BY p, d LIMIT 9 OFFSET 2",
            true,
        ),
        (
            "SELECT * FROM t WHERE p > 1000000 ORDER BY p DESC LIMIT 7 OFFSET 2",
            true,
        ),
    ];
    let answers = duckdb_answers(
        &fixture_path(NULLS),
        "job_plan_rows",
        &queries.map(|(sql, _)| sql),
    );
    for ((sql, ordered), expected) in queries.into_iter().zip(&answers) {
        let expected = json_rows(expected, !ordered);
        assert!(
            (1..1000).contains(&expected.len()),
            "{sql}: {} rows",
            expected.len()
        );
        for nodes in [1, 3] {
            let plan = json_job(&file, sql, nodes, "");
            assert!(scan_programs(&plan) > 0, "{sql}: no scan task");
            for order in executors() {
                let rows = json_rows(&native_answer(&file, &plan, order), !ordered);
                assert_eq!(rows, expected, "{sql} on {nodes}, {order:?}");
            }
        }
    }
}

/// What two runs of a job must agree on.
type Same = Box<dyn Fn(&[Vec<u8>]) -> Vec<String>>;

/// Every executor of `run_native` writes what tier order does: json aggregates, rows and top-k,
/// a scan export's parts, an ordered file and an aggregate one. An ordered answer has the
/// same rows in the same order; an unordered one the same rows. Bytes can differ: producers'
/// streams interleave, so frames are cut, and scans claim units, in the order the tasks run:
/// on threads, whichever worker gets there first.
#[test]
fn run_native_writes_the_same_rows_on_every_executor() {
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
            let JobPlan::Json(
                Stage::Last,
                JsonGraph {
                    exec,
                    columns,
                    row_cap,
                    ..
                },
            ) = json_job(&file, sql, nodes, "")
            else {
                panic!("expected json");
            };
            let root = exec.clone();
            let same: Same = Box::new(move |out| {
                json_rows(
                    &result_json(&root, &columns, out[0].clone(), row_cap).unwrap(),
                    !ordered,
                )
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
        let expected = same(&native(&file, exec, Order::Tiers));
        for order in executors().skip(1) {
            assert!(
                same(&native(&file, exec, order)) == expected,
                "{name}, {order:?}"
            );
        }
    }
}

/// Every row of Parquet `file`, as JSON, under a cap no fixture reaches.
fn every_row(file: &[u8]) -> Vec<String> {
    let body = r#"{"sources":{"t":{"key":"http://x/t.parquet"}},"sql":"SELECT * FROM t","output":{"format":"json","rowCap":1000000}}"#;
    json_rows(
        &native_answer(file, &job(body, &[file], 1), Order::Tiers),
        false,
    )
}

/// Every row of each Parquet file of `parts`, sorted. A part that is not a file is skipped, as
/// is a file with no row groups: a node whose rows were all filtered out writes one.
fn parts_rows(parts: &[Vec<u8>]) -> Vec<String> {
    let mut rows: Vec<String> = parts
        .iter()
        .filter(|part| part.starts_with(b"PAR1") && !footer(part).chunks.is_empty())
        .flat_map(|part| every_row(part))
        .collect();
    rows.sort();
    rows
}

/// `rows` as a JSON answer, for [`same_answer`].
fn answer_of(rows: &[String]) -> String {
    format!("{{\"rows\":[{}]}}", rows.join(","))
}

/// Exports write DuckDB's rows: each scan's file, and ordered files, sorted at the root on one
/// node and by range workers on two and three, on every executor of `run_native`. Partitioned
/// exports write their frames (`tests/parquet-partition-by.test.ts` reads them back).
#[test]
fn exports_write_duckdbs_rows() {
    use wcol_exec::tasks::scan::program::RowSend;
    type Sends = fn(&RowSend) -> bool;
    let file = fixture();
    let parquet: Sends = |send| matches!(send, RowSend::Parquet { partition_columns, .. } if partition_columns.is_empty());
    let partitioned: Sends = |send| matches!(send, RowSend::Parquet { partition_columns, .. } if !partition_columns.is_empty());
    let cases: [(&str, &str, Option<Sends>); 5] = [
        ("SELECT * FROM t", "", Some(parquet)),
        ("SELECT p, d FROM t WHERE p > 1000000", "", Some(parquet)),
        (
            "SELECT d, p FROM t WHERE d < 10",
            r#","partitionBy":["d"]"#,
            Some(partitioned),
        ),
        // Ordered: sorted at the root on one node, else split by range.
        ("SELECT d, p FROM t ORDER BY p, d", "", None),
        (
            "SELECT p, d FROM t WHERE d > 5 ORDER BY d DESC, p",
            "",
            None,
        ),
    ];
    let answers = duckdb_answers(
        &fixture_path(NULLS),
        "job_plan_exports",
        &cases.map(|(sql, _, _)| sql),
    );
    // A target file of one byte spreads every export over all its nodes.
    for nodes in [1, 2, 3] {
        for ((sql, output, sends), expected) in cases.into_iter().zip(&answers) {
            let ordered = sends.is_none();
            let sends = sends.unwrap_or(if nodes == 1 {
                |send| matches!(send, RowSend::Coordinator)
            } else {
                |send| matches!(send, RowSend::Ranges { .. })
            });
            let name = format!("{sql}{output} on {nodes}");
            let exec = export_plan(&file, Some(sql), nodes, 1, output, "", Some(1));
            let sent = scan_sends(&exec);
            assert_eq!(sent.len(), nodes as usize, "{name}: {sent:?}");
            assert!(sent.iter().all(sends), "{name}: {sent:?}");
            for order in executors() {
                let parts = native(&file, &exec, order);
                assert!(parts.iter().any(|bytes| !bytes.is_empty()), "{name}");
                if !output.is_empty() {
                    continue;
                }
                // Range workers write their files in range order.
                let rows: Vec<String> = match ordered {
                    true => parts.iter().flat_map(|part| every_row(part)).collect(),
                    false => parts_rows(&parts),
                };
                assert_eq!(rows, json_rows(expected, !ordered), "{name}, {order:?}");
            }
        }
    }
}

/// An ordered export writes DuckDB's rows when it sorts by a column it does not print, or skips
/// rows: on one node and on several, on every executor. A range worker sorts before it
/// projects, as one root does. An OFFSET counts from the start of the whole answer, which no
/// range worker sees, so an export with one sorts at one root.
#[test]
fn ordered_exports_sort_before_they_project_or_skip() {
    use wcol_exec::tasks::scan::program::RowSend;
    let file = fixture();
    let cases = [
        ("SELECT d FROM t ORDER BY p, d", true),
        ("SELECT d, p FROM t ORDER BY p, d OFFSET 5", false),
    ];
    let answers = duckdb_answers(
        &fixture_path(NULLS),
        "job_plan_ordered_exports",
        &cases.map(|(sql, _)| sql),
    );
    for nodes in [1, 2, 3] {
        for ((sql, ranges), expected) in cases.into_iter().zip(&answers) {
            let name = format!("{sql} on {nodes}");
            let exec = export_plan(&file, Some(sql), nodes, 1, "", "", Some(1));
            for order in executors() {
                // Range workers write their files in range order.
                let rows: Vec<String> = native(&file, &exec, order)
                    .iter()
                    .flat_map(|part| every_row(part))
                    .collect();
                assert_eq!(rows, json_rows(expected, false), "{name}, {order:?}");
            }
            let by_range = ranges && nodes > 1;
            let sent = scan_sends(&exec);
            assert!(
                sent.iter()
                    .all(|send| matches!(send, RowSend::Ranges { .. }) == by_range),
                "{name}: {sent:?}"
            );
        }
    }
}

/// Scans that split their rows by range send each row to one range: together the ranges hold
/// the query's rows, DuckDB's, once each, and a pool short of a port does not open.
#[test]
fn range_scans_send_each_row_to_one_range() {
    use wcol_exec::tasks::scan::program::{RowSend, ScanOutput};
    let file = fixture();
    // The last query's rows all sort before the split, so its upper range gets nothing.
    let queries = [
        ("SELECT d, p FROM t ORDER BY p, d", ["d", "p"], 2),
        (
            "SELECT p, d FROM t WHERE d > 5 ORDER BY d DESC, p",
            ["p", "d"],
            2,
        ),
        (
            "SELECT p, d FROM t WHERE p < 100000000 ORDER BY p",
            ["p", "d"],
            1,
        ),
    ];
    let answers = duckdb_answers(
        &fixture_path(NULLS),
        "job_plan_ranges",
        &queries.map(|(sql, _, _)| sql),
    );
    for ((sql, select, reached), expected) in queries.into_iter().zip(&answers) {
        let exec = export_plan(&file, Some(sql), 3, 1, "", "", Some(1));
        let scans = scan_tasks(&exec);
        assert_eq!(scans.len(), 3, "{sql}");
        let mut sent = Vec::new();
        for (task, scan) in scans {
            let ScanOutput::Rows(rows) = &scan.output else {
                panic!("{sql}: a scan combines");
            };
            let RowSend::Ranges { splits, .. } = &rows.send else {
                panic!("{sql}: {:?}", rows.send);
            };
            let ports = splits.len() as u32 + 1;
            // The scan's columns, in the select list's order, as DuckDB prints them.
            let columns: Vec<ResultColumn> = select
                .iter()
                .map(|name| {
                    let column = rows
                        .columns
                        .iter()
                        .copied()
                        .find(|&column| scan.catalog[column as usize].name == *name)
                        .unwrap();
                    ResultColumn {
                        name: name.to_string(),
                        column,
                        print: wcol_exec::program::result_columns::Print::Plain,
                    }
                })
                .collect();
            let own_units = task
                .work
                .as_ref()
                .map_or(Vec::new(), |work| work.own_units.clone());
            let program = task.program.encode();
            // A range no row reaches sends nothing, not even its end.
            let ranges: Vec<Vec<String>> = run_pool(&[&file], &program, &own_units, ports)
                .iter()
                .map(|port| {
                    if port.is_empty() {
                        Vec::new()
                    } else {
                        json_rows(&rows_json(&columns, port, 0).unwrap(), false)
                    }
                })
                .collect();
            let ranges_reached = ranges.iter().filter(|rows| !rows.is_empty()).count();
            assert_eq!(ranges_reached, reached, "{sql}, task {}", task.id);
            sent.extend(ranges.into_iter().flatten());
            let short = StreamPoolSession::open_graph(
                &program,
                PoolPorts {
                    inputs: 0,
                    outputs: ports - 1,
                    slots: Slots {
                        input: 64 << 10,
                        output: 64 << 10,
                    },
                },
                1,
                RunParts::Any,
            );
            assert!(short.is_err(), "{sql}: a pool short of a port opened");
        }
        sent.sort();
        assert_eq!(sent, json_rows(expected, true), "{sql}");
    }
}

/// The tasks that write a single-file export's shards are its Parquet sinks: a gather's
/// root, a range sort's range workers or a hash export's shard exports, never a hash reducer,
/// which sends on.
#[test]
fn shard_writers_are_the_parquet_sinks() {
    use wcol_plan::plan::execution_graph::parquet_export_shard_task_ids;
    use wcol_plan::plan::output_plan::OutputFinalizer;
    let file = fixture();
    let group = "SELECT d, COUNT(*) AS c FROM t GROUP BY d";
    for (sql, hints, nodes, writers) in [
        (group, "", 3, 1),
        (group, r#","hashReducers":2"#, 3, 2),
        ("SELECT d, p FROM t ORDER BY p, d", "", 2, 2),
        ("SELECT d, p FROM t ORDER BY p, d", "", 3, 2),
    ] {
        let single_file = r#","layout":"single_file""#;
        let exec = export_plan(&file, Some(sql), nodes, 1, single_file, hints, Some(1));
        let ExecutionPlan::Graph(graph) = &exec else {
            panic!("{sql}: a graph");
        };
        let shards = parquet_export_shard_task_ids(graph);
        match &graph.finalizer {
            OutputFinalizer::ConcatParquet { partition_order } if writers > 1 => {
                assert_eq!(partition_order, &shards, "{sql}{hints}: concat order")
            }
            OutputFinalizer::None if writers <= 1 => {}
            other => panic!("{sql}{hints} on {nodes}: {other:?}"),
        }
        assert_eq!(shards.len(), writers, "{sql}{hints} on {nodes}: {shards:?}");
        for id in &shards {
            assert!(
                !graph.edges.iter().any(|edge| edge.from == *id),
                "{sql}: {id} sends on"
            );
            let task = graph.tasks.iter().find(|task| task.id == *id).unwrap();
            assert!(!is_reducer(task), "{sql}: a reducer writes");
        }
        if writers == 1 {
            assert_eq!(shards, [graph.root_task_id], "{sql}: the gather's root");
        } else {
            let fed: Vec<u32> = shards
                .iter()
                .map(|id| graph.edges.iter().filter(|edge| edge.to == *id).count() as u32)
                .collect();
            assert!(fed.iter().all(|&inputs| inputs > 0), "{sql}: {fed:?}");
        }
    }
}

/// A late row job's answer, as the coordinator gets it: `run` runs the pick graph, then the
/// read-back graph planned from its rows, whose root joins them by row id in pick order.
fn late_answer(
    file: &[u8],
    body: &str,
    nodes: u32,
    run: &dyn Fn(&ExecutionPlan) -> Vec<u8>,
) -> String {
    let body = &for_native(body);
    let request = late_request(file, body, nodes);
    let JobPlan::Json(Stage::Step, JsonGraph { exec, .. }) = plan_next(&request, &[]).unwrap()
    else {
        panic!("{body}: rows are not read late");
    };
    let JobPlan::Json(
        Stage::Last,
        JsonGraph {
            exec,
            columns,
            row_cap,
            ..
        },
    ) = plan_next(&request, &[&run(&exec)]).unwrap()
    else {
        panic!("{body}: a read-back is the job's last graph");
    };
    assert_reads_back(&exec, body);
    result_json(&exec, &columns, run(&exec), row_cap).unwrap()
}

/// The job's batches: a late read's pick scans read these, its read-back scans
/// `READ_BACK_BATCH_ROWS`.
const LATE_BATCH_ROWS: u32 = 32_768;

fn late_request(file: &[u8], body: &str, nodes: u32) -> PlanRequest {
    PlanRequest {
        max_nodes: nodes,
        batch_rows: LATE_BATCH_ROWS,
        job: job_sources(body).unwrap().0,
        files: vec![TableFile::Parquet(footer(file))],
        iceberg: Vec::new(),
        append: None,
        min_bytes_per_node: None,
        hash_reducers: None,
    }
}

/// `exec` is a read-back graph: its scan tasks, if any, read `READ_BACK_BATCH_ROWS`.
fn assert_reads_back(exec: &ExecutionPlan, body: &str) {
    use wcol_plan::plan::late_rows::READ_BACK_BATCH_ROWS;
    assert!(
        matches!(exec, ExecutionPlan::Graph(_)),
        "{body}: a read-back graph"
    );
    let reads: Vec<u32> = scan_tasks(exec)
        .iter()
        .map(|(_, scan)| scan.batch_rows)
        .collect();
    assert!(
        reads.iter().all(|&rows| rows == READ_BACK_BATCH_ROWS),
        "{body}: {reads:?}"
    );
}

/// Q23 reads its rows late, as the scanner must: the pick graph's scans and the read-back's
/// are scan tasks. In tier order and a seeded one its rows are the same: DuckDB's rows, with
/// its top ten event times, whichever rows tie at the tenth.
#[test]
fn q23_reads_its_rows_late() {
    let file = hits_subset();
    let body = json_body(Q23, "");
    let answers: Vec<String> = [Order::Tiers, Order::Seeded(7)]
        .into_iter()
        .map(|order| {
            let native = |exec: &ExecutionPlan| {
                assert!(scan_programs_in(exec) > 0, "no scan task picks");
                native(&file, exec, order).remove(0)
            };
            late_answer(&file, &body, 4, &native)
        })
        .collect();
    assert_eq!(answers[0], answers[1], "Tiers and Seeded(7)");
    assert_q23_rows(&answers[0]);
}

const Q23: &str = "SELECT * FROM t WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10";

/// `answer` holds DuckDB's Q23 rows: its top ten event times, in order, and rows that are
/// DuckDB's whichever tie at the tenth.
fn assert_q23_rows(answer: &str) {
    let value: serde_json::Value = serde_json::from_str(answer).unwrap();
    let columns = value["columns"].as_array().unwrap();
    let at = columns
        .iter()
        .position(|column| column == "EventTime")
        .unwrap();
    let times: Vec<_> = value["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| [row[at].clone()])
        .collect();
    let times = serde_json::json!({ "rows": times }).to_string();
    let top = "SELECT EventTime FROM t WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10";
    let candidates = "SELECT * FROM t WHERE URL LIKE '%google%' AND EventTime <= (SELECT EventTime FROM t WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 1 OFFSET 9)";
    let expected = duckdb_answers(&hits_subset_path(), "job_plan_q23", &[top, candidates]);
    assert_eq!(json_rows(&times, false), json_rows(&expected[0], false));
    let candidates = json_rows(&expected[1], false);
    for row in json_rows(answer, false) {
        assert!(candidates.contains(&row), "not DuckDB's: {row:.400}");
    }
}

/// A late Parquet export: its pick graph run in `order`, then its read-back graph, whose root
/// writes the export's only file.
fn late_export(file: &[u8], sql: &str, order: Order) -> (ExecutionPlan, Vec<u8>) {
    let body = format!(
        r#"{{"sources":{{"t":{{"bucket":"output","key":"t.parquet"}}}},"sql":{sql:?},"output":{{"format":"parquet","bucket":"output","prefix":"out/","targetRowGroupRows":4096}}}}"#
    );
    let body = for_native(&body);
    let request = late_request(file, &body, 4);
    let Ok(JobPlan::Parquet(Stage::Step, ParquetGraph { exec, to, .. })) = plan_next(&request, &[])
    else {
        panic!("{sql}: not exported late");
    };
    assert_eq!(to, under_out());
    let picked = native(file, &exec, order).remove(0);
    let Ok(JobPlan::Parquet(Stage::Last, ParquetGraph { exec, .. })) =
        plan_next(&request, &[&picked])
    else {
        panic!("{sql}: a read-back is the export's last graph");
    };
    assert_reads_back(&exec, &body);
    let (kind, mut files) = (root_output(&exec), native(file, &exec, order));
    assert_eq!(kind, RootOutputKind::Parquet);
    assert_eq!(files.len(), 1, "{sql}: one file");
    let out = files.remove(0);
    assert!(out.starts_with(b"PAR1") && out.ends_with(b"PAR1"));
    (exec, out)
}

/// A late read breaks ties at its cut by file position: its pick sorts by the query's own keys,
/// then by row id. So on one node or several, whichever scan arrives first, it keeps the first
/// tied rows of the file. Every row of the sample has the same EventDate.
#[test]
fn a_late_read_keeps_the_files_first_tied_rows() {
    let file = hits_subset();
    let body = json_body("SELECT * FROM t ORDER BY EventDate LIMIT 10", "");
    let expected = duckdb_answers(
        &hits_subset_path(),
        "job_plan_late_ties",
        &["SELECT * EXCLUDE (file_row_number) FROM t_numbered \
           ORDER BY EventDate, file_row_number LIMIT 10"],
    );
    for nodes in [1, 4] {
        for executor in executors() {
            let run = |exec: &ExecutionPlan| native(&file, exec, executor).remove(0);
            let answer = late_answer(&file, &body, nodes, &run);
            assert_eq!(
                json_rows(&answer, false),
                json_rows(&expected[0], false),
                "on {nodes}, {executor:?}"
            );
        }
    }
}

/// Q23 exported to Parquet reads its rows late, as its JSON answer does: one pass would decode
/// whole-chunk Title and URL pages. The file holds the JSON answer's rows, in its order, in
/// tier order and a seeded one.
#[test]
fn q23_exports_its_rows_late() {
    let file = hits_subset();
    let json = late_answer(&file, &json_body(Q23, ""), 4, &|exec| {
        native(&file, exec, Order::Tiers).remove(0)
    });
    for order in [Order::Tiers, Order::Seeded(7)] {
        let (exec, out) = late_export(&file, Q23, order);
        assert!(scan_programs_in(&exec) > 0, "no scan task reads back");
        let answer = query(&out, "SELECT * FROM t", 1);
        assert_eq!(
            json_rows(&answer, false),
            json_rows(&json, false),
            "{order:?}"
        );
        assert_q23_rows(&answer);
    }
}

/// A late read that picks no rows still answers: with no scans its root ends at once, and a
/// Parquet export writes one empty file of the query's columns.
#[test]
fn a_late_read_of_no_rows_answers_empty() {
    let file = hits_subset();
    let sql = "SELECT * FROM t WHERE URL LIKE '%no such url%' ORDER BY EventTime LIMIT 10";
    let json = late_answer(&file, &json_body(sql, ""), 4, &|exec| {
        native(&file, exec, Order::Tiers).remove(0)
    });
    assert!(json_rows(&json, false).is_empty(), "{json:.400}");
    let (exec, out) = late_export(&file, sql, Order::Tiers);
    assert_eq!(scan_programs_in(&exec), 0);
    let footer = plan_footer(footer_bytes(&out), out.len() as u64).unwrap();
    assert_eq!(footer.rows, 0);
    let names: Vec<String> = footer.leaves.into_iter().map(|leaf| leaf.name).collect();
    let json: serde_json::Value = serde_json::from_str(&json).unwrap();
    assert_eq!(serde_json::json!(names), json["columns"]);
}

/// How many of `exec`'s scan tasks combine.
fn combines_in(exec: &ExecutionPlan) -> usize {
    use wcol_exec::tasks::scan::program::ScanOutput;
    scan_tasks(exec)
        .iter()
        .filter(|(_, scan)| matches!(scan.output, ScanOutput::Combine(_)))
        .count()
}

/// Aggregate jobs, their scans combining, give DuckDB's rows on every executor of `run_native`:
/// on one node and three, through hash reducers or straight to the finaliser, with NULL keys
/// and inputs, offsets, sums plus constants (NULL over no rows or only NULLs, and ordered by),
/// COUNT(DISTINCT) pairs and filters. An approximate distinct count is the same sketch however
/// its rows are split.
#[test]
fn aggregate_jobs_give_duckdbs_rows_in_every_order() {
    let file = fixture();
    let exact = [
        "SELECT d, COUNT(*) AS c, COUNT(p) AS n, SUM(p) AS s, AVG(p) AS a, MIN(p) AS lo, MAX(p) AS hi FROM t GROUP BY d",
        "SELECT COUNT(*) AS c, SUM(p) AS s, MIN(d) AS lo FROM t WHERE p > 1000",
        "SELECT COUNT(*) AS c, COUNT(p) AS n, SUM(p) AS s, SUM(p + 3) AS s3, SUM(p - 7) AS s7, MIN(p + 1) AS lo, MAX(p - 2) AS hi, AVG(p + 5) AS a FROM t",
        "SELECT d, SUM(p + 3) AS s, MIN(p + 1) AS lo FROM t GROUP BY d ORDER BY d",
        "SELECT d, COUNT(DISTINCT p) AS c, COUNT(*) AS n FROM t GROUP BY d ORDER BY d",
        "SELECT COUNT(DISTINCT p) AS c FROM t WHERE d > 3",
        "SELECT p, COUNT(*) AS c FROM t GROUP BY p ORDER BY c DESC, p LIMIT 5",
        "SELECT COUNT(*) AS c, SUM(p + 100) AS s, SUM(d - 1) AS m, SUM(p) AS t FROM t WHERE p = 1000000",
        "SELECT p, SUM(d + 100) AS s, SUM(d - 3) AS m, COUNT(d) AS n FROM t WHERE p < 50000000 GROUP BY p",
        "SELECT d, SUM(p + 100) AS s, SUM(p - 128) AS m FROM t GROUP BY d ORDER BY s DESC LIMIT 5",
    ];
    let answers = duckdb_answers(&fixture_path(NULLS), "job_plan_aggregates", &exact);
    let approx = "SELECT d, APPROX_COUNT_DISTINCT(p) AS a FROM t GROUP BY d";
    let queries = exact.iter().zip(answers.iter().map(Some));
    for (sql, duckdb) in queries.chain([(&approx, None)]) {
        let ordered = sql.contains("ORDER BY");
        let reference = query(&file, sql, 1);
        if let Some(duckdb) = duckdb {
            assert!(
                same_answer(&reference, duckdb, ordered),
                "{sql}:\n{reference}\n{duckdb}"
            );
        }
        for nodes in [1, 3] {
            for hints in ["", r#","hashReducers":2"#] {
                let plan = json_job(&file, sql, nodes, hints);
                let JobPlan::Json(Stage::Last, JsonGraph { exec, .. }) = &plan else {
                    panic!("expected json");
                };
                assert!(combines_in(exec) > 0, "{sql}: no scan combines");
                for order in executors() {
                    let answer = native_answer(&file, &plan, order);
                    assert!(
                        same_answer(&answer, &reference, ordered),
                        "{sql} on {nodes}{hints}, {order:?}:\n{answer}\n{reference}"
                    );
                }
            }
        }
    }
}

/// Every ClickBench query whose scans combine, on the hits subset, gives the same rows on 1, 2
/// and 4 nodes, with strings, floats, pairs and sketches. `npm run bench:native` checks their
/// answers against DuckDB under the oracle's rules for ties (`scripts/clickbench-oracle.ts`).
/// No answer is cut short: past its cap, an answer without ORDER BY may print any of its rows.
#[test]
fn clickbench_aggregates_agree_on_one_two_and_four_nodes() {
    let file = hits_subset();
    let tsv = std::fs::read_to_string(
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../scripts/clickbench-queries.tsv"),
    )
    .unwrap();
    let body = |sql: &str| capped_json_body(sql, 100_000);
    let plan = |sql: &str, nodes: u32| jobs::plan(&body(sql), &[&file], nodes, 1024);
    let (mut ran, mut differ, mut refused) = (Vec::new(), Vec::new(), Vec::new());
    for (label, sql) in tsv.lines().filter_map(|line| line.split_once('\t')) {
        let sql = sql
            .trim()
            .trim_end_matches(';')
            .replace("FROM hits", "FROM t");
        let one = match plan(&sql, 1) {
            Ok(plan @ JobPlan::Json(Stage::Last, _)) => plan,
            Ok(_) => continue,
            Err(err) => {
                refused.push(format!("{label}: {err}"));
                continue;
            }
        };
        let JobPlan::Json(Stage::Last, JsonGraph { exec, .. }) = &one else {
            unreachable!()
        };
        if combines_in(exec) == 0 || any_rows_at_limit(&sql) {
            continue;
        }
        let expected = native_answer(&file, &one, Order::Tiers);
        for nodes in [2, 4] {
            let answer = native_answer(&file, &plan(&sql, nodes).unwrap(), Order::Tiers);
            if !same_answer(&answer, &expected, sql.contains("ORDER BY")) {
                differ.push(format!(
                    "{label} on {nodes}: {sql}\n  {nodes}: {answer:.400}\n  1: {expected:.400}"
                ));
            }
        }
        ran.push(label);
    }
    println!("refused: {refused:#?}");
    assert!(
        differ.is_empty(),
        "{} differ:\n{}",
        differ.len(),
        differ.join("\n")
    );
    assert!(ran.len() > 20, "{ran:?}");
    println!("{} ClickBench aggregates: {ran:?}", ran.len());
}

/// Reducer tables of the least target, which the hits subset's groups outgrow: a table holds
/// what its bytes hold, so the default target holds every group the subset has.
const SMALL_TABLES: &str = r#","groupSpill":true,"targetGroupBytes":2048"#;

/// Every ClickBench query whose scans combine finishes on the hits subset within the sum of its
/// tasks' floors, its reducers' tables at the least target: the pool holds only what tasks that
/// ended freed, so its reducers spill and merge with their floors' blocks, and the tables'
/// bytes once they are released. The rows are those an unbounded budget gives, and
/// `run_native` finds no task past its floor and grants.
#[test]
fn clickbench_aggregates_finish_within_their_floors() {
    let file = hits_subset();
    let tsv = std::fs::read_to_string(
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../scripts/clickbench-queries.tsv"),
    )
    .unwrap();
    let (mut ran, mut differ, mut spilled) = (Vec::new(), Vec::new(), 0);
    for (label, sql) in tsv.lines().filter_map(|line| line.split_once('\t')) {
        let sql = sql
            .trim()
            .trim_end_matches(';')
            .replace("FROM hits", "FROM t");
        let Ok(JobPlan::Json(
            Stage::Last,
            JsonGraph {
                exec,
                columns,
                row_cap,
                ..
            },
        )) = jobs::plan(&json_body(&sql, SMALL_TABLES), &[&file], 4, 1024)
        else {
            continue;
        };
        if combines_in(&exec) == 0 {
            continue;
        }
        let floors = check_budget(&exec, Order::Tiers, u64::MAX).unwrap();
        let run = |budget: u64| {
            let run = run_native(
                &exec,
                &[Source::Memory(&file)],
                Order::Tiers,
                budget,
                |_| Vec::new(),
            )
            .unwrap_or_else(|err| panic!("{label} within {budget} bytes: {err}"));
            let answer = result_json(&exec, &columns, run.sinks[0].out.clone(), row_cap).unwrap();
            (answer, run.spilled_bytes)
        };
        let ((expected, _), (answer, spill)) = (run(u64::MAX), run(floors));
        if !same_answer(&answer, &expected, sql.contains("ORDER BY")) {
            differ.push(format!(
                "{label}: {sql}\n  {answer:.400}\n  {expected:.400}"
            ));
        }
        spilled += spill;
        ran.push(label);
    }
    assert!(
        differ.is_empty(),
        "{} differ:\n{}",
        differ.len(),
        differ.join("\n")
    );
    assert!(ran.len() > 20 && spilled > 0, "{spilled} bytes: {ran:?}");
}

/// Filters the scanner evaluates, INT compares (Q19 Eq, Q1 and Q7 Ne) and LIKE (Q20), give
/// DuckDB's answers.
#[test]
fn clickbench_fused_filters_give_duckdbs_answers() {
    let file = hits_subset();
    let queries = [
        ("SELECT COUNT(*) FROM t WHERE AdvEngineID <> 0", false),
        (
            "SELECT UserID FROM t WHERE UserID = 435090932899640449",
            false,
        ),
        ("SELECT COUNT(*) FROM t WHERE URL LIKE '%google%'", false),
        (
            "SELECT AdvEngineID, COUNT(*) FROM t WHERE AdvEngineID <> 0 GROUP BY AdvEngineID ORDER BY COUNT(*) DESC",
            true,
        ),
    ];
    let answers = duckdb_answers(
        &hits_subset_path(),
        "job_plan_fused_filters",
        &queries.map(|(sql, _)| sql),
    );
    for ((sql, ordered), expected) in queries.into_iter().zip(&answers) {
        let answer = query(&file, sql, 1);
        assert!(
            same_answer(&answer, expected, ordered),
            "{sql}\n  wcol:   {answer:.400}\n  duckdb: {expected:.400}"
        );
    }
}

/// A hash job's scans, reducers and finaliser give the rows its gather does, on every executor,
/// spilling or not. `run_graph` runs two tiers, so it cannot run this graph.
#[test]
fn run_native_runs_a_hash_job_to_its_gathers_rows() {
    let file = fixture();
    let sql = "SELECT d, COUNT(DISTINCT p) AS c, SUM(p) AS s FROM t GROUP BY d ORDER BY d";
    let expected = query(&file, sql, 1);
    let duckdb = duckdb_answers(&fixture_path(NULLS), "job_plan_hash_job", &[sql]);
    assert!(same_answer(&expected, &duckdb[0], true), "{expected}");
    for (hints, spills) in [
        (r#","hashReducers":2"#, false),
        (
            r#","hashReducers":2,"groupSpill":true,"targetGroupBytes":2048"#,
            true,
        ),
    ] {
        let body = format!(
            r#"{{"sources":{{"t":{{"key":"http://x/t.parquet"}}}},"sql":{sql:?},"output":{{"format":"json"}}{hints}}}"#
        );
        let JobPlan::Json(
            Stage::Last,
            JsonGraph {
                exec,
                columns,
                row_cap,
                ..
            },
        ) = spread_job(&body, &file, 3)
        else {
            panic!("expected json");
        };
        let ExecutionPlan::Graph(ExecutionGraph { tasks, .. }) = &exec else {
            panic!("expected a graph");
        };
        assert!(tasks.iter().any(is_reducer), "{hints}: no hash reducer");
        for order in executors() {
            let run = run_native(&exec, &[Source::Memory(&file)], order, u64::MAX, |_| {
                Vec::new()
            })
            .unwrap();
            assert_eq!(run.spilled_bytes > 0, spills, "{hints}, {order:?}");
            let [root] = run.sinks.as_slice() else {
                panic!("one root");
            };
            assert_eq!(
                result_json(&exec, &columns, root.out.clone(), row_cap).unwrap(),
                expected,
                "{hints}, {order:?}"
            );
        }
    }
}

/// A graph that cannot run fails rather than hanging. Here one scan of a hash job is gone, so
/// each reducer, which reads every scan, cannot open with the ports the graph gives it.
#[test]
fn run_native_fails_a_graph_missing_a_producer() {
    let file = fixture();
    let sql = "SELECT d, COUNT(*) AS c FROM t GROUP BY d";
    let body = format!(
        r#"{{"sources":{{"t":{{"key":"http://x/t.parquet"}}}},"sql":{sql:?},"output":{{"format":"json"}},"hashReducers":2}}"#
    );
    let JobPlan::Json(Stage::Last, JsonGraph { mut exec, .. }) = spread_job(&body, &file, 3) else {
        panic!("expected json");
    };
    let ExecutionPlan::Graph(ExecutionGraph { tasks, edges, .. }) = &mut exec else {
        panic!("expected a graph");
    };
    let gone = tasks.iter().find(|task| task.work.is_some()).unwrap().id;
    tasks.retain(|task| task.id != gone);
    edges.retain(|edge| edge.from != gone);
    let reducers: Vec<u32> = tasks
        .iter()
        .filter(|task| is_reducer(task))
        .map(|task| task.id)
        .collect();
    assert_eq!(reducers.len(), 2);
    for order in executors() {
        match run_native(&exec, &[Source::Memory(&file)], order, u64::MAX, |_| {
            Vec::new()
        }) {
            Err(NativeError::Open { task, error }) => {
                assert!(reducers.contains(&task), "{order:?}: task {task}");
                assert!(error.as_str().contains("input ports"), "{order:?}: {error}");
            }
            other => panic!("{order:?}: {other:?}"),
        }
    }
}

/// A job planned for the native host moves each edge between slots on threads, and keeps
/// each edge within a slot in process (`docs/native-host.md` decision 5). Planned for Workers,
/// the same job crosses Durable Objects, and the native host refuses it rather than run edges
/// other than as they are declared.
#[test]
fn a_native_plan_moves_edges_between_slots_on_threads() {
    let file = fixture();
    let sql = "SELECT d, COUNT(*) AS c FROM t GROUP BY d";
    let body = format!(
        r#"{{"sources":{{"t":{{"key":"http://x/t.parquet"}}}},"sql":{sql:?},"output":{{"format":"json"}},"hashReducers":2}}"#
    );
    let planned = |body: &str| {
        let host = PlanRequest {
            // `request`'s is the native host's, whatever `body` says.
            job: job_sources(body).unwrap().0,
            min_bytes_per_node: Some(1),
            ..request(body, &[&file], 3, BATCH_ROWS).unwrap()
        };
        let JobPlan::Json(Stage::Last, JsonGraph { exec, .. }) = plan_next(&host, &[]).unwrap()
        else {
            panic!("expected json");
        };
        exec
    };
    let transports = |exec: &ExecutionPlan| {
        let ExecutionPlan::Graph(ExecutionGraph { tasks, edges, .. }) = exec else {
            panic!("expected a graph");
        };
        let slot = |id: u32| tasks.iter().find(|task| task.id == id).unwrap().slot;
        edges
            .iter()
            .map(|edge| (slot(edge.from) == slot(edge.to), edge.transport))
            .collect::<Vec<_>>()
    };
    let native = planned(&for_native(&body));
    let edges = transports(&native);
    assert!(edges.contains(&(false, EdgeTransport::Thread)), "{edges:?}");
    for (same_slot, transport) in edges {
        let expected = if same_slot {
            EdgeTransport::InProcess
        } else {
            EdgeTransport::Thread
        };
        assert!(
            transport == expected || transport == EdgeTransport::Colocated,
            "{transport:?}"
        );
    }
    let workers = planned(&body);
    assert!(transports(&workers).contains(&(false, EdgeTransport::DoRpcWcs)));
    for executor in executors() {
        match run_native(
            &workers,
            &[Source::Memory(&file)],
            executor,
            u64::MAX,
            |_| Vec::new(),
        ) {
            Err(NativeError::Graph(why)) => {
                assert!(why.contains("planned for Workers"), "{executor:?}: {why}")
            }
            other => panic!("{executor:?}: {other:?}"),
        }
    }
    let mars = body.replacen('{', r#"{"host":"mars","#, 1);
    assert!(matches!(
        job_sources(&mars),
        Err(why) if why.as_str().contains("unknown host") && why.class() == ErrorClass::BadInput
    ));
}

/// A reducer's frames are cut to its output edge, which holds one widest group, two approximate
/// distinct sketches of over 32 KiB, whatever the finaliser's fan-in: 128 reducers (counts are
/// powers of two) answer as two do, and the finaliser's input slots are counted in the budget.
#[test]
fn many_reducers_carry_their_widest_group() {
    let file = fixture();
    let sql = "SELECT d, APPROX_COUNT_DISTINCT(p) AS a, APPROX_COUNT_DISTINCT(d) AS b \
               FROM t GROUP BY d";
    let plan = |reducers: u32| json_job(&file, sql, 3, &format!(r#","hashReducers":{reducers}"#));
    let expected = native_answer(&file, &plan(2), Order::Tiers);
    for reducers in [64, 128] {
        let plan = plan(reducers);
        let JobPlan::Json(Stage::Last, JsonGraph { exec, .. }) = &plan else {
            panic!("expected json");
        };
        let ExecutionPlan::Graph(ExecutionGraph { tasks, .. }) = exec else {
            panic!("a graph");
        };
        assert_eq!(
            tasks.iter().filter(|task| is_reducer(task)).count(),
            reducers as usize
        );
        assert_eq!(
            native_answer(&file, &plan, Order::Tiers),
            expected,
            "{reducers}"
        );
        let floors = check_budget(exec, Order::Tiers, u64::MAX).unwrap();
        // The root alone holds a slot of at least 32 KiB for each reducer.
        assert!(
            floors > u64::from(reducers) * (32 << 10),
            "{reducers}: {floors}"
        );
    }
}

/// One row group of a PLAIN string column `s`.
fn strings_fixture(values: &[&[u8]]) -> Vec<u8> {
    use compact_parquet_thrift::encode::{
        scratch_len, write_file, ChunkPlace, Column, ColumnValues, UNCOMPRESSED,
    };
    let bytes: usize = values.iter().map(|value| value.len() + 4).sum();
    let column = Column {
        name: "s",
        rows: values.len(),
        codec: UNCOMPRESSED,
        present: None,
        values: ColumnValues::Bytes(values),
    };
    let mut places = [ChunkPlace::default()];
    let mut scratch = vec![0u8; scratch_len(values.len(), bytes).unwrap()];
    let mut table = vec![0u32; 256];
    let mut file = vec![0u8; 2 * bytes + (1 << 20)];
    let n = write_file(
        &mut file,
        values.len() as i64,
        std::slice::from_ref(&column),
        &mut places,
        &mut scratch,
        &mut table,
    )
    .unwrap();
    file.truncate(n);
    file
}

/// The longest string value a group of `GROUP BY s` with `COUNT(*)` holds on an edge of `edge`
/// bytes. A frame is at most the edge, its stream header 32 bytes of it; one group needs the
/// frame's 48-byte header, its one row word, its key's hash and two key offsets; and its key is
/// a NULL mask and the value's length, 8 bytes, then the value.
fn longest_key_value(edge: usize) -> usize {
    edge - 32 - (48 + 8 + 8 + 2 * 4) - 8
}

/// `GROUP BY s` over "a", "b", "a" and one value of `len` bytes, planned with `hints`: each
/// group's value length and count, sorted.
fn group_long_key(
    len: usize,
    hints: &str,
    executor: Executor,
) -> Result<Vec<(usize, u64)>, NativeError> {
    let long = vec![b'k'; len];
    let file = strings_fixture(&[b"a", &long, b"a", b"b"]);
    let sql = "SELECT s, COUNT(*) AS c FROM t GROUP BY s";
    let JobPlan::Json(
        Stage::Last,
        JsonGraph {
            exec,
            columns,
            row_cap,
            ..
        },
    ) = json_job(&file, sql, 1, hints)
    else {
        panic!("expected json");
    };
    let run = run_native(&exec, &[Source::Memory(&file)], executor, u64::MAX, |_| {
        Vec::new()
    })?;
    let json = result_json(&exec, &columns, run.sinks[0].out.clone(), row_cap).unwrap();
    let answer: serde_json::Value = serde_json::from_str(&json).unwrap();
    let mut groups: Vec<(usize, u64)> = answer["rows"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| (row[0].as_str().unwrap().len(), row[1].as_u64().unwrap()))
        .collect();
    groups.sort_unstable();
    Ok(groups)
}

/// A group key's size is not known when its tasks open: a string value can be any length. A
/// frame is never split across buffers, and every edge is one size, so a key that just fits its
/// frame arrives whole, however many reducers its scan feeds and they feed the root. One a
/// byte longer fails the run with a typed error naming it (`CombineError::KeyTooLong`), rather
/// than being cut or carried in pieces.
#[test]
fn a_group_key_a_frame_holds_arrives_whole_and_a_longer_one_fails() {
    let fits = longest_key_value(EDGE_BYTES);
    for hints in ["", r#","hashReducers":128"#] {
        for executor in [Executor::from(Order::Tiers), Threads::new(4).into()] {
            assert_eq!(
                group_long_key(fits, hints, executor),
                Ok(vec![(1, 1), (1, 2), (fits, 1)]),
                "{executor:?}"
            );
            match group_long_key(fits + 1, hints, executor) {
                Err(NativeError::Task { error, .. }) => {
                    assert_eq!(error.class(), ErrorClass::Refused, "{error}");
                    let why = error.as_str();
                    assert!(why.contains("longer than a frame holds"), "{why}")
                }
                other => panic!("{executor:?}: a key over a frame gave {other:?}"),
            }
        }
    }
}

/// A page past its scan's room, a data page or a dictionary's, grows the room by a grant, up to
/// the footer's bound, and the scan answers. Where the budget has no room for it, the run fails
/// with what it lacked. Eight scans growing at once stay within the budget together.
#[test]
fn a_page_past_its_room_grows_by_a_grant_within_the_budget() {
    use wcol::native_job::{json_job as native_job, NativeTable};
    use wcol_plan::plan::job::PlannerHints;
    let rows = 1 << 20;
    let sum = |n: u64| (0..n).sum::<u64>();
    // The sum of a column of eight row groups that cycles through `n` values.
    let cycled = |n: u64| 8 * (rows / n * sum(n) + sum(rows % n));
    let one = "SELECT SUM(v) FROM t";
    let two = "SELECT SUM(d), SUM(p) FROM t";
    let cases = [
        // One page of 8 MiB, and a dictionary of as much.
        (
            big_fixture(rows as usize),
            one,
            1,
            format!("[{}]", sum(rows)),
        ),
        (
            dictionary_fixture(rows as usize),
            one,
            1,
            format!("[{}]", 3 * sum(rows)),
        ),
        // Two pages of 8 MiB in each of eight scans.
        (
            many_groups_fixture(8, rows as usize),
            two,
            8,
            format!("[{},{}]", cycled(4), cycled(7)),
        ),
    ];
    for (file, sql, nodes, row) in cases {
        let plan_within = |mib: u64| {
            let job = native_job(
                &[NativeTable::one("t")],
                sql,
                100,
                PlannerHints::native(Some(mib << 20)),
            );
            wcol::native_job::plan(&PlanRequest {
                max_nodes: nodes,
                batch_rows: 32_768,
                job,
                files: vec![TableFile::Parquet(footer(&file))],
                iceberg: Vec::new(),
                append: None,
                min_bytes_per_node: Some(1),
                hash_reducers: None,
            })
            .ok()
        };
        let run = |planned: &JobPlan, mib: u64| {
            let JobPlan::Json(
                Stage::Last,
                JsonGraph {
                    exec,
                    columns,
                    row_cap,
                    ..
                },
            ) = planned
            else {
                panic!("{sql}: expected json");
            };
            assert_eq!(scan_programs_in(exec), nodes as usize);
            let threads = Threads::new(nodes as usize);
            let sources = [Source::Memory(&file)];
            let ran = run_native(exec, &sources, threads, mib << 20, |_| Vec::new())?;
            let answer = result_json(exec, columns, ran.sinks[0].out.clone(), *row_cap).unwrap();
            Ok((json_rows(&answer, false), ran.memory))
        };
        // The least memory whose plan opens gives its scans less room than their pages need.
        let (least, planned) = (4..=256)
            .step_by(4)
            .filter_map(|mib| Some((mib, plan_within(mib)?)))
            .find(|(mib, plan)| !matches!(run(plan, *mib), Err(NativeError::OverBudget { .. })))
            .expect("a plan that opens");
        let (mut grew, mut refused) = (0, 0);
        for mib in (least..least + 256).step_by(8) {
            match run(&planned, mib) {
                Ok((rows, memory)) => {
                    assert_eq!(rows, [row.as_str()], "{mib} MiB");
                    assert!(memory.peak <= mib << 20, "{mib} MiB: {memory:?}");
                    grew += usize::from(memory.grants > 0);
                }
                Err(NativeError::Task { error, .. }) => {
                    let why = error.as_str();
                    assert_eq!(error.class(), ErrorClass::Refused, "{mib} MiB: {why}");
                    assert!(
                        why.contains("memory budget refused") && why.contains("page at byte"),
                        "{mib} MiB: {why}"
                    );
                    refused += 1;
                }
                Err(other) => panic!("{mib} MiB: {other:?}"),
            }
        }
        assert!(
            grew > 0 && refused > 0,
            "{nodes} scans from {least} MiB: {grew} grew, {refused} refused"
        );
    }
}

/// A source elsewhere whose first read is out for a while, and then ends the run: it sets
/// `stop`, or, `fails`, the read fails.
#[derive(Debug)]
struct EndsAtAPage<'a> {
    file: &'a [u8],
    stop: &'a std::sync::atomic::AtomicBool,
    fails: bool,
    reads: std::sync::atomic::AtomicUsize,
}

impl wcol_host::run_native::RangeRead for EndsAtAPage<'_> {
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> wcol_data::error::WcolResult<()> {
        use std::sync::atomic::Ordering;
        use wcol_data::error::WcolError;
        let from = offset as usize;
        let read = (self.file.get(from..from + buf.len()))
            .ok_or_else(|| WcolError::new(ErrorClass::BadInput, "out of range"))?;
        buf.copy_from_slice(read);
        if self.reads.fetch_add(1, Ordering::SeqCst) == 0 {
            std::thread::sleep(std::time::Duration::from_millis(50));
            if self.fails {
                return Err(WcolError::new(
                    ErrorClass::Retryable,
                    "the source went away",
                ));
            }
            self.stop.store(true, Ordering::SeqCst);
        }
        Ok(())
    }
}

/// Eight scans that each grow for pages of 8 MiB, in the least budget their graph opens in,
/// which has room for no growth. While one scan's first read is out, the other seven ask to
/// grow and wait: no task runs, and none is refused, as the read that is out may free memory.
/// A stop then ends the run as cancelled once the read lands, and a read that fails then fails
/// it with the read's error. With neither, each growth is refused once nothing is out, on
/// either executor, where the scans run side by side.
#[test]
fn a_stop_or_a_failed_read_ends_a_run_whose_scans_wait_to_grow() {
    use std::sync::atomic::{AtomicBool, AtomicUsize};
    use wcol::native_job::{json_job as native_job, NativeTable};
    use wcol_host::run_native::run_until_stopped;
    use wcol_plan::plan::job::PlannerHints;
    const SCANS: u32 = 8;
    let file = many_groups_fixture(SCANS as usize, 1 << 20);
    let plan_within = |mib: u64| {
        let hints = PlannerHints::native(Some(mib << 20));
        let job = native_job(
            &[NativeTable::one("t")],
            "SELECT SUM(d), SUM(p) FROM t",
            100,
            hints,
        );
        wcol::native_job::plan(&PlanRequest {
            max_nodes: SCANS,
            batch_rows: 32_768,
            job,
            files: vec![TableFile::Parquet(footer(&file))],
            iceberg: Vec::new(),
            append: None,
            min_bytes_per_node: Some(1),
            hash_reducers: None,
        })
        .ok()
    };
    let threads = Threads::new(SCANS as usize);
    let run = |planned: &JobPlan, mib: u64, fails: Option<bool>| {
        let JobPlan::Json(Stage::Last, JsonGraph { exec, .. }) = planned else {
            panic!("expected json");
        };
        let stop = AtomicBool::new(false);
        let source = EndsAtAPage {
            file: &file,
            stop: &stop,
            fails: fails == Some(true),
            reads: AtomicUsize::new(usize::from(fails.is_none())),
        };
        let sources = [Source::Remote(&source)];
        run_until_stopped(
            exec,
            &sources,
            threads,
            mib << 20,
            &stop,
            |_| Ok(Vec::new()),
        )
        .map(|ran| ran.memory)
    };
    let refused = |ran: Result<Memory, NativeError>| match ran {
        Err(NativeError::Task { error, .. }) => error.class() == ErrorClass::Refused,
        _ => false,
    };
    let (mib, planned) = (4..=512)
        .step_by(4)
        .filter_map(|mib| Some((mib, plan_within(mib)?)))
        .find(|(mib, plan)| !matches!(run(plan, *mib, None), Err(NativeError::OverBudget { .. })))
        .expect("a plan that opens");
    assert!(
        refused(run(&planned, mib, None)),
        "{mib} MiB has room to grow"
    );
    let JobPlan::Json(Stage::Last, JsonGraph { exec, .. }) = &planned else {
        panic!("expected json");
    };
    for order in native_orders() {
        let sources = [Source::Memory(&file)];
        let ran = run_native(exec, &sources, order, mib << 20, |_| Vec::new());
        let ran = ran.map(|ran| ran.memory);
        match order {
            // One scan claims every page before another opens, so its growths find room.
            Order::Tiers => assert!(matches!(ran, Ok(memory) if memory.refusals == 0)),
            Order::Seeded(_) => assert!(refused(ran), "{order:?}"),
        }
    }
    for _ in 0..4 {
        match run(&planned, mib, Some(false)) {
            Err(NativeError::Cancelled) => {}
            other => panic!("stopped at {mib} MiB: {other:?}"),
        }
        match run(&planned, mib, Some(true)) {
            Err(NativeError::Task { error, .. }) => {
                assert!(error.as_str().contains("the source went away"), "{error}");
                assert_eq!(error.class(), ErrorClass::Retryable, "{mib} MiB");
            }
            other => panic!("a failed read at {mib} MiB: {other:?}"),
        }
    }
}

/// An export that runs within a budget runs within the larger ones too, where more of its scans
/// run at once: each asks for room for its rows' text, and waits for what the others hold. These
/// ask for no more than half a floor where two scans fit, which is what `Pool::left_by` allows for.
#[test]
fn a_larger_budget_refuses_no_export_that_ran() {
    use compact_parquet_thrift::encode::{Column, ColumnValues, SNAPPY};
    let text = [b'x'; 3 << 10];
    let texts = [text.as_slice(); 1024];
    let column = Column {
        name: "s",
        rows: texts.len(),
        codec: SNAPPY,
        present: None,
        values: ColumnValues::Bytes(&texts),
    };
    let file = same_groups_fixture(4, &[column], texts.len() * (text.len() + 4));
    for seed in 0..4 {
        let runs = |mib: u64| {
            let body = format!(
                r#"{{"memoryBytes":{},"sources":{{"t":{{"key":"http://x/t.parquet"}}}},"sql":"SELECT s FROM t","output":{{"format":"parquet","bucket":"output","prefix":"out/","targetFileBytes":1}}}}"#,
                mib << 20
            );
            let job = jobs::plan(&body, &[&file], 4, 1024).unwrap();
            let JobPlan::Parquet(Stage::Last, ParquetGraph { exec, .. }) = job else {
                panic!("expected parquet");
            };
            assert_eq!(scan_programs_in(&exec), 4);
            let sources = [Source::Memory(&file)];
            let ran = run_native(&exec, &sources, Order::Seeded(seed), mib << 20, |_| {
                std::io::sink()
            });
            match ran {
                Ok(_) => true,
                Err(NativeError::Task { error, .. }) if error.class() == ErrorClass::Refused => {
                    false
                }
                Err(other) => panic!("{mib} MiB: {other:?}"),
            }
        };
        // The least holds a scan but not its text, the next one scan's, and the most all four's.
        let ran: Vec<bool> = (32..=640).step_by(8).map(runs).collect();
        assert_eq!((ran[0], ran[1]), (false, true), "seed {seed}");
        assert!(ran.is_sorted(), "seed {seed}: {ran:?}");
    }
}

/// `groups` row groups of `rows` rows, each holding every key: `d` cycles through 4 values and
/// `p` through 7, so that the plan has a scan for each group.
fn many_groups_fixture(groups: usize, rows: usize) -> Vec<u8> {
    use compact_parquet_thrift::encode::{Column, ColumnValues, SNAPPY};
    let cycle = |n: i64| (0..rows as i64).map(|i| i % n).collect::<Vec<_>>();
    let (d, p) = (cycle(4), cycle(7));
    let column = |name, values| Column {
        name,
        rows,
        codec: SNAPPY,
        present: None,
        values: ColumnValues::I64(values),
    };
    same_groups_fixture(groups, &[column("d", &d), column("p", &p)], rows * 8)
}

/// A file of `groups` row groups, each of `columns`, whose pages are at most `page_bytes`.
fn same_groups_fixture(
    groups: usize,
    columns: &[compact_parquet_thrift::encode::Column<'_>],
    page_bytes: usize,
) -> Vec<u8> {
    use compact_parquet_thrift::encode::{
        scratch_len, write_footer, write_magic, write_row_group, ChunkPlace, RowGroupFooter,
    };
    let rows = columns[0].rows;
    let mut file = vec![0u8; groups * columns.len() * 2 * page_bytes + (1 << 20)];
    let mut scratch = vec![0u8; scratch_len(rows, page_bytes).unwrap()];
    let mut table = vec![0u32; 256];
    let mut places = vec![vec![ChunkPlace::default(); columns.len()]; groups];
    let mut at = write_magic(&mut file).unwrap();
    for group in &mut places {
        let rows = rows as i64;
        let n = write_row_group(
            &mut file[at..],
            rows,
            columns,
            group,
            &mut scratch,
            &mut table,
        )
        .unwrap();
        // Row groups place their chunks from their own start; the footer wants the file's.
        for place in group.iter_mut() {
            place.offset += at as u64;
            place.data_page_offset += at as u64;
            place.dictionary_page_offset = place.dictionary_page_offset.map(|o| o + at as u64);
        }
        at += n;
    }
    let footers: Vec<RowGroupFooter<'_>> = places
        .iter()
        .map(|places| RowGroupFooter {
            num_rows: rows as i64,
            columns,
            places,
        })
        .collect();
    at += write_footer(&mut file[at..], columns, &footers).unwrap();
    file.truncate(at);
    file
}

/// A file of row groups of the optional text column `s`, two rows each, dictionary-encoded:
/// a group's two values, or two NULLs and a dictionary of no entries (`None`), as Arrow and
/// parquet-go write a chunk without values. compact-parquet-thrift writes such a data page as
/// its levels alone, with no bit width before its ids, as DuckDB reads it too.
fn text_groups_fixture(groups: &[Option<[&[u8]; 2]>]) -> Vec<u8> {
    use compact_parquet_thrift::encode::{
        write_footer, write_magic, write_row_group, ChunkPlace, Column, ColumnValues,
        RowGroupFooter, UNCOMPRESSED,
    };
    let columns: Vec<Column<'_>> = groups
        .iter()
        .map(|group| {
            let (dictionary, ids, present): (&[&[u8]], &[u32], &[u8]) = match group {
                Some(values) => (values, &[0, 1], &[0b11]),
                None => (&[], &[], &[0b00]),
            };
            Column {
                name: "s",
                rows: 2,
                codec: UNCOMPRESSED,
                present: Some(present),
                values: ColumnValues::DictBytes { dictionary, ids },
            }
        })
        .collect();
    let mut file = vec![0u8; 1 << 16];
    let (mut scratch, mut table) = (vec![0u8; 1 << 12], vec![0u32; 256]);
    let mut places = vec![[ChunkPlace::default()]; groups.len()];
    let mut at = write_magic(&mut file).unwrap();
    for (column, [place]) in columns.iter().zip(&mut places) {
        let columns = std::slice::from_ref(column);
        let out = &mut file[at..];
        let n = write_row_group(
            out,
            2,
            columns,
            std::slice::from_mut(place),
            &mut scratch,
            &mut table,
        );
        place.offset += at as u64;
        place.data_page_offset += at as u64;
        place.dictionary_page_offset = place.dictionary_page_offset.map(|o| o + at as u64);
        at += n.unwrap();
    }
    let footers: Vec<RowGroupFooter<'_>> = (columns.iter().zip(&places))
        .map(|(column, places)| RowGroupFooter {
            num_rows: 2,
            columns: std::slice::from_ref(column),
            places,
        })
        .collect();
    at += write_footer(&mut file[at..], &columns[..1], &footers).unwrap();
    file.truncate(at);
    file
}

/// A column chunk NULL in every row may come with an empty dictionary page, against which the
/// receiver of its rows decodes their ids: the dictionary goes as a frame of no entries. Here
/// `s` is NULL in every row of row groups 0 and 2, each with one, and has values in 1 and 3.
/// Its rows reach one root from one scan and from four, and the ranges of an ordered export on
/// two and four, on every executor.
#[test]
fn rows_over_an_empty_dictionary_reach_their_root_and_ranges() {
    use wcol_exec::tasks::scan::program::RowSend;
    let file = text_groups_fixture(&[None, Some([b"b", b"a"]), None, Some([b"c", b"a"])]);
    let ordered = [
        r#"["a"]"#, r#"["a"]"#, r#"["b"]"#, r#"["c"]"#, "[null]", "[null]", "[null]", "[null]",
    ];
    let mut every = ordered.map(String::from).to_vec();
    every.sort();
    for nodes in [1, 4] {
        let plan = spread_job(&json_body("SELECT s FROM t", ""), &file, nodes);
        assert_eq!(scan_programs(&plan), nodes as usize);
        for order in executors() {
            let rows = json_rows(&native_answer(&file, &plan, order), true);
            assert_eq!(rows, every, "on {nodes}, {order:?}");
        }
    }
    let sql = "SELECT s FROM t ORDER BY s";
    for nodes in [2, 4] {
        let exec = export_plan(&file, Some(sql), nodes, 1, "", "", Some(1));
        let sent = scan_sends(&exec);
        assert!(sent
            .iter()
            .all(|send| matches!(send, RowSend::Ranges { .. })));
        for order in executors() {
            // Range workers write their files in range order.
            let rows: Vec<String> = native(&file, &exec, order)
                .iter()
                .flat_map(|part| every_row(part))
                .collect();
            assert_eq!(rows, ordered, "on {nodes}, {order:?}");
        }
    }
}

/// A rows scan whose pages need nearly all its memory reads ahead less rather than cut them:
/// on the 500k sample, Title's page is 28 MB, a page a chunk, so the footer's bound is what
/// the pages need, and with eight read buffers they got 130 KB less and the scan failed when
/// they came (`PageTooLarge`).
#[test]
fn a_wide_rows_scan_reads_ahead_less_rather_than_cut_its_pages() {
    let file = hits_subset();
    let sql = "SELECT WatchID, UserID, EventTime, URL, Title, ResolutionWidth FROM t \
               WHERE AdvEngineID = 0 LIMIT 10";
    // The coordinator's batches, whose outputs leave the pages less room than the tests'.
    let plan = jobs::plan(&json_body(sql, ""), &[&file], 1, LATE_BATCH_ROWS).unwrap();
    let JobPlan::Json(Stage::Last, JsonGraph { exec, .. }) = &plan else {
        panic!("expected json");
    };
    let [(_, scan)] = scan_tasks(exec)[..] else {
        panic!("one scan");
    };
    let footer = scan.footer().unwrap();
    let columns: Vec<usize> = (0..footer.columns.len()).collect();
    let bound = wcol_parquet::footer_budgets(&footer.footer, &columns).unwrap();
    let settings = scan.source.input.parquet().unwrap().scan;
    assert_eq!(settings.page_bytes, bound.page_bytes as u64);
    assert_eq!(settings.dictionary_bytes, bound.dictionary_bytes as u64);
    // Less read ahead than R2's eight reads of 2 MiB, in however many buffers.
    let window = u64::from(settings.window) * settings.read_bytes;
    assert!(window < 8 << 21, "{settings:?}");
    let answer = native_answer(&file, &plan, Order::Tiers);
    assert_eq!(json_rows(&answer, false).len(), 10, "{answer:.400}");
}

/// A combine's frames are cut to its output edge, which holds one widest group, two approximate
/// distinct sketches of over 32 KiB, whatever the reducer's fan-in: 65 and 128 scans answer as
/// two do, and each reducer's input slots are counted in the budget.
#[test]
fn many_scans_carry_their_widest_group() {
    let sql = "SELECT d, APPROX_COUNT_DISTINCT(p) AS a, APPROX_COUNT_DISTINCT(d) AS b \
               FROM t GROUP BY d ORDER BY d";
    let expected = r#"{"columns":["d","a","b"],"rows":[[0,7,1],[1,7,1],[2,7,1],[3,7,1]]}"#;
    for scans in [65, 128] {
        // A row group a scan: the planner spreads row groups evenly over its scans.
        let file = many_groups_fixture(scans, 64);
        let plan = |nodes: u32| json_job(&file, sql, nodes, r#","hashReducers":2"#);
        assert_eq!(native_answer(&file, &plan(2), Order::Tiers), expected);
        let plan = plan(scans as u32);
        assert_eq!(scan_programs(&plan), scans);
        assert_eq!(
            native_answer(&file, &plan, Order::Tiers),
            expected,
            "{scans}"
        );
        let JobPlan::Json(Stage::Last, JsonGraph { exec, .. }) = &plan else {
            panic!("expected json");
        };
        let floors = check_budget(exec, Order::Tiers, u64::MAX).unwrap();
        // Each of the two reducers holds a slot of more than 32 KiB for each scan.
        assert!(floors > 2 * scans as u64 * (32 << 10), "{scans}: {floors}");
    }
}

/// The host sums each task's floor before it opens any, and refuses a graph over its budget
/// with the sum (`docs/native-host.md` section 6): a hash job's scans, reducers and finaliser.
/// Within it, each table is sized to its share, none at the floors, and holds no more.
#[test]
fn a_graph_over_the_budget_is_refused_with_its_floors() {
    let file = fixture();
    let sql = "SELECT d, COUNT(DISTINCT p) AS c, SUM(p) AS s FROM t GROUP BY d";
    let JobPlan::Json(Stage::Last, JsonGraph { exec, .. }) =
        json_job(&file, sql, 3, r#","hashReducers":2"#)
    else {
        panic!("expected json");
    };
    let floors = check_budget(&exec, Order::Tiers, u64::MAX).unwrap();
    // Every task holds at least its slots: three scans of two ports, two reducers, a root.
    assert!(floors > 6 * 64 * 1024, "{floors}");
    assert!(check_budget(&exec, Order::Tiers, floors).unwrap() <= floors);
    assert!(matches!(
        check_budget(&exec, Order::Tiers, floors - 1),
        Err(NativeError::OverBudget { floors: sum, budget }) if sum == floors && budget == floors - 1
    ));
}

/// A run whose reads fail while others are in flight fails with the read's error, rather than
/// hanging, and drops no buffer an I/O thread still fills: a threaded run's scope joins every
/// thread before a task goes. Here the source is cut short, so reads past its end fail.
#[test]
fn a_run_fails_with_reads_in_flight() {
    let file = fixture();
    let sql = "SELECT d, COUNT(*) AS c, SUM(p) AS s FROM t GROUP BY d";
    let JobPlan::Json(Stage::Last, JsonGraph { exec, .. }) =
        json_job(&file, sql, 3, r#","hashReducers":2"#)
    else {
        panic!("expected json");
    };
    let cut = &file[..file.len() / 2];
    for executor in executors() {
        match run_native(&exec, &[Source::Memory(cut)], executor, u64::MAX, |_| {
            Vec::new()
        }) {
            Err(NativeError::Task { error, .. }) => {
                assert!(
                    error.as_str().contains("out of range"),
                    "{executor:?}: {error}"
                );
                assert_eq!(error.class(), ErrorClass::BadInput, "{executor:?}: {error}");
            }
            other => panic!("{executor:?}: {other:?}"),
        }
    }
}

/// A sink that its caller cannot make fails the run with the caller's own error, before a task
/// reads.
#[test]
fn a_sink_that_cannot_be_made_fails_its_run() {
    use std::sync::atomic::AtomicBool;
    use wcol_host::run_native::run_until_stopped;
    let file = fixture();
    let JobPlan::Json(Stage::Last, JsonGraph { exec, .. }) =
        json_job(&file, "SELECT COUNT(DISTINCT p) AS u FROM t", 3, "")
    else {
        panic!("expected json");
    };
    let full = || WcolError::new(ErrorClass::Retryable, "no room for a file");
    for executor in executors() {
        let stop = AtomicBool::new(false);
        let sources = [Source::Memory(&[])];
        let sink = |_| Err::<Vec<u8>, _>(full());
        let ran = run_until_stopped(&exec, &sources, executor, u64::MAX, &stop, sink);
        let failed = ran.map(drop).expect_err("a run with no sink");
        assert_eq!(WcolError::from(failed), full(), "{executor:?}");
    }
}

/// A sink whose caller stops the run as a step writes to it, or as its task ends and flushes it.
struct StopsAt<'a> {
    flush: bool,
    stop: &'a std::sync::atomic::AtomicBool,
}

impl std::io::Write for StopsAt<'_> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if !self.flush {
            self.stop.store(true, std::sync::atomic::Ordering::SeqCst);
        }
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.stop.store(true, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }
}

/// A stop before any task has run, or while one runs, cancels the run. One that comes as the
/// last task is freed finds nothing left to stop, and the answer stands. The sink's task is the
/// last to be freed on one thread; on more, one that fed it may still be ending its last pass,
/// and the stop then cancels the run.
#[test]
fn a_stop_cancels_a_run_until_its_last_task_has_finished() {
    use std::sync::atomic::AtomicBool;
    use wcol_host::run_native::run_until_stopped;
    let file = fixture();
    let sql = "SELECT d, COUNT(*) AS c, SUM(p) AS s FROM t GROUP BY d";
    let JobPlan::Json(Stage::Last, JsonGraph { exec, .. }) =
        json_job(&file, sql, 3, r#","hashReducers":2"#)
    else {
        panic!("expected json");
    };
    let sources = [Source::Memory(&file)];
    for executor in executors() {
        let side_by_side = matches!(executor, Executor::Threads(threads) if threads.workers > 1);
        for (stopped, flush, cancels, answers) in [
            (true, true, true, false),
            (false, false, true, false),
            (false, true, side_by_side, true),
        ] {
            let stop = AtomicBool::new(stopped);
            let sink = |_| Ok(StopsAt { flush, stop: &stop });
            let ran = run_until_stopped(&exec, &sources, executor, u64::MAX, &stop, sink);
            let case = format!("{executor:?}, stopped: {stopped}, at the flush: {flush}");
            match ran.map(drop) {
                Err(NativeError::Cancelled) => assert!(cancels, "{case}"),
                other => assert!(answers && other.is_ok(), "{case}: {other:?}"),
            }
        }
    }
}

/// A sink on a full disk, which fails its first write, or, `buffered`, only the flush.
#[derive(Clone, Copy, Debug)]
struct FullDisk {
    buffered: bool,
}

impl std::io::Write for FullDisk {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if self.buffered {
            Ok(bytes.len())
        } else {
            Err(std::io::ErrorKind::StorageFull.into())
        }
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Err(std::io::ErrorKind::StorageFull.into())
    }
}

/// Storage that fails is not the engine's bug: a run whose sink cannot take its output fails as
/// one another attempt may finish, and says why.
#[test]
fn a_sink_on_a_full_disk_fails_a_run_that_may_be_retried() {
    let file = fixture();
    let sql = "SELECT d, COUNT(*) AS c FROM t GROUP BY d";
    let JobPlan::Json(Stage::Last, JsonGraph { exec, .. }) = json_job(&file, sql, 3, "") else {
        panic!("expected json");
    };
    for executor in executors() {
        for buffered in [false, true] {
            let sink = |_| FullDisk { buffered };
            match run_native(&exec, &[Source::Memory(&file)], executor, u64::MAX, sink) {
                Err(NativeError::Task { error, .. }) => {
                    assert_eq!(
                        error.class(),
                        ErrorClass::Retryable,
                        "{executor:?}: {error}"
                    );
                    assert_eq!(error.as_str(), "sink: no storage space");
                }
                other => panic!("{executor:?}: {other:?}"),
            }
        }
    }
}

/// A sink that panics as a step writes to it, or as its task ends and flushes it.
#[derive(Clone, Copy, Debug)]
enum PanicsAt {
    Write,
    Flush,
}

impl std::io::Write for PanicsAt {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        match self {
            PanicsAt::Write => panic!("the write gave way"),
            PanicsAt::Flush => Ok(bytes.len()),
        }
    }
    fn flush(&mut self) -> std::io::Result<()> {
        match self {
            PanicsAt::Write => Ok(()),
            PanicsAt::Flush => panic!("the flush gave way"),
        }
    }
}

/// A run into `sink` fails with `message`, as any task's error does, rather than leaving the
/// other threads waiting on a task that never ends.
fn assert_a_panic_fails_the_run(sink: PanicsAt, message: &str) {
    let file = fixture();
    let sql = "SELECT d, COUNT(*) AS c, SUM(p) AS s FROM t GROUP BY d";
    let JobPlan::Json(Stage::Last, JsonGraph { exec, .. }) =
        json_job(&file, sql, 3, r#","hashReducers":2"#)
    else {
        panic!("expected json");
    };
    for threads in thread_counts() {
        match run_native(&exec, &[Source::Memory(&file)], threads, u64::MAX, |_| sink) {
            Err(NativeError::Task { error, .. }) => {
                assert_eq!(error.as_str(), message, "{threads:?}");
                // WCOL's fault, for which the command exits with 4.
                assert_eq!(error.class(), ErrorClass::Bug, "{threads:?}");
            }
            other => panic!("{threads:?}: {other:?}"),
        }
    }
}

/// A panic in a task's step.
#[test]
fn a_panic_on_a_worker_fails_the_run_with_its_message() {
    assert_a_panic_fails_the_run(PanicsAt::Write, "panicked: the write gave way");
}

/// A panic as a worker ends its task, after its last step.
#[test]
fn a_panic_as_a_task_ends_fails_the_run_with_its_message() {
    assert_a_panic_fails_the_run(PanicsAt::Flush, "panicked: the flush gave way");
}

/// A thread the OS refuses fails the run, rather than leaving those already started waiting for
/// ever: a worker as the run starts, or an I/O thread a worker needs later. Each run is in a
/// child process whose address space has room for some of its threads' stacks, never all: Linux
/// holds a process to that limit, macOS does not.
#[cfg(target_os = "linux")]
#[test]
fn a_thread_the_os_refuses_fails_the_run() {
    const WORKERS: &str = "WCOL_TEST_WORKERS";
    const SCANS: usize = 4;
    if let Ok(workers) = std::env::var(WORKERS) {
        let file = hits_subset();
        let sql = "SELECT COUNT(*) AS c FROM t WHERE AdvEngineID <> 0";
        let JobPlan::Json(Stage::Last, JsonGraph { exec, .. }) =
            json_job(&file, sql, SCANS as u32, "")
        else {
            panic!("expected json");
        };
        assert_eq!(scan_programs_in(&exec), SCANS);
        // Each scan's first read is still out when the next scan's needs a thread.
        let threads = Threads {
            io_jitter: Some((7, std::time::Duration::from_millis(200))),
            ..Threads::new(workers.parse().unwrap())
        };
        let sources = [Source::Memory(&file)];
        match run_native(&exec, &sources, threads, u64::MAX, |_| Vec::new()) {
            Err(NativeError::Host(why)) => assert!(why.starts_with("start a thread: "), "{why}"),
            other => panic!("{other:?}"),
        }
        return;
    }
    // The test's own thread takes a stack, so of 4 GiB: at 2.5 GiB a stack the run's first thread
    // is refused, at 1 GiB a later one, once others wait. A run's first worker is the calling
    // thread, so with one worker only an I/O thread can be refused; with one a task, a worker is.
    for (stack, workers) in [(5 << 29, 1), (5 << 29, 8), (1 << 30, 1), (1 << 30, 8)] {
        // 4 GiB in KiB. A run that hangs is stopped.
        let limited = "ulimit -v 4194304 && exec timeout 60 \"$0\" --exact \"$1\"";
        let child = std::process::Command::new("sh")
            .args(["-c", limited])
            .arg(std::env::current_exe().unwrap())
            .arg("a_thread_the_os_refuses_fails_the_run")
            .env(WORKERS, workers.to_string())
            .env("RUST_MIN_STACK", (stack as u64).to_string())
            .output()
            .unwrap();
        let said = String::from_utf8_lossy(&child.stdout);
        let case = format!("stacks of {stack}, {workers} workers");
        assert!(child.status.success(), "{case}: {}: {said}", child.status);
        // A name that is no test's runs none, and succeeds.
        assert!(said.contains("1 passed"), "{case}: {said}");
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
    let ExecutionPlan::Graph(ExecutionGraph { edges, .. }) = &exec else {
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
        assert!(got[0].len() > 512 << 10, "{} bytes", got[0].len());
        assert_eq!(rows(&got), rows(&expected), "{order:?}");
        let order_by = "SELECT v FROM t LIMIT 3 OFFSET 150000";
        assert_eq!(
            query(&got[0], order_by, 1),
            query(&expected[0], order_by, 1)
        );
    }
}

/// The host sizes each reducer's table to its share of the pool, what the floors leave of the
/// budget, and a table grows from the pool up to its share, then spills (`docs/native-host.md`
/// section 6): every table grown to its share draws no refusal, the rows are the same at any
/// budget, and never more is reserved than the budget. A budget under the floors opens nothing,
/// not even a sink's writer, though tasks open on the workers that first run them.
#[test]
fn run_native_grows_each_table_to_its_share_and_spills_past_it() {
    let file = big_fixture(200_000);
    let sql = "SELECT v, COUNT(*) AS c FROM t GROUP BY v ORDER BY v LIMIT 5 OFFSET 123456";
    let expected =
        r#"{"columns":["v","c"],"rows":[[123456,1],[123457,1],[123458,1],[123459,1],[123460,1]]}"#;
    let body = format!(
        r#"{{"sources":{{"t":{{"key":"http://x/t.parquet"}}}},"sql":{sql:?},"output":{{"format":"json"}},"hashReducers":2,"groupSpill":true}}"#
    );
    let JobPlan::Json(
        Stage::Last,
        JsonGraph {
            exec,
            columns,
            row_cap,
            ..
        },
    ) = spread_job(&body, &file, 1)
    else {
        panic!("expected json");
    };
    for executor in executors() {
        let floors = check_budget(&exec, executor, u64::MAX).unwrap();
        let run = |budget: u64| {
            let run = run_native(&exec, &[Source::Memory(&file)], executor, budget, |_| {
                Vec::new()
            })
            .unwrap();
            let [root] = run.sinks.as_slice() else {
                panic!("one root");
            };
            let json = result_json(&exec, &columns, root.out.clone(), row_cap).unwrap();
            assert_eq!(json, expected, "{executor:?}, a budget of {budget}");
            let reserved = check_budget(&exec, executor, budget).unwrap();
            assert_eq!(run.memory.floors + run.memory.host, reserved);
            assert!(reserved <= floors, "{executor:?}, a budget of {budget}");
            assert!(run.memory.peak <= budget, "{executor:?}: {:?}", run.memory);
            // A table within its share is never refused a growth.
            let spill = run.pipeline.reduce.spill;
            assert_eq!(
                spill.refused.total(),
                0,
                "{executor:?}, a budget of {budget}: {spill:?}"
            );
            run
        };
        let mut asked = false;
        let refused = run_native(
            &exec,
            &[Source::Memory(&file)],
            executor,
            floors - 1,
            |_| {
                asked = true;
                Vec::new()
            },
        );
        assert!(
            matches!(refused, Err(NativeError::OverBudget { floors: sum, .. }) if sum == floors),
            "{executor:?}"
        );
        assert!(!asked, "{executor:?}: a refused graph opened a sink");
        let all = run(u64::MAX);
        let memory = all.memory;
        assert!(memory.grants > 0 && memory.refusals == 0, "{memory:?}");
        assert_eq!(all.spilled_bytes, 0, "{executor:?}");
        assert!(all.spill_wait.is_zero(), "{executor:?}");
        // Half of what the growths took at most, and none: the tables spill at their shares,
        // each put and read on the I/O pool, or inline on the single-thread executor.
        for budget in [floors + (memory.peak - floors) / 2, floors] {
            let some = run(budget);
            let spill = some.pipeline.reduce.spill;
            assert!(
                spill.at_size.total() > 0,
                "{executor:?}, a budget of {budget}: {spill:?}"
            );
            assert!(some.spilled_bytes > 0, "{executor:?}, a budget of {budget}");
            assert!(
                !some.spill_wait.is_zero(),
                "{executor:?}, a budget of {budget}"
            );
        }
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
        r#"{{"sources":{{"t":{{"key":"http://x/t.parquet"}}}},"sql":{sql:?},"output":{{"format":"json"}},"hashReducers":2,"groupSpill":true,"targetGroupBytes":1048576}}"#
    );
    let JobPlan::Json(
        Stage::Last,
        JsonGraph {
            exec,
            columns,
            row_cap,
            ..
        },
    ) = spread_job(&body, &file, 1)
    else {
        panic!("expected json");
    };
    for order in [Order::Tiers, Order::Seeded(0), Order::Seeded(1)] {
        let run = run_native(&exec, &[Source::Memory(&file)], order, u64::MAX, |_| {
            Vec::new()
        })
        .unwrap();
        assert!(
            run.spilled_bytes > 1 << 20,
            "{order:?}: {}",
            run.spilled_bytes
        );
        let [root] = run.sinks.as_slice() else {
            panic!("one root");
        };
        assert_eq!(
            result_json(&exec, &columns, root.out.clone(), row_cap).unwrap(),
            expected,
            "{order:?}"
        );
    }
}

/// A table step's result as a host hands it back: its objects' footers, each after its size.
fn table_footers(objects: &[Vec<u8>]) -> Vec<u8> {
    let mut out = (objects.len() as u32).to_le_bytes().to_vec();
    for object in objects {
        let footer = footer_bytes(object);
        out.extend((object.len() as u64).to_le_bytes());
        out.extend((footer.len() as u32).to_le_bytes());
        out.extend(footer);
    }
    out
}

/// A grouping CTE's step writes a Parquet shard from each partition, and a host reserves each
/// shard's sink whole: within 1 GiB it takes no more partitions than their sinks fit, and gives
/// the answer it gives with no budget.
#[test]
fn a_grouping_step_plans_and_runs_within_a_hosts_memory() {
    const MEMORY: u64 = 1 << 30;
    let sql = "WITH g AS (SELECT RegionID, SearchEngineID, COUNT(DISTINCT UserID) AS u \
               FROM t GROUP BY RegionID, SearchEngineID) \
               SELECT * FROM g ORDER BY u DESC, RegionID, SearchEngineID LIMIT 10";
    let file = hits_subset();
    let body = for_native(&json_body(sql, &format!(r#","memoryBytes":{MEMORY}"#)));
    let Ok(JobPlan::Json(Stage::Step, JsonGraph { exec, .. })) =
        plan_next(&late_request(&file, &body, 4), &[])
    else {
        panic!("the CTE is not a step");
    };
    check_budget(&exec, Threads::new(4), MEMORY).unwrap();
    let answer = |budget| {
        let run = FileRun {
            table: "t",
            types: &[],
            batch_rows: LATE_BATCH_ROWS,
            nodes: 4,
            executor: Threads::new(4).into(),
            budget,
            hash_reducers: None,
        };
        table_answer(&hits_subset_path(), sql, &run).unwrap()
    };
    assert_eq!(answer(Some(MEMORY)), answer(None));
}

/// A CTE that groups its rows is a step whose graph writes Parquet; the query's graph reads
/// those objects after the job's own. One the footer could answer writes its table all the same;
/// one of no rows is refused.
#[test]
fn a_grouping_cte_is_a_step_whose_table_the_query_reads() {
    let file = hits_subset();
    let plan = |sql: &str, steps: &[&[u8]]| {
        let body = for_native(&json_body(sql, ""));
        plan_next(&late_request(&file, &body, 2), steps)
    };
    let sql = "WITH g AS (SELECT RegionID, COUNT(*) AS c FROM t GROUP BY RegionID) \
               SELECT COUNT(*), MAX(c) FROM g WHERE c > 100";
    let Ok(JobPlan::Json(Stage::Step, JsonGraph { exec, .. })) = plan(sql, &[]) else {
        panic!("the CTE is not a step");
    };
    assert_eq!(root_output(&exec), RootOutputKind::Parquet);
    let table = table_footers(&native(&file, &exec, Order::Tiers));
    let Ok(JobPlan::Json(Stage::Last, JsonGraph { exec, .. })) = plan(sql, &[&table]) else {
        panic!("the query is not the job's last graph");
    };
    let sources: Vec<u16> = scan_tasks(&exec)
        .iter()
        .flat_map(|(_, scan)| {
            scan.source
                .input
                .row_groups()
                .iter()
                .map(|group| group.source)
        })
        .collect();
    assert!(
        !sources.is_empty() && sources.iter().all(|&source| source >= 1),
        "{sources:?}"
    );

    let counted = plan("SELECT c FROM (SELECT COUNT(*) AS c FROM t)", &[]);
    let Ok(JobPlan::Json(Stage::Step, JsonGraph { exec, .. })) = counted else {
        panic!("the counted table is not a step");
    };
    assert_eq!(root_output(&exec), RootOutputKind::Parquet);
    let empty = "SELECT MAX(c) FROM (SELECT RegionID, COUNT(*) AS c FROM t WHERE CounterID < 0 GROUP BY RegionID)";
    let Ok(JobPlan::Json(Stage::Step, JsonGraph { exec, .. })) = plan(empty, &[]) else {
        panic!("the derived table is not a step");
    };
    let table = table_footers(&native(&file, &exec, Order::Tiers));
    let Ok(JobPlan::Json(Stage::Last, JsonGraph { exec, .. })) = plan(empty, &[&table]) else {
        panic!("the query does not read its table of no rows");
    };
    let scans = scan_tasks(&exec);
    assert!(!scans.is_empty());
    assert!(scans.iter().all(|(_, scan)| {
        let groups = scan.source.input.row_groups();
        !groups.is_empty()
            && groups
                .iter()
                .all(|group| group.source >= 1 && group.rows == 0)
    }));
}

/// A run on more workers than a node has input streams (192, c6a.metal's vCPUs) plans
/// `default_scans` scans and answers as one scan on one thread does; 192 scans asked for are
/// refused.
#[test]
fn more_workers_than_input_streams_answer() {
    const WORKERS: usize = 192;
    let scans = wcol::native_job::default_scans(WORKERS);
    assert_eq!(scans, 128);
    let run = |nodes, executor| FileRun {
        table: "t",
        types: &[],
        batch_rows: 32_768,
        nodes,
        executor,
        budget: None,
        hash_reducers: None,
    };
    for sql in [
        "SELECT COUNT(*) FROM t",
        "SELECT RegionID, COUNT(DISTINCT UserID) AS u FROM t GROUP BY RegionID ORDER BY u DESC LIMIT 10",
    ] {
        let wide = table_answer(&hits_subset_path(), sql, &run(scans, Threads::new(WORKERS).into()));
        let one = table_answer(&hits_subset_path(), sql, &run(1, Executor::Single(Order::Tiers)));
        assert_eq!(wide.unwrap(), one.unwrap(), "{sql}");
    }
    let refused = table_answer(
        &hits_subset_path(),
        "SELECT COUNT(*) FROM t",
        &run(WORKERS as u32, Threads::new(WORKERS).into()),
    );
    assert_eq!(refused.unwrap_err().class(), ErrorClass::BadInput);
}

/// One row group of `rows` rows, uncompressed, in column `v`: a dictionary of `rows` distinct
/// `i64`s, `3i` each, its page `8 * rows` bytes, and each entry's id once, shuffled.
fn dictionary_fixture(rows: usize) -> Vec<u8> {
    use compact_parquet_thrift::encode::{
        scratch_len, write_file, ChunkPlace, Column, ColumnValues, UNCOMPRESSED,
    };
    let dictionary: Vec<i64> = (0..rows as i64).map(|i| 3 * i).collect();
    let ids: Vec<u32> = (0..rows).map(|i| ((i * 7_919) % rows) as u32).collect();
    let column = Column {
        name: "v",
        rows,
        codec: UNCOMPRESSED,
        present: None,
        values: ColumnValues::DictI64 {
            dictionary: &dictionary,
            ids: &ids,
        },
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

/// A scan reserves a dictionary what one likely needs, 2 MiB, not its footer's bound. A larger
/// one, here 4 MiB, grows the scan's room by a grant up to that bound and the scan answers;
/// where the budget leaves nothing to grant, it is refused as it was before it could grow.
#[test]
fn a_dictionary_past_its_likely_room_grows_by_a_grant() {
    let rows = 1 << 19;
    let file = dictionary_fixture(rows);
    let sum = 3 * (rows as u64) * (rows as u64 - 1) / 2;
    // An aggregate lends the scanner's dictionaries; a rows scan copies them.
    let queries = [
        (
            "SELECT COUNT(*), SUM(v) FROM t",
            vec![format!("[{rows},{sum}]")],
        ),
        (
            "SELECT v FROM t WHERE v < 9",
            vec!["[0]".into(), "[3]".into(), "[6]".into()],
        ),
    ];
    for (sql, expected) in queries {
        let JobPlan::Json(
            Stage::Last,
            JsonGraph {
                exec,
                columns,
                row_cap,
                ..
            },
        ) = json_job(&file, sql, 1, "")
        else {
            panic!("expected json");
        };
        for executor in [Executor::from(Order::Tiers), Threads::new(2).into()] {
            let floors = check_budget(&exec, executor, u64::MAX).unwrap();
            let run = |budget: u64| {
                run_native(&exec, &[Source::Memory(&file)], executor, budget, |_| {
                    Vec::new()
                })
            };
            let ran = run(u64::MAX).unwrap_or_else(|err| panic!("{sql} {executor:?}: {err}"));
            let answer = result_json(&exec, &columns, ran.sinks[0].out.clone(), row_cap).unwrap();
            assert_eq!(json_rows(&answer, true), expected, "{sql} {executor:?}");
            assert!(
                ran.memory.grants > 0,
                "{sql} {executor:?}: {:?}",
                ran.memory
            );
            match run(floors) {
                Err(NativeError::Task { error, .. }) => assert!(
                    error.class() == ErrorClass::Refused
                        && error.as_str().contains("the dictionary needs"),
                    "{sql} {executor:?}: {error}"
                ),
                other => panic!("{sql} {executor:?}: {:?}", other.map(|run| run.memory)),
            }
        }
    }
}

/// The answer to `sql` over the table `files` hold, each its bytes and footer, on at most `nodes`
/// scans, which two executors agree on.
fn files_answer(files: &[(&[u8], Arc<Plan>)], sql: &str, nodes: u32) -> String {
    let keys: Vec<String> = (0..files.len())
        .map(|file| format!("http://x/{file}.parquet"))
        .collect();
    let sources: Vec<Source<'_>> = files.iter().map(|file| Source::Memory(file.0)).collect();
    let body = serde_json::json!({
        "host": "native", "sources": {"t": {"keys": keys}}, "sql": sql,
        "output": {"format": "json"},
    });
    let body = body.to_string();
    let request = PlanRequest {
        files: files
            .iter()
            .map(|file| TableFile::Parquet(Arc::clone(&file.1)))
            .collect(),
        ..late_request(files[0].0, &body, nodes)
    };
    let job = plan_next(&request, &[]).unwrap();
    let [tiers, threads] = [Order::Tiers.into(), Threads::new(3).into()].map(|executor| {
        let on = Runner::new(&sources, executor);
        run_job(&on, &request, &job).unwrap().json
    });
    assert!(same_answer(&tiers, &threads, true), "{sql}");
    tiers
}

/// Grouped by text and by number, filtered, a top-k by bounds, and wide rows read late by their
/// row ids.
const FILES_QUERIES: [&str; 6] = [
    "SELECT COUNT(*), SUM(UserID % 1000), COUNT(DISTINCT SearchPhrase) FROM t",
    "SELECT SearchPhrase, COUNT(*) AS c, MIN(URL) FROM t WHERE SearchPhrase <> '' \
     GROUP BY SearchPhrase ORDER BY c DESC, SearchPhrase LIMIT 20",
    "SELECT RegionID, COUNT(DISTINCT UserID) AS u FROM t GROUP BY RegionID \
     ORDER BY u DESC, RegionID LIMIT 20",
    "SELECT WatchID, Title, URL FROM t WHERE URL LIKE '%google%' ORDER BY WatchID LIMIT 10",
    "SELECT WatchID, EventTime FROM t ORDER BY EventTime DESC, WatchID LIMIT 10",
    "SELECT * FROM t WHERE Title <> '' ORDER BY EventTime, WatchID LIMIT 5",
];

/// A large file beside three small ones answers as the whole file does, whether its scans read it
/// alone or the small files too.
#[test]
fn a_large_file_beside_a_few_small_ones_answers_as_one_file() {
    let whole = hits_subset();
    let kept = |rows: &str| {
        let sql = format!("SELECT * FROM t WHERE {rows}");
        let (_, mut parts) = export_sized(&whole, Some(&sql), 1, u64::MAX);
        assert_eq!(parts.len(), 1);
        parts.remove(0)
    };
    let parts = [
        "RegionID = 2",
        "RegionID NOT IN (2, 3, 4)",
        "RegionID = 3",
        "RegionID = 4",
    ]
    .map(kept);
    let files: Vec<_> = (parts.iter())
        .map(|part| (part.as_slice(), footer(part)))
        .collect();
    for sql in FILES_QUERIES {
        let expected = files_answer(&[(&whole, footer(&whole))], sql, 1);
        for nodes in [4, 5] {
            let answer = files_answer(&files, sql, nodes);
            assert!(same_answer(&answer, &expected, true), "{sql} on {nodes}");
        }
    }
}

/// A table split into files answers as the whole file does, whether each file gets a scan or a
/// scan reads several.
#[test]
fn a_table_of_more_files_than_scans_answers_as_one_file() {
    let whole = hits_subset();
    let (_, parts) = export_sized(&whole, None, 8, 1 << 20);
    assert!(parts.len() > 3, "{} files", parts.len());
    let files: Vec<_> = (parts.iter())
        .map(|part| (part.as_slice(), footer(part)))
        .collect();
    for sql in FILES_QUERIES {
        let expected = files_answer(&[(&whole, footer(&whole))], sql, 1);
        for nodes in [1, 3, 8] {
            let answer = files_answer(&files, sql, nodes);
            assert!(same_answer(&answer, &expected, true), "{sql} on {nodes}");
        }
    }
}

/// `whole`, the footer of `bytes`, with the rows whose `column` is `gone` deleted.
fn with_deleted(bytes: &[u8], whole: &Plan, column: &str, gone: impl Fn(i64) -> bool) -> Plan {
    // One scan on one thread sends its rows in the file's order.
    let sql = format!("SELECT {column} FROM t");
    let body = for_native(&capped_json_body(&sql, 0));
    let request = late_request(bytes, &body, 1);
    let job = plan_next(&request, &[]).unwrap();
    let sources = [Source::Memory(bytes)];
    let on = Runner::new(&sources, Order::Tiers.into());
    let answer = run_job(&on, &request, &job).unwrap();
    let answer: serde_json::Value = serde_json::from_str(&answer.json).unwrap();
    let mut rows = answer["rows"].as_array().unwrap().iter();
    let deleted = whole.row_groups.iter().map(|&n| {
        let group = (0u32..).zip(rows.by_ref().take(n as usize));
        let gone = group.filter(|(_, row)| gone(row[0].as_i64().unwrap()));
        gone.map(|(at, _)| at).collect()
    });
    Plan {
        deleted: deleted.collect(),
        ..whole.clone()
    }
}

/// A file answers as one written without its deleted rows, whether few of its rows are deleted,
/// most of them, or all: from the footer or by a scan, late reads and limits included.
#[test]
fn a_file_answers_without_its_deleted_rows() {
    let bytes = hits_subset();
    let whole = footer(&bytes);
    type Gone = fn(i64) -> bool;
    let cases: [(&str, Gone); 3] = [
        ("RegionID % 9 <> 2", |region| region % 9 == 2),
        ("RegionID % 9 = 2", |region| region % 9 != 2),
        ("RegionID < 0", |_| true),
    ];
    let more = [
        "SELECT COUNT(*) FROM t",
        "SELECT MIN(RegionID), MAX(RegionID), MAX(EventTime), COUNT(*) FROM t",
        "SELECT 7 AS seven, COUNT(*) FROM t GROUP BY seven",
        "SELECT COUNT(*) FROM (SELECT 7 AS seven FROM t LIMIT 5000)",
        "SELECT COUNT(*) FROM (SELECT WatchID FROM t LIMIT 5000)",
        "SELECT COUNT(*) FROM t WHERE RegionID = 2",
    ];
    for (live, gone) in cases {
        let sql = format!("SELECT * FROM t WHERE {live}");
        let (_, parts) = export_sized(&bytes, Some(&sql), 1, u64::MAX);
        let written: Vec<_> = (parts.iter())
            .map(|part| (part.as_slice(), footer(part)))
            .collect();
        let deleted = Arc::new(with_deleted(&bytes, &whole, "RegionID", gone));
        for sql in FILES_QUERIES.into_iter().chain(more) {
            let expected = files_answer(&written, sql, 1);
            for nodes in [1, 4] {
                let answer = files_answer(&[(&bytes, Arc::clone(&deleted))], sql, nodes);
                assert!(
                    same_answer(&answer, &expected, true),
                    "{live}, {sql} on {nodes}: {answer:.300} not {expected:.300}"
                );
            }
        }
    }
}

/// Each row group of the file `bytes` as a file of its own, by a footer that names it alone.
fn row_group_files<'a>(bytes: &'a [u8], whole: &Plan) -> Vec<(&'a [u8], Arc<Plan>)> {
    (0..)
        .zip(&whole.row_groups)
        .map(|(row_group, &rows)| {
            let mut alone = whole.clone();
            alone.rows = rows;
            alone.row_groups = vec![rows];
            alone.chunks.retain(|chunk| chunk.row_group == row_group);
            for chunk in &mut alone.chunks {
                chunk.row_group = 0;
            }
            (bytes, Arc::new(alone))
        })
        .collect()
}

/// Files of one row group each: a scan of several reads row group 0 after row group 0, whose
/// dictionaries differ.
#[test]
fn files_of_one_row_group_keep_their_own_dictionaries() {
    let bytes = hits_subset();
    let whole = footer(&bytes);
    let files = row_group_files(&bytes, &whole);
    assert_eq!(files.len(), 5);
    let texts = "SELECT WatchID, SearchPhrase FROM t WHERE SearchPhrase <> '' \
                 ORDER BY WatchID LIMIT 1000";
    for sql in FILES_QUERIES.into_iter().chain([texts]) {
        let expected = files_answer(&[(&bytes, Arc::clone(&whole))], sql, 1);
        for nodes in [1, 3, 5] {
            let answer = files_answer(&files, sql, nodes);
            assert!(same_answer(&answer, &expected, true), "{sql} on {nodes}");
        }
    }
}

/// The hits sample as an Iceberg table of five files of a row group each, the first and third
/// written before `SearchPhrase`, `RegionID` and `UserID` were added: those rows are NULL there.
#[test]
fn files_written_before_a_column_was_added_read_it_as_null() {
    let bytes = hits_subset();
    let whole = footer(&bytes);
    let lacks = |row_group: u32, leaf: u32| {
        let name = whole.leaves[leaf as usize].name.as_str();
        matches!(row_group, 0 | 2) && matches!(name, "SearchPhrase" | "RegionID" | "UserID")
    };
    let mut files = row_group_files(&bytes, &whole);
    for (row_group, (_, file)) in (0..).zip(&mut files) {
        let file = Arc::make_mut(file);
        for chunk in &mut file.chunks {
            if lacks(row_group, chunk.leaf) {
                chunk.pages = wcol_parquet::footer::Chunk::ABSENT;
                (chunk.min_i64, chunk.max_i64) = (None, None);
                (chunk.null_count, chunk.distinct_count) = (Some(file.rows), Some(0));
            }
        }
    }
    let absent = files[0].1.rows + files[2].1.rows;
    let having: Vec<_> = [1, 3, 4].map(|at| files[at].clone()).into();
    for nodes in [1, 3, 5] {
        // No NULL passes a comparison, so the files that lack the column add no row.
        for sql in [
            "SELECT SearchPhrase, COUNT(*) AS c, MIN(URL) FROM t WHERE SearchPhrase <> '' \
             GROUP BY SearchPhrase ORDER BY c DESC, SearchPhrase LIMIT 20",
            "SELECT RegionID, SUM(UserID % 1000), COUNT(DISTINCT UserID) AS u FROM t \
             WHERE RegionID > 0 GROUP BY RegionID ORDER BY u DESC, RegionID LIMIT 20",
            "SELECT * FROM t WHERE SearchPhrase <> '' ORDER BY EventTime, WatchID LIMIT 5",
            "SELECT COUNT(SearchPhrase), MAX(RegionID), COUNT(DISTINCT SearchPhrase) FROM t",
        ] {
            let (got, want) = (
                files_answer(&files, sql, nodes),
                files_answer(&having, sql, 1),
            );
            assert!(same_answer(&got, &want, true), "{sql} on {nodes}");
        }
        let rows = |sql: &str| {
            let answer: serde_json::Value =
                serde_json::from_str(&files_answer(&files, sql, nodes)).unwrap();
            answer["rows"].clone()
        };
        let sql = "SELECT COUNT(*), COUNT(UserID) FROM t WHERE SearchPhrase IS NULL";
        assert_eq!(rows(sql), serde_json::json!([[absent, 0]]), "{nodes}");
        let sql = "SELECT COUNT(*), COUNT(RegionID) FROM t";
        assert_eq!(
            rows(sql),
            serde_json::json!([[whole.rows, whole.rows - absent]])
        );
        // Read alone, by a scan of those files alone: nothing to fetch.
        let sql = "SELECT RegionID, COUNT(*) FROM t GROUP BY RegionID ORDER BY 2 DESC LIMIT 1";
        assert_eq!(rows(sql), serde_json::json!([[null, absent]]));
    }
}

#[cfg(feature = "iceberg")]
mod iceberg {
    use super::*;
    use wcol_plan::plan::iceberg_table::{read_table, IcebergTable, MetadataFile, TableRead};

    /// The answer to `sql` over an Iceberg table `t` of the text `table`, as [`read_table`] gives it, whose
    /// data files are `data`, on at most `nodes` scans.
    fn iceberg_answer(table: &str, data: &[Vec<u8>], sql: &str, nodes: u32) -> serde_json::Value {
        let body = serde_json::json!({
            "host": "native",
            "sources": {"t": {"iceberg": {"catalog": "c", "namespace": "db", "table": "events"}}},
            "sql": sql,
            "output": {"format": "json"},
        });
        let body = body.to_string();
        let request = PlanRequest {
            max_nodes: nodes,
            batch_rows: 1024,
            job: wcol_plan::plan::job::parse_job(&body).unwrap(),
            files: data
                .iter()
                .map(|file| TableFile::Parquet(footer(file)))
                .collect(),
            iceberg: vec![IcebergTable::parse(table.as_bytes()).unwrap()],
            append: None,
            min_bytes_per_node: None,
            hash_reducers: None,
        };
        let sources: Vec<Source<'_>> = data.iter().map(|file| Source::Memory(file)).collect();
        let job = plan_next(&request, &[]).unwrap_or_else(|err| panic!("{sql}: {err}"));
        let ran = run_job(&Runner::new(&sources, Order::Tiers.into()), &request, &job);
        let json = ran.unwrap_or_else(|err| panic!("{sql}: {err}")).json;
        serde_json::from_str::<serde_json::Value>(&json).unwrap()["rows"].clone()
    }

    /// The table whose metadata file is `metadata`, and its data files, of those PyIceberg wrote
    /// (`tests/fixtures/iceberg/make.py`), as a job of `sql` reads them, and the ids it deletes in
    /// `deletes/`.
    fn iceberg_fixture(metadata: &str, sql: Option<&str>) -> (String, Vec<Vec<u8>>, Vec<i64>) {
        let fixtures =
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/iceberg");
        let read = |name: &str| std::fs::read(fixtures.join(name)).unwrap();
        let expected: serde_json::Value = serde_json::from_slice(&read("expected.json")).unwrap();
        let at = |path: &str| read(expected["names"][path].as_str().unwrap());
        let part = |file: &MetadataFile| match file.range {
            None => at(&file.path),
            Some((offset, length)) => at(&file.path)[offset as usize..][..length as usize].to_vec(),
        };

        let mut metadata = vec![read(metadata)];
        let (table, files) = loop {
            let so_far: Vec<&[u8]> = metadata.iter().map(Vec::as_slice).collect();
            match read_table("t", sql.map(Into::into), &so_far).unwrap() {
                TableRead::Next(files) => metadata.extend(files.iter().map(part)),
                TableRead::Whole { table, files } => break (table, files),
            }
        };
        let deleted = expected["deleted_ids"].as_array().unwrap().iter();
        (
            table,
            files.iter().map(|path| at(path)).collect(),
            deleted.map(|id| id.as_i64().unwrap()).collect(),
        )
    }

    /// Ids 100 to 399 but 150, a column renamed and one added after the file of 200 to 299.
    #[test]
    fn an_iceberg_table_of_renamed_and_added_columns_answers() {
        let (schema, data, _) = iceberg_fixture("metadata.json", None);
        let ids = || (100..400).filter(|id| *id != 150);
        for nodes in [1, 2, 3] {
            let rows = |sql: &str| iceberg_answer(&schema, &data, sql, nodes);
            assert_eq!(
                rows("SELECT COUNT(*), SUM(id), COUNT(country) FROM t"),
                serde_json::json!([[299, ids().sum::<i64>(), 100]])
            );
            let named = |name: i64| ids().filter(|id| id % 5 == name).count();
            let names: Vec<_> = (0..5)
                .map(|name| serde_json::json!([format!("user{name}"), named(name)]))
                .collect();
            assert_eq!(
                rows("SELECT user_name, COUNT(*) FROM t GROUP BY user_name ORDER BY user_name"),
                serde_json::Value::from(names)
            );
            assert_eq!(
                rows("SELECT * FROM t WHERE id IN (149, 150, 299, 300) ORDER BY id"),
                serde_json::json!([
                    [149, "user4", null],
                    [299, "user4", null],
                    [300, "user0", "GB"]
                ])
            );
        }
    }

    /// The same table with rows deleted by a deletion vector and by a file of positions, and by one
    /// from before the rows were added, which deletes none.
    #[test]
    fn an_iceberg_table_answers_without_its_deleted_rows() {
        let (table, data, deleted) = iceberg_fixture("deletes/metadata.json", None);
        assert_eq!(deleted.len(), 18);
        let ids: Vec<i64> = (100..400)
            .filter(|id| *id != 150 && !deleted.contains(id))
            .collect();
        for nodes in [1, 3] {
            let rows = |sql: &str| iceberg_answer(&table, &data, sql, nodes);
            let bounds = [ids.len() as i64, ids[0], ids[ids.len() - 1]];
            assert_eq!(
                rows("SELECT COUNT(*), MIN(id), MAX(id) FROM t"),
                serde_json::json!([bounds])
            );
            let all: Vec<_> = ids.iter().map(|id| [id]).collect();
            assert_eq!(rows("SELECT id FROM t ORDER BY id"), serde_json::json!(all));
            let some = "SELECT COUNT(*) FROM (SELECT id FROM t LIMIT 250)";
            assert_eq!(rows(some), serde_json::json!([[250]]));
        }
    }

    /// A query reads the data files whose ranges its filter may pass, and answers as over them all.
    #[test]
    fn an_iceberg_table_is_read_without_the_files_a_filter_rules_out() {
        let (whole, all, _) = iceberg_fixture("deletes/metadata.json", None);
        let cases = [
        ("SELECT COUNT(*), SUM(id) FROM t WHERE id >= 300", 1),
        ("SELECT COUNT(*) FROM t WHERE id = 250 OR id < 110", 2),
        (
            "SELECT id FROM t WHERE id IN (101, 104, 399) ORDER BY id",
            2,
        ),
        (
            "SELECT id FROM t WHERE id > 290 ORDER BY id DESC LIMIT 3",
            2,
        ),
        (
            "SELECT COUNT(*), MAX(id) FROM (SELECT id FROM t WHERE id < 200)",
            1,
        ),
        (
            "SELECT COUNT(*), MAX(id), MIN(user_name) FROM t WHERE id > 1000",
            0,
        ),
        ("SELECT id FROM t WHERE id > 1000", 0),
        (
            "SELECT COUNT(*) FROM t WHERE id > 1000 OR country = 'GB'",
            3,
        ),
        ("SELECT COUNT(*) FROM t WHERE NOT id < 300", 1),
        ("SELECT COUNT(*) FROM t WHERE country IS NULL", 3),
        ("SELECT COUNT(*) FROM t WHERE user_name > 'user4'", 0),
        ("SELECT COUNT(*) FROM t WHERE user_name LIKE 'v%'", 0),
        ("SELECT COUNT(*) FROM t WHERE NOT user_name <= 'user4'", 0),
        (
            "SELECT COUNT(*) FROM t WHERE CASE WHEN user_name > 'user4' THEN 1 ELSE 0 END = 0",
            3,
        ),
        (
            "SELECT COUNT(*) FROM t WHERE user_name < 'user' OR id >= 300",
            1,
        ),
        ("SELECT COUNT(*) FROM t WHERE user_name LIKE 'user3%'", 3),
        // A test of a computed column says nothing, and those beside it still do.
        (
            "SELECT COUNT(*) FROM t WHERE LENGTH(user_name) = 5 AND id + 1 > 5 AND id >= 300",
            1,
        ),
        // Each reads the table more than once: a file is read if any of them may need it.
        (
            "SELECT COUNT(*) FROM t WHERE id < 200 AND id > (SELECT MIN(id) FROM t WHERE id < 120)",
            1,
        ),
        (
            "SELECT COUNT(*) FROM t WHERE id >= 300 AND user_name IN \
             (SELECT user_name FROM t WHERE id = 101)",
            2,
        ),
        (
            "SELECT COUNT(*) FROM t WHERE id >= 300 AND user_name NOT IN \
             (SELECT user_name FROM t WHERE id = 101)",
            2,
        ),
        (
            "WITH n AS (SELECT user_name, COUNT(*) AS c FROM t WHERE id < 200 GROUP BY user_name) \
             SELECT COUNT(*), SUM(c) FROM t JOIN n ON t.user_name = n.user_name WHERE id >= 300",
            2,
        ),
        (
            "SELECT COUNT(*) FROM t WHERE id >= 300 UNION ALL \
             SELECT COUNT(*) FROM t WHERE id >= 350",
            1,
        ),
        (
            "WITH n AS (SELECT user_name, COUNT(*) AS c FROM t GROUP BY user_name) \
             SELECT COUNT(*), SUM(c) FROM t JOIN n ON t.user_name = n.user_name WHERE id >= 300",
            3,
        ),
        (
            "SELECT COUNT(*) FROM t WHERE id >= 300 AND id > (SELECT AVG(id) FROM t)",
            3,
        ),
        (
            "SELECT COUNT(*) FROM t AS a JOIN t AS b ON a.id = b.id WHERE a.id >= 300",
            3,
        ),
        (
            "SELECT COUNT(*) FROM t WHERE id >= 300 UNION ALL SELECT COUNT(*) FROM t",
            3,
        ),
    ];
        for (sql, files) in cases {
            let (table, data, _) = iceberg_fixture("deletes/metadata.json", Some(sql));
            assert_eq!(data.len(), files, "{sql}");
            for nodes in [1, 3] {
                let answer = iceberg_answer(&table, &data, sql, nodes);
                assert_eq!(answer, iceberg_answer(&whole, &all, sql, nodes), "{sql}");
            }
        }
    }

    /// The files that a query may need of a table are those that any of its reads may, by its own
    /// conditions: a JOIN's sides are read by theirs, and one it pads by its ON alone.
    #[test]
    fn each_read_of_an_iceberg_table_in_a_join_says_which_files_it_needs() {
        let u = "JOIN u ON t.id = u.id";
        let cases = [
        (format!("SELECT COUNT(*) FROM t {u} WHERE t.id >= 300"), 1),
        // Which table has the column is not known here.
        (format!("SELECT COUNT(*) FROM t {u} WHERE id >= 300"), 3),
        (format!("SELECT COUNT(*) FROM t {u} WHERE u.id >= 300"), 3),
        (format!("SELECT COUNT(*) FROM t {u} AND t.id < 200"), 1),
        (format!("SELECT COUNT(*) FROM t LEFT {u} AND t.id < 200"), 3),
        (format!("SELECT COUNT(*) FROM t LEFT {u} WHERE t.id < 200"), 1),
        ("SELECT COUNT(*) FROM u LEFT JOIN t ON t.id = u.id AND t.id < 200".into(), 1),
        ("SELECT COUNT(*) FROM u LEFT JOIN t ON t.id = u.id WHERE t.id IS NULL OR t.id < 200".into(), 3),
        ("SELECT COUNT(*) FROM u LEFT JOIN t ON t.id = u.id WHERE t.id < 200".into(), 3),
        (format!("SELECT COUNT(*) FROM t FULL {u} WHERE t.id < 200"), 3),
        ("SELECT COUNT(*) FROM t AS a JOIN t AS b ON a.id = b.id WHERE a.id >= 300 AND b.id < 200".into(), 2),
        ("SELECT COUNT(*) FROM u WHERE EXISTS (SELECT 1 FROM t WHERE t.id = u.id AND t.id >= 300)".into(), 1),
        ("SELECT COUNT(*) FROM u WHERE NOT EXISTS (SELECT 1 FROM t WHERE t.id = u.id AND t.id >= 300)".into(), 1),
        ("SELECT COUNT(*) FROM u WHERE x IN (SELECT id FROM t WHERE id >= 300)".into(), 1),
        ("SELECT COUNT(*) FROM u JOIN (SELECT id FROM t WHERE id >= 300) AS n ON n.id = u.id".into(), 1),
        // Not planned: every file, and planning the job says why.
        ("SELECT nonsense(".into(), 3),
    ];
        for (sql, files) in cases {
            let (_, data, _) = iceberg_fixture("metadata.json", Some(&sql));
            assert_eq!(data.len(), files, "{sql}");
        }
    }

    /// Of a table partitioned by day and country, a manifest a day, whose files have no bounds.
    #[test]
    fn an_iceberg_table_is_read_without_the_partitions_a_filter_rules_out() {
        let (whole, all, _) = iceberg_fixture("partitioned/metadata.json", None);
        let read = IcebergTable::parse(whole.as_bytes()).unwrap();
        assert_eq!(read.partitioned, vec![vec![3]; all.len()]);
        assert_eq!(all.len(), 6);
        let cases = [
            ("country = 'DE'", 3),
            ("country > 'GB'", 0),
            ("country LIKE 'G%'", 3),
            ("at >= TIMESTAMP '2026-03-02 00:00:00'", 4),
            ("at < TIMESTAMP '2026-03-02 00:00:00' AND country <> 'x'", 2),
            ("at < TIMESTAMP '2026-03-02 00:00:01' AND country = 'GB'", 2),
            ("at > TIMESTAMP '2026-04-01 00:00:00'", 0),
            ("id < 100", 6),
            (
                "(at < TIMESTAMP '2026-03-02 00:00:00' AND country = 'GB') OR country = 'FR'",
                1,
            ),
        ];
        for (filter, files) in cases {
            let sql = format!("SELECT COUNT(*), SUM(id), MIN(country) FROM t WHERE {filter}");
            let (table, data, _) = iceberg_fixture("partitioned/metadata.json", Some(&sql));
            assert_eq!(data.len(), files, "{sql}");
            for nodes in [1, 3] {
                let answer = iceberg_answer(&table, &data, &sql, nodes);
                assert_eq!(answer, iceberg_answer(&whole, &all, &sql, nodes), "{sql}");
            }
        }
    }

    /// A table without data files has its columns and no rows, and the tables its steps write are
    /// the host's first sources.
    #[test]
    fn an_iceberg_table_without_files_answers() {
        let schema = r#"{"schema": {"fields": [
        {"id": 1, "name": "id", "type": "long", "required": true},
        {"id": 2, "name": "name", "type": "string", "required": false}
    ]}, "files": 0}"#;
        let rows = |sql: &str| iceberg_answer(schema, &[], sql, 3);
        let none = serde_json::json!([]);
        assert_eq!(
            rows("SELECT COUNT(*), SUM(id), MAX(name) FROM t"),
            serde_json::json!([[0, null, null]])
        );
        assert_eq!(rows("SELECT * FROM t ORDER BY id LIMIT 5"), none);
        assert_eq!(rows("SELECT name, COUNT(*) FROM t GROUP BY name"), none);
        assert_eq!(
            rows(
                "SELECT COUNT(*), MAX(c) FROM \
             (SELECT name, COUNT(*) AS c FROM t GROUP BY name) WHERE c > 1"
            ),
            serde_json::json!([[0, null]])
        );
        assert_eq!(
            rows(
                "WITH n AS (SELECT name, COUNT(*) AS c FROM t GROUP BY name) \
             SELECT t.id, n.c FROM t JOIN n ON t.name = n.name"
            ),
            none
        );
    }
}

#[cfg(not(feature = "iceberg"))]
#[test]
fn an_iceberg_table_is_refused_without_its_feature() {
    let body = r#"{"sources": {"t": {"iceberg": {"catalog": "c", "namespace": "db", "table": "t"}}}, "sql": "SELECT COUNT(*) FROM t", "output": {"format": "json"}}"#;
    let append = r#"{"sources": {"t": {"bucket": "output", "key": "t.parquet"}}, "output": {"format": "iceberg", "iceberg": {"catalog": "c", "namespace": "db", "table": "t"}, "mode": "append"}}"#;
    for body in [body, append] {
        let refused = job_sources(body).unwrap_err();
        assert_eq!(refused.class(), ErrorClass::Refused);
        assert!(refused.to_string().contains("iceberg feature"));
    }
}
