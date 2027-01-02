//! `POST /jobs` plans run natively: json, parquet export (per-node parts, a root-written file,
//! an aggregate), and the finaliser's concat. Exported files are read back by a job over them.
//! Answers are DuckDB's on the same file.

#[path = "../common/claims.rs"]
mod claims;
#[path = "../common/duckdb.rs"]
mod duckdb;
#[path = "../common/jobs.rs"]
mod jobs;
#[path = "../common/snappy.rs"]
mod snappy;
#[cfg(not(feature = "vortex"))]
#[path = "../common/temp.rs"]
mod temp;

#[path = "job_plan/answers.rs"]
mod answers;
#[path = "job_plan/edges.rs"]
mod edges;
#[path = "job_plan/exports.rs"]
mod exports;
#[path = "job_plan/failures.rs"]
mod failures;
#[path = "job_plan/files.rs"]
mod files;
#[cfg(feature = "iceberg")]
#[path = "job_plan/iceberg.rs"]
mod iceberg;
#[path = "job_plan/late_rows.rs"]
mod late_rows;
#[path = "job_plan/memory.rs"]
mod memory;
#[path = "job_plan/steps.rs"]
mod steps;

use std::path::PathBuf;
use std::sync::Arc;

use duckdb::duckdb_answers;
use jobs::{
    any_rows_at_limit, capped_json_body, executors, export_plan, fixture, fixture_path, footer,
    footer_bytes, for_native, full_hits_footer, hits_subset_path, is_reducer, job, json_body,
    json_job, json_rows, native, native_answer, native_orders, picks, plan, query, request,
    same_answer, scan_programs_in, scan_tasks, table_answer, ten_picks, thread_counts, under_out,
    FileRun, BATCH_ROWS, NULLS,
};
#[cfg(not(feature = "vortex"))]
use temp::TempPath;
use wcol::native_job::{run_job, run_job_within, Runner};
use wcol_data::error::{ErrorClass, TooLarge, WcolError};
use wcol_exec::program::result_columns::ResultColumn;
use wcol_exec::stream_pool::{
    PoolPorts, ReadAt, StreamPoolSession, STEP_FAILED, STEP_FINISHED, STEP_PROGRESS,
};
use wcol_exec::tasks::finalise::coordinator::CoordinatorStep;
use wcol_exec::tasks::finalise::json::rows_json;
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
use wcol_plan::plan::{
    concat_program_from_footers, ExecutionGraph, ExecutionPlan, ExecutionTask, RootOutputKind,
    TableFile, TaskProgram,
};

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
    let ExecutionPlan::Graph(graph) = exec else {
        panic!("expected a graph");
    };
    graph.root_output().unwrap()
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
        statistics: Vec::new(),
        min_bytes_per_node: None,
        hash_reducers: None,
    }
}

/// How many of `exec`'s scan tasks combine.
fn combines_in(exec: &ExecutionPlan) -> usize {
    use wcol_exec::tasks::scan::program::ScanOutput;
    scan_tasks(exec)
        .iter()
        .filter(|(_, scan)| matches!(scan.output, ScanOutput::Combine(_)))
        .count()
}

/// `groups` row groups of `rows` rows, each holding every key: `d` cycles through 4 values and
/// `p` through 7, so that the plan has a scan for each group.
fn many_groups_fixture(groups: usize, rows: usize) -> Vec<u8> {
    use compact_parquet_thrift::encode::{Column, ColumnValues};
    let cycle = |n: i64| (0..rows as i64).map(|i| i % n).collect::<Vec<_>>();
    let (d, p) = (cycle(4), cycle(7));
    let column = |name, values| Column {
        name,
        rows,
        codec: snappy::CODEC,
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
    let stats = vec![Stats::Written; groups];
    groups_fixture(&vec![columns; groups], page_bytes, &stats)
}

/// Whether a row group's chunks have statistics in the footer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stats {
    Written,
    Absent,
}

/// A file of row groups, each of its columns, whose pages are at most `page_bytes`, with the
/// `stats` of each row group.
fn groups_fixture(
    groups: &[&[compact_parquet_thrift::encode::Column<'_>]],
    page_bytes: usize,
    stats: &[Stats],
) -> Vec<u8> {
    use compact_parquet_thrift::encode::{
        scratch_len, write_footer, write_magic, write_row_group, ChunkPlace, ChunkStats,
        RowGroupFooter,
    };
    let leaves = groups[0];
    let most_rows = groups.iter().map(|columns| columns[0].rows).max().unwrap();
    let mut file = vec![0u8; groups.len() * leaves.len() * 2 * page_bytes + (1 << 20)];
    let mut scratch = vec![0u8; scratch_len(most_rows, page_bytes).unwrap()];
    let mut places = vec![vec![ChunkPlace::default(); leaves.len()]; groups.len()];
    let mut at = write_magic(&mut file).unwrap();
    for ((group, &columns), stats) in places.iter_mut().zip(groups).zip(stats) {
        let n = write_row_group(
            &mut file[at..],
            columns[0].rows as i64,
            columns,
            group,
            &mut scratch,
        )
        .unwrap();
        // Row groups place their chunks from their own start; the footer wants the file's.
        for place in group.iter_mut() {
            place.offset += at as u64;
            place.data_page_offset += at as u64;
            place.dictionary_page_offset = place.dictionary_page_offset.map(|o| o + at as u64);
            if *stats == Stats::Absent {
                place.stats = ChunkStats::default();
            }
        }
        at += n;
    }
    let footers: Vec<RowGroupFooter<'_>> = places
        .iter()
        .zip(groups)
        .map(|(places, columns)| RowGroupFooter {
            num_rows: columns[0].rows as i64,
            columns,
            places,
        })
        .collect();
    at += write_footer(&mut file[at..], leaves, &footers).unwrap();
    file.truncate(at);
    file
}

/// One row group of `rows` distinct `i64`s in column `v`, shuffled: big enough that edges
/// carry more than a slot and spill runs take more than one read.
fn big_fixture(rows: usize) -> Vec<u8> {
    use compact_parquet_thrift::encode::{
        scratch_len, write_file, ChunkPlace, Column, ColumnValues,
    };
    let values: Vec<i64> = (0..rows as i64)
        .map(|i| (i * 7_919) % rows as i64)
        .collect();
    let column = Column {
        name: "v",
        rows,
        codec: snappy::CODEC,
        present: None,
        values: ColumnValues::I64(&values),
    };
    let mut places = [ChunkPlace::default()];
    let mut scratch = vec![0u8; scratch_len(rows, rows * 8).unwrap()];
    let mut file = vec![0u8; rows * 16 + (1 << 20)];
    let n = write_file(
        &mut file,
        rows as i64,
        std::slice::from_ref(&column),
        &mut places,
        &mut scratch,
    )
    .unwrap();
    file.truncate(n);
    file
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

/// It is known by its first bytes, whatever its name.
#[cfg(not(feature = "vortex"))]
#[test]
fn a_vortex_file_is_refused_without_its_feature() {
    let run = jobs::FileRun {
        table: "t",
        types: &[],
        batch_rows: 8192,
        nodes: 1,
        executor: Order::Tiers.into(),
        budget: None,
        hash_reducers: None,
    };
    let fixtures = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../wcol-vortex/tests/fixtures");
    let named = |fixture: &str, name: &str| {
        let path = TempPath::new(name);
        std::fs::copy(fixtures.join(fixture), &path).unwrap();
        jobs::table_answer(&path, "SELECT COUNT(*) FROM t", &run)
    };
    for name in ["refused.vortex", "refused.parquet"] {
        let refused = named("small.vortex", name).unwrap_err();
        assert_eq!(refused.class(), ErrorClass::Refused);
        let why = "a Vortex file, which this build does not read: its feature `vortex` is off";
        assert!(refused.to_string().ends_with(why), "{refused}");
    }
    let answer = named("small.parquet", "read.vortex").unwrap();
    assert!(answer.ends_with(r#""rows":[[1100]]}"#), "{answer}");
}
