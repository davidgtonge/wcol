//! Jobs over fixture files, planned for the native host.

use std::path::PathBuf;
use std::sync::Arc;

use wcol_data::error::WcolResult;
use wcol_exec::program::result_columns::ResultColumn;
use wcol_exec::tasks::scan::program::ScanProgram;
use wcol_parquet::{plan_footer, Plan};
use wcol_plan::plan::job_plan::{
    job_sources, plan_next, JobPlan, ParquetGraph, PlanRequest, Stage,
};
use wcol_plan::plan::output_plan::OutputDestination;
use wcol_plan::plan::{ExecutionGraph, ExecutionPlan, ExecutionTask, TableFile, TaskProgram};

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

pub fn footer(file: &[u8]) -> Arc<Plan> {
    Arc::new(plan_footer(footer_bytes(file), file.len() as u64).unwrap())
}

/// `body` planned for the native host, whose edges between slots move between threads.
pub fn for_native(body: &str) -> String {
    let mut job: serde_json::Value = serde_json::from_str(body).expect("a JSON job body");
    job["host"] = "native".into();
    job.to_string()
}

/// `body`'s request over `files` for the native host, one file per source, on at most `nodes`
/// scans of `batch_rows` rows.
pub fn request(
    body: &str,
    files: &[&[u8]],
    nodes: u32,
    batch_rows: u32,
) -> WcolResult<PlanRequest> {
    let (job, sources) = job_sources(&for_native(body))?;
    assert_eq!(sources.len(), files.len());
    let files = files.iter().map(|file| TableFile::Parquet(footer(file)));
    Ok(PlanRequest {
        max_nodes: nodes,
        batch_rows,
        job,
        files: files.collect(),
        iceberg: Vec::new(),
        append: None,
        min_bytes_per_node: None,
        hash_reducers: None,
    })
}

/// The first graph of `body`'s [`request`].
pub fn plan(body: &str, files: &[&[u8]], nodes: u32, batch_rows: u32) -> WcolResult<JobPlan> {
    plan_next(&request(body, files, nodes, batch_rows)?, &[])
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

/// The JSON job body for `sql` over table `t`, its answer at most `row_cap` rows. Past the cap,
/// an answer without ORDER BY may print any of its rows.
pub fn capped_json_body(sql: &str, row_cap: u32) -> String {
    format!(
        r#"{{"sources":{{"t":{{"key":"http://x/t.parquet"}}}},"sql":{sql:?},"output":{{"format":"json","rowCap":{row_cap}}}}}"#
    )
}

/// The JSON job for `sql` over `file` (table `t`), with `hints` (`,"name":value...`).
pub fn json_job(file: &[u8], sql: &str, nodes: u32, hints: &str) -> JobPlan {
    job(&json_body(sql, hints), &[file], nodes)
}

pub const NULLS: &str = "duckdb_nulls.parquet";

pub fn fixture() -> Vec<u8> {
    std::fs::read(fixture_path(NULLS)).unwrap()
}

/// `exec`'s scan tasks, each with its program.
pub fn scan_tasks(exec: &ExecutionPlan) -> Vec<(&ExecutionTask, &ScanProgram)> {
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

pub fn is_reducer(task: &ExecutionTask) -> bool {
    matches!(task.program, TaskProgram::Reducer(_))
}

/// How many of `exec`'s tasks run a scan program.
pub fn scan_programs_in(exec: &ExecutionPlan) -> usize {
    scan_tasks(exec).len()
}

/// Where the exports of these tests ask to go.
pub fn under_out() -> OutputDestination {
    OutputDestination::Prefix {
        bucket: "output".into(),
        prefix: "out/".into(),
    }
}

/// An export's graph, with `output` (`,"name":value...`) added to its output and `hints` to
/// its body, planned with the host's `min_bytes_per_node`.
pub fn export_plan(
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

/// Exchange keys of the one hash exchange in `sql`'s plan on the 500k hits subset.
pub const FULL_HITS_FOOTER: &str =
    "needs data/hits.footer.bin, the footer of the full ClickBench hits.parquet (gitignored); \
     the 500k sample plans these queries differently";

/// The full hits footer: these planner decisions depend on its row groups and statistics.
pub fn full_hits_footer() -> wcol_parquet::Plan {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../data/hits.footer.bin");
    let bytes = std::fs::read(&path).expect(FULL_HITS_FOOTER);
    // The file's size is not in a cached footer: its chunks are taken to lie in the file.
    plan_footer(&bytes, u64::MAX).unwrap()
}

/// A step's root frames of ten rows, one in each of ten row groups spread over the full hits
/// file ([`picks`]).
pub fn ten_picks(columns: &[ResultColumn]) -> Vec<u8> {
    picks(columns, |index| index * 20)
}

/// Ten picked rows, the `index`th in row group `row_group(index)`: each of `columns`, the
/// step's, holds the rows' ids. A late read's pick prints them alone; a fingerprint query's
/// groups print their counts before them, which no two share here.
pub fn picks(columns: &[ResultColumn], row_group: impl Fn(u32) -> u32) -> Vec<u8> {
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
