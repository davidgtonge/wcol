//! A query's rows as Parquet files on disk (`wcol::export`), and the `wcol` command's `--output`.
//! Each kind of export is read back by WCOL and has DuckDB's rows, on every executor.

#[path = "../common/duckdb.rs"]
mod duckdb;
#[path = "../common/jobs.rs"]
mod jobs;

#[path = "native_export/command.rs"]
mod command;
#[path = "native_export/rows.rs"]
mod rows;
#[path = "native_export/types.rs"]
mod types;
#[path = "native_export/unfinished.rs"]
mod unfinished;

use std::fs::{self, File};
use std::io::{Read, Write};
use std::num::{NonZeroU32, NonZeroU64};
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::mpsc::sync_channel;
use std::thread;
use std::time::Duration;

use duckdb::duckdb_answers;
use jobs::{
    fixture_path, hits_subset_path, json_rows, same_answer, staged_answer, staged_tables_answer,
    table_answer, thread_counts, FileRun,
};
use wcol::export::{
    self, parquet_job, run_export, Exported, Progress, Target, Unfinished, Written,
};
use wcol::native_job::{footer, plan, table_file, NativeTable, Runner};
use wcol_data::catalog::{Logical, PhysicalType, TimeUnit};
use wcol_data::error::{ErrorClass, WcolError, WcolResult};
use wcol_host::run_native::{Executor, Order, Source, Threads};
use wcol_parquet::footer::Leaf;
use wcol_parquet::footer_plan::Chunk;
use wcol_parquet::Plan;
use wcol_plan::plan::job::PlannerHints;
use wcol_plan::plan::job_plan::{JobPlan, ParquetGraph, PlanRequest, Stage};
use wcol_plan::plan::TableFile;

const RANGES: &str = "ranges/duckdb_ranges.parquet";
const NULLS: &str = "duckdb_nulls.parquet";
const TEXT: &str = "text/duckdb_text.parquet";
const TYPES: &str = "types/duckdb_types.parquet";
const BUDGET: u64 = 1 << 30;

/// A new folder of the system's temporary directory, removed with all it holds when dropped.
struct Folder(PathBuf);

impl Folder {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!("wcol-export-{}-{name}", std::process::id()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn join(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }

    /// The names in it, hidden ones among them.
    fn names(&self) -> Vec<String> {
        names(&self.0)
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn names(folder: &Path) -> Vec<String> {
    let entries = fs::read_dir(folder).unwrap();
    let mut names: Vec<String> = entries
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

/// The Parquet files of the export at `path`, in the order of their names.
fn files(path: &Path) -> Vec<PathBuf> {
    if path.is_file() {
        return vec![path.to_path_buf()];
    }
    let entries = names(path).into_iter().map(|name| path.join(name));
    entries.flat_map(|entry| files(&entry)).collect()
}

/// The folder `path`, of files split by the values of `column`.
fn split_by(column: &str, path: PathBuf) -> Target {
    let mut folder = export::Folder::new(path);
    folder.partition_by = vec![column.into()];
    Target::Folder(folder)
}

/// The folder `path`, of a file for each scan.
fn to_folder(path: PathBuf) -> Target {
    Target::Folder(export::Folder::new(path))
}

/// The request to export `sql` over the file `source`, as table `t`, by at most three scans.
fn export_request(
    source: &Path,
    file: &File,
    sql: &str,
    target: &Target,
    row_group_rows: Option<NonZeroU32>,
    budget: u64,
) -> WcolResult<PlanRequest> {
    let hints = PlannerHints::native(Some(budget));
    let job = parquet_job(&[NativeTable::one("t")], sql, target, row_group_rows, hints);
    Ok(PlanRequest {
        max_nodes: 3,
        batch_rows: 1024,
        job,
        files: vec![table_file(source, file)?],
        iceberg: Vec::new(),
        append: None,
        statistics: Vec::new(),
        min_bytes_per_node: None,
        hash_reducers: None,
    })
}

/// Export `sql` over the file `source` ([`export_request`]).
fn export(
    source: &Path,
    sql: &str,
    target: Target,
    row_group_rows: Option<NonZeroU32>,
    executor: Executor,
    budget: u64,
) -> WcolResult<Exported> {
    let file = File::open(source).unwrap();
    let request = export_request(source, &file, sql, &target, row_group_rows, budget)?;
    let job = plan(&request)?;
    let to = Unfinished::begin(target, &Progress::default())?;
    let sources = [Source::File(&file)];
    let on = Runner {
        memory: budget,
        ..Runner::new(&sources, executor)
    };
    run_export(&on, &request, &job, to)
}

/// The rows of `sql` over the export at `path`, one file after another, as JSON arrays.
fn read_back(path: &Path, sql: &str) -> Vec<String> {
    let run = FileRun {
        table: "t",
        types: &[],
        batch_rows: 1024,
        nodes: 1,
        executor: Executor::Single(Order::Tiers),
        budget: Some(BUDGET),
        hash_reducers: None,
    };
    let rows = |file: &PathBuf| json_rows(&staged_answer(file, sql, &run).unwrap(), false);
    files(path).iter().flat_map(rows).collect()
}

fn executors() -> impl Iterator<Item = Executor> {
    std::iter::once(Executor::Single(Order::Tiers)).chain(thread_counts().map(Executor::from))
}

fn threads() -> Executor {
    Executor::Threads(Threads::new(4))
}
