//! A single-file Parquet export holds no more than its tasks' floors, however many rows its
//! row groups may have: its sink writes the rows it holds out as a row group once they pass a
//! budget, as a partitioned sink does, and the floors count that budget. This binary counts
//! every allocation itself, so it holds this one test: another running beside it would count
//! too.

#[path = "../common/jobs.rs"]
mod jobs;

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering};

use jobs::footer;
use wcol::run_native::{check_budget, run_native, Order, Source};
use wcol_data::OwnedWcolBatch;
use wcol_parquet::{ParquetEncode, ParquetEncodeConfig, ParquetSinkColumn};
use wcol_plan::plan::job_plan::{job_sources, plan_job, JobPlan};

/// The system allocator, counting the bytes live and the most live since `PEAK` was reset.
struct Counting;

static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

fn grew(bytes: usize) {
    let live = LIVE.fetch_add(bytes, Ordering::Relaxed) + bytes;
    PEAK.fetch_max(live, Ordering::Relaxed);
}

// SAFETY: every call goes to `System` as asked; the counters only observe it.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc(layout) };
        if !ptr.is_null() {
            grew(layout.size());
        }
        ptr
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let ptr = unsafe { System.alloc_zeroed(layout) };
        if !ptr.is_null() {
            grew(layout.size());
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) };
        LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        let moved = unsafe { System.realloc(ptr, layout, size) };
        if !moved.is_null() {
            LIVE.fetch_sub(layout.size(), Ordering::Relaxed);
            grew(size);
        }
        moved
    }
}

#[global_allocator]
static ALLOCATOR: Counting = Counting;

/// Columns of the wide table: ClickBench's hits has 105.
const COLUMNS: usize = 105;
/// Rows of the wide table: past a row group of the default 65,536.
const ROWS: usize = 70_000;

/// A Parquet file of `COLUMNS` BIGINT columns and `ROWS` rows, every value distinct.
fn wide_file() -> Vec<u8> {
    let columns = (0..COLUMNS)
        .map(|column| ParquetSinkColumn {
            name: format!("c{column}"),
            optional: false,
            physical: 2,
            type_length: 0,
            date: false,
        })
        .collect();
    let config = ParquetEncodeConfig {
        max_row_group_rows: 8192,
        max_row_groups: 64,
    };
    let mut encode = ParquetEncode::open_typed(columns, config).unwrap();
    let mut file = Vec::new();
    for start in (0..ROWS).step_by(8192) {
        let rows = (ROWS - start).min(8192);
        let mut batch = OwnedWcolBatch::empty();
        for column in 0..COLUMNS {
            let values = (start..start + rows)
                .map(|row| (row * COLUMNS + column) as i64)
                .collect();
            batch.push_i64_column(column as u32, values, vec![1; rows]);
        }
        batch.set_row_count(rows).unwrap();
        encode.push_rows(&batch).unwrap();
        encode.take_output(&mut file);
    }
    encode.finish_file().unwrap();
    encode.take_output(&mut file);
    file
}

/// The heap a run of `exec` over `file` takes past what was live before it, at its most, and
/// the floors the host reserves for it.
fn peak_and_floors(exec: &wcol_plan::plan::ExecutionPlan, file: &[u8]) -> (usize, u64) {
    let floors = check_budget(exec, Order::Tiers, u64::MAX).unwrap();
    let before = LIVE.load(Ordering::Relaxed);
    PEAK.store(before, Ordering::Relaxed);
    let run = run_native(
        exec,
        &[Source::Memory(file)],
        Order::Tiers,
        u64::MAX,
        |_| std::io::sink(),
    )
    .unwrap();
    let peak = PEAK.load(Ordering::Relaxed) - before;
    drop(run);
    (peak, floors)
}

/// Each task that writes the file holds what its floor counts: a scan that writes its own
/// rows, and a root that writes the rows a LIMIT keeps, in scan batches of the tests' rows and
/// the native binaries'. Row groups are the default 65,536 rows, which at 105 columns would
/// hold about 60 MiB of cells.
#[test]
fn a_wide_single_file_export_stays_within_its_floors() {
    let file = wide_file();
    for batch_rows in [1024, 32_768] {
        for sql in ["SELECT * FROM t", "SELECT * FROM t LIMIT 69000"] {
            let body = format!(
                r#"{{"host":"native","sources":{{"t":{{"key":"http://x/t.parquet"}}}},"sql":{sql:?},"output":{{"format":"parquet","bucket":"output","prefix":"out/"}}}}"#
            );
            let (request, _) = job_sources(&body).unwrap();
            let footers = [footer(&file)];
            let plan = plan_job(&request, &footers, 1, batch_rows, None, None, &body).unwrap();
            let JobPlan::Parquet { exec, .. } = plan else {
                panic!("{sql}: not a parquet plan");
            };
            let (peak, floors) = peak_and_floors(&exec, &file);
            let name = format!("{sql} in batches of {batch_rows}");
            assert!(
                peak as u64 <= floors,
                "{name}: {peak} bytes past floors of {floors}"
            );
        }
    }
}
