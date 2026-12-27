//! A single-file Parquet export holds no more than its tasks' floors, however many rows its
//! row groups may have: its sink writes the rows it holds out as a row group once they pass a
//! budget, as a partitioned sink does, and the floors count that budget. This binary counts
//! every allocation itself, so it holds this one test: another running beside it would count
//! too.

#[path = "../common/counting.rs"]
mod counting;
#[path = "../common/jobs.rs"]
mod jobs;

use std::num::NonZeroU32;

use jobs::footer;
use wcol::export::{parquet_job, run_export, Options, Progress, Target, Unfinished};
use wcol::native_job::{plan, NativeTable, Runner};
use wcol_data::catalog::Logical;
use wcol_data::catalog::PhysicalType;
use wcol_data::error::WcolResult;
use wcol_data::{DictEntries, OwnedColumn, OwnedWcolBatch};
use wcol_host::run_native::{check_budget, run_native, Order, Source};
use wcol_parquet::{ParquetEncode, ParquetEncodeConfig, ParquetSinkColumn};
use wcol_plan::plan::job::PlannerHints;
use wcol_plan::plan::job_plan::{JobPlan, ParquetGraph, PlanRequest, Stage};
use wcol_plan::plan::TableFile;

/// Columns of the wide table: ClickBench's hits has 105.
const COLUMNS: usize = 105;
/// Rows of the wide table: past a row group of the default 65,536.
const ROWS: usize = 70_000;

/// A Parquet file of `COLUMNS` columns and `ROWS` rows, `group_rows` to a row group: BIGINTs, the
/// same `distinct` over and over, or the same thousand texts, which reach a sink as dictionary
/// ids.
fn wide_file(logical: Logical, distinct: usize, group_rows: usize) -> Vec<u8> {
    let texts = logical == Logical::String;
    let columns = (0..COLUMNS)
        .map(|column| ParquetSinkColumn {
            name: format!("c{column}"),
            optional: false,
            physical: if texts {
                PhysicalType::ByteArray
            } else {
                PhysicalType::Int64
            },
            type_length: 0,
            logical,
            field_id: None,
        })
        .collect();
    let config = ParquetEncodeConfig {
        max_row_group_rows: group_rows,
        held_bytes: usize::MAX,
        max_row_groups: 64,
        ..ParquetEncodeConfig::default()
    };
    let entries: Vec<_> = (0..1000).map(|n| format!("text {n}")).collect();
    let entries: Vec<_> = entries.iter().map(|text| text.as_bytes()).collect();
    let dictionary = DictEntries::byte_arrays(&entries);
    let mut encode = ParquetEncode::open_typed(columns, config).unwrap();
    let mut file = Vec::new();
    for start in (0..ROWS).step_by(8192) {
        let rows = (ROWS - start).min(8192);
        let mut columns = Vec::new();
        for column in 0..COLUMNS {
            let numbers = (start..start + rows).map(|row| row * COLUMNS + column);
            let valid = vec![1; rows];
            if texts {
                let ids = numbers.map(|number| (number % 1000) as u32).collect();
                columns.push(OwnedColumn::dict_id(
                    column as u32,
                    ids,
                    valid,
                    dictionary.clone(),
                ));
            } else {
                let values = numbers.map(|number| (number % distinct) as i64).collect();
                columns.push(OwnedColumn::i64(column as u32, values, valid));
            }
        }
        let batch = OwnedWcolBatch::of_columns(columns).unwrap();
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
    let (run, peak) = counting::peak_of(|| {
        run_native(
            exec,
            &[Source::Memory(file)],
            Order::Tiers,
            u64::MAX,
            |_| std::io::sink(),
        )
        .unwrap()
    });
    drop(run);
    (peak, floors)
}

/// Each task that writes the file holds what its floor counts: a scan that writes its own
/// rows, and a root that writes the rows a LIMIT keeps, in scan batches of the tests' rows and
/// the native binaries'. Row groups are the default 65,536 rows, which at 105 columns would
/// hold about 60 MiB of cells.
fn a_wide_single_file_export_stays_within_its_floors() {
    let plain = wide_file(Logical::None, usize::MAX, 8192);
    // Plain values that the sink builds dictionaries of: few entries, and many.
    let few = wide_file(Logical::None, 1000, 8192);
    let many = wide_file(Logical::None, 1_000_003, 8192);
    let coded = wide_file(Logical::String, 1000, ROWS);
    // (the file, rows a batch, the query, the memory it is planned for: 0 for any)
    let whole = "SELECT * FROM t";
    let limited = "SELECT * FROM t LIMIT 69000";
    for (file, batch_rows, sql, memory) in [
        (&plain, 1024, whole, 0),
        (&plain, 1024, whole, 64 << 20),
        (&plain, 1024, limited, 0),
        (&plain, 32_768, whole, 0),
        (&plain, 32_768, limited, 0),
        (&few, 1024, whole, 0),
        (&few, 1024, whole, 64 << 20),
        (&few, 32_768, whole, 0),
        (&few, 1024, limited, 0),
        (&many, 1024, whole, 0),
        (&coded, 1024, whole, 0),
        (&coded, 1024, whole, 64 << 20),
        (&coded, 1024, limited, 0),
    ] {
        let body = format!(
            r#"{{"host":"native","memoryBytes":{memory},"sources":{{"t":{{"key":"http://x/t.parquet"}}}},"sql":{sql:?},"output":{{"format":"parquet","bucket":"output","prefix":"out/"}}}}"#
        );
        let plan = jobs::plan(&body, &[file], 1, batch_rows).unwrap();
        let JobPlan::Parquet(Stage::Last, ParquetGraph { exec, .. }) = plan else {
            panic!("{sql}: not a parquet plan");
        };
        let (peak, floors) = peak_and_floors(&exec, file);
        let name = format!("{sql} in batches of {batch_rows}, planned for {memory}");
        assert!(
            peak as u64 <= floors,
            "{name}: {peak} bytes past floors of {floors}"
        );
    }
}

/// What an export of `file` in row groups of `rows` by at most `scans` scans holds at its most
/// while its tasks write, and in all.
fn exported(file: &[u8], rows: u32, scans: u32) -> WcolResult<(usize, usize)> {
    let path = std::env::temp_dir().join(format!("wcol-end-{}.parquet", std::process::id()));
    let target = Target::File(path.clone());
    let options = Options {
        target_row_group_rows: NonZeroU32::new(rows),
        ..Options::default()
    };
    let hints = PlannerHints::native(None);
    let tables = [NativeTable::one("t")];
    let request = PlanRequest {
        max_nodes: scans,
        batch_rows: 1024,
        job: parquet_job(&tables, "SELECT * FROM t", &target, &options, hints),
        files: vec![TableFile::Parquet(footer(file))],
        iceberg: Vec::new(),
        append: None,
        statistics: Vec::new(),
        min_bytes_per_node: None,
        hash_reducers: None,
    };
    let job = plan(&request)?;
    let JobPlan::Parquet(Stage::Last, ParquetGraph { exec, .. }) = &job else {
        panic!("not a parquet plan");
    };
    let (writing, _) = peak_and_floors(exec, file);
    let to = Unfinished::begin(target, &Progress::default())?;
    let sources = [Source::Memory(file)];
    let on = Runner::new(&sources, Order::Tiers.into());
    let (run, all) = counting::peak_of(|| run_export(&on, &request, &job, to));
    let written = run?.written;
    std::fs::remove_file(path).unwrap();
    assert_eq!(written.rows, ROWS as u64);
    Ok((writing, all))
}

/// A file of many columns and tiny row groups has a long footer, whose plan takes several times
/// its bytes. The end of an export, which counts the rows and joins what its scans wrote, holds no
/// more than the writing did.
fn the_end_of_an_export_holds_no_more_than_its_writing() {
    const TINY: u32 = 32;
    // Past what the counting itself and the names of the files take.
    const BESIDES: usize = 64 << 10;
    let file = wide_file(Logical::None, usize::MAX, 8192);
    for scans in [1, 3] {
        let (writing, all) = exported(&file, TINY, scans).unwrap();
        assert!(
            all <= writing + BESIDES,
            "{all} bytes in all, {writing} writing"
        );
    }
}

/// One test: the heap counted is the whole process's.
#[test]
fn an_export_holds_what_its_budget_counts() {
    a_wide_single_file_export_stays_within_its_floors();
    the_end_of_an_export_holds_no_more_than_its_writing();
}
