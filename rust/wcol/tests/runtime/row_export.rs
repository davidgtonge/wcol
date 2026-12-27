//! Ordered row exports of files WCOL wrote. Export jobs plan through `plan_job` and run on the
//! host (`tests/large-parquet-export.test.ts` writes one end to end); this checks the planning
//! that depends on our own footers.

#[path = "../common/temp.rs"]
mod temp;

use std::io::Write;
use wcol_exec::tasks::finalise::coordinator::ExportFormat;

use temp::TempPath;
use wcol_data::catalog::{Logical, PhysicalType};
use wcol_data::error::WcolResult;
use wcol_data::{OwnedColumn, OwnedWcolBatch};
use wcol_parquet::{open_plan, ParquetEncode, ParquetEncodeConfig, ParquetSinkColumn};
use wcol_plan::plan::{plan_query_graph, PhysicalPlannerConfig, ScanPlan, Shape, WcolPhysicalPlan};

fn encode_file(enc: &mut ParquetEncode, batches: Vec<OwnedWcolBatch>) -> WcolResult<Vec<u8>> {
    let mut file = Vec::new();
    for batch in &batches {
        enc.push_rows(batch)?;
        enc.take_output(&mut file);
    }
    enc.finish_file()?;
    enc.take_output(&mut file);
    Ok(file)
}

fn source_bytes() -> Vec<u8> {
    let batch =
        OwnedWcolBatch::of_columns(vec![OwnedColumn::i64(0, (0..40).collect(), vec![1; 40])])
            .unwrap();
    let mut enc = ParquetEncode::open_typed(
        vec![ParquetSinkColumn {
            name: "a".into(),
            optional: false,
            physical: PhysicalType::Int64,
            type_length: 0,
            logical: Logical::None,
            field_id: None,
        }],
        ParquetEncodeConfig {
            max_row_group_rows: 10,
            max_row_groups: 8,
            ..ParquetEncodeConfig::default()
        },
    )
    .unwrap();
    encode_file(&mut enc, vec![batch]).unwrap()
}

fn write_temp(name: &str, bytes: &[u8]) -> TempPath {
    let path = TempPath::new(&format!("export-{name}.parquet"));
    let mut file = std::fs::File::create(&path).unwrap();
    file.write_all(bytes).unwrap();
    path
}

/// Files WCOL writes carry footer min/max, so an ordered export over two nodes plans a
/// range-partitioned sort; the sampler used to refuse with "no usable statistics".
#[test]
fn ordered_export_on_two_nodes_range_partitions_our_own_file() {
    let source = write_temp("src-range", &source_bytes());
    let (_, footer) = open_plan(&source).unwrap();
    let config = PhysicalPlannerConfig {
        sink: wcol_plan::plan::Sink::Parquet(ExportFormat::plain(8)),
        ..PhysicalPlannerConfig::default()
    };
    let (_, physical) = plan_query_graph(
        "SELECT a FROM t ORDER BY a DESC",
        "rows.parquet",
        &footer,
        2,
        8,
        &config,
    )
    .unwrap();
    let WcolPhysicalPlan::Scans(ScanPlan {
        shape: Shape::RangeSort { splits, .. },
        ..
    }) = &physical
    else {
        panic!("no range exchange planned: {physical:?}");
    };
    assert!(!splits.is_empty());
}
