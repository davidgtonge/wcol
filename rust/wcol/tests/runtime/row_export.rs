//! Ordered row exports of files WCOL wrote. Export jobs plan through `plan_job` and run on the
//! host (`tests/large-parquet-export.test.ts` writes one end to end); this checks the planning
//! that depends on our own footers.

use std::io::Write;
use std::path::PathBuf;

use wcol_data::OwnedWcolBatch;
use wcol_parquet::{open_plan, ParquetEncode, ParquetEncodeConfig, ParquetSinkColumn};
use wcol_plan::plan::{plan_query_graph, OpKind, PhysicalPlannerConfig};

fn encode_file(enc: &mut ParquetEncode, batches: Vec<OwnedWcolBatch>) -> Result<Vec<u8>, String> {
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
    let mut batch = OwnedWcolBatch::empty();
    batch.push_i64_column(0, (0..40).collect(), vec![1; 40]);
    batch.set_row_count(40).unwrap();
    let mut enc = ParquetEncode::open_typed(
        vec![ParquetSinkColumn {
            name: "a".into(),
            optional: false,
            physical: 2,
            type_length: 0,
            date: false,
        }],
        ParquetEncodeConfig {
            max_row_group_rows: 10,
            max_row_groups: 8,
        },
    )
    .unwrap();
    encode_file(&mut enc, vec![batch]).unwrap()
}

fn write_temp(name: &str, bytes: &[u8]) -> PathBuf {
    let path = std::env::temp_dir().join(format!(
        "wcol-export-{}-{}-{name}.parquet",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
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
        parquet_row_group_rows: Some(8),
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
    let partitions = physical.operators.iter().find_map(|op| match &op.kind {
        OpKind::RangeExchange {
            partitions, splits, ..
        } => Some((*partitions, splits.len())),
        _ => None,
    });
    let (partitions, splits) = partitions.expect("no range exchange planned");
    assert_eq!(splits as u32, partitions - 1);
    let _ = std::fs::remove_file(&source);
}
