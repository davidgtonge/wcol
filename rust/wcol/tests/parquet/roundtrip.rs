use std::fs;
use std::path::PathBuf;

use compact_parquet_thrift::encode::{
    scratch_len, write_file, ChunkPlace, Column, ColumnValues, SNAPPY, UNCOMPRESSED,
};
use wcol_parquet::open_plan;

fn fixture() -> Vec<u8> {
    let rows = 4i64;
    let a_present = [0b0000_1101u8];
    let a_values = [10i64, 3, 7];
    let b_present = [0b0000_0111u8];
    let dictionary: [&[u8]; 2] = [b"aa", b"bb"];
    let b_ids = [0u32, 1, 0];
    let c_values = [1.5f64, 2.5, 3.0, 4.0];
    let d_values = [true, false, true, true];
    let e_values = [1i32, 2, 3, 4];
    let big_values = [9_007_199_254_740_995i64, 1, -9_007_199_254_740_995, 42];
    let columns = [
        Column {
            name: "a",
            rows: 4,
            codec: SNAPPY,
            present: Some(&a_present),
            values: ColumnValues::I64(&a_values),
        },
        Column {
            name: "b",
            rows: 4,
            codec: SNAPPY,
            present: Some(&b_present),
            values: ColumnValues::DictBytes {
                dictionary: &dictionary,
                ids: &b_ids,
            },
        },
        Column {
            name: "c",
            rows: 4,
            codec: UNCOMPRESSED,
            present: None,
            values: ColumnValues::F64(&c_values),
        },
        Column {
            name: "d",
            rows: 4,
            codec: UNCOMPRESSED,
            present: None,
            values: ColumnValues::Bool(&d_values),
        },
        Column {
            name: "e",
            rows: 4,
            codec: SNAPPY,
            present: None,
            values: ColumnValues::I32(&e_values),
        },
        Column {
            name: "big",
            rows: 4,
            codec: UNCOMPRESSED,
            present: None,
            values: ColumnValues::I64(&big_values),
        },
    ];
    let mut places = [ChunkPlace::default(); 6];
    let mut scratch = vec![0u8; scratch_len(4, 64).unwrap()];
    let mut table = vec![0u32; 256];
    let mut file = vec![0u8; 32 * 1024];
    let n = write_file(
        &mut file,
        rows,
        &columns,
        &mut places,
        &mut scratch,
        &mut table,
    )
    .unwrap();
    file.truncate(n);
    file
}

/// Its values are checked against DuckDB's in the scanner's tests (`tests/oracle/answers`).
#[test]
fn the_flat_fixture_is_what_the_writer_writes() {
    let bytes = fixture();
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../tests/fixtures/flat.parquet");
    // Other tests read the committed fixture, so this one compares rather than rewrites it.
    if std::env::var_os("WCOL_REGENERATE_FIXTURES").is_some() {
        fs::write(&path, &bytes).unwrap();
    }
    assert!(
        fs::read(&path).unwrap() == bytes,
        "the encoder no longer writes tests/fixtures/flat.parquet; \
         rerun with WCOL_REGENERATE_FIXTURES=1 if the change is intended"
    );

    let (_file, plan) = open_plan(&path).unwrap();
    assert_eq!(plan.rows, 4);
    assert_eq!(
        plan.leaves
            .iter()
            .map(|leaf| leaf.name.as_str())
            .collect::<Vec<_>>(),
        ["a", "b", "c", "d", "e", "big"]
    );
    assert!(plan.leaves[0].max_def == 1 && plan.leaves[0].max_rep == 0);
    assert_eq!(plan.chunks.len(), 6);
}
