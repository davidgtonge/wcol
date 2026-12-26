//! Streaming ParquetEncode sink acceptance (DoD Parquet output).

use compact_parquet_thrift::encode::ChunkPlace;
use compact_parquet_thrift::pages::{
    ColumnSpec, DecodeWorkspace, Identity, PageAssembler, PageEvent, Physical, Value,
};
use compact_parquet_thrift::parquet::{footer_range, page_header, scan_footer};
use compact_parquet_thrift::values::DeltaByteParts;
use wcol_data::catalog::{Logical, PhysicalType};
use wcol_data::error::WcolResult;
use wcol_data::OwnedWcolBatch;
use wcol_data::SelectionMask;
use wcol_parquet::{plan_footer, ParquetEncode, ParquetEncodeConfig, ParquetSinkColumn};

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

fn decode_i64_column(file: &[u8], place: &ChunkPlace) -> Vec<i64> {
    let chunk =
        &file[place.offset as usize..place.offset as usize + place.compressed_size as usize];
    let mut at = 0;
    let mut rows = Vec::new();
    while at < chunk.len() {
        let (header, header_len) = page_header(&chunk[at..]).unwrap();
        let compressed = header.compressed_size.unwrap() as usize;
        let body = &chunk[at + header_len..at + header_len + compressed];
        let spec = ColumnSpec::flat(Physical::Int64, 0);
        let count = header.data_v1_num_values.unwrap() as usize;
        let mut present = vec![0u8; count.div_ceil(8).max(1)];
        let mut widths = [0u8; 32];
        let mut lengths = vec![0u32; count];
        let mut parts = vec![DeltaByteParts::default(); count];
        let mut previous = vec![0u8; 4096];
        let workspace = DecodeWorkspace {
            present: &mut present,
            widths: &mut widths,
            lengths: &mut lengths,
            parts: &mut parts,
            previous: &mut previous,
        };
        let mut page_values = Vec::new();
        let mut sink = |event: PageEvent<'_>| {
            if let PageEvent::Value(_, Value::I64(v)) = event {
                page_values.push(v);
            }
        };
        let mut identity = Identity::default();
        let mut page = PageAssembler::new(header, spec, workspace, &mut identity).unwrap();
        assert_eq!(page.feed(body, &mut sink).unwrap(), body.len());
        page.finish(&mut sink).unwrap();
        rows.extend(page_values);
        at += header_len + compressed;
    }
    rows
}

fn footer_row_groups(file: &[u8]) -> Vec<i64> {
    let tail: [u8; 8] = file[file.len() - 8..].try_into().unwrap();
    let range = footer_range(file.len() as u64, &tail).unwrap();
    let footer = &file[range.start as usize..range.end as usize];
    let mut rg_rows = std::collections::HashMap::new();
    scan_footer(footer, |chunk| {
        let rg = chunk.row_group;
        let n = chunk
            .row_group_rows
            .unwrap_or(chunk.num_values.unwrap_or(0));
        rg_rows.insert(rg, n);
        Ok(())
    })
    .unwrap();
    let mut keys: Vec<_> = rg_rows.keys().copied().collect();
    keys.sort();
    keys.into_iter().map(|k| rg_rows[&k]).collect()
}

fn sum_i64_values(file: &[u8]) -> i64 {
    let tail: [u8; 8] = file[file.len() - 8..].try_into().unwrap();
    let range = footer_range(file.len() as u64, &tail).unwrap();
    let footer = &file[range.start as usize..range.end as usize];
    let mut place = ChunkPlace::default();
    scan_footer(footer, |chunk| {
        if place.offset == 0 {
            place = ChunkPlace {
                offset: chunk.file_offset.unwrap_or(0) as u64,
                data_page_offset: chunk.data_page_offset.unwrap_or(0) as u64,
                dictionary_page_offset: chunk.dictionary_page_offset.map(|v| v as u64),
                compressed_size: chunk.compressed_size.unwrap_or(0) as u64,
                uncompressed_size: chunk.compressed_size.unwrap_or(0) as u64,
                ..ChunkPlace::default()
            };
        }
        Ok(())
    })
    .unwrap();
    decode_i64_column(file, &place).into_iter().sum()
}

/// One INT64 column named `name`, as an export writes a BIGINT.
fn int64(name: &str, optional: bool) -> Vec<ParquetSinkColumn> {
    vec![ParquetSinkColumn {
        name: name.to_string(),
        optional,
        physical: PhysicalType::Int64,
        type_length: 0,
        logical: Logical::None,
        field_id: None,
    }]
}

fn batch_i64(values: &[i64]) -> OwnedWcolBatch {
    let mut batch = OwnedWcolBatch::empty();
    batch.push_i64_column(0, values.to_vec(), vec![1; values.len()]);
    batch.set_row_count(values.len()).unwrap();
    batch
}

#[test]
fn parquet_encode_sum_roundtrip() {
    let mut enc = ParquetEncode::open_typed(
        int64("sum_a", false),
        ParquetEncodeConfig {
            max_row_group_rows: 8192,
            max_row_groups: 4,
            ..ParquetEncodeConfig::default()
        },
    )
    .unwrap();
    let mut batch = OwnedWcolBatch::empty();
    batch.push_i64_column(0, vec![20], vec![1]);
    batch.set_row_count(1).unwrap();
    let file = encode_file(&mut enc, vec![batch]).unwrap();
    assert_eq!(sum_i64_values(&file), 20);
}

#[test]
fn parquet_encode_writes_an_empty_file_when_no_rows_match() {
    let mut enc = ParquetEncode::open_typed(
        int64("v", false),
        ParquetEncodeConfig {
            max_row_group_rows: 1024,
            max_row_groups: 4,
            ..ParquetEncodeConfig::default()
        },
    )
    .unwrap();
    let mut batch = batch_i64(&[1, 2, 3]);
    batch.set_selection_mask(SelectionMask::with_rows(3));
    let file = encode_file(&mut enc, vec![batch]).unwrap();
    assert!(file.starts_with(b"PAR1"));
    assert!(file.ends_with(b"PAR1"));
    assert!(footer_row_groups(&file).is_empty());
}

#[test]
fn parquet_encode_honours_selection_mask() {
    let mut enc = ParquetEncode::open_typed(
        int64("v", false),
        ParquetEncodeConfig {
            max_row_group_rows: 100,
            max_row_groups: 4,
            ..ParquetEncodeConfig::default()
        },
    )
    .unwrap();
    let mut masked = batch_i64(&[1, 2, 3, 4]);
    let mut mask = SelectionMask::with_rows(4);
    mask.set_selected(0, true);
    mask.set_selected(2, true);
    masked.set_selection_mask(mask);

    let file = encode_file(&mut enc, vec![masked]).unwrap();
    assert_eq!(sum_i64_values(&file), 1 + 3);
    assert_eq!(footer_row_groups(&file), vec![2]);
}

#[test]
fn parquet_encode_multiple_batches_one_row_group() {
    let mut enc = ParquetEncode::open_typed(
        int64("v", false),
        ParquetEncodeConfig {
            max_row_group_rows: 100,
            max_row_groups: 4,
            ..ParquetEncodeConfig::default()
        },
    )
    .unwrap();
    let file = encode_file(&mut enc, vec![batch_i64(&[1, 2]), batch_i64(&[3, 4])]).unwrap();
    assert_eq!(sum_i64_values(&file), 10);
    let groups = footer_row_groups(&file);
    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0], 4);
}

#[test]
fn parquet_encode_multiple_row_groups() {
    let mut enc = ParquetEncode::open_typed(
        int64("v", false),
        ParquetEncodeConfig {
            max_row_group_rows: 2,
            max_row_groups: 8,
            ..ParquetEncodeConfig::default()
        },
    )
    .unwrap();
    let file = encode_file(&mut enc, vec![batch_i64(&[1, 2, 3, 4, 5])]).unwrap();
    let groups = footer_row_groups(&file);
    assert_eq!(groups.iter().sum::<i64>(), 5);
    assert_eq!(groups.len(), 3);
}

/// Range-sorted exports and row-group pruning read chunk min/max from the footer, so
/// files WCOL writes must carry them: per row group, over present rows only.
#[test]
fn parquet_encode_writes_chunk_min_max() {
    let values: Vec<i64> = (0..25).map(|i| 40 - i * 3).collect();
    let present: Vec<u8> = (0..25).map(|i| u8::from(i % 4 != 0)).collect();
    let mut batch = OwnedWcolBatch::empty();
    batch.push_i64_column(0, values.clone(), present.clone());
    batch.set_row_count(values.len()).unwrap();
    let mut enc = ParquetEncode::open_typed(
        int64("v", true),
        ParquetEncodeConfig {
            max_row_group_rows: 10,
            max_row_groups: 8,
            ..ParquetEncodeConfig::default()
        },
    )
    .unwrap();
    let file = encode_file(&mut enc, vec![batch]).unwrap();
    let tail: [u8; 8] = file[file.len() - 8..].try_into().unwrap();
    let range = footer_range(file.len() as u64, &tail).unwrap();
    let plan = plan_footer(
        &file[range.start as usize..range.end as usize],
        file.len() as u64,
    )
    .unwrap();
    let got: Vec<(Option<i64>, Option<i64>)> = plan
        .chunks
        .iter()
        .map(|chunk| (chunk.min_i64, chunk.max_i64))
        .collect();
    let expect: Vec<(Option<i64>, Option<i64>)> = values
        .chunks(10)
        .zip(present.chunks(10))
        .map(|(group, present)| {
            let kept = || {
                group
                    .iter()
                    .zip(present)
                    .filter(|(_, p)| **p != 0)
                    .map(|(v, _)| *v)
            };
            (kept().min(), kept().max())
        })
        .collect();
    assert_eq!(
        expect,
        vec![
            (Some(13), Some(37)),
            (Some(-17), Some(10)),
            (Some(-29), Some(-23))
        ]
    );
    assert_eq!(got, expect);
}

/// A file's footer grows with its row groups and columns. Its limit was 1 MiB, which an export
/// of hits' 105 columns met at its last step, after about 140 row groups.
#[test]
fn a_wide_files_footer_passes_one_mebibyte() {
    const COLUMNS: usize = 105;
    const ROWS: usize = 200;
    let columns = (0..COLUMNS)
        .flat_map(|column| int64(&format!("column_{column}"), false))
        .collect();
    let config = ParquetEncodeConfig {
        max_row_group_rows: 1,
        max_row_groups: ROWS,
        ..ParquetEncodeConfig::default()
    };
    let mut encode = ParquetEncode::open_typed(columns, config).unwrap();
    let mut batch = OwnedWcolBatch::empty();
    for column in 0..COLUMNS {
        batch.push_i64_column(column as u32, (0..ROWS as i64).collect(), vec![1; ROWS]);
    }
    batch.set_row_count(ROWS).unwrap();
    encode.push_rows(&batch).unwrap();
    encode.finish_file().unwrap();
    let mut file = Vec::new();
    encode.take_output(&mut file);
    let tail = file.last_chunk().unwrap();
    let range = footer_range(file.len() as u64, tail).unwrap();
    assert!(range.end - range.start > 1 << 20, "{range:?}");
    let footer = &file[range.start as usize..range.end as usize];
    let plan = plan_footer(footer, file.len() as u64).unwrap();
    assert_eq!(plan.chunks.len(), ROWS * COLUMNS);
}

#[test]
fn parquet_encode_memory_budget_fixed_at_open() {
    let enc = ParquetEncode::open_typed(
        int64("v", false),
        ParquetEncodeConfig {
            max_row_group_rows: 4,
            max_row_groups: 2,
            ..ParquetEncodeConfig::default()
        },
    )
    .unwrap();
    assert_eq!(enc.max_row_group_rows(), 4);
    assert_eq!(enc.max_row_groups(), 2);
}

#[test]
fn no_batch_only_parquet_export_api() {
    let src = include_str!("../../../wcol-parquet/src/writer.rs");
    assert!(
        !src.contains("write_batch"),
        "batch-only export API must not exist"
    );
}
