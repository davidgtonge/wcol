//! Page-copy concat: every source row group copied into one file without decode.

use std::collections::HashMap;
use std::io::{Read, Seek, SeekFrom};
use std::path::PathBuf;

use compact_parquet_thrift::encode::{
    write_footer, write_magic, write_row_group, ChunkPlace, Column, ColumnValues, RowGroupFooter,
    UNCOMPRESSED,
};
use compact_parquet_thrift::parquet::footer_range;
use wcol::exec::wcol_session::open_wcol_plan;
use wcol::formats::parquet::open_plan;
use wcol::plan::concat_program_from_footers;
use wcol::stream::core::Action;

fn write_three_row_group_fixture(path: &PathBuf) {
    write_fixture(
        path,
        &[Column {
            name: "v",
            rows: 4,
            codec: UNCOMPRESSED,
            present: None,
            values: ColumnValues::I64(&[1, 2, 3, 4]),
        }],
    );
}

/// Three identical row groups of `columns`, uncompressed and without dictionaries.
fn write_fixture(path: &PathBuf, columns: &[Column<'_>]) {
    let mut scratch = vec![0u8; 4096];
    let mut snappy = [0u32; 4096];
    let mut out = vec![0u8; 64 * 1024];
    let mut at = write_magic(&mut out).unwrap();
    let mut all_places: Vec<Vec<ChunkPlace>> = Vec::new();
    for _ in 0..3 {
        let mut places = vec![ChunkPlace::default(); columns.len()];
        let rg_len = write_row_group(
            &mut out[at..],
            4,
            columns,
            &mut places,
            &mut scratch,
            &mut snappy,
        )
        .unwrap();
        for place in &mut places {
            place.offset = place.offset.saturating_add(at as u64);
            place.data_page_offset = place.data_page_offset.saturating_add(at as u64);
            if let Some(dict) = place.dictionary_page_offset {
                place.dictionary_page_offset = Some(dict.saturating_add(at as u64));
            }
        }
        all_places.push(places);
        at += rg_len;
    }
    let footers: Vec<RowGroupFooter<'_>> = all_places
        .iter()
        .map(|places| RowGroupFooter {
            num_rows: 4,
            columns,
            places,
        })
        .collect();
    let footer_len = write_footer(&mut out[at..], columns, &footers).unwrap();
    out.truncate(at + footer_len);
    std::fs::write(path, &out).unwrap();
}

/// Concat `path` into a file of its own; the output and the reads it took.
fn compact_file(path: &std::path::Path) -> (Vec<u8>, usize) {
    let (mut file, plan) = open_plan(path).unwrap();
    let wire = concat_program_from_footers(&[plan]).unwrap();
    let mut host = open_wcol_plan(&wire, 256 * 1024).unwrap();
    let mut output = Vec::new();
    let mut reads: HashMap<u32, (u16, u64, u32)> = HashMap::new();
    for _ in 0..500_000 {
        match host.poll() {
            Action::HaveOutput => {
                let chunk = host.output();
                output.extend_from_slice(chunk);
                host.consume_output(chunk.len()).unwrap();
            }
            Action::ReadAt => {
                let (ticket, source, offset, len) = host.read_at();
                reads.insert(ticket, (source, offset, len));
                let mut bytes = vec![0u8; len as usize];
                file.seek(SeekFrom::Start(offset)).unwrap();
                file.read_exact(&mut bytes).unwrap();
                {
                    let dst = host.input();
                    dst[..len as usize].copy_from_slice(&bytes);
                }
                host.commit_input(len as usize).unwrap();
                host.complete_read(ticket).unwrap();
            }
            Action::Finished => {
                let chunk = host.output();
                if !chunk.is_empty() {
                    output.extend_from_slice(chunk);
                    host.consume_output(chunk.len()).unwrap();
                }
                break;
            }
            Action::NeedInput | Action::Yield => {}
            Action::SpillExec => panic!("{}", wcol::stream::native_poll::SPILL_EXEC_NATIVE),
            Action::Failed => panic!("compact host failed: {:?}", host.error()),
        }
    }
    assert!(output.starts_with(b"PAR1"), "output len {}", output.len());
    (output, reads.len())
}

fn footer_plan(output: &[u8]) -> wcol::formats::parquet::Plan {
    let tail: [u8; 8] = output[output.len() - 8..].try_into().unwrap();
    let range = footer_range(output.len() as u64, &tail).unwrap();
    wcol::formats::parquet::plan_footer(&output[range.start as usize..range.end as usize])
        .expect("plan footer")
}

#[test]
fn page_compact_copies_each_row_group() {
    let path = std::env::temp_dir().join("wcol-page-compact-src.parquet");
    write_three_row_group_fixture(&path);
    let (output, reads) = compact_file(&path);
    let out_plan = footer_plan(&output);
    assert_eq!(out_plan.rows, 12);
    assert_eq!(out_plan.chunks.len(), 3);
    assert_eq!(reads, 3);
}

#[test]
fn page_compact_keeps_each_column_type_in_the_built_footer() {
    let path = std::env::temp_dir().join("wcol-page-compact-typed.parquet");
    let words: [&[u8]; 4] = [b"a", b"bb", b"ccc", b"dddd"];
    write_fixture(
        &path,
        &[
            Column {
                name: "n",
                rows: 4,
                codec: UNCOMPRESSED,
                present: None,
                values: ColumnValues::I32(&[1, 2, 3, 4]),
            },
            Column {
                name: "s",
                rows: 4,
                codec: UNCOMPRESSED,
                present: None,
                values: ColumnValues::Bytes(&words),
            },
            Column {
                name: "f",
                rows: 4,
                codec: UNCOMPRESSED,
                present: None,
                values: ColumnValues::F64(&[0.5, 1.5, 2.5, 3.5]),
            },
        ],
    );
    let (output, _) = compact_file(&path);
    let out_plan = footer_plan(&output);
    let types: Vec<(String, i32)> = out_plan
        .leaves
        .iter()
        .map(|leaf| (leaf.name.clone(), leaf.physical))
        .collect();
    assert_eq!(
        types,
        [
            ("n".to_string(), 1),
            ("s".to_string(), 6),
            ("f".to_string(), 5)
        ]
    );
    assert_eq!(out_plan.rows, 12);
}
