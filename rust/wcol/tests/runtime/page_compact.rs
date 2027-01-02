//! Page-copy concat: every source row group copied into one file without decode.

#[path = "../common/duckdb.rs"]
mod duckdb;
#[path = "../common/jobs.rs"]
mod jobs;
#[path = "../common/snappy.rs"]
mod snappy;
#[path = "../common/temp.rs"]
mod temp;

use std::path::Path;

use compact_parquet_thrift::encode::{
    write_footer, write_magic, write_row_group, ChunkPlace, Codec, Column, ColumnValues,
    RowGroupFooter, SNAPPY, UNCOMPRESSED,
};
use compact_parquet_thrift::parquet::footer_range;
use temp::TempPath;
use wcol_exec::stream_pool::{
    PoolPorts, StreamPoolSession, STEP_FAILED, STEP_FINISHED, STEP_PROGRESS,
};
use wcol_exec::transport::port_budget::Slots;
use wcol_exec::transport::spill::RunParts;
use wcol_parquet::open_plan;
use wcol_plan::plan::concat_program_from_footers;

fn write_three_row_group_fixture(path: &Path, codec: Codec<'_>) {
    write_fixture(
        path,
        &[Column {
            name: "v",
            rows: 4,
            codec,
            present: None,
            values: ColumnValues::I64(&[1, 2, 3, 4]),
        }],
    );
}

/// Three identical row groups of `columns`, without dictionaries.
fn write_fixture(path: &Path, columns: &[Column<'_>]) {
    write_row_groups(path, columns, &[true; 3]);
}

/// A row group for each of `held`: `columns`, 4 rows, or none, whose chunks are then at byte 0 of
/// the file, where parquet-cpp puts those of an empty table.
fn write_row_groups(path: &Path, columns: &[Column<'_>], held: &[bool]) {
    let mut scratch = vec![0u8; 4096];
    let mut out = vec![0u8; 64 * 1024];
    let mut at = write_magic(&mut out).unwrap();
    let mut all_places: Vec<Vec<ChunkPlace>> = Vec::new();
    for &held in held {
        let mut places = vec![ChunkPlace::default(); columns.len()];
        if !held {
            all_places.push(places);
            continue;
        }
        let rg_len =
            write_row_group(&mut out[at..], 4, columns, &mut places, &mut scratch).unwrap();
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
        .zip(held)
        .map(|(places, &held)| RowGroupFooter {
            num_rows: if held { 4 } else { 0 },
            columns,
            places,
        })
        .collect();
    let footer_len = write_footer(&mut out[at..], columns, &footers).unwrap();
    out.truncate(at + footer_len);
    std::fs::write(path, &out).unwrap();
}

/// Concat `paths` into one file in a stream pool, as Workers run it: the output and the reads it
/// took.
fn compact_files(paths: &[&Path]) -> (Vec<u8>, usize) {
    let plans: Vec<_> = paths
        .iter()
        .map(|path| open_plan(path).unwrap().1)
        .collect();
    let files: Vec<_> = paths
        .iter()
        .map(|path| std::fs::read(path).unwrap())
        .collect();
    let wire = concat_program_from_footers(&plans).unwrap();
    let mut pool = StreamPoolSession::open_graph(
        &wire,
        PoolPorts {
            inputs: 0,
            outputs: 1,
            slots: Slots {
                input: 64 << 10,
                output: 64 << 10,
            },
        },
        1,
        RunParts::Any,
    )
    .unwrap();
    let (mut output, mut reads) = (Vec::new(), 0);
    loop {
        let status = pool.step(100);
        assert_eq!(status & STEP_FAILED, 0, "{:?}", pool.error());
        let bytes = pool.output(0);
        let drained = !bytes.is_empty();
        if drained {
            output.extend_from_slice(bytes);
            pool.output_release(0).unwrap();
        }
        if let Some(read) = pool.read_at() {
            pool.take_read_at();
            reads += 1;
            let file = &files[usize::from(read.source)];
            let bytes = file[read.offset as usize..][..read.len as usize].to_vec();
            pool.complete_read_at(read.ticket, bytes).unwrap();
        } else if status & STEP_FINISHED != 0 && !drained {
            break;
        } else {
            assert!(drained || status & STEP_PROGRESS != 0, "the copy is stuck");
        }
    }
    assert!(output.starts_with(b"PAR1"), "output len {}", output.len());
    (output, reads)
}

fn footer_plan(output: &[u8]) -> wcol_parquet::Plan {
    let tail: [u8; 8] = output[output.len() - 8..].try_into().unwrap();
    let range = footer_range(output.len() as u64, &tail).unwrap();
    wcol_parquet::plan_footer(
        &output[range.start as usize..range.end as usize],
        output.len() as u64,
    )
    .expect("plan footer")
}

#[test]
fn page_compact_copies_each_row_group() {
    for (code, codec) in [(UNCOMPRESSED, Codec::Uncompressed), (SNAPPY, snappy::CODEC)] {
        copies_each_row_group(code, codec);
    }
}

fn copies_each_row_group(code: i32, codec: Codec<'_>) {
    let path = TempPath::new("page-compact-src.parquet");
    write_three_row_group_fixture(&path, codec);
    let (output, reads) = compact_files(&[&path]);
    let out_plan = footer_plan(&output);
    assert_eq!(out_plan.rows, 12);
    assert_eq!(out_plan.chunks.len(), 3);
    assert!((out_plan.chunks.iter()).all(|chunk| chunk.pages.codec == code));
    assert_eq!(reads, 3);
    // The pages are the source's, byte for byte, in row-group order after the magic.
    let source = std::fs::read(&path).unwrap();
    let (_, plan) = open_plan(&path).unwrap();
    let pages: Vec<u8> = plan
        .chunks
        .iter()
        .flat_map(|chunk| &source[chunk.pages.start as usize..][..chunk.pages.len as usize])
        .copied()
        .collect();
    assert_eq!(&output[4..4 + pages.len()], pages);
}

#[test]
fn page_compact_keeps_each_column_type_in_the_built_footer() {
    let path = TempPath::new("page-compact-typed.parquet");
    let words: [&[u8]; 4] = [b"a", b"bb", b"ccc", b"dddd"];
    write_fixture(
        &path,
        &[
            Column {
                name: "n",
                rows: 4,
                codec: Codec::Uncompressed,
                present: None,
                values: ColumnValues::I32(&[1, 2, 3, 4]),
            },
            Column {
                name: "s",
                rows: 4,
                codec: Codec::Uncompressed,
                present: None,
                values: ColumnValues::Bytes(&words),
            },
            Column {
                name: "f",
                rows: 4,
                codec: Codec::Uncompressed,
                present: None,
                values: ColumnValues::F64(&[0.5, 1.5, 2.5, 3.5]),
            },
        ],
    );
    let (output, _) = compact_files(&[&path]);
    let out_plan = footer_plan(&output);
    let types: Vec<(String, i32)> = out_plan
        .leaves
        .iter()
        .map(|leaf| (leaf.name.clone(), leaf.physical.code()))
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

/// A row group of no rows is not copied, wherever its chunks are, so that the file has none: it
/// reads as the inputs' rows, by WCOL and by DuckDB. Inputs of no rows make a file of none.
#[test]
fn page_compact_leaves_out_row_groups_of_no_rows() {
    let queries = ["SELECT COUNT(*), SUM(v), MIN(v), MAX(v) FROM t"];
    let columns = [Column {
        name: "v",
        rows: 4,
        codec: snappy::CODEC,
        present: None,
        values: ColumnValues::I64(&[1, 2, 3, 4]),
    }];
    let [first, second, empty, copy] = ["first", "second", "empty", "copy"]
        .map(|name| TempPath::new(&format!("page-compact-empty-{name}.parquet")));
    write_row_groups(&first, &columns, &[true, false, true]);
    write_row_groups(&second, &columns, &[true]);
    write_row_groups(&empty, &columns, &[false, false]);
    let cases: [(&str, &[&Path], usize); 2] = [
        ("some", &[&first, &empty, &second], 3),
        ("all", &[&empty, &empty], 0),
    ];
    for (name, inputs, row_groups) in cases {
        let (output, reads) = compact_files(inputs);
        let plan = footer_plan(&output);
        assert_eq!(plan.row_groups, vec![4; row_groups], "{name}");
        assert_eq!(reads, row_groups, "{name}");
        std::fs::write(&copy, &output).unwrap();
        let golden = format!("page_compact_no_rows_{name}");
        let theirs = duckdb::duckdb_answers(&copy, &golden, &queries);
        for (sql, theirs) in queries.iter().zip(&theirs) {
            let ours = jobs::file_answer(&copy, sql, 1024).unwrap();
            assert!(
                jobs::same_answer(&ours, theirs, true),
                "{name}: WCOL {ours}, DuckDB {theirs}"
            );
        }
    }
}
