//! Native-typed Parquet sink: every physical type, dictionary pages, and row-group rotation.

#[path = "../common/temp.rs"]
mod temp;

use std::fs;
use std::path::Path;
use std::process::Command;

use temp::TempPath;
use wcol_data::catalog::{Logical, PhysicalType};
use wcol_data::error::WcolResult;
use wcol_data::{DictEntries, DictionaryValues, OwnedWcolBatch, WcolColumn};
use wcol_parquet::codec::Codec;
use wcol_parquet::{open_plan, ParquetEncode, ParquetEncodeConfig, ParquetSinkColumn};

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

fn col(
    name: &str,
    optional: bool,
    physical: i32,
    type_length: i32,
    logical: Logical,
) -> ParquetSinkColumn {
    ParquetSinkColumn {
        name: name.to_string(),
        optional,
        physical: PhysicalType::from_code(physical).expect("a physical type"),
        type_length,
        logical,
        field_id: None,
    }
}

fn dict_int(column: u32, entries: &[i64]) -> DictionaryValues {
    DictionaryValues {
        scope: 0,
        column,
        entries: DictEntries::int64(entries),
    }
}

fn dict_float(column: u32, entries: &[f64]) -> DictionaryValues {
    DictionaryValues {
        scope: 0,
        column,
        entries: DictEntries::double(entries),
    }
}

fn dict_bytes(column: u32, entries: &[&[u8]]) -> DictionaryValues {
    DictionaryValues {
        scope: 0,
        column,
        entries: DictEntries::byte_arrays(entries),
    }
}

fn sample_batch() -> OwnedWcolBatch {
    let mut batch = OwnedWcolBatch::empty();
    batch.push_i64_column(0, vec![1, 0, 0, 0], vec![1, 1, 0, 1]);
    batch.push_i64_column(1, vec![1, -2, 3, 4], vec![1, 1, 1, 1]);
    batch.push_i64_column(2, vec![100, 200, 300, 400], vec![1, 1, 1, 1]);
    batch.push_i64_column(3, vec![0, 1, 2, 3], vec![1, 1, 1, 1]);
    batch.push_f64_column(4, vec![1.5, -0.0, f64::INFINITY, 0.5], vec![1, 1, 1, 1]);
    batch.push_f64_column(5, vec![1.25, 0.0, f64::NAN, 2.5], vec![1, 0, 1, 1]);
    let hello = "héllo".as_bytes();
    let nihao = "你好".as_bytes();
    let mut text = Vec::new();
    let mut offsets = vec![0u32];
    text.extend_from_slice(b"");
    offsets.push(text.len() as u32);
    text.extend_from_slice(hello);
    offsets.push(text.len() as u32);
    offsets.push(text.len() as u32);
    text.extend_from_slice(nihao);
    offsets.push(text.len() as u32);
    batch.push_utf8_column(6, offsets, text, vec![1, 1, 0, 1]);
    batch.push_utf8_column(
        7,
        vec![0, 2, 4, 6, 8],
        b"abcdefgh".to_vec(),
        vec![1, 1, 1, 1],
    );
    batch.push_dict_id_column(
        8,
        vec![0, 1, 0, 1],
        vec![1, 1, 1, 1],
        dict_bytes(8, &[b"aa", b"bb"]),
    );
    batch.push_dict_id_column(9, vec![0, 1, 0, 1], vec![1, 1, 1, 1], dict_int(9, &[7, 8]));
    batch.push_dict_id_column(
        10,
        vec![0, 1, 0, 1],
        vec![1, 1, 1, 1],
        dict_float(10, &[0.5, 1.5]),
    );
    batch.set_row_count(4).unwrap();
    batch
}

fn schema() -> Vec<ParquetSinkColumn> {
    vec![
        col("flag", true, 0, 0, Logical::None),
        col("i32", false, 1, 0, Logical::None),
        col("i64", false, 2, 0, Logical::None),
        col("day", false, 1, 0, Logical::Date),
        col("f32", false, 4, 0, Logical::None),
        col("f64", true, 5, 0, Logical::None),
        col("text", true, 6, 0, Logical::None),
        col("fixed", false, 7, 2, Logical::None),
        col("dbytes", false, 6, 0, Logical::None),
        col("di64", false, 2, 0, Logical::None),
        col("df64", false, 5, 0, Logical::None),
    ]
}

#[derive(Debug, PartialEq)]
enum Cell {
    Null,
    Int(i64),
    Float(u64),
    Bytes(Vec<u8>),
}

/// Every column of `path`, read back with the scanner, the reader jobs use.
fn read_back(path: &Path) -> Vec<Vec<Cell>> {
    use wcol_parquet::{footer, footer_budgets, Action, Config, Event, Scanner, HEADER_BYTES};
    let bytes = fs::read(path).unwrap();
    let tail: &[u8; 8] = bytes[bytes.len() - 8..].try_into().unwrap();
    let range = footer::metadata_range(bytes.len() as u64, tail).unwrap();
    let metadata = &bytes[range.start as usize..range.end as usize];
    let footer = footer::read(metadata, range.start).unwrap();
    let columns: Vec<usize> = (0..footer.leaves().len()).collect();
    let row_groups: Vec<usize> = (0..footer.row_groups.len()).collect();
    let budgets = footer_budgets(&footer, &columns).unwrap();
    let config = Config {
        columns: columns.clone(),
        batch_rows: 1024,
        page_bytes: budgets.page_bytes,
        dictionary_bytes: budgets.dictionary_bytes,
        string_bytes: budgets.string_bytes,
        window: 2,
        ahead: 1,
        read_bytes: 1 << 20,
        gap_bytes: 0,
        header_bytes: HEADER_BYTES,
        queued_row_groups: row_groups.len().max(1),
    };
    let mut scanner = Scanner::new(footer, config).unwrap();
    let mut cells: Vec<Vec<Cell>> = columns.iter().map(|_| Vec::new()).collect();
    let (mut event, mut given) = (Event::Poll, false);
    loop {
        event = match scanner.step(event) {
            Action::Read { op, offset, len } => {
                let buf = scanner.read_buffer(op).unwrap();
                buf.copy_from_slice(&bytes[offset as usize..][..len]);
                Event::Done(op)
            }
            Action::Batch(batch) => {
                for (k, out) in cells.iter_mut().enumerate() {
                    let column = batch.column(k, k as u32, 0);
                    out.extend((0..batch.rows).map(|row| cell(column, row)));
                }
                Event::Poll
            }
            Action::NeedRowGroups { .. } if given => Event::NoMoreRowGroups,
            Action::NeedRowGroups { room } => {
                assert!(room >= row_groups.len(), "room for every row group");
                given = true;
                Event::RowGroups(&row_groups)
            }
            Action::Done => return cells,
            action => panic!("reading {} back: {action:?}", path.display()),
        };
    }
}

/// Row `row` of a column the scanner gave, its dictionary ids resolved.
fn cell(column: WcolColumn<'_>, row: usize) -> Cell {
    use wcol_data::Entries;
    if column.nulls()[row] == 0 {
        return Cell::Null;
    }
    let word = |bytes: &[u8], at: usize, width: usize| -> [u8; 8] {
        let mut word = [0; 8];
        word[..width].copy_from_slice(&bytes[at * width..][..width]);
        word
    };
    match column {
        WcolColumn::I64 { values, .. } => Cell::Int(values.get(row)),
        WcolColumn::F64 { values, .. } => Cell::Float(values.get(row).to_bits()),
        WcolColumn::Utf8 {
            offsets,
            lengths,
            bytes,
            ..
        } => {
            // Packed values end where the next starts; lent ones have lengths.
            let start = offsets[row] as usize;
            let end = match lengths {
                None => offsets[row + 1] as usize,
                Some(lengths) => start + lengths[row] as usize,
            };
            Cell::Bytes(bytes[start..end].to_vec())
        }
        WcolColumn::DictId {
            ids, dictionary, ..
        } => {
            let id = ids[row] as usize;
            match dictionary.as_entries() {
                Entries::Bools(entries) => Cell::Int(i64::from(entries[id])),
                Entries::Int32(entries) => {
                    let value = i32::from_le_bytes(word(entries, id, 4)[..4].try_into().unwrap());
                    Cell::Int(i64::from(value))
                }
                Entries::Int64(entries) => Cell::Int(i64::from_le_bytes(word(entries, id, 8))),
                Entries::Float(entries) => {
                    let value = f32::from_le_bytes(word(entries, id, 4)[..4].try_into().unwrap());
                    Cell::Float(f64::from(value).to_bits())
                }
                Entries::Double(entries) => {
                    Cell::Float(f64::from_le_bytes(word(entries, id, 8)).to_bits())
                }
                Entries::Bytes(ends, entries) => {
                    let start = id.checked_sub(1).map_or(0, |before| ends[before] as usize);
                    Cell::Bytes(entries[start..ends[id] as usize].to_vec())
                }
            }
        }
    }
}

fn f32_bits(value: f64) -> u64 {
    (value as f32 as f64).to_bits()
}

fn csv_field(line: &str) -> String {
    if line.len() >= 2 && line.starts_with('"') && line.ends_with('"') {
        line[1..line.len() - 1].replace("\"\"", "\"")
    } else {
        line.to_string()
    }
}

/// DuckDB on the PATH, or where its installer puts it.
fn duckdb_bins() -> [String; 2] {
    let home = std::env::var("HOME").unwrap_or_default();
    ["duckdb".into(), format!("{home}/.duckdb/cli/latest/duckdb")]
}

fn duckdb_csv(sql: &str) -> Option<String> {
    let wrapped = format!("COPY ({sql}) TO STDOUT (HEADER false)");
    let mut launched = false;
    let mut last_err = String::new();
    for bin in duckdb_bins() {
        let Ok(output) = Command::new(bin).args(["-c", &wrapped]).output() else {
            continue;
        };
        launched = true;
        if output.status.success() {
            return String::from_utf8(output.stdout)
                .ok()
                .map(|text| text.trim().to_string());
        }
        last_err = String::from_utf8_lossy(&output.stderr).into_owned();
    }
    if launched {
        panic!("duckdb query failed: {last_err}\n{sql}");
    }
    None
}

fn duckdb_column(path: &Path, name: &str, float: bool) -> Option<Vec<String>> {
    let body = if float {
        format!(
            "CASE \
                WHEN \"{name}\" IS NULL THEN 'NULL' \
                WHEN isnan(\"{name}\") THEN 'NAN' \
                WHEN isinf(\"{name}\") AND \"{name}\" > 0 THEN 'INF' \
                WHEN \"{name}\" = 0 AND signbit(\"{name}\") THEN '-0' \
                ELSE CAST(\"{name}\" AS VARCHAR) \
             END"
        )
    } else {
        format!("CASE WHEN \"{name}\" IS NULL THEN 'NULL' ELSE CAST(\"{name}\" AS VARCHAR) END")
    };
    let sql = format!("SELECT {body} FROM read_parquet('{}')", path.display());
    duckdb_csv(&sql).map(|text| {
        if text.is_empty() {
            Vec::new()
        } else {
            text.lines().map(csv_field).collect()
        }
    })
}

#[test]
fn typed_sink_round_trips_every_physical_type() {
    for codec in [Codec::Uncompressed, Codec::Snappy] {
        round_trips_every_physical_type(codec);
    }
}

fn round_trips_every_physical_type(codec: Codec) {
    let config = ParquetEncodeConfig {
        max_row_group_rows: 2,
        max_row_groups: 8,
        codec,
        ..ParquetEncodeConfig::default()
    };
    let mut enc = ParquetEncode::open_typed(schema(), config).unwrap();
    let bytes = encode_file(&mut enc, vec![sample_batch()]).unwrap();
    let path = TempPath::new("typed-sink.parquet");
    fs::write(&path, &bytes).unwrap();

    let (_, plan) = open_plan(&path).unwrap();
    assert_eq!(plan.rows, 4);
    assert_eq!(
        plan.leaves
            .iter()
            .map(|leaf| leaf.physical.code())
            .collect::<Vec<_>>(),
        vec![0, 1, 2, 1, 4, 5, 6, 7, 6, 2, 5]
    );
    assert_eq!(plan.leaves[7].type_length, Some(2));
    assert_eq!(
        plan.leaves
            .iter()
            .map(|leaf| leaf.max_def)
            .collect::<Vec<_>>(),
        vec![1, 0, 0, 0, 0, 1, 1, 0, 0, 0, 0]
    );
    let groups: Vec<u32> = plan.chunks.iter().map(|chunk| chunk.row_group).collect();
    assert_eq!(groups.iter().filter(|group| **group == 0).count(), 11);
    assert_eq!(groups.iter().filter(|group| **group == 1).count(), 11);
    assert_eq!(plan.row_groups, [2, 2]);
    for chunk in &plan.chunks {
        assert_eq!(chunk.pages.codec, codec.code());
        let dictionary = matches!(chunk.leaf, 8..=10);
        assert_eq!(
            chunk.pages.dictionary.is_some(),
            dictionary,
            "leaf {}",
            chunk.leaf
        );
    }

    let got = read_back(&path);
    let expected = vec![
        vec![Cell::Int(1), Cell::Int(0), Cell::Null, Cell::Int(0)],
        vec![Cell::Int(1), Cell::Int(-2), Cell::Int(3), Cell::Int(4)],
        vec![
            Cell::Int(100),
            Cell::Int(200),
            Cell::Int(300),
            Cell::Int(400),
        ],
        vec![Cell::Int(0), Cell::Int(1), Cell::Int(2), Cell::Int(3)],
        vec![
            Cell::Float(f32_bits(1.5)),
            Cell::Float(f32_bits(-0.0)),
            Cell::Float(f32_bits(f64::INFINITY)),
            Cell::Float(f32_bits(0.5)),
        ],
        vec![
            Cell::Float(1.25f64.to_bits()),
            Cell::Null,
            Cell::Float(f64::NAN.to_bits()),
            Cell::Float(2.5f64.to_bits()),
        ],
        vec![
            Cell::Bytes(b"".to_vec()),
            Cell::Bytes("héllo".as_bytes().to_vec()),
            Cell::Null,
            Cell::Bytes("你好".as_bytes().to_vec()),
        ],
        vec![
            Cell::Bytes(b"ab".to_vec()),
            Cell::Bytes(b"cd".to_vec()),
            Cell::Bytes(b"ef".to_vec()),
            Cell::Bytes(b"gh".to_vec()),
        ],
        vec![
            Cell::Bytes(b"aa".to_vec()),
            Cell::Bytes(b"bb".to_vec()),
            Cell::Bytes(b"aa".to_vec()),
            Cell::Bytes(b"bb".to_vec()),
        ],
        vec![Cell::Int(7), Cell::Int(8), Cell::Int(7), Cell::Int(8)],
        vec![
            Cell::Float(0.5f64.to_bits()),
            Cell::Float(1.5f64.to_bits()),
            Cell::Float(0.5f64.to_bits()),
            Cell::Float(1.5f64.to_bits()),
        ],
    ];
    assert_eq!(got, expected);

    if duckdb_csv("SELECT 1").is_some() {
        let checks = [
            ("flag", false, vec!["true", "false", "NULL", "false"]),
            ("i32", false, vec!["1", "-2", "3", "4"]),
            ("i64", false, vec!["100", "200", "300", "400"]),
            (
                "day",
                false,
                vec!["1970-01-01", "1970-01-02", "1970-01-03", "1970-01-04"],
            ),
            ("f32", true, vec!["1.5", "-0", "INF", "0.5"]),
            ("f64", true, vec!["1.25", "NULL", "NAN", "2.5"]),
            ("text", false, vec!["", "héllo", "NULL", "你好"]),
            ("fixed", false, vec!["ab", "cd", "ef", "gh"]),
            ("dbytes", false, vec!["aa", "bb", "aa", "bb"]),
            ("di64", false, vec!["7", "8", "7", "8"]),
            ("df64", true, vec!["0.5", "1.5", "0.5", "1.5"]),
        ];
        for (name, float, rows) in checks {
            let got = duckdb_column(&path, name, float).unwrap();
            assert_eq!(got, rows, "{name}");
        }
        let types = duckdb_csv(&format!(
            "SELECT typeof(flag), typeof(i32), typeof(day), typeof(f32), typeof(f64), typeof(text), typeof(fixed) \
             FROM read_parquet('{}') LIMIT 1",
            path.display()
        ))
        .unwrap();
        assert_eq!(types, "BOOLEAN,INTEGER,DATE,FLOAT,DOUBLE,VARCHAR,BLOB");
    } else {
        eprintln!("skip: duckdb is not available for the typed parquet sink");
    }
}

/// Rows encoded as they come gather in one row group, as further pages of its columns' chunks,
/// until it has its rows or its bytes. Dictionary ids wait for its one dictionary.
#[test]
fn a_row_group_gathers_the_pages_of_rows_held_apart() {
    let path = TempPath::new("gathered.parquet");
    let write = |batches: usize, row_group_bytes: usize| {
        let config = ParquetEncodeConfig {
            max_row_group_rows: 8,
            max_row_groups: 8,
            codec: Codec::Snappy,
            held_bytes: 1,
            row_group_bytes,
        };
        let mut enc = ParquetEncode::open_typed(schema(), config).unwrap();
        let batches = (0..batches).map(|_| sample_batch()).collect();
        fs::write(&path, encode_file(&mut enc, batches).unwrap()).unwrap();
        let (_, plan) = open_plan(&path).unwrap();
        (plan.row_groups, read_back(&path))
    };
    let (_, once) = write(1, 0);
    for (row_group_bytes, row_groups) in [(1 << 20, vec![8, 4]), (0, vec![4, 4, 4])] {
        let (groups, columns) = write(3, row_group_bytes);
        assert_eq!(groups, row_groups);
        for (column, once) in columns.iter().zip(&once) {
            assert!(column.chunks(4).all(|rows| rows == &once[..]));
            assert_eq!(column.len(), 12);
        }
    }
}

/// Plain values that repeat gather as a dictionary, over runs of rows that end anywhere in a byte
/// of presence bits. Once they stop repeating, the chunk goes on with plain pages.
#[test]
fn gathered_values_that_repeat_get_a_dictionary() {
    const RUNS: usize = 12;
    const RUN: usize = 5_001;
    let columns = [
        ("repeats", true, 2),
        ("small", true, 1),
        ("float", false, 5),
        ("text", true, 6),
        ("stops", true, 6),
        ("distinct", false, 2),
    ];
    let schema =
        columns.map(|(name, optional, physical)| col(name, optional, physical, 0, Logical::None));
    let texts = |values: Vec<String>, present: Vec<u8>, column: u32, batch: &mut OwnedWcolBatch| {
        let mut ends = vec![0];
        let mut bytes = Vec::new();
        for value in values {
            bytes.extend_from_slice(value.as_bytes());
            ends.push(bytes.len() as u32);
        }
        batch.push_utf8_column(column, ends, bytes, present);
    };
    let write = |row_group_bytes: usize| {
        let config = ParquetEncodeConfig {
            max_row_group_rows: RUNS * RUN,
            held_bytes: 1,
            row_group_bytes,
            ..ParquetEncodeConfig::default()
        };
        let mut enc = ParquetEncode::open_typed(schema.to_vec(), config).unwrap();
        let batches = (0..RUNS).map(|run| {
            let rows = run * RUN..(run + 1) * RUN;
            let ints = |of: fn(usize) -> i64| rows.clone().map(of).collect::<Vec<_>>();
            let present = |of: fn(usize) -> bool| rows.clone().map(|n| of(n).into()).collect();
            let mut batch = OwnedWcolBatch::empty();
            batch.push_i64_column(0, ints(|n| (n % 700) as i64 - 350), present(|n| n % 3 != 0));
            // The first runs are all NULL.
            batch.push_i64_column(1, ints(|n| (n % 9) as i64), present(|n| n > 2 * RUN));
            let floats = rows.clone().map(|n| [0.0, -0.0, f64::NAN, 1.5][n % 4]);
            batch.push_f64_column(2, floats.collect(), vec![1; RUN]);
            let text = rows.clone().map(|n| format!("page title {}", n % 300));
            texts(text.collect(), present(|n| n % 5 != 1), 3, &mut batch);
            let stops = rows.clone().map(|n| match n < RUNS * RUN / 2 {
                true => format!("value {}", n % 50),
                false => format!("another value {n}"),
            });
            texts(stops.collect(), vec![1; RUN], 4, &mut batch);
            batch.push_i64_column(5, ints(|n| n as i64), vec![1; RUN]);
            batch.set_row_count(RUN).unwrap();
            batch
        });
        let path = TempPath::new("repeats.parquet");
        fs::write(&path, encode_file(&mut enc, batches.collect()).unwrap()).unwrap();
        let (_, plan) = open_plan(&path).unwrap();
        let dictionaries: Vec<_> = (plan.chunks.iter().take(columns.len()))
            .map(|chunk| chunk.pages.dictionary.is_some())
            .collect();
        (plan.row_groups.len(), dictionaries, read_back(&path))
    };
    // Rows that do not gather are written as they came.
    let (groups, dictionaries, plain) = write(0);
    assert_eq!((groups, dictionaries), (RUNS, vec![false; columns.len()]));
    let (groups, dictionaries, gathered) = write(64 << 20);
    assert_eq!(groups, 1);
    assert_eq!(dictionaries, [true, true, true, true, true, false]);
    assert!(gathered == plain);
}

/// A chunk's bounds and count of NULLs are of all its pages, so that a reader skips the row group
/// only if none of them has what it looks for.
#[test]
fn a_gathered_chunks_bounds_cover_all_its_pages() {
    let schema = vec![
        col("big", true, 2, 0, Logical::None),
        col("small", true, 1, 0, Logical::None),
        col("flag", true, 0, 0, Logical::None),
        col("text", true, 6, 0, Logical::None),
    ];
    let config = ParquetEncodeConfig {
        held_bytes: 1,
        row_group_bytes: 1 << 20,
        ..ParquetEncodeConfig::default()
    };
    let mut enc = ParquetEncode::open_typed(schema, config).unwrap();
    // The middle page of each column is all NULL, and the last has both of its bounds.
    let pages = [
        ([5, 0, 7], [1, 0, 1]),
        ([0; 3], [0; 3]),
        ([-3, 4, 9], [1; 3]),
    ];
    let batches = pages.map(|(values, present)| {
        let (values, present) = (values.to_vec(), present.to_vec());
        let flags = values.iter().map(|&value| i64::from(value > 4)).collect();
        let mut batch = OwnedWcolBatch::empty();
        batch.push_i64_column(0, values.clone(), present.clone());
        batch.push_i64_column(1, values, present.clone());
        batch.push_i64_column(2, flags, present.clone());
        batch.push_utf8_column(3, vec![0, 1, 2, 3], b"abc".to_vec(), present);
        batch.set_row_count(3).unwrap();
        batch
    });
    let path = TempPath::new("bounds.parquet");
    fs::write(&path, encode_file(&mut enc, batches.into()).unwrap()).unwrap();
    let (_, plan) = open_plan(&path).unwrap();
    assert_eq!(plan.row_groups, [9]);
    let said = |chunk: &wcol_parquet::footer_plan::Chunk| {
        (chunk.null_count, chunk.min_i64.zip(chunk.max_i64))
    };
    let said: Vec<_> = plan.chunks.iter().map(said).collect();
    let nulls = Some(4);
    assert_eq!(said[..2], [(nulls, Some((-3, 9))); 2]);
    assert_eq!((said[2].0, said[3]), (nulls, (nulls, None)));
}

#[test]
fn required_null_is_rejected() {
    let mut enc = ParquetEncode::open_typed(
        vec![col("n", false, 2, 0, Logical::None)],
        ParquetEncodeConfig {
            max_row_group_rows: 8,
            max_row_groups: 2,
            ..ParquetEncodeConfig::default()
        },
    )
    .unwrap();
    let mut batch = OwnedWcolBatch::empty();
    batch.push_i64_column(0, vec![1, 0], vec![1, 0]);
    batch.set_row_count(2).unwrap();
    let err = encode_file(&mut enc, vec![batch]).unwrap_err();
    assert!(err.as_str().contains("null in required column"), "{err}");
}

#[test]
fn a_changed_dictionary_starts_a_new_row_group() {
    let config = ParquetEncodeConfig {
        max_row_group_rows: 100,
        max_row_groups: 4,
        ..ParquetEncodeConfig::default()
    };
    let mut enc =
        ParquetEncode::open_typed(vec![col("s", false, 6, 0, Logical::None)], config).unwrap();
    let mut first = OwnedWcolBatch::empty();
    first.push_dict_id_column(0, vec![0], vec![1], dict_bytes(0, &[b"one"]));
    first.set_row_count(1).unwrap();
    let mut second = OwnedWcolBatch::empty();
    second.push_dict_id_column(0, vec![0], vec![1], dict_bytes(0, &[b"two"]));
    second.set_row_count(1).unwrap();
    let bytes = encode_file(&mut enc, vec![first, second]).unwrap();
    let path = TempPath::new("typed-dict-flush.parquet");
    fs::write(&path, &bytes).unwrap();
    let (_, plan) = open_plan(&path).unwrap();
    assert_eq!(plan.rows, 2);
    assert_eq!(plan.chunks.len(), 2);
    assert_eq!(plan.row_groups, [1, 1]);
    assert!(plan
        .chunks
        .iter()
        .all(|chunk| chunk.pages.dictionary.is_some()));
    let got = read_back(&path);
    assert_eq!(
        got,
        vec![vec![
            Cell::Bytes(b"one".to_vec()),
            Cell::Bytes(b"two".to_vec())
        ]]
    );
}

/// Long strings end a row group by bytes before its row limit: encoding a group holds its
/// values, page scratch and output at once.
#[test]
fn long_strings_cut_row_groups_by_bytes() {
    const ROWS: usize = 20_000;
    let config = ParquetEncodeConfig {
        max_row_group_rows: 65_536,
        max_row_groups: 64,
        ..ParquetEncodeConfig::default()
    };
    let mut enc =
        ParquetEncode::open_typed(vec![col("s", false, 6, 0, Logical::None)], config).unwrap();
    let mut offsets = vec![0u32];
    let mut bytes = Vec::new();
    for row in 0..ROWS {
        bytes.extend(format!("{row:08}").bytes().cycle().take(1024));
        offsets.push(bytes.len() as u32);
    }
    let mut batch = OwnedWcolBatch::empty();
    batch.push_utf8_column(0, offsets, bytes, vec![1; ROWS]);
    batch.set_row_count(ROWS).unwrap();
    let file = encode_file(&mut enc, vec![batch]).unwrap();
    let path = TempPath::new("typed-byte-cut.parquet");
    fs::write(&path, &file).unwrap();
    let (_, plan) = open_plan(&path).unwrap();
    assert_eq!(plan.rows, ROWS as u64);
    // 20,000 KiB of values in groups of at most 2 MiB.
    assert!(plan.chunks.len() >= 10, "{} row groups", plan.chunks.len());
    assert!(plan.row_groups.iter().all(|&rows| rows < ROWS as u64));
}
